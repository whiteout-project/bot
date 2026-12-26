"""
Gift code distribution API client. Syncs codes with the shared gift-code-api service.
"""
import json
import aiohttp
import asyncio
import sqlite3
import re
import random
import time
from datetime import datetime
import ssl
import logging
from . import gift_redemption
from . import ui_v2
from .pimp_my_bot import count_text, theme
from .browser_headers import get_headers

# The API refuses a delete when its own check says the code is still valid
REFUSED_DELETE_RETRY_SECONDS = 6 * 60 * 60
# A push the API couldn't check (busy, rate limited) waits this long before the next try
FAILED_PUSH_RETRY_SECONDS = 60 * 60


class GiftCodeAPI:
    """Has bot, logger, cursor, conn and settings_cursor like the GiftOperations cog, so the helpers
    in gift_redemption work with either."""

    def __init__(self, bot):
        self.bot = bot
        self.api_url = "http://gift-code-api.whiteout-bot.com/giftcode_api.php"
        self.api_key = "super_secret_bot_token_nobody_will_ever_find"

        # Rate limiting controls
        self.last_api_call = 0
        self.min_api_call_interval = 3
        self.error_backoff_time = 30
        self.cloudflare_backoff_time = 15
        self.max_backoff_time = 300
        self.current_backoff = self.error_backoff_time
        self.refused_deletes = {}
        self.failed_pushes = {}

        self.conn = sqlite3.connect('db/giftcode.sqlite', timeout=30.0, check_same_thread=False)
        self.cursor = self.conn.cursor()
        self.settings_conn = sqlite3.connect('db/settings.sqlite', timeout=30.0, check_same_thread=False)
        self.settings_cursor = self.settings_conn.cursor()

        # Configure SQLite for better concurrent access, avoid DB locks
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA cache_size=10000")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        self.conn.commit()

        self.ssl_context = ssl.create_default_context()
        self.ssl_context.check_hostname = False
        self.ssl_context.verify_mode = ssl.CERT_NONE

        self.logger = logging.getLogger('gift')

        self._api_check_task = asyncio.create_task(self.start_api_check())

    async def start_api_check(self):
        """Start periodic API synchronization with exponential backoff on failures."""
        await asyncio.sleep(60)
        while True:
            if await self.sync_with_api():
                self.current_backoff = self.error_backoff_time
                await asyncio.sleep(random.randint(300, 600))  # random, to spread the load on the API
            else: # Added jitter on failure to prevent thundering herd
                backoff_time = min(self.current_backoff * random.uniform(0.75, 1.25), self.max_backoff_time)
                self.logger.warning(f"API sync failed, backing off for {backoff_time:.1f} seconds")
                await asyncio.sleep(backoff_time)
                self.current_backoff = min(self.current_backoff * 2, self.max_backoff_time)

    async def cog_unload(self):
        """Stops the API check task and closes the databases."""
        self._api_check_task.cancel()
        self.conn.close()
        self.settings_conn.close()

    def _session(self):
        return aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=self.ssl_context), trust_env=True)

    def _headers(self):
        return {**get_headers(), 'Content-Type': 'application/json', 'X-API-Key': self.api_key}

    async def _wait_for_rate_limit(self):
        """Enforce rate limiting between API calls."""
        time_since_last_call = time.time() - self.last_api_call
        if time_since_last_call < self.min_api_call_interval:
            await asyncio.sleep(self.min_api_call_interval - time_since_last_call + random.uniform(0, 0.5))
        self.last_api_call = time.time()

    async def _back_off(self, response, response_text):
        """Waits after an API error, longer when it keeps failing."""
        status, backoff = response.status, self.current_backoff * random.uniform(0.75, 1.25)
        if status == 400:
            # Expected answer for an expired or invalid code, no need to wait
            self.logger.info(f"Code marked invalid on API: {response_text[:100]}")
            return
        if status == 429:
            self.logger.warning(f"Rate limit triggered: {status}")
            backoff = max(self.cloudflare_backoff_time, self.current_backoff) * random.uniform(1.0, 1.5)
        elif status in (502, 503, 504):
            self.logger.warning(f"Server error: {status}")
        else:
            self.logger.error(f"API error: {status}, {response_text[:200]}")
        if status in (429, 502, 503, 504):
            self.current_backoff = min(self.current_backoff * 2, self.max_backoff_time)
        await asyncio.sleep(backoff)

    async def sync_with_api(self):
        """Synchronize gift codes with the API. Returns False when it couldn't be reached."""
        try:
            self.logger.info("Starting API synchronization")
            self.cursor.execute("SELECT giftcode, date, validation_status FROM gift_codes")
            db_codes = {code: (date, status) for code, date, status in self.cursor.fetchall()}

            async with self._session() as session:
                headers = self._headers()
                await self._wait_for_rate_limit()
                async with session.get(self.api_url, headers=headers) as response:
                    response_text = await response.text()
                    if response.status != 200:
                        self.logger.warning(f"API request failed: {response.status}")
                        await self._back_off(response, response_text)
                        return False

                result = json.loads(response_text)
                if 'error' in result or 'detail' in result:
                    self.logger.error(f"API returned error: {result.get('error', result.get('detail'))}")
                    return False

                api_codes, malformed = self._parse_codes(result.get('codes', []))
                if malformed:
                    self.logger.warning(f"Found {len(malformed)} invalid code formats from API")
                for line in malformed:
                    await self._delete_malformed(session, headers, line)

                await self._add_new_codes(api_codes, db_codes)

                # Push our valid codes to the API if they're not already there
                to_push = [(code, date) for code, (date, status) in db_codes.items()
                           if status not in ('invalid', 'pending') and code not in api_codes
                           and not self.push_recently_failed(code)]
                if to_push:
                    self.logger.info(f"Pushing {len(to_push)} validated codes to API")
                for code, date in to_push:
                    try:
                        await self._push_code(session, headers, code, date)
                    except Exception as e:
                        self.logger.exception(f"Error pushing code {code} to API: {e}")
                        await asyncio.sleep(self.error_backoff_time)

            self.logger.info("API synchronization completed successfully")
            return True

        except json.JSONDecodeError as e:
            self.logger.exception(f"JSON decode error: {e}, Response: {response_text[:200]}")
        except aiohttp.ClientError as e:
            self.logger.warning(f"Connection error syncing with Gift Code API: {type(e).__name__}")
        except Exception as e:
            self.logger.exception(f"Unexpected error in sync_with_api: {e}")
        return False

    def _parse_codes(self, lines):
        """({code: date}, malformed lines) from the API's 'CODE dd.mm.yyyy' lines."""
        self.logger.info(f"Received {len(lines)} codes from API")
        codes, malformed = {}, []
        for line in lines:
            try:
                code, date = line.split()
                if not re.match("^[a-zA-Z0-9]+$", code):
                    raise ValueError(code)
                codes[code] = datetime.strptime(date, "%d.%m.%Y")
            except ValueError:
                malformed.append(line)
        return codes, malformed

    async def _delete_malformed(self, session, headers, line):
        try:
            code = line.split()[0] if ' ' in line else line.strip()
            await self._wait_for_rate_limit()
            async with session.delete(self.api_url, json={'code': code}, headers=headers) as response:
                if response.status == 200:
                    self.logger.info(f"Successfully deleted invalid code format: {code}")
                else:
                    self.logger.warning(f"Failed to delete invalid code {code}: {response.status}")
                    await self._back_off(response, await response.text())
        except Exception as e:
            self.logger.exception(f"Error deleting invalid code {line}: {e}")

    async def _add_new_codes(self, api_codes, db_codes):
        """Stores and validates the codes we didn't have yet, and the ones we hold as invalid."""
        new_codes = []
        try:
            deleted = gift_redemption.deleted_codes(self.cursor)
            for code, date in api_codes.items():
                if code not in db_codes:
                    if code in deleted:
                        continue  # an admin deleted it here
                    self.cursor.execute(
                        "INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status) VALUES (?, ?, ?)",
                        (code, date.strftime("%Y-%m-%d"), "pending"))
                    new_codes.append((code, False))
                elif db_codes[code][1] == 'invalid' and not self.delete_recently_refused(code):
                    # API still distributing a code we hold invalid. Don't trust it -
                    # re-validate ourselves; only our own check can confirm a reactivation.
                    new_codes.append((code, True))
            await gift_redemption.execute_with_retry(self.conn.commit)
        except Exception as e:
            self.logger.exception(f"Error storing new codes: {e}")
            return

        if new_codes:
            self.logger.info(f"Added {len(new_codes)} new codes from API - validating...")
        for code, was_invalid in new_codes:
            try:
                await self._validate_new_code(code, was_invalid)
            except Exception as e:
                self.logger.exception(f"Error processing new code {code}: {e}")

    async def _validate_new_code(self, code, was_invalid):
        alliance_ids = []
        gift_operations = self.bot.get_cog('GiftOperations')
        if gift_operations is None:
            self.logger.error("GiftOperations cog not found for validation!")
            is_valid, status = None, f"{theme.deniedIcon} Error"
        else:
            is_valid, validation_msg = await gift_operations.validate_gift_code_immediately(code, "api", force=was_invalid)
            if is_valid:
                self.logger.info(f"API code '{code}' validated successfully")
                status = "✅ Validated"
                if was_invalid:
                    cleared = gift_redemption.clear_redemptions(gift_operations, code, "api")
                    status += f" (🔄 Reactivated - {cleared} cleared)"
                alliance_ids = await gift_redemption.auto_alliance_ids(gift_operations, code)
            elif is_valid is False:
                self.logger.warning(f"API code '{code}' is invalid: {validation_msg}")
                status = f"{theme.deniedIcon} Invalid: {validation_msg}"
            else:
                # Inconclusive (usually the FID's captcha cooldown). Don't rapid-retry here - that just
                # sustains the throttle. The spaced re-validation chain picks it up before the 2h loop.
                self.logger.warning(f"API code '{code}' not conclusively validated yet ({validation_msg}); scheduling spaced re-validation.")
                status = f"{theme.warnIcon} Validating"
                gift_operations.schedule_revalidation(code, "api")

        # A code we already held invalid that didn't re-validate as valid isn't
        # news (avoids re-notifying every sync when the API keeps distributing it).
        if is_valid or not was_invalid:
            await self._announce(code, is_valid, status, len(alliance_ids))

        if alliance_ids:
            self.logger.info(f"Queueing auto-distribution for code {code} to {len(alliance_ids)} alliances")
        for alliance_id in alliance_ids:
            try:
                await gift_redemption.enqueue_redemption(
                    gift_operations, giftcode=code, alliance_id=alliance_id, source='api-auto')
            except Exception as e:
                self.logger.exception(f"Error queueing auto-distribution for code {code} to alliance {alliance_id}: {e}")

    async def _announce(self, code, is_valid, status, auto_count):
        """Tells the global admins and every gift code channel about a new code."""
        parts = [f"{theme.giftIcon} **Gift code:** `{code}`\n**Status:** {status}"]
        if is_valid is None:
            parts.append(gift_redemption.PENDING_REVALIDATION_NOTICE)
        elif is_valid:
            parts.append(f"{theme.refreshIcon} **Automatic redemption:** "
                         + (f"Queued for {count_text(auto_count, 'alliance')}" if auto_count else "Off"))
        announcement = ui_v2.post(
            f"{theme.giftIcon} New Gift Code", *parts, ui_v2.note("Found by the gift code distribution API"),
            color=theme.emColor3 if is_valid else theme.emColor2 if is_valid is False else theme.emColor4)
        await gift_redemption._dm_global_admins(self, announcement)

        self.cursor.execute("SELECT DISTINCT channel_id FROM giftcode_channel")
        for (channel_id,) in self.cursor.fetchall():
            channel = self.bot.get_channel(channel_id)
            if channel is None:
                continue
            try:
                await ui_v2.send(channel, announcement)
            except Exception as e:
                self.logger.warning(f"Failed to send API code notification to channel {channel_id}: {e}")

    async def _push_code(self, session, headers, db_code, db_date):
        """Push one of our validated codes to the API."""
        if await self.check_giftcode(db_code):
            self.logger.info(f"Code {db_code} already exists in API (verified via check)")
            return

        data = {'code': db_code, 'date': datetime.strptime(db_date, "%Y-%m-%d").strftime("%d.%m.%Y")}
        await self._wait_for_rate_limit()
        async with session.post(self.api_url, json=data, headers=headers) as response:
            if response.status == 409:
                self.logger.info(f"Code {db_code} already exists in API")
                return
            if response.status == 200:
                self.logger.info(f"Successfully pushed code {db_code} to API")
                return

            response_text = await response.text()
            if response.status == 400:
                # 400 is the API's answer for a code it holds invalid
                self.logger.info(f"Code {db_code} rejected as invalid by API - updating local status: {response_text[:200]}")
                gift_redemption.mark_code_invalid(self, db_code)
            else:
                # The API couldn't check it (busy, rate limited, down): don't push it again every sync
                self.failed_pushes[db_code] = time.monotonic()
                self.logger.warning(f"Failed to push code {db_code}: {response.status}, {response_text[:200]}. "
                                    f"Next try in {FAILED_PUSH_RETRY_SECONDS // 60} minutes")
            await self._back_off(response, response_text)

    def push_recently_failed(self, giftcode: str) -> bool:
        failed_at = self.failed_pushes.get(giftcode)
        return failed_at is not None and time.monotonic() - failed_at < FAILED_PUSH_RETRY_SECONDS

    def delete_recently_refused(self, giftcode: str) -> bool:
        refused_at = self.refused_deletes.get(giftcode)
        return refused_at is not None and time.monotonic() - refused_at < REFUSED_DELETE_RETRY_SECONDS

    async def add_giftcode(self, giftcode: str):
        """Add a gift code to the API."""
        try:
            if gift_redemption.stored_code_status(self, giftcode) in ('invalid', 'pending'):
                return
            if await self.check_giftcode(giftcode): # Make sure we don't bother API with POST if it's not needed
                self.logger.info(f"Code {giftcode} already exists in API - skipping POST")
                return

            async with self._session() as session:
                data = {'code': giftcode, 'date': datetime.now().strftime("%d.%m.%Y")}
                await self._wait_for_rate_limit()
                async with session.post(self.api_url, json=data, headers=self._headers()) as response:
                    response_text = await response.text()
                    if response.status == 200:
                        if not json.loads(response_text).get('success'):
                            self.logger.warning(f"API didn't confirm success for code {giftcode}: {response_text[:200]}")
                            return
                        self.logger.info(f"Successfully added code {giftcode} to API")
                        self.cursor.execute(
                            "INSERT OR REPLACE INTO gift_codes (giftcode, date, validation_status) VALUES (?, ?, ?)",
                            (giftcode, datetime.now().strftime("%Y-%m-%d"), "validated"))
                        await gift_redemption.execute_with_retry(self.conn.commit)
                    elif response.status == 409:
                        self.logger.info(f"Code {giftcode} already exists in API")
                    else:
                        self.logger.warning(f"Failed to add code {giftcode} to API: {response.status}, {response_text[:200]}")
                        if response.status == 400: # 400 is the API's answer for a code it holds invalid
                            gift_redemption.mark_code_invalid(self, giftcode)
                        await self._back_off(response, response_text)

        except json.JSONDecodeError:
            self.logger.warning(f"Invalid JSON response when adding code {giftcode}: {response_text[:200]}")
        except aiohttp.ClientError as e:
            self.logger.warning(f"Connection error adding code {giftcode} to API: {type(e).__name__}")
        except Exception as e:
            self.logger.exception(f"Unexpected error adding code {giftcode}: {e}")

    async def remove_giftcode(self, giftcode: str):
        """Remove a gift code that this bot's own check found invalid from the API."""
        try:
            if self.delete_recently_refused(giftcode):
                self.logger.info(f"Not asking the API to remove {giftcode} again: it refused recently because the code is still valid")
                return
            if not await self.check_giftcode(giftcode): # Make sure we don't bother API with DELETE if it's not needed
                self.logger.info(f"Code {giftcode} not found in API - no need to remove")
                gift_redemption.mark_code_invalid(self, giftcode)
                return

            self.logger.info(f"Removing invalid code {giftcode} from API")
            async with self._session() as session:
                await self._wait_for_rate_limit()
                async with session.delete(self.api_url, json={'code': giftcode}, headers=self._headers()) as response:
                    response_text = await response.text()
                    if response.status != 200:
                        self.logger.warning(f"Failed to remove code {giftcode} from API: {response.status}, {response_text[:200]}")
                        await self._back_off(response, response_text)
                    elif json.loads(response_text).get('success'):
                        self.logger.info(f"Successfully removed code {giftcode} from API")
                        gift_redemption.mark_code_invalid(self, giftcode)
                    else:
                        self.refused_deletes[giftcode] = time.monotonic()
                        self.logger.warning(
                            f"API refused to remove code {giftcode}, its own check says the code is still valid "
                            f"({response_text[:200]}). This bot's check disagrees; not retrying for "
                            f"{REFUSED_DELETE_RETRY_SECONDS // 3600} hours")

        except json.JSONDecodeError:
            self.logger.warning(f"Invalid JSON response when removing code {giftcode}: {response_text[:200]}")
        except aiohttp.ClientError as e:
            self.logger.warning(f"Connection error removing code {giftcode} from API: {type(e).__name__}")
        except Exception as e:
            self.logger.exception(f"Unexpected error removing code {giftcode}: {e}")

    async def check_giftcode(self, giftcode: str) -> bool:
        """Check if a gift code exists in the API."""
        try:
            async with self._session() as session:
                headers = {**get_headers(), 'X-API-Key': self.api_key}
                await self._wait_for_rate_limit()
                async with session.get(f"{self.api_url}?action=check&giftcode={giftcode}", headers=headers) as response:
                    if response.status == 200:
                        return (await response.json()).get('exists', False)
                    self.logger.warning(f"Failed to check code {giftcode}: {response.status}")
                    await self._back_off(response, await response.text())
        except json.JSONDecodeError:
            self.logger.warning(f"Invalid JSON response when checking code {giftcode}")
        except aiohttp.ClientError as e:
            self.logger.warning(f"Connection error checking code {giftcode} in API: {type(e).__name__}")
        except Exception as e:
            self.logger.exception(f"Unexpected error checking code {giftcode}: {e}")
        return False
