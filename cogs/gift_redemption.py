"""Gift code validation engine, queue system, batch operations, and redemption logic."""

import asyncio
import hashlib
import json
import random
import re
import sqlite3
import time
import traceback
from contextlib import closing
from datetime import datetime, timedelta

import discord
import requests
from requests.adapters import HTTPAdapter

from .alliance_member_edit import new_member_name
from .pimp_my_bot import count_text, plural, theme
from .browser_headers import get_headers
from .process_queue import GIFT_VALIDATE, GIFT_REDEEM, PreemptedException
from . import gift_state_resolver
from . import onnx_lifecycle


async def enqueue_validation(cog, giftcode, source, message=None, channel=None):
    """Enqueue a gift code validation operation in the ProcessQueue."""

    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        cog.logger.error("ProcessQueue cog not available, cannot enqueue validation")
        return

    details = {
        'giftcode': giftcode,
        'source': source,
    }
    if channel:
        details['channel_id'] = channel.id
    if message:
        details['message_id'] = message.id

    process_queue.enqueue(
        action='gift_validate',
        priority=GIFT_VALIDATE,
        details=details,
    )
    cog.logger.info(f"Enqueued validation for code '{giftcode}' (source: {source})")


async def enqueue_redemption(cog, giftcode, alliance_id, source='manual', batch_id=None):
    """Enqueue a gift code redemption operation in the ProcessQueue."""
    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        cog.logger.error("ProcessQueue cog not available, cannot enqueue redemption")
        return

    details = {
        'giftcode': giftcode,
        'source': source,
    }
    if batch_id:
        details['batch_id'] = batch_id

    process_queue.enqueue(
        action='gift_redeem',
        priority=GIFT_REDEEM,
        alliance_id=alliance_id,
        details=details,
    )
    cog.logger.info(f"Enqueued redemption for code '{giftcode}' alliance {alliance_id}")


# Settled for this member; never retry.
CONCLUSIVE_STATUSES = ('SUCCESS', 'RECEIVED', 'SAME TYPE EXCHANGE',
                       'TIME_ERROR', 'CDK_NOT_FOUND', 'USAGE_LIMIT')


def pending_codes_for_member(cog, fid):
    """Still-valid codes this member hasn't conclusively redeemed, newest first."""
    placeholders = ",".join("?" for _ in CONCLUSIVE_STATUSES)
    cog.cursor.execute(f"""
        SELECT g.giftcode FROM gift_codes g
        LEFT JOIN user_giftcodes u ON u.giftcode = g.giftcode AND u.fid = ?
        WHERE g.validation_status != 'invalid'
          AND (u.status IS NULL OR u.status NOT IN ({placeholders}))
        ORDER BY g.date DESC
    """, (fid, *CONCLUSIVE_STATUSES))
    return [row[0] for row in cog.cursor.fetchall()]


def enqueue_member_redemption(cog, fid, nickname=None):
    """Catch one member up on every code they're still owed; returns how many were queued."""
    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        cog.logger.error("ProcessQueue cog not available, cannot enqueue member redemption")
        return 0
    codes = pending_codes_for_member(cog, fid)
    if not codes:
        return 0
    process_queue.enqueue(
        action='gift_redeem_member',
        priority=GIFT_REDEEM,
        details={'fid': fid, 'nickname': nickname, 'codes': codes},
    )
    cog.logger.info(f"Enqueued catch-up redemption of {len(codes)} code(s) for FID {fid} ({nickname})")
    return len(codes)


async def handle_member_redeem_process(cog, process):
    """ProcessQueue handler for gift_redeem_member: redeem every owed code for one member."""
    details = process.get('details') or {}
    fid = details.get('fid')
    codes = details.get('codes') or []
    nickname = details.get('nickname') or fid
    if not fid or not codes:
        cog.logger.error(f"gift_redeem_member process {process['id']} missing fid or codes")
        return

    process_queue = cog.bot.get_cog('ProcessQueue')
    results = {}
    removals, api_checks = [], []
    tried = 0
    for done, giftcode in enumerate(codes, start=1):
        tried = done
        try:
            status = await claim_giftcode_rewards_wos(cog, fid, giftcode, removal_collector=removals,
                                                      api_checks=api_checks)
        except Exception as e:
            cog.logger.exception(f"GiftOps: catch-up redemption failed for FID {fid}/{giftcode}: {e}")
            status = "ERROR"
        results[status] = results.get(status, 0) + 1
        # Persist progress so the Member States screens can show a live line.
        if process_queue:
            process_queue.update_details(process['id'], {**details, 'done': done})
        if status == "STATE_MISMATCH":
            break   # every other code would be rejected for the same state

    try:
        await finish_removals(cog, api_checks, removals, confirm=True)
    except Exception as e:
        cog.logger.exception(f"GiftOps: catch-up for FID {fid} could not finish its state check: {e}")
    summary = ", ".join(f"{count} {status}" for status, count in sorted(results.items()))
    cog.logger.info(f"GiftOps: caught FID {fid} ({nickname}) up on {tried} of {len(codes)} code(s) - {summary}")


# Shown when a new code can't be confirmed yet; schedule_revalidation re-tests it within minutes.
PENDING_REVALIDATION_NOTICE = (
    "⏳ Not confirmed yet. Re-checking automatically; it redeems as soon as it validates."
)

# Backoff (seconds) for re-testing an inconclusive new code, then the 2h loop.
# Never sub-60s: the usual cause is WOS's per-FID captcha cooldown (~60s), and
# retrying sooner just sustains the CAPTCHA_TOO_FREQUENT throttle.
_REVALIDATION_BACKOFFS = [60, 120, 300, 600, 900]


async def handle_gift_validate_process(cog, process):
    """ProcessQueue handler for gift_validate actions."""
    details = process.get('details', {})
    giftcode = details.get('giftcode')
    source = details.get('source', 'unknown')
    channel_id = details.get('channel_id')
    message_id = details.get('message_id')

    if not giftcode:
        cog.logger.error(f"gift_validate process {process['id']} missing giftcode")
        return

    cog.logger.info(f"Processing gift code validation '{giftcode}' from queue (source: {source})")

    # Look up message and channel if IDs were provided
    channel = None
    message = None
    if channel_id:
        channel = cog.bot.get_channel(channel_id)
        if channel and message_id:
            try:
                message = await channel.fetch_message(message_id)
            except Exception:
                message = None

    # A code we hold as 'invalid' that shows up again is a reactivation candidate:
    # re-validate it instead of bailing. Other stored statuses stay "already exists".
    cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
    row = cog.cursor.fetchone()
    if row and row[0] != 'invalid':
        cog.logger.info(f"Code '{giftcode}' already exists in database.")
        if message and channel:
            await _send_existing_code_response(cog, message, giftcode, channel)
        return
    was_invalid = row is not None and row[0] == 'invalid'

    # Show processing message if from channel
    processing_message = None
    if message and channel:
        processing_embed = discord.Embed(
            title=f"{theme.refreshIcon} Processing Gift Code...",
            description=f"Validating `{giftcode}`",
            color=theme.emColor1
        )
        try:
            processing_message = await channel.send(embed=processing_embed)
        except Exception:
            processing_message = None

    # Perform validation (force a live re-probe for a reactivation candidate).
    is_valid, validation_msg = await validate_gift_code_immediately(cog, giftcode, source, force=was_invalid)

    # Handle validation result
    if message and channel:
        await _send_validation_response(cog, message, giftcode, is_valid, validation_msg, processing_message)

    # Valid -> share to API + redeem; inconclusive -> re-test on a short backoff.
    if is_valid:
        if was_invalid:
            # Genuine reactivation: clear old redemptions so members can claim again.
            try:
                cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ?", (giftcode,))
                cog.conn.commit()
                cog.logger.info(f"🔄 REACTIVATION: '{giftcode}' re-validated valid via {source}; cleared old redemption records")
            except Exception as e:
                cog.logger.error(f"Error clearing reactivation history for '{giftcode}': {e}")
        if hasattr(cog, 'api') and cog.api:
            asyncio.create_task(cog.api.add_giftcode(giftcode))
        await _process_auto_use(cog, giftcode)
    elif is_valid is None:
        # Save as validating ('pending' in the DB) so the 2h loop still sees it after a restart.
        try:
            cog.cursor.execute("""
                INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status)
                VALUES (?, date('now'), 'pending')
            """, (giftcode,))
            cog.conn.commit()
        except Exception as e:
            cog.logger.error(f"Could not mark code '{giftcode}' as validating: {e}")
            print(f"Could not mark code '{giftcode}' as validating: {e}")
        schedule_revalidation(cog, giftcode, source)


async def _record_batch_start(cog, batch_id, alliance_id):
    """Mark an alliance as processing in a batch and refresh the progress embed."""
    if not batch_id or batch_id not in cog.redemption_batches:
        return
    batch = cog.redemption_batches[batch_id]
    if alliance_id not in batch['alliances']:
        return
    batch['alliances'][alliance_id]['status'] = 'processing'
    await _update_batch_progress(cog, batch_id)


async def _record_batch_result(cog, batch_id, alliance_id, success):
    """Record one code's completion (success or error) for an alliance in a batch.

    Increments the alliance's code counter, flips its status once all codes are
    done, refreshes the progress embed, and cleans up the batch if every
    alliance is finished.
    """
    if not batch_id or batch_id not in cog.redemption_batches:
        return
    batch = cog.redemption_batches[batch_id]
    alliances = batch['alliances']
    if alliance_id not in alliances:
        return

    total_codes = batch.get('total_codes', 1)
    alliances[alliance_id]['codes_completed'] = alliances[alliance_id].get('codes_completed', 0) + 1
    codes_done = alliances[alliance_id]['codes_completed']

    if not success:
        alliances[alliance_id]['had_error'] = True
    had_error = alliances[alliance_id].get('had_error', False)
    if codes_done >= total_codes:
        alliances[alliance_id]['status'] = 'completed' if not had_error else 'error'
    elif not had_error:
        alliances[alliance_id]['status'] = 'processing'
    else:
        alliances[alliance_id]['status'] = 'error'

    await _update_batch_progress(cog, batch_id)

    if all(info['status'] in ('completed', 'error') for info in alliances.values()):
        del cog.redemption_batches[batch_id]


async def handle_gift_redeem_process(cog, process):
    """ProcessQueue handler for gift_redeem actions."""
    details = process.get('details', {})
    giftcode = details.get('giftcode')
    alliance_id = process.get('alliance_id')
    batch_id = details.get('batch_id')

    if not giftcode or not alliance_id:
        cog.logger.error(f"gift_redeem process {process['id']} missing giftcode or alliance_id")
        return

    cog.logger.info(f"Processing gift code redemption '{giftcode}' for alliance {alliance_id}")

    await _record_batch_start(cog, batch_id, alliance_id)

    try:
        # False means it bailed before redeeming anyone (no channel, invalid
        # code, no members) — record that, don't report a phantom success.
        ok = await use_giftcode_for_alliance(cog, alliance_id, giftcode, process=process)
    except PreemptedException:
        # Let the processor re-queue this process; don't touch batch state
        raise
    except Exception as e:
        cog.logger.exception(f"Error in redemption for alliance {alliance_id}: {e}")
        await _record_batch_result(cog, batch_id, alliance_id, success=False)
        raise

    await _record_batch_result(cog, batch_id, alliance_id, success=bool(ok))


SCAN_MODES = {'now': (6, 2.2), 'auto': (1, 10.0)}   # (members at once, seconds between probes)
AUTO_SCAN_HEADROOM = 10                               # API requests auto-scan leaves for redemption
SAVE_ATTEMPTS = 3


def _auto_should_wait(cog):
    """Auto-scan waits while OCR runs or the shared API budget is nearly spent."""
    if onnx_lifecycle.any_model_in_use():
        return True
    remaining = getattr(cog, "rate_limit_remaining", None)
    started = getattr(cog, "rate_limit_window_started", None)
    return (remaining is not None and remaining < AUTO_SCAN_HEADROOM and started is not None
            and time.time() < started + RATE_LIMIT_WINDOW)


async def save_found_kingdom(cog, fid, kid):
    """Store a found state right away. A locked DB is retried; a lost save costs one rescan."""
    for attempt in range(SAVE_ATTEMPTS):
        try:
            await asyncio.to_thread(gift_state_resolver.set_user_kid, fid, kid)
            return True
        except sqlite3.OperationalError as e:
            cog.logger.warning(f"GiftOps: saving state {kid} for FID {fid} failed "
                               f"(attempt {attempt + 1}/{SAVE_ATTEMPTS}): {e}")
            if attempt + 1 < SAVE_ATTEMPTS:
                await asyncio.sleep(5 * (attempt + 1))
    msg = f"GiftOps: could not save state {kid} for FID {fid}; it will be scanned again"
    cog.logger.error(msg)
    print(msg)
    return False


API_LIMIT_PROGRESS = ("Your API's daily request limit is reached. The scan continues tomorrow with the "
                      "members it hasn't looked up yet.")
API_LIMIT_NOW_RUN = ("Your API's daily request limit is reached. Press Scan These Now again tomorrow, "
                     "or switch State Scan on and it continues by itself.")
API_LIMIT_SCAN_NOW = ("Your API's daily request limit is reached. Press Scan These Now again tomorrow, "
                      "when the limit resets.")


async def store_found_state(cog, fid, kid):
    """Save a found state and catch the member up on missed codes; False when the save failed."""
    if not await save_found_kingdom(cog, fid, kid):
        return False
    try:
        enqueue_member_redemption(cog, fid)
    except Exception as e:
        cog.logger.exception(f"GiftOps: could not queue catch-up for FID {fid}: {e}")
    return True


async def apply_api_state(cog, fid, kid, collector, alliance_id=None):
    """A new state the API found for `fid`: leaving a single-state alliance with Auto-remove on makes
    them a removal candidate in `collector` ('candidate'), anything else is saved ('saved').
    None when the save failed."""
    if alliance_id is None:
        alliance_id = await asyncio.to_thread(gift_state_resolver.get_member_alliance, fid)
    if await asyncio.to_thread(gift_state_resolver.left_alliance_state, alliance_id, kid):
        if await maybe_remove_transferred_member(cog, fid, collector):
            return 'candidate'
    return 'saved' if await store_found_state(cog, fid, kid) else None


async def _ask_api_for_state(cog, fid, collector):
    """('found', kid), ('candidate', None) for an Auto-remove candidate, ('miss', None) once the API
    was asked, ('retry', None) after a DB error, or ('limit', None) when today's request limit
    stopped the lookup."""
    from . import alliance_api_sync
    if not await _still_needs_scan(fid):
        return 'miss', None
    lookup = await alliance_api_sync.lookup_via_bot(cog.bot, fid)
    if lookup.reason == alliance_api_sync.BUDGET_SPENT:
        return 'limit', None
    kid = lookup.kid
    if kid is None:
        return 'miss', None
    try:
        needed, rejected, alliance_id = await asyncio.to_thread(gift_state_resolver.scan_check, fid)
    except sqlite3.Error as e:
        cog.logger.warning(f"GiftOps: could not check FID {fid} after its API lookup: {e}")
        return 'retry', None
    if not needed or kid == rejected:
        return 'miss', None     # fixed meanwhile, or repeats the state the game rejected; the probe decides
    outcome = await apply_api_state(cog, fid, kid, collector, alliance_id)
    if outcome is None:
        return 'retry', None
    return ('found', kid) if outcome == 'saved' else ('candidate', None)


async def _resolve_through_api(cog, details, remaining, found_states, check_yield, save, progress):
    """Place members through Player Sync's API before any probing. Returns the members that may be
    probed: everyone without the API, else only those the API was asked about and couldn't place."""
    from . import alliance_api_sync
    if not await alliance_api_sync.api_available_async():
        return set(remaining)
    checked = details.setdefault('api_checked', [])
    details['limit_reached'] = False
    unasked = [f for f in remaining if f not in checked]
    if unasked:
        await progress.update(unasked[0], f"{theme.hourglassIcon} Looking up `{len(unasked)}` "
                                          f"{plural(len(unasked), 'member')} through your API...")
    removals = []
    try:
        for fid in unasked:
            await check_yield()
            outcome, kid = await _ask_api_for_state(cog, fid, removals)
            if outcome == 'limit':
                details['limit_reached'] = True
                break
            if outcome == 'found':
                remaining.remove(fid)
                progress.checked += 1
                details['resolved'] += 1
                details['api_found'] = details.get('api_found', 0) + 1
                if kid not in found_states:
                    found_states.insert(0, kid)
            elif outcome == 'candidate':
                remaining.remove(fid)
                progress.checked += 1
            elif outcome == 'miss':
                checked.append(fid)
            save()
    finally:
        removed = await _apply_scan_removals(cog, removals)
        details['removed'] = details.get('removed', 0) + removed
        details['kept'] = details.get('kept', 0) + len(removals) - removed
    save()
    cog.logger.info(f"GiftOps: state scan placed {details.get('api_found', 0)} member(s) through the API"
                    + (", daily request limit reached" if details['limit_reached'] else ""))
    return set(checked)


async def _apply_scan_removals(cog, removals):
    """How many were removed. Never lets a removal failure replace the scan's own exception."""
    if not removals:
        return 0
    try:
        return len(await apply_removals(cog, removals, api_confirmed=True))
    except Exception as e:
        cog.logger.exception(f"GiftOps: state scan could not apply its auto-removals: {e}")
        return 0


def _scan_result_lines(details, via_api=""):
    """The counts both scan summaries share; moved members only appear when there are any."""
    lines = [f"{theme.verifiedIcon} **States found:** `{details.get('resolved', 0)}`{via_api}"]
    if details.get('removed'):
        lines.append(f"{theme.transferIcon} **Moved and removed:** `{details['removed']}`")
    if details.get('kept'):
        lines.append(f"{theme.warnIcon} **Moved, but kept:** `{details['kept']}`")
    lines.append(f"{theme.deniedIcon} **Still unknown:** `{details.get('unresolved', 0)}`")
    return "\n".join(lines)


async def _quietly(cog, fn, *args):
    """Scan bookkeeping is best-effort: a locked DB here only costs resume precision."""
    try:
        await asyncio.to_thread(fn, *args)
    except sqlite3.Error as e:
        cog.logger.warning(f"GiftOps: state scan bookkeeping failed ({fn.__name__}): {e}")


class _FixedMeanwhile(Exception):
    """An admin set the member's state while their scan was running."""


async def _still_needs_scan(fid):
    try:
        return await asyncio.to_thread(gift_state_resolver.needs_scan, fid)
    except sqlite3.Error:
        return True  # can't tell; keep scanning rather than drop the member


async def scan_one_member(cog, fid, *, mode, settings, wait_until_idle, prefer, on_progress):
    """Scan one member and store the result at once. Returns the state found or None."""
    if not await _still_needs_scan(fid):
        return None
    _concurrency, pace = SCAN_MODES[mode]
    lo, hi = settings['min'], settings['max']
    start_at = await asyncio.to_thread(gift_state_resolver.get_scan_position, fid)
    if start_at is not None and not lo <= start_at <= hi:
        start_at = None  # the default range moved since it was saved

    async def checkpoint(next_kid):
        if not await _still_needs_scan(fid):
            raise _FixedMeanwhile(fid)
        await _quietly(cog, gift_state_resolver.save_scan_position, fid, next_kid)

    try:
        kid = await gift_state_resolver.resolve_state(
            cog, fid, scan_range=(lo, hi), start_at=start_at, pace=pace,
            wait_until_idle=wait_until_idle, on_progress=on_progress, on_checkpoint=checkpoint,
            prefer=prefer)
    except _FixedMeanwhile:
        cog.logger.info(f"GiftOps: FID {fid} was given a state by hand; stopping its scan")
        return None
    if not await _still_needs_scan(fid):
        return None  # set by hand during the last stretch; never overwrite an admin's value
    if kid is None:
        await _quietly(cog, gift_state_resolver.mark_scan_done, fid)
        return None
    return kid if await store_found_state(cog, fid, kid) else None


class _StateScanProgress:
    """Live 'scanning states' message in each affected alliance's log, edited in place.
    A single member takes ~30 minutes, so without this the job looks hung.

    `posted` maps alliance -> [channel_id, message_id] and lives in the job's details, so a
    resume after a restart or a preemption keeps editing the same message instead of
    posting a new one. `on_post` is called whenever that mapping changes so it gets saved."""

    def __init__(self, cog, total, posted=None, on_post=None, quiet=False):
        self.cog = cog
        self.quiet = quiet      # auto-scan runs often; it reports in State Scan, not the logs
        self.total = total
        self.posted = posted if posted is not None else {}
        self.on_post = on_post
        self.messages = {}      # alliance_id -> discord.Message (this run's cache)
        self.checked = 0

    def _member_info(self, fid):
        try:
            with sqlite3.connect('db/users.sqlite', timeout=30.0) as conn:
                row = conn.execute(
                    "SELECT alliance, nickname FROM users WHERE fid = ?", (fid,)).fetchone()
            return (row[0], row[1] or str(fid)) if row else (None, str(fid))
        except sqlite3.Error:
            return None, str(fid)

    def _channel_id(self, alliance_id):
        try:
            with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
                row = conn.execute(
                    "SELECT channel_id FROM alliance_logs WHERE alliance_id = ?",
                    (alliance_id,)).fetchone()
        except sqlite3.Error:
            return None
        return int(row[0]) if row and row[0] else None

    async def _message_for(self, alliance_id):
        """The live message for this alliance: cached, refetched from the saved id, or new."""
        alliance_id = str(alliance_id)      # alliance ids arrive as TEXT from users.alliance
        if alliance_id in self.messages:
            return self.messages[alliance_id]

        saved = self.posted.get(alliance_id)
        if saved:
            channel = self.cog.bot.get_channel(int(saved[0]))
            if channel is not None:
                try:
                    message = await channel.fetch_message(int(saved[1]))
                    self.messages[alliance_id] = message
                    return message
                except discord.NotFound:
                    pass  # admin deleted it - fall through and post a fresh one

        channel_id = await asyncio.to_thread(self._channel_id, alliance_id)
        channel = self.cog.bot.get_channel(channel_id) if channel_id else None
        if channel is None:
            return None
        message = await channel.send(embed=discord.Embed(
            title=f"{theme.searchIcon} Detecting Member States", description="...",
            color=theme.emColor1))
        self.messages[alliance_id] = message
        self.posted[alliance_id] = [channel.id, message.id]
        if self.on_post:
            self.on_post()
        return message

    async def update(self, fid, body):
        """Post or edit that member's alliance log message with `body`."""
        alliance_id, nickname = await asyncio.to_thread(self._member_info, fid)
        if alliance_id is None or self.quiet:
            return nickname
        embed = discord.Embed(
            title=f"{theme.searchIcon} Detecting Member States",
            description=(
                f"{theme.upperDivider}\n"
                f"{theme.membersIcon} **Members checked:** `{self.checked}/{self.total}`\n"
                f"{body}\n{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        try:
            message = await self._message_for(alliance_id)
            if message is not None:
                await message.edit(embed=embed)
        except Exception as e:
            self.cog.logger.warning(f"GiftOps: could not update scan progress for {alliance_id}: {e}")
        return nickname

    async def finish(self, details):
        """Close out every posted message so none is left mid-scan."""
        embed = discord.Embed(
            title=f"{theme.verifiedIcon} Member State Detection Complete",
            description=(
                f"{theme.upperDivider}\n"
                f"{theme.membersIcon} **Members checked:** `{self.total}`\n"
                f"{_scan_result_lines(details)}\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        for alliance_id in list(self.posted):
            try:
                message = await self._message_for(alliance_id)
                if message is not None:
                    await message.edit(embed=embed)
            except Exception as e:
                self.cog.logger.warning(
                    f"GiftOps: could not close scan progress for {alliance_id}: {e}")


async def handle_state_resolve_process(cog, process):
    """ProcessQueue handler for the state scan. Lowest priority in the bot: yields before
    every probe; each member's resume point lives in users, so even a failed run resumes."""
    process_queue_cog = cog.bot.get_cog('ProcessQueue')
    details = dict(process.get('details') or {})
    mode = details.get('mode', 'now')
    concurrency, _pace = SCAN_MODES[mode]
    settings = await asyncio.to_thread(gift_state_resolver.get_scan_settings)

    if 'remaining' not in details:
        details['remaining'] = await asyncio.to_thread(
            gift_state_resolver.scan_targets, auto=(mode == 'auto'))
        details['total'] = len(details['remaining'])
    details.setdefault('resolved', 0)
    details.setdefault('unresolved', 0)
    details['started'] = True  # tells the menu "paused" apart from "not started yet"

    remaining = list(details['remaining'])
    cog.logger.info(
        f"GiftOps: state scan ({mode}) running - {len(remaining)} of "
        f"{details['total']} member(s) still to check"
    )

    switched_off = stopped_by_admin = False

    async def _check_yield():
        nonlocal switched_off, stopped_by_admin
        if process_queue_cog and process_queue_cog.stop_requested():
            stopped_by_admin = True
            raise gift_state_resolver.StateResolveInterrupted(None)
        if mode == 'auto' and not await asyncio.to_thread(gift_state_resolver.scan_enabled):
            switched_off = True
            raise gift_state_resolver.StateResolveInterrupted(None)
        if process_queue_cog and process_queue_cog.should_preempt():
            raise gift_state_resolver.StateResolveInterrupted(None)

    async def _wait_until_idle():
        await _check_yield()
        if mode != 'auto' or not _auto_should_wait(cog):
            return
        details['waiting'] = True  # shown in the menu while it waits
        _save()
        try:
            while _auto_should_wait(cog):
                await asyncio.sleep(15)
                await _check_yield()
        finally:
            details['waiting'] = False
            _save()

    def _save():
        details['remaining'] = remaining
        if not process_queue_cog:
            return
        try:
            process_queue_cog.update_details(process['id'], details)
        except sqlite3.Error as e:
            cog.logger.warning(f"GiftOps: could not save state scan progress: {e}")

    details.setdefault('progress_msgs', {})
    progress = _StateScanProgress(cog, details['total'], posted=details['progress_msgs'],
                                  on_post=_save, quiet=(mode == 'auto'))
    progress.checked = details['total'] - len(remaining)

    async def _halt(lead_fid):
        """End an interrupted run; raises PreemptedException when it should resume later."""
        if stopped_by_admin:
            await progress.update(
                lead_fid, f"{theme.infoIcon} Stopped by an admin. "
                          f"`{len(remaining)}` {plural(len(remaining), 'member')} still to check.")
            cog.logger.info(f"GiftOps: state scan stopped by an admin - {len(remaining)} member(s) left")
            return
        if switched_off:
            cog.logger.info(f"GiftOps: auto-scan switched off - stopping with "
                            f"{len(remaining)} member(s) left")
            return
        await progress.update(
            lead_fid, f"{theme.infoIcon} Paused while other work runs. "
                      f"`{len(remaining)}` {plural(len(remaining), 'member')} left.")
        cog.logger.info(f"GiftOps: state scan paused for higher-priority work - "
                        f"{len(remaining)} member(s) left")
        raise PreemptedException()

    # Fed to the next wave as first guesses.
    found_states = list(details.get('found_states') or [])

    try:
        may_probe = await _resolve_through_api(cog, details, remaining, found_states, _check_yield, _save,
                                               progress)
    except gift_state_resolver.StateResolveInterrupted:
        details['found_states'] = found_states[:5]
        _save()
        await _halt(remaining[0] if remaining else None)
        return
    details['found_states'] = found_states[:5]
    probing = [f for f in remaining if f in may_probe]

    while probing:
        wave = probing[:concurrency]
        lead_name = await progress.update(
            wave[0], f"{theme.hourglassIcon} Scanning `{len(wave)}` member(s) at once...")

        async def _on_probe(done, of_total, _fid=wave[0], _name=lead_name):
            details['probe'], details['probe_total'] = done, of_total
            _save()
            await progress.update(
                _fid, f"{theme.hourglassIcon} Scanning `{len(wave)}` member(s) at once - "
                      f"`{done}/{of_total}` states checked for **{_name}**")

        results = await asyncio.gather(*(
            scan_one_member(cog, f, mode=mode, settings=settings, wait_until_idle=_wait_until_idle,
                            prefer=found_states, on_progress=_on_probe if f == wave[0] else None)
            for f in wave
        ), return_exceptions=True)

        interrupted = False
        for fid, result in zip(wave, results):
            if isinstance(result, gift_state_resolver.StateResolveInterrupted):
                interrupted = True
                continue                      # stays in `remaining`, resumes from its saved point
            if isinstance(result, BaseException):
                cog.logger.warning(f"GiftOps: state scan failed for FID {fid}: {result}")
                result = None
            remaining.remove(fid)
            probing.remove(fid)
            progress.checked += 1
            if result is None:
                details['unresolved'] += 1
                continue
            details['resolved'] += 1
            if result not in found_states:
                found_states.insert(0, result)

        details['found_states'] = found_states[:5]
        details.pop('probe', None)
        details.pop('probe_total', None)
        _save()

        if interrupted:
            await _halt(wave[0])
            return

        await progress.update(
            wave[0], f"{theme.verifiedIcon} `{details['resolved']}` found, "
                     f"`{details['unresolved']}` still unknown.")

    if details.get('limit_reached') and remaining:
        details['not_looked_up'] = len(remaining)
        _save()
        limit_text = API_LIMIT_NOW_RUN if mode == 'now' else API_LIMIT_PROGRESS
        await progress.update(remaining[0], f"{theme.infoIcon} {limit_text}")
        cog.logger.info(f"GiftOps: state scan ({mode}) stopped at the API's daily request limit - "
                        f"{len(remaining)} member(s) not looked up yet")
        if mode == 'now':
            await _notify_state_resolve_done(cog, details)
        return

    cog.logger.info(
        f"GiftOps: state scan ({mode}) complete - found {details['resolved']}, "
        f"removed {details.get('removed', 0)}, kept {details.get('kept', 0)}, "
        f"still unknown {details['unresolved']}, of {details['total']} member(s)"
    )
    await progress.finish(details)
    if mode == 'now':
        await _notify_state_resolve_done(cog, details)


async def _notify_state_resolve_done(cog, details):
    """DM global admins the outcome - the scan runs for hours, nobody is watching a screen."""
    if not details.get('total'):
        return
    unresolved = details.get('unresolved', 0)
    used_api = 'api_checked' in details
    unknown = ("Your API and the scan couldn't place the members still unknown. They may have left "
               "the game or be in a state outside the scan range." if used_api else
               "Members still unknown have either left the game or are in a state outside the scan range.")
    tail = (
        f"\n\n{theme.infoIcon} {unknown} Remove them, widen the range under **State Scan**, "
        f"or set a state by hand under **Members to Fix**."
        if unresolved else ""
    )
    via_api = f" ({details.get('api_found', 0)} through your API)" if used_api else ""
    waiting = details.get('not_looked_up', 0) if details.get('limit_reached') else 0
    if waiting:
        tail += (f"\n\n{theme.infoIcon} Your API's daily request limit was reached, so `{waiting}` "
                 f"{plural(waiting, 'member')} weren't looked up yet. Press **Scan These Now** "
                 f"again tomorrow, or switch **State Scan** on and it continues by itself.")
    embed = discord.Embed(
        title=f"{theme.verifiedIcon} State Scan Finished",
        description=(
            f"Checked {count_text(details['total'], 'member')} "
            f"with a missing or wrong state.\n\n"
            f"{theme.upperDivider}\n"
            f"{_scan_result_lines(details, via_api)}\n"
            f"{theme.lowerDivider}{tail}"
        ),
        color=theme.emColor1,
    )
    try:
        await _dm_global_admins(cog, embed)
    except Exception as e:
        cog.logger.exception(f"GiftOps: could not DM the state scan result: {e}")


async def _send_existing_code_response(cog, message, giftcode, channel):
    """Send response for existing gift code."""
    reply_embed = discord.Embed(title=f"{theme.infoIcon} Gift Code Already Known", color=theme.emColor1)
    reply_embed.description = (
        f"**Gift Code Details**\n{theme.upperDivider}\n"
        f"{theme.userIcon} **Sender:** {message.author.mention}\n"
        f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
        f"{theme.editListIcon} **Status:** Already in database.\n"
        f"{theme.lowerDivider}\n"
    )
    await channel.send(embed=reply_embed)

    try:
        await message.add_reaction(theme.infoIcon)
    except (discord.Forbidden, discord.NotFound):
        pass


async def _send_validation_response(cog, message, giftcode, is_valid, validation_msg, processing_message=None):
    """Send validation response to channel."""
    if is_valid:
        reply_embed = discord.Embed(title=f"{theme.verifiedIcon} Gift Code Validated", color=theme.emColor3)
        reply_embed.description = (
            f"**Gift Code Details**\n{theme.upperDivider}\n"
            f"{theme.userIcon} **Sender:** {message.author.mention}\n"
            f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
            f"{theme.verifiedIcon} **Status:** {validation_msg}\n"
            f"{theme.lowerDivider}\n"
        )
        reaction = f"{theme.verifiedIcon}"
    elif is_valid is False:
        reply_embed = discord.Embed(title=f"{theme.deniedIcon} Invalid Gift Code", color=theme.emColor2)
        reply_embed.description = (
            f"**Gift Code Details**\n{theme.upperDivider}\n"
            f"{theme.userIcon} **Sender:** {message.author.mention}\n"
            f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
            f"{theme.deniedIcon} **Status:** {validation_msg}\n"
            f"{theme.editListIcon} **Action:** Code not added to database\n"
            f"{theme.lowerDivider}\n"
        )
        reaction = f"{theme.deniedIcon}"
    else:
        reply_embed = discord.Embed(title=f"{theme.warnIcon} Gift Code Added (Validating)", color=discord.Color.yellow())
        reply_embed.description = (
            f"**Gift Code Details**\n{theme.upperDivider}\n"
            f"{theme.userIcon} **Sender:** {message.author.mention}\n"
            f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
            f"{theme.warnIcon} **Status:** {validation_msg}\n"
            f"\n{PENDING_REVALIDATION_NOTICE}\n"
            f"{theme.lowerDivider}\n"
        )
        reaction = theme.warnIcon

    if processing_message:
        await processing_message.edit(embed=reply_embed)
    else:
        await message.channel.send(embed=reply_embed)

    try:
        await message.add_reaction(reaction)
    except (discord.Forbidden, discord.NotFound):
        pass


async def _process_auto_use(cog, giftcode):
    """Process auto-use for valid gift codes."""
    cog.cursor.execute("SELECT alliance_id FROM giftcodecontrol WHERE status = 1 ORDER BY priority ASC, alliance_id ASC")
    auto_alliances = cog.cursor.fetchall()

    if auto_alliances:
        cog.logger.info(f"Queueing auto-use for {len(auto_alliances)} alliances for code '{giftcode}'")
        for alliance in auto_alliances:
            await enqueue_redemption(cog, giftcode=giftcode, alliance_id=alliance[0], source='auto')


async def _dm_global_admins(cog, embed):
    """DM `embed` to every global admin; per-admin failures are logged, not raised."""
    try:
        cog.settings_cursor.execute("SELECT id FROM admin WHERE is_initial = 1")
        admin_ids = [row[0] for row in cog.settings_cursor.fetchall()]
    except Exception:
        admin_ids = []
    for admin_id in admin_ids:
        try:
            admin_user = await cog.bot.fetch_user(admin_id)
            if admin_user:
                await admin_user.send(embed=embed)
        except Exception as e:
            cog.logger.exception(f"Error DMing admin {admin_id}: {e}")


async def start_auto_redemption(cog, giftcode, auto_alliances, *, source):
    """Redeem a freshly-validated pending code and DM admins. Shared by the 2h loop
    and the backoff retry; deduped so a code only auto-redeems once."""
    if not auto_alliances:
        return
    if not hasattr(cog, '_auto_redeem_started'):
        cog._auto_redeem_started = set()
    if giftcode in cog._auto_redeem_started:
        cog.logger.info(f"GiftOps: auto-redemption already started for '{giftcode}'; skipping duplicate ({source})")
        return
    cog._auto_redeem_started.add(giftcode)

    cog.logger.info(f"GiftOps: Triggering auto-redemption for code '{giftcode}' to {len(auto_alliances)} alliances ({source})")
    for alliance in auto_alliances:
        try:
            await enqueue_redemption(cog, giftcode=giftcode, alliance_id=alliance[0], source=source)
        except Exception as e:
            cog.logger.exception(f"Error queueing auto-redemption for code {giftcode} to alliance {alliance[0]}: {e}")

    await _dm_global_admins(cog, discord.Embed(
        title=f"{theme.verifiedIcon} Auto-Redemption Started",
        description=f"Code `{giftcode}` has been validated and auto-redemption is now starting for {len(auto_alliances)} alliance(s).",
        color=theme.emColor3,
        timestamp=datetime.now(),
    ))


async def _revalidation_loop(cog, giftcode, source):
    """Re-test an inconclusive new code on a bounded backoff so it redeems within minutes
    instead of waiting up to 2h. Best-effort: a restart drops the chain; the 2h loop covers it."""
    try:
        for delay in _REVALIDATION_BACKOFFS:
            await asyncio.sleep(delay)

            # Stop if another path already resolved it.
            try:
                cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
                row = cog.cursor.fetchone()
            except Exception:
                row = None
            if row and row[0] in ('validated', 'invalid'):
                cog.logger.info(f"GiftOps: '{giftcode}' already {row[0]}; stopping re-validation.")
                return

            cog.logger.info(f"GiftOps: re-validating pending code '{giftcode}' ({source})")
            try:
                is_valid, msg = await validate_gift_code_immediately(cog, giftcode, source=f"{source}-retry")
            except Exception as e:
                cog.logger.exception(f"GiftOps: error re-validating '{giftcode}': {e}")
                continue

            if is_valid and "already validated" not in (msg or ""):
                # Fresh validation: distribute then redeem.
                if hasattr(cog, 'api') and cog.api:
                    asyncio.create_task(cog.api.add_giftcode(giftcode))
                try:
                    cog.cursor.execute("SELECT alliance_id FROM giftcodecontrol WHERE status = 1 ORDER BY priority ASC, alliance_id ASC")
                    auto_alliances = cog.cursor.fetchall() or []
                except Exception:
                    auto_alliances = []
                await start_auto_redemption(cog, giftcode, auto_alliances, source=f"{source}-retry")
                return
            if is_valid is False:
                return  # already marked invalid
            # else: still inconclusive, wait for the next step

        cog.logger.info(f"GiftOps: '{giftcode}' still inconclusive after near-term retries; leaving for the periodic loop.")
    finally:
        tasks = getattr(cog, '_revalidation_tasks', None)
        if isinstance(tasks, dict):
            tasks.pop(giftcode, None)


def schedule_revalidation(cog, giftcode, source="unknown"):
    """Start a deduped backoff re-validation chain for a code left pending."""
    if not hasattr(cog, '_revalidation_tasks'):
        cog._revalidation_tasks = {}
    existing = cog._revalidation_tasks.get(giftcode)
    if existing and not existing.done():
        return
    cog._revalidation_tasks[giftcode] = asyncio.create_task(_revalidation_loop(cog, giftcode, source))
    cog.logger.info(f"GiftOps: scheduled near-term re-validation for '{giftcode}' ({source})")


async def get_queue_status(cog):
    """Get current queue status from the ProcessQueue cog.

    Returns a dict with `queue_length` (total queued) and `queue_by_code`
    (per-gift-code breakdown of queued operations).
    """
    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        return {'queue_length': 0, 'queue_by_code': {}}

    queue_size = process_queue.get_queue_info()['queue_size']

    # Build per-code breakdown across gift_validate and gift_redeem actions
    queue_by_code = {}
    position = 1
    for action in ('gift_validate', 'gift_redeem'):
        for proc in process_queue.get_queued_processes_by_action(action):
            details = proc.get('details', {})
            code = details.get('giftcode', 'unknown')
            queue_by_code.setdefault(code, []).append({
                'position': position,
                'alliance_id': proc.get('alliance_id'),
                'source': details.get('source', 'unknown'),
            })
            position += 1

    return {
        'queue_length': queue_size,
        'queue_by_code': queue_by_code,
    }


async def add_manual_redemption_to_queue(cog, giftcodes, alliance_ids, interaction):
    """Add manual redemption requests to ProcessQueue.

    Args:
        giftcodes: Single gift code string or list of gift codes
        alliance_ids: List of alliance IDs
        interaction: Discord interaction for progress messages
    """
    # Normalize giftcodes to list
    if isinstance(giftcodes, str):
        giftcodes = [giftcodes]

    queue_positions = []
    total_redemptions = len(giftcodes) * len(alliance_ids)

    # Create batch for multiple redemptions
    batch_id = None
    if total_redemptions > 1 and interaction:
        import uuid
        batch_id = str(uuid.uuid4())

        # Get alliance names for the batch
        alliances_info = {}
        for aid in alliance_ids:
            cog.alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (aid,))
            result = cog.alliance_cursor.fetchone()
            name = result[0] if result else f"Alliance {aid}"
            alliances_info[aid] = {'name': name, 'status': 'pending', 'codes_completed': 0}

        # Send initial consolidated progress message
        embed = _build_batch_progress_embed(giftcodes, alliances_info)
        progress_message = await interaction.followup.send(embed=embed, ephemeral=True)

        # Store batch info
        cog.redemption_batches[batch_id] = {
            'message': progress_message,
            'alliances': alliances_info,
            'giftcodes': giftcodes,
            'total_codes': len(giftcodes)
        }

    # Queue order: Alliance 1 -> all codes, then Alliance 2 -> all codes, etc.
    for alliance_id in alliance_ids:
        for giftcode in giftcodes:
            await enqueue_redemption(
                cog,
                giftcode=giftcode,
                alliance_id=alliance_id,
                source='manual',
                batch_id=batch_id,
            )

            queue_status = await get_queue_status(cog)
            queue_positions.append(queue_status['queue_length'])

    return queue_positions


def _build_batch_progress_embed(giftcodes, alliances_info, total_codes=None):
    """Build the consolidated progress embed for batch redemption."""
    # Handle both single code (string) and multiple codes (list)
    if isinstance(giftcodes, str):
        giftcodes = [giftcodes]

    if total_codes is None:
        total_codes = len(giftcodes)

    lines = []
    for aid, info in alliances_info.items():
        status = info['status']
        codes_completed = info.get('codes_completed', 0)

        if status == 'pending':
            icon = f"{theme.timeIcon}"
        elif status == 'processing':
            icon = f"{theme.refreshIcon}"
        elif status == 'completed':
            icon = f"{theme.verifiedIcon}"
        elif status == 'error':
            icon = f"{theme.deniedIcon}"
        else:
            icon = f"{theme.timeIcon}"

        # Show code progress for multi-code batches
        if total_codes > 1:
            lines.append(f"{icon} **{info['name']}** ({codes_completed}/{total_codes} codes)")
        else:
            lines.append(f"{icon} **{info['name']}**")

    completed_alliances = sum(1 for info in alliances_info.values() if info['status'] == 'completed')
    total_alliances = len(alliances_info)

    # Build description based on single or multiple codes
    if total_codes > 1:
        code_display = f"ALL ({total_codes} codes)"
    else:
        code_display = f"`{giftcodes[0]}`"

    embed = discord.Embed(
        title=f"{theme.giftIcon} Batch Redemption Progress",
        description=f"**Gift Code{'s' if total_codes > 1 else ''}:** {code_display}\n**Progress:** {completed_alliances}/{total_alliances} alliances\n\n" + "\n".join(lines),
        color=theme.emColor3 if completed_alliances == total_alliances else discord.Color.blue()
    )
    return embed


async def _update_batch_progress(cog, batch_id):
    """Update the batch progress message."""
    if batch_id not in cog.redemption_batches:
        return

    batch = cog.redemption_batches[batch_id]
    giftcodes = batch.get('giftcodes', batch.get('giftcode', []))
    total_codes = batch.get('total_codes', 1)
    embed = _build_batch_progress_embed(giftcodes, batch['alliances'], total_codes)

    try:
        await batch['message'].edit(embed=embed)
    except Exception as e:
        cog.logger.warning(f"Failed to update batch progress message: {e}")


# Conclusive validation outcomes: the API gave a definitive verdict on the code.
VALID_REDEEM_STATUSES = ("SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE", "TOO_SMALL_SPEND_MORE", "TOO_POOR_SPEND_MORE")
INVALID_REDEEM_STATUSES = ("TIME_ERROR", "CDK_NOT_FOUND", "USAGE_LIMIT")
CONCLUSIVE_REDEEM_STATUSES = VALID_REDEEM_STATUSES + INVALID_REDEEM_STATUSES

# Min seconds between validation probes on the same FID.
VALIDATION_FID_INTERVAL = 3.0

# The per-IP budget is shared by every redemption from this host, and on shared or panel
# hosting by other tenants' bots too, so a 429 pauses every claim rather than one member.
# The per-FID throttle (TOO FREQUENT, 40019) is unrelated and still parks only its member.
RATE_LIMIT_FALLBACK_COOLDOWN = 60.0
# The budget refills a fixed 60s after the window's first request, so a spent budget waits
# out the remainder of the window. The endpoint sends no Retry-After or reset of its own.
RATE_LIMIT_WINDOW = 61.0


def _header_seconds(value):
    """A Retry-After / reset header as seconds from now; epoch stamps convert, junk is None."""
    try:
        seconds = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if seconds > 1_000_000_000:  # an absolute epoch rather than a delta
        seconds -= time.time()
    return seconds if seconds > 0 else None


def rate_limit_delay(response, window_started=None) -> float:
    """How long to wait: the server's own headers first, else the rest of the window."""
    headers = getattr(response, "headers", {}) or {}
    for name in ("Retry-After", "X-RateLimit-Reset"):
        seconds = _header_seconds(headers.get(name))
        if seconds is not None:
            return seconds
    if window_started:
        return max(0.0, window_started + RATE_LIMIT_WINDOW - time.time())
    return RATE_LIMIT_FALLBACK_COOLDOWN


def note_rate_limit(cog, response) -> None:
    """Record the budget the server reports, and pause every claim when it's gone."""
    headers = getattr(response, "headers", {}) or {}
    previous = getattr(cog, "rate_limit_remaining", None)
    for attr, name in (("rate_limit_limit", "X-RateLimit-Limit"),
                       ("rate_limit_remaining", "X-RateLimit-Remaining")):
        try:
            setattr(cog, attr, int(headers[name]))
        except (KeyError, TypeError, ValueError):
            pass

    # A budget that went up means the window rolled; time the next one from here.
    current = getattr(cog, "rate_limit_remaining", None)
    if current is not None and (previous is None or current > previous):
        cog.rate_limit_window_started = time.time()

    status_code = getattr(response, "status_code", 200)
    spent = str(headers.get("X-RateLimit-Remaining", "")).strip() == "0"  # this response, not a stale one
    if status_code != 429 and not spent:
        return
    delay = rate_limit_delay(response, getattr(cog, "rate_limit_window_started", None))
    cog.rate_limit_pause_until = time.time() + delay
    cog.logger.warning(
        f"GiftOps: gift API rate limit hit (HTTP {status_code}, "
        f"limit={getattr(cog, 'rate_limit_limit', '?')}, "
        f"remaining={getattr(cog, 'rate_limit_remaining', '?')}) - "
        f"pausing all redemption for {delay:.0f}s")


def named_members(rows) -> list:
    """Member rows with a usable name; a blank one would break the run's summary."""
    return [(fid, new_member_name(nickname, fid)) for fid, nickname in rows]


def rate_limit_wait(cog) -> float:
    """Seconds left on the shared pause, 0 when redemption may proceed."""
    return max(0.0, getattr(cog, "rate_limit_pause_until", 0.0) - time.time())


async def await_rate_limit(cog) -> None:
    wait = rate_limit_wait(cog)
    if wait > 0:
        await asyncio.sleep(wait)


async def serialized_validation_claim(cog, fid, giftcode):
    """Serialized, per-FID rate-spaced validation redeem. New-code validations run
    through here and take priority - the periodic loop yields while any are pending."""
    cog._priority_validation_pending = getattr(cog, '_priority_validation_pending', 0) + 1
    try:
        async with cog._validation_lock:
            stamps = cog._last_validation_claim_by_fid
            wait = VALIDATION_FID_INTERVAL - (time.monotonic() - stamps.get(str(fid), 0.0))
            if wait > 0:
                cog.logger.info(f"GiftOps: spacing validation for '{giftcode}' on FID {fid} - waiting {wait:.0f}s")
                await asyncio.sleep(wait)
            try:
                return await claim_giftcode_rewards_wos(cog, fid, giftcode, skip_cache=True)
            finally:
                now = time.monotonic()
                stamps[str(fid)] = now
                # Prune stale entries so the per-FID dict can't grow unbounded over time.
                for k in [k for k, v in stamps.items() if now - v > VALIDATION_FID_INTERVAL * 2]:
                    del stamps[k]
    finally:
        cog._priority_validation_pending -= 1


async def get_user_kid(cog, fid):
    """The player's stored state (kid); falls back to the configured test FID's state."""
    def _query():
        with sqlite3.connect('db/users.sqlite', timeout=30.0) as conn:
            row = conn.execute("SELECT kid FROM users WHERE fid = ?", (fid,)).fetchone()
        if row and row[0] is not None:
            return row[0]
        with sqlite3.connect('db/settings.sqlite', timeout=30.0) as sconn:
            trow = sconn.execute(
                "SELECT kid FROM test_fid_settings WHERE test_fid = ? ORDER BY id DESC LIMIT 1",
                (str(fid),)).fetchone()
        return trow[0] if trow and trow[0] is not None else None
    # DB errors must propagate (not collapse to a false NO_STATE) - caller maps them to DB_UNAVAILABLE.
    return await asyncio.to_thread(_query)


async def resolve_periodic_validation_fid(cog):
    """Validation ID for the periodic loop; one with no state on file is swapped for a member that has one."""
    fid, source = await cog.get_validation_fid()
    if await get_user_kid(cog, fid) is not None:
        return fid, source
    alts = await get_alt_validation_fids(cog, exclude={fid}, limit=1)
    if not alts:
        cog.logger.warning(f"GiftOps: Validation ID {fid} has no state on file and no alliance member has one; skipping periodic validation.")
        return None, source
    cog.logger.warning(f"GiftOps: Validation ID {fid} has no state on file; validating with member ID {alts[0]} instead.")
    return alts[0], "alliance_member"


async def get_alt_validation_fids(cog, exclude, limit=3):
    """Random alliance-member FIDs to validate with when the primary FID is dead.
    Only members with a known state (kid) — redemption needs it now."""
    def _query():
        with sqlite3.connect('db/users.sqlite', timeout=30.0) as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT fid FROM users WHERE alliance IS NOT NULL AND alliance != '' "
                "AND kid IS NOT NULL ORDER BY RANDOM() LIMIT ?",
                (limit + len(exclude),),
            )
            return [row[0] for row in cursor.fetchall()]
    try:
        fids = await asyncio.to_thread(_query)
    except Exception as e:
        cog.logger.warning(f"GiftOps: could not fetch alternate validation FIDs: {e}")
        return []
    excl = {str(e) for e in exclude}
    return [f for f in fids if str(f) not in excl][:limit]


async def validate_gift_code_immediately(cog, giftcode, source="unknown", force=False):
    """Validate a code against the live game API. Returns (is_valid, message).
    force=True re-probes even a code already stored as validated/invalid (reactivation)."""
    try:
        # Clean the gift code
        giftcode = cog.clean_gift_code(giftcode)

        # Get the best ID for validation
        validation_fid, fid_source = await cog.get_validation_fid()

        cog.logger.info(f"Validating gift code '{giftcode}' from {source} using {fid_source} ID: {validation_fid}")

        # Short-circuit on a known verdict unless forced to re-probe (e.g. reactivation).
        if not force:
            cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
            existing = cog.cursor.fetchone()
            if existing:
                status = existing[0]
                if status == 'invalid':
                    cog.logger.info(f"Gift code '{giftcode}' already marked as invalid")
                    return False, "Code already marked as invalid"
                elif status == 'validated':
                    cog.logger.info(f"Gift code '{giftcode}' already validated")
                    return True, "Code already validated"

        # Perform validation through the serialized, rate-spaced gate so concurrent
        # immediate/backoff chains don't collide on the test FID's captcha cooldown.
        status = await serialized_validation_claim(cog, validation_fid, giftcode)

        # If the primary FID gave no definitive verdict (usually a persistent per-FID
        # captcha throttle), rotate to fresh member FIDs that aren't throttled so a
        # valid code gets confirmed now instead of parking as "Validating".
        if status not in CONCLUSIVE_REDEEM_STATUSES:
            for alt_fid in await get_alt_validation_fids(cog, exclude={validation_fid}):
                cog.logger.info(f"Validation of '{giftcode}' inconclusive on FID {validation_fid} ({status}); retrying with member FID {alt_fid}")
                status = await serialized_validation_claim(cog, alt_fid, giftcode)
                if status in CONCLUSIVE_REDEEM_STATUSES:
                    break

        # Handle validation results
        if status in VALID_REDEEM_STATUSES:
            # Valid code - mark as validated
            cog.cursor.execute("""
                INSERT OR REPLACE INTO gift_codes (giftcode, date, validation_status)
                VALUES (?, date('now'), 'validated')
            """, (giftcode,))
            cog.conn.commit()

            # These statuses mean the code is valid but has requirements
            if status in ["TOO_SMALL_SPEND_MORE", "TOO_POOR_SPEND_MORE"]:
                validation_msg = f"Code validated (has requirements)"
                cog.logger.info(f"Gift code '{giftcode}' is valid but has requirements: {status}")
            else:
                validation_msg = f"Code validated successfully ({status})"
                cog.logger.info(f"Gift code '{giftcode}' validated successfully using {fid_source} ID")

            return True, validation_msg

        elif status in INVALID_REDEEM_STATUSES:
            # Invalid code - mark as invalid
            mark_code_invalid(cog, giftcode)

            reason_map = {
                "TIME_ERROR": "Code has expired",
                "CDK_NOT_FOUND": "Code not found or incorrect",
                "USAGE_LIMIT": "Usage limit reached"
            }
            reason = reason_map.get(status, f"Invalid ({status})")

            cog.logger.warning(f"Gift code '{giftcode}' is invalid: {reason}")

            # Remove from API if needed
            if hasattr(cog, 'api') and cog.api:
                asyncio.create_task(cog.api.remove_giftcode(giftcode, from_validation=True))

            return False, reason

        else: # Other statuses - don't mark as invalid yet
            cog.logger.warning(f"Gift code '{giftcode}' validation returned: {status}")
            return None, f"Validation inconclusive ({status})"

    except Exception as e:
        cog.logger.exception(f"Error validating gift code '{giftcode}': {e}")
        return None, f"Validation error: {str(e)}"


def encode_data(cog, data):
    secret = cog.wos_encrypt_key
    sorted_keys = sorted(data.keys())
    encoded_data = "&".join(
        [
            f"{key}={json.dumps(data[key]) if isinstance(data[key], dict) else data[key]}"
            for key in sorted_keys
        ]
    )
    sign = hashlib.md5(f"{encoded_data}{secret}".encode()).hexdigest()
    return {"sign": sign, **data}


# Bidi isolates so RTL names (Arabic/Hebrew) don't flip surrounding LTR text.
# LRI/PDI: force each name line to LTR base so RTL names (Arabic/Hebrew)
# left-align in the list instead of drifting to the right edge.
_LRI = chr(0x2066)
_PDI = chr(0x2069)
_LRM = chr(0x200E)  # strong LTR mark; left-aligns a line that contains RTL text


def _iso(text) -> str:
    return f"{_LRI}{text}{_PDI}"


def get_summary_settings(cog, alliance_id):
    """Per-alliance redemption-summary config; None-safe, defaults to disabled."""
    try:
        cog.settings_cursor.execute(
            "SELECT enabled, show_success, show_already, show_failed "
            "FROM redemption_summary_settings WHERE alliance_id = ?",
            (alliance_id,),
        )
        row = cog.settings_cursor.fetchone()
    except Exception:
        return {"enabled": 0, "success": 0, "already": 0, "failed": 0}
    if not row:
        return {"enabled": 0, "success": 0, "already": 0, "failed": 0}
    return {"enabled": row[0], "success": row[1], "already": row[2], "failed": row[3]}


def set_summary_settings(cog, alliance_id, *, enabled=None, success=None, already=None, failed=None):
    cur = get_summary_settings(cog, alliance_id)
    enabled = cur["enabled"] if enabled is None else int(enabled)
    success = cur["success"] if success is None else int(success)
    already = cur["already"] if already is None else int(already)
    failed = cur["failed"] if failed is None else int(failed)
    cog.settings_cursor.execute(
        "INSERT INTO redemption_summary_settings "
        "(alliance_id, enabled, show_success, show_already, show_failed) VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(alliance_id) DO UPDATE SET enabled = excluded.enabled, "
        "show_success = excluded.show_success, show_already = excluded.show_already, "
        "show_failed = excluded.show_failed",
        (alliance_id, enabled, success, already, failed),
    )
    cog.settings_conn.commit()


def _summary_names_block(names, limit=1024, overflow="see Redemption History") -> str:
    """One name per line, truncated to fit `limit` chars, with an overflow pointer."""
    out, used = [], 0
    for n in names:
        need = len(n) + 2  # + newline + LRM
        if used + need > limit - 45:  # reserve room for the overflow note
            break
        # LRM start keeps Discord left-aligning lines with RTL (Arabic) names;
        # LRI/PDI isolation alone doesn't set line direction.
        out.append(_LRM + n)
        used += need
    text = "\n".join(out)
    more = len(names) - len(out)
    if more > 0:
        text += f"\n…and {more} more - {overflow}"
    return text


async def post_redemption_summary(cog, channel, alliance_id, alliance_name, giftcode,
                                  successful_users, already_used_users, failed_users_dict):
    """Post the opt-in per-alliance summary as up to three static, silent messages
    (Redeemed / Already Redeemed / Failed). Separate messages so each gets its own
    embed budget; silent so they don't ping alongside the redemption progress post.
    No buttons - it's a persistent public log; the filterable per-player view is the
    on-demand, in-menu Redemption History screen."""
    if channel is None:
        return
    s = get_summary_settings(cog, alliance_id)
    if not s or not s["enabled"]:
        return

    head = f"Alliance: **{alliance_name}**"

    async def _post(embed):
        try:
            try:
                await channel.send(embed=embed, silent=True)
            except TypeError:  # older discord.py without silent=
                await channel.send(embed=embed)
        except Exception as e:
            cog.logger.exception(f"GiftOps: Error posting redemption summary for {alliance_id}: {e}")

    if s["success"] and successful_users:
        block = _summary_names_block([_iso(n) for n in successful_users], 3800)
        await _post(discord.Embed(
            title=f"{theme.verifiedIcon} Redeemed - {giftcode} ({len(successful_users)})",
            description=f"{head}\n\n{block}", color=theme.emColor3))

    if s["already"] and already_used_users:
        block = _summary_names_block([_iso(n) for n in already_used_users], 3800)
        await _post(discord.Embed(
            title=f"{theme.giftIcon} Already Redeemed - {giftcode} ({len(already_used_users)})",
            description=f"{head}\n\n{block}", color=theme.emColor1))

    if s["failed"] and failed_users_dict:
        by_reason = {}
        for fid, (nick, reason, _cycles) in failed_users_dict.items():
            by_reason.setdefault(reason, []).append(f"{_iso(nick)} ({fid})")
        embed = discord.Embed(
            title=f"{theme.deniedIcon} Failed - {giftcode} ({len(failed_users_dict)})",
            description=head, color=theme.emColor2)
        total = len(head)
        for reason, names in sorted(by_reason.items(), key=lambda kv: len(kv[1]), reverse=True):
            value = _summary_names_block(names, 1024)
            if len(embed.fields) >= 24 or total + len(reason) + len(value) > 5800:
                embed.add_field(name="…", value="More players listed in Redemption History.", inline=False)
                break
            embed.add_field(name=f"{theme.deniedIcon} {reason}", value=value, inline=False)
            total += len(reason) + len(value)
        await _post(embed)


def batch_insert_user_giftcodes(cog, user_giftcode_data):
    """Batch upsert per-account redemption results (success and failure).

    Never downgrades an existing SUCCESS/RECEIVED/SAME TYPE EXCHANGE to a later
    failure (an account that succeeded on retry stays successful), and refreshes
    last_attempt_at so the redeem-results viewer can show when it last ran.
    """
    if not user_giftcode_data:
        return

    ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    rows = [(fid, giftcode, status, ts) for (fid, giftcode, status) in user_giftcode_data]
    try:
        cog.cursor.executemany("""
            INSERT INTO user_giftcodes (fid, giftcode, status, last_attempt_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(fid, giftcode) DO UPDATE SET
                status = excluded.status,
                last_attempt_at = excluded.last_attempt_at
            WHERE user_giftcodes.status NOT IN ('SUCCESS', 'RECEIVED', 'SAME TYPE EXCHANGE')
        """, rows)

        cog.conn.commit()
        cog.logger.info(f"GiftOps: Recorded {len(rows)} user giftcode result(s)")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in batch_insert_user_giftcodes: {e}")
        cog.conn.rollback()


def batch_update_gift_codes_validation(cog, giftcodes_to_validate):
    """Batch update gift codes validation status."""
    if not giftcodes_to_validate:
        return

    try:
        validation_data = [(giftcode,) for giftcode in giftcodes_to_validate]
        cog.cursor.executemany("""
            UPDATE gift_codes
            SET validation_status = 'validated'
            WHERE giftcode = ? AND validation_status = 'pending'
        """, validation_data)

        cog.conn.commit()
        updated_count = cog.cursor.rowcount
        if updated_count > 0:
            cog.logger.info(f"GiftOps: Batch validated {updated_count} gift codes")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in batch_update_gift_codes_validation: {e}")
        cog.conn.rollback()


def batch_get_user_giftcode_status(cog, giftcode, fids):
    """Batch retrieve user giftcode status for multiple IDs."""
    if not fids:
        return {}

    try:
        placeholders = ','.join('?' * len(fids))
        cog.cursor.execute(f"""
            SELECT fid, status FROM user_giftcodes
            WHERE giftcode = ? AND fid IN ({placeholders})
        """, (giftcode, *fids))

        results = dict(cog.cursor.fetchall())
        cog.logger.debug(f"GiftOps: Batch retrieved {len(results)} user giftcode statuses")
        return results

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in batch_get_user_giftcode_status: {e}")
        return {}


def mark_code_invalid(cog, giftcode):
    """Mark a single gift code as invalid."""
    try:
        cog.cursor.execute("""
            UPDATE gift_codes
            SET validation_status = 'invalid'
            WHERE giftcode = ? AND validation_status != 'invalid'
        """, (giftcode,))

        cog.conn.commit()
        if cog.cursor.rowcount > 0:
            cog.logger.info(f"GiftOps: Marked gift code '{giftcode}' as invalid")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error marking code '{giftcode}' as invalid: {e}")
        cog.conn.rollback()


def batch_process_alliance_results(cog, results_batch):
    """Process a batch of alliance redemption results efficiently."""
    if not results_batch:
        return

    try:
        codes_to_validate = {
            giftcode for fid, giftcode, status in results_batch
            if status in ["SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE"]
        }

        # Persist every per-account outcome (success and failure) so Redeem
        # History has the full picture; the upsert never downgrades a success.
        batch_insert_user_giftcodes(cog, results_batch)

        # Batch validate codes (only codes that had at least one success)
        if codes_to_validate:
            batch_update_gift_codes_validation(cog, list(codes_to_validate))

        cog.logger.info(f"GiftOps: Batch processed {len(results_batch)} result(s), {len(codes_to_validate)} validated")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in batch_process_alliance_results: {e}")


async def redeem_giftcode_once(cog, player_id, giftcode, kid, session):
    """Redeem one code for a player in state `kid`; returns a status string."""
    data_to_encode = {
        "fid": f"{player_id}",
        "cdk": giftcode,
        "kid": f"{kid}",
        "time": f"{int(datetime.now().timestamp())}",  # seconds
    }
    data = encode_data(cog, data_to_encode)
    cog.processing_stats["redemption_submissions"] += 1

    response_giftcode = await asyncio.to_thread(
        session.post, cog.wos_giftcode_url, data=data, timeout=(10, 30)
    )

    log_entry_redeem = f"\n{datetime.now()} API REQ - Gift Code Redeem\nID:{player_id}, Code:{giftcode}, State:{kid}\n"
    try:
        response_json_redeem = response_giftcode.json()
        log_entry_redeem += f"Resp Code: {response_giftcode.status_code}\nResponse JSON:\n{json.dumps(response_json_redeem, indent=2)}\n"
    except json.JSONDecodeError:
        response_json_redeem = {}
        log_entry_redeem += f"Resp Code: {response_giftcode.status_code}\nResponse Text (Not JSON): {response_giftcode.text[:500]}...\n"
    log_entry_redeem += "-" * 50 + "\n"
    cog.giftlog.info(log_entry_redeem.strip())

    note_rate_limit(cog, response_giftcode)

    # Upstream hiccup: hand back to the retry cycle rather than mark the member failed.
    if response_giftcode.status_code in (429, 500, 502, 503, 504):
        cog.processing_stats["server_validation_failure"] += 1
        cog.logger.warning(f"GiftOps: HTTP {response_giftcode.status_code} redeeming for ID {player_id} - will retry")
        return "TIMEOUT_RETRY"

    msg = str(response_json_redeem.get("msg", "Unknown Error")).strip('.')
    err_code = response_json_redeem.get("err_code")
    cog.processing_stats["server_validation_success"] += 1

    if msg == "SUCCESS":
        return "SUCCESS"
    elif msg == "RECEIVED" and err_code == 40008:
        return "RECEIVED"
    elif msg == "SAME TYPE EXCHANGE" and err_code == 40011:
        return "SAME TYPE EXCHANGE"
    elif msg == "TIME ERROR" and err_code == 40007:
        return "TIME_ERROR"
    elif msg == "CDK NOT FOUND" and err_code == 40014:
        return "CDK_NOT_FOUND"
    elif msg == "USED" and err_code == 40005:
        return "USAGE_LIMIT"
    elif msg == "TIMEOUT RETRY" and err_code == 40004:
        return "TIMEOUT_RETRY"
    elif msg == "TOO FREQUENT" and err_code == 40019:
        # Per-FID rate limit; back off and retry this member.
        return "TIMEOUT_RETRY"
    elif msg == "NOT LOGIN":
        return "LOGIN_EXPIRED_MID_PROCESS"
    elif err_code == 40001 and "not exist" in msg.lower():
        # Ghost account (no such player); reported in the summary for the admin to remove.
        return "ROLE_NOT_EXIST"
    elif msg == "USER INFO ERROR" and err_code == 40020:
        # fid+kid didn't resolve to a player - the state on file is wrong/stale.
        cog.logger.info(f"[STATE MISMATCH] ID {player_id} state {kid} rejected (40020) for code {giftcode}")
        return "STATE_MISMATCH"
    elif "sign error" in msg.lower():
        cog.logger.error(f"[SIGN ERROR] ID {player_id}, code {giftcode}, resp: {response_json_redeem}")
        return "SIGN_ERROR"
    elif msg == "STOVE_LV ERROR" and err_code == 40006:
        cog.logger.info(f"[FURNACE LVL] Too low for ID {player_id}, code {giftcode}")
        return "TOO_SMALL_SPEND_MORE"
    elif (msg == "RECHARGE_MONEY ERROR" and err_code == 40017) or (msg == "RECHARGE_MONEY_VIP ERROR" and err_code == 40018):
        cog.logger.info(f"[VIP LVL] Too low for ID {player_id}, code {giftcode}")
        return "TOO_POOR_SPEND_MORE"
    else:
        # Includes any new state-mismatch error - surfaced here for the live test.
        cog.logger.info(f"Unknown API response for {player_id}: msg='{msg}', err_code={err_code}, resp={response_json_redeem}")
        return "UNKNOWN_API_RESPONSE"


# Without the API's word, an alliance losing this share of its roster in one run is far more likely
# an upstream fault than a real exodus, so those removals are held back and flagged instead.
AUTO_REMOVE_MAX_SHARE = 0.20
AUTO_REMOVE_MIN_TO_GUARD = 3


def auto_remove_on(alliance_id):
    """True when the single-state alliance removes members who transfer out of its state."""
    if gift_state_resolver.is_multistate(alliance_id):
        return False
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn:
        row = conn.execute("SELECT auto_remove_on_transfer FROM alliancesettings WHERE alliance_id = ?",
                           (alliance_id,)).fetchone()
    return bool(row and row[0])


async def maybe_remove_transferred_member(cog, fid, collector=None):
    """Record a member who transferred out of their single-state alliance, if it opted in
    (auto_remove_on_transfer). Nothing is deleted here; apply_removals decides. Pass
    `collector` during a bulk run to batch the notices."""
    def _candidate():
        with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as conn:
            row = conn.execute(
                "SELECT alliance, nickname FROM users WHERE fid = ?", (fid,)).fetchone()
        alliance_id = row[0] if row and row[0] is not None else None
        if alliance_id is None or not auto_remove_on(alliance_id):
            return None
        return alliance_id, (row[1] or str(fid))

    found = await asyncio.to_thread(_candidate)
    if found is None:
        return False
    alliance_id, nickname = found
    if collector is not None:
        collector.append((alliance_id, fid, nickname))
        return True
    await apply_removals(cog, [(alliance_id, fid, nickname)])
    return True


async def handle_state_mismatch(cog, fid, kid, collector=None, api_checks=None):
    """The game rejected `kid`: auto-remove or flag the member. With the API set up, every rejected
    member goes into `api_checks` once per run; confirm_mismatches asks after the run, so
    redemption never waits on the API and nobody is removed without the API's word."""
    from . import alliance_api_sync
    if (api_checks is not None and all(fid != checked for checked, _ in api_checks)
            and await alliance_api_sync.api_available_async()):
        api_checks.append((fid, kid))
    if not await maybe_remove_transferred_member(cog, fid, collector):
        await asyncio.to_thread(gift_state_resolver.flag_state_mismatch, fid)
        cog.logger.info(f"GiftOps: flagged FID {fid} for a wrong state (was {kid}); "
                        f"fix it under Member States -> Members to Fix.")


def _confirms_transfer(fid, kid, collector):
    """The API repeats the rejected state: a transfer only when that state is outside the alliance's."""
    return (any(candidate[1] == fid for candidate in collector)
            and gift_state_resolver.left_alliance_state(gift_state_resolver.get_member_alliance(fid), kid))


async def _confirm_one(cog, fid, kid, new_kid, collector):
    """True when the API confirmed `fid` left the alliance's state and they stay a removal candidate."""
    if new_kid == kid:
        return await asyncio.to_thread(_confirms_transfer, fid, kid, collector)
    cog.logger.info(f"GiftOps: the API places FID {fid} in state {new_kid}, not {kid}")
    collector[:] = [candidate for candidate in collector if candidate[1] != fid]
    outcome = await apply_api_state(cog, fid, new_kid, collector)
    if outcome is None:
        await asyncio.to_thread(gift_state_resolver.flag_state_mismatch, fid)
    return outcome == 'candidate'


async def confirm_mismatches(cog, api_checks, collector):
    """Ask Player Sync's API about the members a run rejected, before its removals are applied.
    A new state replaces the flag or removal candidate. A candidate the API didn't confirm outside
    the alliance's state is held and flagged, never removed. Returns the IDs the API confirmed."""
    from . import alliance_api_sync
    if not api_checks:
        return set()
    confirmed = set()
    asking = await alliance_api_sync.api_available_async()
    for fid, kid in api_checks:
        if not asking:
            break
        lookup = await alliance_api_sync.lookup_via_bot(cog.bot, fid)
        if lookup.failed:
            cog.logger.warning("GiftOps: the API isn't answering; the other rejected members are held")
            break
        new_kid = lookup.kid
        if new_kid is None:
            continue
        try:
            if await _confirm_one(cog, fid, kid, new_kid, collector):
                confirmed.add(fid)
        except sqlite3.Error as e:
            cog.logger.warning(f"GiftOps: could not apply the API's state for FID {fid}: {e}")
    await hold_unconfirmed(cog, [check for check in api_checks if check[0] not in confirmed], collector)
    return confirmed


async def hold_unconfirmed(cog, api_checks, collector):
    """Removal candidates among `api_checks` are flagged instead of removed, so a stale state never
    deletes anyone without the API's word. `api_checks` is only filled when the API is set up."""
    unconfirmed = {fid for fid, _ in api_checks}
    held = [fid for _, fid, _ in collector if fid in unconfirmed]
    if not held:
        return
    collector[:] = [candidate for candidate in collector if candidate[1] not in unconfirmed]
    await asyncio.to_thread(gift_state_resolver.flag_state_mismatch_many, held)
    cog.logger.info(f"GiftOps: {len(held)} rejected member(s) flagged instead of removed; "
                    f"the API didn't confirm they left")


async def finish_removals(cog, api_checks, removals, *, confirm):
    """End of a redemption run: with `confirm` the API is asked first, else the unconfirmed are only
    held; then the remaining candidates go through apply_removals and its roster guard."""
    if confirm:
        confirmed = await confirm_mismatches(cog, api_checks, removals)
    else:
        confirmed = set()
        await hold_unconfirmed(cog, api_checks, removals)
    if removals:
        await apply_removals(cog, removals, api_confirmed=all(fid in confirmed for _, fid, _ in removals))


def state_mismatch_note(api_on):
    """The redemption summary's line for members whose state was rejected; `{count}` is filled in later."""
    fix = "Alliance Management -> Member States -> Members to Fix"
    if api_on:
        return (f"{theme.globeIcon} **" + "{count}" + "** members are no longer in the state on file. "
                f"Members your API finds in a new state are updated, and anyone still in this alliance "
                f"gets the code shortly. "
                f"Fix the rest under {fix}.")
    return (f"{theme.globeIcon} **" + "{count}" + "** members are no longer in the state on file. "
            f"Fix them under {fix} and they redeem again.")


def _roster_size(alliance_id):
    with sqlite3.connect('db/users.sqlite', timeout=30.0) as conn:
        return conn.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (alliance_id,)).fetchone()[0]


def _delete_members(fids):
    with sqlite3.connect('db/users.sqlite', timeout=30.0) as conn:
        conn.executemany("DELETE FROM users WHERE fid = ?", [(f,) for f in fids])
        conn.commit()


async def _held_back(cog, alliance_id, members, cap=None):
    """Flag `members` instead of removing them when they're over the cap (%), or AUTO_REMOVE_MAX_SHARE without one."""
    if len(members) < AUTO_REMOVE_MIN_TO_GUARD:
        return False
    roster = await asyncio.to_thread(_roster_size, alliance_id)
    if not roster or len(members) / roster <= (cap / 100 if cap else AUTO_REMOVE_MAX_SHARE):
        return False
    await asyncio.to_thread(gift_state_resolver.flag_state_mismatch_many, [f for f, _ in members])
    reason = f"moved, over the {cap}% transfer cap" if cap else "looked transferred"
    cog.logger.warning(
        f"GiftOps: auto-removal held back for alliance {alliance_id}: {len(members)} of {roster} members "
        f"{reason} ({len(members) / roster:.0%}); flagged wrong state instead")
    print(f"Auto-removal held back for alliance {alliance_id}: {len(members)}/{roster} members")
    await post_removal_blocked(cog, alliance_id, len(members), roster, cap)
    return True


async def apply_removals(cog, candidates, *, api_confirmed=False):
    """Delete the transfer candidates and return those removed. Per alliance, removals the API confirmed
    only stop at the admin's transfer cap, if set; the rest at AUTO_REMOVE_MAX_SHARE."""
    by_alliance = {}
    for alliance_id, fid, nickname in candidates:
        by_alliance.setdefault(alliance_id, []).append((fid, nickname))
    cap = await asyncio.to_thread(gift_state_resolver.get_transfer_cap) if api_confirmed else None
    guarded = cap or not api_confirmed

    removed = []
    for alliance_id, members in by_alliance.items():
        if guarded and await _held_back(cog, alliance_id, members, cap):
            continue
        await asyncio.to_thread(_delete_members, [f for f, _ in members])
        for fid, nickname in members:
            cog.logger.info(
                f"GiftOps: auto-removed FID {fid} from alliance {alliance_id} (transferred out of its state)")
            removed.append((alliance_id, fid, nickname))

    if removed:
        await post_removal_summary(cog, removed)
    return removed


def _alliance_log_channel(cog, alliance_id):
    """The alliance's log channel object, or None when unset or unreachable."""
    try:
        with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
            row = conn.execute(
                "SELECT channel_id FROM alliance_logs WHERE alliance_id = ?", (alliance_id,)
            ).fetchone()
    except sqlite3.Error:
        return None
    return cog.bot.get_channel(int(row[0])) if row and row[0] else None


def _removal_blocked_text(flagged, roster, cap):
    if cap:
        lead = (f"{flagged} of {roster} members moved to another state. That's more than the "
                f"{cap}% transfer cap allows at once, so nobody was removed.")
        body = ("They're flagged under **Member States -> Members to Fix**. To remove them, raise or "
                "clear the cap under **Member States -> Transfer Cap** and press **Scan These Now** "
                "in Members to Fix, or remove them by hand.")
    else:
        lead = (f"{flagged} of {roster} members looked like they had left this alliance's "
                f"state, so nobody was removed to be safe.")
        body = ("That many at once usually means the player data was wrong, not that people "
                "left. They're flagged instead, so you can check them under "
                "**Member States -> Members to Fix** and remove anyone who really moved by hand.")
    return f"{lead}\n{theme.upperDivider}\n{body}\n{theme.lowerDivider}"


async def post_removal_blocked(cog, alliance_id, flagged, roster, cap=None):
    """Tell the alliance's log channel that a mass auto-removal was held back."""
    try:
        channel = _alliance_log_channel(cog, alliance_id)
        if channel is None:
            return
        embed = discord.Embed(
            title=f"{theme.warnIcon} Auto-removal Held Back",
            description=_removal_blocked_text(flagged, roster, cap),
            color=theme.emColor1,
        )
        await channel.send(embed=embed)
    except Exception as e:
        cog.logger.warning(
            f"GiftOps: could not post auto-removal warning for alliance {alliance_id}: {e}")


async def post_removal_summary(cog, removals):
    """One auto-removal message per alliance listing every member removed this run."""
    by_alliance = {}
    for alliance_id, fid, nickname in removals:
        by_alliance.setdefault(alliance_id, []).append((fid, nickname))

    for alliance_id, members in by_alliance.items():
        try:
            channel = _alliance_log_channel(cog, alliance_id)
            if channel is None:
                continue
            listed = _summary_names_block(
                [f"{_iso(nick)} (`{fid}`)" for fid, nick in members], 3800,
                overflow="see the bot log")
            embed = discord.Embed(
                title=f"{theme.membersIcon} Member Auto-removed ({len(members)})",
                description=(
                    f"No longer in this alliance's state (transferred):\n"
                    f"{theme.upperDivider}\n{listed}\n{theme.lowerDivider}"
                ),
                color=theme.emColor1,
            )
            await channel.send(embed=embed)
        except Exception as e:
            cog.logger.warning(
                f"GiftOps: could not post auto-removal log for alliance {alliance_id}: {e}")


async def claim_giftcode_rewards_wos(cog, player_id, giftcode, *, skip_cache: bool = False,
                                     removal_collector=None, api_checks=None):
    """Redeem `giftcode` for `player_id` via the WOS Gift Code API.

    By default we short-circuit on a cached prior result so we don't
    re-redeem the same code for the same FID. Validation flows
    (periodic_validation_loop, validate_gift_codes, etc.) must pass
    `skip_cache=True` — they intentionally re-hit the live API to detect
    codes that have expired since the last redemption."""

    giftcode = cog.clean_gift_code(giftcode)
    process_start_time = time.time()
    status = "ERROR"
    session = None

    try:
        # Cache Check — skipped for validation flows so they probe the live API
        if not skip_cache:
            test_fid = cog.get_test_fid()
            if player_id != test_fid:
                cog.cursor.execute("SELECT status FROM user_giftcodes WHERE fid = ? AND giftcode = ?", (player_id, giftcode))
                existing_record = cog.cursor.fetchone()
                if existing_record:
                    if existing_record[0] in ["SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE", "TIME_ERROR", "CDK_NOT_FOUND", "USAGE_LIMIT"]:
                        status = existing_record[0]
                        cog.logger.info(f"CACHE HIT - User {player_id} code '{giftcode}' status: {status}")
                        return status

        # Redemption needs the player's state; it must be on file.
        try:
            kid = await get_user_kid(cog, player_id)
        except Exception as e:
            # DB unreadable (often FD exhaustion) - not the same as a member with no state.
            status = "DB_UNAVAILABLE"
            cog.logger.warning(f"GiftOps: state read failed for FID {player_id} (database unavailable): {e}")
            return status
        if kid is None:
            status = "NO_STATE"
            cog.giftlog.info(f"{datetime.now()} No state on file for ID {player_id}; cannot redeem '{giftcode}'.")
            return status

        session = requests.Session()
        session.mount("https://", HTTPAdapter(max_retries=cog.retry_config))
        session.headers.update(get_headers(cog.wos_giftcode_redemption_url))

        cog.logger.info(f"GiftOps: Redeeming '{giftcode}' for ID {player_id} (state {kid})")
        await await_rate_limit(cog)  # shared per-IP budget: every path waits it out
        status = await redeem_giftcode_once(cog, player_id, giftcode, kid, session)

        # No re-probing here: it would stall the queue 25+ min per member, so
        # detection runs as the separate preemptible state_resolve job.
        if status == "STATE_MISMATCH" and player_id != cog.get_test_fid():
            await handle_state_mismatch(cog, player_id, kid, removal_collector, api_checks)

        # Handle database updates for successful redemptions
        if player_id != cog.get_test_fid() and status in ["SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE"]:
            try:
                user_giftcode_data = [(player_id, giftcode, status)]
                batch_insert_user_giftcodes(cog, user_giftcode_data)

                # Check if code needs validation
                cog.cursor.execute("""
                    SELECT validation_status FROM gift_codes
                    WHERE giftcode = ? AND validation_status = 'pending'
                """, (giftcode,))

                if cog.cursor.fetchone():
                    giftcodes_to_validate = [giftcode]
                    batch_update_gift_codes_validation(cog, giftcodes_to_validate)

                    # If this code was just validated for the first time, send to API
                    cog.logger.info(f"Code '{giftcode}' validated for the first time - sending to API")
                    try:
                        asyncio.create_task(cog.api.add_giftcode(giftcode))
                    except Exception as api_err:
                        cog.logger.exception(f"Error sending validated code '{giftcode}' to API: {api_err}")

                cog.giftlog.info(f"DATABASE - Saved/Updated status for User {player_id}, Code '{giftcode}', Status {status}\n")
            except Exception as db_err:
                cog.giftlog.exception(f"DATABASE ERROR saving/replacing status for {player_id}/{giftcode}: {db_err}\n")
                cog.giftlog.exception(f"STACK TRACE: {traceback.format_exc()}\n")

    except requests.exceptions.ConnectionError:
        cog.logger.warning(f"GiftOps: Connection error for ID {player_id}. Check bot connectivity to the WOS Gift Code API.")
        status = "CONNECTION_ERROR"
    except requests.exceptions.Timeout:
        cog.logger.warning(f"GiftOps: Timeout for ID {player_id}. Check bot connectivity to the WOS Gift Code API.")
        status = "CONNECTION_ERROR"
    except requests.exceptions.RequestException as e:
        cog.logger.warning(f"GiftOps: Request error for ID {player_id}: {type(e).__name__}")
        status = "CONNECTION_ERROR"
    except Exception as e:
        error_timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        error_details = traceback.format_exc()
        log_message = (
            f"\n--- UNEXPECTED ERROR in claim_giftcode_rewards_wos ({error_timestamp}) ---\n"
            f"Player ID: {player_id}, Gift Code: {giftcode}\nError: {str(e)}\n"
            f"Traceback:\n{error_details}\n"
            f"---------------------------------------------------------------------\n"
        )
        cog.logger.exception(f"GiftOps: UNEXPECTED Error claiming code {giftcode} for ID {player_id}. Details logged.")
        try:
            cog.giftlog.error(log_message.strip())
        except Exception as log_e: cog.logger.exception(f"GiftOps: CRITICAL - Failed to write unexpected error log: {log_e}")
        status = "ERROR"

    finally:
        if session:
            session.close()
        process_end_time = time.time()
        duration = process_end_time - process_start_time
        cog.processing_stats["total_fids_processed"] += 1
        cog.processing_stats["total_processing_time"] += duration
        cog.logger.info(f"GiftOps: claim_giftcode_rewards_wos completed for ID {player_id}. Status: {status}, Duration: {duration:.3f}s")

    cog.logger.info(f"GiftOps: Final status for ID {player_id} / Code '{giftcode}': {status}")
    return status


def _extract_embed_codes(message) -> list:
    """Pull Code:-labeled candidates out of a message's embeds (title, description, fields)."""
    texts = []
    for embed in message.embeds:
        texts.extend(t for t in (embed.title, embed.description) if t)
        for field in embed.fields:
            texts.extend(t for t in (field.name, field.value) if t)

    codes = []
    for text in texts:
        codes.extend(m.group(1) for m in re.finditer(r'Code:\s*([a-zA-Z0-9]+)', _strip_markdown(text), re.IGNORECASE))
    return codes


def _strip_markdown(text) -> str:
    return str(text).replace('*', '').replace('`', '').replace('_', '')


def _extract_content_codes(content: str) -> list:
    """Code candidates in message text: a lone alphanumeric word, or a Code:-labeled one."""
    clean = _strip_markdown(content).strip()
    if not clean:
        return []
    if len(clean.split()) == 1:
        return [clean] if re.match(r'^[a-zA-Z0-9]+$', clean) else []
    code_match = re.search(r'Code:\s*([a-zA-Z0-9]+)(?!\S)', clean, re.IGNORECASE)
    return [code_match.group(1)] if code_match else []


async def scan_historical_messages(cog, channel: discord.TextChannel, alliance_id: int) -> dict:
    """Scan historical messages in a channel for gift codes with consolidated results.

    Args:
        channel: The Discord channel to scan
        alliance_id: The alliance ID for this channel

    Returns:
        dict: Scan results with detailed breakdown
    """
    try:
        fetch_limit = 75  # Limit to prevent excessive scanning

        cog.logger.info(f"Scanning historical messages in channel {channel.id} for alliance {alliance_id}")

        # Collect messages to process
        messages_to_process = []
        async for message in channel.history(limit=fetch_limit, oldest_first=False):
            # Skip our own messages and messages with nothing to parse
            if message.author == cog.bot.user or not (message.content or message.embeds):
                continue

            # Check if we've already reacted to this message
            bot_reactions = {str(reaction.emoji) for reaction in message.reactions if reaction.me}
            if bot_reactions.intersection([f"{theme.verifiedIcon}", f"{theme.deniedIcon}", f"{theme.warnIcon}", f"{theme.questionIcon}", f"{theme.infoIcon}"]):
                continue

            messages_to_process.append(message)

        cog.logger.info(f"Found {len(messages_to_process)} messages to process")

        # Results tracking
        scan_results = {
            'total_codes_found': 0,
            'new_codes': [],
            'existing_valid': [],
            'existing_invalid': [],
            'existing_pending': [],
            'validation_results': {},
            'messages_scanned': len(messages_to_process)
        }

        # Process each message and collect codes
        codes_to_validate = []
        message_code_map = {}

        for message in messages_to_process:
            candidates = _extract_content_codes(message.content)

            # Official codes usually arrive inside embeds
            candidates.extend(_extract_embed_codes(message))

            for giftcode in candidates:
                giftcode = cog.clean_gift_code(giftcode)
                if not giftcode or giftcode in message_code_map:
                    continue
                scan_results['total_codes_found'] += 1
                message_code_map[giftcode] = message

                # Check if code already exists
                cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
                result = cog.cursor.fetchone()

                if result:
                    # Code exists, categorize by status
                    status = result[0]
                    if status == 'validated':
                        scan_results['existing_valid'].append(giftcode)
                    elif status == 'invalid':
                        scan_results['existing_invalid'].append(giftcode)
                    else:
                        scan_results['existing_pending'].append(giftcode)
                else:
                    # New code found - will need validation
                    scan_results['new_codes'].append(giftcode)
                    codes_to_validate.append(giftcode)

        # Validate new codes in batch without individual messages
        if codes_to_validate:
            cog.logger.info(f"Validating {len(codes_to_validate)} new codes from history scan")

            for giftcode in codes_to_validate:
                # Add to database first
                cog.cursor.execute("""
                    INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status)
                    VALUES (?, date('now'), 'pending')
                """, (giftcode,))
                cog.conn.commit()

                # Validate the code silently (no individual messages)
                is_valid = await _validate_gift_code_silent(cog, giftcode)

                if is_valid is None:
                    # No verdict (usually captcha throttle): stays validating, re-check soon.
                    schedule_revalidation(cog, giftcode, "history_scan")
                else:
                    cog.cursor.execute("""
                        UPDATE gift_codes
                        SET validation_status = ?
                        WHERE giftcode = ?
                    """, ('validated' if is_valid else 'invalid', giftcode))
                    cog.conn.commit()

                # Store validation result
                scan_results['validation_results'][giftcode] = is_valid

                # Valid -> share to the API and auto-redeem for enabled alliances.
                if is_valid:
                    if hasattr(cog, 'api') and cog.api:
                        asyncio.create_task(cog.api.add_giftcode(giftcode))
                    await _process_auto_use(cog, giftcode)

                # Add appropriate reaction to message
                if giftcode in message_code_map:
                    message = message_code_map[giftcode]
                    if is_valid is None:
                        emoji = f"{theme.warnIcon}"
                    else:
                        emoji = f"{theme.verifiedIcon}" if is_valid else f"{theme.deniedIcon}"
                    await message.add_reaction(emoji)

                # Small delay between validations
                await asyncio.sleep(1.0)

        # Already-known codes get the info reaction
        for giftcode in (scan_results['existing_valid']
                         + scan_results['existing_invalid']
                         + scan_results['existing_pending']):
            if giftcode in message_code_map:
                await message_code_map[giftcode].add_reaction(f"{theme.infoIcon}")

        # Send consolidated results message
        await _send_scan_results_message(cog, channel, scan_results, alliance_id)

        cog.logger.info(f"History scan complete. Results: {scan_results}")
        return scan_results

    except Exception as e:
        cog.logger.exception(f"Error scanning historical messages: {e}")
        return {'total_codes_found': 0, 'messages_scanned': 0}


async def _validate_gift_code_silent(cog, giftcode: str) -> bool:
    """Validate a gift code silently without sending Discord messages.

    Args:
        giftcode: The gift code to validate

    Returns:
        bool: True if valid, False if invalid
    """
    try:
        # Use the existing validate_gift_code_immediately function
        is_valid, validation_msg = await validate_gift_code_immediately(cog, giftcode, "historical_scan")
        return is_valid
    except Exception as e:
        cog.logger.exception(f"Error in silent validation for {giftcode}: {e}")
        return False


async def _send_scan_results_message(cog, channel: discord.TextChannel, results: dict, alliance_id: int):
    """Send a consolidated scan results message to the channel.

    Args:
        channel: The Discord channel to send the message to
        results: The scan results dictionary
        alliance_id: The alliance ID
    """
    try:
        # Get alliance name
        cog.alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
        alliance_result = cog.alliance_cursor.fetchone()
        alliance_name = alliance_result[0] if alliance_result else f"Alliance {alliance_id}"

        # Build results embed
        embed = discord.Embed(
            title=f"{theme.searchIcon} History Scan Results",
            description=f"**Alliance:** {alliance_name}\n**Channel:** #{channel.name}",
            color=theme.emColor1
        )

        # Summary stats
        total_found = results['total_codes_found']
        messages_scanned = results['messages_scanned']

        embed.add_field(
            name=f"{theme.chartIcon} Scan Summary",
            value=f"**Messages Scanned:** {messages_scanned}\n**Total Codes Found:** {total_found}",
            inline=False
        )

        # New codes validation results
        if results['new_codes']:
            new_valid = [code for code, is_valid in results['validation_results'].items() if is_valid]
            new_invalid = [code for code, is_valid in results['validation_results'].items() if is_valid is False]
            new_pending = [code for code, is_valid in results['validation_results'].items() if is_valid is None]

            validation_text = ""
            if new_valid:
                validation_text += f"{theme.verifiedIcon} **Valid Codes ({len(new_valid)}):**\n"
                for code in new_valid[:5]: # Limit display to avoid message length issues
                    validation_text += f"  • `{code}`\n"
                if len(new_valid) > 5:
                    validation_text += f"  • ... and {len(new_valid) - 5} more\n"
                validation_text += "\n"

            if new_invalid:
                validation_text += f"{theme.deniedIcon} **Invalid Codes ({len(new_invalid)}):**\n"
                for code in new_invalid[:5]:
                    validation_text += f"  • `{code}`\n"
                if len(new_invalid) > 5:
                    validation_text += f"  • ... and {len(new_invalid) - 5} more\n"

            if new_pending:
                validation_text += f"{theme.warnIcon} **Validating ({len(new_pending)}):**\n"
                for code in new_pending[:5]:
                    validation_text += f"  • `{code}`\n"
                if len(new_pending) > 5:
                    validation_text += f"  • ... and {len(new_pending) - 5} more\n"

            if validation_text:
                embed.add_field(
                    name=f"{theme.newIcon} New Codes Validated",
                    value=validation_text,
                    inline=False
                )

        # Existing codes summary
        existing_summary = ""
        if results['existing_valid']:
            existing_summary += f"{theme.verifiedIcon} Previously Valid: {len(results['existing_valid'])}\n"
        if results['existing_invalid']:
            existing_summary += f"{theme.deniedIcon} Previously Invalid: {len(results['existing_invalid'])}\n"
        if results['existing_pending']:
            existing_summary += f"{theme.warnIcon} Validating: {len(results['existing_pending'])}\n"

        if existing_summary:
            embed.add_field(
                name=f"{theme.listIcon} Previously Found Codes",
                value=existing_summary,
                inline=False
            )

        # Add footer
        embed.set_footer(text="History scan complete. Check message reactions for individual code status.")

        # Send the message
        await channel.send(embed=embed)

    except Exception as e:
        cog.logger.exception(f"Error sending scan results message: {e}")


async def cleanup_old_invalid_codes(cog):
    """Remove invalid gift codes older than 7 days from the database."""
    try:
        # Calculate the cutoff date (7 days ago)
        cutoff_date = (datetime.now() - timedelta(days=7)).isoformat()

        # Get count of codes that will be deleted for logging
        cog.cursor.execute("""
            SELECT COUNT(*) FROM gift_codes
            WHERE validation_status = 'invalid'
            AND date < ?
        """, (cutoff_date,))
        delete_count = cog.cursor.fetchone()[0]

        if delete_count > 0:
            # Delete old invalid codes
            cog.cursor.execute("""
                DELETE FROM gift_codes
                WHERE validation_status = 'invalid'
                AND date < ?
            """, (cutoff_date,))

            # Also clean up any related user_giftcodes entries for deleted codes
            cog.cursor.execute("""
                DELETE FROM user_giftcodes
                WHERE giftcode NOT IN (SELECT giftcode FROM gift_codes)
            """)

            cog.conn.commit()
            cog.logger.info(f"Cleaned up {delete_count} invalid gift codes older than 7 days")
        else:
            cog.logger.info("No old invalid gift codes found for cleanup")

    except Exception as e:
        cog.logger.exception(f"Error during invalid codes cleanup: {e}")


async def periodic_validation_loop_body(cog):
    """Body of the periodic validation loop. Called from the @tasks.loop on the cog."""
    loop_start_time = datetime.now()
    cog.logger.info(f"\nGiftOps: periodic_validation_loop running at {loop_start_time.strftime('%Y-%m-%d %H:%M:%S')}")

    try:
        # Check if we need to run daily cleanup (once per day)
        current_date = loop_start_time.date()
        if cog._last_cleanup_date != current_date:
            cog.logger.info("Running daily cleanup of old invalid gift codes...")
            await cleanup_old_invalid_codes(cog)
            cog._last_cleanup_date = current_date

        # Validate one code at a time, locking per code (not the whole run) so an
        # interactive add isn't blocked behind the entire loop.
        # Get codes that need validation (pending or validated)
        cog.cursor.execute("""
            SELECT giftcode, validation_status
            FROM gift_codes
            WHERE validation_status IN ('pending', 'validated')
            ORDER BY validation_status = 'pending' DESC, date DESC
        """)
        codes_to_check = cog.cursor.fetchall()

        if not codes_to_check:
            cog.logger.info("GiftOps: No codes need periodic validation.")
            return

        cog.logger.info(f"GiftOps: Found {len(codes_to_check)} codes to validate periodically.")

        # Get test ID for validation
        test_fid, fid_source = await resolve_periodic_validation_fid(cog)
        if test_fid is None:
            return
        cog.logger.info(f"GiftOps: Using {fid_source} ID {test_fid} for periodic validation.")

        codes_checked = 0
        codes_invalidated = 0
        codes_still_valid = 0

        for giftcode, current_status in codes_to_check:
            # Skip if we've checked too many codes (to prevent long-running loops)
            if codes_checked >= 20:
                cog.logger.info("GiftOps: Reached periodic validation limit of 20 codes per run.")
                break

            # New codes are top priority: yield while any interactive/new-code
            # validation is pending so periodic checks never delay them.
            while getattr(cog, '_priority_validation_pending', 0) > 0:
                await asyncio.sleep(0.5)

            try:
                cog.logger.info(f"GiftOps: Periodically validating code '{giftcode}' (current status: {current_status})")

                # Check the code with test ID — skip cache so a previously
                # redeemed code still gets probed against the live API.
                async with cog._validation_lock:
                    status = await claim_giftcode_rewards_wos(cog, test_fid, giftcode, skip_cache=True)
                    cog._last_validation_claim_by_fid[str(test_fid)] = time.monotonic()  # share the clock so immediate validations space off this FID
                codes_checked += 1

                if status in INVALID_REDEEM_STATUSES: # Code is now invalid
                    cog.logger.info(f"GiftOps: Code '{giftcode}' is now invalid (status: {status}). Updating database.")

                    cog.cursor.execute("UPDATE gift_codes SET validation_status = 'invalid' WHERE giftcode = ?", (giftcode,))
                    # Clear redemption status for the test fid
                    cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ? AND fid = ?", (giftcode, test_fid))
                    cog.conn.commit()

                    codes_invalidated += 1

                    # Remove from API if present
                    if hasattr(cog, 'api') and cog.api:
                        asyncio.create_task(cog.api.remove_giftcode(giftcode, from_validation=True))

                    # Notify admins about invalidated code
                    await _dm_global_admins(cog, discord.Embed(
                        title=f"{theme.deniedIcon} Gift Code Invalidated",
                        description=f"Code `{giftcode}` has been invalidated during periodic validation.\nStatus: {status}",
                        color=theme.emColor2,
                        timestamp=datetime.now()
                    ))

                elif status in VALID_REDEEM_STATUSES:
                    codes_still_valid += 1

                    if current_status == 'pending':
                        cog.logger.info(f"GiftOps: Code '{giftcode}' confirmed valid. Updating status to 'validated'.")
                        cog.cursor.execute("UPDATE gift_codes SET validation_status = 'validated' WHERE giftcode = ? AND validation_status = 'pending'", (giftcode,))
                        cog.conn.commit()

                        if hasattr(cog, 'api') and cog.api:
                            asyncio.create_task(cog.api.add_giftcode(giftcode))

                        try:
                            await cog._execute_with_retry(
                                lambda: cog.cursor.execute("SELECT alliance_id FROM giftcodecontrol WHERE status = 1 ORDER BY priority ASC, alliance_id ASC")
                            )
                            auto_alliances = cog.cursor.fetchall() or []
                        except sqlite3.OperationalError as e:
                            error_msg = f"Auto-alliance query failed after retries for code '{giftcode}': {e}"
                            cog.logger.error(error_msg)
                            print(f"ERROR: {error_msg}")
                            auto_alliances = []
                        except Exception as e:
                            error_msg = f"Unexpected error in auto-alliance query for code '{giftcode}': {e}"
                            cog.logger.error(error_msg)
                            print(f"ERROR: {error_msg}")
                            auto_alliances = []

                        await start_auto_redemption(cog, giftcode, auto_alliances, source='periodic-auto')

                else:
                    cog.logger.info(f"GiftOps: Code '{giftcode}' returned status '{status}' during periodic validation.")

                # Wait between validations to avoid rate limiting
                await asyncio.sleep(random.uniform(30.0, 60.0))

            except Exception as e:
                cog.logger.exception(f"Error validating code '{giftcode}' during periodic check: {e}")
                await asyncio.sleep(5) # Longer wait on error

        cog.logger.info(f"GiftOps: Periodic validation complete. Checked: {codes_checked}, Invalidated: {codes_invalidated}, Still valid: {codes_still_valid}")

        loop_end_time = datetime.now()
        cog.logger.info(f"GiftOps: periodic_validation_loop finished at {loop_end_time.strftime('%Y-%m-%d %H:%M:%S')}. Duration: {loop_end_time - loop_start_time}\n")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in periodic_validation_loop: {str(e)}")
        # Wait before next attempt to avoid rapid error loops
        await asyncio.sleep(60)


async def before_periodic_validation_loop_body(cog):
    """Body of the before_loop for periodic validation. Called from the cog's before_loop."""
    cog.logger.info("GiftOps: Waiting for bot to be ready before starting periodic_validation_loop...")
    await cog.bot.wait_until_ready()
    cog.logger.info("GiftOps: Bot is ready, periodic_validation_loop will start.")


def _persist_progress_message_id(cog, process, message_id):
    """Save the progress message id into the process details so a resumed run
    edits it instead of posting a new one. No-op outside the queue."""
    if not process:
        return
    pq = cog.bot.get_cog('ProcessQueue')
    if not pq:
        return
    details = {**(process.get('details') or {}), 'progress_message_id': message_id}
    try:
        pq.update_details(process['id'], details)
        process['details'] = details  # keep the in-memory copy in sync
    except Exception as e:
        cog.logger.warning(f"GiftOps: could not persist progress message id: {e}")


async def _resume_or_post_progress(cog, channel, embed, process):
    """Reuse the persisted progress message on a resumed run; post a new one only
    when none is saved or it can't be fetched (then persist the new id)."""
    if channel is None:
        return None
    saved_id = ((process or {}).get('details') or {}).get('progress_message_id')
    if saved_id:
        try:
            msg = await channel.fetch_message(saved_id)
            try:
                await msg.edit(embed=embed)
            except Exception:
                pass
            return msg
        except Exception:
            pass  # deleted/unreachable — fall through to a fresh post
    try:
        msg = await channel.send(embed=embed)
    except Exception as e:
        cog.logger.exception(f"GiftOps: Error sending initial status embed: {e}")
        return None
    _persist_progress_message_id(cog, process, msg.id)
    return msg


async def use_giftcode_for_alliance(cog, alliance_id, giftcode, process=None):
    MEMBER_PROCESS_DELAY = 1.0
    API_RATE_LIMIT_COOLDOWN = 60.0
    MAX_RETRY_CYCLES = 10

    cog.logger.info(f"\nGiftOps: Starting use_giftcode_for_alliance for Alliance {alliance_id}, Code {giftcode}")

    try:
        # Initialize error tracking for summary
        error_summary = {}

        # Initial Setup (Get channel, alliance name)
        cog.alliance_cursor.execute("SELECT redemption_channel_id FROM alliancesettings WHERE alliance_id = ?", (alliance_id,))
        channel_result = cog.alliance_cursor.fetchone()
        cog.alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
        name_result = cog.alliance_cursor.fetchone()

        if not name_result:
            cog.logger.error(f"GiftOps: Could not find alliance {alliance_id}.")
            return False
        alliance_name = name_result[0]

        # A missing/unreachable progress channel must not stop redemption —
        # redeem anyway and just skip the live progress posts.
        channel_id = channel_result[0] if channel_result else None
        channel = cog.bot.get_channel(channel_id) if channel_id else None
        if channel is None:
            cog.logger.warning(
                f"GiftOps: No reachable channel for alliance {alliance_name} "
                f"(channel_id={channel_id}); redeeming without progress posts."
            )

        # Check if this code has been validated before
        cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
        master_code_status_row = cog.cursor.fetchone()
        master_code_status = master_code_status_row[0] if master_code_status_row else None
        final_invalid_reason_for_embed = None

        if master_code_status == 'invalid':
            cog.logger.info(f"GiftOps: Code {giftcode} is already marked as 'invalid' in the database.")
            final_invalid_reason_for_embed = "Code previously marked as invalid"
        else:
            # If not marked 'invalid' in master table, check with test ID if status is 'pending' or for other cached issues
            test_fid = cog.get_test_fid()
            cog.cursor.execute("SELECT status FROM user_giftcodes WHERE fid = ? AND giftcode = ?", (test_fid, giftcode))
            validation_fid_status_row = cog.cursor.fetchone()

            if validation_fid_status_row:
                fid_status = validation_fid_status_row[0]
                if fid_status in ["TIME_ERROR", "CDK_NOT_FOUND", "USAGE_LIMIT"]:
                    cog.logger.info(f"GiftOps: Code {giftcode} known to be invalid via test ID (status: {fid_status}). Marking invalid.")
                    mark_code_invalid(cog, giftcode)
                    if hasattr(cog, 'api') and cog.api:
                        asyncio.create_task(cog.api.remove_giftcode(giftcode, from_validation=True))

                    reason_map_fid = {
                        "TIME_ERROR": "Code has expired (TIME_ERROR)",
                        "CDK_NOT_FOUND": "Code not found or incorrect (CDK_NOT_FOUND)",
                        "USAGE_LIMIT": "Usage limit reached (USAGE_LIMIT)"
                    }
                    final_invalid_reason_for_embed = reason_map_fid.get(fid_status, f"Code invalid ({fid_status})")

        if final_invalid_reason_for_embed:
            error_embed = discord.Embed(
                title=f"{theme.deniedIcon} Gift Code Invalid",
                description=(
                    f"**Gift Code Details**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
                    f"{theme.allianceIcon} **Alliance:** `{alliance_name}`\n"
                    f"{theme.deniedIcon} **Status:** {final_invalid_reason_for_embed}\n"
                    f"{theme.editListIcon} **Action:** Code status is 'invalid' in database\n"
                    f"{theme.timeIcon} **Time:** <t:{int(datetime.now().timestamp())}:R>\n"
                    f"{theme.lowerDivider}\n"
                ),
                color=theme.emColor2
            )
            if channel:
                await channel.send(embed=error_embed)
            return False

        # Get Members
        with sqlite3.connect('db/users.sqlite') as users_conn:
            users_cursor = users_conn.cursor()
            users_cursor.execute("SELECT fid, nickname FROM users WHERE alliance = ?", (str(alliance_id),))
            members = named_members(users_cursor.fetchall())
        if not members:
            cog.logger.info(f"GiftOps: No members found for alliance {alliance_id} ({alliance_name}).")
            return False

        total_members = len(members)
        cog.logger.info(f"GiftOps: Found {total_members} members for {alliance_name}.")

        # Initialize State
        processed_count = 0
        success_count = 0
        received_count = 0
        failed_count = 0
        successful_users = []
        already_used_users = []
        failed_users_dict = {}

        retry_queue = []
        active_members_to_process = []

        # Batch Processing
        batch_results = []
        batch_size = 10
        # Collected so the alliance gets one summary message, not one per member.
        removals = []
        api_checks = []

        # Check Cache & Populate Initial List
        member_ids = [m[0] for m in members]
        cached_member_statuses = batch_get_user_giftcode_status(cog, giftcode, member_ids)

        for fid, nickname in members:
            if cached_member_statuses.get(fid) in ["SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE"]:
                received_count += 1
                already_used_users.append(nickname)
                processed_count += 1
            else:
                # Cached failures are retried - only conclusive successes skip.
                active_members_to_process.append((fid, nickname, 0))
        cog.logger.info(f"GiftOps: Pre-processed {len(cached_member_statuses)} members from cache. {len(active_members_to_process)} remaining.")

        from . import alliance_api_sync
        mismatch_note = state_mismatch_note(await alliance_api_sync.api_available_async())

        # Progress Embed
        embed = discord.Embed(title=f"{theme.giftIcon} Gift Code Redemption: {giftcode}", color=theme.emColor1)
        def update_embed_description(include_errors=False):
            base_description = (
                f"**Status for Alliance:** `{alliance_name}`\n"
                f"{theme.upperDivider}\n"
                f"{theme.membersIcon} **Total Members:** `{total_members}`\n"
                f"{theme.verifiedIcon} **Success:** `{success_count}`\n"
                f"{theme.infoIcon} **Already Redeemed:** `{received_count}`\n"
                f"{theme.refreshIcon} **Retrying:** `{len(retry_queue)}`\n"
                f"{theme.deniedIcon} **Failed:** `{failed_count}`\n"
                f"{theme.hourglassIcon} **Processed:** `{processed_count}/{total_members}`\n"
                f"{theme.lowerDivider}\n"
            )

            if include_errors and failed_count > 0:
                non_success_errors = {k: v for k, v in error_summary.items() if k != "SUCCESS"}
                if non_success_errors:
                    # Define user-friendly messages for each error type
                    error_descriptions = {
                        "TOO_POOR_SPEND_MORE": f"{theme.warnIcon} **" + "{count}" + "** members failed to spend enough to reach VIP12.",
                        "TOO_SMALL_SPEND_MORE": f"{theme.warnIcon} **" + "{count}" + "** members failed due to insufficient furnace level.",
                        "TIMEOUT_RETRY": f"{theme.timeIcon} **" + "{count}" + "** members were staring into the void, until the void finally timed out on them.",
                        "LOGIN_EXPIRED_MID_PROCESS": f"{theme.lockIcon} **" + "{count}" + "** members login failed mid-process. How'd that even happen?",
                        "ROLE_NOT_EXIST": f"{theme.membersIcon} **" + "{count}" + "** members no longer exist in the game. Ghosts don't redeem codes. Remove them from the alliance!",
                        "NO_STATE": f"{theme.globeIcon} **" + "{count}" + "** members have no state on file. Point them at their state so the codes can redeem themselves!",
                        "STATE_MISMATCH": mismatch_note,
                        "SIGN_ERROR": f"{theme.lockIcon} **" + "{count}" + "** members failed due to a signature error. Something went wrong.",
                        "ERROR": f"{theme.deniedIcon} **" + "{count}" + "** members failed due to a general error. Might want to check the logs.",
                        "UNKNOWN_API_RESPONSE": f"{theme.infoIcon} **" + "{count}" + "** members failed with an unknown API response. Say what?",
                        "CONNECTION_ERROR": f"{theme.globeIcon} **" + "{count}" + "** members failed due to bot connection issues. Did the admin trip over the cable again?",
                        "DB_UNAVAILABLE": f"{theme.warnIcon} **" + "{count}" + "** members couldn't be checked because the bot couldn't open its database. This is a limit on this computer, not a missing state. Restart the bot and re-run; if it keeps happening, raise the host's open-file limit (macOS: ulimit -n 4096)."
                    }

                    base_description += "\n**Error Breakdown:**\n"

                    # Build message for each error type
                    for error_type, count in sorted(non_success_errors.items(), key=lambda x: x[1], reverse=True):
                        if error_type in error_descriptions:
                            base_description += error_descriptions[error_type].format(count=count) + "\n"
                        else:
                            # Handle any unexpected error types
                            base_description += f"❗ **{count}** members failed with status: {error_type}\n"

            return base_description
        embed.description = update_embed_description()
        status_message = await _resume_or_post_progress(cog, channel, embed, process)

        # Main Processing Loop
        last_embed_update = time.time()
        code_is_invalid = False

        # Cooperative preemption: yield to higher-priority work between players
        process_queue_cog = cog.bot.get_cog('ProcessQueue')

        stopped_by_admin = False
        while active_members_to_process or retry_queue:
            if process_queue_cog and process_queue_cog.stop_requested():
                cog.logger.info(f"GiftOps: redemption of {giftcode} for {alliance_name} stopped by an admin")
                stopped_by_admin = True
                break
            if code_is_invalid:
                cog.logger.info(f"GiftOps: Code {giftcode} detected as invalid, stopping redemption.")
                break

            # On preempt, only terminal statuses in batch_results are persisted;
            # retry_queue and unfinalised failed_users_dict are dropped and
            # re-attempted from scratch on resume (DB dedup keeps correctness).
            if process_queue_cog and process_queue_cog.should_preempt():
                cog.logger.info(
                    f"GiftOps: Preempting redemption for {alliance_name} - higher priority work waiting "
                    f"(pending retry_queue={len(retry_queue)}, unfinalised failed={len(failed_users_dict)}, "
                    f"remaining active={len(active_members_to_process)})"
                )
                if batch_results:
                    batch_process_alliance_results(cog, batch_results)
                    batch_results = []
                await finish_removals(cog, api_checks, removals, confirm=False)
                raise PreemptedException()

            current_time = time.time()

            # Dequeue Ready Retries
            ready_to_retry = []
            remaining_in_queue = []
            for item in retry_queue:
                if current_time >= item[3]:
                    ready_to_retry.append(item[:3])
                else:
                    remaining_in_queue.append(item)
            retry_queue = remaining_in_queue
            active_members_to_process.extend(ready_to_retry)

            if not active_members_to_process:
                if retry_queue:
                    next_retry_ts = min(item[3] for item in retry_queue)
                    wait_time = max(0.1, next_retry_ts - current_time)
                    await asyncio.sleep(wait_time)
                else:
                    break
                continue

            # Process One Member
            fid, nickname, current_cycle_count = active_members_to_process.pop(0)

            cog.logger.info(f"GiftOps: Processing ID {fid} ({nickname}), Cycle {current_cycle_count + 1}/{MAX_RETRY_CYCLES}")

            response_status = "ERROR"
            try:
                await asyncio.sleep(random.uniform(MEMBER_PROCESS_DELAY * 0.7, MEMBER_PROCESS_DELAY * 1.3))
                response_status = await claim_giftcode_rewards_wos(
                    cog, fid, giftcode, removal_collector=removals, api_checks=api_checks)
            except Exception as claim_err:
                cog.logger.exception(f"GiftOps: Unexpected error during claim for {fid}: {claim_err}")
                response_status = "ERROR"

            # Check if code is invalid
            if response_status in ["TIME_ERROR", "CDK_NOT_FOUND", "USAGE_LIMIT"]:
                code_is_invalid = True
                cog.logger.info(f"GiftOps: Code {giftcode} became invalid (status: {response_status}) while processing {fid}. Marking as invalid in DB.")

                # Mark as invalid
                mark_code_invalid(cog, giftcode)

                if hasattr(cog, 'api') and cog.api:
                    asyncio.create_task(cog.api.remove_giftcode(giftcode, from_validation=True))

                reason_map_runtime = {
                    "TIME_ERROR": "Code has expired (TIME_ERROR)",
                    "CDK_NOT_FOUND": "Code not found or incorrect (CDK_NOT_FOUND)",
                    "USAGE_LIMIT": "Usage limit reached (USAGE_LIMIT)"
                }
                status_reason_runtime = reason_map_runtime.get(response_status, f"Code invalid ({response_status})")

                embed.title = f"{theme.deniedIcon} Gift Code Invalid: {giftcode}"
                embed.color = discord.Color.red()
                embed.description = (
                    f"**Gift Code Redemption Halted**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
                    f"{theme.allianceIcon} **Alliance:** `{alliance_name}`\n"
                    f"{theme.deniedIcon} **Reason:** {status_reason_runtime}\n"
                    f"{theme.editListIcon} **Action:** Code marked as invalid in database. Remaining members for this alliance will not be processed.\n"
                    f"{theme.chartIcon} **Processed before halt:** {processed_count}/{total_members}\n"
                    f"{theme.timeIcon} **Time:** <t:{int(datetime.now().timestamp())}:R>\n"
                    f"{theme.lowerDivider}\n"
                )
                embed.clear_fields()

                if status_message:
                    try:
                        await status_message.edit(embed=embed)
                    except Exception as embed_edit_err:
                        cog.logger.warning(f"GiftOps: Failed to update progress embed to show code invalidation: {embed_edit_err}")

                if fid not in failed_users_dict:
                    processed_count +=1
                    failed_count +=1
                    failed_users_dict[fid] = (nickname, f"Led to code invalidation ({response_status})", current_cycle_count + 1)
                continue

            if response_status == "SIGN_ERROR":
                cog.logger.error(f"GiftOps: Sign error detected (likely wrong encrypt key). Stopping redemption for alliance {alliance_id}.")

                embed.title = f"{theme.settingsIcon} Sign Error: {giftcode}"
                embed.color = discord.Color.red()
                embed.description = (
                    f"**Bot Configuration Error**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.giftIcon} **Gift Code:** `{giftcode}`\n"
                    f"{theme.allianceIcon} **Alliance:** `{alliance_name}`\n"
                    f"{theme.settingsIcon} **Reason:** Sign Error (check bot config/encrypt key)\n"
                    f"{theme.editListIcon} **Action:** Redemption stopped. Check bot configuration.\n"
                    f"{theme.chartIcon} **Processed before halt:** {processed_count}/{total_members}\n"
                    f"{theme.timeIcon} **Time:** <t:{int(datetime.now().timestamp())}:R>\n"
                    f"{theme.lowerDivider}\n"
                )
                embed.clear_fields()

                if status_message:
                    try:
                        await status_message.edit(embed=embed)
                    except Exception as embed_edit_err:
                        cog.logger.warning(f"GiftOps: Failed to update progress embed for sign error: {embed_edit_err}")

                break

            # Handle Response
            mark_processed = False
            add_to_failed = False
            queue_for_retry = False
            retry_delay = 0

            if response_status == "SUCCESS":
                success_count += 1
                successful_users.append(nickname)
                batch_results.append((fid, giftcode, response_status))
                mark_processed = True
            elif response_status in ["RECEIVED", "SAME TYPE EXCHANGE"]:
                received_count += 1
                already_used_users.append(nickname)
                batch_results.append((fid, giftcode, response_status))
                mark_processed = True
            elif response_status == "ROLE_NOT_EXIST":
                add_to_failed = True
                mark_processed = True
                fail_reason = "Account no longer exists"
                error_summary["ROLE_NOT_EXIST"] = error_summary.get("ROLE_NOT_EXIST", 0) + 1
            elif response_status in ["LOGIN_EXPIRED_MID_PROCESS", "ERROR", "UNKNOWN_API_RESPONSE"]:
                add_to_failed = True
                mark_processed = True
                fail_reason = f"Processing Error ({response_status})"
                error_summary[response_status] = error_summary.get(response_status, 0) + 1
            elif response_status == "TIMEOUT_RETRY":
                if current_cycle_count + 1 < MAX_RETRY_CYCLES:
                    queue_for_retry = True
                    retry_delay = API_RATE_LIMIT_COOLDOWN
                    fail_reason = "API Rate Limited"
                else:
                    add_to_failed = True
                    mark_processed = True
                    fail_reason = f"API rate limited after {MAX_RETRY_CYCLES} attempts"
                    error_summary["TIMEOUT_RETRY"] = error_summary.get("TIMEOUT_RETRY", 0) + 1
            elif response_status == "CONNECTION_ERROR":
                if current_cycle_count + 1 < MAX_RETRY_CYCLES:
                    queue_for_retry = True
                    retry_delay = API_RATE_LIMIT_COOLDOWN
                    fail_reason = "Couldn't reach the WOS API"
                else:
                    add_to_failed = True
                    mark_processed = True
                    fail_reason = f"Couldn't reach the WOS API after {MAX_RETRY_CYCLES} attempts"
                    error_summary["CONNECTION_ERROR"] = error_summary.get("CONNECTION_ERROR", 0) + 1
            elif response_status == "TOO_POOR_SPEND_MORE":
                add_to_failed = True
                mark_processed = True
                fail_reason = "VIP level too low"
                error_summary["TOO_POOR_SPEND_MORE"] = error_summary.get("TOO_POOR_SPEND_MORE", 0) + 1
            elif response_status == "TOO_SMALL_SPEND_MORE":
                add_to_failed = True
                mark_processed = True
                fail_reason = "Furnace level too low"
                error_summary["TOO_SMALL_SPEND_MORE"] = error_summary.get("TOO_SMALL_SPEND_MORE", 0) + 1
            elif response_status == "STATE_MISMATCH":
                add_to_failed = True
                mark_processed = True
                fail_reason = "Wrong state on file"
                error_summary["STATE_MISMATCH"] = error_summary.get("STATE_MISMATCH", 0) + 1
            elif response_status == "NO_STATE":
                add_to_failed = True
                mark_processed = True
                fail_reason = "No state on file"
                error_summary["NO_STATE"] = error_summary.get("NO_STATE", 0) + 1
            elif response_status == "DB_UNAVAILABLE":
                add_to_failed = True
                mark_processed = True
                fail_reason = "Bot couldn't read its database"
                error_summary["DB_UNAVAILABLE"] = error_summary.get("DB_UNAVAILABLE", 0) + 1
            else:
                add_to_failed = True
                mark_processed = True
                fail_reason = f"Unhandled status: {response_status}"
                error_summary[response_status] = error_summary.get(response_status, 0) + 1

            # Update State Based on Outcome
            if mark_processed:
                processed_count += 1
                if add_to_failed:
                    failed_count += 1
                    failed_users_dict[fid] = (nickname, fail_reason, current_cycle_count + 1)
                    # Persist the failure so Redeem History has the full picture.
                    batch_results.append((fid, giftcode, response_status))

            if queue_for_retry:
                retry_after_ts = time.time() + retry_delay
                # Every retry advances the cycle counter so rate-limited members still hit MAX_RETRY_CYCLES.
                retry_queue.append((fid, nickname, current_cycle_count + 1, retry_after_ts))

            # Batch process results when reaching batch size
            if len(batch_results) >= batch_size:
                batch_process_alliance_results(cog, batch_results)
                batch_results = []

            # Update Embed Periodically
            current_time = time.time()
            if status_message and current_time - last_embed_update > 5 and not code_is_invalid:
                embed.description = update_embed_description()
                try:
                    await status_message.edit(embed=embed)
                    last_embed_update = current_time
                except Exception as embed_edit_err:
                    cog.logger.warning(f"GiftOps: WARN - Failed to edit progress embed: {embed_edit_err}")

        # Final Embed Update
        if not code_is_invalid:
            cog.logger.info(f"GiftOps: Alliance {alliance_id} processing loop finished. Preparing final update.")
            final_title = (f"{theme.warnIcon} Gift Code Process Stopped by an Admin: {giftcode}"
                           if stopped_by_admin else f"{theme.giftIcon} Gift Code Process Complete: {giftcode}")
            final_color = discord.Color.green() if failed_count == 0 and total_members > 0 else \
                          discord.Color.orange() if success_count > 0 or received_count > 0 else \
                          discord.Color.red()
            if total_members == 0:
                final_title = f"{theme.infoIcon} No Members to Process for Code: {giftcode}"
                final_color = discord.Color.light_grey()

            embed.title = final_title
            embed.color = final_color
            embed.description = update_embed_description(include_errors=True)

            try:
                if status_message:
                    await status_message.edit(embed=embed)
                    cog.logger.info(f"GiftOps: Successfully edited final status embed for alliance {alliance_id}.")
            except discord.NotFound:
                cog.logger.warning(f"GiftOps: WARN - Failed to edit final progress embed for alliance {alliance_id}: Original message not found.")
            except discord.Forbidden:
                cog.logger.warning(f"GiftOps: WARN - Failed to edit final progress embed for alliance {alliance_id}: Missing permissions.")
            except Exception as final_embed_err:
                cog.logger.exception(f"GiftOps: WARN - Failed to edit final progress embed for alliance {alliance_id}: {final_embed_err}")

        summary_lines = [
            "\n",
            "--- Redemption Summary Start ---",
            f"Alliance: {alliance_name} ({alliance_id})",
            f"Gift Code: {giftcode}",
        ]
        try:
            master_status_log = cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,)).fetchone()
            summary_lines.append(f"Master Code Status at Log Time: {master_status_log[0] if master_status_log else 'NOT_FOUND_IN_DB'}")
        except Exception as e_log:
            summary_lines.append(f"Master Code Status at Log Time: Error fetching - {e_log}")

        summary_lines.extend([
            f"Run Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "------------------------",
            f"Total Members: {total_members}",
            f"Successful: {success_count}",
            f"Already Redeemed: {received_count}",
            f"Failed: {failed_count}",
            "------------------------",
        ])

        if successful_users:
            summary_lines.append(f"\nSuccessful Users ({len(successful_users)}):")
            summary_lines.extend(successful_users)

        if already_used_users:
            summary_lines.append(f"\nAlready Redeemed Users ({len(already_used_users)}):")
            summary_lines.extend(already_used_users)

        final_failed_log_details = []
        if code_is_invalid and retry_queue:
             for f_fid, f_nick, f_cycle, _ in retry_queue:
                 if f_fid not in failed_users_dict:
                     final_failed_log_details.append(f"- {f_nick} ({f_fid}): Halted in retry (Next Cycle: {f_cycle})")

        for fid_failed, (nick_failed, reason_failed, cycles_attempted) in failed_users_dict.items():
            final_failed_log_details.append(f"- {nick_failed} ({fid_failed}): {reason_failed} (Cycles Attempted: {cycles_attempted})")

        if final_failed_log_details:
            summary_lines.append(f"\nFailed Users ({len(final_failed_log_details)}):")
            summary_lines.extend(final_failed_log_details)

        summary_lines.append("--- Redemption Summary End ---\n")
        summary_log_message = "\n".join(summary_lines)
        cog.logger.info(summary_log_message)

        if batch_results:
            batch_process_alliance_results(cog, batch_results)
            batch_results = []

        # Opt-in per-alliance summary embed after the run; the API step never delays it.
        await post_redemption_summary(
            cog, channel, alliance_id, alliance_name, giftcode,
            successful_users, already_used_users, failed_users_dict,
        )

        await finish_removals(cog, api_checks, removals, confirm=True)
        return True

    except PreemptedException:
        raise
    except Exception as e:
        cog.logger.exception(f"GiftOps: UNEXPECTED ERROR in use_giftcode_for_alliance for {alliance_id}/{giftcode}: {str(e)}")
        cog.logger.exception(f"Traceback: {traceback.format_exc()}")
        try:
            # Apply the removals collected before the run failed.
            if locals().get('removals'):
                await finish_removals(cog, locals().get('api_checks') or [], removals, confirm=False)
        except Exception: pass
        try:
            if 'channel' in locals() and channel: await channel.send(f"{theme.warnIcon} An unexpected error occurred processing `{giftcode}` for {alliance_name}.")
        except Exception: pass
        return False
