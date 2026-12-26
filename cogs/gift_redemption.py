"""Gift code validation engine, queue system, batch operations, and redemption logic."""

import asyncio
import json
import logging
import random
import re
import sqlite3
import time
import traceback
import uuid
from contextlib import closing
from datetime import datetime, timedelta

import discord
import requests

from .alliance_member_edit import new_member_name
from .pimp_my_bot import count_text, plural, theme
from .process_queue import GIFT_VALIDATE, GIFT_REDEEM, PreemptedException
from . import gift_state_resolver
from . import onnx_lifecycle
from . import ui_v2

logger = logging.getLogger('gift')


# What the game answered about a code
REDEEMED_STATUSES = ("SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE")
VALID_REDEEM_STATUSES = (*REDEEMED_STATUSES, "TOO_SMALL_SPEND_MORE", "TOO_POOR_SPEND_MORE")
INVALID_REASONS = {
    "TIME_ERROR": "Code has expired",
    "CDK_NOT_FOUND": "Code not found or incorrect",
    "USAGE_LIMIT": "Usage limit reached",
}
# Settled for this member; never retry.
CONCLUSIVE_STATUSES = (*REDEEMED_STATUSES, *INVALID_REASONS)


# --- Stored codes and the gift code distribution API ---

def stored_code_status(cog, giftcode):
    """'pending', 'validated' or 'invalid', or None for a code that isn't stored."""
    cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (giftcode,))
    row = cog.cursor.fetchone()
    return (row[0] or 'pending') if row else None


def save_pending_code(cog, giftcode):
    cog.cursor.execute("""
        INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status)
        VALUES (?, date('now'), 'pending')
    """, (giftcode,))
    cog.conn.commit()


def remember_deleted_code(cog, giftcode):
    """The API still has the code, so without this the next sync would add it again."""
    cog.cursor.execute("CREATE TABLE IF NOT EXISTS deleted_gift_codes (giftcode TEXT PRIMARY KEY)")
    cog.cursor.execute("INSERT OR IGNORE INTO deleted_gift_codes VALUES (?)", (giftcode,))


def deleted_codes(cursor) -> set:
    try:
        return {code for (code,) in cursor.execute("SELECT giftcode FROM deleted_gift_codes")}
    except sqlite3.OperationalError:
        return set()  # nothing was ever deleted


def clear_redemptions(cog, giftcode, source):
    """A code held as invalid that validates again: clear old redemptions so members can claim it again.
    Returns how many were cleared."""
    try:
        cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ?", (giftcode,))
        cleared = cog.cursor.rowcount
        cog.conn.commit()
        cog.logger.info(f"🔄 REACTIVATION: '{giftcode}' re-validated valid via {source}; cleared "
                        f"{cleared} old redemption records")
        return cleared
    except Exception as e:
        cog.logger.error(f"Error clearing reactivation history for '{giftcode}': {e}")
        return 0


def share_code(cog, giftcode):
    if cog.api:
        asyncio.create_task(cog.api.add_giftcode(giftcode))


def unshare_code(cog, giftcode):
    if cog.api:
        asyncio.create_task(cog.api.remove_giftcode(giftcode))


async def execute_with_retry(operation, max_retries=3, delay=0.1):
    """Runs a database operation, again after a short wait while the database is locked."""
    for attempt in range(1, max_retries + 1):
        try:
            return operation()
        except sqlite3.OperationalError as e:
            if "database is locked" not in str(e) or attempt == max_retries:
                raise
            logger.warning(f"Database locked, retrying in {delay}s (attempt {attempt}/{max_retries})")
            await asyncio.sleep(delay)
            delay *= 2


async def auto_alliance_ids(cog, giftcode):
    """The alliances with automatic redemption, in the order they redeem. A locked database is retried."""
    try:
        rows = await execute_with_retry(lambda: cog.cursor.execute(
            "SELECT alliance_id FROM giftcodecontrol WHERE status = 1 ORDER BY priority ASC, alliance_id ASC").fetchall())
    except Exception as e:
        error_msg = f"Auto-alliance query failed for code '{giftcode}': {e}"
        cog.logger.error(error_msg)
        print(f"ERROR: {error_msg}")
        return []
    return [alliance_id for (alliance_id,) in rows]


# --- Queueing ---

async def enqueue_validation(cog, giftcode, source, message):
    """Enqueue a gift code found in `message` for validation in the ProcessQueue."""
    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        cog.logger.error("ProcessQueue cog not available, cannot enqueue validation")
        return

    process_queue.enqueue(
        action='gift_validate',
        priority=GIFT_VALIDATE,
        details={'giftcode': giftcode, 'source': source,
                 'channel_id': message.channel.id, 'message_id': message.id},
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
    retries = MAX_RETRY_CYCLES
    for done, giftcode in enumerate(codes, start=1):
        tried = done
        while True:
            try:
                status = await claim_giftcode_rewards_wos(cog, fid, giftcode, removal_collector=removals,
                                                          api_checks=api_checks)
            except Exception as e:
                cog.logger.exception(f"GiftOps: catch-up redemption failed for FID {fid}/{giftcode}: {e}")
                status = "ERROR"
            if status not in RETRY_REASONS or not retries:
                break
            retries -= 1
            if process_queue and process_queue.should_preempt():
                raise PreemptedException()  # starts over later, codes that worked are skipped
            await asyncio.sleep(API_RATE_LIMIT_COOLDOWN)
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

    message = None
    channel = cog.bot.get_channel(channel_id) if channel_id else None
    if channel and message_id:
        try:
            message = await channel.fetch_message(message_id)
        except Exception:
            pass

    # A code we hold as 'invalid' that shows up again is a reactivation candidate:
    # re-validate it instead of bailing. Other stored statuses stay "already exists".
    status = stored_code_status(cog, giftcode)
    if status not in (None, 'invalid'):
        cog.logger.info(f"Code '{giftcode}' already exists in database.")
        if message:
            await _send_existing_code_response(message, giftcode)
        return
    was_invalid = status == 'invalid'

    processing_message = None
    if message:
        try:
            processing_message = await ui_v2.send(
                channel, ui_v2.post(f"{theme.refreshIcon} Checking Gift Code", f"Trying `{giftcode}`…"))
        except Exception:
            pass

    # Force a live re-probe for a reactivation candidate.
    is_valid, validation_msg = await validate_gift_code_immediately(cog, giftcode, source, force=was_invalid)

    if message:
        await _send_validation_response(message, giftcode, is_valid, validation_msg, processing_message)

    # Valid -> share to API + redeem; inconclusive -> re-test on a short backoff.
    if is_valid:
        if was_invalid:
            clear_redemptions(cog, giftcode, source)
        share_code(cog, giftcode)
        await _process_auto_use(cog, giftcode)
    elif is_valid is None:
        # Save as validating ('pending' in the DB) so the 2h loop still sees it after a restart.
        try:
            save_pending_code(cog, giftcode)
        except Exception as e:
            cog.logger.error(f"Could not mark code '{giftcode}' as validating: {e}")
            print(f"Could not mark code '{giftcode}' as validating: {e}")
        schedule_revalidation(cog, giftcode, source)


async def _record_batch_start(cog, batch_id, alliance_id):
    """Mark an alliance as processing in a batch and refresh the progress message."""
    batch = cog.redemption_batches.get(batch_id)
    if not batch or alliance_id not in batch['alliances']:
        return
    batch['alliances'][alliance_id]['status'] = 'processing'
    await _update_batch_progress(cog, batch)


async def _record_batch_result(cog, batch_id, alliance_id, success):
    """Record one code's completion (success or error) for an alliance in a batch,
    and clean up the batch once every alliance is finished."""
    batch = cog.redemption_batches.get(batch_id)
    if not batch or alliance_id not in batch['alliances']:
        return

    info = batch['alliances'][alliance_id]
    info['codes_completed'] += 1
    info['had_error'] = info['had_error'] or not success
    if info['codes_completed'] < len(batch['giftcodes']):
        info['status'] = 'processing'
    else:
        info['status'] = 'error' if info['had_error'] else 'completed'

    await _update_batch_progress(cog, batch)

    if all(info['status'] in ('completed', 'error') for info in batch['alliances'].values()):
        cog.redemption_batches.pop(batch_id, None)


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
        # False means it didn't get to everyone (invalid code, no members, stopped):
        # record that, don't report a phantom success.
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

        channel_id = await asyncio.to_thread(_log_channel_id, alliance_id)
        channel = self.cog.bot.get_channel(channel_id) if channel_id else None
        if channel is None:
            return None
        message = await ui_v2.send(channel, ui_v2.post(f"{theme.searchIcon} Detecting Member States", "Starting…"))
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
        layout = ui_v2.post(f"{theme.searchIcon} Detecting Member States",
                            f"{theme.membersIcon} **Members checked:** `{self.checked}/{self.total}`\n{body}")
        try:
            message = await self._message_for(alliance_id)
            if message is not None:
                await ui_v2.change(message, layout)
        except Exception as e:
            self.cog.logger.warning(f"GiftOps: could not update scan progress for {alliance_id}: {e}")
        return nickname

    async def finish(self, details):
        """Close out every posted message so none is left mid-scan."""
        layout = ui_v2.post(f"{theme.verifiedIcon} Member State Detection Complete",
                            f"{theme.membersIcon} **Members checked:** `{self.total}`\n{_scan_result_lines(details)}")
        for alliance_id in list(self.posted):
            try:
                message = await self._message_for(alliance_id)
                if message is not None:
                    await ui_v2.change(message, layout)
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
    tail = []
    if unresolved:
        tail.append(f"{theme.infoIcon} {unknown} Remove them, widen the range under **State Scan**, "
                    f"or set a state by hand under **Members to Fix**.")
    via_api = f" ({details.get('api_found', 0)} through your API)" if used_api else ""
    waiting = details.get('not_looked_up', 0) if details.get('limit_reached') else 0
    if waiting:
        tail.append(f"{theme.infoIcon} Your API's daily request limit was reached, so `{waiting}` "
                    f"{plural(waiting, 'member')} weren't looked up yet. Press **Scan These Now** "
                    f"again tomorrow, or switch **State Scan** on and it continues by itself.")
    layout = ui_v2.post(
        f"{theme.verifiedIcon} State Scan Finished",
        f"Checked {count_text(details['total'], 'member')} with a missing or wrong state.",
        _scan_result_lines(details, via_api),
        *([ui_v2.separator(), *tail] if tail else []))
    try:
        await _dm_global_admins(cog, layout)
    except Exception as e:
        cog.logger.exception(f"GiftOps: could not DM the state scan result: {e}")


async def _react(message, icon):
    try:
        await message.add_reaction(icon)
    except discord.HTTPException:
        pass  # the message is gone by now, or a permission is missing


async def _send_existing_code_response(message, giftcode):
    await ui_v2.send(message.channel, ui_v2.post(
        f"{theme.infoIcon} Gift Code Already Known",
        f"{theme.giftIcon} **Gift code:** `{giftcode}`\n"
        f"{theme.userIcon} **Shared by:** {message.author.mention}"))
    await _react(message, theme.infoIcon)


async def _send_validation_response(message, giftcode, is_valid, validation_msg, processing_message=None):
    if is_valid:
        title, icon, color = "Gift Code Added", theme.verifiedIcon, theme.emColor3
    elif is_valid is False:
        title, icon, color = "Invalid Gift Code", theme.deniedIcon, theme.emColor2
    else:
        title, icon, color = "Gift Code Saved", theme.warnIcon, theme.emColor4
    layout = ui_v2.post(
        f"{icon} {title}",
        f"{theme.giftIcon} **Gift code:** `{giftcode}`\n"
        f"{theme.userIcon} **Shared by:** {message.author.mention}\n"
        f"{icon} **Status:** {validation_msg}",
        *([PENDING_REVALIDATION_NOTICE] if is_valid is None else []), color=color)

    if processing_message:
        await ui_v2.change(processing_message, layout)
    else:
        await ui_v2.send(message.channel, layout)
    await _react(message, icon)


async def _process_auto_use(cog, giftcode):
    """Queue a valid gift code for every alliance with automatic redemption."""
    alliance_ids = await auto_alliance_ids(cog, giftcode)
    if alliance_ids:
        cog.logger.info(f"Queueing auto-use for {len(alliance_ids)} alliances for code '{giftcode}'")
    for alliance_id in alliance_ids:
        await enqueue_redemption(cog, giftcode=giftcode, alliance_id=alliance_id, source='auto')


async def _dm_global_admins(cog, layout):
    """DM `layout` to every global admin; per-admin failures are logged, not raised."""
    try:
        cog.settings_cursor.execute("SELECT id FROM admin WHERE is_initial = 1")
        admin_ids = [row[0] for row in cog.settings_cursor.fetchall()]
    except Exception:
        admin_ids = []
    for admin_id in admin_ids:
        try:
            admin_user = await cog.bot.fetch_user(admin_id)
            if admin_user:
                await ui_v2.send(admin_user, layout)
        except Exception as e:
            cog.logger.exception(f"Error DMing admin {admin_id}: {e}")


async def start_auto_redemption(cog, giftcode, *, source):
    """Redeem a freshly-validated pending code and DM admins. Shared by the 2h loop
    and the backoff retry; deduped so a code only auto-redeems once."""
    alliance_ids = await auto_alliance_ids(cog, giftcode)
    if not alliance_ids:
        return
    if giftcode in cog._auto_redeem_started:
        cog.logger.info(f"GiftOps: auto-redemption already started for '{giftcode}'; skipping duplicate ({source})")
        return
    cog._auto_redeem_started.add(giftcode)

    cog.logger.info(f"GiftOps: Triggering auto-redemption for code '{giftcode}' to {len(alliance_ids)} alliances ({source})")
    for alliance_id in alliance_ids:
        try:
            await enqueue_redemption(cog, giftcode=giftcode, alliance_id=alliance_id, source=source)
        except Exception as e:
            cog.logger.exception(f"Error queueing auto-redemption for code {giftcode} to alliance {alliance_id}: {e}")

    await _dm_global_admins(cog, ui_v2.post(
        f"{theme.verifiedIcon} Automatic Redemption Started",
        f"`{giftcode}` works. Redeeming it for {count_text(len(alliance_ids), 'alliance')}.", color=theme.emColor3))


async def _revalidation_loop(cog, giftcode, source):
    """Re-test an inconclusive new code on a bounded backoff so it redeems within minutes
    instead of waiting up to 2h. Best-effort: a restart drops the chain; the 2h loop covers it."""
    try:
        # A code held as invalid stays that way until a check says it works again.
        was_invalid = stored_code_status(cog, giftcode) == 'invalid'
        for delay in _REVALIDATION_BACKOFFS:
            await asyncio.sleep(delay)

            # Stop if another path already resolved it.
            try:
                status = stored_code_status(cog, giftcode)
            except Exception:
                status = None
            if status == 'validated' or (status == 'invalid' and not was_invalid):
                cog.logger.info(f"GiftOps: '{giftcode}' already {status}; stopping re-validation.")
                return

            cog.logger.info(f"GiftOps: re-validating pending code '{giftcode}' ({source})")
            is_valid, msg = await validate_gift_code_immediately(
                cog, giftcode, source=f"{source}-retry", force=was_invalid)
            if is_valid and "already validated" not in msg:
                if was_invalid:
                    clear_redemptions(cog, giftcode, f"{source}-retry")
                share_code(cog, giftcode)
                await start_auto_redemption(cog, giftcode, source=f"{source}-retry")
                return
            if is_valid is False:
                return  # already marked invalid

        cog.logger.info(f"GiftOps: '{giftcode}' still inconclusive after near-term retries; leaving for the periodic loop.")
    finally:
        cog._revalidation_tasks.pop(giftcode, None)


def schedule_revalidation(cog, giftcode, source="unknown"):
    """Start a deduped backoff re-validation chain for a code left pending."""
    existing = cog._revalidation_tasks.get(giftcode)
    if existing and not existing.done():
        return
    cog._revalidation_tasks[giftcode] = asyncio.create_task(_revalidation_loop(cog, giftcode, source))
    cog.logger.info(f"GiftOps: scheduled near-term re-validation for '{giftcode}' ({source})")


async def get_queue_status(cog):
    """`queue_length` (everything queued) and `queue_by_code` ({code: [{position, alliance_id}]})."""
    process_queue = cog.bot.get_cog('ProcessQueue')
    if not process_queue:
        return {'queue_length': 0, 'queue_by_code': {}}

    queue_by_code = {}
    jobs = [job for action in ('gift_validate', 'gift_redeem')
            for job in process_queue.get_queued_processes_by_action(action)]
    for position, job in enumerate(jobs, 1):
        queue_by_code.setdefault(job['details'].get('giftcode', 'unknown'), []).append(
            {'position': position, 'alliance_id': job.get('alliance_id')})
    return {'queue_length': process_queue.get_queue_info()['queue_size'], 'queue_by_code': queue_by_code}


async def add_manual_redemption_to_queue(cog, giftcodes, alliance_ids, interaction):
    """Queue every code for every alliance, with one shared progress message when that's more than one job."""
    batch_id = None
    if len(giftcodes) * len(alliance_ids) > 1:
        batch_id = str(uuid.uuid4())
        cog.alliance_cursor.execute("SELECT alliance_id, name FROM alliance_list")
        names = dict(cog.alliance_cursor.fetchall())
        batch = {
            'giftcodes': giftcodes,
            'alliances': {aid: {'name': names.get(aid, f"Alliance {aid}"), 'status': 'pending',
                                'codes_completed': 0, 'had_error': False} for aid in alliance_ids},
        }
        batch['message'] = await ui_v2.send(
            interaction.followup, _build_batch_progress(batch), ephemeral=True, wait=True)
        cog.redemption_batches[batch_id] = batch

    # Queue order: Alliance 1 -> all codes, then Alliance 2 -> all codes, etc.
    for alliance_id in alliance_ids:
        for giftcode in giftcodes:
            await enqueue_redemption(cog, giftcode=giftcode, alliance_id=alliance_id, batch_id=batch_id)


def _build_batch_progress(batch):
    giftcodes, alliances = batch['giftcodes'], batch['alliances']
    icons = {'pending': theme.timeIcon, 'processing': theme.refreshIcon,
             'completed': theme.verifiedIcon, 'error': theme.deniedIcon}
    lines = [f"{icons[info['status']]} **{info['name']}**"
             + (f" ({info['codes_completed']}/{len(giftcodes)} codes)" if len(giftcodes) > 1 else "")
             for info in alliances.values()]
    completed = sum(info['status'] in ('completed', 'error') for info in alliances.values())
    code_display = count_text(len(giftcodes), "gift code") if len(giftcodes) > 1 else f"`{giftcodes[0]}`"
    done = completed == len(alliances)
    return ui_v2.post(
        f"{theme.giftIcon} Redemption {'Complete' if done else 'Progress'}",
        f"Redeeming {code_display} · {completed} of {count_text(len(alliances), 'alliance')} done",
        ui_v2.listing(lines, more="more alliances"), color=theme.emColor3 if done else theme.emColor1)


async def _update_batch_progress(cog, batch):
    try:
        await ui_v2.change(batch['message'], _build_batch_progress(batch))
    except Exception as e:
        cog.logger.warning(f"Failed to update batch progress message: {e}")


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
    cog._priority_validation_pending += 1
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
            return [fid for (fid,) in conn.execute(
                "SELECT fid FROM users WHERE alliance IS NOT NULL AND alliance != '' "
                "AND kid IS NOT NULL ORDER BY RANDOM() LIMIT ?", (limit + len(exclude),))]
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
        giftcode = cog.clean_gift_code(giftcode)
        validation_fid, fid_source = await cog.get_validation_fid()
        cog.logger.info(f"Validating gift code '{giftcode}' from {source} using {fid_source} ID: {validation_fid}")

        # Short-circuit on a known verdict unless forced to re-probe (e.g. reactivation).
        known = None if force else stored_code_status(cog, giftcode)
        if known == 'invalid':
            cog.logger.info(f"Gift code '{giftcode}' already marked as invalid")
            return False, "Code already marked as invalid"
        if known == 'validated':
            cog.logger.info(f"Gift code '{giftcode}' already validated")
            return True, "Code already validated"

        # Perform validation through the serialized, rate-spaced gate so concurrent
        # immediate/backoff chains don't collide on the test FID's captcha cooldown.
        status = await serialized_validation_claim(cog, validation_fid, giftcode)

        # If the primary FID gave no definitive verdict (usually a persistent per-FID
        # captcha throttle), rotate to fresh member FIDs that aren't throttled so a
        # valid code gets confirmed now instead of parking as "Validating".
        conclusive = (*VALID_REDEEM_STATUSES, *INVALID_REASONS)
        if status not in conclusive:
            for alt_fid in await get_alt_validation_fids(cog, exclude={validation_fid}):
                cog.logger.info(f"Validation of '{giftcode}' inconclusive on FID {validation_fid} ({status}); retrying with member FID {alt_fid}")
                status = await serialized_validation_claim(cog, alt_fid, giftcode)
                if status in conclusive:
                    break

        if status in VALID_REDEEM_STATUSES:
            cog.cursor.execute("""
                INSERT OR REPLACE INTO gift_codes (giftcode, date, validation_status)
                VALUES (?, date('now'), 'validated')
            """, (giftcode,))
            cog.conn.commit()

            if status not in REDEEMED_STATUSES:
                cog.logger.info(f"Gift code '{giftcode}' is valid but has requirements: {status}")
                return True, "Code validated (has requirements)"
            cog.logger.info(f"Gift code '{giftcode}' validated successfully using {fid_source} ID")
            return True, f"Code validated successfully ({status})"

        if status in INVALID_REASONS:
            mark_code_invalid(cog, giftcode)
            cog.logger.warning(f"Gift code '{giftcode}' is invalid: {INVALID_REASONS[status]}")
            unshare_code(cog, giftcode)
            return False, INVALID_REASONS[status]

        cog.logger.warning(f"Gift code '{giftcode}' validation returned: {status}")
        return None, f"Validation inconclusive ({status})"

    except Exception as e:
        cog.logger.exception(f"Error validating gift code '{giftcode}': {e}")
        return None, f"Validation error: {str(e)}"


# LRI/PDI: force each name line to LTR base so RTL names (Arabic/Hebrew)
# left-align in the list instead of drifting to the right edge.
_LRI = chr(0x2066)
_PDI = chr(0x2069)
_LRM = chr(0x200E)  # strong LTR mark; left-aligns a line that contains RTL text

BREAKDOWN_NAMES_MAX = 10  # a longer group in the error breakdown shows only its count
POST_TEXT_MAX = 3800  # of Discord's 4000 per message, the title needs some too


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
        row = None
    return dict(zip(("enabled", "success", "already", "failed"), row or (0, 0, 0, 0)))


def set_summary_settings(cog, alliance_id, **changes):
    """Changes any of enabled, success, already and failed; the others stay as they are."""
    settings = {**get_summary_settings(cog, alliance_id), **changes}
    cog.settings_cursor.execute(
        "INSERT INTO redemption_summary_settings "
        "(alliance_id, enabled, show_success, show_already, show_failed) VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(alliance_id) DO UPDATE SET enabled = excluded.enabled, "
        "show_success = excluded.show_success, show_already = excluded.show_already, "
        "show_failed = excluded.show_failed",
        (alliance_id, *(int(settings[key]) for key in ("enabled", "success", "already", "failed"))),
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
    text limit; silent so they don't ping alongside the redemption progress post.
    No buttons - it's a persistent public log; the filterable per-player view is the
    on-demand, in-menu Redemption History screen."""
    s = get_summary_settings(cog, alliance_id)
    if channel is None or not s["enabled"]:
        return

    async def _post(icon, result, count, *parts, color):
        try:
            await ui_v2.send(channel, ui_v2.post(f"{icon} {result} ({count})",
                                                 f"`{giftcode}` · **{alliance_name}**", *parts, color=color), silent=True)
        except Exception as e:
            cog.logger.exception(f"GiftOps: Error posting redemption summary for {alliance_id}: {e}")

    if s["success"] and successful_users:
        await _post(theme.verifiedIcon, "Redeemed", len(successful_users),
                    _summary_names_block([_iso(n) for n in successful_users], 3700), color=theme.emColor3)

    if s["already"] and already_used_users:
        await _post(theme.giftIcon, "Already Redeemed", len(already_used_users),
                    _summary_names_block([_iso(n) for n in already_used_users], 3700), color=theme.emColor1)

    if s["failed"] and failed_users_dict:
        by_reason = {}
        for fid, (nick, reason, _cycles) in failed_users_dict.items():
            by_reason.setdefault(reason, []).append(f"{_iso(nick)} ({fid})")
        parts, room = [], 3600
        for reason, names in sorted(by_reason.items(), key=lambda kv: len(kv[1]), reverse=True):
            part = f"**{reason}**\n{_summary_names_block(names, 1024)}"
            if len(parts) >= 24 or len(part) > room:
                parts.append(ui_v2.note("More players are listed in Redemption History"))
                break
            parts.append(part)
            room -= len(part)
        await _post(theme.deniedIcon, "Failed", len(failed_users_dict), *parts, color=theme.emColor2)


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
        return dict(cog.cursor.fetchall())
    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in batch_get_user_giftcode_status: {e}")
        return {}


def mark_code_invalid(cog, giftcode):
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


def mark_code_validated(cog, giftcode):
    """A pending code just worked for someone. Returns False when it wasn't pending."""
    cog.cursor.execute("UPDATE gift_codes SET validation_status = 'validated' "
                       "WHERE giftcode = ? AND validation_status = 'pending'", (giftcode,))
    cog.conn.commit()
    return cog.cursor.rowcount > 0


def batch_process_alliance_results(cog, results_batch):
    """Store [(fid, giftcode, status)]: every outcome (success and failure), so Redemption History
    has the full picture, and a code as validated once it worked for someone."""
    batch_insert_user_giftcodes(cog, results_batch)
    for giftcode in {code for _, code, status in results_batch if status in REDEEMED_STATUSES}:
        try:
            mark_code_validated(cog, giftcode)
        except Exception as e:
            cog.logger.exception(f"GiftOps: Error marking code '{giftcode}' as validated: {e}")
            cog.conn.rollback()


# (msg, err_code) in the game's answer -> status
RESPONSE_STATUSES = {
    ("RECEIVED", 40008): "RECEIVED",
    ("SAME TYPE EXCHANGE", 40011): "SAME TYPE EXCHANGE",
    ("TIME ERROR", 40007): "TIME_ERROR",
    ("CDK NOT FOUND", 40014): "CDK_NOT_FOUND",
    ("USED", 40005): "USAGE_LIMIT",
    ("TIMEOUT RETRY", 40004): "TIMEOUT_RETRY",
    ("TOO FREQUENT", 40019): "TIMEOUT_RETRY",           # per-FID rate limit; back off and retry this member
    ("USER INFO ERROR", 40020): "STATE_MISMATCH",       # fid+kid didn't resolve to a player
    ("STOVE_LV ERROR", 40006): "TOO_SMALL_SPEND_MORE",
    ("RECHARGE_MONEY ERROR", 40017): "TOO_POOR_SPEND_MORE",
    ("RECHARGE_MONEY_VIP ERROR", 40018): "TOO_POOR_SPEND_MORE",
}


def _response_status(msg, err_code):
    if msg == "SUCCESS":
        return "SUCCESS"
    if msg == "NOT LOGIN":
        return "LOGIN_EXPIRED_MID_PROCESS"
    if err_code == 40001 and "not exist" in msg.lower():
        return "ROLE_NOT_EXIST"     # no such player; the summary tells the admin to remove them
    if "sign error" in msg.lower():
        return "SIGN_ERROR"
    return RESPONSE_STATUSES.get((msg, err_code), "UNKNOWN_API_RESPONSE")


async def redeem_giftcode_once(cog, player_id, giftcode, kid, session):
    """Redeem one code for a player in state `kid`; returns a status string."""
    data = gift_state_resolver.sign_request(cog.wos_encrypt_key, {
        "fid": f"{player_id}",
        "cdk": giftcode,
        "kid": f"{kid}",
        "time": f"{int(datetime.now().timestamp())}",  # seconds
    })
    cog.processing_stats["redemption_submissions"] += 1

    response = await asyncio.to_thread(session.post, cog.wos_giftcode_url, data=data, timeout=(10, 30))

    try:
        answer = response.json()
        shown = f"Response JSON:\n{json.dumps(answer, indent=2)}"
    except json.JSONDecodeError:
        answer = {}
        shown = f"Response Text (Not JSON): {response.text[:500]}..."
    cog.giftlog.info(f"{datetime.now()} API REQ - Gift Code Redeem\nID:{player_id}, Code:{giftcode}, State:{kid}\n"
                     f"Resp Code: {response.status_code}\n{shown}\n" + "-" * 50)

    note_rate_limit(cog, response)

    # Upstream hiccup: hand back to the retry cycle rather than mark the member failed.
    if response.status_code in (429, 500, 502, 503, 504):
        cog.processing_stats["server_validation_failure"] += 1
        cog.logger.warning(f"GiftOps: HTTP {response.status_code} redeeming for ID {player_id} - will retry")
        return "TIMEOUT_RETRY"

    msg = str(answer.get("msg", "Unknown Error")).strip('.')
    err_code = answer.get("err_code")
    cog.processing_stats["server_validation_success"] += 1

    status = _response_status(msg, err_code)
    if status == "SIGN_ERROR":
        cog.logger.error(f"[SIGN ERROR] ID {player_id}, code {giftcode}, resp: {answer}")
    elif status == "UNKNOWN_API_RESPONSE":
        cog.logger.info(f"Unknown API response for {player_id}: msg='{msg}', err_code={err_code}, resp={answer}")
    elif status in ("STATE_MISMATCH", "TOO_SMALL_SPEND_MORE", "TOO_POOR_SPEND_MORE"):
        cog.logger.info(f"[{status}] ID {player_id} (state {kid}), code {giftcode}: {msg} ({err_code})")
    return status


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
        if not row or row[0] is None or not auto_remove_on(row[0]):
            return None
        return row[0], fid, row[1] or str(fid)

    candidate = await asyncio.to_thread(_candidate)
    if candidate is None:
        return False
    if collector is not None:
        collector.append(candidate)
    else:
        await apply_removals(cog, [candidate])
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


def _error_line(status, count):
    who = f"**{count}** {plural(count, 'member')}"
    descriptions = {
        "TOO_POOR_SPEND_MORE": f"{theme.warnIcon} {who} failed to spend enough to reach VIP12.",
        "TOO_SMALL_SPEND_MORE": f"{theme.warnIcon} {who} failed due to insufficient furnace level.",
        "TIMEOUT_RETRY": f"{theme.timeIcon} {who} {'was' if count == 1 else 'were'} staring into the void, until the void finally timed out on them.",
        "LOGIN_EXPIRED_MID_PROCESS": f"{theme.lockIcon} {who} login failed mid-process. How'd that even happen?",
        "ROLE_NOT_EXIST": f"{theme.membersIcon} {who} no longer {'exists' if count == 1 else 'exist'} in the game. Ghosts don't redeem codes. Remove them from the alliance!",
        "NO_STATE": f"{theme.globeIcon} {who} {'has' if count == 1 else 'have'} no state on file. Point them at their state so the codes can redeem themselves!",
        "STATE_MISMATCH": f"{theme.globeIcon} {who} {'is' if count == 1 else 'are'} hiding out in the wrong state.",
        "SIGN_ERROR": f"{theme.lockIcon} {who} failed due to a signature error. Something went wrong.",
        "ERROR": f"{theme.deniedIcon} {who} failed due to a general error. Might want to check the logs.",
        "UNKNOWN_API_RESPONSE": f"{theme.infoIcon} {who} failed with an unknown API response. Say what?",
        "CONNECTION_ERROR": f"{theme.globeIcon} {who} failed due to bot connection issues. Did the admin trip over the cable again?",
        "DB_UNAVAILABLE": f"{theme.warnIcon} {who} couldn't be checked because the bot couldn't open its database. This is a limit on this computer, not a missing state. Restart the bot and re-run; if it keeps happening, raise the host's open-file limit (macOS: ulimit -n 4096)."
    }
    return descriptions.get(status, f"❗ {who} failed with status: {status}")


def error_breakdown(failed_by_status, room):
    """The final post's failure lines, naming the members of a short group while the text fits in `room`."""
    groups = [(_error_line(status, len(members)), members) for status, members in
              sorted(failed_by_status.items(), key=lambda item: len(item[1]), reverse=True)]
    room -= sum(len(line) + 1 for line, _ in groups)
    text = ""
    for line, members in groups:
        text += line + "\n"
        names = "".join(f"{_LRM}• {_iso(discord.utils.escape_markdown(nick))} (`{fid}`)\n" for nick, fid in members)
        if len(members) <= BREAKDOWN_NAMES_MAX and len(names) <= room:
            text += names
            room -= len(names)
    return text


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
        await post_removal_summary(cog, alliance_id, members)
    return removed


def _log_channel_id(alliance_id):
    """The alliance's log channel, or None when it's unset or can't be read."""
    try:
        with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
            row = conn.execute(
                "SELECT channel_id FROM alliance_logs WHERE alliance_id = ?", (alliance_id,)).fetchone()
    except sqlite3.Error:
        return None
    return int(row[0]) if row and row[0] else None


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
    return f"{lead}\n\n{body}"


async def post_removal_blocked(cog, alliance_id, flagged, roster, cap=None):
    """Tell the alliance's log channel that a mass auto-removal was held back."""
    try:
        channel = cog.bot.get_channel(_log_channel_id(alliance_id))
        if channel is None:
            return
        await ui_v2.send(channel, ui_v2.post(
            f"{theme.warnIcon} Auto-removal Held Back", _removal_blocked_text(flagged, roster, cap)))
    except Exception as e:
        cog.logger.warning(
            f"GiftOps: could not post auto-removal warning for alliance {alliance_id}: {e}")


async def post_removal_summary(cog, alliance_id, members):
    """One auto-removal message in the alliance's log listing every member removed this run."""
    try:
        channel = cog.bot.get_channel(_log_channel_id(alliance_id))
        if channel is None:
            return
        listed = _summary_names_block(
            [f"{_iso(nick)} (`{fid}`)" for fid, nick in members], 3700, overflow="see the bot log")
        await ui_v2.send(channel, ui_v2.post(
            f"{theme.membersIcon} Members Removed ({len(members)})",
            "No longer in this alliance's state (transferred):", listed))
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
    started = time.time()
    try:
        status = await _claim(cog, player_id, giftcode, skip_cache, removal_collector, api_checks)
    except requests.exceptions.RequestException as e:
        cog.logger.warning(f"GiftOps: {type(e).__name__} for ID {player_id}. Check bot connectivity to the WOS Gift Code API.")
        status = "CONNECTION_ERROR"
    except Exception as e:
        cog.logger.exception(f"GiftOps: UNEXPECTED Error claiming code {giftcode} for ID {player_id}: {e}")
        cog.giftlog.error(f"UNEXPECTED ERROR claiming code {giftcode} for ID {player_id}\n{traceback.format_exc()}")
        status = "ERROR"

    duration = time.time() - started
    cog.processing_stats["total_fids_processed"] += 1
    cog.processing_stats["total_processing_time"] += duration
    cog.logger.info(f"GiftOps: claim_giftcode_rewards_wos completed for ID {player_id}, code '{giftcode}'. "
                    f"Status: {status}, Duration: {duration:.3f}s")
    return status


async def _claim(cog, player_id, giftcode, skip_cache, removal_collector, api_checks):
    if not skip_cache and player_id != cog.get_test_fid():
        cog.cursor.execute("SELECT status FROM user_giftcodes WHERE fid = ? AND giftcode = ?", (player_id, giftcode))
        row = cog.cursor.fetchone()
        if row and row[0] in CONCLUSIVE_STATUSES:
            cog.logger.info(f"CACHE HIT - User {player_id} code '{giftcode}' status: {row[0]}")
            return row[0]

    # Redemption needs the player's state; it must be on file.
    try:
        kid = await get_user_kid(cog, player_id)
    except Exception as e:
        # DB unreadable (often FD exhaustion) - not the same as a member with no state.
        cog.logger.warning(f"GiftOps: state read failed for FID {player_id} (database unavailable): {e}")
        return "DB_UNAVAILABLE"
    if kid is None:
        cog.giftlog.info(f"{datetime.now()} No state on file for ID {player_id}; cannot redeem '{giftcode}'.")
        return "NO_STATE"

    with gift_state_resolver.make_session(cog) as session:
        cog.logger.info(f"GiftOps: Redeeming '{giftcode}' for ID {player_id} (state {kid})")
        await await_rate_limit(cog)  # shared per-IP budget: every path waits it out
        status = await redeem_giftcode_once(cog, player_id, giftcode, kid, session)

    if player_id == cog.get_test_fid():
        return status

    # No re-probing here: it would stall the queue 25+ min per member, so
    # detection runs as the separate preemptible state_resolve job.
    if status == "STATE_MISMATCH":
        await handle_state_mismatch(cog, player_id, kid, removal_collector, api_checks)
    elif status in REDEEMED_STATUSES:
        try:
            batch_insert_user_giftcodes(cog, [(player_id, giftcode, status)])
            if mark_code_validated(cog, giftcode):
                cog.logger.info(f"Code '{giftcode}' validated for the first time - sending to API")
                share_code(cog, giftcode)
        except Exception as db_err:
            cog.giftlog.exception(f"DATABASE ERROR saving status for {player_id}/{giftcode}: {db_err}")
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


def codes_in_message(cog, message) -> list:
    """The gift codes a message may hold: in its text, or in its embeds as official codes usually are."""
    candidates = _extract_content_codes(message.content) + _extract_embed_codes(message)
    return list(dict.fromkeys(filter(None, map(cog.clean_gift_code, candidates))))


HISTORY_SCAN_LIMIT = 75  # messages


def _scan_results(messages_scanned=0):
    return {
        'total_codes_found': 0,
        'new_codes': [],
        'existing_valid': [],
        'existing_invalid': [],
        'existing_pending': [],
        'validation_results': {},       # {new code: True, False, or None without a verdict}
        'messages_scanned': messages_scanned,
    }


async def scan_historical_messages(cog, channel: discord.TextChannel, alliance_id: int) -> dict:
    """Checks the gift codes in the channel's last messages and posts one summary. Returns _scan_results()."""
    try:
        cog.logger.info(f"Scanning historical messages in channel {channel.id} for alliance {alliance_id}")

        done_reactions = {str(icon) for icon in (theme.verifiedIcon, theme.deniedIcon, theme.warnIcon,
                                                 theme.questionIcon, theme.infoIcon)}
        messages = []
        async for message in channel.history(limit=HISTORY_SCAN_LIMIT, oldest_first=False):
            # Skip our own messages, messages with nothing to parse, and ones we already reacted to
            if message.author == cog.bot.user or not (message.content or message.embeds):
                continue
            if any(reaction.me and str(reaction.emoji) in done_reactions for reaction in message.reactions):
                continue
            messages.append(message)
        cog.logger.info(f"Found {len(messages)} messages to process")

        results = _scan_results(len(messages))
        found_in = {}   # code -> its newest message
        buckets = {None: 'new_codes', 'validated': 'existing_valid', 'invalid': 'existing_invalid'}
        for message in messages:
            for giftcode in codes_in_message(cog, message):
                if giftcode not in found_in:
                    found_in[giftcode] = message
                    results[buckets.get(stored_code_status(cog, giftcode), 'existing_pending')].append(giftcode)
        results['total_codes_found'] = len(found_in)

        for giftcode in results['new_codes']:
            save_pending_code(cog, giftcode)
            is_valid, _ = await validate_gift_code_immediately(cog, giftcode, "historical_scan")
            results['validation_results'][giftcode] = is_valid

            if is_valid is None:
                # No verdict (usually captcha throttle): stays validating, re-check soon.
                schedule_revalidation(cog, giftcode, "history_scan")
            elif is_valid:
                share_code(cog, giftcode)
                await _process_auto_use(cog, giftcode)

            await _react(
                found_in[giftcode], theme.warnIcon if is_valid is None else theme.verifiedIcon if is_valid else theme.deniedIcon)
            await asyncio.sleep(1.0)

        for giftcode, message in found_in.items():
            if giftcode not in results['validation_results']:
                await _react(message, theme.infoIcon)

        await _send_scan_results_message(cog, channel, results, alliance_id)
        cog.logger.info(f"History scan complete. Results: {results}")
        return results

    except Exception as e:
        cog.logger.exception(f"Error scanning historical messages: {e}")
        return _scan_results()


async def _send_scan_results_message(cog, channel: discord.TextChannel, results: dict, alliance_id: int):
    """Send a consolidated scan results message to the channel."""
    try:
        cog.alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
        row = cog.alliance_cursor.fetchone()
        alliance_name = row[0] if row else f"Alliance {alliance_id}"

        new, old = [], []
        for icon, label, verdict, key in ((theme.verifiedIcon, "Working", True, 'existing_valid'),
                                          (theme.deniedIcon, "Invalid", False, 'existing_invalid'),
                                          (theme.warnIcon, "Still being checked", None, 'existing_pending')):
            found = [code for code, valid in results['validation_results'].items() if valid is verdict]
            if found:
                more = f" and {len(found) - 5} more" if len(found) > 5 else ""  # keeps the message short
                new.append(f"{icon} **{label} ({len(found)}):** " + ", ".join(f"`{code}`" for code in found[:5]) + more)
            if results[key]:
                old.append(f"{icon} **{label}:** {len(results[key])}")

        await ui_v2.send(channel, ui_v2.post(
            f"{theme.searchIcon} Channel History Scan",
            f"**{alliance_name}** · {count_text(results['total_codes_found'], 'gift code')} in "
            f"{count_text(results['messages_scanned'], 'message')}",
            *(["**New codes**\n" + "\n".join(new)] if new else []),
            *(["**Already known**\n" + "\n".join(old)] if old else []),
            ui_v2.note("The reaction on each message shows how its code did")))

    except Exception as e:
        cog.logger.exception(f"Error sending scan results message: {e}")


def cleanup_old_invalid_codes(cog):
    """Remove invalid gift codes older than 7 days, with their redemption records."""
    try:
        cutoff_date = (datetime.now() - timedelta(days=7)).isoformat()
        cog.cursor.execute("DELETE FROM gift_codes WHERE validation_status = 'invalid' AND date < ?", (cutoff_date,))
        deleted = cog.cursor.rowcount
        if deleted:
            cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode NOT IN (SELECT giftcode FROM gift_codes)")
        cog.conn.commit()
        cog.logger.info(f"Cleaned up {deleted} invalid gift codes older than 7 days")
    except Exception as e:
        cog.logger.exception(f"Error during invalid codes cleanup: {e}")


PERIODIC_VALIDATION_LIMIT = 20  # codes per run


async def periodic_validation_loop_body(cog):
    """Body of the periodic validation loop. Called from the @tasks.loop on the cog."""
    loop_start_time = datetime.now()
    cog.logger.info(f"GiftOps: periodic_validation_loop running at {loop_start_time.strftime('%Y-%m-%d %H:%M:%S')}")

    try:
        if cog._last_cleanup_date != loop_start_time.date():
            cog.logger.info("Running daily cleanup of old invalid gift codes...")
            cleanup_old_invalid_codes(cog)
            cog._last_cleanup_date = loop_start_time.date()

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

        test_fid, fid_source = await resolve_periodic_validation_fid(cog)
        if test_fid is None:
            return
        cog.logger.info(f"GiftOps: Using {fid_source} ID {test_fid} for periodic validation.")

        outcomes = []
        for giftcode, current_status in codes_to_check:
            if len(outcomes) >= PERIODIC_VALIDATION_LIMIT:
                cog.logger.info(f"GiftOps: Reached periodic validation limit of {PERIODIC_VALIDATION_LIMIT} codes per run.")
                break

            # New codes are top priority: yield while any interactive/new-code
            # validation is pending so periodic checks never delay them.
            while cog._priority_validation_pending > 0:
                await asyncio.sleep(0.5)

            try:
                cog.logger.info(f"GiftOps: Periodically validating code '{giftcode}' (current status: {current_status})")

                # Lock per code (not the whole run) so an interactive add isn't blocked behind the
                # entire loop. Skip the cache so a redeemed code still gets probed against the live API.
                async with cog._validation_lock:
                    status = await claim_giftcode_rewards_wos(cog, test_fid, giftcode, skip_cache=True)
                    cog._last_validation_claim_by_fid[str(test_fid)] = time.monotonic()  # share the clock so immediate validations space off this FID
                outcomes.append(status)
                await _apply_periodic_result(cog, giftcode, current_status, status, test_fid)

                # Wait between validations to avoid rate limiting
                await asyncio.sleep(random.uniform(30.0, 60.0))

            except Exception as e:
                cog.logger.exception(f"Error validating code '{giftcode}' during periodic check: {e}")
                await asyncio.sleep(5)

        cog.logger.info(f"GiftOps: Periodic validation complete. Checked: {len(outcomes)}, "
                        f"Invalidated: {sum(status in INVALID_REASONS for status in outcomes)}, "
                        f"Still valid: {sum(status in VALID_REDEEM_STATUSES for status in outcomes)}, "
                        f"Duration: {datetime.now() - loop_start_time}")

    except Exception as e:
        cog.logger.exception(f"GiftOps: Error in periodic_validation_loop: {str(e)}")
        # Wait before next attempt to avoid rapid error loops
        await asyncio.sleep(60)


async def _apply_periodic_result(cog, giftcode, current_status, status, test_fid):
    if status in INVALID_REASONS:
        cog.logger.info(f"GiftOps: Code '{giftcode}' is now invalid (status: {status}). Updating database.")
        cog.cursor.execute("UPDATE gift_codes SET validation_status = 'invalid' WHERE giftcode = ?", (giftcode,))
        # Clear redemption status for the test fid
        cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ? AND fid = ?", (giftcode, test_fid))
        cog.conn.commit()
        unshare_code(cog, giftcode)
        await _dm_global_admins(cog, ui_v2.post(
            f"{theme.deniedIcon} Gift Code Expired",
            f"`{giftcode}` stopped working and was marked invalid ({status}).", color=theme.emColor2))
    elif status not in VALID_REDEEM_STATUSES:
        cog.logger.info(f"GiftOps: Code '{giftcode}' returned status '{status}' during periodic validation.")
    elif current_status == 'pending':
        cog.logger.info(f"GiftOps: Code '{giftcode}' confirmed valid. Updating status to 'validated'.")
        mark_code_validated(cog, giftcode)
        share_code(cog, giftcode)
        await start_auto_redemption(cog, giftcode, source='periodic-auto')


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


async def _resume_or_post_progress(cog, channel, layout, process):
    """Reuse the persisted progress message on a resumed run; post a new one only
    when none is saved or it can't be fetched (then persist the new id)."""
    if channel is None:
        return None
    saved_id = ((process or {}).get('details') or {}).get('progress_message_id')
    if saved_id:
        try:
            msg = await channel.fetch_message(saved_id)
            try:
                await ui_v2.change(msg, layout)
            except Exception:
                pass
            return msg
        except Exception:
            pass  # deleted/unreachable — fall through to a fresh post
    try:
        msg = await ui_v2.send(channel, layout)
    except Exception as e:
        cog.logger.exception(f"GiftOps: Error sending initial status message: {e}")
        return None
    _persist_progress_message_id(cog, process, msg.id)
    return msg


MEMBER_PROCESS_DELAY = 1.0          # seconds between members, +-30%
API_RATE_LIMIT_COOLDOWN = 60.0      # seconds before a member is tried again
MAX_RETRY_CYCLES = 10
RESULT_BATCH_SIZE = 10              # redemptions stored at once
PROGRESS_INTERVAL = 5               # seconds between edits of the progress post

# status -> why the redemption failed for the member
FAIL_REASONS = {
    "ROLE_NOT_EXIST": "Account no longer exists",
    "LOGIN_EXPIRED_MID_PROCESS": "Processing Error (LOGIN_EXPIRED_MID_PROCESS)",
    "ERROR": "Processing Error (ERROR)",
    "UNKNOWN_API_RESPONSE": "Processing Error (UNKNOWN_API_RESPONSE)",
    "TOO_POOR_SPEND_MORE": "VIP level too low",
    "TOO_SMALL_SPEND_MORE": "Furnace level too low",
    "STATE_MISMATCH": "Wrong state on file",
    "NO_STATE": "No state on file",
    "DB_UNAVAILABLE": "Bot couldn't read its database",
}
# Tried again up to MAX_RETRY_CYCLES times
RETRY_REASONS = {
    "TIMEOUT_RETRY": "API rate limited",
    "CONNECTION_ERROR": "Couldn't reach the WOS API",
}


class _AllianceRun:
    """One code for one alliance: who redeemed it, who failed, and the live progress post."""

    def __init__(self, cog, alliance_id, alliance_name, giftcode, total):
        self.cog = cog
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.giftcode = giftcode
        self.total = total
        self.redeemed = []          # nicknames
        self.already = []           # nicknames
        self.failed = {}            # fid -> (nickname, reason, cycles attempted)
        self.failed_by_status = {}  # status -> [(nickname, fid)]
        self.retry_queue = []       # (fid, nickname, cycles done, time of the next try)
        self.message = None
        self.last_update = time.time()

    def _headline(self):
        processed = len(self.redeemed) + len(self.already) + len(self.failed)
        return f"`{self.giftcode}` · **{self.alliance_name}** · {processed} of {count_text(self.total, 'member')}"

    def progress(self, title, *, color=None, include_errors=False):
        parts = [
            self._headline(),
            f"{theme.verifiedIcon} **Redeemed:** `{len(self.redeemed)}`\n"
            f"{theme.giftIcon} **Already redeemed:** `{len(self.already)}`\n"
            + (f"{theme.refreshIcon} **Retrying:** `{len(self.retry_queue)}`\n" if self.retry_queue else "")
            + f"{theme.deniedIcon} **Failed:** `{len(self.failed)}`"]
        if include_errors and self.failed_by_status:
            room = POST_TEXT_MAX - sum(map(len, parts)) - len(title)
            parts += [ui_v2.separator(), "**Why it failed**\n" + error_breakdown(self.failed_by_status, room)]
        return ui_v2.post(title, *parts, color=color)

    def halted(self, title, reason, action):
        return ui_v2.post(title, self._headline(), f"**Reason:** {reason}\n{action}", color=theme.emColor2)

    async def update(self, layout):
        """Edits the progress post, when there is one."""
        if not self.message:
            return
        try:
            await ui_v2.change(self.message, layout)
            self.last_update = time.time()
        except Exception as e:
            self.cog.logger.warning(f"GiftOps: Failed to edit progress message for alliance {self.alliance_id}: {e}")

    def log_summary(self):
        halted = [f"- {nick} ({fid}): Halted in retry (Next Cycle: {cycle})" for fid, nick, cycle, _ in self.retry_queue]
        failed = halted + [f"- {nick} ({fid}): {reason} (Cycles Attempted: {cycles})"
                           for fid, (nick, reason, cycles) in self.failed.items()]
        lines = [
            "\n",
            "--- Redemption Summary Start ---",
            f"Alliance: {self.alliance_name} ({self.alliance_id})",
            f"Gift Code: {self.giftcode}",
            f"Master Code Status at Log Time: {stored_code_status(self.cog, self.giftcode)}",
            f"Run Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "------------------------",
            f"Total Members: {self.total}",
            f"Successful: {len(self.redeemed)}",
            f"Already Redeemed: {len(self.already)}",
            f"Failed: {len(self.failed)}",
            "------------------------",
        ]
        for label, names in (("Successful", self.redeemed), ("Already Redeemed", self.already), ("Failed", failed)):
            if names:
                lines += [f"\n{label} Users ({len(names)}):", *names]
        self.cog.logger.info("\n".join([*lines, "--- Redemption Summary End ---\n"]))


def _known_invalid_reason(cog, giftcode):
    """Why the code can't be redeemed, or None. A code the test ID saw fail is marked invalid."""
    if stored_code_status(cog, giftcode) == 'invalid':
        cog.logger.info(f"GiftOps: Code {giftcode} is already marked as 'invalid' in the database.")
        return "Code previously marked as invalid"

    cog.cursor.execute("SELECT status FROM user_giftcodes WHERE fid = ? AND giftcode = ?", (cog.get_test_fid(), giftcode))
    row = cog.cursor.fetchone()
    if not row or row[0] not in INVALID_REASONS:
        return None
    cog.logger.info(f"GiftOps: Code {giftcode} known to be invalid via test ID (status: {row[0]}). Marking invalid.")
    mark_code_invalid(cog, giftcode)
    unshare_code(cog, giftcode)
    return f"{INVALID_REASONS[row[0]]} ({row[0]})"


async def use_giftcode_for_alliance(cog, alliance_id, giftcode, process=None):
    """Redeems the code for every member. False when it didn't get to everyone."""
    cog.logger.info(f"GiftOps: Starting use_giftcode_for_alliance for Alliance {alliance_id}, Code {giftcode}")
    channel = None
    # Collected so the alliance gets one summary message, not one per member.
    removals, api_checks = [], []

    try:
        cog.alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
        name_result = cog.alliance_cursor.fetchone()
        if not name_result:
            cog.logger.error(f"GiftOps: Could not find alliance {alliance_id}.")
            return False
        alliance_name = name_result[0]

        # A missing/unreachable progress channel must not stop redemption —
        # redeem anyway and just skip the live progress posts.
        cog.alliance_cursor.execute("SELECT redemption_channel_id FROM alliancesettings WHERE alliance_id = ?", (alliance_id,))
        channel_result = cog.alliance_cursor.fetchone()
        channel_id = channel_result[0] if channel_result else None
        channel = cog.bot.get_channel(channel_id) if channel_id else None
        if channel is None:
            cog.logger.warning(
                f"GiftOps: No reachable channel for alliance {alliance_name} "
                f"(channel_id={channel_id}); redeeming without progress posts."
            )

        invalid_reason = _known_invalid_reason(cog, giftcode)
        if invalid_reason:
            if channel:
                await ui_v2.send(channel, ui_v2.post(
                    f"{theme.deniedIcon} Gift Code Invalid",
                    f"{theme.giftIcon} **Gift code:** `{giftcode}`\n"
                    f"{theme.allianceIcon} **Alliance:** {alliance_name}\n"
                    f"{theme.deniedIcon} **Reason:** {invalid_reason}", color=theme.emColor2))
            return False

        with sqlite3.connect('db/users.sqlite') as users_conn:
            members = named_members(users_conn.execute(
                "SELECT fid, nickname FROM users WHERE alliance = ?", (str(alliance_id),)).fetchall())
        if not members:
            cog.logger.info(f"GiftOps: No members found for alliance {alliance_id} ({alliance_name}).")
            return False
        cog.logger.info(f"GiftOps: Found {len(members)} members for {alliance_name}.")

        run = _AllianceRun(cog, alliance_id, alliance_name, giftcode, len(members))
        to_process = []         # (fid, nickname, cycles done)
        batch_results = []      # (fid, giftcode, status) not stored yet

        cached_statuses = batch_get_user_giftcode_status(cog, giftcode, [fid for fid, _ in members])
        for fid, nickname in members:
            if cached_statuses.get(fid) in REDEEMED_STATUSES:
                run.already.append(nickname)
            else:
                # Cached failures are retried - only conclusive successes skip.
                to_process.append((fid, nickname, 0))
        cog.logger.info(f"GiftOps: Pre-processed {len(cached_statuses)} members from cache. {len(to_process)} remaining.")

        running_title = f"{theme.giftIcon} Redeeming Gift Code"
        run.message = await _resume_or_post_progress(cog, channel, run.progress(running_title), process)

        process_queue_cog = cog.bot.get_cog('ProcessQueue')
        halted = stopped_by_admin = False
        while to_process or run.retry_queue:
            if process_queue_cog and process_queue_cog.stop_requested():
                cog.logger.info(f"GiftOps: redemption of {giftcode} for {alliance_name} stopped by an admin")
                stopped_by_admin = True
                break

            # Cooperative preemption: yield to higher-priority work between players.
            # Only terminal statuses in batch_results are persisted; the retry queue and
            # unfinalised failures are dropped and re-attempted from scratch on resume
            # (DB dedup keeps correctness).
            if process_queue_cog and process_queue_cog.should_preempt():
                cog.logger.info(
                    f"GiftOps: Preempting redemption for {alliance_name} - higher priority work waiting "
                    f"(pending retry_queue={len(run.retry_queue)}, unfinalised failed={len(run.failed)}, "
                    f"remaining active={len(to_process)})"
                )
                batch_process_alliance_results(cog, batch_results)
                await finish_removals(cog, api_checks, removals, confirm=False)
                raise PreemptedException()

            now = time.time()
            to_process += [item[:3] for item in run.retry_queue if item[3] <= now]
            run.retry_queue = [item for item in run.retry_queue if item[3] > now]
            if not to_process:
                await asyncio.sleep(max(0.1, min(item[3] for item in run.retry_queue) - now))
                continue

            fid, nickname, cycle = to_process.pop(0)
            cycle += 1
            cog.logger.info(f"GiftOps: Processing ID {fid} ({nickname}), Cycle {cycle}/{MAX_RETRY_CYCLES}")
            try:
                await asyncio.sleep(random.uniform(MEMBER_PROCESS_DELAY * 0.7, MEMBER_PROCESS_DELAY * 1.3))
                status = await claim_giftcode_rewards_wos(
                    cog, fid, giftcode, removal_collector=removals, api_checks=api_checks)
            except Exception as claim_err:
                cog.logger.exception(f"GiftOps: Unexpected error during claim for {fid}: {claim_err}")
                status = "ERROR"

            if status in INVALID_REASONS:
                cog.logger.info(f"GiftOps: Code {giftcode} became invalid (status: {status}) while processing {fid}. Marking as invalid in DB.")
                halted = True
                mark_code_invalid(cog, giftcode)
                unshare_code(cog, giftcode)
                await run.update(run.halted(
                    f"{theme.deniedIcon} Gift Code Invalid", f"{INVALID_REASONS[status]} ({status})",
                    "Redemption stopped and the code was marked invalid."))
                run.failed[fid] = (nickname, f"Led to code invalidation ({status})", cycle)
                break

            if status == "SIGN_ERROR":
                cog.logger.error(f"GiftOps: Sign error detected (likely wrong encrypt key). Stopping redemption for alliance {alliance_id}.")
                halted = True
                await run.update(run.halted(
                    f"{theme.warnIcon} Redemption Stopped", "Sign error (wrong encryption key)",
                    "Check the bot's configuration."))
                break

            if status in RETRY_REASONS and cycle < MAX_RETRY_CYCLES:
                run.retry_queue.append((fid, nickname, cycle, time.time() + API_RATE_LIMIT_COOLDOWN))
            else:
                batch_results.append((fid, giftcode, status))
                if status == "SUCCESS":
                    run.redeemed.append(nickname)
                elif status in REDEEMED_STATUSES:
                    run.already.append(nickname)
                else:
                    reason = (f"{RETRY_REASONS[status]} after {MAX_RETRY_CYCLES} attempts" if status in RETRY_REASONS
                              else FAIL_REASONS.get(status, f"Unhandled status: {status}"))
                    run.failed[fid] = (nickname, reason, cycle)
                    run.failed_by_status.setdefault(status, []).append((nickname, fid))
                if len(batch_results) >= RESULT_BATCH_SIZE:
                    batch_process_alliance_results(cog, batch_results)
                    batch_results = []

            if run.message and time.time() - run.last_update > PROGRESS_INTERVAL:
                await run.update(run.progress(running_title))

        if not halted:
            title = (f"{theme.warnIcon} Redemption Stopped by an Admin" if stopped_by_admin
                     else f"{theme.verifiedIcon} Redemption Complete")
            color = (theme.emColor3 if not run.failed else
                     theme.emColor4 if run.redeemed or run.already else theme.emColor2)
            await run.update(run.progress(title, color=color, include_errors=True))

        batch_process_alliance_results(cog, batch_results)
        run.log_summary()

        # Opt-in per-alliance results post after the run; the API step never delays it.
        await post_redemption_summary(cog, channel, alliance_id, alliance_name, giftcode,
                                      run.redeemed, run.already, run.failed)
        await finish_removals(cog, api_checks, removals, confirm=True)
        return not (halted or stopped_by_admin)

    except PreemptedException:
        raise
    except Exception as e:
        cog.logger.exception(f"GiftOps: UNEXPECTED ERROR in use_giftcode_for_alliance for {alliance_id}/{giftcode}: {str(e)}")
        try:
            # Apply the removals collected before the run failed.
            if removals:
                await finish_removals(cog, api_checks, removals, confirm=False)
        except Exception:
            pass
        try:
            if channel:
                await channel.send(f"{theme.warnIcon} An unexpected error occurred processing `{giftcode}` for {alliance_name}.")
        except Exception:
            pass
        return False
