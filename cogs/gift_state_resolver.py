"""Discover a player's state (kid) via a gift-code probe.

The API checks fid+kid before the code, so an invalid code reveals the state with no
redemption: a wrong kid returns 40020, the correct kid returns 40014. Probes are
per-FID rate limited, so we try the alliance state, alliance-mates' states, then a
bounded window around the last-known state, and resolve different FIDs in parallel.
"""
import asyncio
import hashlib
import random
import sqlite3
import string
import time
from contextlib import closing
from datetime import datetime, timedelta

import requests
from requests.adapters import HTTPAdapter

from .browser_headers import get_headers

PER_FID_INTERVAL = 2.2      # seconds between probes on the SAME fid (per-FID limit)
THROTTLE_BACKOFF = 4.0      # extra wait after a TOO FREQUENT (40019)
MAX_PROBE_RETRIES = 4       # retries for a single (fid,kid) when throttled/transient
PROGRESS_EVERY = 30         # log a scan-progress heartbeat every N probes (~once a minute at this pace)
CHECKPOINT_EVERY = 10       # save a range scan's resume point every N probes
TRANSFER_WINDOW = 200       # state transfers stay within ~200 IDs of the origin (same transfer group)


class StateResolveInterrupted(Exception):
    """Raised by the caller's `wait_until_idle` to make the resolver stop and yield."""


class StateResolveUnavailable(Exception):
    """The API gave no answer for a state after every retry; the scan resumes there later."""


def _connect(name):
    return closing(sqlite3.connect(f'db/{name}.sqlite', timeout=30.0))


def _rows(name, sql, params=()):
    with _connect(name) as conn:
        return conn.execute(sql, params).fetchall()


def _row(name, sql, params=()):
    with _connect(name) as conn:
        return conn.execute(sql, params).fetchone()


def _write(name, sql, *rows):
    """Runs a change once per row of parameters, in one transaction."""
    with _connect(name) as conn, conn:
        conn.executemany(sql, rows or [()])


def _probe_code():
    """A code that cannot be a real gift code, so a probe never redeems anything."""
    return "ZZ" + "".join(random.choices(string.ascii_uppercase + string.digits, k=14))


def sign_request(secret, data):
    """The form data of a game API request with the signature it needs."""
    encoded = "&".join(f"{k}={data[k]}" for k in sorted(data))
    return {"sign": hashlib.md5(f"{encoded}{secret}".encode()).hexdigest(), **data}


def make_session(cog):
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=cog.retry_config))
    session.headers.update(get_headers(cog.wos_giftcode_redemption_url))
    return session


# err_code of every answer about the code itself, which the game only gives when fid+kid is a player
RESOLVED_CODES = {20000, 40005, 40006, 40007, 40008, 40011, 40014, 40017, 40018}


def classify_probe(status_code, payload):
    """match | nomatch | throttle | error, from a probe's HTTP status + JSON body."""
    if status_code in (429, 500, 502, 503, 504):
        return "throttle"
    err = payload.get("err_code")
    if err == 40019:                       # TOO FREQUENT
        return "throttle"
    if err == 40020:                       # USER INFO ERROR - fid+kid didn't resolve
        return "nomatch"
    return "match" if err in RESOLVED_CODES else "error"


async def _probe(cog, session, fid, kid, code):
    from . import gift_redemption
    data = {"fid": str(fid), "cdk": code, "kid": str(kid), "time": str(int(time.time()))}
    data = sign_request(cog.wos_encrypt_key, data)
    await gift_redemption.await_rate_limit(cog)  # probes spend the same per-IP budget as redemption
    try:
        response = await asyncio.to_thread(session.post, cog.wos_giftcode_url, data=data, timeout=(10, 30))
    except requests.exceptions.RequestException:
        return "error"
    gift_redemption.note_rate_limit(cog, response)
    try:
        body = response.json()
    except ValueError:
        body = {}
    return classify_probe(response.status_code, body)


def _candidate_kids(fid):
    """Ordered kid candidates for `fid`: the alliance's bound state, then the states
    alliance-mates are in (most common first). Best-effort; DB errors -> []."""
    try:
        alliance = get_member_alliance(fid)
        mates = _rows('users', "SELECT kid FROM users WHERE alliance = ? AND kid IS NOT NULL "
                               "GROUP BY kid ORDER BY COUNT(*) DESC", (alliance,)) if alliance else []
    except sqlite3.Error:
        return []
    try:
        home = get_alliance_kid(alliance)
    except sqlite3.Error:
        home = None
    return list(dict.fromkeys(([] if home is None else [home]) + [kid for (kid,) in mates]))


def _reference_center(fid):
    """State to center a transfer-window scan on: the member's own (possibly stale) kid
    if they have one - a transfer lands within ~200 of it - else their alliance's state."""
    kid, alliance = _row('users', "SELECT kid, alliance FROM users WHERE fid = ?", (fid,)) or (None, None)
    return kid if kid is not None else get_alliance_kid(alliance)


def _window_kids(center, width):
    """States within `width` of `center`, nearest first (center+1, -1, +2, ...), clamped to >=1."""
    return [k for d in range(1, width + 1) for k in (center + d, center - d) if k >= 1]


def _likely_kids(fid, prefer, window):
    """Alliance and mate states, long-shot guesses, then the transfer window, nearest first."""
    kids = [*_candidate_kids(fid), *prefer]
    center = _reference_center(fid) if window else None
    if center is not None:
        kids += _window_kids(center, window)
    return list(dict.fromkeys(kids))


async def _probe_with_retries(cog, session, fid, kid, code, pace, wait_until_idle, *, first):
    for attempt in range(MAX_PROBE_RETRIES):
        if wait_until_idle is not None:
            await wait_until_idle()
        if not (first and attempt == 0):
            await asyncio.sleep(pace)
        result = await _probe(cog, session, fid, kid, code)
        if result in ("match", "nomatch"):
            return result
        await asyncio.sleep(THROTTLE_BACKOFF)
    # An outage is not a "no": moving on would skip the right state and mark the member done.
    raise StateResolveUnavailable(kid)


async def resolve_state(cog, fid, *, scan_range=None, start_at=None, window=TRANSFER_WINDOW,
                        pace=PER_FID_INTERVAL, wait_until_idle=None, on_progress=None,
                        on_checkpoint=None, prefer=()):
    """Find `fid`'s true state, or None: likely states first, then `scan_range` from `start_at`
    (a resume skips the likely phase). Hours per member on a wide range, so never inline.
    `wait_until_idle` runs before every probe and raises StateResolveInterrupted to stop;
    `on_checkpoint(next_kid)` records where a range scan should resume."""
    likely = await asyncio.to_thread(_likely_kids, fid, prefer, window)
    if start_at is not None and scan_range:
        # Resuming: the sweep reaches anything from start_at on; earlier likely states may be new.
        likely = [k for k in likely if not start_at <= k <= scan_range[1]]
    tried = set(likely)
    sweep = []
    if scan_range:
        lo, hi = scan_range
        sweep = [k for k in range(max(lo, start_at or lo), hi + 1) if k not in tried]
    ordered = likely + sweep
    if not ordered:
        return None

    session = make_session(cog)
    code = _probe_code()
    cog.logger.info(f"GiftOps: resolving state for FID {fid} - up to {len(ordered)} probes "
                    f"(~{int(len(ordered) * (pace + 1)) // 60} min)")
    probes, next_beat, next_kid = 0, PROGRESS_EVERY, None
    try:
        for index, kid in enumerate(ordered):
            if index >= len(likely):
                next_kid = kid
                if on_checkpoint is not None and (index == len(likely) or probes % CHECKPOINT_EVERY == 0):
                    await on_checkpoint(kid)
            result = await _probe_with_retries(cog, session, fid, kid, code, pace, wait_until_idle,
                                               first=probes == 0)
            probes += 1
            if result == "match":
                next_kid = None
                cog.logger.info(f"GiftOps: resolved state for FID {fid} -> {kid} after {probes} probe(s)")
                return kid
            if probes >= next_beat:
                cog.logger.info(f"GiftOps: FID {fid} state scan - {probes}/{len(ordered)} states checked")
                next_beat += PROGRESS_EVERY
                if on_progress is not None:
                    await on_progress(probes, len(ordered))
        next_kid = None
        cog.logger.info(f"GiftOps: no state found for FID {fid} after {probes} probe(s)")
        return None
    finally:
        session.close()
        if next_kid is not None and on_checkpoint is not None:
            await on_checkpoint(next_kid)  # interrupted mid-range: resume on this unanswered state


# --- Alliance -> state binding (majority vote over members' known kid) --------------

BIND_THRESHOLD = 0.6        # a state must hold this share of known-kid members to bind
BIND_MIN_KNOWN = 3          # and at least this many members must have a known kid


def state_distributions():
    """{alliance: [(kid, count), ...] most-common first} for members with a known kid, in one query."""
    by_alliance = {}
    for alliance, kid, count in _rows('users', "SELECT alliance, kid, COUNT(*) FROM users WHERE kid IS NOT NULL "
                                               "GROUP BY alliance, kid ORDER BY COUNT(*) DESC"):
        by_alliance.setdefault(alliance, []).append((kid, count))
    return by_alliance


def compute_alliance_binding(distribution):
    """Majority state in an alliance's `distribution` of known kids.
    Returns (kid, share, known_count), or None when too few knowns / no clear winner."""
    if not distribution:
        return None
    known = sum(count for _, count in distribution)
    top_kid, top_count = distribution[0]
    share = top_count / known
    # A unanimous small alliance is still a confident bind even below BIND_MIN_KNOWN.
    if (known < BIND_MIN_KNOWN and share < 1.0) or share < BIND_THRESHOLD:
        return None
    return (top_kid, share, known)


def apply_alliance_binding(alliance_id, kid):
    """Write the alliance's bound state to alliance_list.kid."""
    _write('alliance', "UPDATE alliance_list SET kid = ? WHERE alliance_id = ?", (kid, alliance_id))


def get_alliance_kid(alliance_id):
    """The alliance's currently-bound state, or None."""
    row = _row('alliance', "SELECT kid FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
    return row[0] if row else None


def get_member_alliance(fid):
    """The member's alliance, or None."""
    row = _row('users', "SELECT alliance FROM users WHERE fid = ?", (fid,))
    return row[0] if row else None


def is_multistate(alliance_id):
    """True if the alliance is flagged multistate (members span many states - never bound)."""
    row = _row('alliance', "SELECT multistate FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
    return bool(row and row[0])


def left_alliance_state(alliance_id, kid):
    """True when `kid` isn't the state of the single-state alliance `alliance_id`."""
    if alliance_id is None or is_multistate(alliance_id):
        return False
    home = get_alliance_kid(alliance_id)
    return home is not None and int(home) != int(kid)


def set_multistate(alliance_id, on):
    """Flag/unflag an alliance as multistate. Flagging clears any home state and lock."""
    changes = "multistate = 1, kid = NULL, state_locked = 0" if on else "multistate = 0"
    _write('alliance', f"UPDATE alliance_list SET {changes} WHERE alliance_id = ?", (alliance_id,))


def survey_alliance_bindings():
    """Per alliance: proposed binding + confidence, without writing anything. Returns
    [{alliance_id, name, current_kid, multistate, state_locked, proposed_kid, share, known, distribution}]."""
    distributions = state_distributions()
    report = []
    for alliance_id, name, current_kid, multistate, state_locked in _rows(
            'alliance', "SELECT alliance_id, name, kid, COALESCE(multistate, 0), COALESCE(state_locked, 0) "
                        "FROM alliance_list"):
        distribution = distributions.get(str(alliance_id), [])
        kid, share, known = (None if multistate else compute_alliance_binding(distribution)) or (None, None, 0)
        report.append({
            "alliance_id": alliance_id, "name": name, "current_kid": current_kid,
            "multistate": bool(multistate), "state_locked": bool(state_locked),
            "proposed_kid": kid, "share": share, "known": known, "distribution": distribution,
        })
    return report


def bind_all_alliances():
    """Apply the majority-vote binding to every alliance that has a confident winner and no state yet.
    Skips multistate alliances. Returns the applied rows."""
    applied = [row for row in survey_alliance_bindings()
               if row["proposed_kid"] is not None and row["current_kid"] is None]
    for row in applied:
        apply_alliance_binding(row["alliance_id"], row["proposed_kid"])
    return applied


MULTISTATE_MIN_STATES = 2       # genuine multi-state = at least this many states...
MULTISTATE_MIN_PER_STATE = 2    # ...each holding at least this many members


def looks_multistate(distribution):
    """True if an alliance's `distribution` genuinely spans states: no majority reaches BIND_THRESHOLD
    AND several states each hold several members. A few stray migrants in an otherwise
    single-state alliance do NOT trip this (that alliance still binds)."""
    if not distribution:
        return False
    known = sum(count for _, count in distribution)
    strong = sum(count >= MULTISTATE_MIN_PER_STATE for _, count in distribution)
    return distribution[0][1] / known < BIND_THRESHOLD and strong >= MULTISTATE_MIN_STATES


def auto_flag_multistate():
    """Flag currently-unbound alliances that genuinely span states (so they migrate to
    multistate instead of mis-binding). Existing members keep redeeming via their own kid.
    Returns the flagged rows."""
    flagged = [row for row in survey_alliance_bindings()
               if not row["multistate"] and row["current_kid"] is None and looks_multistate(row["distribution"])]
    for row in flagged:
        set_multistate(row["alliance_id"], True)
    return flagged


# --- Member state backfill ----------------------------------------------------------

_SET_KID = ("UPDATE users SET kid = ?, state_mismatch_at = NULL, kingdom_scan_next = NULL, "
            "kingdom_scan_done_at = NULL WHERE fid = ?")


def set_user_kid(fid, kid, *, conn=None):
    """Set a member's state and clear any wrong-state flag and scan progress.
    Pass `conn` to join the caller's transaction (not committed here)."""
    if conn is not None:
        conn.execute(_SET_KID, (kid, fid))
    else:
        _write('users', _SET_KID, (kid, fid))


# --- Wrong-state flag (set when redemption gets a 40020 for a member) ----------------

def flag_state_mismatch(fid):
    """Mark that the state on file for `fid` was rejected by the game."""
    flag_state_mismatch_many([fid])


def flag_state_mismatch_many(fids):
    """Mark the state on file for every fid as rejected by the game, in one transaction."""
    flagged_at = datetime.now().isoformat(timespec='seconds')
    with _connect('users') as conn, conn:
        conn.executemany("UPDATE users SET state_mismatch_at = ? WHERE fid = ?", [(flagged_at, fid) for fid in fids])


def scan_check(fid):
    """(needs a scan, the state the game rejected or None, alliance) for `fid`, in one read."""
    row = _row('users', f"SELECT {_NEEDS_SCAN}, CASE WHEN state_mismatch_at IS NOT NULL THEN kid END, alliance "
                        f"FROM users WHERE fid = ?", (fid,))
    return (bool(row[0]), row[1], row[2]) if row else (False, None, None)


def clear_state_mismatch_many(fids):
    """Drop the wrong-state flag for every fid without touching the stored state, in one transaction."""
    with _connect('users') as conn, conn:
        conn.executemany("UPDATE users SET state_mismatch_at = NULL WHERE fid = ?", [(fid,) for fid in fids])


def set_user_kid_many(fids, kid):
    """set_user_kid for every fid, in one transaction."""
    with _connect('users') as conn, conn:
        conn.executemany(_SET_KID, [(kid, fid) for fid in fids])


def fids_with_state_mismatch():
    """[(fid, nickname, kid, alliance, flagged_at), ...] for members the game rejected."""
    return _rows('users', "SELECT fid, nickname, kid, alliance, state_mismatch_at FROM users "
                          "WHERE state_mismatch_at IS NOT NULL ORDER BY state_mismatch_at DESC")


_MISSING_STATE = "kid IS NULL AND alliance IS NOT NULL AND alliance != ''"


def fids_missing_state():
    """Members with no state on file (redemption can't run for them)."""
    return [fid for (fid,) in _rows('users', f"SELECT fid FROM users WHERE {_MISSING_STATE}")]


def assign_alliance_kid_to_missing():
    """No-API backfill: stateless members inherit their alliance's state.
    Returns the fids updated - they were skipped by every redemption until now."""
    bindings = {str(alliance_id): kid for alliance_id, kid in _rows(
        'alliance', "SELECT alliance_id, kid FROM alliance_list "
                    "WHERE kid IS NOT NULL AND COALESCE(multistate, 0) = 0")}
    if not bindings:
        return []
    with _connect('users') as conn, conn:
        rows = conn.execute(f"SELECT fid, alliance FROM users WHERE {_MISSING_STATE}").fetchall()
        updates = [(bindings[str(alliance)], fid) for fid, alliance in rows if str(alliance) in bindings]
        conn.executemany(_SET_KID, updates)
    return [fid for _, fid in updates]


async def verify_add_state(cog, fid, alliance_id):
    """Add-time state for a member not yet in `users`. Returns (kid, verified):
    a home-state alliance is probed once - in that state -> (K, True), else (None, False);
    an alliance with no home state returns (None, False) without probing."""
    alliance_kid = await asyncio.to_thread(get_alliance_kid, alliance_id)
    if alliance_kid is None:
        return None, False
    session = make_session(cog)
    try:
        for _ in range(MAX_PROBE_RETRIES):
            result = await _probe(cog, session, fid, alliance_kid, _probe_code())
            if result != "throttle":
                break
            await asyncio.sleep(THROTTLE_BACKOFF)
    finally:
        session.close()
    return (alliance_kid, True) if result == "match" else (None, False)


# --- State scan: settings, targets, per-member resume point --------------------------

SCAN_RETRY_DAYS = 30          # a member a full scan didn't find is retried after this
SCAN_MAX_KINGDOM = 99999
_NEEDS_SCAN = ("(kid IS NULL OR state_mismatch_at IS NOT NULL) "
               "AND alliance IS NOT NULL AND alliance != ''")


def _settings(*keys):
    """{key: value} for the keys that are set."""
    return dict(_rows('settings', f"SELECT setting_key, setting_value FROM bot_global_settings "
                                  f"WHERE setting_key IN ({','.join('?' * len(keys))})", keys))


def _setting(key):
    return _settings(key).get(key)


def _put_setting(key, value):
    _write('settings', "INSERT OR REPLACE INTO bot_global_settings (setting_key, setting_value) VALUES (?, ?)",
           (key, str(value)))


def _highest_kid_on_file():
    return max(1, *(int(_row(name, f"SELECT MAX(kid) FROM {table}")[0] or 0)
                    for name, table in (('users', 'users'), ('alliance', 'alliance_list'))))


def scan_enabled():
    return _setting('kingdom_scan_enabled') == '1'


def get_scan_settings():
    """{'enabled', 'min', 'max', 'custom'}; without a saved range: 1 to the highest state on file."""
    stored = _settings('kingdom_scan_enabled', 'kingdom_scan_min', 'kingdom_scan_max')
    lo, hi = stored.get('kingdom_scan_min'), stored.get('kingdom_scan_max')
    custom = lo is not None and hi is not None
    return {
        'enabled': stored.get('kingdom_scan_enabled') == '1',
        'min': int(lo) if custom else 1,
        'max': int(hi) if custom else _highest_kid_on_file(),
        'custom': custom,
    }


def _forget_scan_progress():
    """Saved resume points and "not found" marks belong to the old range."""
    _write('users', "UPDATE users SET kingdom_scan_next = NULL, kingdom_scan_done_at = NULL")


def clear_scan_range():
    """Back to the default range: 1 to the highest state on file."""
    _write('settings', "DELETE FROM bot_global_settings WHERE setting_key = ?",
           ('kingdom_scan_min',), ('kingdom_scan_max',))
    _forget_scan_progress()


def set_scan_enabled(on):
    _put_setting('kingdom_scan_enabled', '1' if on else '0')


def get_transfer_cap():
    """Most of an alliance (in %) Auto-remove may drop at once on the API's word; None means no cap."""
    value = _setting('auto_remove_transfer_cap')
    return int(value) if value and value.isdigit() else None


def set_transfer_cap(percent):
    _put_setting('auto_remove_transfer_cap', percent or '')


def set_scan_range(lo, hi):
    if not (1 <= lo <= hi <= SCAN_MAX_KINGDOM):
        raise ValueError(f"range must satisfy 1 <= min <= max <= {SCAN_MAX_KINGDOM}")
    if _settings('kingdom_scan_min', 'kingdom_scan_max') != {'kingdom_scan_min': str(lo), 'kingdom_scan_max': str(hi)}:
        _put_setting('kingdom_scan_min', lo)
        _put_setting('kingdom_scan_max', hi)
        _forget_scan_progress()


def members_to_fix():
    """[(fid, nickname, kid, 'wrong'|'missing'), ...]: rejected states first, newest first."""
    missing = _rows('users', f"SELECT fid, nickname, NULL, 'missing' FROM users WHERE {_MISSING_STATE} "
                             f"AND state_mismatch_at IS NULL ORDER BY nickname")
    return [(fid, nick, kid, 'wrong') for fid, nick, kid, *_ in fids_with_state_mismatch()] + missing


def member_fix_counts():
    """{'wrong', 'missing'}: the Members to Fix counts, without loading the rows."""
    wrong, missing = _row('users', f"SELECT COALESCE(SUM(state_mismatch_at IS NOT NULL), 0), "
                                   f"COALESCE(SUM({_MISSING_STATE} AND state_mismatch_at IS NULL), 0) FROM users")
    return {'wrong': wrong, 'missing': missing}


def _retry_cutoff(now=None):
    return ((now or datetime.now()) - timedelta(days=SCAN_RETRY_DAYS)).isoformat(timespec='seconds')


_AUTO_SCAN_DUE = "(kingdom_scan_done_at IS NULL OR kingdom_scan_done_at < ?)"


def scan_targets(*, auto, now=None):
    """FIDs that need a scan. Auto-scan skips members a full scan missed in the last 30 days."""
    sql = f"SELECT fid FROM users WHERE {_NEEDS_SCAN}"
    params = ()
    if auto:
        sql += f" AND {_AUTO_SCAN_DUE}"
        params = (_retry_cutoff(now),)
    return [fid for (fid,) in _rows('users', sql + " ORDER BY fid", params)]


def scan_counts(now=None):
    """(waiting for auto-scan, needing any scan): the sizes of scan_targets(auto=True/False)."""
    return _row('users', f"SELECT COALESCE(SUM({_AUTO_SCAN_DUE}), 0), COUNT(*) FROM users WHERE {_NEEDS_SCAN}",
                (_retry_cutoff(now),))


def needs_scan(fid):
    return _row('users', f"SELECT 1 FROM users WHERE fid = ? AND {_NEEDS_SCAN}", (fid,)) is not None


def save_scan_position(fid, next_kid):
    _write('users', "UPDATE users SET kingdom_scan_next = ? WHERE fid = ?", (next_kid, fid))


def get_scan_position(fid):
    row = _row('users', "SELECT kingdom_scan_next FROM users WHERE fid = ?", (fid,))
    return row[0] if row else None


def mark_scan_done(fid):
    _write('users', "UPDATE users SET kingdom_scan_next = NULL, kingdom_scan_done_at = ? WHERE fid = ?",
           (datetime.now().isoformat(timespec='seconds'), fid))
