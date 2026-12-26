"""A gift_redeem handler must report the batch outcome that actually happened.
When use_giftcode_for_alliance bails (e.g. no channel, invalid code) it returns
False without raising; the handler used to record success=True regardless, so a
redemption that reached zero members still showed green. The batch result must
follow the return value.
"""
import asyncio
import logging
import types

import pytest

import cogs.alliance_api_sync as sync
import cogs.gift_redemption as gr
from v2_text import v2_text


def _run_handler(monkeypatch, use_return):
    recorded = {}

    async def fake_use(cog, alliance_id, giftcode, process=None):
        return use_return

    async def fake_start(cog, batch_id, alliance_id):
        pass

    async def fake_result(cog, batch_id, alliance_id, success):
        recorded['success'] = success

    monkeypatch.setattr(gr, 'use_giftcode_for_alliance', fake_use)
    monkeypatch.setattr(gr, '_record_batch_start', fake_start)
    monkeypatch.setattr(gr, '_record_batch_result', fake_result)

    cog = types.SimpleNamespace(logger=logging.getLogger('test'), captcha_solver=None)
    process = {'id': 1, 'alliance_id': 5, 'details': {'giftcode': 'CODE', 'batch_id': 'b1'}}
    asyncio.run(gr.handle_gift_redeem_process(cog, process))
    return recorded


def test_bailed_redemption_records_failure(monkeypatch):
    recorded = _run_handler(monkeypatch, use_return=False)
    assert recorded.get('success') is False


def test_successful_redemption_records_success(monkeypatch):
    recorded = _run_handler(monkeypatch, use_return=True)
    assert recorded.get('success') is True


# --- per-member outcome persistence (Redeem History) ---

import sqlite3

real_sleep = asyncio.sleep


def _drive(monkeypatch, status, preseed=None, claim=None, queue=None, members=1, post=None):
    """Run a full one-member redemption with the REAL batch persistence."""
    ac = sqlite3.connect(":memory:")
    ac.execute("CREATE TABLE alliancesettings (alliance_id INTEGER, channel_id INTEGER, redemption_channel_id INTEGER)")
    ac.execute("INSERT INTO alliancesettings VALUES (5, NULL, NULL)")
    ac.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
    ac.execute("INSERT INTO alliance_list VALUES (5, 'TestAlli')")
    ac.commit()

    mc = sqlite3.connect(":memory:")
    mc.execute("CREATE TABLE gift_codes (giftcode TEXT PRIMARY KEY, date TEXT, validation_status TEXT)")
    mc.execute("""CREATE TABLE user_giftcodes (
        fid INTEGER, giftcode TEXT, status TEXT, last_attempt_at TEXT,
        PRIMARY KEY (fid, giftcode))""")
    for row in (preseed or []):
        mc.execute("INSERT INTO user_giftcodes (fid, giftcode, status) VALUES (?, ?, ?)", row)
    mc.commit()

    cog = types.SimpleNamespace(
        alliance_cursor=ac.cursor(),
        cursor=mc.cursor(),
        conn=mc,
        get_test_fid=lambda: 999,
        captcha_solver=object(),
        bot=types.SimpleNamespace(get_channel=lambda cid: None, get_cog=lambda name: queue),
        logger=logging.getLogger("test"),
    )

    users_mem = sqlite3.connect(":memory:")
    users_mem.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance TEXT)")
    users_mem.executemany("INSERT INTO users VALUES (?, ?, '5')", [(1, 'member'), (2, 'other')][:members])
    users_mem.commit()
    real_connect = sqlite3.connect

    def fake_connect(path, *a, **k):
        if str(path).endswith("users.sqlite"):
            return users_mem
        return real_connect(path, *a, **k)

    claims = {"n": 0}

    async def fake_claim(cog_, fid, giftcode, **kw):
        claims["n"] += 1
        return status

    clock = {"t": 1000.0}

    async def fast_sleep(seconds):
        clock["t"] += max(float(seconds), 0.0)
        await real_sleep(0)

    async def _anoop(*a, **k):
        pass

    monkeypatch.setattr(gr.sqlite3, "connect", fake_connect)
    monkeypatch.setattr(gr.time, "time", lambda: clock["t"])
    monkeypatch.setattr(gr.asyncio, "sleep", fast_sleep)
    monkeypatch.setattr(gr.random, "uniform", lambda a, b: 0)
    monkeypatch.setattr(gr, "claim_giftcode_rewards_wos", claim or fake_claim)
    monkeypatch.setattr(gr, "post_redemption_summary", post or _anoop)

    if queue is None:
        assert asyncio.run(gr.use_giftcode_for_alliance(cog, 5, "CODE")) is (status != "SIGN_ERROR")
    else:
        with pytest.raises(gr.PreemptedException):
            asyncio.run(gr.use_giftcode_for_alliance(cog, 5, "CODE"))
    row = mc.execute(
        "SELECT status FROM user_giftcodes WHERE fid = 1 AND giftcode = 'CODE'"
    ).fetchone()
    return claims["n"], (row[0] if row else None)


def test_terminal_failure_is_persisted_for_history(monkeypatch):
    claims, stored = _drive(monkeypatch, "TOO_SMALL_SPEND_MORE")
    assert claims == 1
    assert stored == "TOO_SMALL_SPEND_MORE", "failures must reach Redeem History"


def test_cached_failure_is_retried_and_upgraded(monkeypatch):
    claims, stored = _drive(
        monkeypatch, "SUCCESS", preseed=[(1, "CODE", "CAPTCHA_INVALID")]
    )
    assert claims == 1, "a cached failure must not permanently exclude the member"
    assert stored == "SUCCESS"


def test_cached_success_is_not_retried(monkeypatch):
    claims, stored = _drive(
        monkeypatch, "SUCCESS", preseed=[(1, "CODE", "RECEIVED")]
    )
    assert claims == 0, "conclusive successes stay skipped"
    assert stored == "RECEIVED"


def test_used_count_excludes_persisted_failures():
    """Failures now live in user_giftcodes for Redeem History - the Used by
    counts must only count actual redemptions."""
    import cogs.gift_views as gv

    mc = sqlite3.connect(":memory:")
    mc.execute("CREATE TABLE gift_codes (giftcode TEXT PRIMARY KEY, date TEXT, validation_status TEXT)")
    mc.execute("CREATE TABLE user_giftcodes (fid INTEGER, giftcode TEXT, status TEXT, PRIMARY KEY (fid, giftcode))")
    mc.execute("INSERT INTO gift_codes VALUES ('CODE', '2026-07-01', 'validated')")
    for fid, status in [(1, "SUCCESS"), (2, "RECEIVED"), (3, "TOO_SMALL_SPEND_MORE"), (4, "CAPTCHA_INVALID")]:
        mc.execute("INSERT INTO user_giftcodes VALUES (?, 'CODE', ?)", (fid, status))
    mc.commit()

    assert gv.gift_code_rows(types.SimpleNamespace(cursor=mc.cursor())) == [("CODE", "2026-07-01", "validated", 2)]


def test_rejected_states_go_to_the_api_after_the_loop_and_before_removals(monkeypatch):
    events = []

    async def claim(cog_, fid, giftcode, *, removal_collector=None, api_checks=None, **kw):
        events.append("claim")
        api_checks.append((fid, 100))
        removal_collector.append(("5", fid, "member"))
        return "STATE_MISMATCH"

    async def confirm(cog_, checks, collector):
        events.append(("confirm", list(checks), list(collector)))
        return set()

    async def apply(cog_, candidates, *, api_confirmed):
        events.append("apply")
        return []

    async def api_off():
        return False

    async def post(*args):
        events.append("summary")

    monkeypatch.setattr(gr, "confirm_mismatches", confirm)
    monkeypatch.setattr(gr, "apply_removals", apply)
    monkeypatch.setattr(sync, "api_available_async", api_off)
    _drive(monkeypatch, None, claim=claim, post=post)
    assert events[-3:] == ["summary", ("confirm", [(1, 100)], [("5", 1, "member")]), "apply"]
    assert all(event == "claim" for event in events[:-3])


def test_preempt_flags_unconfirmed_members_instead_of_removing_them(monkeypatch):
    claimed, applied, flagged = [], [], []

    async def claim(cog_, fid, giftcode, *, removal_collector=None, api_checks=None, **kw):
        claimed.append(fid)
        api_checks.append((fid, 100))
        removal_collector.append(("5", fid, "member"))
        return "STATE_MISMATCH"

    async def apply(cog_, candidates, *, api_confirmed):
        assert not api_confirmed, "the game's rejection alone is not an API confirmation"
        applied.append(list(candidates))
        return []

    async def api_off():
        return False

    queue = types.SimpleNamespace(stop_requested=lambda: False, should_preempt=lambda: bool(claimed),
                                  update_details=lambda *a: None)
    monkeypatch.setattr(gr, "apply_removals", apply)
    monkeypatch.setattr(sync, "api_available_async", api_off)
    monkeypatch.setattr(gr.gift_state_resolver, "flag_state_mismatch_many", lambda fids: flagged.extend(fids))
    _drive(monkeypatch, None, claim=claim, queue=queue, members=2)
    assert claimed == [1] and flagged == [1] and applied == []


def test_preempt_without_the_api_keeps_the_immediate_removal(monkeypatch):
    claimed, applied = [], []

    async def claim(cog_, fid, giftcode, *, removal_collector=None, api_checks=None, **kw):
        claimed.append(fid)
        removal_collector.append(("5", fid, "member"))   # no API: nothing goes into api_checks
        return "STATE_MISMATCH"

    async def apply(cog_, candidates, *, api_confirmed):
        assert not api_confirmed, "the game's rejection alone is not an API confirmation"
        applied.append(list(candidates))
        return []

    async def api_off():
        return False

    queue = types.SimpleNamespace(stop_requested=lambda: False, should_preempt=lambda: bool(claimed),
                                  update_details=lambda *a: None)
    monkeypatch.setattr(gr, "apply_removals", apply)
    monkeypatch.setattr(sync, "api_available_async", api_off)
    _drive(monkeypatch, None, claim=claim, queue=queue, members=2)
    assert applied == [[("5", 1, "member")]]


# --- error breakdown in the final post ---

def _failed(count, first=1):
    return [(f"Player{n}", n) for n in range(first, first + count)]


def test_breakdown_names_the_members_of_a_short_group():
    text = gr.error_breakdown({"STATE_MISMATCH": [("Snow_Fox_", 111)], "TOO_SMALL_SPEND_MORE": _failed(2)}, 4000)
    lines = text.splitlines()
    assert lines[3].endswith("**1** member is hiding out in the wrong state.")
    assert "Snow\\_Fox\\_" in lines[4] and "(`111`)" in lines[4]
    assert "Player1" in lines[1] and "Player2" in lines[2]


def test_breakdown_shows_only_the_count_for_a_long_group():
    text = gr.error_breakdown({"STATE_MISMATCH": _failed(1, 500),
                               "TOO_SMALL_SPEND_MORE": _failed(gr.BREAKDOWN_NAMES_MAX + 1)}, 4000)
    assert f"**{gr.BREAKDOWN_NAMES_MAX + 1}**" in text and "Player1\u2069" not in text
    assert "Player500" in text


def test_breakdown_drops_names_that_do_not_fit():
    text = gr.error_breakdown({"STATE_MISMATCH": _failed(5)}, 80)
    assert "**5**" in text and "Player" not in text


def test_failed_members_reach_the_final_post(monkeypatch):
    shown = {}

    async def keep_post(cog, channel, layout, process):
        async def edit(*, view, **_):
            shown["text"] = v2_text(view)
        return types.SimpleNamespace(edit=edit)

    monkeypatch.setattr(gr, "_resume_or_post_progress", keep_post)
    _drive(monkeypatch, "STATE_MISMATCH", members=2)
    assert "**2** members are hiding out in the wrong state." in shown["text"]
    assert "(`1`)" in shown["text"] and "(`2`)" in shown["text"]


def test_sign_error_keeps_its_own_message(monkeypatch):
    titles = []

    async def update(self, layout):
        titles.append(v2_text(layout))
    monkeypatch.setattr(gr._AllianceRun, "update", update)
    _drive(monkeypatch, "SIGN_ERROR")
    assert "Redemption Stopped" in titles[-1]


def test_failed_code_does_not_end_the_batch_early(monkeypatch):
    async def update(cog, batch):
        pass
    monkeypatch.setattr(gr, "_update_batch_progress", update)
    batch = {"giftcodes": ["A", "B"], "message": None,
             "alliances": {5: {"name": "SIR", "status": "pending", "codes_completed": 0, "had_error": False}}}
    cog = types.SimpleNamespace(redemption_batches={"b": batch})
    asyncio.run(gr._record_batch_result(cog, "b", 5, False))
    assert batch["alliances"][5]["status"] == "processing"
    assert "b" in cog.redemption_batches
    asyncio.run(gr._record_batch_result(cog, "b", 5, True))
    assert batch["alliances"][5]["status"] == "error"
    assert "b" not in cog.redemption_batches
    assert "Redemption Complete" in v2_text(gr._build_batch_progress(batch))
