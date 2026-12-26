"""State resolver: detect a player's true kid via an invalid-code probe."""
import pytest
import asyncio
import logging
import sqlite3
import types

import cogs.gift_state_resolver as res


def test_classify_probe():
    assert res.classify_probe(200, {"msg": "USER INFO ERROR.", "err_code": 40020}) == "nomatch"
    assert res.classify_probe(200, {"msg": "CDK NOT FOUND.", "err_code": 40014}) == "match"
    assert res.classify_probe(200, {"msg": "SUCCESS", "err_code": 20000}) == "match"
    assert res.classify_probe(200, {"msg": "TOO FREQUENT.", "err_code": 40019}) == "throttle"
    assert res.classify_probe(429, {}) == "throttle"
    assert res.classify_probe(500, {}) == "throttle"
    assert res.classify_probe(200, {}) == "error"
    assert res.classify_probe(200, {"msg": "Sign Error", "err_code": 0}) == "error"  # says nothing about the state


def _cog():
    return types.SimpleNamespace(logger=logging.getLogger("test"))


def _patch(monkeypatch, candidates, probe):
    monkeypatch.setattr(res, "_candidate_kids", lambda fid: list(candidates))
    monkeypatch.setattr(res, "make_session", lambda cog: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(res, "_probe", probe)
    monkeypatch.setattr(res, "_reference_center", lambda fid: None)  # window off unless a test sets it


def test_resolve_returns_match_and_stops_early(monkeypatch):
    probed = []

    async def probe(cog, session, fid, kid, code):
        probed.append(kid)
        return "match" if kid == 312 else "nomatch"

    _patch(monkeypatch, [100, 312, 999], probe)
    kid = asyncio.run(res.resolve_state(_cog(), 1, pace=0))
    assert kid == 312
    assert probed == [100, 312]  # never probed 999


def test_resolve_returns_none_when_no_match(monkeypatch):
    async def probe(cog, session, fid, kid, code):
        return "nomatch"

    _patch(monkeypatch, [1, 2, 3], probe)
    assert asyncio.run(res.resolve_state(_cog(), 1, pace=0)) is None


def test_resolve_retries_through_throttle(monkeypatch):
    seen = {"n": 0}

    async def probe(cog, session, fid, kid, code):
        seen["n"] += 1
        return "throttle" if seen["n"] == 1 else "match"

    _patch(monkeypatch, [312], probe)
    kid = asyncio.run(res.resolve_state(_cog(), 1, pace=0))
    assert kid == 312
    assert seen["n"] == 2  # throttled once, retried, matched


def test_resolve_none_when_no_candidates(monkeypatch):
    _patch(monkeypatch, [], None)
    assert asyncio.run(res.resolve_state(_cog(), 1, pace=0)) is None


# --- transfer-window scanning (~200 IDs around the reference state) ---------------

def test_window_kids_nearest_first():
    assert res._window_kids(700, 3) == [701, 699, 702, 698, 703, 697]


def test_window_kids_clamps_at_one():
    assert res._window_kids(2, 3) == [3, 1, 4, 5]


def test_window_skips_states_already_guessed(monkeypatch):
    monkeypatch.setattr(res, "_candidate_kids", lambda fid: [701])
    monkeypatch.setattr(res, "_reference_center", lambda fid: 700)
    assert res._likely_kids(1, (), 2) == [701, 699, 702, 698]


def test_resolve_uses_transfer_window(monkeypatch):
    probed = []

    async def probe(cog, session, fid, kid, code):
        probed.append(kid)
        return "match" if kid == 703 else "nomatch"

    monkeypatch.setattr(res, "_candidate_kids", lambda fid: [])   # no alliance/mate hits
    monkeypatch.setattr(res, "make_session", lambda cog: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(res, "_probe", probe)
    monkeypatch.setattr(res, "_reference_center", lambda fid: 700)  # member transferred near 700
    kid = asyncio.run(res.resolve_state(_cog(), 1, window=5, pace=0))
    assert kid == 703
    assert probed == [701, 699, 702, 698, 703]   # scanned outward from 700, stopped on hit


def test_reference_center_prefers_member_kid(monkeypatch):
    _two_dbs(monkeypatch, [(1, '5', 312)], [(5, 'A', 700)])
    assert res._reference_center(1) == 312          # own (stale) kid wins


def test_reference_center_falls_back_to_alliance(monkeypatch):
    _two_dbs(monkeypatch, [(1, '5', None)], [(5, 'A', 700)])
    assert res._reference_center(1) == 700          # no own kid -> alliance's


# --- add-time verification (verify_add_state) -------------------------------------

def test_verify_add_state_bound_and_in_state(monkeypatch):
    async def probe(cog, session, fid, kid, code):
        assert kid == 700
        return "match"
    monkeypatch.setattr(res, "get_alliance_kid", lambda aid: 700)
    monkeypatch.setattr(res, "make_session", lambda cog: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(res, "_probe", probe)
    assert asyncio.run(res.verify_add_state(_cog(), 111, 5)) == (700, True)


def test_verify_add_state_bound_but_not_in_state(monkeypatch):
    async def probe(cog, session, fid, kid, code):
        return "nomatch"
    monkeypatch.setattr(res, "get_alliance_kid", lambda aid: 700)
    monkeypatch.setattr(res, "make_session", lambda cog: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(res, "_probe", probe)
    assert asyncio.run(res.verify_add_state(_cog(), 111, 5)) == (None, False)


def test_verify_add_state_unbound_skips_probe(monkeypatch):
    called = {"n": 0}
    async def probe(cog, session, fid, kid, code):
        called["n"] += 1
        return "match"
    monkeypatch.setattr(res, "get_alliance_kid", lambda aid: None)
    monkeypatch.setattr(res, "make_session", lambda cog: types.SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(res, "_probe", probe)
    assert asyncio.run(res.verify_add_state(_cog(), 111, 5)) == (None, False)
    assert called["n"] == 0   # no probe when the alliance is unbound


def test_candidate_ordering_alliance_kid_first(monkeypatch):
    users = sqlite3.connect(":memory:", factory=_KeepOpen)
    users.execute("CREATE TABLE users (fid INTEGER, alliance TEXT, kid INTEGER)")
    users.execute("INSERT INTO users VALUES (1, '5', NULL)")     # target member, no kid
    users.executemany("INSERT INTO users VALUES (?, '5', ?)",
                      [(2, 245), (3, 245), (4, 312)])            # mates: 245 x2, 312 x1
    users.commit()
    alliance = sqlite3.connect(":memory:", factory=_KeepOpen)
    alliance.execute("CREATE TABLE alliance_list (alliance_id TEXT, kid INTEGER)")
    alliance.execute("INSERT INTO alliance_list VALUES ('5', 700)")  # alliance bound to 700
    alliance.commit()

    real = sqlite3.connect

    def fake_connect(path, *a, **k):
        if str(path).endswith("users.sqlite"):
            return users
        if str(path).endswith("alliance.sqlite"):
            return alliance
        return real(path, *a, **k)

    monkeypatch.setattr(res.sqlite3, "connect", fake_connect)
    # alliance kid first, then mate states by frequency (245 before 312)
    assert res._candidate_kids(1) == [700, 245, 312]


# --- alliance binding + backfill --------------------------------------------------

class _KeepOpen(sqlite3.Connection):
    """A shared in-memory connection that survives the code under test closing it."""

    def close(self):
        pass


def _two_dbs(monkeypatch, users_rows, alliance_rows):
    """In-memory users.sqlite + alliance.sqlite, shared across every connect() call."""
    users = sqlite3.connect(":memory:", factory=_KeepOpen)
    users.execute("CREATE TABLE users (fid INTEGER, alliance TEXT, kid INTEGER, state_mismatch_at TEXT, "
                  "kingdom_scan_next INTEGER, kingdom_scan_done_at TEXT)")
    users.executemany("INSERT INTO users (fid, alliance, kid) VALUES (?, ?, ?)", users_rows)
    users.commit()
    alliance = sqlite3.connect(":memory:", factory=_KeepOpen)
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT, kid INTEGER, multistate INTEGER DEFAULT 0, state_locked INTEGER DEFAULT 0)")
    alliance.executemany("INSERT INTO alliance_list (alliance_id, name, kid) VALUES (?, ?, ?)", alliance_rows)
    alliance.commit()
    real = sqlite3.connect

    def fake_connect(path, *a, **k):
        if str(path).endswith("users.sqlite"):
            return users
        if str(path).endswith("alliance.sqlite"):
            return alliance
        return real(path, *a, **k)

    monkeypatch.setattr(res.sqlite3, "connect", fake_connect)
    return users, alliance


def _states(alliance_id):
    return res.state_distributions().get(str(alliance_id), [])


def test_compute_binding_clear_majority(monkeypatch):
    _two_dbs(monkeypatch, [(1, '5', 245), (2, '5', 245), (3, '5', 245), (4, '5', 312)], [])
    kid, share, known = res.compute_alliance_binding(_states(5))
    assert kid == 245 and known == 4 and share == 0.75


def test_compute_binding_no_winner(monkeypatch):
    _two_dbs(monkeypatch, [(1, '6', 1), (2, '6', 2), (3, '6', 3), (4, '6', 4)], [])
    assert res.compute_alliance_binding(_states(6)) is None


def test_compute_binding_unanimous_small(monkeypatch):
    _two_dbs(monkeypatch, [(1, '7', 9), (2, '7', 9)], [])   # 2 members, both kid 9
    assert res.compute_alliance_binding(_states(7)) == (9, 1.0, 2)


def test_compute_binding_no_known_kids(monkeypatch):
    _two_dbs(monkeypatch, [(1, '8', None), (2, '8', None)], [])
    assert res.compute_alliance_binding(_states(8)) is None


def test_bind_all_only_unbound(monkeypatch):
    _two_dbs(monkeypatch,
             [(1, '5', 245), (2, '5', 245), (3, '5', 245)],
             [(5, 'A', None), (6, 'B', 999)])   # 5 unbound, 6 already bound
    applied = res.bind_all_alliances()
    assert [r["alliance_id"] for r in applied] == [5]
    assert res.get_alliance_kid(5) == 245
    assert res.get_alliance_kid(6) == 999   # left alone


def test_assign_alliance_kid_updates_db(monkeypatch):
    users, _ = _two_dbs(monkeypatch,
                        [(1, '5', None), (2, '5', None), (3, '6', None)],
                        [(5, 'A', 700), (6, 'B', None)])
    assert res.assign_alliance_kid_to_missing() == [1, 2]   # returns the fids it stated
    kids = dict(users.execute("SELECT fid, kid FROM users").fetchall())
    assert kids == {1: 700, 2: 700, 3: None}   # alliance 6 unbound -> stays NULL


def test_set_user_kid(monkeypatch):
    users, _ = _two_dbs(monkeypatch, [(1, '5', None)], [])
    res.set_user_kid(1, 312)
    assert users.execute("SELECT kid FROM users WHERE fid=1").fetchone()[0] == 312


def test_fids_missing_state(monkeypatch):
    _two_dbs(monkeypatch, [(1, '5', None), (2, '5', 245), (3, '', None), (4, None, None)], [])
    assert res.fids_missing_state() == [1]


# --- multistate flag (public/mixed alliances that must never bind to one state) ----

def test_auto_bind_does_not_lock(monkeypatch):
    _, alliance = _two_dbs(monkeypatch,
                           [(1, '5', 245), (2, '5', 245), (3, '5', 245)],
                           [(5, 'A', None)])
    res.bind_all_alliances()
    assert res.get_alliance_kid(5) == 245           # home state set
    assert alliance.execute("SELECT state_locked FROM alliance_list WHERE alliance_id=5").fetchone()[0] == 0  # but NOT locked


def test_set_and_read_multistate(monkeypatch):
    _, alliance = _two_dbs(monkeypatch, [], [(5, 'A', 700)])
    assert res.is_multistate(5) is False
    res.set_multistate(5, True)
    assert res.is_multistate(5) is True
    assert alliance.execute("SELECT kid FROM alliance_list WHERE alliance_id=5").fetchone()[0] is None  # bind cleared
    res.set_multistate(5, False)
    assert res.is_multistate(5) is False


def test_bind_all_skips_multistate(monkeypatch):
    users, alliance = _two_dbs(monkeypatch,
                               [(1, '5', 245), (2, '5', 245), (3, '5', 245)],
                               [(5, 'A', None)])
    alliance.execute("UPDATE alliance_list SET multistate = 1 WHERE alliance_id = 5")
    alliance.commit()
    applied = res.bind_all_alliances()
    assert applied == []                       # multistate alliance never bound
    assert res.get_alliance_kid(5) is None


def test_survey_reports_multistate(monkeypatch):
    _, alliance = _two_dbs(monkeypatch, [(1, '5', 245), (2, '5', 245)], [(5, 'A', None)])
    alliance.execute("UPDATE alliance_list SET multistate = 1 WHERE alliance_id = 5")
    alliance.commit()
    row = res.survey_alliance_bindings()[0]
    assert row["multistate"] is True and row["proposed_kid"] is None   # no bind proposed


def test_looks_multistate_true_when_split(monkeypatch):
    _two_dbs(monkeypatch, [(1,'5',1),(2,'5',1),(3,'5',1),(4,'5',2),(5,'5',2),(6,'5',2)], [])
    assert res.looks_multistate(_states(5)) is True    # 50/50, both states >= 2 members


def test_looks_multistate_false_with_majority(monkeypatch):
    _two_dbs(monkeypatch, [(1,'5',1),(2,'5',1),(3,'5',1),(4,'5',2)], [])
    assert res.looks_multistate(_states(5)) is False   # 75% majority -> binds instead


def test_looks_multistate_false_when_sparse(monkeypatch):
    _two_dbs(monkeypatch, [(1,'5',1),(2,'5',2),(3,'5',3)], [])
    assert res.looks_multistate(_states(5)) is False   # no state has >= 2 members (just noise)


def test_auto_flag_multistate(monkeypatch):
    _two_dbs(monkeypatch,
             [(1,'5',1),(2,'5',1),(3,'5',2),(4,'5',2),      # alliance 5: even split -> multistate
              (5,'6',9),(6,'6',9),(7,'6',9)],               # alliance 6: majority -> not flagged
             [(5,'Mixed',None),(6,'Single',None)])
    flagged = res.auto_flag_multistate()
    assert [r["alliance_id"] for r in flagged] == [5]
    assert res.is_multistate(5) is True and res.is_multistate(6) is False


def test_assign_skips_multistate_members(monkeypatch):
    users, alliance = _two_dbs(monkeypatch, [(1, '5', None), (2, '6', None)],
                               [(5, 'A', 700), (6, 'B', 800)])
    alliance.execute("UPDATE alliance_list SET multistate = 1, kid = NULL WHERE alliance_id = 6")
    alliance.commit()
    assert res.assign_alliance_kid_to_missing() == [1]   # only alliance 5's member
    kids = dict(users.execute("SELECT fid, kid FROM users").fetchall())
    assert kids == {1: 700, 2: None}


# --- range phase, resume point, idle gate ----------------------------------------------


def _range_run(monkeypatch, true_kid, **kw):
    probed = []

    async def probe(cog, session, fid, kid, code):
        probed.append(kid)
        return "match" if kid == true_kid else "nomatch"

    async def no_sleep(_s):
        return None

    _patch(monkeypatch, [10], probe)
    monkeypatch.setattr(res.asyncio, "sleep", no_sleep)
    return asyncio.run(res.resolve_state(_cog(), 1, **kw)), probed


def test_range_phase_runs_after_likely(monkeypatch):
    result, probed = _range_run(monkeypatch, 7, scan_range=(5, 9))
    assert result == 7
    assert probed == [10, 5, 6, 7]


def test_range_phase_skips_kingdoms_already_tried(monkeypatch):
    result, probed = _range_run(monkeypatch, None, scan_range=(9, 11))
    assert probed == [10, 9, 11]


def test_start_at_skips_earlier_range_but_tries_likely_outside_it(monkeypatch):
    result, probed = _range_run(monkeypatch, 8, scan_range=(5, 9), start_at=8)
    assert probed == [10, 8] and result == 8


def test_full_sweep_without_match_returns_none(monkeypatch):
    result, probed = _range_run(monkeypatch, None, scan_range=(1, 3))
    assert result is None and probed == [10, 1, 2, 3]


def test_checkpoint_saved_when_interrupted_mid_range(monkeypatch):
    saved = []
    calls = {"n": 0}

    async def gate():
        calls["n"] += 1
        if calls["n"] == 4:                       # likely 10, range 5, 6, then stop before 7
            raise res.StateResolveInterrupted(1)

    async def checkpoint(next_kid):
        saved.append(next_kid)

    with pytest.raises(res.StateResolveInterrupted):
        _range_run(monkeypatch, None, scan_range=(5, 9), wait_until_idle=gate, on_checkpoint=checkpoint)
    assert saved[0] == 5 and saved[-1] == 7       # range start saved, resumes exactly at 7


def test_no_checkpoint_after_match(monkeypatch):
    saved = []

    async def checkpoint(next_kid):
        saved.append(next_kid)

    _range_run(monkeypatch, 6, scan_range=(5, 9), on_checkpoint=checkpoint)
    assert saved == [5]                           # only the range-start save; nothing left to resume
