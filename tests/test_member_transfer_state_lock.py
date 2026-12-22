"""Member transfers honor the target alliance's state lock."""
import asyncio
import sqlite3
import types
from contextlib import closing

import pytest

import cogs.alliance_member_operations as amo


@pytest.fixture
def dbs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/alliance.sqlite")) as conn:
        conn.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT, kid INTEGER, state_locked INTEGER)")
        conn.execute("INSERT INTO alliance_list VALUES (1, 'Source', NULL, 0)")
        conn.execute("INSERT INTO alliance_list VALUES (2, 'Locked', 245, 1)")
        conn.execute("INSERT INTO alliance_list VALUES (3, 'Open', 245, 0)")
        conn.commit()
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        conn.execute("""CREATE TABLE users (
            fid INTEGER PRIMARY KEY, nickname TEXT, furnace_lv INTEGER, kid INTEGER, alliance TEXT,
            power INTEGER, power_updated_at TEXT, combat_power INTEGER, combat_power_updated_at TEXT)""")
        conn.executemany("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (?, ?, 30, ?, '1')",
                         [(100, "Home", 245), (200, "Foreign", 999), (300, "Unknown", None)])
        conn.commit()
    return tmp_path


def _alliance_of(fid):
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        return conn.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()[0]


def test_split_keeps_only_members_from_the_locked_state(dbs):
    ok, locked_kid, allowed, skipped = amo._split_by_state_lock(2, [100, 200, 300])
    assert (ok, locked_kid, allowed, skipped) == (True, 245, [100], ["Foreign", "Unknown"])


def test_split_allows_everyone_without_a_lock(dbs):
    assert amo._split_by_state_lock(3, [100, 200]) == (True, None, [100, 200], [])


def test_split_fails_closed_when_the_lock_cannot_be_read(monkeypatch):
    monkeypatch.setattr(amo, "resolve_alliance_kid", lambda aid: (False, None))
    assert amo._split_by_state_lock(2, [100]) == (False, None, [], [])


def _transfer(target_id, fids, monkeypatch):
    async def no_log(*a, **k):
        return None
    monkeypatch.setattr(amo, "_post_alliance_log", no_log)
    members = [{"fid": fid, "nickname": name} for fid, name in ((100, "Home"), (200, "Foreign"), (300, "Unknown"))
               if fid in fids]
    lock_ok, locked_kid, moved, skipped = asyncio.run(amo.transfer_members(
        None, types.SimpleNamespace(id=1, name="admin"), members, (1, "Source"), (target_id, "Target")))
    return lock_ok, locked_kid, [m["fid"] for m in moved], skipped


def test_bulk_transfer_skips_members_from_another_state(dbs, monkeypatch):
    assert _transfer(2, [100, 200, 300], monkeypatch) == (True, 245, [100], ["Foreign", "Unknown"])
    assert [_alliance_of(f) for f in (100, 200, 300)] == ["2", "1", "1"]


def test_bulk_transfer_moves_nobody_when_all_are_from_another_state(dbs, monkeypatch):
    assert _transfer(2, [200, 300], monkeypatch) == (True, 245, [], ["Foreign", "Unknown"])
    assert [_alliance_of(f) for f in (200, 300)] == ["1", "1"]


def test_bulk_transfer_refuses_when_the_lock_cannot_be_read(dbs, monkeypatch):
    monkeypatch.setattr(amo, "resolve_alliance_kid", lambda aid: (False, None))
    assert _transfer(2, [100], monkeypatch) == (False, None, [], [])
    assert _alliance_of(100) == "1"


def test_bulk_transfer_into_an_unlocked_alliance_moves_everyone(dbs, monkeypatch):
    assert _transfer(3, [100, 200], monkeypatch) == (True, None, [100, 200], [])
    assert [_alliance_of(f) for f in (100, 200)] == ["3", "3"]
