import asyncio
import importlib
import sqlite3
from types import SimpleNamespace

import pytest

bt = importlib.import_module("cogs.bear_track")


def test_ensure_event_time_column_idempotent(tmp_path):
    db = tmp_path / "bear.sqlite"
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE bear_hunts (id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "alliance_id INTEGER, date TEXT, hunting_trap INTEGER, rallies INTEGER, "
        "total_damage INTEGER)"
    )
    conn.commit()
    bt._ensure_bear_hunts_event_time(conn)   # adds
    bt._ensure_bear_hunts_event_time(conn)   # no-op, must not raise
    cols = [r[1] for r in conn.execute("PRAGMA table_info(bear_hunts)")]
    assert "event_time" in cols
    conn.close()


attendance = importlib.import_module("cogs.attendance")


def test_bear_event_type_display():
    assert attendance.event_type_display("bear") == ("Bear Trap", "🐻")


def test_normalize_event_time():
    assert bt._normalize_event_time("") is None
    assert bt._normalize_event_time("   ") is None
    assert bt._normalize_event_time("23:00") == "23:00"
    assert bt._normalize_event_time("9:05") == "09:05"
    for bad in ("24:00", "12:60", "abc", "1200", "9:5"):
        with pytest.raises(ValueError):
            bt._normalize_event_time(bad)


@pytest.fixture
def saved_hunt(tmp_path, monkeypatch):
    """A cog with one saved hunt, and a function that reads its attendance copy."""
    (tmp_path / "db").mkdir()
    monkeypatch.chdir(tmp_path)
    attendance.Attendance.__new__(attendance.Attendance).setup_database()
    monkeypatch.setattr(bt, "BEAR_DB_PATH", str(tmp_path / "bear.sqlite"))
    bt.init_bear_database()
    conn = sqlite3.connect(tmp_path / "bear.sqlite")
    conn.execute("INSERT INTO bear_hunts (id, alliance_id, date, hunting_trap, rallies, total_damage, event_time) "
                 "VALUES (1, 7, '2026-12-01', 1, 10, 150, '20:00'), (2, 7, '2026-12-01', 2, 10, 150, NULL)")
    conn.execute("INSERT INTO bear_player_damage (id, hunt_id, fid, raw_name, resolved_nickname, damage) "
                 "VALUES (1, 1, 1, 'raw1', 'Alice', 100), (2, 1, NULL, 'ghost', NULL, 50)")
    conn.commit()

    def copy():
        with sqlite3.connect("db/attendance.sqlite") as db:
            return db.execute("SELECT player_id, player_name, points, event_date, event_subtype "
                              "FROM attendance_records WHERE session_id = 'bear-1' ORDER BY player_id").fetchall()

    alliances = sqlite3.connect(":memory:")
    alliances.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
    alliances.execute("INSERT INTO alliance_list VALUES (7, 'SIR')")
    yield SimpleNamespace(bear_conn=conn, bear_cursor=conn.cursor(), alliance_conn=alliances), copy
    conn.close()


def test_attendance_copy_has_the_matched_players_only(saved_hunt):
    cog, copy = saved_hunt
    bt._sync_hunt_attendance(cog, 1)
    assert copy() == [("1", "Alice", 100, "2026-12-01", "Trap 1")]


def test_matching_a_saved_row_reaches_the_attendance_copy(saved_hunt):
    cog, copy = saved_hunt
    view = SimpleNamespace(cog=cog, hunt_id=1, alliance_id=7)
    assert bt._write_match_to_row(view, row_id=2, fid=2, nick="Bob", damage=60, rank=2)
    assert [row[:3] for row in copy()] == [("1", "Alice", 100), ("2", "Bob", 60)]


def _edit_record(cog, date, trap):
    said = []

    async def tell(text, **extra):
        said.append(text)

    async def edit(**extra):
        pass

    async def run():
        view = SimpleNamespace(cog=cog, selected_record_id=1, date="2026-12-01", hunting_trap=1, rallies=10, total_damage=150,
                               _load_records=lambda: None, _build_components=lambda: None,
                               build_record_embed=lambda: None)
        modal = bt.RecordEditModal(view)
        for box, value in ((modal.date_input, date), (modal.hunting_trap_input, trap)):
            box._value = value
        modal.rallies_input._value, modal.total_damage_input._value = "10", "150"
        await modal.on_submit(SimpleNamespace(
            response=SimpleNamespace(is_done=lambda: False, send_message=tell, edit_message=edit)))
    asyncio.run(run())
    return said


def test_editing_a_hunt_reaches_the_attendance_copy(saved_hunt):
    cog, copy = saved_hunt
    assert _edit_record(cog, "2026-12-02", "1") == []
    assert [row[3] for row in copy()] == ["2026-12-02"]


def test_editing_a_hunt_onto_another_one_says_so(saved_hunt):
    cog, _ = saved_hunt
    [text] = _edit_record(cog, "2026-12-01", "2")
    assert "already a hunt for Trap 2 on 2026-12-01" in text
