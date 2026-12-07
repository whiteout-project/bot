import asyncio
import inspect
import logging
import sqlite3
from types import SimpleNamespace

import pytest

from cogs.alliance import Alliance
from cogs.minister_post import DayPostView
from cogs.minister_schedule import ChannelSelect, MinisterSchedule, WAITING_FOR_SERVER
from cogs.minister_signup import (
    book_slot,
    ensure_signup_schema,
    free_day,
    get_reference,
    get_setting,
    scope_minister_tables,
    set_reference,
    set_setting,
)
from cogs.minister_slots import apply_fill
from cogs.pimp_my_bot import theme

DAY = "Research Day"
OTHER = "Construction Day"
SERVER_A = 11
SERVER_B = 22
SERVER_ONLY = f"{theme.deniedIcon} This command must be used in a server, not in DMs."
SERVER_ONLY_TEMPLATE = 'f"{theme.deniedIcon} This command must be used in a server, not in DMs."'

OLD_TABLES = """
CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
    PRIMARY KEY (fid, appointment_type));
CREATE TABLE reference (context TEXT PRIMARY KEY, context_id INTEGER);
CREATE TABLE minister_settings (key TEXT PRIMARY KEY, value TEXT);
"""


def open_schedule():
    conn = sqlite3.connect(":memory:")
    assert scope_minister_tables(conn) is True
    ensure_signup_schema(conn)
    return conn


def users_db():
    users = sqlite3.connect(":memory:")
    users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT)")
    users.executemany("INSERT INTO users VALUES (?, ?, ?)", [(7, "Ada", "5"), (8, "Bea", "6")])
    return users


def booked(conn, guild_id, fid=7, day=DAY):
    row = conn.execute(
        "SELECT time FROM appointments WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
        (guild_id, fid, day),
    ).fetchone()
    return None if row is None else row[0]


def test_a_second_server_keeps_its_own_booking_channel_and_setting():
    conn, users = open_schedule(), users_db()
    assert book_slot(conn, SERVER_A, 7, DAY, "14:15", "SIR", 5, "button")
    set_reference(conn, SERVER_A, f"{DAY} channel", 100)
    set_setting(conn, SERVER_A, "mode", "fcfs")
    assert book_slot(conn, SERVER_B, 7, DAY, "14:15", "SIR", 5, "button")
    set_reference(conn, SERVER_B, f"{DAY} channel", 200)
    set_setting(conn, SERVER_B, "mode", "apply")
    assert booked(conn, SERVER_A) == "14:15" and booked(conn, SERVER_B) == "14:15"
    apply_fill(conn, SERVER_B, users, DAY, [(8, "16:15")])
    assert booked(conn, SERVER_A) == "14:15"
    assert booked(conn, SERVER_B) is None and booked(conn, SERVER_B, fid=8) == "16:15"
    assert get_reference(conn, SERVER_A, f"{DAY} channel") == 100
    assert get_reference(conn, SERVER_B, f"{DAY} channel") == 200
    assert get_setting(conn, SERVER_A, "mode") == "fcfs"
    assert get_setting(conn, SERVER_B, "mode") == "apply"


def test_direct_message_gets_the_server_only_reply_and_writes_nothing(tmp_path, monkeypatch):
    assert SERVER_ONLY_TEMPLATE in inspect.getsource(Alliance.view_alliances)
    assert SERVER_ONLY_TEMPLATE in inspect.getsource(ChannelSelect.callback)
    assert SERVER_ONLY_TEMPLATE in inspect.getsource(DayPostView.interaction_check)
    sent = []

    async def send_message(*args, **kwargs):
        sent.append((args, kwargs))

    interaction = SimpleNamespace(guild=None, response=SimpleNamespace(send_message=send_message))
    view = DayPostView(SimpleNamespace(), DAY, "fcfs", False)
    assert asyncio.run(view.interaction_check(interaction)) is False
    assert sent == [((SERVER_ONLY,), {"ephemeral": True})]

    sent.clear()
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    path = tmp_path / "db" / "svs.sqlite"
    path.write_bytes(b"leave this file alone")
    before = path.read_bytes()
    asyncio.run(ChannelSelect(SimpleNamespace(), f"{DAY} channel").callback(interaction))
    assert sent == [((SERVER_ONLY,), {"ephemeral": True})]
    assert path.read_bytes() == before


def test_pin_rebuild_copies_once_and_a_later_start_does_not_copy_again():
    conn = sqlite3.connect(":memory:")
    conn.executescript(OLD_TABLES)
    conn.execute("INSERT INTO appointments VALUES (7, ?, '14:15', 5)", (DAY,))
    conn.execute("INSERT INTO reference VALUES (?, 100)", (f"{DAY} channel",))
    conn.execute("INSERT INTO reference VALUES ('minister guild id', 42)")
    conn.execute("INSERT INTO minister_settings VALUES ('mode', 'fcfs')")
    conn.commit()
    assert scope_minister_tables(conn) is True
    assert booked(conn, 42) == "14:15"
    assert get_reference(conn, 42, f"{DAY} channel") == 100
    assert get_setting(conn, 42, "mode") == "fcfs"
    assert conn.execute("SELECT context FROM reference WHERE context = 'minister guild id'").fetchone() is None
    repair = conn.execute("SELECT name, applied_at FROM minister_repairs").fetchall()
    assert [row[0] for row in repair] == ["guild_scope"] and repair[0][1]
    conn.execute("ALTER TABLE appointments ADD COLUMN extra TEXT")
    conn.execute("UPDATE appointments SET time = '15:15', extra = 'keep' WHERE fid = 7")
    conn.commit()
    assert scope_minister_tables(conn) is True
    assert conn.execute("SELECT time, extra FROM appointments").fetchone() == ("15:15", "keep")
    assert conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 1
    assert conn.execute("SELECT name, applied_at FROM minister_repairs").fetchall() == repair
    columns = [row[1] for row in conn.execute("PRAGMA table_info(minister_repairs)")]
    assert columns == ["name", "applied_at"]


@pytest.mark.parametrize("statement", [
    "INSERT INTO reference VALUES ('slot_mode', 1)",
    "INSERT INTO minister_settings (key, value) VALUES ('cycle_started_at', '2026-01-01T00:00:00+00:00')",
])
def test_rows_without_the_pin_leave_the_file_unchanged(tmp_path, caplog, statement):
    path = tmp_path / "svs.sqlite"
    conn = sqlite3.connect(path)
    conn.executescript(OLD_TABLES)
    conn.execute(statement)
    conn.commit()
    before = "\n".join(conn.iterdump())
    conn.close()
    raw = path.read_bytes()
    conn = sqlite3.connect(path)
    with caplog.at_level(logging.ERROR, logger="bot"):
        assert scope_minister_tables(conn) is False
    assert "\n".join(conn.iterdump()) == before
    assert caplog.records == []
    ensure_signup_schema(conn)
    columns = [row[1] for row in conn.execute("PRAGMA table_info(appointments)")]
    assert "guild_id" not in columns and "alliance_tag" not in columns
    assert conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'minister_players'"
    ).fetchone() is None
    conn.close()
    assert path.read_bytes() == raw
    fresh = sqlite3.connect(path)
    assert "\n".join(fresh.iterdump()) == before
    fresh.close()


def test_clearing_a_day_clears_that_server_only():
    conn = open_schedule()
    book_slot(conn, SERVER_A, 7, DAY, "14:15", "SIR", 5, "button")
    book_slot(conn, SERVER_A, 7, OTHER, "10:00", "SIR", 5, "button")
    book_slot(conn, SERVER_B, 7, DAY, "14:15", "SIR", 5, "button")
    assert free_day(conn, SERVER_A, DAY) == 1
    assert booked(conn, SERVER_A) is None
    assert booked(conn, SERVER_A, day=OTHER) == "10:00"
    assert booked(conn, SERVER_B) == "14:15"


def test_a_server_with_no_minister_rows_stays_empty():
    conn = open_schedule()
    book_slot(conn, SERVER_A, 7, DAY, "14:15", "SIR", 5, "button")
    set_reference(conn, SERVER_A, f"{DAY} channel", 100)
    set_setting(conn, SERVER_A, "mode", "fcfs")
    assert booked(conn, SERVER_B) is None
    assert get_reference(conn, SERVER_B, f"{DAY} channel") is None
    assert get_setting(conn, SERVER_B, "mode") is None
    assert conn.execute("SELECT COUNT(*) FROM appointments WHERE guild_id = ?", (SERVER_B,)).fetchone()[0] == 0
    assert booked(conn, SERVER_A) == "14:15"
    assert get_reference(conn, SERVER_A, f"{DAY} channel") == 100
    assert get_setting(conn, SERVER_A, "mode") == "fcfs"


def old_install(path):
    conn = sqlite3.connect(path)
    conn.executescript(OLD_TABLES)
    conn.execute("INSERT INTO appointments VALUES (7, ?, '14:15', 5)", (DAY,))
    conn.commit()
    conn.close()


def schedule_cog(tmp_path, monkeypatch, guild_ids):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    old_install(tmp_path / "db" / "svs.sqlite")

    async def ready():
        return None

    guilds = [SimpleNamespace(id=guild_id) for guild_id in guild_ids]
    cog = MinisterSchedule(SimpleNamespace(guilds=guilds, wait_until_ready=ready))
    assert cog.scope_waits_for_guilds is True
    return cog


def test_with_no_pin_the_only_server_keeps_the_schedule(tmp_path, monkeypatch):
    cog = schedule_cog(tmp_path, monkeypatch, [SERVER_A])
    try:
        asyncio.run(cog.scope_onto_only_guild())
        assert cog.scope_waits_for_guilds is False
        assert booked(cog.svs_conn, SERVER_A) == "14:15"
    finally:
        cog.svs_conn.close()


def test_with_no_pin_and_two_servers_the_first_to_open_the_menu_keeps_it(tmp_path, monkeypatch, caplog):
    cog = schedule_cog(tmp_path, monkeypatch, [SERVER_A, SERVER_B])
    try:
        with caplog.at_level(logging.WARNING, logger="bot"):
            asyncio.run(cog.scope_onto_only_guild())
        assert [record.getMessage() for record in caplog.records] == [WAITING_FOR_SERVER.format(count=2)]
        assert cog.scope_waits_for_guilds is True
        cog.scope_onto(SERVER_B)
        cog.scope_onto(SERVER_A)
        assert booked(cog.svs_conn, SERVER_B) == "14:15"
        assert booked(cog.svs_conn, SERVER_A) is None
    finally:
        cog.svs_conn.close()
