"""A backtick or a line break in a minister list name stays on that slot.

/minister_list and the cleared-day log both build lines in generate_time_list.
"""
import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

import cogs.minister_schedule as ms
import cogs.minister_signup as signup

GUILD = 1


def _line(time_slot, label, name, fid):
    return f"`{time_slot}` - [{label}] \u202a{name}\u202c - {fid}"


def _cog(nickname="Alice", alliance_name="TestAlli", second_name="Bob"):
    svs = sqlite3.connect(":memory:")
    svs.execute("""CREATE TABLE appointments (
        fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
        PRIMARY KEY (fid, appointment_type))""")
    svs.execute("CREATE TABLE reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    svs.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
    signup.scope_minister_tables(svs)
    signup.ensure_signup_schema(svs)

    users = sqlite3.connect(":memory:")
    users.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance INTEGER)")
    users.executemany(
        "INSERT INTO users VALUES (?,?,?)",
        [(1, nickname, 5), (2, second_name, 5)],
    )
    users.commit()

    alliance = sqlite3.connect(":memory:")
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
    alliance.execute("INSERT INTO alliance_list VALUES (5, ?)", (alliance_name,))
    alliance.commit()

    cog = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    cog.svs_conn, cog.users_conn, cog.alliance_conn = svs, users, alliance
    cog.svs_cursor = svs.cursor()
    return cog


def _booked():
    return {"00:00": (1, 5, None), "00:30": (2, 5, None)}


def test_backtick_in_the_name_stays_on_that_slot():
    cog = _cog(nickname="Ann`e")
    lines, _ = cog.generate_time_list(GUILD, _booked())

    assert lines[0] == _line("00:00", "TestAlli", "Ann\\`e", 1)
    assert "Ann`e" not in lines[0]
    assert lines[1] == _line("00:30", "TestAlli", "Bob", 2)


@pytest.mark.parametrize("raw, shown", [
    ("Ann\ne", "Ann e"),
    ("Ann\r\ne", "Ann e"),
])
def test_line_break_in_the_name_stays_on_that_slot(raw, shown):
    cog = _cog(nickname=raw)
    lines, _ = cog.generate_time_list(GUILD, _booked())

    assert lines[0] == _line("00:00", "TestAlli", shown, 1)
    assert "\n" not in lines[0]
    assert "\r" not in lines[0]
    assert lines[1] == _line("00:30", "TestAlli", "Bob", 2)


def test_plain_name_keeps_the_current_line():
    cog = _cog()
    lines, _ = cog.generate_time_list(GUILD, {"00:00": (1, 5, None)})

    assert lines[0] == "`00:00` - [TestAlli] \u202aAlice\u202c - 1"
    assert lines[1] == "`00:30` - "


def test_backtick_in_the_alliance_label_stays_on_that_slot():
    cog = _cog(alliance_name="Te`st")
    lines, _ = cog.generate_time_list(GUILD, _booked())

    assert lines[0] == _line("00:00", "Te\\`st", "Alice", 1)
    assert lines[1] == _line("00:30", "Te\\`st", "Bob", 2)


def test_line_break_in_the_alliance_label_stays_on_that_slot():
    cog = _cog(alliance_name="Te\nst")
    lines, _ = cog.generate_time_list(GUILD, {"00:00": (1, 5, None)})

    assert lines[0] == _line("00:00", "Te st", "Alice", 1)
    assert "\n" not in lines[0]
    assert lines[1] == "`00:30` - "


def test_clear_log_uses_those_lines():
    cog = _cog(nickname="Ann`e", second_name="Bo\nb")
    day = "Construction Day"
    cog.svs_conn.executemany(
        "INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES (?, ?, ?, ?, 5)",
        [(GUILD, 1, day, "00:00"), (GUILD, 2, day, "00:30")],
    )
    cog.svs_conn.commit()
    lines, _ = cog.generate_time_list(GUILD, cog.booked_times(GUILD, day))
    logged = []

    async def post_log(guild_id, embed):
        logged.append(embed)

    cog.bot = SimpleNamespace(get_cog=lambda name: SimpleNamespace(post_log=post_log) if name == "MinisterPost" else None)

    cleared = asyncio.run(cog.log_and_clear_day(GUILD, day))

    header = f"**Previous {day} schedule** (before clearing):"
    assert cleared == 2
    assert logged[0].title == f"Cleared {day}"
    assert logged[0].description == header + "\n" + "\n".join(lines)
    assert lines[0] == _line("00:00", "TestAlli", "Ann\\`e", 1)
    assert lines[1] == _line("00:30", "TestAlli", "Bo b", 2)
    assert cog.svs_conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
