"""/minister_list continues a full day on the next whole line.

The full schedule uses the cleared-day log's split_message_content, so every
message stays under 4000 characters. The rest is titled Schedule for {day} (continued). A day that
fits stays one message. Appointments stay where they are.
"""
import asyncio
import sqlite3
from types import SimpleNamespace

import cogs.minister_schedule as ms
import cogs.minister_signup as signup
from v2_text import Click, v2_text

GUILD = 1
DAY = "Construction Day"
ALLIANCE = "Northwind Alliance"
ALLIANCE_ID = 5


def _rows(conn):
    return conn.execute(
        """SELECT guild_id, fid, appointment_type, time, alliance, alliance_tag
           FROM appointments ORDER BY time, fid"""
    ).fetchall()


def _world(nickname):
    svs = sqlite3.connect(":memory:")
    svs.execute(
        """CREATE TABLE appointments (
            fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
            PRIMARY KEY (fid, appointment_type))"""
    )
    svs.execute("CREATE TABLE reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    svs.execute("INSERT INTO reference (context, context_id) VALUES ('minister guild id', ?)", (GUILD,))
    signup.scope_minister_tables(svs)
    signup.ensure_signup_schema(svs)

    users = sqlite3.connect(":memory:")
    users.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance INTEGER)")

    alliance = sqlite3.connect(":memory:")
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
    alliance.execute(
        "INSERT INTO alliance_list (alliance_id, name) VALUES (?, ?)",
        (ALLIANCE_ID, ALLIANCE),
    )
    alliance.commit()

    cog = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    cog.svs_conn = svs
    cog.users_conn = users
    cog.alliance_conn = alliance
    cog.svs_cursor = svs.cursor()
    cog.users_cursor = users.cursor()

    slots = ms.day_slots(svs, GUILD)
    users.executemany(
        "INSERT INTO users (fid, nickname, alliance) VALUES (?, ?, ?)",
        [(index + 1, nickname, ALLIANCE_ID) for index in range(len(slots))],
    )
    users.commit()
    return cog, svs, slots


def _book_all(svs, slots):
    svs.executemany(
        "INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES (?, ?, ?, ?, ?)",
        [(GUILD, index + 1, DAY, slots[index], ALLIANCE_ID) for index in range(len(slots))],
    )
    svs.commit()


def _booked(slots):
    return {slot: (index + 1, ALLIANCE_ID, None) for index, slot in enumerate(slots)}


def _run(cog):
    """Runs the command. Returns every message as its title and its lines."""
    click, messages = Click(guild_id=GUILD), []

    async def keep(view, **_):
        messages.append(v2_text(view).split("\n"))
    click.edit_original_response = keep
    click.followup = SimpleNamespace(send=keep)
    asyncio.run(ms.MinisterSchedule.minister_list.callback(cog, click, appointment_type=DAY, all_or_available="all"))
    return messages


def _name_that_crosses_4000(cog, slots):
    booked = _booked(slots)
    for length in range(40, 160):
        nickname = "N" * length
        cog.users_conn.execute("UPDATE users SET nickname=?", (nickname,))
        lines, _ = cog.generate_time_list(GUILD, booked)
        joined = "\n".join(lines)
        if len(joined) <= 4000 or joined[:4000].endswith("\n"):
            continue
        tail = joined[:4000].split("\n")[-1]
        whole = [line for line in lines if line.startswith(tail) and line != tail]
        chunks = cog.split_message_content("", lines, max_length=4000)
        if tail and whole and len(chunks) > 1:
            return nickname
    raise AssertionError("no full day crossed 4000 characters mid-line")


def test_long_minister_list_sends_the_remainder_on_whole_lines():
    cog, svs, slots = _world("x")
    _name_that_crosses_4000(cog, slots)
    _book_all(svs, slots)
    before = _rows(svs)
    lines, _ = cog.generate_time_list(GUILD, _booked(slots))
    joined = "\n".join(lines)
    assert len(lines) == len(slots)
    assert len(joined) > 4000
    tail = joined[:4000].split("\n")[-1]
    assert tail
    full = next(line for line in lines if line.startswith(tail) and line != tail)
    assert len(full) > len(tail)

    messages = _run(cog)

    assert _rows(svs) == before
    assert len(before) == len(slots)
    assert [line for message in messages for line in message[1:]] == lines
    assert all(len("\n".join(message)) <= 4000 for message in messages)
    assert [message[0] for message in messages] == [f"## Schedule for {DAY}"] + [
        f"## Schedule for {DAY} (continued)"] * (len(messages) - 1)
    assert len(messages) > 1


def test_minister_list_day_that_fits_stays_one_message():
    cog, svs, slots = _world("Alice")
    _book_all(svs, slots)
    before = _rows(svs)
    lines, _ = cog.generate_time_list(GUILD, _booked(slots))
    assert len(lines) == len(slots)
    assert len(cog.split_message_content("", lines)) > 1
    assert len(cog.split_message_content("", lines, max_length=ms.PART_LIMIT)) == 1

    messages = _run(cog)

    assert _rows(svs) == before
    assert len(before) == len(slots)
    assert messages == [[f"## Schedule for {DAY}", *lines]]
