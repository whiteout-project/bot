"""/minister_list continues a full day on the next whole line.

The full schedule uses the cleared-day log's split_message_content at 4000
characters. The rest is titled Schedule for {day} (continued). A day that
fits stays one message. Appointments stay where they are.
"""
import asyncio
import sqlite3
from types import SimpleNamespace

import discord

import cogs.minister_schedule as ms
import cogs.minister_signup as signup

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


class _Capture:
    def __init__(self):
        self.calls = []
        self.embeds = []

    async def defer(self, *args, **kwargs):
        self.calls.append("defer")

    async def edit_original_response(self, *args, **kwargs):
        self.calls.append("edit")
        self.embeds.append(kwargs["embed"])

    async def send(self, *args, **kwargs):
        self.calls.append("followup")
        payload = kwargs.get("embed")
        if payload is None:
            payload = args[0] if args else kwargs.get("content")
        self.embeds.append(payload)


def _run(cog):
    capture = _Capture()
    interaction = SimpleNamespace(
        guild=SimpleNamespace(id=GUILD),
        response=SimpleNamespace(defer=capture.defer),
        edit_original_response=capture.edit_original_response,
        followup=SimpleNamespace(send=capture.send),
    )
    asyncio.run(ms.MinisterSchedule.minister_list.callback(
        cog,
        interaction,
        appointment_type=DAY,
        all_or_available="all",
    ))
    return capture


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


def _sent_lines(embeds):
    lines = []
    for embed in embeds:
        assert isinstance(embed, discord.Embed), embed
        assert len(embed.description) <= 4000
        lines.extend(embed.description.split("\n"))
    return lines


def test_long_minister_list_sends_the_remainder_on_whole_lines():
    cog, svs, slots = _world("x")
    nickname = _name_that_crosses_4000(cog, slots)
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

    capture = _run(cog)

    assert _rows(svs) == before
    assert len(before) == len(slots)
    sent = _sent_lines(capture.embeds)
    assert sent == lines
    assert all(nickname in line and ALLIANCE in line for line in sent)
    assert tail not in sent
    homes = [
        embed
        for embed in capture.embeds
        if full in embed.description.split("\n")
    ]
    assert len(homes) == 1
    assert lines[0] in capture.embeds[0].description.split("\n")
    assert lines[-1] in capture.embeds[-1].description.split("\n")
    chunks = cog.split_message_content("", lines, max_length=4000)
    assert [embed.description for embed in capture.embeds] == [
        chunk.removeprefix("\n") for chunk in chunks
    ]
    assert capture.embeds[0].title == f"Schedule for {DAY}"
    assert [embed.title for embed in capture.embeds[1:]] == [
        f"Schedule for {DAY} (continued)"
    ] * (len(capture.embeds) - 1)
    assert capture.calls == ["defer", "edit", *["followup"] * (len(capture.embeds) - 1)]


def test_minister_list_day_that_fits_stays_one_message():
    cog, svs, slots = _world("Alice")
    _book_all(svs, slots)
    before = _rows(svs)
    lines, _ = cog.generate_time_list(GUILD, _booked(slots))
    joined = "\n".join(lines)
    assert len(lines) == len(slots)
    assert len(cog.split_message_content("", lines)) > 1
    assert len(cog.split_message_content("", lines, max_length=4000)) == 1

    capture = _run(cog)

    assert _rows(svs) == before
    assert len(before) == len(slots)
    assert capture.calls == ["defer", "edit"]
    assert len(capture.embeds) == 1
    embed = capture.embeds[0]
    assert embed.title == f"Schedule for {DAY}"
    assert "(continued)" not in embed.title
    assert embed.description == joined
    assert all("Alice" in line and ALLIANCE in line for line in embed.description.split("\n"))
