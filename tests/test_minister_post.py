import asyncio
import json
import logging
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_post as mp
from cogs.minister_signup import (
    block_lines, ensure_signup_schema, is_day_closed, scope_minister_tables, set_day_number, set_setting, slot_blocks,
)

GUILD = 1

CHANNEL_ID = 500
OLD_MESSAGE_ID = 700
NEW_MESSAGE_ID = 701
BLOCK_TITLES = ["🌙 00:00–05:45", "🌅 06:00–11:45", "☀️ 12:00–17:45", "🌆 18:00–23:45"]


def _make_dbs(tmp_path):
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as svs:
        svs.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
            alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
        svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
        svs.execute("CREATE TABLE minister_archive_appointments (archive_id INTEGER, fid INTEGER)")
        svs.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
        svs.execute("INSERT INTO reference VALUES ('slot_mode', 1)")
        scope_minister_tables(svs)
        ensure_signup_schema(svs)
        svs.execute("""CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY,
            guild_id INTEGER NOT NULL, archive_name TEXT)""")
        svs.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "users.sqlite")) as users:
        users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT)")
        users.executemany("INSERT INTO users VALUES (?, ?, ?)",
                          [(1, "Alice", "5"), (2, "Bob", "5"), (3, "Carol", "6")])
        users.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "alliance.sqlite")) as alliance:
        alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
        alliance.executemany("INSERT INTO alliance_list VALUES (?, ?)",
                             [(5, "TestAlli"), (6, "A Very Long Alliance Name")])
        alliance.commit()


class FakeChannel:
    def __init__(self, existing_ids=()):
        self.id = CHANNEL_ID
        self.existing_ids = set(existing_ids)
        self.sent, self.edited = [], []

    def get_partial_message(self, message_id):
        async def edit(**kwargs):
            if message_id not in self.existing_ids:
                raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Message")
            self.edited.append((message_id, kwargs))
        return SimpleNamespace(id=message_id, edit=edit)

    async def send(self, **kwargs):
        self.sent.append(kwargs)
        return SimpleNamespace(id=NEW_MESSAGE_ID)


def _fake_bot(guild, fetched_channel=None):
    async def get_log_guild(_):
        return guild

    async def fetch_channel(channel_id):
        if fetched_channel is None:
            raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Channel")
        return fetched_channel
    schedule = SimpleNamespace(get_log_guild=get_log_guild)
    return SimpleNamespace(get_cog=lambda name: schedule if name == "MinisterSchedule" else None,
                           get_channel=lambda channel_id: guild.get_channel(channel_id) if guild else None,
                           fetch_channel=fetch_channel, added_views=[],
                           add_view=lambda view, message_id=None: None)


SATURDAY_CALLS = []


def _counted_saturday(guild_id, now):
    SATURDAY_CALLS.append(now)
    return date(2026, 11, 21)


def _ltr(name):
    return f"\u202a{name}\u202c"


def _warnings(caplog):
    return [r for r in caplog.records if r.name == "bot" and r.levelno == logging.WARNING]


@pytest.fixture
def make_cog(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", _counted_saturday)
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc))
    SATURDAY_CALLS.clear()
    cogs = []

    def build(guild=None, fetched_channel=None):
        cog = mp.MinisterPost(_fake_bot(guild, fetched_channel))
        cogs.append(cog)
        return cog
    yield build
    for cog in cogs:
        cog.close_connections()


def _book(cog, fid, day, time, alliance, tag=None):
    cog.svs_conn.execute(
        f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag) VALUES ({GUILD}, ?, ?, ?, ?, ?)",
        (fid, day, time, alliance, tag))
    cog.svs_conn.commit()


def _set_channel(cog, day, message_id=None):
    cog.svs_conn.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, ?, ?)", (GUILD, f"{day} channel", CHANNEL_ID))
    if message_id is not None:
        cog.svs_conn.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, ?, ?)", (GUILD, day, message_id))
    cog.svs_conn.commit()


def _stored_message_id(cog, day):
    row = cog.svs_conn.execute("SELECT context_id FROM reference WHERE context = ?", (day,)).fetchone()
    return row and row[0]


def _labels(view):
    return [item.label for item in view.children]


def _button(view, label):
    return next(item for item in view.children if item.label == label)


def _field_text(embed):
    return "\n".join(field.value for field in embed.fields)


def _block_text(embed, title):
    return "\n".join(field.value for field in embed.fields
                     if field.name == title or field.name == f"{title} (continued)")


def _appointment_rows(cog, day):
    return cog.svs_conn.execute(
        """SELECT fid, time, alliance, alliance_tag FROM appointments
           WHERE guild_id = ? AND appointment_type = ? ORDER BY time, fid""",
        (GUILD, day),
    ).fetchall()


def _embed_chars(embed):
    def text_len(value):
        return len(value) if isinstance(value, str) else 0

    total = text_len(embed.title) + text_len(embed.description)
    total += text_len(embed.footer.text) + text_len(embed.author.name)
    return total + sum(text_len(field.name) + text_len(field.value) for field in embed.fields)


def test_embed_has_four_blocks_and_counts(make_cog):
    cog = make_cog()
    _book(cog, 1, "Troops Training Day", "00:15", 5)
    _book(cog, 2, "Troops Training Day", "14:45", 5)
    embed = cog.build_day_embed(GUILD, "Troops Training Day")
    assert [f.name for f in embed.fields] == BLOCK_TITLES
    assert not any(f.inline for f in embed.fields)
    assert "2 of 49 taken" in embed.description


def test_embed_title_shows_day_and_date(make_cog):
    cog = make_cog()
    set_day_number(cog.svs_conn, GUILD, "Troops Training Day", 4)
    embed = cog.build_day_embed(GUILD, "Troops Training Day")
    assert embed.title.endswith("Troops Training Day · Thu 19 Nov")


def test_embed_shows_no_date_until_a_day_is_chosen(make_cog):
    cog = make_cog()
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    embed = cog.build_day_embed(GUILD, "Research Day")
    assert embed.title.endswith("Research Day")
    assert "Sign-ups close" not in embed.description


def test_embed_title_without_known_date(make_cog, monkeypatch):
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    embed = make_cog().build_day_embed(GUILD, "Research Day")
    assert embed.title.endswith("Research Day")


def test_first_block_holds_thirteen_lines_in_offset_mode(make_cog):
    embed = make_cog().build_day_embed(GUILD, "Research Day")
    assert len(embed.fields[0].value.splitlines()) == 13


def test_how_to_line_only_when_signups_on(make_cog):
    cog = make_cog()
    assert "Tap **Sign up**" not in cog.build_day_embed(GUILD, "Research Day").description
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert "Tap **Sign up** below and pick a free time" in cog.build_day_embed(GUILD, "Research Day").description
    set_setting(cog.svs_conn, GUILD, "mode", "apply")
    assert "Tap **Apply** below" in cog.build_day_embed(GUILD, "Research Day").description


def test_header_shows_closing_time(make_cog):
    cog = make_cog()
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    set_setting(cog.svs_conn, GUILD, "close_offset_hours", "2")
    set_day_number(cog.svs_conn, GUILD, "Research Day", 2)
    closes_at = int(datetime(2026, 11, 16, 22, 0, tzinfo=timezone.utc).timestamp())
    assert f"<t:{closes_at}:f>" in cog.build_day_embed(GUILD, "Research Day").description


def test_closed_day_header_drops_how_to(make_cog):
    cog = make_cog()
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    set_setting(cog.svs_conn, GUILD, "closed_days", json.dumps(["Research Day"]))
    description = cog.build_day_embed(GUILD, "Research Day").description
    assert description.startswith("Sign-ups closed · 0 of 49 taken") and "Tap" not in description
    assert _button(cog.day_view(GUILD, "Research Day"), "Sign-ups closed").disabled


def test_no_buttons_when_off(make_cog):
    assert _labels(mp.DayPostView(make_cog(), "Research Day", "off", False)) == []


def test_signup_button_label(make_cog):
    assert _labels(mp.DayPostView(make_cog(), "Research Day", "fcfs", False)) == ["Sign up", "My Slot"]


def test_apply_button_label(make_cog):
    assert "Apply" in _labels(mp.DayPostView(make_cog(), "Research Day", "apply", False))


def test_closed_button_disabled(make_cog):
    button = _button(mp.DayPostView(make_cog(), "Research Day", "fcfs", True), "Sign-ups closed")
    assert button.disabled and button.style == discord.ButtonStyle.success


def test_view_is_persistent_with_fixed_custom_ids(make_cog):
    view = mp.DayPostView(make_cog(), "Troops Training Day", "fcfs", False)
    assert view.timeout is None and view.is_persistent()
    assert [item.custom_id for item in view.children] == ["minister:signup:training", "minister:myslot:training"]


def test_apply_and_my_slot_clicks_answer_privately(make_cog):
    cog = make_cog()
    set_setting(cog.svs_conn, GUILD, "mode", "apply")
    cog.users_conn.execute("ALTER TABLE users ADD COLUMN discord_id INTEGER")
    view = mp.DayPostView(cog, "Research Day", "apply", False)
    sent, modals = [], []

    async def send_message(*args, **kwargs):
        sent.append(kwargs)

    async def send_modal(modal):
        modals.append(modal)
    interaction = SimpleNamespace(user=SimpleNamespace(id=12345), guild=SimpleNamespace(id=GUILD), message=None,
                                  response=SimpleNamespace(send_message=send_message, send_modal=send_modal))
    asyncio.run(view.signup_clicked(interaction))
    asyncio.run(view.myslot_clicked(interaction))
    assert len(modals) == 1 and isinstance(modals[0], mp.SignupModal)
    assert len(sent) == 1 and sent[0].get("ephemeral")
    assert sent[0]["embed"].description == mp.NOT_LINKED.format(button="Apply")


def test_refresh_edits_stored_message(make_cog):
    channel = FakeChannel(existing_ids={OLD_MESSAGE_ID})
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    asyncio.run(cog.refresh_day_post(GUILD, "Research Day"))
    message_id, kwargs = channel.edited[0]
    assert message_id == OLD_MESSAGE_ID and kwargs["content"] is None
    assert isinstance(kwargs["embed"], discord.Embed) and isinstance(kwargs["view"], mp.DayPostView)
    assert not channel.sent


def test_refresh_reposts_when_message_deleted(make_cog):
    channel = FakeChannel()
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    asyncio.run(cog.refresh_day_post(GUILD, "Research Day"))
    assert len(channel.sent) == 1 and _stored_message_id(cog, "Research Day") == NEW_MESSAGE_ID


def test_refresh_without_channel_does_not_raise(make_cog, caplog):
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: None))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    with caplog.at_level(logging.WARNING, logger="bot"):
        assert asyncio.run(cog.refresh_day_post(GUILD, "Research Day")) is False
    assert _warnings(caplog) and _stored_message_id(cog, "Research Day") == OLD_MESSAGE_ID


def test_refresh_fetches_uncached_channel(make_cog):
    channel = FakeChannel()
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: None), fetched_channel=channel)
    _set_channel(cog, "Research Day")
    assert asyncio.run(cog.refresh_day_post(GUILD, "Research Day")) is True
    assert len(channel.sent) == 1 and _stored_message_id(cog, "Research Day") == NEW_MESSAGE_ID


def test_refresh_checks_the_battle_date_once(make_cog):
    channel = FakeChannel()
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    _set_channel(cog, "Research Day")
    asyncio.run(cog.refresh_day_post(GUILD, "Research Day"))
    assert len(SATURDAY_CALLS) == 1


def test_refresh_without_guild_does_not_raise(make_cog, caplog):
    cog = make_cog(None)
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    with caplog.at_level(logging.WARNING, logger="bot"):
        assert asyncio.run(cog.refresh_day_post(GUILD, "Research Day")) is False
    assert _warnings(caplog) and _stored_message_id(cog, "Research Day") == OLD_MESSAGE_ID


def test_refresh_forbidden_does_not_raise(make_cog, caplog):
    channel = FakeChannel()

    async def send(**kwargs):
        raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Access")
    channel.send = send
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    with caplog.at_level(logging.WARNING, logger="bot"):
        assert asyncio.run(cog.refresh_day_post(GUILD, "Research Day")) is False
    assert _warnings(caplog) and _stored_message_id(cog, "Research Day") == OLD_MESSAGE_ID


def test_member_without_tag_shows_alliance_name(make_cog):
    cog = make_cog()
    _book(cog, 1, "Research Day", "06:15", 5)
    assert f"`06:15` [TestAlli] {_ltr('Alice')}" in _field_text(cog.build_day_embed(GUILD, "Research Day"))


def test_alliance_name_is_cut(make_cog):
    cog = make_cog()
    _book(cog, 3, "Research Day", "06:15", 6)
    assert f"[A Very Long Alli…] {_ltr('Carol')}" in _field_text(cog.build_day_embed(GUILD, "Research Day"))


def test_booking_tag_wins_over_alliance_name(make_cog):
    cog = make_cog()
    _book(cog, 1, "Research Day", "06:15", 5, tag="SiR")
    assert f"`06:15` [SiR] {_ltr('Alice')}" in _field_text(cog.build_day_embed(GUILD, "Research Day"))


def test_signup_only_player_uses_signup_nickname(make_cog):
    cog = make_cog()
    cog.svs_conn.execute("INSERT INTO minister_players (fid, nickname) VALUES (99, 'Outsider')")
    _book(cog, 99, "Research Day", "12:15", 0, tag="ABC")
    _book(cog, 98, "Research Day", "12:45", 0)
    text = _field_text(cog.build_day_embed(GUILD, "Research Day"))
    assert f"`12:15` [ABC] {_ltr('Outsider')}" in text
    assert f"`12:45` {_ltr('Unknown')}" in text and "98" not in text


def test_is_day_closed_by_offset():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    scope_minister_tables(conn)
    ensure_signup_schema(conn)
    set_setting(conn, GUILD, "close_offset_hours", "2")
    set_day_number(conn, GUILD, "Research Day", 2)
    saturday = date(2026, 11, 21)
    assert is_day_closed(conn, GUILD, "Research Day", datetime(2026, 11, 16, 22, 0, tzinfo=timezone.utc), saturday)
    assert not is_day_closed(conn, GUILD, "Research Day", datetime(2026, 11, 16, 21, 59, tzinfo=timezone.utc), saturday)


def test_is_day_closed_by_closed_days():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    scope_minister_tables(conn)
    ensure_signup_schema(conn)
    now = datetime(2026, 11, 10, tzinfo=timezone.utc)
    assert not is_day_closed(conn, GUILD, "Construction Day", now, None)
    set_setting(conn, GUILD, "closed_days", json.dumps(["Construction Day"]))
    assert is_day_closed(conn, GUILD, "Construction Day", now, None)
    assert not is_day_closed(conn, GUILD, "Research Day", now, date(2026, 11, 21))


def test_is_day_closed_ignores_malformed_closed_days(caplog):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    scope_minister_tables(conn)
    ensure_signup_schema(conn)
    set_setting(conn, GUILD, "closed_days", "[not json")
    with caplog.at_level(logging.WARNING, logger="bot"):
        assert not is_day_closed(conn, GUILD, "Research Day", datetime(2026, 11, 10, tzinfo=timezone.utc), None)
    assert _warnings(caplog)


def test_refresh_posts_without_a_saved_server(make_cog):
    channel = FakeChannel()
    cog = make_cog(None)
    cog.bot.get_channel = lambda channel_id: channel if channel_id == CHANNEL_ID else None
    _set_channel(cog, "Research Day")
    assert asyncio.run(cog.refresh_day_post(GUILD, "Research Day")) is True
    assert len(channel.sent) == 1 and _stored_message_id(cog, "Research Day") == NEW_MESSAGE_ID


def test_placeholder_member_name_falls_back_to_signup_name(make_cog):
    cog = make_cog()
    cog.users_conn.execute("INSERT INTO users VALUES (4, 'Player 4', '5')")
    cog.users_conn.commit()
    cog.svs_conn.execute("INSERT INTO minister_players (fid, nickname) VALUES (4, 'Looked Up')")
    _book(cog, 4, "Research Day", "06:15", 5)
    assert f"`06:15` [TestAlli] {_ltr('Looked Up')}" in _field_text(cog.build_day_embed(GUILD, "Research Day"))


def test_player_tag_shows_when_booking_has_none(make_cog):
    cog = make_cog()
    cog.svs_conn.execute("INSERT INTO minister_players (fid, alliance_tag) VALUES (1, 'SiR')")
    _book(cog, 1, "Research Day", "06:15", 5)
    assert f"`06:15` [SiR] {_ltr('Alice')}" in _field_text(cog.build_day_embed(GUILD, "Research Day"))


def test_title_date_has_no_leading_zero(make_cog, monkeypatch):
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: date(2026, 11, 14))
    cog = make_cog()
    set_day_number(cog.svs_conn, GUILD, "Construction Day", 1)
    assert cog.build_day_embed(GUILD, "Construction Day").title.endswith("Construction Day · Mon 9 Nov")


def test_tag_modal_title_names_both_inputs():
    assert mp.TagModal(None, True, None).title == "Your details"
    assert mp.TagModal(None, False, None).title == "Alliance tag"


def test_cog_load_binds_views_to_stored_posts(make_cog):
    cog = make_cog()
    added = []
    cog.bot.add_view = lambda view, message_id=None: added.append((view.appointment_type, message_id))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)

    async def load():
        cog.bot.wait_until_ready = asyncio.Event().wait
        await cog.cog_load()
        cog.startup_refresh.cancel()
    asyncio.run(load())
    assert ("Research Day", OLD_MESSAGE_ID) in added
    assert {day for day, message_id in added if message_id is None} == set(mp.DAY_CODES)
    assert [message_id for day, message_id in added if message_id is not None] == [OLD_MESSAGE_ID]


def test_placeholder_member_without_other_name_shows_unknown(make_cog):
    cog = make_cog()
    cog.users_conn.execute("INSERT INTO users VALUES (4, 'Player 4', '5')")
    cog.users_conn.commit()
    _book(cog, 4, "Research Day", "06:15", 5)
    text = _field_text(cog.build_day_embed(GUILD, "Research Day"))
    assert f"`06:15` [TestAlli] {_ltr('Unknown')}" in text and "Player 4" not in text


def _per_row_booked_slots(cog, day):
    from cogs.minister_signup import alliance_name, cut_name, player_name, player_tag
    slots = {}
    for time, fid, alliance, tag in cog.svs_conn.execute(
            "SELECT time, fid, alliance, alliance_tag FROM appointments WHERE appointment_type = ?", (day,)):
        label = tag or player_tag(cog.svs_conn, fid)
        if not label:
            name = alliance_name(cog.alliance_conn, int(alliance or 0))
            label = cut_name(name) if name else None
        slots[time] = (label, player_name(cog.svs_conn, cog.users_conn, fid) or mp.UNKNOWN_NAME)
    return slots


def test_booked_slots_match_the_per_row_lookups(make_cog):
    cog = make_cog()
    cog.users_conn.execute("INSERT INTO users VALUES (4, 'Player 4', '5')")
    cog.users_conn.commit()
    cog.svs_conn.execute("INSERT INTO minister_players (fid, nickname, alliance_tag) VALUES (99, 'Outsider', 'XYZ')")
    cog.svs_conn.execute("INSERT INTO minister_players (fid, nickname, alliance_tag) VALUES (2, 'Robert', NULL)")
    cog.svs_conn.execute("INSERT INTO minister_players (fid, nickname) VALUES (4, 'Dora')")
    _book(cog, 1, "Research Day", "00:15", 5)
    _book(cog, 2, "Research Day", "00:45", 5, tag="SiR")
    _book(cog, 3, "Research Day", "01:15", 6)
    _book(cog, 4, "Research Day", "01:45", 5)
    _book(cog, 99, "Research Day", "02:15", 0)
    _book(cog, 98, "Research Day", "02:45", 77)
    booked = cog.booked_slots(GUILD, "Research Day")
    assert booked == _per_row_booked_slots(cog, "Research Day")
    assert booked["01:45"] == ("TestAlli", "Dora") and booked["02:15"] == ("XYZ", "Outsider")
    assert booked["02:45"] == (None, "Unknown")


def test_refresh_burst_edits_the_post_at_most_twice(make_cog):
    channel = FakeChannel(existing_ids={OLD_MESSAGE_ID})
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    publish = cog.publish_day_post

    async def burst():
        release = asyncio.Event()

        async def slow_publish(guild_id, day, target):
            await release.wait()
            await publish(guild_id, day, target)
        cog.publish_day_post = slow_publish
        in_flight = asyncio.create_task(cog.refresh_day_post(GUILD, "Research Day"))
        await asyncio.sleep(0)
        waiting = asyncio.create_task(cog.refresh_day_post(GUILD, "Research Day"))
        coalesced = asyncio.create_task(cog.refresh_day_post(GUILD, "Research Day"))
        await asyncio.sleep(0)
        release.set()
        return await asyncio.gather(in_flight, waiting, coalesced)
    assert asyncio.run(burst()) == [True, True, True]
    assert len(channel.edited) == 2 and not cog.waiting_refreshes


def test_refresh_days_reports_a_failed_day(make_cog):
    channel = FakeChannel(existing_ids={OLD_MESSAGE_ID})
    cog = make_cog(SimpleNamespace(get_channel=lambda channel_id: channel))
    _set_channel(cog, "Research Day", OLD_MESSAGE_ID)
    assert asyncio.run(cog.refresh_days(GUILD, ["Research Day"])) is True
    assert asyncio.run(cog.refresh_days(GUILD, ["Research Day", "Construction Day"])) is False


def test_long_block_keeps_every_slot_on_whole_lines(make_cog):
    cog = make_cog()
    day = "Research Day"
    blocks = slot_blocks(cog.day_slots(GUILD))
    for index, slot in enumerate(blocks[0]):
        cog.users_conn.execute("INSERT INTO users VALUES (?, ?, ?)", (100 + index, "abcdefghijklmnop", "5"))
        _book(cog, 100 + index, day, slot, 5, tag="A" * 80)
    cog.users_conn.commit()
    _book(cog, 1, day, "06:15", 5)
    before = _appointment_rows(cog, day)
    embed = cog.build_day_embed(GUILD, day)
    booked = cog.booked_slots(GUILD, day)
    names = [field.name for field in embed.fields]
    assert _block_text(embed, BLOCK_TITLES[0]) == block_lines(blocks[0], booked)
    assert names.count(BLOCK_TITLES[0]) == 1
    assert names.count(f"{BLOCK_TITLES[0]} (continued)") >= 1
    assert [name for name in names if name.startswith(BLOCK_TITLES[1])] == [BLOCK_TITLES[1]]
    assert _block_text(embed, BLOCK_TITLES[1]) == block_lines(blocks[1], booked)
    assert f"{BLOCK_TITLES[2]} (continued)" not in names and f"{BLOCK_TITLES[3]} (continued)" not in names
    assert all(len(field.value) <= mp.FIELD_LIMIT for field in embed.fields)
    assert _appointment_rows(cog, day) == before


def test_full_offset_day_keeps_every_slot_in_one_embed(make_cog):
    cog = make_cog()
    day = "Research Day"
    slots = cog.day_slots(GUILD)
    for index, slot in enumerate(slots):
        cog.users_conn.execute(
            "INSERT INTO users VALUES (?, ?, ?)", (300 + index, "Name Longer Than Sixteen", "6"))
        _book(cog, 300 + index, day, slot, 6)
    cog.users_conn.commit()
    before = _appointment_rows(cog, day)
    embed = cog.build_day_embed(GUILD, day)
    booked = cog.booked_slots(GUILD, day)
    text = _field_text(embed)
    assert isinstance(embed, discord.Embed)
    for title, block in zip(BLOCK_TITLES, slot_blocks(slots)):
        assert _block_text(embed, title) == block_lines(block, booked)
    assert all(f"`{slot}`" in text for slot in slots)
    assert "Name Longer Than…" in text and "Sixteen" not in text
    assert len(embed.fields) <= 25 and _embed_chars(embed) <= 6000
    assert all(len(field.value) <= mp.FIELD_LIMIT for field in embed.fields)
    assert _appointment_rows(cog, day) == before
