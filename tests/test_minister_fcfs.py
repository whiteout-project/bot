import asyncio
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_post as mp
from cogs.minister_schedule import time_slots
from cogs.minister_signup import scope_minister_tables, book_slot, ensure_signup_schema, free_slot, member_alliance, set_setting, upsert_player

GUILD = 1

DAY = "Research Day"


def _create_svs(db):
    db.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
        alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("""CREATE TABLE minister_archive_appointments (archive_id INTEGER, fid INTEGER,
        appointment_type TEXT, time TEXT)""")
    db.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
    db.execute("INSERT INTO reference VALUES ('slot_mode', 1)")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    db.execute("""CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY,
        guild_id INTEGER NOT NULL, archive_name TEXT)""")


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    _create_svs(db)
    yield db
    db.close()


def slot_owner(conn, appointment_type, time):
    row = conn.execute("SELECT fid FROM appointments WHERE appointment_type = ? AND time = ?",
                       (appointment_type, time)).fetchone()
    return None if row is None else row[0]


def alliance_of(conn, fid):
    return conn.execute("SELECT alliance FROM appointments WHERE fid = ?", (fid,)).fetchone()[0]


def test_second_booking_of_same_time_is_refused(conn):
    assert book_slot(conn, GUILD, 1, DAY, "14:15", "LOL", 0, "button")
    assert not book_slot(conn, GUILD, 2, DAY, "14:15", "SIR", 0, "button")
    assert slot_owner(conn, DAY, "14:15") == 1


def test_rebook_moves_slot(conn):
    book_slot(conn, GUILD, 1, DAY, "14:15", "LOL", 0, "button")
    assert book_slot(conn, GUILD, 1, DAY, "15:45", "LOL", 0, "button")
    assert slot_owner(conn, DAY, "14:15") is None
    assert slot_owner(conn, DAY, "15:45") == 1


def test_cancel(conn):
    book_slot(conn, GUILD, 1, DAY, "14:15", "LOL", 0, "button")
    assert free_slot(conn, GUILD, 1, DAY)
    assert slot_owner(conn, DAY, "14:15") is None
    assert not free_slot(conn, GUILD, 1, DAY)


def test_signup_list_player_stores_alliance_zero(conn):
    book_slot(conn, GUILD, 9, DAY, "01:15", "RAW", 0, "button")
    assert alliance_of(conn, 9) == 0


def test_booking_keeps_tag_and_source(conn):
    book_slot(conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    assert conn.execute("SELECT alliance, alliance_tag, source FROM appointments").fetchone() == (5, "LOL", "button")


def test_member_alliance_comes_from_users_or_zero():
    users = sqlite3.connect(":memory:")
    users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT)")
    users.executemany("INSERT INTO users VALUES (?, ?, ?)", [(1, "Alice", "5"), (2, "Bob", "")])
    assert member_alliance(users, 1) == 5
    assert member_alliance(users, 2) == 0
    assert member_alliance(users, 3) == 0
    users.close()


# --- Flow through the cog --------------------------------------------------------------------


class FakeResponse:
    def __init__(self):
        self.shown = None

    async def edit_message(self, **kwargs):
        self.shown = kwargs

    async def send_message(self, **kwargs):
        self.shown = kwargs

    async def send_modal(self, modal):
        self.modal = modal


def fake_interaction(user_id=3, private=True):
    message = SimpleNamespace(flags=SimpleNamespace(ephemeral=private))
    return SimpleNamespace(user=SimpleNamespace(id=user_id, display_name="Tester"), guild=SimpleNamespace(id=GUILD),
                           message=message, response=FakeResponse())


def _make_dbs(tmp_path):
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as svs:
        _create_svs(svs)
    with closing(sqlite3.connect(tmp_path / "db" / "users.sqlite")) as users:
        users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER)")
        users.execute("INSERT INTO users VALUES (1, 'Alice', '5', 3)")
        users.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "alliance.sqlite")) as alliance:
        alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
        alliance.execute("INSERT INTO alliance_list VALUES (5, 'TestAlli')")
        alliance.commit()


@pytest.fixture
def cog(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: date(2026, 11, 21))
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc))
    logged = []

    async def log_change(guild_id, action_type, user, **details):
        logged.append((action_type, details))
    schedule = SimpleNamespace(log_change=log_change)
    post = mp.MinisterPost(SimpleNamespace(get_cog=lambda name: schedule if name == "MinisterSchedule" else None))
    set_setting(post.svs_conn, GUILD, "mode", "fcfs")
    post.refreshed, post.logged = [], logged

    async def refresh(guild_id, appointment_type):
        post.refreshed.append(appointment_type)
        return True
    post.refresh_day_post = refresh
    yield post
    post.close_connections()


def run(coro):
    return asyncio.run(coro)


def shown_text(interaction):
    return interaction.response.shown["embed"].description


def shown_labels(interaction):
    view = interaction.response.shown.get("view")
    return [item.label for item in view.children if getattr(item, "label", None)] if view else []


def close_research_day(cog):
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')


def test_take_confirms_logs_and_refreshes(cog):
    interaction = fake_interaction()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert shown_text(interaction) == "You're registered for Research Day at 14:15 UTC"
    assert shown_labels(interaction) == ["Change Time", "Cancel My Slot", "Change Tag"]
    assert cog.refreshed == [DAY]
    action, details = cog.logged[0]
    assert action == "add" and details["new_time"] == "14:15" and details["alliance_name"] == "TestAlli"
    assert slot_owner(cog.svs_conn, DAY, "14:15") == 1 and alliance_of(cog.svs_conn, 1) == 5


def test_a_reply_discord_dropped_still_logs_and_refreshes(cog):
    class LateResponse(FakeResponse):
        async def send_message(self, **kwargs):
            raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"),
                                   {"code": mp.EXPIRED_INTERACTION, "message": "Unknown interaction"})
    interaction = fake_interaction()
    interaction.response = LateResponse()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert slot_owner(cog.svs_conn, DAY, "14:15") == 1
    assert cog.refreshed == [DAY] and cog.logged[0][0] == "add"


def test_change_logs_reschedule(cog):
    run(cog.take_slot(fake_interaction(), DAY, 1, "14:15"))
    run(cog.take_slot(fake_interaction(), DAY, 1, "15:45"))
    action, details = cog.logged[-1]
    assert action == "reschedule" and (details["old_time"], details["new_time"]) == ("14:15", "15:45")


def test_race_loser_sees_taken_and_fresh_list(cog):
    book_slot(cog.svs_conn, GUILD, 2, DAY, "14:15", "SIR", 0, "button")
    interaction = fake_interaction()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert mp.SLOT_TAKEN in shown_text(interaction)
    view = interaction.response.shown["view"]
    assert isinstance(view, mp.PickTimeView) and "14:15" not in view.free
    assert slot_owner(cog.svs_conn, DAY, "14:15") == 2
    assert cog.refreshed == [] and cog.logged == []


def test_take_after_closing_is_refused(cog):
    close_research_day(cog)
    interaction = fake_interaction()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert shown_text(interaction) == mp.SIGNUPS_CLOSED.format(day=DAY)
    assert slot_owner(cog.svs_conn, DAY, "14:15") is None and cog.logged == []


def test_cancel_after_closing_is_refused(cog):
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    close_research_day(cog)
    interaction = fake_interaction()
    run(cog.cancel_booking(interaction, DAY, 1))
    assert shown_text(interaction) == mp.SIGNUPS_CLOSED.format(day=DAY)
    assert slot_owner(cog.svs_conn, DAY, "14:15") == 1


def test_change_time_after_closing_is_refused(cog):
    close_research_day(cog)
    interaction = fake_interaction()
    run(cog.show_pick_time(interaction, DAY, 1))
    assert shown_text(interaction) == mp.SIGNUPS_CLOSED.format(day=DAY)


def test_cancel_frees_the_slot_and_logs_remove(cog):
    run(cog.take_slot(fake_interaction(), DAY, 1, "14:15"))
    interaction = fake_interaction()
    run(cog.cancel_booking(interaction, DAY, 1))
    assert shown_text(interaction) == mp.SLOT_CANCELLED.format(day=DAY)
    assert interaction.response.shown["view"] is None
    assert slot_owner(cog.svs_conn, DAY, "14:15") is None
    assert cog.logged[-1][0] == "remove" and cog.refreshed == [DAY, DAY]


def test_pick_time_preselects_usual_free_slot(cog):
    cog.svs_conn.execute("CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, archive_name TEXT)")
    cog.svs_conn.executemany("INSERT INTO minister_archives (archive_id, guild_id, archive_name) VALUES (?, ?, 'SvS')",
                             [(1, GUILD), (2, GUILD), (3, GUILD)])
    cog.svs_conn.executemany("INSERT INTO minister_archive_appointments (archive_id, fid, appointment_type, time) VALUES (?, 1, ?, ?)",
                             [(1, DAY, "14:15"), (2, DAY, "14:15"), (3, DAY, "03:15")])
    interaction = fake_interaction()
    run(cog.show_pick_time(interaction, DAY, 1))
    view = interaction.response.shown["view"]
    assert (view.block, view.time) == (2, "14:15")
    assert "Book 14:15" in shown_labels(interaction)


def test_pick_time_skips_usual_slot_when_taken(cog):
    cog.svs_conn.execute("CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, archive_name TEXT)")
    cog.svs_conn.execute("INSERT INTO minister_archives (archive_id, guild_id, archive_name) VALUES (1, ?, 'SvS')", (GUILD,))
    cog.svs_conn.execute("INSERT INTO minister_archive_appointments (archive_id, fid, appointment_type, time) VALUES (1, 1, ?, '14:15')", (DAY,))
    book_slot(cog.svs_conn, GUILD, 2, DAY, "14:15", "SIR", 0, "button")
    interaction = fake_interaction()
    run(cog.show_pick_time(interaction, DAY, 1))
    view = interaction.response.shown["view"]
    assert (view.block, view.time) == (None, None)


def test_pick_time_with_every_slot_taken(cog):
    slots = time_slots(1)
    for fid, time in enumerate(slots, start=100):
        book_slot(cog.svs_conn, GUILD, fid, DAY, time, "SIR", 0, "button")
    interaction = fake_interaction()
    run(cog.show_pick_time(interaction, DAY, 1))
    assert shown_text(interaction) == mp.NO_FREE_SLOTS.format(day=DAY)


def test_my_slot_without_link_says_sign_up_first(cog):
    interaction = fake_interaction(user_id=777, private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert shown_text(interaction) == mp.NOT_LINKED.format(button="Sign up")
    assert interaction.response.shown["ephemeral"]


def test_my_slot_without_booking(cog):
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert shown_text(interaction) == mp.NO_BOOKING.format(day=DAY)


def test_my_slot_shows_change_buttons_while_open(cog):
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert shown_text(interaction) == "You're registered for Research Day at 14:15 UTC"
    assert shown_labels(interaction) == ["Change Time", "Cancel My Slot", "Change Tag"]


@pytest.mark.parametrize("make_read_only", [close_research_day, lambda cog: set_setting(cog.svs_conn, GUILD, "mode", "off")])
def test_my_slot_is_read_only_when_closed_or_off(cog, make_read_only):
    upsert_player(cog.svs_conn, 9, discord_id=3)
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", "LOL", 0, "button")
    make_read_only(cog)
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert shown_text(interaction) == "You're registered for Research Day at 14:15 UTC"
    assert shown_labels(interaction) == []


def test_sign_up_with_a_booking_names_it(cog):
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction()
    run(cog.show_pick_time(interaction, DAY, 1))
    assert shown_text(interaction).startswith(
        "You're registered for Research Day at 14:15 UTC. Pick a new time to move it.")
    assert "Back" not in shown_labels(interaction)


def test_change_time_goes_back_to_my_slot(cog):
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction()
    run(mp.MySlotView(cog, DAY, 1).change_clicked(interaction))
    picker = interaction.response.shown["view"]
    assert isinstance(picker, mp.PickTimeView) and "Back" in shown_labels(interaction)
    back = next(item for item in picker.children if getattr(item, "label", None) == "Back")
    returned = fake_interaction()
    run(back.callback(returned))
    assert shown_text(returned) == "You're registered for Research Day at 14:15 UTC"
    assert shown_labels(returned) == ["Change Time", "Cancel My Slot", "Change Tag"]


def log_channel(cog, monkeypatch):
    sent = []

    async def send(embed):
        sent.append(embed)

    async def avatar(fid):
        return "https://example.invalid/avatar.png"
    cog.svs_conn.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', 55)", (GUILD,))
    cog.svs_conn.commit()
    channel = SimpleNamespace(send=send)
    cog.bot.get_channel = lambda channel_id: channel if channel_id == 55 else None
    monkeypatch.setattr(mp, "log_avatar_url", avatar)
    return sent


def test_self_booking_changes_post_to_the_minister_log_channel(cog, monkeypatch):
    sent = log_channel(cog, monkeypatch)
    run(cog.take_slot(fake_interaction(), DAY, 1, "14:15"))
    run(cog.take_slot(fake_interaction(), DAY, 1, "15:45"))
    run(cog.cancel_booking(fake_interaction(), DAY, 1))
    assert [embed.title for embed in sent] == [f"Player added to {DAY}", f"Player rescheduled in {DAY}",
                                               f"Player removed from {DAY}"]
    assert [embed.description for embed in sent] == ["[TestAlli] Alice (1) at 14:15",
                                                     "[TestAlli] Alice (1) moved from 14:15 to 15:45",
                                                     "[TestAlli] Alice (1) was at 15:45"]
    assert sent[0].author.name == "Added by Tester" and sent[0].thumbnail.url.endswith("avatar.png")


def test_a_missing_log_channel_does_not_stop_the_booking(cog, monkeypatch):
    sent = log_channel(cog, monkeypatch)
    cog.bot.get_channel = lambda channel_id: None
    interaction = fake_interaction()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert sent == [] and slot_owner(cog.svs_conn, DAY, "14:15") == 1
    assert shown_text(interaction) == "You're registered for Research Day at 14:15 UTC"


def tag_button(view):
    return next(item for item in view.children if getattr(item, "label", None) == "Change Tag")


def test_change_tag_updates_the_booking_and_returns_with_a_notice(cog):
    upsert_player(cog.svs_conn, 1, alliance_tag="LOL")
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    opened = fake_interaction()
    run(tag_button(mp.MySlotView(cog, DAY, 1)).callback(opened))
    modal = opened.response.modal
    assert isinstance(modal, mp.TagModal) and modal.name_input is None and modal.tag_input.default == "LOL"
    modal.tag_input._value = "SiR"
    submitted = fake_interaction()
    run(modal.on_submit(submitted))
    assert shown_text(submitted).startswith("Your alliance tag is now **SiR**.")
    assert shown_labels(submitted) == ["Change Time", "Cancel My Slot", "Change Tag"]
    assert cog.svs_conn.execute("SELECT alliance_tag FROM appointments WHERE fid = 1").fetchone() == ("SiR",)
    assert cog.refreshed == [DAY]


def test_change_tag_refuses_a_bad_tag_and_keeps_what_was_typed(cog):
    opened = fake_interaction()
    run(tag_button(mp.PickTimeView(cog, DAY, 1, ["14:15"], None, None, None)).callback(opened))
    modal = opened.response.modal
    modal.tag_input._value = "ab"
    submitted = fake_interaction()
    run(modal.on_submit(submitted))
    assert shown_text(submitted) == mp.TAG_INVALID and shown_labels(submitted) == ["Try again"]
    retry = fake_interaction()
    run(submitted.response.shown["view"].clicked(retry))
    assert retry.response.modal.tag_input.default == "ab"
