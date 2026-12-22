import asyncio
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_leaders as ml
import cogs.minister_post as mp
from cogs.minister_leaders import (
    LEADERS_ONLY,
    PANEL_CONTEXT,
    LeaderDay,
    LeadersPanel,
    application_line,
    distinct_tags,
    is_leader,
    ranked_applications,
)
from cogs.minister_menu import PANEL_REMOVED, SignupSettings
from cogs.minister_slots import apply_publish, publish_plan
from cogs.minister_signup import (
    scope_minister_tables,
    LTR_CLOSE,
    LTR_OPEN,
    book_slot,
    closed_days,
    day_number,
    ensure_signup_schema,
    get_application,
    get_player,
    get_setting,
    player_for_discord,
    save_application,
    set_day_number,
    set_fields,
    set_setting,
    upsert_player,
)
from v2_text import Click, pick, press, v2_button, v2_labels, v2_select, v2_text

GUILD = 1

DAY = "Research Day"
NOW = "2026-11-15T12:00:00+00:00"
LATER = "2026-11-15T13:00:00+00:00"
ADMIN_ID, LEADER_ID, MEMBER_ID, ROLE_ID = 1, 2, 3, 900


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


def _create_users(db):
    db.execute("""CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER,
        furnace_lv INTEGER, power INTEGER)""")


def appointment(conn, fid, appointment_type=DAY):
    row = conn.execute("SELECT time, alliance, alliance_tag, source FROM appointments WHERE fid = ? AND appointment_type = ?",
                       (fid, appointment_type)).fetchone()
    return row


def set_draft(conn, fid, time, appointment_type=DAY):
    conn.execute("UPDATE minister_applications SET draft_time = ? WHERE fid = ? AND appointment_type = ?",
                 (time, fid, appointment_type))
    conn.commit()


def set_flag(conn, fid, time, appointment_type=DAY):
    conn.execute("UPDATE minister_applications SET flagged_time = ? WHERE fid = ? AND appointment_type = ?",
                 (time, fid, appointment_type))
    conn.commit()


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    _create_svs(db)
    yield db
    db.close()


# --- Publish -----------------------------------------------------------------------------------


def test_publish_writes_drafts_and_leaves_others(conn, users):
    upsert_player(conn, 7, alliance_tag="SIR")
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    save_application(conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 8, DAY, "15:15", "LOL", 0, "button")
    set_draft(conn, 8, None)
    book_slot(conn, GUILD, 9, DAY, "16:15", "ABC", 4, "button")
    book_slot(conn, GUILD, 7, "Construction Day", "10:15", None, 0, "button")
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 1
    assert appointment(conn, 7) == ("14:15", 0, "SIR", "apply")
    assert appointment(conn, 8) is None
    assert appointment(conn, 9) == ("16:15", 4, "ABC", "button")
    assert appointment(conn, 7, "Construction Day") == ("10:15", 0, None, "button")


def test_publish_takes_alliance_from_users(conn):
    users = sqlite3.connect(":memory:")
    _create_users(users)
    users.execute("INSERT INTO users (fid, nickname, alliance) VALUES (7, 'Alice', '5')")
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(conn, 7, "14:15")
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 1
    assert appointment(conn, 7)[1] == 5
    users.close()


def test_publish_swaps_two_published_applicants(conn, users):
    for fid, time in ((7, "14:15"), (8, "15:15")):
        save_application(conn, GUILD, fid, DAY, 13, 20, {}, "button", NOW)
        book_slot(conn, GUILD, fid, DAY, time, None, 0, "apply")
    set_draft(conn, 7, "15:15")
    set_draft(conn, 8, "14:15")
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 2
    assert appointment(conn, 7)[0] == "15:15" and appointment(conn, 8)[0] == "14:15"


def test_publish_clears_flags_of_placed_players(conn, users):
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_flag(conn, 7, "18:15")
    set_draft(conn, 7, "14:15")
    apply_publish(conn, GUILD, DAY, users)
    assert get_application(conn, GUILD, 7, DAY)["flagged_time"] is None


def test_publish_skips_and_flags_a_draft_on_a_directly_booked_slot(conn, users):
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "14:15", None, 0, "button")
    plan = publish_plan(conn, GUILD, DAY)
    assert plan.placements == [] and plan.flagged == [(7, "14:15")]
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 0
    assert appointment(conn, 9)[0] == "14:15" and appointment(conn, 7) is None
    assert get_application(conn, GUILD, 7, DAY)["flagged_time"] == "14:15"


def test_publish_plan_counts_cleared_applicants(conn):
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    save_application(conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    book_slot(conn, GUILD, 8, DAY, "15:15", None, 0, "apply")
    set_draft(conn, 8, None)
    set_draft(conn, 7, "14:15")
    plan = publish_plan(conn, GUILD, DAY)
    assert plan.placements == [(7, "14:15")] and plan.cleared == [8]


# --- Tags and the applications list ------------------------------------------------------------


@pytest.fixture
def conn_with_SIR_and_SiR(conn):
    for fid, tag in ((7, "SiR"), (8, "SIR"), (9, "SIR"), (10, None)):
        upsert_player(conn, fid, alliance_tag=tag)
        save_application(conn, GUILD, fid, DAY, 13, 20, {}, "button", NOW)
    return conn


def test_tag_filter_is_case_sensitive(conn_with_SIR_and_SiR):
    assert distinct_tags(conn_with_SIR_and_SiR, GUILD) == ["SIR", "SiR"]
    assert distinct_tags(conn_with_SIR_and_SiR, GUILD, "Construction Day") == []


@pytest.fixture
def users():
    db = sqlite3.connect(":memory:")
    _create_users(db)
    yield db
    db.close()


def _apply(conn, fid, score, submitted_at=NOW, tag="SIR", extra=None):
    upsert_player(conn, fid, alliance_tag=tag)
    save_application(conn, GUILD, fid, DAY, 13, 20, {"Research speedups": score, **(extra or {})}, "button", submitted_at)


def test_applications_rank_by_value_then_submission(conn, users):
    _apply(conn, 7, 100, LATER)
    _apply(conn, 8, 300)
    _apply(conn, 9, 100, NOW)
    _apply(conn, 10, 50, tag="SiR")
    ranked = ranked_applications(conn, GUILD, users, DAY)
    assert [app["fid"] for app in ranked] == [8, 9, 7, 10]
    assert [app["fid"] for app in ranked_applications(conn, GUILD, users, DAY, "SiR")] == [10]


def test_applications_rank_by_follows_the_rank_by_field(conn, users):
    set_fields(conn, GUILD, DAY, [{"label": "Research speedups", "hint": "days", "rank_by": 0},
                           {"label": "Gems", "hint": "count", "rank_by": 1}])
    _apply(conn, 7, 900, extra={"Gems": 1})
    _apply(conn, 8, 1, extra={"Gems": 5})
    assert [app["fid"] for app in ranked_applications(conn, GUILD, users, DAY)] == [8, 7]


def test_application_line_shows_tag_name_window_values_stats_and_slot(conn, users):
    users.execute("INSERT INTO users (fid, nickname, alliance, furnace_lv, power) VALUES (7, 'Alice', '5', 30, 12345678)")
    _apply(conn, 7, 1500, extra={"Old field": 3})
    set_draft(conn, 7, "14:15")
    app = ranked_applications(conn, GUILD, users, DAY)[0]
    line = application_line(1, app, ml.get_fields(conn, GUILD, DAY))
    assert "[SIR]" in line and "Alice" in line and "13:00-20:00" in line
    assert "Research speedups 1,500" in line and "Old field" not in line
    assert "Level 30" in line and "Power 12,345,678" in line and "Draft 14:15" in line


def test_application_line_hides_missing_stats_and_placeholder_name(conn, users):
    users.execute("INSERT INTO users (fid, nickname, alliance, furnace_lv, power) VALUES (7, 'Player 7', '5', 0, NULL)")
    _apply(conn, 7, 10)
    book_slot(conn, GUILD, 7, DAY, "14:15", "SIR", 0, "apply")
    line = application_line(1, ranked_applications(conn, GUILD, users, DAY)[0], ml.get_fields(conn, GUILD, DAY))
    assert "Player 7" not in line and "Unknown" in line
    assert "Level" not in line and "Slot 14:15" in line


# --- Cog and views -----------------------------------------------------------------------------


def _make_dbs(tmp_path):
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as svs:
        _create_svs(svs)
    with closing(sqlite3.connect(tmp_path / "db" / "users.sqlite")) as db:
        _create_users(db)
        db.execute("INSERT INTO users (fid, nickname, alliance) VALUES (7, 'Alice', '5')")
        db.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "alliance.sqlite")) as db:
        db.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
        db.commit()


@pytest.fixture
def cog(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: date(2026, 11, 21))
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc))
    monkeypatch.setattr(ml.PermissionManager, "is_admin", staticmethod(lambda uid: (uid == ADMIN_ID, uid == ADMIN_ID)))
    logged = []

    async def log_change(guild_id, action_type, user, **details):
        logged.append((action_type, details))
    cogs = {"MinisterSchedule": SimpleNamespace(log_change=log_change)}
    bot = SimpleNamespace(get_cog=cogs.get)
    post = mp.MinisterPost(bot)
    leaders = ml.MinisterLeaders(bot)
    cogs.update(MinisterPost=post, MinisterLeaders=leaders)
    set_setting(leaders.svs_conn, GUILD, "mode", "apply")
    set_setting(leaders.svs_conn, GUILD, "leader_role", str(ROLE_ID))
    leaders.refreshed, leaders.logged = [], logged

    async def refresh(guild_id, appointment_type):
        leaders.refreshed.append(appointment_type)
        return True
    post.refresh_day_post = refresh
    yield leaders
    post.close_connections()


def run(coro):
    return asyncio.run(coro)


async def no_back(interaction):
    pass


def day_page(cog, back=None):
    return LeaderDay(cog, GUILD, DAY, back)


def shown_text(layout):
    return v2_text(layout).replace(LTR_OPEN, "").replace(LTR_CLOSE, "")


def test_is_leader_admin_role_and_member(cog):
    admin = SimpleNamespace(id=ADMIN_ID, roles=[])
    with_role = SimpleNamespace(id=LEADER_ID, roles=[SimpleNamespace(id=ROLE_ID)])
    without_role = SimpleNamespace(id=MEMBER_ID, roles=[SimpleNamespace(id=5)])
    assert is_leader(admin, cog.svs_conn, GUILD) and is_leader(with_role, cog.svs_conn, GUILD)
    assert not is_leader(without_role, cog.svs_conn, GUILD)
    set_setting(cog.svs_conn, GUILD, "leader_role", None)
    assert not is_leader(with_role, cog.svs_conn, GUILD)
    assert not is_leader(SimpleNamespace(id=MEMBER_ID), cog.svs_conn, GUILD)


def test_non_leader_refused(cog):
    member = press(LeadersPanel(cog, sheet=False), "Research Day", user_id=MEMBER_ID)
    assert member.view is None and LEADERS_ONLY in member.told[0]


def test_leader_role_allowed(cog):
    click = Click(user_id=LEADER_ID)
    click.user.roles = [SimpleNamespace(id=ROLE_ID)]
    assert run(LeadersPanel(cog, sheet=False).interaction_check(click))


def test_panel_entries_and_custom_ids(cog):
    text = v2_text(LeadersPanel(cog, sheet=False))
    names = ["Construction Day", "Research Day", "Troops Training Day", "Start New Cycle", "Sheet Settings"]
    assert [text.index(f"**{name}**") for name in names] == sorted(text.index(f"**{name}**") for name in names)
    panel = LeadersPanel(cog, sheet=True)
    ids = [item.custom_id for item in panel.walk_children() if isinstance(item, discord.ui.Button)]
    assert ids == [f"minister:leaders:{name}" for name in (
        *mp.DAY_CODES.values(), "newcycle", "sheetsettings", "sheetimport", "sheet")]
    assert panel.is_persistent()


def test_panel_day_button_opens_private_day_screen(cog):
    opened = press(LeadersPanel(cog, sheet=False), "Research Day")
    assert opened.calls == ["send"] and isinstance(opened.view, LeaderDay)
    assert "Back" not in opened.labels


def test_day_screen_entries_per_mode(cog):
    def entries():
        return [name for name in ("Applications", "Suggest Schedule", "Edit Slots", "Fill Day", "Publish", "Fields",
                                  "Sign-ups") if f"**{name}**" in v2_text(day_page(cog, no_back))]
    assert entries() == ["Applications", "Suggest Schedule", "Edit Slots", "Fill Day", "Publish", "Fields", "Sign-ups"]
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert entries() == ["Edit Slots", "Fill Day", "Fields", "Sign-ups"]
    set_setting(cog.svs_conn, GUILD, "mode", "off")
    assert entries() == ["Edit Slots", "Fill Day", "Fields"]


def pick_day(cog, value):
    return pick(day_page(cog), "When is this day?", value)


def date_options(layout):
    return v2_select(layout, "When is this day?").options


def test_day_picker_offers_every_prep_day_and_starts_unset(cog):
    options = date_options(day_page(cog))
    assert [option.label for option in options] == [
        "Not set", "Day 1 · Mon 16 Nov", "Day 2 · Tue 17 Nov", "Day 3 · Wed 18 Nov", "Day 4 · Thu 19 Nov",
        "Day 5 · Fri 20 Nov"]
    assert [option.label for option in options if option.default] == ["Not set"]


def test_day_picker_works_without_a_battle_date(cog, monkeypatch):
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    options = date_options(day_page(cog))
    assert [option.label for option in options] == ["Not set", "Day 1", "Day 2", "Day 3", "Day 4", "Day 5"]


def test_picking_a_day_saves_it_and_refreshes_the_post(cog):
    screen = pick_day(cog, "5")
    assert day_number(cog.svs_conn, GUILD, DAY) == 5 and cog.refreshed == [DAY]
    assert [o.label for o in date_options(screen.view) if o.default] == ["Day 5 · Fri 20 Nov"]
    assert "**Date:** Fri 20 Nov" in screen.text


def test_picking_not_set_clears_the_day(cog):
    set_day_number(cog.svs_conn, GUILD, DAY, 5)
    pick_day(cog, "0")
    assert day_number(cog.svs_conn, GUILD, DAY) is None and cog.refreshed == [DAY]


def test_moving_a_started_day_later_opens_sign_ups_again(cog, monkeypatch):
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc))
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    assert cog.day_state(GUILD, DAY).closed
    pick_day(cog, "5")
    assert not cog.day_state(GUILD, DAY).closed


def test_published_players_leave_the_draft_count(cog):
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:15")
    book_slot(cog.svs_conn, GUILD, 8, DAY, "14:15", None, 0, "apply")
    text = v2_text(day_page(cog))
    assert "**Assigned:** 1" in text and "**In the draft:** 0" in text


def test_day_screen_header_counts_and_flagged_players(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    for fid in (7, 8, 9):
        save_application(cog.svs_conn, GUILD, fid, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "15:15", None, 0, "apply")
    set_flag(cog.svs_conn, 7, "18:15")
    text = shown_text(day_page(cog))
    assert "**Mode:** Apply" in text and "Open until" in text
    assert "**Applied:** 3" in text and "**Assigned:** 1" in text and "**In the draft:** 1" in text
    assert "[SIR] Alice" in text and "18:15" in text


def test_close_and_reopen_toggle_closed_days_and_refresh_post(cog):
    closed = press(day_page(cog), "Sign-ups")
    assert closed_days(cog.svs_conn, GUILD) == [DAY] and cog.refreshed == [DAY]
    assert "Reopen" in closed.labels and "Closed by a leader" in closed.text
    closed.press("Sign-ups")
    assert closed_days(cog.svs_conn, GUILD) == [] and cog.refreshed == [DAY, DAY]


def test_publish_asks_first_then_places_refreshes_and_logs(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    asked = press(day_page(cog), "Publish")
    assert "1 player" in asked.text and appointment(cog.svs_conn, 7) is None
    done = asked.press("Publish")
    assert appointment(cog.svs_conn, 7)[0] == "14:15"
    assert cog.refreshed == [DAY] and cog.logged[0][0] == "publish"
    assert isinstance(done.view, LeaderDay) and "Published" in done.text


def test_publish_back_changes_nothing(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    back = press(day_page(cog), "Publish").press("Back")
    assert isinstance(back.view, LeaderDay) and appointment(cog.svs_conn, 7) is None


def test_applications_screen_pages_and_filters(cog):
    for fid in range(100, 112):
        _apply(cog.svs_conn, fid, fid, tag="SiR" if fid == 100 else "SIR")
    first = press(day_page(cog), "Applications")
    assert first.text.count("13:00-20:00") == 10 and "12 applications" in first.text
    tags = v2_select(first.view, "Show one alliance tag").options
    assert [o.label for o in tags] == ["All tags", "SIR", "SiR"]
    assert first.press("Next").text.count("13:00-20:00") == 2
    filtered = first.pick("Show one alliance tag", "SiR")
    assert filtered.text.count("13:00-20:00") == 1
    assert isinstance(filtered.press("Back").view, LeaderDay)


def test_fields_open_with_back_to_day(cog):
    fields = press(day_page(cog), "Fields")
    assert isinstance(fields.view, ml.FieldsPage) and isinstance(fields.press("Back").view, LeaderDay)


def test_every_leader_screen_refuses_non_leaders(cog):
    for page in (day_page(cog), ml.FieldsPage(cog, GUILD, DAY, no_back), ml.ApplicationsPage(cog, GUILD, DAY, no_back),
                 ml.LeaderDays(cog, GUILD, no_back), ml.EditSlots(cog, GUILD, DAY, no_back),
                 ml.DraftPage(cog, GUILD, DAY, no_back, []),
                 ml.LeaderConfirmPage(cog, "Sure?", "Text", "Yes", no_back, no_back)):
        assert not run(page.interaction_check(Click(user_id=MEMBER_ID)))


# --- Posting the panel -------------------------------------------------------------------------


class FakeMessage:
    def __init__(self, message_id):
        self.id = message_id


class FakePartial:
    def __init__(self, channel, message_id):
        self.channel, self.id = channel, message_id

    async def edit(self, **kwargs):
        if self.id not in self.channel.messages:
            raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Message")
        self.channel.messages[self.id] = kwargs

    async def delete(self):
        self.channel.messages.pop(self.id, None)


class FakeChannel:
    def __init__(self, channel_id):
        self.id, self.messages, self.next_id = channel_id, {}, channel_id * 100

    async def send(self, **kwargs):
        self.next_id += 1
        self.messages[self.next_id] = kwargs
        return FakeMessage(self.next_id)

    def get_partial_message(self, message_id):
        return FakePartial(self, message_id)


@pytest.fixture
def channels(cog):
    found = {55: FakeChannel(55), 66: FakeChannel(66)}
    post = cog.bot.get_cog("MinisterPost")

    async def find_channel(channel_id):
        return found.get(channel_id)
    post.find_channel = find_channel
    return found


def test_refresh_panel_posts_then_edits_then_reposts(cog, channels):
    post = cog.bot.get_cog("MinisterPost")
    assert not run(cog.refresh_panel(GUILD))
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    assert run(cog.refresh_panel(GUILD))
    first = post.reference(GUILD, PANEL_CONTEXT)
    assert first in channels[55].messages and isinstance(channels[55].messages[first]["view"], LeadersPanel)
    assert run(cog.refresh_panel(GUILD)) and post.reference(GUILD, PANEL_CONTEXT) == first
    channels[55].messages.clear()
    assert run(cog.refresh_panel(GUILD)) and post.reference(GUILD, PANEL_CONTEXT) != first


def test_refresh_panel_moves_to_a_new_channel(cog, channels):
    post = cog.bot.get_cog("MinisterPost")
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    run(cog.refresh_panel(GUILD))
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "66")
    assert cog.panel_missing(GUILD)
    assert run(cog.refresh_panel(GUILD))
    assert not channels[55].messages and post.reference(GUILD, PANEL_CONTEXT) in channels[66].messages
    assert not cog.panel_missing(GUILD)


def test_refresh_panel_keeps_the_old_panel_when_the_new_channel_refuses(cog, channels):
    post = cog.bot.get_cog("MinisterPost")
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    run(cog.refresh_panel(GUILD))
    first = post.reference(GUILD, PANEL_CONTEXT)

    async def refused(**kwargs):
        raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")
    channels[66].send = refused
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "66")
    assert run(cog.refresh_panel(GUILD)) is False
    assert first in channels[55].messages and post.reference(GUILD, PANEL_CONTEXT) == first


def test_cycle_tick_posts_the_panel_again_after_it_was_deleted(cog, channels):
    post = cog.bot.get_cog("MinisterPost")
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    run(cog.refresh_panel(GUILD))
    first = post.reference(GUILD, PANEL_CONTEXT)
    channels[55].messages.clear()
    run(cog.on_raw_message_delete(SimpleNamespace(message_id=first)))
    assert cog.panel_missing(GUILD)
    run(cog.cycle_tick(datetime(2026, 11, 15, 12, tzinfo=timezone.utc)))
    assert post.reference(GUILD, PANEL_CONTEXT) in channels[55].messages and post.reference(GUILD, PANEL_CONTEXT) != first


def test_refresh_panel_never_raises(cog, channels):
    async def broken(channel_id):
        raise RuntimeError("boom")
    cog.bot.get_cog("MinisterPost").find_channel = broken
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    assert run(cog.refresh_panel(GUILD)) is False


@pytest.fixture
def signups(cog, channels):
    guild = SimpleNamespace(id=GUILD, get_role=lambda role_id: None,
                            get_channel=lambda channel_id: discord.Object(channel_id) if channel_id else None)
    cog.bot.get_guild = lambda guild_id: guild
    menu = SimpleNamespace(svs_conn=cog.svs_conn, bot=cog.bot, show_settings_menu=no_back)
    return lambda: SignupSettings(menu, GUILD)


def pick_leaders_channel(page, *channel_ids):
    picker = next(item for item in page.walk_children() if isinstance(item, discord.ui.ChannelSelect))
    picker._values = [SimpleNamespace(id=channel_id) for channel_id in channel_ids]
    click = Click(*map(str, channel_ids))
    run(picker.callback(click))
    return click


def test_panel_posted_when_leaders_channel_saved(cog, channels, signups):
    pick_leaders_channel(signups(), 55)
    assert get_setting(cog.svs_conn, GUILD, "leaders_channel") == "55"
    assert cog.bot.get_cog("MinisterPost").reference(GUILD, PANEL_CONTEXT) in channels[55].messages


def test_leaders_channel_without_permission_shows_a_notice(channels, signups):
    async def refused(**kwargs):
        raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")
    channels[66].send = refused
    assert f"{ml.theme.warnIcon} The bot can't post in <#66>." in pick_leaders_channel(signups(), 66).text


# --- Fix round 1 -------------------------------------------------------------------------------


def test_reopen_is_disabled_once_the_close_time_has_passed(cog, monkeypatch):
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc))
    page = day_page(cog)
    assert v2_button(page, "Sign-ups").disabled and "close time has passed" in v2_text(page)


def test_reopen_stays_enabled_before_the_close_time(cog):
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    assert not v2_button(day_page(cog), "Sign-ups").disabled


def _confirm_text(cog):
    return press(day_page(cog), "Publish").text


def test_publish_confirm_grammar_singular(cog):
    for fid, time in ((7, "13:15"), (8, "14:15")):
        save_application(cog.svs_conn, GUILD, fid, DAY, 13, 20, {}, "button", NOW)
        book_slot(cog.svs_conn, GUILD, fid, DAY, time, None, 0, "apply")
    set_draft(cog.svs_conn, 7, None)
    set_draft(cog.svs_conn, 8, "15:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    text = _confirm_text(cog)
    assert "1 applicant without a draft slot loses" in text
    assert "1 player has a draft slot" in text


def test_publish_confirm_grammar_plural(cog):
    for fid, time in ((6, "12:15"), (7, "13:15"), (8, "14:15"), (10, "16:15")):
        save_application(cog.svs_conn, GUILD, fid, DAY, 12, 20, {}, "button", NOW)
        book_slot(cog.svs_conn, GUILD, fid, DAY, time, None, 0, "apply")
    set_draft(cog.svs_conn, 6, None)
    set_draft(cog.svs_conn, 7, None)
    set_draft(cog.svs_conn, 8, "15:15")
    set_draft(cog.svs_conn, 10, "17:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    book_slot(cog.svs_conn, GUILD, 11, DAY, "17:15", None, 0, "leader")
    text = _confirm_text(cog)
    assert "2 applicants without a draft slot lose" in text
    assert "2 players have draft slots" in text


def test_flagged_line_says_lost_their_slot_without_a_reason(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_flag(cog.svs_conn, 7, "18:15")
    text = v2_text(day_page(cog))
    assert "lost their slot" in text and "hours" not in text


def test_the_menu_panel_shows_each_day_and_opens_it_with_back(cog):
    set_day_number(cog.svs_conn, GUILD, DAY, 5)
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    days = ml.LeaderDays(cog, GUILD, no_back)
    assert "Fri 20 Nov · 1 booked · 0 applied · sign-ups open" in v2_text(days)
    assert isinstance(press(days, DAY).press("Back").view, ml.LeaderDays)


def test_applications_list_every_tag(cog):
    for fid in range(100, 130):
        _apply(cog.svs_conn, fid, 1, tag=f"T{fid - 100:02d}")
    page = ml.ApplicationsPage(cog, GUILD, DAY, no_back)
    first = {o.label for o in v2_select(page, "Show one alliance tag").options}
    assert len(first) <= 25 and "T00" in first
    last = ml.ApplicationsPage(cog, GUILD, DAY, no_back, tag_page=1)
    assert "T29" in {o.label for o in v2_select(last, "Show one alliance tag").options}


def test_fit_lines_cuts_whole_lines():
    lines = ["x" * 100] * 50
    text = ml.fit_lines(lines, 1000)
    assert len(text) <= 1000 and all(line == "x" * 100 for line in text.split("\n"))


# --- Suggest Schedule --------------------------------------------------------------------------


def test_suggest_fills_the_draft_and_shows_it_privately(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 14, {"Research speedups": 9}, "button", NOW)
    save_application(cog.svs_conn, GUILD, 8, DAY, 2, 3, {"Research speedups": 1}, "button", NOW)
    for time in ("02:15", "02:45"):
        book_slot(cog.svs_conn, GUILD, 50 + int(time[3]), DAY, time, None, 0, "leader")
    suggested = press(day_page(cog), "Suggest Schedule")
    text = shown_text(suggested.view)
    assert "`13:15` [SIR] Alice" in text and "Didn't fit" in text
    assert suggested.labels == ["Back"]
    assert get_application_draft(cog, 7) == "13:15" and appointment(cog.svs_conn, 7) is None


def get_application_draft(cog, fid):
    return cog.svs_conn.execute("SELECT draft_time FROM minister_applications WHERE fid = ?", (fid,)).fetchone()[0]


# --- Edit Slots --------------------------------------------------------------------------------


SIX_HOURS = "Pick six hours of the day"


def edit_page(cog, **kwargs):
    return ml.EditSlots(cog, GUILD, DAY, no_back, **kwargs)


def choose(click, time, block="2"):
    """Picks a slot on the page that Move and Swap open."""
    return click.pick(SIX_HOURS, block).pick("Pick a slot", time)


def test_edit_slots_picks_block_then_slot(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", "ABC", 0, "leader")
    page = edit_page(cog)
    assert "Move Discord Link" in v2_labels(page) and "Move" not in v2_labels(page)
    block = pick(page, SIX_HOURS, "2")
    assert any("14:15" in option.label and "ABC" in option.label
               for option in v2_select(block.view, "Pick a slot to change").options)
    picked = block.pick("Pick a slot to change", "14:15")
    assert {"Move", "Swap", "Remove"} <= set(picked.labels) and "Lock" not in picked.labels


def test_edit_slots_move_booking_logs_and_refreshes(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    done = choose(press(edit_page(cog, block=2, time="14:15"), "Move"), "14:45")
    assert appointment(cog.svs_conn, 9)[0] == "14:45"
    assert cog.logged[-1][0] == "reschedule" and cog.refreshed == [DAY]
    assert isinstance(done.view, ml.EditSlots) and "to 14:45" in done.text


def test_edit_slots_swap_draft_with_booking(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    choose(press(edit_page(cog, block=2, time="13:15"), "Swap"), "14:15")
    assert get_application_draft(cog, 7) == "14:15" and appointment(cog.svs_conn, 9)[0] == "13:15"


def test_edit_slots_warns_when_a_move_leaves_the_players_hours(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 15, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    inside = choose(press(edit_page(cog, block=2, time="13:15"), "Move"), "14:45")
    assert "outside their hours" not in inside.text
    outside = choose(press(edit_page(cog, block=2, time="14:45"), "Move"), "16:45")
    assert get_application_draft(cog, 7) == "16:45"
    assert "online 13:00 to 15:00 UTC, so 16:45 is outside their hours" in outside.text


def test_edit_slots_remove_and_lock_applicant_draft(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    locked = press(edit_page(cog, block=2, time="13:15"), "Lock")
    assert "Unlock" in locked.labels
    locked.press("Remove")
    assert get_application_draft(cog, 7) is None and cog.logged == []


def test_edit_slots_remove_booking_logs(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    press(edit_page(cog, block=2, time="14:15"), "Remove")
    assert appointment(cog.svs_conn, 9) is None and cog.logged[-1][0] == "remove"


def submit_add(cog, player_id, name="", tag="", time="14:15"):
    return press(edit_page(cog, block=2, time=time), "Add Player").submit(player_id, name, tag)


def test_add_player_by_id_stores_name_and_tag_without_users(cog):
    added = submit_add(cog, "4242", "Outsider", "[ABC]")
    assert appointment(cog.svs_conn, 4242) == ("14:15", 0, "ABC", "leader")
    player = get_player(cog.svs_conn, 4242)
    assert player["nickname"] == "Outsider" and player["alliance_tag"] == "ABC"
    assert cog.users_conn.execute("SELECT COUNT(*) FROM users WHERE fid = 4242").fetchone()[0] == 0
    assert isinstance(added.view, ml.EditSlots) and cog.logged[-1][0] == "add"
    from cogs.minister_signup import may_sign_up
    assert may_sign_up(cog.svs_conn, cog.users_conn, 4242)


def test_add_player_unknown_id_needs_a_name(cog):
    assert "in-game name" in submit_add(cog, "4242", tag="ABC").told[0]
    assert appointment(cog.svs_conn, 4242) is None


def test_add_player_uses_the_stored_tag_and_refuses_a_bad_one(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    assert "3 letters or digits" in submit_add(cog, "7", tag="ab").told[0]
    assert appointment(cog.svs_conn, 7) is None
    submit_add(cog, "7")
    assert appointment(cog.svs_conn, 7)[2] == "SIR"


NEW_ACCOUNT = 1234567890123456789


def submit_link(cog, player_id, discord_id):
    return press(edit_page(cog), "Move Discord Link").submit(player_id, SimpleNamespace(id=discord_id))


def test_move_discord_link(cog):
    upsert_player(cog.svs_conn, 7, discord_id=1)
    assert "now linked" in submit_link(cog, "7", NEW_ACCOUNT).text
    assert player_for_discord(cog.svs_conn, NEW_ACCOUNT) == 7 and cog.logged[-1][0] == "discord_link"
    assert cog.users_conn.execute("SELECT discord_id FROM users WHERE fid = 7").fetchone()[0] == NEW_ACCOUNT


def test_move_discord_link_needs_a_player_id(cog):
    assert "as a number" in submit_link(cog, "abc", NEW_ACCOUNT).told[0]
    assert player_for_discord(cog.svs_conn, NEW_ACCOUNT) is None


def test_move_discord_link_says_when_it_took_the_account_from_another_player(cog):
    upsert_player(cog.svs_conn, 8, discord_id=NEW_ACCOUNT)
    assert "linked to player 8 before" in submit_link(cog, "7", NEW_ACCOUNT).text
    assert '"previous_fid": 8' in cog.logged[-1][1]["additional_data"]


# --- Fix round 2 -------------------------------------------------------------------------------


def test_reopen_click_rechecks_the_close_time(cog, monkeypatch):
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    page = day_page(cog)
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc))
    clicked = press(page, "Sign-ups")
    assert closed_days(cog.svs_conn, GUILD) == [DAY] and cog.refreshed == []
    assert "stay closed" in clicked.text


def test_publish_reports_the_count_it_actually_placed(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    asked = press(day_page(cog), "Publish")
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:45")
    done = asked.press("Publish")
    assert '"placed": 2' in cog.logged[-1][1]["additional_data"] and "2 players" in done.text


def test_suggest_lists_a_locked_player_whose_time_was_taken_only_under_didnt_fit(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    cog.svs_conn.execute("UPDATE minister_applications SET locked = 1 WHERE fid = 7")
    cog.svs_conn.commit()
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    draft_part, didnt_fit_part = press(day_page(cog), "Suggest Schedule").text.split("Didn't fit")
    assert "14:15" not in draft_part and "Alice" in didnt_fit_part


def test_edit_slots_buttons_for_a_draft_slot(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    assert v2_labels(edit_page(cog, block=2, time="13:15")) == [
        "Move", "Swap", "Lock", "Remove", "Back", "Move Discord Link"]


def test_lock_rechecks_the_slot(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    page = edit_page(cog, block=2, time="13:15")
    set_draft(cog.svs_conn, 7, "13:45")
    assert "changed in the meantime" in press(page, "Lock").text
    assert cog.svs_conn.execute("SELECT locked FROM minister_applications WHERE fid = 7").fetchone()[0] == 0


def test_move_onto_a_published_applicant_is_refused_on_screen(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    book_slot(cog.svs_conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:45", None, 0, "leader")
    block = press(edit_page(cog, block=2, time="14:45"), "Move").pick(SIX_HOURS, "2")
    times = [option.value for option in v2_select(block.view, "Pick a slot").options]
    assert "14:15" not in times
    cog.svs_conn.execute("UPDATE appointments SET time = ? WHERE fid = 7", (times[0],))
    cog.svs_conn.commit()
    assert "changed in the meantime" in block.pick("Pick a slot", times[0]).text
    assert appointment(cog.svs_conn, 9)[0] == "14:45"


def test_swap_published_applicant_with_booking_shows_both_on_the_post(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    book_slot(cog.svs_conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(cog.svs_conn, 7, "14:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:45", "ABC", 0, "leader")
    choose(press(edit_page(cog, block=2, time="14:15"), "Swap"), "14:45")
    rows = cog.svs_conn.execute("SELECT time, COUNT(*) FROM appointments WHERE appointment_type = ? GROUP BY time",
                                (DAY,)).fetchall()
    assert sorted(rows) == [("14:15", 1), ("14:45", 1)]
    booked = cog.post().booked_slots(GUILD, DAY)
    assert booked["14:45"][1] == "Alice" and booked["14:15"][0] == "ABC"
    assert sorted(entry[0] for entry in cog.logged) == ["reschedule", "reschedule"]
    assert cog.refreshed == [DAY]


# --- Final review fixes ------------------------------------------------------------------------


def test_publish_refuses_once_the_mode_is_no_longer_apply(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    asked = press(day_page(cog), "Publish")
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert ml.PUBLISH_NEEDS_APPLY in asked.press("Publish").text
    assert appointment(cog.svs_conn, 7) is None


def test_suggest_asks_first_when_unlocked_drafts_would_be_replaced(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 14, {"Research speedups": 9}, "button", NOW)
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 14, {"Research speedups": 1}, "button", NOW)
    set_draft(cog.svs_conn, 8, "13:45")
    asked = press(day_page(cog), "Suggest Schedule")
    assert "This replaces 1 draft slot that isn't locked" in asked.text and get_application_draft(cog, 7) is None
    assert isinstance(asked.press("Back").view, LeaderDay) and get_application_draft(cog, 8) == "13:45"
    assert isinstance(asked.press("Suggest").view, ml.DraftPage) and get_application_draft(cog, 7) == "13:15"


def test_add_player_moving_a_booked_player_names_the_old_time(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    book_slot(cog.svs_conn, GUILD, 7, DAY, "13:15", "SIR", 0, "leader")
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert "moved from 13:15 to 14:15" in submit_add(cog, "7").text
    assert appointment(cog.svs_conn, 7)[0] == "14:15"


def test_refused_panel_warns_once_until_it_can_be_posted(cog, channels, caplog):
    async def refused(**kwargs):
        raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")
    send = channels[55].send
    channels[55].send = refused
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    with caplog.at_level("INFO", logger="bot"):
        for _ in range(3):
            assert run(cog.refresh_panel(GUILD)) is False
        channels[55].send = send
        assert run(cog.refresh_panel(GUILD))
    panel_logs = [record.levelname for record in caplog.records if "leaders' panel" in record.getMessage()]
    assert panel_logs == ["WARNING", "INFO"]


def test_clearing_the_leaders_channel_removes_the_panel(cog, channels, signups):
    post = cog.bot.get_cog("MinisterPost")
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    run(cog.refresh_panel(GUILD))
    assert channels[55].messages
    assert PANEL_REMOVED in pick_leaders_channel(signups()).text and not channels[55].messages
    assert get_setting(cog.svs_conn, GUILD, "leaders_channel") is None
    assert post.reference(GUILD, PANEL_CONTEXT) is None and post.reference(GUILD, ml.PANEL_CHANNEL_CONTEXT) is None
    assert not cog.panel_missing(GUILD)


def test_publish_posts_the_placed_schedule_to_the_minister_log_channel(cog, monkeypatch):
    sent = []

    async def send(view, **_):
        sent.append(v2_text(view))
    cog.svs_conn.execute("INSERT OR REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', 55)", (GUILD,))
    cog.svs_conn.commit()
    cog.bot.get_channel = lambda channel_id: SimpleNamespace(send=send)

    async def avatar(fid):
        return "https://example.invalid/avatar.png"
    monkeypatch.setattr(mp, "log_avatar_url", avatar)
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    press(day_page(cog), "Publish").press("Publish")
    assert len(sent) == 1 and f"Schedule published for {DAY}" in sent[0]
    assert "`14:15` " in sent[0] and "(7)" in sent[0]


# --- Fill Day ----------------------------------------------------------------------------------


def submit_fill(cog, text):
    return press(day_page(cog), "Fill Day").submit(text)


def test_fill_day_on_an_empty_day_places_players_logs_and_refreshes(cog):
    first, second = cog.post().day_slots(GUILD)[:2]
    upsert_player(cog.svs_conn, 8, nickname="Bob", alliance_tag="ABC")
    filled = submit_fill(cog, "7\n8")
    assert appointment(cog.svs_conn, 7)[0] == first and appointment(cog.svs_conn, 8)[0] == second
    assert [action for action, _ in cog.logged] == ["add", "add"] and cog.refreshed == [DAY]
    assert isinstance(filled.view, LeaderDay) and f"Filled {DAY} with 2 players." in filled.text


def test_fill_day_asks_first_when_the_day_has_players(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    asked = submit_fill(cog, "7")
    assert "1 player on the day now loses their slot" in asked.text
    assert appointment(cog.svs_conn, 9)[0] == "14:15" and appointment(cog.svs_conn, 7) is None
    filled = asked.press("Fill Day")
    assert appointment(cog.svs_conn, 9) is None
    assert appointment(cog.svs_conn, 7)[0] == cog.post().day_slots(GUILD)[0]
    assert sorted(action for action, _ in cog.logged) == ["add", "remove"]
    assert isinstance(filled.view, LeaderDay) and "lost their slot" in filled.text


def test_fill_day_back_changes_nothing(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    assert isinstance(submit_fill(cog, "7").press("Back").view, LeaderDay)
    assert appointment(cog.svs_conn, 9)[0] == "14:15"


def test_fill_day_problems_keep_the_list_for_try_again(cog):
    problems = submit_fill(cog, "7\nabc")
    assert "`abc` isn't a player ID." in problems.text
    assert appointment(cog.svs_conn, 7) is None and cog.logged == []
    assert problems.press("Try Again").modal.labels[0].component.default == "7\nabc"
    assert isinstance(problems.press("Back").view, LeaderDay)


def test_fill_day_warns_about_players_outside_their_hours(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 15, {}, "button", NOW)
    first = cog.post().day_slots(GUILD)[0]
    assert f"so {first} is outside their hours" in submit_fill(cog, "7").text
