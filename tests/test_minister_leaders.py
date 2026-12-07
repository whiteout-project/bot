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
    LeaderDayView,
    LeadersPanelView,
    application_line,
    distinct_tags,
    is_leader,
    ranked_applications,
)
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


class FakeResponse:
    def __init__(self):
        self.shown, self.sent, self.modal, self.deferred = None, None, None, False

    def is_done(self):
        return self.shown is not None or self.sent is not None or self.deferred

    async def edit_message(self, **kwargs):
        self.shown = kwargs

    async def send_message(self, **kwargs):
        self.sent = kwargs

    async def send_modal(self, modal):
        self.modal = modal

    async def defer(self, **kwargs):
        self.deferred = True


class FakeFollowup:
    def __init__(self):
        self.sent = None

    async def send(self, **kwargs):
        self.sent = kwargs


NO_SUCH_ACCOUNT = 999999999999999999


async def fetch_user(discord_id):
    if discord_id == NO_SUCH_ACCOUNT:
        raise discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown User")
    return SimpleNamespace(id=discord_id)


class FakeInteraction:
    def __init__(self, user_id=ADMIN_ID, roles=(), private=True):
        self.user = SimpleNamespace(id=user_id, display_name="Tester", roles=[SimpleNamespace(id=r) for r in roles])
        self.message = SimpleNamespace(flags=SimpleNamespace(ephemeral=private))
        self.response, self.followup = FakeResponse(), FakeFollowup()
        self.edited, self.deleted = None, False
        self.guild, self.client = SimpleNamespace(id=GUILD, get_member=lambda discord_id: None), SimpleNamespace(fetch_user=fetch_user)

    async def edit_original_response(self, **kwargs):
        self.edited = kwargs

    async def delete_original_response(self):
        self.deleted = True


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


def build(factory):
    async def make():
        return factory()
    return run(make())


def labels_of(view):
    return [item.label for item in view.children if getattr(item, "label", None)]


def button(view, label):
    return next(item for item in view.children if getattr(item, "label", None) == label)


def shown(interaction):
    return interaction.response.shown or interaction.response.sent


def test_is_leader_admin_role_and_member(cog):
    admin = SimpleNamespace(id=ADMIN_ID, roles=[])
    with_role = SimpleNamespace(id=LEADER_ID, roles=[SimpleNamespace(id=ROLE_ID)])
    without_role = SimpleNamespace(id=MEMBER_ID, roles=[SimpleNamespace(id=5)])
    assert is_leader(admin, cog.svs_conn, GUILD) and is_leader(with_role, cog.svs_conn, GUILD)
    assert not is_leader(without_role, cog.svs_conn, GUILD)
    set_setting(cog.svs_conn, GUILD, "leader_role", None)
    assert not is_leader(with_role, cog.svs_conn, GUILD)
    assert not is_leader(SimpleNamespace(id=MEMBER_ID), cog.svs_conn, GUILD)


@pytest.fixture
def panel(cog):
    return build(lambda: LeadersPanelView(cog, sheet=False))


def test_non_leader_refused(panel):
    interaction = FakeInteraction(MEMBER_ID, roles=[5], private=False)
    assert not run(panel.interaction_check(interaction))
    reply = interaction.response.sent
    assert reply["ephemeral"] and LEADERS_ONLY in reply["embed"].description


def test_leader_role_allowed(panel):
    assert run(panel.interaction_check(FakeInteraction(LEADER_ID, roles=[ROLE_ID])))


def test_panel_layout_and_custom_ids(cog):
    view = build(lambda: LeadersPanelView(cog, sheet=False))
    assert labels_of(view) == ["Construction Day", "Research Day", "Troops Training Day", "Start New Cycle",
                               "Sheet Settings"]
    assert all(item.custom_id.startswith("minister:leaders:") for item in view.children)
    assert not button(view, "Start New Cycle").disabled
    with_sheet = build(lambda: LeadersPanelView(cog, sheet=True))
    assert labels_of(with_sheet)[-2:] == ["Import Now", "Sheet Problems"]
    assert not button(with_sheet, "Sheet Problems").disabled
    assert [item.row for item in with_sheet.children] == [0, 0, 0, 1, 1, 1, 1]
    assert len({item.custom_id for item in with_sheet.children}) == 7


def test_panel_day_button_opens_private_day_screen(cog, panel):
    interaction = FakeInteraction(LEADER_ID, roles=[ROLE_ID], private=False)
    run(button(panel, "Research Day").callback(interaction))
    reply = interaction.response.sent
    assert reply["ephemeral"] and isinstance(reply["view"], LeaderDayView)
    assert "Back" not in labels_of(reply["view"])


def test_day_screen_buttons_per_mode(cog):
    async def back(interaction):
        pass
    apply_view = build(lambda: LeaderDayView(cog, GUILD, DAY, back))
    assert labels_of(apply_view) == ["Applications", "Suggest Schedule", "Edit Slots", "Fill Day", "Publish",
                                     "Fields", "Close Sign-ups", "Back"]
    assert [item.row for item in apply_view.children] == [0, 1, 1, 1, 1, 2, 2, 2, 2]
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert labels_of(build(lambda: LeaderDayView(cog, GUILD, DAY, back))) == ["Edit Slots", "Fill Day", "Close Sign-ups",
                                                                       "Fields", "Back"]
    set_setting(cog.svs_conn, GUILD, "mode", "off")
    assert labels_of(build(lambda: LeaderDayView(cog, GUILD, DAY, None))) == ["Edit Slots", "Fill Day", "Fields"]


def test_private_day_screen_without_back_keeps_rows_even(cog):
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    assert [item.row for item in view.children] == [0, 1, 1, 1, 1, 2, 2, 2]


def day_select(view):
    return next(item for item in view.children if isinstance(item, discord.ui.Select))


def pick_day(cog, value):
    select = day_select(build(lambda: LeaderDayView(cog, GUILD, DAY, None)))
    select._values = [value]
    interaction = FakeInteraction()
    run(select.callback(interaction))
    return interaction.response.shown


def test_day_picker_offers_every_prep_day_and_starts_unset(cog):
    options = day_select(build(lambda: LeaderDayView(cog, GUILD, DAY, None))).options
    assert [option.label for option in options] == [
        "Not set", "Day 1 · Mon 16 Nov", "Day 2 · Tue 17 Nov", "Day 3 · Wed 18 Nov", "Day 4 · Thu 19 Nov",
        "Day 5 · Fri 20 Nov"]
    assert [option.label for option in options if option.default] == ["Not set"]


def test_day_picker_works_without_a_battle_date(cog, monkeypatch):
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    options = day_select(build(lambda: LeaderDayView(cog, GUILD, DAY, None))).options
    assert [option.label for option in options] == ["Not set", "Day 1", "Day 2", "Day 3", "Day 4", "Day 5"]


def test_picking_a_day_saves_it_and_refreshes_the_post(cog):
    screen = pick_day(cog, "5")
    assert day_number(cog.svs_conn, GUILD, DAY) == 5 and cog.refreshed == [DAY]
    assert [o.label for o in day_select(screen["view"]).options if o.default] == ["Day 5 · Fri 20 Nov"]
    assert "Fri 20 Nov" in screen["embed"].description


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


def test_day_screen_rows_stay_balanced():
    sizes = {n: [len(row) for row in ml.balanced_rows(list("abcdefgh")[:n], 3)] for n in range(1, 9)}
    assert sizes == {1: [1], 2: [2], 3: [3], 4: [2, 2], 5: [3, 2], 6: [3, 3], 7: [3, 2, 2], 8: [3, 3, 2]}
    assert [len(row) for row in ml.balanced_rows(list("abcdefg"))] == [4, 3]
    assert ml.balanced_rows([]) == []


def test_published_players_leave_the_draft_count(cog):
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:15")
    book_slot(cog.svs_conn, GUILD, 8, DAY, "14:15", None, 0, "apply")
    text = build(lambda: LeaderDayView(cog, GUILD, DAY, None)).build_embed().description
    assert "**Assigned:** 1" in text and "**In the draft:** 0" in text


def test_day_screen_header_counts_and_flagged_players(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    for fid in (7, 8, 9):
        save_application(cog.svs_conn, GUILD, fid, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "15:15", None, 0, "apply")
    set_flag(cog.svs_conn, 7, "18:15")
    text = build(lambda: LeaderDayView(cog, GUILD, DAY, None)).build_embed().description.replace(LTR_OPEN, "").replace(LTR_CLOSE, "")
    assert "Apply" in text and "open" in text
    assert "**Applied:** 3" in text and "**Assigned:** 1" in text and "**In the draft:** 1" in text
    assert "[SIR] Alice" in text and "18:15" in text


def test_close_and_reopen_toggle_closed_days_and_refresh_post(cog):
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    interaction = FakeInteraction()
    run(button(view, "Close Sign-ups").callback(interaction))
    assert closed_days(cog.svs_conn, GUILD) == [DAY] and cog.refreshed == [DAY]
    reopened = interaction.response.shown["view"]
    assert "Reopen Sign-ups" in labels_of(reopened) and "closed" in interaction.response.shown["embed"].description
    run(button(reopened, "Reopen Sign-ups").callback(FakeInteraction()))
    assert closed_days(cog.svs_conn, GUILD) == [] and cog.refreshed == [DAY, DAY]


def test_publish_asks_first_then_places_refreshes_and_logs(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    parent = FakeInteraction()
    run(button(view, "Publish").callback(parent))
    confirm = parent.followup.sent
    assert parent.response.deferred and confirm["ephemeral"] and "1 player" in confirm["embed"].description
    assert appointment(cog.svs_conn, 7) is None
    clicked = FakeInteraction()
    run(button(confirm["view"], "Publish").callback(clicked))
    assert appointment(cog.svs_conn, 7)[0] == "14:15" and clicked.deleted
    assert cog.refreshed == [DAY] and cog.logged[0][0] == "publish"
    assert isinstance(parent.edited["view"], LeaderDayView) and "Published" in parent.edited["embed"].description


def test_publish_cancel_just_dismisses(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    parent = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Publish").callback(parent))
    clicked = FakeInteraction()
    run(button(parent.followup.sent["view"], "Cancel").callback(clicked))
    assert clicked.deleted and parent.edited is None and appointment(cog.svs_conn, 7) is None


def test_applications_screen_pages_and_filters(cog):
    for fid in range(100, 112):
        _apply(cog.svs_conn, fid, fid, tag="SiR" if fid == 100 else "SIR")
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    interaction = FakeInteraction()
    run(button(view, "Applications").callback(interaction))
    screen = interaction.response.shown
    first = screen["view"]
    assert screen["embed"].description.count("13:00-20:00") == 10
    assert "page 1 of 2" in screen["embed"].description
    assert button(first, "Previous").disabled and not button(first, "Next").disabled
    select = next(item for item in first.children if isinstance(item, discord.ui.Select))
    assert [o.label for o in select.options] == ["All", "SIR", "SiR"]
    nxt = FakeInteraction()
    run(button(first, "Next").callback(nxt))
    assert nxt.response.shown["embed"].description.count("13:00-20:00") == 2
    select._values = ["SiR"]
    filtered = FakeInteraction()
    run(select.callback(filtered))
    assert filtered.response.shown["embed"].description.count("13:00-20:00") == 1
    back = FakeInteraction()
    run(button(filtered.response.shown["view"], "Back").callback(back))
    assert isinstance(back.response.shown["view"], LeaderDayView)


def test_fields_button_opens_fields_with_back_to_day(cog):
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    interaction = FakeInteraction()
    run(button(view, "Fields").callback(interaction))
    fields = interaction.response.shown["view"]
    assert isinstance(fields, ml.FieldsView)
    back = FakeInteraction()
    run(button(fields, "Back").callback(back))
    assert isinstance(back.response.shown["view"], LeaderDayView)


def test_every_leader_screen_refuses_non_leaders(cog):
    async def back(interaction):
        pass
    screens = [lambda: LeaderDayView(cog, GUILD, DAY, back), lambda: ml.FieldsView(cog, GUILD, DAY, back),
               lambda: ml.ApplicationsView(cog, GUILD, DAY, back), lambda: ml.LeaderDaysView(cog, GUILD, back)]
    for factory in screens:
        assert not run(build(factory).interaction_check(FakeInteraction(MEMBER_ID)))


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
    assert first in channels[55].messages and isinstance(channels[55].messages[first]["view"], LeadersPanelView)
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


def test_panel_posted_when_leaders_channel_saved(cog, channels):
    from cogs.minister_menu import LeadersChannelSelect
    shown_settings = []

    async def show_signup_settings(interaction, notice=None):
        shown_settings.append(notice)
    menu = SimpleNamespace(svs_conn=cog.svs_conn, bot=cog.bot, show_signup_settings=show_signup_settings)
    select = build(LeadersChannelSelect)
    select._view = SimpleNamespace(cog=menu)
    select._values = [SimpleNamespace(id=55)]
    run(select.callback(FakeInteraction()))
    assert shown_settings == [None] and get_setting(cog.svs_conn, GUILD, "leaders_channel") == "55"
    assert cog.bot.get_cog("MinisterPost").reference(GUILD, PANEL_CONTEXT) in channels[55].messages


def test_leaders_channel_without_permission_shows_a_notice(cog, channels):
    from cogs.minister_menu import LeadersChannelSelect
    shown_settings = []

    async def show_signup_settings(interaction, notice=None):
        shown_settings.append(notice)

    async def refused(**kwargs):
        raise discord.Forbidden(SimpleNamespace(status=403, reason="Forbidden"), "Missing Permissions")
    channels[66].send = refused
    menu = SimpleNamespace(svs_conn=cog.svs_conn, bot=cog.bot, show_signup_settings=show_signup_settings)
    select = build(LeadersChannelSelect)
    select._view = SimpleNamespace(cog=menu)
    select._values = [SimpleNamespace(id=66)]
    interaction = FakeInteraction()
    run(select.callback(interaction))
    assert interaction.response.deferred
    assert shown_settings == [f"{ml.theme.warnIcon} The bot can't post in <#66>. "
                              "Give it Send Messages and Embed Links there."]


def test_minister_menu_has_leaders_panel_button_in_balanced_rows():
    from cogs.minister_menu import MinisterChannelView
    view = build(lambda: MinisterChannelView(None, SimpleNamespace(), True))
    rows = {}
    for item in view.children:
        rows.setdefault(item.row, []).append(item.label)
    assert rows[1][0] == "Leaders' Panel"
    assert [len(rows[r]) for r in sorted(rows)] == [3, 3, 2] and rows[2][-1] == "Main Menu"


# --- Fix round 1 -------------------------------------------------------------------------------


def test_reopen_is_disabled_once_the_close_time_has_passed(cog, monkeypatch):
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc))
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    assert button(view, "Reopen Sign-ups").disabled
    assert "close time has passed" in view.build_embed().description


def test_reopen_stays_enabled_before_the_close_time(cog):
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    assert not button(view, "Reopen Sign-ups").disabled


def _confirm_text(cog):
    parent = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Publish").callback(parent))
    return parent.followup.sent["embed"].description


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
    text = build(lambda: LeaderDayView(cog, GUILD, DAY, None)).build_embed().description
    assert "lost their slot" in text and "hours" not in text


def test_settings_day_picker_rows_keep_back_with_others(cog):
    async def back(interaction):
        pass
    view = build(lambda: ml.LeaderDaysView(cog, GUILD, back))
    assert [item.row for item in view.children] == [0, 0, 0, 1, 1, 1]
    assert labels_of(view)[-1] == "Back"


def test_applications_with_a_tag_that_matches_nobody(cog):
    async def back(interaction):
        pass
    view = build(lambda: ml.ApplicationsView(cog, GUILD, DAY, back, tag="XYZ"))
    assert "No applications match the tag XYZ" in view.build_embed().description


def test_applications_hint_when_more_than_24_tags(cog):
    async def back(interaction):
        pass
    for fid in range(100, 126):
        _apply(cog.svs_conn, fid, 1, tag=f"T{fid - 100:02d}")
    view = build(lambda: ml.ApplicationsView(cog, GUILD, DAY, back))
    assert "first 24 tags" in view.build_embed().description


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
    interaction = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Suggest Schedule").callback(interaction))
    shown_screen = interaction.response.shown
    text = shown_screen["embed"].description.replace(LTR_OPEN, "").replace(LTR_CLOSE, "")
    assert "`13:15` [SIR] Alice" in text and "Didn't fit" in text
    assert labels_of(shown_screen["view"]) == ["Back"]
    assert get_application_draft(cog, 7) == "13:15" and appointment(cog.svs_conn, 7) is None


def get_application_draft(cog, fid):
    return cog.svs_conn.execute("SELECT draft_time FROM minister_applications WHERE fid = ?", (fid,)).fetchone()[0]


# --- Edit Slots --------------------------------------------------------------------------------


def edit_view(cog, **kwargs):
    async def back(interaction):
        pass
    return build(lambda: ml.EditSlotsView(cog, GUILD, DAY, back, **kwargs))


def select_named(view, placeholder):
    return next(item for item in view.children
                if isinstance(item, discord.ui.Select) and item.placeholder == placeholder)


def choose(view, placeholder, value):
    select = select_named(view, placeholder)
    select._values = [value]
    interaction = FakeInteraction()
    run(select.callback(interaction))
    return interaction.response.shown


def test_edit_slots_picks_block_then_slot(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", "ABC", 0, "leader")
    view = edit_view(cog)
    assert "Move Discord Link" in labels_of(view) and "Move" not in labels_of(view)
    shown_block = choose(view, "Pick a six-hour block…", "2")
    slot_select = select_named(shown_block["view"], "Pick a slot…")
    assert any("14:15" in option.label and "ABC" in option.label for option in slot_select.options)
    picked = choose(shown_block["view"], "Pick a slot…", "14:15")
    assert {"Move", "Swap", "Remove"} <= set(labels_of(picked["view"]))
    assert "Lock" not in labels_of(picked["view"])


def test_edit_slots_move_booking_logs_and_refreshes(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time="14:15"), "Move").callback(interaction))
    picker = interaction.response.shown["view"]
    shown_block = choose(picker, "Pick a six-hour block…", "2")
    done = choose(shown_block["view"], "Pick a new time…", "14:45")
    assert appointment(cog.svs_conn, 9)[0] == "14:45"
    assert cog.logged[-1][0] == "reschedule" and cog.refreshed == [DAY]
    assert isinstance(done["view"], ml.EditSlotsView) and "14:45" in done["embed"].description


def test_edit_slots_swap_draft_with_booking(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time="13:15"), "Swap").callback(interaction))
    shown_block = choose(interaction.response.shown["view"], "Pick a six-hour block…", "2")
    choose(shown_block["view"], "Pick a player to swap with…", "14:15")
    assert get_application_draft(cog, 7) == "14:15" and appointment(cog.svs_conn, 9)[0] == "13:15"


def test_edit_slots_warns_when_a_move_leaves_the_players_hours(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 15, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time="13:15"), "Move").callback(interaction))
    shown_block = choose(interaction.response.shown["view"], "Pick a six-hour block…", "2")
    inside = choose(shown_block["view"], "Pick a new time…", "14:45")
    assert "outside their hours" not in inside["embed"].description
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time="14:45"), "Move").callback(interaction))
    shown_block = choose(interaction.response.shown["view"], "Pick a six-hour block…", "2")
    outside = choose(shown_block["view"], "Pick a new time…", "16:45")
    assert get_application_draft(cog, 7) == "16:45"
    assert "online 13:00 to 15:00 UTC, so 16:45 is outside their hours" in outside["embed"].description


def test_edit_slots_remove_and_lock_applicant_draft(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    view = edit_view(cog, block=2, time="13:15")
    locked = FakeInteraction()
    run(button(view, "Lock").callback(locked))
    assert "Unlock" in labels_of(locked.response.shown["view"])
    removed = FakeInteraction()
    run(button(locked.response.shown["view"], "Remove").callback(removed))
    assert get_application_draft(cog, 7) is None and cog.logged == []


def test_edit_slots_remove_booking_logs(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    run(button(edit_view(cog, block=2, time="14:15"), "Remove").callback(FakeInteraction()))
    assert appointment(cog.svs_conn, 9) is None and cog.logged[-1][0] == "remove"


def submit_add(cog, values, time="14:15"):
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time=time), "Add Player").callback(interaction))
    modal = interaction.response.modal
    for text_input in modal.children:
        text_input._value = values.get(text_input.label, "")
    submitted = FakeInteraction()
    run(modal.on_submit(submitted))
    return submitted.response.shown


def test_add_player_by_id_stores_name_and_tag_without_users(cog):
    shown_screen = submit_add(cog, {"Player ID": "4242", "In-game name": "Outsider", "Alliance tag": "[ABC]"})
    assert appointment(cog.svs_conn, 4242) == ("14:15", 0, "ABC", "leader")
    player = get_player(cog.svs_conn, 4242)
    assert player["nickname"] == "Outsider" and player["alliance_tag"] == "ABC"
    assert cog.users_conn.execute("SELECT COUNT(*) FROM users WHERE fid = 4242").fetchone()[0] == 0
    assert isinstance(shown_screen["view"], ml.EditSlotsView) and cog.logged[-1][0] == "add"
    from cogs.minister_signup import may_sign_up
    assert may_sign_up(cog.svs_conn, cog.users_conn, 4242)


def test_add_player_unknown_id_needs_a_name(cog):
    shown_screen = submit_add(cog, {"Player ID": "4242", "Alliance tag": "ABC"})
    assert "in-game name" in shown_screen["embed"].description and appointment(cog.svs_conn, 4242) is None


def test_add_player_uses_the_stored_tag_and_refuses_a_bad_one(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    bad = submit_add(cog, {"Player ID": "7", "Alliance tag": "ab"})
    assert "3 letters or digits" in bad["embed"].description and appointment(cog.svs_conn, 7) is None
    submit_add(cog, {"Player ID": "7"})
    assert appointment(cog.svs_conn, 7)[2] == "SIR"


NEW_ACCOUNT = 1234567890123456789


def submit_link(cog, player_id, discord_id):
    interaction = FakeInteraction()
    run(button(edit_view(cog), "Move Discord Link").callback(interaction))
    modal = interaction.response.modal
    for text_input in modal.children:
        text_input._value = {"Player ID": player_id, "New Discord user ID": discord_id}[text_input.label]
    submitted = FakeInteraction()
    run(modal.on_submit(submitted))
    return submitted.response.shown["embed"].description


def test_move_discord_link_modal_accepts_a_19_digit_id(cog):
    upsert_player(cog.svs_conn, 7, discord_id=1)
    text = submit_link(cog, "7", str(NEW_ACCOUNT))
    assert player_for_discord(cog.svs_conn, NEW_ACCOUNT) == 7 and "now linked" in text
    assert cog.logged[-1][0] == "discord_link"
    assert cog.users_conn.execute("SELECT discord_id FROM users WHERE fid = 7").fetchone()[0] == NEW_ACCOUNT


def test_move_discord_link_refuses_an_id_without_a_discord_account(cog):
    upsert_player(cog.svs_conn, 7, discord_id=1)
    text = submit_link(cog, "7", str(NO_SUCH_ACCOUNT))
    assert "No Discord account" in text and player_for_discord(cog.svs_conn, 1) == 7


def test_move_discord_link_refuses_a_short_id(cog):
    text = submit_link(cog, "7", "2")
    assert "17 to 20 digit" in text and player_for_discord(cog.svs_conn, 2) is None


def test_move_discord_link_says_when_it_took_the_account_from_another_player(cog):
    upsert_player(cog.svs_conn, 8, discord_id=NEW_ACCOUNT)
    text = submit_link(cog, "7", str(NEW_ACCOUNT))
    assert "linked to player 8 before" in text
    assert '"previous_fid": 8' in cog.logged[-1][1]["additional_data"]


# --- Fix round 2 -------------------------------------------------------------------------------


def test_reopen_click_rechecks_the_close_time(cog, monkeypatch):
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc))
    interaction = FakeInteraction()
    run(button(view, "Reopen Sign-ups").callback(interaction))
    assert closed_days(cog.svs_conn, GUILD) == [DAY] and cog.refreshed == []
    assert "stay closed" in interaction.response.shown["embed"].description


def test_publish_reports_the_count_it_actually_placed(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    parent = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Publish").callback(parent))
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 8, "14:45")
    run(button(parent.followup.sent["view"], "Publish").callback(FakeInteraction()))
    assert '"placed": 2' in cog.logged[-1][1]["additional_data"]
    assert "2 players" in parent.edited["embed"].description


def test_suggest_lists_a_locked_player_whose_time_was_taken_only_under_didnt_fit(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    cog.svs_conn.execute("UPDATE minister_applications SET locked = 1 WHERE fid = 7")
    cog.svs_conn.commit()
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    interaction = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Suggest Schedule").callback(interaction))
    text = interaction.response.shown["embed"].description
    draft_part, didnt_fit_part = text.split("Didn't fit")
    assert "14:15" not in draft_part and "Alice" in didnt_fit_part


def test_edit_slots_rows_are_three_and_three_with_back_last(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    view = edit_view(cog, block=2, time="13:15")
    buttons = [item for item in view.children if isinstance(item, discord.ui.Button)]
    assert [b.label for b in buttons] == ["Move", "Swap", "Remove", "Lock", "Move Discord Link", "Back"]
    assert [b.row for b in buttons] == [2, 2, 2, 3, 3, 3]
    help_order = [label for label in ("Move", "Swap", "Remove", "Lock", "Move Discord Link", "Back")]
    text = view.build_embed().description
    assert [text.index(f"**{label}**") for label in help_order] == sorted(text.index(f"**{label}**") for label in help_order)


def test_lock_rechecks_the_slot(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "13:15")
    view = edit_view(cog, block=2, time="13:15")
    set_draft(cog.svs_conn, 7, "13:45")
    interaction = FakeInteraction()
    run(button(view, "Lock").callback(interaction))
    assert "changed in the meantime" in interaction.response.shown["embed"].description
    assert cog.svs_conn.execute("SELECT locked FROM minister_applications WHERE fid = 7").fetchone()[0] == 0


def test_move_onto_a_published_applicant_is_refused_on_screen(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    book_slot(cog.svs_conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:45", None, 0, "leader")
    picker = FakeInteraction()
    run(button(edit_view(cog, block=2, time="14:45"), "Move").callback(picker))
    shown_block = choose(picker.response.shown["view"], "Pick a six-hour block…", "2")
    times = [option.value for option in select_named(shown_block["view"], "Pick a new time…").options]
    assert "14:15" not in times
    cog.svs_conn.execute("UPDATE appointments SET time = ? WHERE fid = 7", (times[0],))
    cog.svs_conn.commit()
    refused = choose(shown_block["view"], "Pick a new time…", times[0])
    assert "changed in the meantime" in refused["embed"].description
    assert appointment(cog.svs_conn, 9)[0] == "14:45"


def test_swap_published_applicant_with_booking_shows_both_on_the_post(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    book_slot(cog.svs_conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(cog.svs_conn, 7, "14:15")
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:45", "ABC", 0, "leader")
    interaction = FakeInteraction()
    run(button(edit_view(cog, block=2, time="14:15"), "Swap").callback(interaction))
    shown_block = choose(interaction.response.shown["view"], "Pick a six-hour block…", "2")
    choose(shown_block["view"], "Pick a player to swap with…", "14:45")
    rows = cog.svs_conn.execute("SELECT time, COUNT(*) FROM appointments WHERE appointment_type = ? GROUP BY time",
                                (DAY,)).fetchall()
    assert sorted(rows) == [("14:15", 1), ("14:45", 1)]
    booked = cog.post().booked_slots(GUILD, DAY)
    assert booked["14:45"][1] == "Alice" and booked["14:15"][0] == "ABC"
    assert sorted(entry[0] for entry in cog.logged) == ["reschedule", "reschedule"]
    assert cog.refreshed == [DAY]


# --- Final review fixes ------------------------------------------------------------------------


def test_close_and_reopen_follow_the_button_on_a_stale_screen(cog):
    stale = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    run(button(stale, "Close Sign-ups").callback(FakeInteraction()))
    run(button(stale, "Close Sign-ups").callback(FakeInteraction()))
    assert closed_days(cog.svs_conn, GUILD) == [DAY]
    reopen = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    run(button(reopen, "Reopen Sign-ups").callback(FakeInteraction()))
    run(button(reopen, "Reopen Sign-ups").callback(FakeInteraction()))
    assert closed_days(cog.svs_conn, GUILD) == []


def test_publish_refuses_once_the_mode_is_no_longer_apply(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    parent = FakeInteraction()
    run(button(view, "Publish").callback(parent))
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    run(button(parent.followup.sent["view"], "Publish").callback(FakeInteraction()))
    assert appointment(cog.svs_conn, 7) is None
    assert ml.PUBLISH_NEEDS_APPLY in parent.edited["embed"].description
    stale = FakeInteraction()
    run(button(view, "Publish").callback(stale))
    assert stale.followup.sent is None and ml.PUBLISH_NEEDS_APPLY in stale.response.shown["embed"].description


def test_suggest_asks_first_when_unlocked_drafts_would_be_replaced(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 14, {"Research speedups": 9}, "button", NOW)
    save_application(cog.svs_conn, GUILD, 8, DAY, 13, 14, {"Research speedups": 1}, "button", NOW)
    set_draft(cog.svs_conn, 8, "13:45")
    parent = FakeInteraction()
    run(button(build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Suggest Schedule").callback(parent))
    confirm = parent.followup.sent
    assert confirm["ephemeral"] and "This replaces 1 draft slot that isn't locked" in confirm["embed"].description
    assert get_application_draft(cog, 7) is None
    cancelled = FakeInteraction()
    run(button(confirm["view"], "Cancel").callback(cancelled))
    assert cancelled.deleted and parent.edited is None and get_application_draft(cog, 8) == "13:45"
    run(button(confirm["view"], "Suggest").callback(FakeInteraction()))
    assert get_application_draft(cog, 7) == "13:15" and isinstance(parent.edited["view"], ml.SuggestView)


def test_add_player_moving_a_booked_player_names_the_old_time(cog):
    upsert_player(cog.svs_conn, 7, alliance_tag="SIR")
    book_slot(cog.svs_conn, GUILD, 7, DAY, "13:15", "SIR", 0, "leader")
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    shown_screen = submit_add(cog, {"Player ID": "7"})
    assert "moved from 13:15 to 14:15" in shown_screen["embed"].description
    assert appointment(cog.svs_conn, 7)[0] == "14:15"


def test_fields_screen_uses_the_theme_colour_and_says_it_is_for_apply(cog):
    fields = build(lambda: ml.FieldsView(cog, GUILD, DAY, None))
    assert fields.build_embed().color.value == ml.theme.emColor1
    assert "Only used in Apply mode" in build(lambda: LeaderDayView(cog, GUILD, DAY, None)).build_embed().description


def test_edit_slots_help_stays_short(cog):
    text = edit_view(cog).build_embed().description
    assert "Link a player ID to a different Discord account." in text and "Developer Mode" not in text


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


def test_clearing_the_leaders_channel_removes_the_panel(cog, channels):
    from cogs.minister_menu import PANEL_REMOVED, LeadersChannelSelect
    post = cog.bot.get_cog("MinisterPost")
    set_setting(cog.svs_conn, GUILD, "leaders_channel", "55")
    run(cog.refresh_panel(GUILD))
    assert channels[55].messages
    shown_settings = []

    async def show_signup_settings(interaction, notice=None):
        shown_settings.append(notice)
    menu = SimpleNamespace(svs_conn=cog.svs_conn, bot=cog.bot, show_signup_settings=show_signup_settings)
    select = build(lambda: LeadersChannelSelect("55"))
    assert select.min_values == 0 and [value.id for value in select.default_values] == [55]
    select._view = SimpleNamespace(cog=menu)
    select._values = []
    run(select.callback(FakeInteraction()))
    assert not channels[55].messages and shown_settings == [PANEL_REMOVED]
    assert get_setting(cog.svs_conn, GUILD, "leaders_channel") is None
    assert post.reference(GUILD, PANEL_CONTEXT) is None and post.reference(GUILD, ml.PANEL_CHANNEL_CONTEXT) is None
    assert not cog.panel_missing(GUILD)


def test_publish_posts_the_placed_schedule_to_the_minister_log_channel(cog, monkeypatch):
    sent = []

    async def send(embed):
        sent.append(embed)
    cog.svs_conn.execute("INSERT OR REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', 55)", (GUILD,))
    cog.svs_conn.commit()
    cog.bot.get_channel = lambda channel_id: SimpleNamespace(send=send)

    async def avatar(fid):
        return "https://example.invalid/avatar.png"
    monkeypatch.setattr(mp, "log_avatar_url", avatar)
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    set_draft(cog.svs_conn, 7, "14:15")
    confirm = build(lambda: ml.PublishConfirmView(cog, GUILD, DAY, FakeInteraction(), None))
    run(button(confirm, "Publish").callback(FakeInteraction()))
    assert [embed.title for embed in sent] == [f"Schedule published for {DAY}"]
    assert sent[0].description.startswith("`14:15` ") and "(7)" in sent[0].description


# --- Fill Day ----------------------------------------------------------------------------------


def submit_fill(cog, text, view=None):
    interaction = FakeInteraction()
    run(button(view or build(lambda: LeaderDayView(cog, GUILD, DAY, None)), "Fill Day").callback(interaction))
    modal = interaction.response.modal
    modal.ids._value = text
    submitted = FakeInteraction()
    run(modal.on_submit(submitted))
    return submitted


def test_fill_day_on_an_empty_day_places_players_logs_and_refreshes(cog):
    first, second = cog.post().day_slots(GUILD)[:2]
    upsert_player(cog.svs_conn, 8, nickname="Bob", alliance_tag="ABC")
    submitted = submit_fill(cog, "7\n8")
    assert appointment(cog.svs_conn, 7)[0] == first and appointment(cog.svs_conn, 8)[0] == second
    assert [action for action, _ in cog.logged] == ["add", "add"] and cog.refreshed == [DAY]
    screen = submitted.response.shown
    assert isinstance(screen["view"], LeaderDayView)
    assert f"Filled {DAY} with 2 players." in screen["embed"].description


def test_fill_day_asks_first_when_the_day_has_players(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    submitted = submit_fill(cog, "7")
    confirm = submitted.followup.sent
    assert submitted.response.deferred and confirm["ephemeral"]
    assert "1 player on the day now loses their slot" in confirm["embed"].description
    assert appointment(cog.svs_conn, 9)[0] == "14:15" and appointment(cog.svs_conn, 7) is None
    clicked = FakeInteraction()
    run(button(confirm["view"], "Fill Day").callback(clicked))
    assert clicked.deleted and appointment(cog.svs_conn, 9) is None
    assert appointment(cog.svs_conn, 7)[0] == cog.post().day_slots(GUILD)[0]
    assert sorted(action for action, _ in cog.logged) == ["add", "remove"]
    assert isinstance(submitted.edited["view"], LeaderDayView) and "lost their slot" in submitted.edited["embed"].description


def test_fill_day_cancel_changes_nothing(cog):
    book_slot(cog.svs_conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    submitted = submit_fill(cog, "7")
    clicked = FakeInteraction()
    run(button(submitted.followup.sent["view"], "Cancel").callback(clicked))
    assert clicked.deleted and submitted.edited is None and appointment(cog.svs_conn, 9)[0] == "14:15"


def test_fill_day_problems_keep_the_list_for_try_again(cog):
    submitted = submit_fill(cog, "7\nabc")
    screen = submitted.response.shown
    assert isinstance(screen["view"], ml.FillProblemsView) and "`abc` isn't a player ID." in screen["embed"].description
    assert appointment(cog.svs_conn, 7) is None and cog.logged == []
    retry = FakeInteraction()
    run(button(screen["view"], "Try Again").callback(retry))
    assert retry.response.modal.ids.default == "7\nabc"
    back = FakeInteraction()
    run(button(screen["view"], "Back").callback(back))
    assert isinstance(back.response.shown["view"], LeaderDayView)


def test_fill_day_warns_about_players_outside_their_hours(cog):
    save_application(cog.svs_conn, GUILD, 7, DAY, 13, 15, {}, "button", NOW)
    submitted = submit_fill(cog, "7")
    first = cog.post().day_slots(GUILD)[0]
    assert f"so {first} is outside their hours" in submitted.response.shown["embed"].description


def test_fill_day_refuses_non_leaders(cog):
    view = build(lambda: LeaderDayView(cog, GUILD, DAY, None))
    interaction = FakeInteraction(MEMBER_ID)
    assert run(view.interaction_check(interaction)) is False
