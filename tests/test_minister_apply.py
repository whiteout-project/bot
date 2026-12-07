import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_post as mp
from cogs.minister_signup import (
    scope_minister_tables,
    application_count,
    book_slot,
    ensure_signup_schema,
    get_application,
    in_window,
    save_application,
    set_day_number,
    set_fields,
    set_setting,
    upsert_player,
    withdraw_application,
)

GUILD = 1

TRAINING = "Troops Training Day"
DAY = "Research Day"
NOW = "2026-11-15T12:00:00+00:00"
LATER = "2026-11-15T13:00:00+00:00"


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


def slot_owner(conn, appointment_type, time):
    row = conn.execute("SELECT fid FROM appointments WHERE appointment_type = ? AND time = ?",
                       (appointment_type, time)).fetchone()
    return None if row is None else row[0]


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    _create_svs(db)
    yield db
    db.close()


@pytest.fixture
def conn_published_1415(conn):
    save_application(conn, GUILD, 7, TRAINING, 13, 20, {"Training speedups": 120}, "button", NOW)
    book_slot(conn, GUILD, 7, TRAINING, "14:15", "LOL", 0, "button")
    return conn


@pytest.mark.parametrize("t,f,u,ok", [("14:15", 13, 20, True), ("20:15", 13, 20, False),
                                      ("01:45", 20, 3, True), ("12:00", 20, 3, False)])
def test_in_window(t, f, u, ok):
    assert in_window(t, f, u) is ok


def test_window_edit_keeps_fitting_slot(conn_published_1415):
    save_application(conn_published_1415, GUILD, 7, TRAINING, 13, 16, {}, "button", LATER)
    assert slot_owner(conn_published_1415, TRAINING, "14:15") == 7
    assert get_application(conn_published_1415, GUILD, 7, TRAINING)["flagged_time"] is None


def test_window_edit_frees_slot_that_no_longer_fits(conn_published_1415):
    save_application(conn_published_1415, GUILD, 7, TRAINING, 18, 22, {}, "button", LATER)
    assert slot_owner(conn_published_1415, TRAINING, "14:15") is None
    assert get_application(conn_published_1415, GUILD, 7, TRAINING)["flagged_time"]


def test_values_edit_keeps_a_leader_placement_outside_the_hours(conn):
    save_application(conn, GUILD, 7, TRAINING, 5, 8, {"Training speedups": 200}, "button", NOW)
    book_slot(conn, GUILD, 7, TRAINING, "00:00", "LOL", 0, "leader")
    conn.execute("UPDATE minister_applications SET draft_time = '00:00' WHERE fid = 7")
    save_application(conn, GUILD, 7, TRAINING, 5, 8, {"Training speedups": 2000}, "button", LATER)
    assert slot_owner(conn, TRAINING, "00:00") == 7
    application = get_application(conn, GUILD, 7, TRAINING)
    assert application["draft_time"] == "00:00" and application["flagged_time"] is None


def test_withdraw_frees_slot(conn_published_1415):
    save_application(conn_published_1415, GUILD, 7, TRAINING, 18, 22, {}, "button", LATER)
    withdraw_application(conn_published_1415, GUILD, 7, TRAINING)
    assert slot_owner(conn_published_1415, TRAINING, "14:15") is None
    assert get_application(conn_published_1415, GUILD, 7, TRAINING) is None


@pytest.mark.parametrize("time,kept", [("01:45", True), ("12:00", False)])
def test_wrapping_window_keeps_or_frees_published_slot(conn, time, kept):
    save_application(conn, GUILD, 7, TRAINING, 13, 20, {}, "button", NOW)
    book_slot(conn, GUILD, 7, TRAINING, time, "LOL", 0, "button")
    save_application(conn, GUILD, 7, TRAINING, 20, 3, {}, "button", LATER)
    assert (slot_owner(conn, TRAINING, time) == 7) is kept
    assert (get_application(conn, GUILD, 7, TRAINING)["flagged_time"] is None) is kept


def test_edit_keeps_original_submitted_at_and_stores_values(conn_published_1415):
    save_application(conn_published_1415, GUILD, 7, TRAINING, 14, 18, {"Training speedups": 300}, "button", LATER)
    application = get_application(conn_published_1415, GUILD, 7, TRAINING)
    assert application["submitted_at"] == NOW
    assert (application["window_from"], application["window_until"]) == (14, 18)
    assert application["values"] == {"Training speedups": 300}


def test_draft_time_kept_only_inside_new_window(conn):
    save_application(conn, GUILD, 7, TRAINING, 13, 20, {}, "button", NOW)
    conn.execute("UPDATE minister_applications SET draft_time = '14:15'")
    save_application(conn, GUILD, 7, TRAINING, 14, 16, {}, "button", NOW)
    assert get_application(conn, GUILD, 7, TRAINING)["draft_time"] == "14:15"
    save_application(conn, GUILD, 7, TRAINING, 16, 20, {}, "button", NOW)
    assert get_application(conn, GUILD, 7, TRAINING)["draft_time"] is None


def test_application_count_per_day(conn):
    save_application(conn, GUILD, 7, TRAINING, 13, 20, {}, "button", NOW)
    save_application(conn, GUILD, 8, TRAINING, 13, 20, {}, "button", NOW)
    save_application(conn, GUILD, 8, DAY, 13, 20, {}, "button", NOW)
    assert application_count(conn, GUILD, TRAINING) == 2 and application_count(conn, GUILD, DAY) == 1


@pytest.mark.parametrize("labels", [["Gems", " "], ["Gems", "gems"], [""]])
def test_set_fields_rejects_empty_and_duplicate_labels(conn, labels):
    fields = [{"label": label, "hint": "", "rank_by": int(index == 0)} for index, label in enumerate(labels)]
    with pytest.raises(ValueError):
        set_fields(conn, GUILD, DAY, fields)


# --- Flow through the cog --------------------------------------------------------------------


class FakeResponse:
    def __init__(self):
        self.shown, self.modal = None, None

    async def edit_message(self, **kwargs):
        self.shown = kwargs

    async def send_message(self, **kwargs):
        self.shown = kwargs

    async def send_modal(self, modal):
        self.modal = modal


def fake_interaction(user_id=3, private=True, modal_submit=False):
    message = SimpleNamespace(flags=SimpleNamespace(ephemeral=private))
    kind = discord.InteractionType.modal_submit if modal_submit else discord.InteractionType.component
    return SimpleNamespace(user=SimpleNamespace(id=user_id, display_name="Tester"), guild=SimpleNamespace(id=GUILD), message=message,
                           response=FakeResponse(), type=kind)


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
    set_setting(post.svs_conn, GUILD, "mode", "apply")
    set_fields(post.svs_conn, GUILD, DAY, [{"label": "Research speedups", "hint": "days", "rank_by": 1},
                                    {"label": "Gems", "hint": "count", "rank_by": 0}])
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


def selects(modal):
    return [modal.from_select, modal.until_select]


def open_form(cog, interaction=None):
    interaction = interaction or fake_interaction()
    run(cog.open_apply_form(interaction, DAY, 1))
    return interaction.response.modal


def fill(modal, window, answers):
    modal.from_select._values, modal.until_select._values = [str(window[0])], [str(window[1])]
    for text_input, value in zip(modal.inputs, answers):
        text_input._value = value


def picked(select):
    return [option.value for option in select.options if option.default]


def close_research_day(cog):
    set_setting(cog.svs_conn, GUILD, "closed_days", f'["{DAY}"]')


def submit(cog, interaction, window=(13, 20), answers=None):
    answers = answers or {"Research speedups": "1.5k", "Gems": "200"}
    run(cog.submit_application(interaction, DAY, 1, *window, answers))


def test_apply_form_is_one_pop_up_with_hours_and_fields(cog):
    modal = open_form(cog)
    assert isinstance(modal, mp.ApplyModal) and modal.title == f"Apply for {DAY}"
    assert [item.text for item in modal.children] == ["Online from", "Online until", "Research speedups", "Gems"]
    hours = selects(modal)
    assert all(len(s.options) == 24 for s in hours) and hours[0].options[0].label == "00:00 UTC"
    assert all(picked(s) == [] for s in hours) and all(s.required for s in hours)
    assert [(i.placeholder, i.default) for i in modal.inputs] == [("days", None), ("count", None)]
    assert all(i.required for i in modal.inputs)


def test_apply_form_prefills_around_usual_slot(cog):
    cog.svs_conn.execute("CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, archive_name TEXT)")
    cog.svs_conn.execute("INSERT INTO minister_archives (archive_id, guild_id, archive_name) VALUES (1, ?, 'SvS')", (GUILD,))
    cog.svs_conn.execute("INSERT INTO minister_archive_appointments (archive_id, fid, appointment_type, time) "
                         "VALUES (1, 1, ?, '23:15')", (DAY,))
    assert [picked(s) for s in selects(open_form(cog))] == [["22"], ["1"]]


def test_apply_form_prefills_from_application(cog):
    save_application(cog.svs_conn, GUILD, 1, DAY, 8, 12, {"Gems": 5}, "button", NOW)
    modal = open_form(cog)
    assert [picked(s) for s in selects(modal)] == [["8"], ["12"]]
    assert [i.default for i in modal.inputs] == [None, "5"]


def test_apply_form_after_closing_is_refused(cog):
    close_research_day(cog)
    interaction = fake_interaction()
    assert open_form(cog, interaction) is None
    assert shown_text(interaction) == mp.SIGNUPS_CLOSED.format(day=DAY)


def test_submitting_the_form_saves_the_application(cog):
    modal = open_form(cog)
    fill(modal, (13, 20), ["1.5k", "200"])
    interaction = fake_interaction(modal_submit=True)
    run(modal.on_submit(interaction))
    application = get_application(cog.svs_conn, GUILD, 1, DAY)
    assert (application["window_from"], application["window_until"]) == (13, 20)
    assert application["values"] == {"Research speedups": 1500, "Gems": 200}


@pytest.mark.parametrize("window,answers,problem", [
    ((9, 9), ["120", "5"], mp.WINDOW_SAME),
    ((13, 20), ["120", "lots"], mp.FIELD_INVALID.format(label="Gems")),
])
def test_a_problem_offers_try_again_with_everything_kept(cog, window, answers, problem):
    modal = open_form(cog)
    fill(modal, window, answers)
    interaction = fake_interaction(modal_submit=True)
    run(modal.on_submit(interaction))
    assert get_application(cog.svs_conn, GUILD, 1, DAY) is None
    assert shown_text(interaction) == problem and shown_labels(interaction) == ["Try again"]
    retry = fake_interaction()
    run(interaction.response.shown["view"].clicked(retry))
    again = retry.response.modal
    assert [picked(s) for s in selects(again)] == [[str(window[0])], [str(window[1])]]
    assert [i.default for i in again.inputs] == answers


def test_after_a_first_sign_up_pop_up_the_form_waits_for_continue(cog):
    interaction = fake_interaction(private=False, modal_submit=True)
    run(cog.open_apply_form(interaction, DAY, 1))
    assert interaction.response.modal is None
    assert shown_text(interaction) == mp.APPLY_CONTINUE.format(day=DAY) and shown_labels(interaction) == ["Continue"]
    pressed = fake_interaction()
    run(interaction.response.shown["view"].clicked(pressed))
    assert isinstance(pressed.response.modal, mp.ApplyModal)


def test_submit_saves_confirms_and_refreshes(cog):
    interaction = fake_interaction()
    submit(cog, interaction)
    application = get_application(cog.svs_conn, GUILD, 1, DAY)
    assert application["values"] == {"Research speedups": 1500, "Gems": 200}
    assert application["source"] == "button" and application["submitted_at"].startswith("2026-11-15T12:00")
    text = shown_text(interaction)
    assert "13:00 to 20:00 UTC" in text and "**Research speedups:** 1,500" in text and "**Gems:** 200" in text
    assert mp.NO_SLOT_YET in text
    assert shown_labels(interaction) == ["Edit Application", "Withdraw", "Change Tag"]
    assert cog.refreshed == [DAY] and cog.logged == []


def test_window_edit_that_frees_slot_logs_and_says_so(cog):
    submit(cog, fake_interaction())
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction()
    submit(cog, interaction, window=(18, 22))
    assert "14:15" in shown_text(interaction) and mp.NO_SLOT_YET in shown_text(interaction)
    assert cog.logged[-1][0] == "remove" and cog.logged[-1][1]["old_time"] == "14:15"


def test_confirmation_shows_assigned_slot(cog):
    submit(cog, fake_interaction())
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert "**Your slot:** 14:15 UTC" in shown_text(interaction)
    assert shown_labels(interaction) == ["Edit Application", "Withdraw", "Change Tag"]


def test_my_slot_application_is_read_only_when_closed(cog):
    submit(cog, fake_interaction())
    close_research_day(cog)
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert "13:00 to 20:00 UTC" in shown_text(interaction) and shown_labels(interaction) == []


def test_my_slot_without_application(cog):
    interaction = fake_interaction(private=False)
    run(cog.show_my_slot(interaction, DAY))
    assert shown_text(interaction) == mp.NO_APPLICATION.format(day=DAY)


def test_edit_application_opens_the_filled_in_form(cog):
    submit(cog, fake_interaction())
    interaction = fake_interaction()
    run(mp.ApplicationView(cog, DAY, 1).edit_clicked(interaction))
    modal = interaction.response.modal
    assert [picked(s) for s in selects(modal)] == [["13"], ["20"]]
    assert [i.default for i in modal.inputs] == ["1,500", "200"]


def test_withdraw_removes_application_and_slot(cog):
    submit(cog, fake_interaction())
    book_slot(cog.svs_conn, GUILD, 1, DAY, "14:15", "LOL", 5, "button")
    interaction = fake_interaction()
    run(mp.ApplicationView(cog, DAY, 1).withdraw_clicked(interaction))
    assert shown_text(interaction) == mp.APPLICATION_WITHDRAWN.format(day=DAY)
    assert get_application(cog.svs_conn, GUILD, 1, DAY) is None and slot_owner(cog.svs_conn, DAY, "14:15") is None
    assert cog.logged[-1][0] == "remove"


def test_submit_after_closing_is_refused(cog):
    close_research_day(cog)
    interaction = fake_interaction()
    submit(cog, interaction)
    assert shown_text(interaction) == mp.SIGNUPS_CLOSED.format(day=DAY)
    assert get_application(cog.svs_conn, GUILD, 1, DAY) is None


def test_stale_fcfs_button_in_apply_mode_points_to_apply(cog):
    interaction = fake_interaction()
    run(cog.take_slot(interaction, DAY, 1, "14:15"))
    assert shown_text(interaction) == mp.MODE_SWITCHED["apply"].format(day=DAY)
    assert slot_owner(cog.svs_conn, DAY, "14:15") is None


def test_stale_apply_button_in_fcfs_mode_points_to_sign_up(cog):
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    interaction = fake_interaction()
    submit(cog, interaction)
    assert shown_text(interaction) == mp.MODE_SWITCHED["fcfs"].format(day=DAY)


def test_apply_header_counts_applications(cog):
    set_day_number(cog.svs_conn, GUILD, DAY, 2)
    submit(cog, fake_interaction())
    save_application(cog.svs_conn, GUILD, 2, DAY, 1, 4, {}, "button", NOW)
    assert "· 2 applied" in cog.build_day_embed(GUILD, DAY).description


def test_apply_click_starts_identity_flow(cog):
    upsert_player(cog.svs_conn, 1, discord_id=3)
    interaction = fake_interaction(private=False)
    run(mp.DayPostView(cog, DAY, "apply", False).signup_clicked(interaction))
    assert isinstance(interaction.response.modal, mp.TagModal)


def test_applications_post_to_the_minister_log_channel(cog, monkeypatch):
    sent = []

    async def send(embed):
        sent.append(embed)

    async def avatar(fid):
        return "https://example.invalid/avatar.png"
    cog.svs_conn.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', 55)", (GUILD,))
    cog.svs_conn.commit()
    cog.bot.get_channel = lambda channel_id: SimpleNamespace(send=send)
    monkeypatch.setattr(mp, "log_avatar_url", avatar)
    submit(cog, fake_interaction())
    submit(cog, fake_interaction(), window=(14, 22), answers={"Research speedups": "2k", "Gems": "200"})
    run(cog.withdraw(fake_interaction(), DAY, 1))
    assert [embed.title for embed in sent] == [f"Application sent for {DAY}", f"Application changed for {DAY}",
                                               f"Application withdrawn from {DAY}"]
    assert "\nOnline 13:00 to 20:00 UTC\nResearch speedups: 1,500\nGems: 200" in sent[0].description
    assert sent[1].description.endswith("\nOnline 14:00 to 22:00 UTC (was 13:00 to 20:00 UTC)"
                                        "\nResearch speedups: 2,000 (was 1,500)\nGems: 200")
    assert sent[2].author.name == "Withdrawn by Tester"
