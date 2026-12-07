import asyncio
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_archive as ma
import cogs.minister_leaders as ml
import cogs.minister_post as mp
import cogs.minister_signup as signup
from cogs.minister_signup import (
    scope_minister_tables,
    archive_due,
    closed_days,
    current_cycle,
    ensure_signup_schema,
    get_setting,
    is_day_closed,
    save_application,
    set_setting,
    upsert_player,
)

GUILD = 1

DAYS = ("Construction Day", "Research Day", "Troops Training Day")
NOW = "2026-11-15T12:00:00+00:00"


def dt(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
        alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    set_setting(db, GUILD, "cycle_saturday", "2026-11-21")
    db.execute(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, 1, 'Research Day', '12:15', 0)")
    db.commit()
    yield db
    db.close()


# --- archive_due and closing ------------------------------------------------------------------


def test_archive_due_on_sunday_midnight(conn):
    assert archive_due(conn, GUILD, dt("2026-11-22 00:00")) == date(2026, 11, 21)


def test_not_due_saturday_evening(conn):
    assert archive_due(conn, GUILD, dt("2026-11-21 23:59")) is None


def test_overdue_after_downtime_runs_once(conn):
    assert archive_due(conn, GUILD, dt("2026-11-24 10:00")) == date(2026, 11, 21)
    set_setting(conn, GUILD, "last_archived_saturday", "2026-11-21")
    assert archive_due(conn, GUILD, dt("2026-11-24 10:05")) is None


REAL_CALENDAR = signup.next_battle_saturday
CYCLE, NEXT_CYCLE = date(2026, 11, 7), date(2026, 12, 5)


def real_calendar(when: datetime) -> date | None:
    return REAL_CALENDAR(None, when)


def test_real_calendar_rolls_over_at_sunday_midnight():
    assert real_calendar(dt("2026-11-07 23:59")) == CYCLE
    assert real_calendar(dt("2026-11-08 00:00")) == NEXT_CYCLE


def test_anchor_follows_a_moved_reference_date_before_the_battle(conn, monkeypatch):
    monkeypatch.setattr(signup, "next_battle_saturday", lambda guild_id, when: date(2026, 11, 28))
    assert archive_due(conn, GUILD, dt("2026-11-18 09:00")) is None
    assert get_setting(conn, GUILD, "cycle_saturday") == "2026-11-28"
    assert archive_due(conn, GUILD, dt("2026-11-22 00:05")) is None


def test_anchor_freezes_once_the_battle_started(conn, monkeypatch):
    monkeypatch.setattr(signup, "next_battle_saturday", lambda guild_id, when: date(2026, 11, 28))
    assert archive_due(conn, GUILD, dt("2026-11-22 00:05")) == date(2026, 11, 21)
    assert get_setting(conn, GUILD, "cycle_saturday") == "2026-11-21"


def test_anchor_never_falls_back_to_an_archived_saturday(conn):
    set_setting(conn, GUILD, "cycle_saturday", NEXT_CYCLE.isoformat())
    set_setting(conn, GUILD, "last_archived_saturday", CYCLE.isoformat())
    assert current_cycle(conn, GUILD, dt("2026-11-07 15:00"), real_calendar) == NEXT_CYCLE
    assert get_setting(conn, GUILD, "cycle_saturday") == NEXT_CYCLE.isoformat()


def test_empty_frozen_cycle_follows_the_calendar_again(conn):
    conn.execute("DELETE FROM appointments")
    set_setting(conn, GUILD, "cycle_saturday", CYCLE.isoformat())
    assert current_cycle(conn, GUILD, dt("2026-11-07 15:00"), real_calendar) == CYCLE
    assert current_cycle(conn, GUILD, dt("2027-01-20 09:00"), real_calendar) == real_calendar(dt("2027-01-20 09:00"))
    assert get_setting(conn, GUILD, "cycle_saturday") == real_calendar(dt("2027-01-20 09:00")).isoformat()
    assert archive_due(conn, GUILD, dt("2027-01-20 09:00")) is None


def test_cycle_with_an_application_stays_frozen(conn):
    conn.execute("DELETE FROM appointments")
    save_application(conn, GUILD, 9, "Research Day", 13, 20, {}, "button", NOW)
    set_setting(conn, GUILD, "cycle_saturday", CYCLE.isoformat())
    assert current_cycle(conn, GUILD, dt("2027-01-20 09:00"), real_calendar) == CYCLE


def test_first_run_on_saturday_afternoon_anchors_that_saturday(conn):
    set_setting(conn, GUILD, "cycle_saturday", None)
    assert current_cycle(conn, GUILD, dt("2026-11-07 15:00"), real_calendar) == CYCLE
    assert get_setting(conn, GUILD, "cycle_saturday") == CYCLE.isoformat()


def test_day_closes_at_start_minus_offset(conn):
    signup.set_day_number(conn, GUILD, "Research Day", 2)
    set_setting(conn, GUILD, "close_offset_hours", "2")
    assert is_day_closed(conn, GUILD, "Research Day", dt("2026-11-16 22:00"), date(2026, 11, 21))
    assert not is_day_closed(conn, GUILD, "Research Day", dt("2026-11-16 21:59"), date(2026, 11, 21))


# --- Cogs on a temporary database ---------------------------------------------------------------


def _make_dbs(tmp_path):
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as svs:
        svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
        svs.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
            alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
        svs.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
        svs.execute("INSERT INTO reference VALUES ('slot_mode', 1)")
        scope_minister_tables(svs)
        ensure_signup_schema(svs)
    with closing(sqlite3.connect(tmp_path / "db" / "users.sqlite")) as db:
        db.execute("""CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER,
            furnace_lv INTEGER, power INTEGER)""")
        db.execute("INSERT INTO users (fid, nickname, alliance) VALUES (7, 'Alice', '5')")
        db.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "alliance.sqlite")) as db:
        db.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
        db.execute("INSERT INTO alliance_list VALUES (5, 'Snow Wolves')")
        db.commit()


@pytest.fixture
def upcoming(monkeypatch):
    saturday = {"date": None}

    def calendar(guild_id, when):
        return saturday["date"] or REAL_CALENDAR(None, when)
    monkeypatch.setattr(mp, "next_battle_saturday", calendar)
    monkeypatch.setattr(signup, "next_battle_saturday", calendar)
    set_clock(monkeypatch, "2026-11-01 12:00")
    return saturday


def set_clock(monkeypatch, text: str) -> None:
    monkeypatch.setattr(mp, "utc_now", lambda: dt(text))
    monkeypatch.setattr(ml, "utc_now", lambda: dt(text))


@pytest.fixture
def cog(tmp_path, monkeypatch, upcoming):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    logged, announced = [], []

    async def log_change(guild_id, action_type, user, **details):
        logged.append((action_type, user.display_name, details))

    async def post_log(guild_id, embed, user=None, verb=None):
        if user is not None:
            mp.set_actor(embed, user, verb)
        announced.append(embed)
    cogs = {"MinisterSchedule": SimpleNamespace(log_change=log_change)}
    bot = SimpleNamespace(get_cog=cogs.get)
    post = mp.MinisterPost(bot)
    post.post_log = post_log
    archive = ma.MinisterArchive(bot)
    leaders = ml.MinisterLeaders(bot)
    cogs.update(MinisterPost=post, MinisterArchive=archive, MinisterLeaders=leaders)
    set_setting(leaders.svs_conn, GUILD, "mode", "fcfs")
    leaders.refreshed, leaders.logged, leaders.announced, leaders.panels = [], logged, announced, []

    async def refresh(guild_id, appointment_type):
        leaders.refreshed.append(appointment_type)
        return True

    async def refresh_panel(guild_id):
        leaders.panels.append(True)
        return True
    post.refresh_day_post = refresh
    leaders.refresh_panel = refresh_panel
    yield leaders
    post.close_connections()
    for db in (archive.svs_conn, archive.users_conn):
        db.close()


def run(coro):
    return asyncio.run(coro)


def archive_of(cog):
    return cog.bot.get_cog("MinisterArchive")


def book(cog, fid, day, time, alliance=0, tag=None):
    cog.svs_conn.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                         f"VALUES ({GUILD}, ?, ?, ?, ?, ?, 'button')", (fid, day, time, alliance, tag))
    cog.svs_conn.commit()


def archives(cog):
    return cog.svs_conn.execute("SELECT archive_id, archive_name, created_by_name FROM minister_archives").fetchall()


def test_archive_keeps_tag(cog):
    upsert_player(cog.svs_conn, 99, nickname="Outsider")
    book(cog, 99, "Research Day", "12:15", tag="SiR")
    archive_id = archive_of(cog).archive_now(GUILD, "SvS 2026-11-21", 1, "Admin")
    row = cog.svs_conn.execute("SELECT nickname, alliance_tag FROM minister_archive_appointments WHERE archive_id = ?",
                               (archive_id,)).fetchone()
    assert row == ("Outsider", "SiR")


def fill_cycle(cog):
    conn = cog.svs_conn
    book(cog, 7, "Research Day", "12:15", alliance=5)
    book(cog, 8, "Construction Day", "10:15")
    save_application(conn, GUILD, 9, "Research Day", 13, 20, {}, "button", NOW)
    conn.execute("UPDATE minister_applications SET flagged_time = '14:15' WHERE fid = 9")
    conn.execute(f"INSERT INTO minister_sheet_problems VALUES ({GUILD}, 'row1', 'bad id', '', '')")
    conn.commit()
    set_setting(conn, GUILD, "closed_days", '["Research Day"]')


def test_new_cycle_clears_bookings_applications_flags_and_closed_days(cog):
    signup.set_day_number(cog.svs_conn, GUILD, "Research Day", 2)
    conn = cog.svs_conn
    fill_cycle(cog)
    assert signup.new_cycle(conn, cog.users_conn, GUILD, None, NEXT_CYCLE, dt("2026-11-08 00:05")) == (None, 2)
    for table in ("appointments", "minister_applications", "minister_sheet_problems"):
        assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    assert closed_days(conn, GUILD) == [] and get_setting(conn, GUILD, "mode") == "fcfs"
    assert signup.day_number(conn, GUILD, "Research Day") is None


def cycle_state(cog):
    conn = cog.svs_conn
    keys = ("last_archived_saturday", "cycle_saturday", "cycle_started_at", "closed_days")
    return (archives(cog), conn.execute("SELECT fid, appointment_type, time FROM appointments ORDER BY fid").fetchall(),
            conn.execute("SELECT fid, appointment_type, flagged_time FROM minister_applications").fetchall(),
            conn.execute("SELECT COUNT(*) FROM minister_sheet_problems").fetchone()[0],
            [get_setting(conn, GUILD, key) for key in keys])


def fail_after_clearing(monkeypatch):
    clear = signup._clear_cycle_rows

    def clear_then_fail(conn, guild_id):
        clear(conn, guild_id)
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(signup, "_clear_cycle_rows", clear_then_fail)
    return clear


def test_failed_clear_rolls_the_whole_new_cycle_back(cog, monkeypatch):
    anchor(cog)
    fill_cycle(cog)
    before = cycle_state(cog)
    fail_after_clearing(monkeypatch)
    with pytest.raises(sqlite3.OperationalError):
        run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")))
    assert cycle_state(cog) == before
    assert before[0] == [] and before[1] and before[4][0] is None and before[4][1] == CYCLE.isoformat()
    assert cog.svs_conn.execute("SELECT COUNT(*) FROM minister_archive_appointments").fetchone()[0] == 0


def test_automatic_cycle_runs_again_after_a_failed_clear(cog, monkeypatch):
    set_setting(cog.svs_conn, GUILD, "archive_mode", "automatic")
    anchor(cog)
    fill_cycle(cog)
    clear = fail_after_clearing(monkeypatch)
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    assert archives(cog) == [] and archive_due(cog.svs_conn, GUILD, dt("2026-11-08 00:10")) == CYCLE
    monkeypatch.setattr(signup, "_clear_cycle_rows", clear)
    run(cog.cycle_tick(dt("2026-11-08 00:10")))
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"


def anchor(cog, saturday=CYCLE):
    set_setting(cog.svs_conn, GUILD, "cycle_saturday", saturday.isoformat())


def test_start_new_cycle_archives_clears_and_moves_the_cycle_on(cog):
    fill_cycle(cog)
    assert cog.post().battle_saturday(GUILD, dt("2026-11-01 12:00")) == CYCLE
    archive_id, name = run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")))
    assert name == "SvS 2026-11-07"
    assert archives(cog) == [(archive_id, "SvS 2026-11-07", "Automatic archive")]
    saved = cog.svs_conn.execute("""SELECT fid, appointment_type, time, nickname FROM minister_archive_appointments
                                    WHERE archive_id = ? ORDER BY fid""", (archive_id,)).fetchall()
    assert saved == [(7, "Research Day", "12:15", "Alice"), (8, "Construction Day", "10:15", "ID: 8")]
    for table in ("appointments", "minister_applications", "minister_sheet_problems"):
        assert cog.svs_conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    assert closed_days(cog.svs_conn, GUILD) == []
    assert get_setting(cog.svs_conn, GUILD, "cycle_started_at") == dt("2026-11-08 00:05").isoformat()
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"
    assert sorted(cog.refreshed) == sorted(DAYS) and cog.panels
    assert cog.announced and [entry[0] for entry in cog.logged] == ["archive_created", "clear_all"]


def test_start_new_cycle_without_bookings_saves_no_empty_archive(cog):
    anchor(cog)
    assert run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")))[0] is None
    assert archives(cog) == [] and get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"


def test_start_new_cycle_before_the_battle_keeps_the_sunday_archive(cog):
    anchor(cog)
    run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-04 09:00")))
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") is None
    book(cog, 7, "Research Day", "12:15", alliance=5)
    assert archive_due(cog.svs_conn, GUILD, dt("2026-11-08 00:05")) == CYCLE


def test_late_start_new_cycle_lands_on_a_future_cycle_in_one_press(cog):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    late = dt("2027-01-20 09:00")
    run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, late))
    upcoming = real_calendar(late)
    assert upcoming > date(2027, 1, 20)
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == upcoming.isoformat()
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == CYCLE.isoformat()
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    assert cog.day_state(GUILD, "Research Day", late).battle_saturday == upcoming


def test_start_new_cycle_on_saturday_afternoon_then_the_sunday_tick_does_nothing(cog):
    set_setting(cog.svs_conn, GUILD, "archive_mode", "automatic")
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-07 15:00")))
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"
    assert cog.day_state(GUILD, "Research Day", dt("2026-11-07 18:00")).battle_saturday == NEXT_CYCLE
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    assert len(archives(cog)) == 1 and get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"


def test_two_concurrent_new_cycles_make_one_archive(cog):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)

    async def both():
        return await asyncio.gather(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")),
                                    cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")))
    results = run(both())
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    assert sorted(archive_id is None for archive_id, _ in results) == [False, True]
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"


def test_posts_keep_the_cycle_date_after_saturday_noon(cog, upcoming, monkeypatch):
    book(cog, 7, "Research Day", "12:15", alliance=5)
    signup.set_day_number(cog.svs_conn, GUILD, "Research Day", 2)
    assert cog.day_state(GUILD, "Research Day").battle_saturday == CYCLE
    upcoming["date"] = NEXT_CYCLE
    monkeypatch.setattr(mp, "utc_now", lambda: dt("2026-11-07 13:00"))
    assert cog.day_state(GUILD, "Research Day").battle_saturday == CYCLE
    assert "Tue 3 Nov" in cog.post().day_title(GUILD, "Research Day", cog.day_state(GUILD, "Research Day").battle_saturday)


def test_sunday_automatic_archive_then_posts_show_the_next_cycle(cog):
    set_setting(cog.svs_conn, GUILD, "archive_mode", "automatic")
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    run(cog.cycle_tick(dt("2026-11-08 00:10")))
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    state = cog.day_state(GUILD, "Research Day", dt("2026-11-08 00:15"))
    assert state.battle_saturday == NEXT_CYCLE and not state.closed
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"
    assert "·" not in cog.post().day_title(GUILD, "Research Day", state.battle_saturday)
    signup.set_day_number(cog.svs_conn, GUILD, "Research Day", 5)
    assert "Fri 4 Dec" in cog.post().day_title(GUILD, "Research Day", state.battle_saturday)
    assert archive_due(cog.svs_conn, GUILD, dt("2026-11-20 09:00")) is None
    book(cog, 8, "Research Day", "13:15", alliance=5)
    assert archive_due(cog.svs_conn, GUILD, dt("2026-12-06 00:05")) == NEXT_CYCLE


def test_manual_mode_never_auto_archives(cog):
    set_setting(cog.svs_conn, GUILD, "archive_mode", "manual")
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    assert archives(cog) == []
    assert cog.svs_conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 1


def test_loop_refreshes_a_post_when_its_closed_state_flips(cog):
    anchor(cog)
    signup.set_day_number(cog.svs_conn, GUILD, "Research Day", 2)
    run(cog.cycle_tick(dt("2026-11-02 23:55")))
    assert cog.refreshed == []
    run(cog.cycle_tick(dt("2026-11-03 00:00")))
    assert cog.refreshed == ["Research Day"]
    run(cog.cycle_tick(dt("2026-11-03 00:05")))
    assert cog.refreshed == ["Research Day"]


@pytest.mark.parametrize("problem, level", [
    (RuntimeError("boom"), "ERROR"),
    (asyncio.TimeoutError("boom"), "WARNING"),
    (discord.HTTPException(SimpleNamespace(status=503, reason="boom"), "boom"), "WARNING"),
])
def test_loop_logs_problems_and_keeps_running(cog, monkeypatch, caplog, problem, level):
    def broken(*args):
        raise problem
    monkeypatch.setattr(ml, "archive_due", broken)
    set_setting(cog.svs_conn, GUILD, "archive_mode", "automatic")
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    logged = [record for record in caplog.records if "cycle check" in record.message]
    assert [record.levelname for record in logged] == [level]
    if level == "ERROR":
        assert "RuntimeError" in logged[0].message


# --- Event Archive menu -------------------------------------------------------------------------


class FakeInteraction:
    def __init__(self):
        self.user = SimpleNamespace(id=1, display_name="Tester", roles=[], avatar=None)
        self.guild = SimpleNamespace(id=GUILD)
        self.response = SimpleNamespace(sent=None, deferred=False, is_done=lambda: self.response.deferred)
        self.followup = SimpleNamespace(sent=None)
        self.edited, self.deleted = None, False

        async def send_message(**kwargs):
            self.response.sent = kwargs

        async def defer(**kwargs):
            self.response.deferred = True

        async def send(*args, **kwargs):
            self.followup.sent = kwargs
        self.response.send_message, self.response.defer, self.followup.send = send_message, defer, send

    async def edit_original_response(self, **kwargs):
        self.edited = kwargs

    async def delete_original_response(self):
        self.deleted = True


def test_event_archive_default_name_uses_the_cycle(cog):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    assert archive_of(cog).default_archive_name(GUILD) == "SvS 2026-11-07"


def test_event_archive_save_then_clear_moves_the_cycle_on(cog, monkeypatch):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    set_clock(monkeypatch, "2026-11-08 09:00")
    archive = archive_of(cog)
    saving, clearing = FakeInteraction(), FakeInteraction()
    run(archive.save_current_schedule(saving, "SvS 2026-11-07"))
    assert saving.followup.sent is None and "Archive Created" in saving.edited["embed"].title
    assert isinstance(saving.edited["view"], ma.ClearAfterSaveView) and saving.edited["content"] is None
    assert [item.label for item in saving.edited["view"].children] == ["Yes, Clear All", "No, Keep Appointments"]
    archive_id = archives(cog)[0][0]
    run(archive.clear_all_after_archive(clearing, archive_id))
    assert clearing.followup.sent is None and isinstance(clearing.edited["view"], ma.ArchiveMenuView)
    assert "SvS 2026-11-07" in clearing.edited["embed"].description
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"]
    assert cog.svs_conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    assert get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"
    assert sorted(cog.refreshed) == sorted(DAYS)


def test_event_archive_save_stops_a_duplicate_automatic_archive(cog, monkeypatch):
    set_setting(cog.svs_conn, GUILD, "archive_mode", "automatic")
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    set_clock(monkeypatch, "2026-11-08 00:02")
    archive = archive_of(cog)
    saving = FakeInteraction()
    run(archive.save_current_schedule(saving, "SvS 2026-11-07"))
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") == "2026-11-07"
    run(cog.cycle_tick(dt("2026-11-08 00:05")))
    assert len(archives(cog)) == 1
    assert cog.svs_conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 1
    run(archive.clear_all_after_archive(FakeInteraction(), archives(cog)[0][0]))
    assert len(archives(cog)) == 1 and get_setting(cog.svs_conn, GUILD, "cycle_saturday") == "2026-12-05"


def test_event_archive_save_before_the_battle_leaves_the_cycle_open(cog, monkeypatch):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    set_clock(monkeypatch, "2026-11-04 09:00")
    run(archive_of(cog).save_current_schedule(FakeInteraction(), "Mid-week"))
    assert get_setting(cog.svs_conn, GUILD, "last_archived_saturday") is None


# --- Start New Cycle on the leaders' panel --------------------------------------------------------


def _button(view, label):
    return next(item for item in view.children if getattr(item, "label", None) == label)


@pytest.fixture
def bot_admin(monkeypatch):
    monkeypatch.setattr(ml, "is_bot_admin", lambda member: True)


def test_panel_start_new_cycle_confirms_privately_then_closes_the_confirm(cog, monkeypatch, bot_admin):
    book(cog, 7, "Research Day", "12:15", alliance=5)
    anchor(cog)
    set_clock(monkeypatch, "2026-11-08 00:05")

    async def flow():
        panel = ml.LeadersPanelView(cog, sheet=False)
        clicked = FakeInteraction()
        await _button(panel, "Start New Cycle").callback(clicked)
        confirm = clicked.response.sent["view"]
        pressed = FakeInteraction()
        await _button(confirm, "Start New Cycle").callback(pressed)
        return clicked, pressed
    clicked, pressed = run(flow())
    assert clicked.response.sent["ephemeral"] and isinstance(clicked.response.sent["view"], ml.NewCycleConfirmView)
    assert not pressed.deleted and clicked.edited is None
    assert pressed.edited["view"] is None and pressed.edited["content"] is None
    assert "Event Archive as **SvS 2026-11-07**" in pressed.edited["embed"].description
    assert [name for _, name, _ in archives(cog)] == ["SvS 2026-11-07"] and cog.panels


def test_menu_start_new_cycle_updates_the_parent_screen(cog, bot_admin):

    async def back(interaction):
        pass

    async def flow():
        days = ml.LeaderDaysView(cog, GUILD, back)
        clicked = FakeInteraction()
        await _button(days, "Start New Cycle").callback(clicked)
        confirm = clicked.followup.sent["view"]
        pressed = FakeInteraction()
        await _button(confirm, "Cancel").callback(FakeInteraction())
        await _button(confirm, "Start New Cycle").callback(pressed)
        return clicked, pressed
    clicked, pressed = run(flow())
    assert clicked.followup.sent["ephemeral"] and pressed.deleted
    assert "no bookings to save" in clicked.edited["embed"].description
    assert isinstance(clicked.edited["view"], ml.LeaderDaysView)


def test_start_new_cycle_refuses_leaders_who_are_not_bot_admins(cog, monkeypatch):
    monkeypatch.setattr(ml, "is_bot_admin", lambda member: False)
    book(cog, 7, "Research Day", "12:15", alliance=5)

    async def flow():
        clicked = FakeInteraction()
        await _button(ml.LeadersPanelView(cog, sheet=False), "Start New Cycle").callback(clicked)
        pressed = FakeInteraction()
        await _button(ml.NewCycleConfirmView(cog, GUILD, None, None), "Start New Cycle").callback(pressed)
        return clicked, pressed
    clicked, pressed = run(flow())
    for interaction in (clicked, pressed):
        sent = interaction.response.sent
        assert sent["ephemeral"] and "Global Admins and Server Admins" in sent["embed"].description
    assert archives(cog) == [] and cog.svs_conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 1


@pytest.mark.parametrize("is_global,tier,role_server,allowed", [
    (True, "global", False, True),
    (False, "server", False, True),
    (False, "alliance", False, False),
    (False, "alliance", True, True),
    (False, "none", False, False),
])
def test_bot_admin_means_global_or_server_admin(monkeypatch, is_global, tier, role_server, allowed):
    monkeypatch.setattr(ml.PermissionManager, "is_admin", staticmethod(lambda user_id: (tier != "none", is_global)))
    monkeypatch.setattr(ml.PermissionManager, "get_tier", staticmethod(lambda user_id: tier))
    monkeypatch.setattr(ml.PermissionManager, "resolve_member_roles",
                        staticmethod(lambda role_ids: {"server": role_server}))
    member = SimpleNamespace(id=1, roles=[SimpleNamespace(id=9)])
    assert ml.is_bot_admin(member) is allowed


def test_new_cycle_confirm_names_the_archive(cog):
    anchor(cog)

    async def make():
        return ml.NewCycleConfirmView(cog, GUILD, None, None)
    view = run(make())
    text = view.build_embed().description
    assert "Event Archive" in text and "SvS 2026-11-07" in text
    assert view.timeout == ml.confirm_timeout()


def test_new_cycle_confirm_says_when_the_event_has_not_started(cog, monkeypatch):
    anchor(cog)

    async def make():
        return ml.NewCycleConfirmView(cog, GUILD, None, None)
    before = run(make()).build_embed().description
    assert "hasn't started yet" in before and "Sat 7 Nov" in before
    set_clock(monkeypatch, "2026-11-07 23:00")
    after = run(make()).build_embed().description
    assert "hasn't started" not in after and "start fresh for the next" in after


def test_new_cycle_stores_when_it_started(cog):
    anchor(cog)
    book(cog, 7, "Research Day", "12:15", alliance=5)
    run(cog.start_new_cycle(GUILD, ml.AUTOMATIC_ACTOR, dt("2026-11-08 00:05")))
    assert get_setting(cog.svs_conn, GUILD, "cycle_started_at") == dt("2026-11-08 00:05").isoformat()


def test_resync_of_an_empty_frozen_cycle_starts_a_fresh_cycle_state(conn):
    conn.execute("DELETE FROM appointments")
    set_setting(conn, GUILD, "cycle_saturday", CYCLE.isoformat())
    set_setting(conn, GUILD, "closed_days", '["Research Day"]')
    later = dt("2026-12-20 09:00")
    assert current_cycle(conn, GUILD, later, real_calendar) == real_calendar(later)
    assert get_setting(conn, GUILD, "cycle_started_at") == later.isoformat() and closed_days(conn, GUILD) == []


def test_moving_reference_date_before_the_battle_keeps_the_cycle_clock(conn, monkeypatch):
    set_setting(conn, GUILD, "cycle_started_at", "2026-11-01T00:00:00+00:00")
    monkeypatch.setattr(signup, "next_battle_saturday", lambda guild_id, when: date(2026, 11, 28))
    archive_due(conn, GUILD, dt("2026-11-18 09:00"))
    assert get_setting(conn, GUILD, "cycle_saturday") == "2026-11-28"
    assert get_setting(conn, GUILD, "cycle_started_at") == "2026-11-01T00:00:00+00:00"
