"""Booking from the menu must never lose a member's existing appointment, and the lists and logs
show the same names and tags everywhere.
"""
import asyncio
import importlib
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from harness import make_player_sync_dbs

GUILD = 1
USER = SimpleNamespace(id=7, display_name="Admin")

mm = importlib.import_module("cogs.minister_menu")
ms = importlib.import_module("cogs.minister_schedule")
ma = importlib.import_module("cogs.minister_archive")
mp = importlib.import_module("cogs.minister_post")
member_edit = importlib.import_module("cogs.alliance_member_edit")
signup = importlib.import_module("cogs.minister_signup")


def _dbs():
    svs = sqlite3.connect(":memory:")
    svs.execute("""CREATE TABLE appointments (
        fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
        PRIMARY KEY (fid, appointment_type))""")
    signup.scope_minister_tables(svs)
    signup.ensure_signup_schema(svs)

    users = sqlite3.connect(":memory:")
    users.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance INTEGER)")
    users.executemany("INSERT INTO users VALUES (?,?,?)",
                      [(1, "Alice", 5), (2, "Bob", 5)])
    users.commit()

    alliance = sqlite3.connect(":memory:")
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
    alliance.execute("INSERT INTO alliance_list VALUES (5, 'TestAlli')")
    alliance.commit()
    return svs, users, alliance


def _log_post(svs, users, alliance):
    post = mp.MinisterPost.__new__(mp.MinisterPost)
    post.svs_conn, post.users_conn, post.alliance_conn = svs, users, alliance
    post.logged, post.changes = [], []

    async def log_change(guild_id, action_type, user, **details):
        post.changes.append(details)

    async def send_log(guild_id, title, text, *_, **__):
        post.logged.append(text)

    async def refresh_days(guild_id, days):
        return True
    post.send_log, post.refresh_days = send_log, refresh_days
    post.bot = SimpleNamespace(get_cog=lambda name: SimpleNamespace(log_change=log_change))
    return post


def _mk_cog(svs, users, alliance):
    """The menu cog, and the post cog that keeps what was logged."""
    cog = mm.MinisterMenu.__new__(mm.MinisterMenu)
    cog.svs_conn, cog.users_conn, cog.alliance_conn = svs, users, alliance
    post = _log_post(svs, users, alliance)
    cog.bot = SimpleNamespace(get_cog=lambda name: post)
    return cog, post


def _add(svs, fid, time, alliance=5, tag=None, source=None):
    svs.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                "VALUES (?, ?, 'Construction', ?, ?, ?, ?)", (GUILD, fid, time, alliance, tag, source))
    svs.commit()


def _times(svs, fid=1):
    return svs.execute("SELECT time FROM appointments WHERE fid = ? AND appointment_type = 'Construction'", (fid,)).fetchall()


def _book(cog, time, fid=1):
    return asyncio.run(cog.book(USER, GUILD, "Construction", fid, time))


def _remove(cog, time, fid=1):
    return asyncio.run(cog.remove_booking(USER, GUILD, "Construction", fid, time))


def test_conflict_on_reschedule_keeps_old_booking():
    svs, users, alliance = _dbs()
    _add(svs, 1, "10:00")
    _add(svs, 2, "14:00")
    cog, post = _mk_cog(svs, users, alliance)
    notice = _book(cog, "14:00")
    assert "14:00 was just taken" in notice and post.logged == []
    # The next commit on svs_conn must not flush a leftover DELETE.
    svs.commit()
    assert _times(svs) == [("10:00",)], "conflict must leave the old booking untouched"


def test_reschedule_moves_booking():
    svs, users, alliance = _dbs()
    _add(svs, 1, "10:00")
    cog, _ = _mk_cog(svs, users, alliance)
    assert "Moved Alice from 10:00 to 11:00." in _book(cog, "11:00")
    assert _times(svs) == [("11:00",)], "old slot must be replaced by the new one"


def test_generate_time_list_survives_deleted_account():
    """A booked FID with no stored nickname must still render (by ID),
    not crash the whole list."""
    svs, users, alliance = _dbs()
    svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT, context_id INTEGER)")
    svs.commit()

    cog = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    cog.svs_conn, cog.users_conn = svs, users
    cog.svs_cursor = svs.cursor()
    cog.users_cursor = users.cursor()
    cog.alliance_conn = alliance

    time_list = cog.generate_time_list(GUILD, {"00:00": (123, 5, None)})

    joined = "\n".join(time_list)
    assert "123" in joined


# --- Player Sync in the minister menus ------------------------------------------------------

@pytest.fixture
def sync_dbs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    make_player_sync_dbs(tmp_path)


def _stored_user(fid, avatar_url=None):
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        conn.execute("INSERT INTO users (fid, nickname, avatar_url) VALUES (?, 'N', ?)", (fid, avatar_url))
        conn.commit()


def test_log_avatar_uses_the_synced_picture(sync_dbs):
    _stored_user(5, "https://i.example.com/5.png")
    assert asyncio.run(member_edit.log_avatar_url(5)) == "https://i.example.com/5.png"


def test_log_avatar_falls_back_to_the_default(sync_dbs):
    _stored_user(6)
    assert asyncio.run(member_edit.log_avatar_url(6)) == member_edit.DEFAULT_LOG_AVATAR
    assert asyncio.run(member_edit.log_avatar_url(404)) == member_edit.DEFAULT_LOG_AVATAR


def test_log_avatar_falls_back_when_the_database_errors(sync_dbs, monkeypatch):
    def broken(fid):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(member_edit, "_stored_avatar_url", broken)
    assert asyncio.run(member_edit.log_avatar_url(5)) == member_edit.DEFAULT_LOG_AVATAR


@pytest.mark.parametrize("enabled, name_field, expected", [
    (True, "nickname", "Player Sync fills them in"),
    (True, "", "Manually set"),
    (False, "nickname", "Manually set"),
])
def test_names_guide_promises_names_only_when_auto_sync_fills_them(sync_dbs, enabled, name_field, expected):
    from cogs import alliance_api_sync as sync
    sync.save_setting("profile", {"base_url": "https://api.example", "player_path": "/p/{id}",
                       "fields": {"name": name_field, "level": "lv"}})
    sync.save_setting("enabled", enabled)
    assert expected in asyncio.run(mm.update_names_guide())


def test_reschedule_keeps_tag_and_source():
    svs, users, alliance = _dbs()
    _add(svs, 1, "10:00", tag="SiR", source="button")
    cog, _ = _mk_cog(svs, users, alliance)
    _book(cog, "11:00")
    row = svs.execute("SELECT time, alliance_tag, source FROM appointments WHERE fid=1").fetchone()
    assert row == ("11:00", "SiR", "button")


def _schedule_cog(svs, users, alliance):
    svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT, context_id INTEGER)")
    svs.commit()
    cog = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    cog.svs_conn, cog.users_conn = svs, users
    cog.svs_cursor = svs.cursor()
    cog.users_cursor = users.cursor()
    cog.alliance_conn = alliance
    return cog


def test_minister_list_shows_signup_only_player_by_name_and_tag():
    svs, users, alliance = _dbs()
    signup.upsert_player(svs, 99, nickname="Outsider", alliance_tag="ABC")
    cog = _schedule_cog(svs, users, alliance)

    time_list = cog.generate_time_list(GUILD, {"00:00": (99, 0, None), "00:30": (1, 5, None)})

    assert time_list[0] == "`00:00` - [ABC] \u202aOutsider\u202c - 99"
    assert time_list[1] == "`00:30` - [TestAlli] \u202aAlice\u202c - 1"
    assert "Unknown" not in " ".join(time_list)


def test_minister_list_without_tag_or_alliance_shows_no_label():
    svs, users, alliance = _dbs()
    signup.upsert_player(svs, 99, nickname="Outsider")
    cog = _schedule_cog(svs, users, alliance)

    time_list = cog.generate_time_list(GUILD, {"00:00": (99, 0, None)})

    assert time_list[0] == "`00:00` - \u202aOutsider\u202c - 99"


def test_archive_save_keeps_signup_names_and_tags(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/svs.sqlite")) as svs:
        svs.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
            alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
        svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
        signup.scope_minister_tables(svs)
        signup.ensure_signup_schema(svs)
        signup.upsert_player(svs, 99, nickname="Outsider", alliance_tag="ABC")
        svs.execute(f"INSERT INTO appointments VALUES ({GUILD}, 99, 'Research Day', '12:15', 0, NULL, 'button')")
        svs.execute(f"INSERT INTO appointments VALUES ({GUILD}, 1, 'Research Day', '12:45', 5, 'SiR', NULL)")
        svs.commit()
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        db.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance INTEGER)")
        db.execute("INSERT INTO users VALUES (1, 'Alice', 5)")
        db.commit()
    cog = ma.MinisterArchive(SimpleNamespace(get_cog=lambda name: None))
    sent = []

    async def followup_send(*a, **k):
        sent.append(k)

    async def defer(**k):
        return None
    edited = []

    async def edit_original_response(**k):
        edited.append(k)
    inter = SimpleNamespace(guild=SimpleNamespace(id=GUILD), response=SimpleNamespace(defer=defer, is_done=lambda: True),
                            followup=SimpleNamespace(send=followup_send), edit_original_response=edit_original_response,
                            user=SimpleNamespace(id=7, display_name="Admin"))
    try:
        asyncio.run(cog.save_current_schedule(inter, "SvS 2026-11-21"))
        rows = cog.svs_conn.execute(
            "SELECT fid, nickname, alliance_tag FROM minister_archive_appointments ORDER BY fid").fetchall()
    finally:
        cog.svs_conn.close()
        cog.users_conn.close()
    assert rows == [(1, "Alice", "SiR"), (99, "Outsider", "ABC")]
    assert not sent and edited and edited[0]["content"] is None


# --- Shared display helpers in the admin logs -----------------------------------------------


def test_booking_log_uses_shared_name_and_tag():
    svs, users, alliance = _dbs()
    cog, post = _mk_cog(svs, users, alliance)
    assert "Booked Alice at 11:00." in _book(cog, "11:00")
    assert post.logged == ["[TestAlli] Alice (1) at 11:00"]
    assert post.changes[0]["alliance_name"] == "TestAlli"


def test_removing_works_for_signup_only_player():
    svs, users, alliance = _dbs()
    signup.upsert_player(svs, 99, nickname="Outsider", alliance_tag="ABC")
    _add(svs, 99, "10:00", alliance=0, tag="ABC")
    cog, post = _mk_cog(svs, users, alliance)
    assert "Removed Outsider from 10:00." in _remove(cog, "10:00", fid=99)
    assert _times(svs, 99) == []
    assert post.logged == ["[ABC] Outsider (99) was at 10:00"]
    assert post.changes[0]["nickname"] == "Outsider" and post.changes[0]["old_time"] == "10:00"


def test_minister_list_prefers_the_booking_tag():
    svs, users, alliance = _dbs()
    signup.upsert_player(svs, 99, nickname="Outsider", alliance_tag="OLD")
    cog = _schedule_cog(svs, users, alliance)
    time_list = cog.generate_time_list(GUILD, {"00:00": (99, 0, "NEW")})
    assert time_list[0] == "`00:00` - [NEW] \u202aOutsider\u202c - 99"


def test_alliance_name_helper():
    _, _, alliance = _dbs()
    assert signup.alliance_name(alliance, 5) == "TestAlli"
    assert signup.alliance_name(alliance, 0) is None and signup.alliance_name(alliance, 77) is None


def test_list_and_day_post_agree_tag_before_alliance_name():
    svs, users, alliance = _dbs()
    cog = _schedule_cog(svs, users, alliance)
    signup.upsert_player(svs, 1, alliance_tag="SIR")
    time_list = cog.generate_time_list(GUILD, {"00:00": (1, 5, None), "00:30": (2, 5, None)})
    assert time_list[0].startswith("`00:00` - [SIR]") and time_list[1].startswith("`00:30` - [TestAlli]")
    assert signup.slot_label("TestAlli", "SIR") == "[SIR]"


def test_minister_add_tag_is_checked_or_falls_back_to_the_stored_one():
    svs, _, _ = _dbs()
    signup.upsert_player(svs, 1, alliance_tag="SIR")
    assert ms.booking_tag(svs, 1, " [abc] ") == "abc"
    assert ms.booking_tag(svs, 1, "") == "SIR" and ms.booking_tag(svs, 1, None) == "SIR"
    assert ms.booking_tag(svs, 2, None) is None
    with pytest.raises(ValueError):
        ms.booking_tag(svs, 1, "toolong")


# --- Archive screens, Update Names, Clear and the Apply draft -----------------------------------


def test_archive_lines_use_the_tag_and_skip_unknown_alliances():
    _, _, alliance = _dbs()
    assert ma.archive_line(alliance, ("12:15", 99, "Outsider", 0, None)) == "`12:15` - ‪Outsider‬ - 99"
    assert ma.archive_line(alliance, ("12:30", 99, "Outsider", 0, "SiR")) == "`12:30` - [SiR] ‪Outsider‬ - 99"
    assert ma.archive_line(alliance, ("12:45", 1, "Alice", 5, None)) == "`12:45` - [TestAlli] ‪Alice‬ - 1"


def test_archive_screen_reads_the_stored_tag(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/svs.sqlite")) as svs:
        svs.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
            alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
        svs.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
        signup.scope_minister_tables(svs)
        signup.ensure_signup_schema(svs)
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        db.execute("CREATE TABLE users (fid INTEGER, nickname TEXT, alliance INTEGER)")
        db.commit()
    cog = ma.MinisterArchive(SimpleNamespace(get_cog=lambda name: None))
    try:
        cog.svs_conn.execute("INSERT INTO minister_archive_appointments VALUES (1, 99, 'Research Day', '12:15', 0, "
                             "'Outsider', 'SiR')")
        assert cog.archive_rows(1, "Research Day") == [("12:15", 99, "Outsider", 0, "SiR")]
    finally:
        cog.svs_conn.close()
        cog.users_conn.close()


def test_update_names_saves_signup_only_players(sync_dbs, monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "get_admin_alliance_ids", staticmethod(lambda user_id, guild_id: ([], True)))
    svs, users, alliance = _dbs()
    _stored_user(1)
    cog, _ = _mk_cog(svs, users, alliance)
    cog.users_conn = sqlite3.connect("db/users.sqlite")
    _add(svs, 99, "10:00", alliance=0)
    signup.save_application(svs, GUILD, 98, "Research Day", 0, 24, {}, "button", "2026-11-15T12:00:00")
    notice = cog.save_names(GUILD, "Construction", "99, Outsider\n98, Applicant\n55, Stranger\n1, Alice\nnonsense", 7)
    assert signup.get_player(svs, 99)["nickname"] == "Outsider"
    assert signup.get_player(svs, 98)["nickname"] == "Applicant"
    assert signup.get_player(svs, 55) is None and signup.get_player(svs, 1) is None
    assert "Updated 3 names" in notice and "Skipped 1 line" in notice and "weren't saved: 55" in notice
    cog.users_conn.close()


def test_clearing_a_day_from_the_settings_removes_its_bookings():
    svs, users, alliance = _dbs()
    _add(svs, 1, "10:00")
    cog = _schedule_cog(svs, users, alliance)
    post = _log_post(svs, users, alliance)
    cog.bot = SimpleNamespace(get_cog=lambda name: post)
    assert asyncio.run(cog.clear_day(GUILD, "Construction", USER)) == 1
    assert _times(svs) == [] and "10:00" in post.logged[0]


def _applicant(svs, fid, draft):
    signup.save_application(svs, GUILD, fid, "Construction", 0, 24, {}, "button", "2026-11-15T12:00:00")
    svs.execute("UPDATE minister_applications SET draft_time = ? WHERE fid = ?", (draft, fid))
    svs.commit()


def _draft(svs, fid):
    return svs.execute("SELECT draft_time FROM minister_applications WHERE fid = ?", (fid,)).fetchone()[0]


def test_menu_booking_keeps_the_applicant_draft_in_step():
    svs, users, alliance = _dbs()
    _applicant(svs, 1, "09:00")
    cog, _ = _mk_cog(svs, users, alliance)
    _book(cog, "11:00")
    assert _draft(svs, 1) == "11:00"


def test_minister_add_booking_keeps_the_applicant_draft_in_step():
    svs, users, alliance = _dbs()
    _applicant(svs, 1, None)
    cog = _schedule_cog(svs, users, alliance)
    cog.book_for_leader(GUILD, 1, "Construction", "11:00", 5, "SiR")
    assert svs.execute("SELECT time, alliance_tag, source FROM appointments WHERE fid = 1").fetchone() == \
        ("11:00", "SiR", ms.LEADER_SOURCE)
    assert _draft(svs, 1) == "11:00" and signup.player_tag(svs, 1) == "SiR"


def test_removing_is_refused_when_the_player_moved_meanwhile():
    svs, users, alliance = _dbs()
    _add(svs, 1, "11:00")
    cog, post = _mk_cog(svs, users, alliance)
    assert "Alice is no longer at 10:00" in _remove(cog, "10:00")
    assert _times(svs) == [("11:00",)] and post.logged == [] and post.changes == []


def test_time_suggestions_follow_what_is_typed(monkeypatch):
    cog = _schedule_cog(*_dbs())
    monkeypatch.setattr(ms, "picked_day", lambda interaction: "Construction Day")
    monkeypatch.setattr(ms, "day_slots", lambda conn, guild_id: ["01:00", "09:30", "10:00", "10:30", "19:00"])

    def suggested(typed):
        interaction = SimpleNamespace(guild=SimpleNamespace(id=GUILD))
        return [choice.value for choice in asyncio.run(cog.time_autocomplete(interaction, typed))]
    assert suggested("10") == ["10:00", "10:30"]
    assert suggested("1") == ["01:00", "10:00", "10:30", "19:00"]
    assert suggested("9:3") == ["09:30"]
    assert suggested("10:30") == ["10:30"]
