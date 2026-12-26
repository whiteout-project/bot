"""One test for each bug of the December 2026 bug hunt that a small test can show."""
import asyncio
import sqlite3
import types
from contextlib import closing

import pytest

from cogs import alliance as alliances
from cogs.permission_handler import PermissionManager as PM


def run(database, *statements):
    with closing(sqlite3.connect(f"db/{database}.sqlite")) as conn, conn:
        return [conn.execute(*([s] if isinstance(s, str) else s)).fetchall() for s in statements][-1]


@pytest.fixture
def db(tmp_path, monkeypatch):
    """Empty databases with the tables an alliance touches, made like an old install: no AUTOINCREMENT or UNIQUE."""
    (tmp_path / "db").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(PM, "_admin_cache", None)
    PM._bust_role_cache()
    run("alliance",
        "CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT, discord_server_id INTEGER, "
        "kid INTEGER, state_locked INTEGER DEFAULT 0, multistate INTEGER DEFAULT 0)",
        "CREATE TABLE alliancesettings (alliance_id INTEGER PRIMARY KEY, channel_id INTEGER, interval INTEGER)")
    run("settings",
        "CREATE TABLE admin (id INTEGER PRIMARY KEY, is_initial INTEGER, is_owner INTEGER DEFAULT 0)",
        "CREATE TABLE adminserver (admin INTEGER, alliances_id INTEGER, PRIMARY KEY (admin, alliances_id))",
        "CREATE TABLE admin_role (role_id INTEGER PRIMARY KEY, guild_id INTEGER, is_initial INTEGER)",
        "CREATE TABLE adminserver_role (role_id INTEGER, alliances_id INTEGER)",
        "CREATE TABLE alliance_logs (alliance_id INTEGER, channel_id INTEGER)")
    run("giftcode", "CREATE TABLE giftcodecontrol (alliance_id INTEGER, status INTEGER)",
        "CREATE TABLE giftcode_channel (alliance_id INTEGER, channel_id INTEGER)")
    run("id_channel", "CREATE TABLE id_channels (alliance_id INTEGER, channel_id INTEGER, info_message_id INTEGER)")
    run("users", "CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER)")
    yield
    PM._admin_cache = None
    PM._bust_role_cache()


# ── Alliances and permissions ─────────────────────────────────────────────

def test_deleting_an_alliance_never_promotes_its_admins(db):
    first, second = (alliances.create_alliance(name, 1, None) for name in ("One", "Two"))
    run("settings", "INSERT INTO admin VALUES (1, 1, 1), (2, 0, 0), (3, 0, 0), (4, 0, 0)",
        ("INSERT INTO adminserver VALUES (1, ?), (2, ?), (3, ?), (3, ?)", (first, first, first, second)),
        "INSERT INTO admin_role VALUES (70, 1, 0), (71, 1, 0)",
        ("INSERT INTO adminserver_role VALUES (70, ?), (71, ?)", (first, second)))
    alliances.delete_alliance_data(first)
    assert run("settings", "SELECT id FROM admin") == [(1,), (3,), (4,)]  # 4 already was a Server Admin
    assert run("settings", "SELECT role_id FROM admin_role") == [(71,)]
    assert PM.get_admin_alliance_ids(2, 1) == ([], False)
    assert PM.get_admin_alliance_ids(3, 1) == ([second], False)


def test_a_new_alliance_gets_no_id_with_leftovers(db):
    first = alliances.create_alliance("One", 1, None)
    run("attendance", "CREATE TABLE attendance_records (alliance_id INTEGER)",
        ("INSERT INTO attendance_records VALUES (?)", (first,)))
    alliances.delete_alliance_data(first)
    assert alliances.create_alliance("Two", 1, None) > first


def test_two_alliances_cant_have_the_same_name(db):
    alliances.create_alliance("One", 1, None)
    second = alliances.create_alliance("Two", 1, None)
    with pytest.raises(sqlite3.IntegrityError):
        alliances.create_alliance("One", 1, None)
    with pytest.raises(sqlite3.IntegrityError):
        alliances.rename_alliance(second, "One")
    alliances.rename_alliance(second, "Two")


def test_js_import_never_adds_or_takes_permissions(db):
    from cogs import bot_backup_import as js_import
    js = sqlite3.connect(":memory:")
    js.row_factory = sqlite3.Row
    js.execute("CREATE TABLE admins (user_id TEXT, alliances TEXT, is_owner INTEGER)")
    js.executemany("INSERT INTO admins VALUES (?, ?, 0)", [("5", "[9]"), ("6", "[1]"), ("7", "[1]")])
    run("settings", "INSERT INTO admin VALUES (7, 0, 0)")
    stats = dict.fromkeys(js_import.STAT_KEYS, 0)
    with closing(sqlite3.connect("db/settings.sqlite")) as conn, conn:
        js_import._import_admins(js, conn, {1: 30}, stats)
    assert run("settings", "SELECT id FROM admin") == [(6,), (7,)]
    assert run("settings", "SELECT * FROM adminserver") == [(6, 30)]
    assert (stats["admins_imported"], stats["admins_skipped"]) == (1, 1)


# ── Restart and update ────────────────────────────────────────────────────

def test_update_and_restart_installs_without_asking(monkeypatch):
    from cogs import bot_restart
    monkeypatch.setattr(bot_restart.sys, "platform", "linux")
    monkeypatch.setattr(bot_restart.os, "execl", lambda *args: None)
    monkeypatch.setenv(bot_restart.UPDATE_NOW, "")
    monkeypatch.delenv(bot_restart.UPDATE_NOW)
    bot_restart.restart_process()
    assert bot_restart.UPDATE_NOW not in bot_restart.os.environ
    bot_restart.restart_process(allow_update=True)
    assert bot_restart.os.environ[bot_restart.UPDATE_NOW] == "1"


@pytest.mark.skipif("sys.platform == 'win32'")
@pytest.mark.parametrize("then, now, started", [("2", "2", "--v3"), ("", "", "--v3"), ("2", "3", "--v3"),
                                                ("3", "2", "--v2")])
def test_docker_keeps_the_version_picked_in_the_bot(monkeypatch, tmp_path, then, now, started):
    import os
    import pathlib
    import subprocess
    from cogs import bot_restart
    (tmp_path / "db").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(bot_restart.os, "execl", lambda *args: None)
    monkeypatch.setattr(bot_restart, "is_container", lambda: True)
    monkeypatch.setenv("BOT_VERSION", then)
    bot_restart.restart_process(major=3)
    script = (pathlib.Path(__file__).parents[1] / "docker/bootstrap.sh").read_text()
    script = script.replace("cd /app", f"cd {tmp_path}").replace("python main.py", "echo ran")
    out = subprocess.run(["sh", "-c", script], capture_output=True, text=True,
                         env={**os.environ, "BOT_VERSION": now, "DISCORD_BOT_TOKEN": "x"}).stdout
    assert out.splitlines()[-1].split() == ["ran", "--autoupdate", started]


# ── Menus ─────────────────────────────────────────────────────────────────

def test_an_answered_orphan_group_never_turns_into_everyone(db, monkeypatch):
    from cogs.bot_startup import OrphanView
    run("users", "INSERT INTO users VALUES (1, 'A', '8', NULL), (2, 'B', '9', NULL)")
    orphans = {"8": [(1, "A")], "9": [(2, "B")]}
    view = OrphanView(types.SimpleNamespace(orphan_resolution=None), orphans)
    view.group = "8"
    view._build()

    async def nothing(*args, **kwargs):
        pass
    monkeypatch.setattr(view, "refresh", nothing)
    del orphans["8"]  # another admin handled it
    interaction = types.SimpleNamespace(data={"values": ["5"]})
    monkeypatch.setattr(PM, "list_alliances", staticmethod(lambda: [(5, "Five")]))
    asyncio.run(view._on_move(interaction))
    assert run("users", "SELECT alliance FROM users") == [("8",), ("9",)]


# ── Bear trap ─────────────────────────────────────────────────────────────

def bear_review(saved_hunts):
    from cogs.bear_track import BearHuntReviewView

    def load(alliance_id, date, trap):
        return saved_hunts.get((date, trap), (None, []))
    cog = types.SimpleNamespace(get_bear_settings=lambda alliance_id: {})
    return BearHuntReviewView(
        cog=cog, data_submit=types.SimpleNamespace(_load_existing_hunt=load),
        hunt_meta={"date": "2026-12-01", "hunting_trap": 1, "rallies": 5, "total_damage": 9, "event_time": None},
        rows=[{"name": "Anna", "damage": 100, "rank": 1}], roster=[(1, "Anna"), (2, "Bert")], alliance_id=1,
        alliance_name="One", original_user_id=1)


@pytest.fixture
def bear(monkeypatch):
    from cogs import bear_track
    monkeypatch.setattr(bear_track, "get_farm_link", lambda alliance_id: None)
    monkeypatch.setattr(bear_track, "resolve_against_roster", lambda name, roster, alliance_id: [
        (fid, nick, 100) for fid, nick in roster if nick == name])
    return bear_track


def test_changing_the_date_keeps_the_players_already_saved_there(bear):
    view = bear_review({("2026-12-02", 1): (77, [{"name": "Bert", "damage": 50, "rank": 2}])})
    view.rows.append({"name": "Cora", "damage": 10, "rank": 3, "fid": 3, "nickname": "Cora", "candidates": [],
                      "status": "manual", "matched_source": None})
    view.hunt_meta["date"] = "2026-12-02"
    view._recheck_existing()
    assert view.existing_hunt_id == 77 and [row["name"] for row in view.rows] == ["Anna", "Cora", "Bert"]
    view.hunt_meta["date"] = "2026-12-03"
    view._recheck_existing()
    assert view.existing_hunt_id is None and [row["name"] for row in view.rows] == ["Anna", "Cora"]
    assert view.rows[1]["fid"] == 3


# ── Attendance ────────────────────────────────────────────────────────────

def test_uploading_again_keeps_who_was_matched_and_absent(monkeypatch):
    from cogs import attendance_ocr_parsers as parsers
    monkeypatch.setattr(parsers, "load_alliance_roster", lambda alliance_id: [])
    monkeypatch.setattr(parsers, "fuzzy_match_candidates", lambda *args, **kwargs: [])
    session = parsers.CanyonClashSession(cog=None, channel=None, uploader_id=1, event_type="canyon_clash", alliance_id=7)
    saved = {"fid": 2, "name": "Bob", "value": 0, "saved_status": "absent"}
    session._merge_existing({"alliance_rank": None, "event_time": None, "event_date": None, "event_subtype": None,
                             "alliance_scores": [], "stats": {}, "mvps": [], "rows": [saved]})
    assert session.result_rows == [saved]


def found_row(name, damage, status="none", **extra):
    return {"name": name, "damage": damage, "rank": 1, "fid": None, "nickname": None, "candidates": [],
            "status": status, "matched_source": None, **extra}


def test_changing_only_the_damage_of_an_unmatched_player(bear):
    view = bear_review({})
    view.rows = [found_row("Unreadable", 100)]
    view.hunt_id = None
    refreshed = []

    async def refresh(interaction):
        refreshed.append(interaction)
    view.refresh = refresh
    asyncio.run(bear._resolve_and_apply("click", view, row_id=0, text="Unreadable", damage=250, rank=4,
                                        raw_name="Unreadable", current_name="Unreadable"))
    assert (view.rows[0]["damage"], view.rows[0]["rank"], view.rows[0]["fid"]) == (250, 4, None)
    assert refreshed == ["click"]


def test_a_retry_only_changes_rows_that_are_still_open(bear):
    view = bear_review({})
    gone, matched, still_open = found_row("a", 1), found_row("b", 2), found_row("c", 3)
    view.rows = [matched, still_open]
    matched.update(status="manual", fid=2, nickname="Bert")
    view._apply_retry_proposal({
        "rows_to_upgrade": [({"name": "Anna", "damage": row["damage"]}, row) for row in (gone, matched, still_open)],
        "rows_to_add": [{"name": "Bert", "damage": 2}, {"name": "Dora", "damage": 9}], "hunt_meta_updates": {}})
    assert [(row["name"], row["damage"]) for row in view.rows] == [("Dora", 9), ("Anna", 3), ("b", 2)]


def test_bear_menus_only_offer_alliances_you_may_use(bear, monkeypatch):
    everyone = [(number, f"Alliance {number}") for number in range(1, 41)]
    monkeypatch.setattr(PM, "get_admin_alliances", staticmethod(lambda user_id, guild_id: (everyone[:1], False)))
    monkeypatch.setattr(PM, "list_alliances", staticmethod(lambda: everyone))
    cog = types.SimpleNamespace(get_bear_settings=lambda alliance_id: {"admin_only_view": alliance_id < 3})
    assert [o.value for o in bear.alliance_options(cog, 7, 1, "manage")] == ["1"]
    shown = [o.value for o in bear.alliance_options(cog, 7, 1, "view")]
    assert "1" in shown and "2" not in shown and "40" in shown


# ── Gift codes, imports and exports ───────────────────────────────────────

def test_a_deleted_gift_code_stays_deleted():
    from cogs import gift_redemption
    conn = sqlite3.connect(":memory:")
    cog = types.SimpleNamespace(cursor=conn.cursor(), conn=conn)
    assert gift_redemption.deleted_codes(cog.cursor) == set()
    gift_redemption.remember_deleted_code(cog, "OLD")
    assert gift_redemption.deleted_codes(cog.cursor) == {"OLD"}


def test_a_csv_cant_link_users_to_members_of_another_alliance(db):
    from cogs import alliance_member_operations as members
    run("users", "INSERT INTO users VALUES (1, 'Mine', '7', NULL), (2, 'Theirs', '8', NULL)")
    _, _, errors, *_ = members._apply_member_csv(
        "ID,Discord ID\n1,100000000000000001\n2,100000000000000002\n", 7, 1, {"1", "2"})
    assert len(errors) == 1 and "another alliance" in errors[0]
    assert run("users", "SELECT discord_id FROM users ORDER BY fid")[1] == (None,)


def test_a_player_without_an_alliance_can_be_added(db):
    from cogs import alliance_member_operations as members
    run("alliance", "INSERT INTO alliance_list (alliance_id, name) VALUES (7, 'One')")
    run("users", "INSERT INTO users VALUES (1, 'Member', '7', NULL), (2, 'Free', NULL, NULL)")
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        cog = types.SimpleNamespace(conn_users=conn, c_users=conn.cursor())
        report = types.SimpleNamespace(added=[], existing=[], failed=[])
        assert members.AllianceMemberOperations._ids_to_add(cog, [1, 2, 3], set(), report) == [2, 3]
        assert report.existing == [(1, "Member")]


def test_names_cant_run_code_in_attendance_exports():
    from cogs import attendance_report
    report = {"session_name": "<b>War</b>", "alliance_name": "=One", "event_type": "Other", "event_date": None,
              "total_players": 1, "present_count": 1, "absent_count": 0,
              "records": [(1, "=HYPERLINK(1)<script>", "present", 5, "N/A", None, "@admin")]}
    page = attendance_report._html_export(report)
    assert "<script>" not in page and "<b>War" not in page and "&lt;script&gt;" in page
    table = attendance_report._table_export(report, ",")
    assert ",'=HYPERLINK(1)<script>," in table and "'@admin" in table and "Alliance:,'=One" in table


# ── Notifications and minister ────────────────────────────────────────────

@pytest.mark.parametrize("due, previous, expected", [
    (-20, 30, 0),     # became due while the round before was still sending
    (-20, 15, None),  # was already in its window then, so it went out
    (-7200, 7300, None),  # the PC slept
])
def test_a_slow_round_doesnt_skip_a_notification(due, previous, expected):
    from datetime import datetime, timedelta, timezone
    from cogs.notification_system import NotificationSystem
    now = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    sent = []

    async def no_channel(channel_id):
        sent.append(channel_id)
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE bear_notifications (id INTEGER, next_notification TEXT, is_enabled INTEGER)")
    cog = types.SimpleNamespace(conn=conn, cursor=conn.cursor(), _sent_recently=lambda *args: False,
                                _resolve_send_channel=no_channel, _next_after_missed=lambda *args: now)

    async def paused(**details):
        pass
    cog._pause_and_notify = paused
    row = (1, 10, 20, 12, 0, "UTC", "Test", 5, "none", 0, 0, 1, None, None, None,
           (now + timedelta(seconds=due)).isoformat(), None, None, None)
    asyncio.run(NotificationSystem.process_notification(cog, row, now, now - timedelta(seconds=previous)))
    assert bool(sent) == (expected is not None)


def test_sheet_times_are_read_in_the_timezone_of_the_sheet():
    from cogs.minister_sheet import parse_timestamp
    assert parse_timestamp("2026-12-01 12:00:00", zone="UTC+03:00").hour == 9
    assert parse_timestamp("2026-12-01 12:00:00").hour == 12


def test_a_typed_offset_is_shown_the_way_it_was_typed():
    from cogs.minister_sheet import read_zone, zone_label
    assert [zone_label(read_zone(zone)) for zone in ("UTC+3", "UTC-5", "UTC", "Europe/Istanbul")] == [
        "UTC+3", "UTC-5", "UTC", "Europe/Istanbul"]


# ── Themes ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("status, kept", [(500, True), (201, False)])
def test_a_failed_upload_keeps_the_old_emoji(monkeypatch, status, kept):
    from cogs import pimp_my_bot as pimp
    calls = []

    class Reply:
        def __init__(self, code):
            self.status = code

        async def __aenter__(self):
            return self

        async def __aexit__(self, *error):
            pass

        async def read(self):
            return b"picture"

        async def text(self):
            return "no"

        async def json(self):
            return {"id": "99", "name": calls[-1][1]}

    class Session:
        __init__ = lambda self, **options: None
        __aenter__ = Reply.__aenter__
        __aexit__ = Reply.__aexit__

        def get(self, url, **options):
            return Reply(200)

        def post(self, url, json, **options):
            calls.append(("upload", json["name"]))
            return Reply(status)

        def delete(self, url, **options):
            calls.append(("delete", url.rsplit("/", 1)[1]))
            return Reply(204)
    monkeypatch.setattr(pimp.aiohttp, "ClientSession", Session)
    cog = pimp.Theme.__new__(pimp.Theme)
    cog.bot = types.SimpleNamespace(application_id=1, http=types.SimpleNamespace(token="x"))
    from cogs import pimp_my_bot_editor
    saved = {}
    monkeypatch.setattr(pimp, "load_theme", lambda name: {"giftIcon": "<:old:42>"})
    monkeypatch.setattr(pimp_my_bot_editor, "save_values", lambda name, values: saved.update(values))
    assert asyncio.run(cog._process_emoji_update("giftIcon", "https://a.example/b.png", "mine")) is not kept
    assert bool(saved) is not kept
    assert calls[0][0] == "upload" and calls[0][1].startswith("mine_gifticon_") and len(calls[0][1]) <= 32
    assert calls[1:] == ([] if kept else [("delete", "42")])


# ── Found in the live test ────────────────────────────────────────────────

def test_deleting_old_reminders_doesnt_lock_the_database():
    """Waiting on Discord with an open write froze the whole bot for 30 seconds."""
    from cogs.notification_system import NotificationSystem
    cog = NotificationSystem.__new__(NotificationSystem)
    cog.conn = sqlite3.connect(":memory:")
    cog.cursor = cog.conn.cursor()
    cog.conn.execute("CREATE TABLE notification_history (id INTEGER, message_id INTEGER, channel_id INTEGER, "
                     "scheduled_delete_at TEXT, deleted_at TEXT)")
    cog.conn.executemany("INSERT INTO notification_history VALUES (?, ?, 1, '2026-01-01', NULL)", [(1, 11), (2, 12)])
    cog.conn.commit()
    locked, closed = [], iter([False, True])

    async def fetch_message(_):
        locked.append(cog.conn.in_transaction)

        async def delete():
            pass
        return types.SimpleNamespace(delete=delete)

    async def ready():
        pass

    async def no_sleep(_):
        pass
    cog.bot = types.SimpleNamespace(wait_until_ready=ready, is_closed=lambda: next(closed),
                                    get_channel=lambda _: types.SimpleNamespace(fetch_message=fetch_message))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("cogs.notification_system.asyncio.sleep", no_sleep)
        asyncio.run(cog.check_message_deletions())
    assert locked == [False, False]
    assert cog.conn.execute("SELECT COUNT(*) FROM notification_history WHERE deleted_at IS NULL").fetchone() == (0,)


def test_the_best_player_isnt_taken_for_the_alliance_total():
    from cogs.bear_track import without_total
    page_without_total = {300: "a", 200: "b", 150: "c"}
    assert without_total(page_without_total, 300) == page_without_total
    assert without_total({900: "total", **page_without_total}, 900) == page_without_total


def test_trap_suggestions_follow_what_you_type():
    from cogs.bear_track import BearTrack
    choices = asyncio.run(BearTrack.hunting_trap_autocomplete(None, None, "2"))
    assert [choice.value for choice in choices] == [2]
