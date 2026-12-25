"""The Settings Menu, Permissions, and everything under Maintenance."""
import io
import os
import sqlite3
import zipfile
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from sim_harness import (ALLIANCE_ID, clickable, entries, labels, modal_fields, rows, setting_button, text, title)

pytestmark = pytest.mark.asyncio


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


async def _refused(action, words):
    click = await action
    assert not click.problems() and click.screen[1] and words in click.screen[0].content, click.screen
    return click


async def _pick(sim, message, placeholder, *values, user="owner"):
    """Picks users, roles or several options by their value."""
    menu = next(item for row in rows(message) for item in row.children
                if getattr(item, "placeholder", None) == placeholder)
    return await sim._interact(sim.users[user].select(message, list(values), custom_id=menu.custom_id))


def _write(database, sql, *args):
    with closing(sqlite3.connect(f"db/{database}.sqlite")) as db, db:
        db.execute(sql, args)


def _read(database, sql, *args):
    with closing(sqlite3.connect(f"db/{database}.sqlite")) as db:
        return db.execute(sql, args).fetchall()


# --- Settings Menu ---------------------------------------------------------------------------


async def test_settings_menu_tells_what_is_going_on(sim):
    now = datetime.now(timezone.utc)
    for hours, event, enabled in ((5, "Foundry Battle", 1), (2, "Bear Trap", 1), (1, "Crazy Joe", 0), (-1, "Old", 1)):
        _write("beartime", "INSERT INTO bear_notifications (guild_id, channel_id, hour, minute, timezone, description, "
               "notification_type, mention_type, created_by, next_notification, event_type, is_enabled) "
               "VALUES (?, 1, 0, 0, 'UTC', 'x', 1, 'none', 1, ?, ?, ?)",
               sim.guild.id, (now + timedelta(hours=hours)).isoformat(), event, enabled)
    _write("bear_data", "INSERT INTO bear_hunts (alliance_id, date, hunting_trap, rallies, total_damage) "
           "VALUES (?, '2099-01-02', 1, 5, 1234567890)", ALLIANCE_ID)
    menu = await sim.open_settings()
    assert "1 alliance, " in text(menu) and "4 admins" in text(menu)
    assert "Next: Bear Trap <t:" in text(menu)
    assert "Last hunt: 1.2B damage, 2099-01-02" in text(menu)


async def test_settings_menu_opens_with_a_broken_database(sim):
    _write("beartime", "ALTER TABLE bear_notifications RENAME TO gone")
    assert "Reminders for" in text(await sim.open_settings())


# --- Permissions -----------------------------------------------------------------------------


def _tier(sim, name):
    from cogs.permission_handler import PermissionManager
    return PermissionManager.get_tier(sim.users[name].id)


async def test_add_change_and_remove_an_admin(sim):
    menu = await sim.walk("Permissions")
    await _refused(_pick(sim, menu, "Add an admin", sim.users["server"]), "already on the list")
    grant = await _ok(_pick(sim, menu, "Add an admin", sim.users["member"]))
    assert title(grant).endswith("Add plain-member")
    menu = await _ok(sim.click(grant, "Add"))
    assert "**plain-member** added as Server Admin." in text(menu) and _tier(sim, "member") == "server"

    grant = await _ok(sim.select(menu, "Open an admin", "plain-member"))
    assert "Save" not in labels(grant, enabled_only=True)
    grant = await _ok(sim.select(grant, "Pick a tier", "Alliance Admin"))
    await _refused(sim.click(grant, "Save"), "Pick at least one alliance")
    grant = await _ok(sim.select(sim.current(grant), "Pick alliances", "Test Alliance"))
    menu = await _ok(sim.click(grant, "Save"))
    assert _tier(sim, "member") == "alliance"

    grant = await _ok(sim.select(menu, "Open an admin", "plain-member"))
    grant = await _ok(sim.click(await _ok(sim.click(grant, "Remove")), "Back"))
    menu = await _ok(sim.click(await _ok(sim.click(grant, "Remove")), "Remove"))
    assert "**plain-member** removed." in text(menu) and _tier(sim, "member") == "none"

    log, private = (await sim.click(menu, "Audit Log")).screen
    assert private and [word in text(log) for word in ("added", "changed", "removed")] == [True] * 3
    assert f"<@{sim.users['member'].id}>" in text(log)


async def test_alliance_picks_are_kept_across_pages(big_sim):
    sim = big_sim
    grant = await _ok(_pick(sim, await sim.walk("Permissions"), "Add an admin", sim.users["member"]))
    grant = await _ok(sim.select(grant, "Pick a tier", "Alliance Admin"))
    first = next(i for r in rows(grant) for i in r.children if getattr(i, "placeholder", "") == "Pick alliances")
    grant = await _ok(_pick(sim, grant, "Pick alliances", *[o.value for o in first.options[:2]]))
    grant = await _ok(sim.click(grant, "Next"))
    second = next(i for r in rows(grant) for i in r.children if getattr(i, "placeholder", "") == "Pick alliances")
    grant = await _ok(_pick(sim, grant, "Pick alliances", second.options[0].value))
    await _ok(sim.click(grant, "Add"))
    from cogs.permission_handler import PermissionManager
    stored = {str(aid) for aid in PermissionManager.get_admin_alliance_assignments(sim.users["member"].id)}
    assert stored == {first.options[0].value, first.options[1].value, second.options[0].value}


async def test_roles(sim):
    role = sim.guild.create_role("Officers")
    menu = await _ok(sim.click(await sim.walk("Permissions"), "Roles"))
    assert "No roles yet." in text(menu)
    menu = await _ok(sim.click(await _ok(_pick(sim, menu, "Add a role", role)), "Add"))
    assert "**Officers** · Server Admin" in text(menu)
    grant = await _ok(sim.select(menu, "Open a role", "Officers"))
    menu = await _ok(sim.click(await _ok(sim.select(grant, "Pick a tier", "Global Admin")), "Save"))
    assert "**Officers** is now Global Admin." in text(menu)
    grant = await _ok(sim.select(menu, "Open a role", "Officers"))
    menu = await _ok(sim.click(await _ok(sim.click(grant, "Remove")), "Remove"))
    menu = await _ok(sim.click(menu, "Back"))
    assert title(menu).endswith("Permissions")
    log = (await sim.click(menu, "Audit Log")).screen[0]
    assert text(log).count(f"<@&{role.id}>") == 3


async def test_only_the_owner_hands_over_ownership(sim):
    menu = await sim.walk("Permissions", user="global")
    owner = await _ok(sim.select(menu, "Open an admin", "owner-admin", user="global"))
    assert clickable(owner) == ["Back"]

    owner = await _ok(sim.select(await sim.walk("Permissions"), "Open an admin", "owner-admin"))
    transfer = await _ok(sim.click(owner, "Transfer Ownership"))
    confirm = await _ok(sim.select(transfer, "Pick the new owner", "global-admin"))
    confirm = await _ok(sim.select(await _ok(sim.click(confirm, "Back")), "Pick the new owner", "global-admin"))
    menu = await _ok(sim.click(confirm, "Transfer"))
    assert "**global-admin** is the Bot Owner now." in text(menu)
    assert (_tier(sim, "global"), _tier(sim, "owner")) == ("owner", "global")


async def test_owner_can_be_claimed_once(sim):
    _write("settings", "UPDATE admin SET is_owner = 0")
    menu = await sim.walk("Permissions", user="global")
    menu = await _ok(sim.click(menu, "Bot Owner", user="global"))
    assert "You're the Bot Owner now." in text(menu) and "Bot Owner" not in entries(menu)


async def test_an_admin_who_lost_access_cannot_continue(sim):
    from cogs.permission_handler import PermissionManager
    menu = await sim.walk("Permissions", user="global")
    PermissionManager.set_tier(sim.users["global"].id, "server")
    PermissionManager._admin_cache = None
    await _refused(sim.click(menu, "Roles", user="global"), "Only Global Admins")


# --- Maintenance: updates, presence, support, OCR ------------------------------------------------


async def test_maintenance_shows_what_you_may_use(sim):
    assert "Leave a Server" in entries(await sim.walk("Maintenance"))
    menu = entries(await sim.walk("Maintenance", user="global"))
    assert "Leave a Server" not in menu and "Bot Health" in menu
    assert entries(await sim.walk("Maintenance", user="server")) == ["Request Support", "About Project"]
    owners_menu = await sim.walk("Maintenance")
    await _refused(sim.click(owners_menu, "Leave a Server", user="global"), "Only the bot owner")
    for name in ("Check for Updates", "Backup System", "Bot Health", "Bot Presence", "External OCR Service"):
        await _refused(sim.click(sim.current(owners_menu), name, user="server"), "Only Global Admins")


@pytest.mark.parametrize("found, words, can_update", [
    (("v3.0.0", "v3.0.0", [], False, None), "Up to date", False),
    (("v3.0.0", "v3.1.0", ["- One", "* Two"], True, None), "• One\n• Two", True),
    ((None, None, [], False, None), "couldn't be looked up", False),
])
async def test_update_check(sim, monkeypatch, found, words, can_update):
    async def check():
        return found

    monkeypatch.setattr(sim.bot.get_cog("BotOperations"), "check_for_updates", check)
    screen = await sim.walk("Maintenance", "Check for Updates")
    assert words in text(screen) and ("Update and Restart" in labels(screen)) == can_update
    assert title(await _ok(sim.click(screen, "Back"))).endswith("Maintenance")


async def test_going_back_to_v2(sim, monkeypatch):
    import sys
    calls = []
    monkeypatch.setattr(sys.modules["cogs.bot_health"], "restart_process", lambda **kwargs: calls.append(kwargs))
    confirm = await _ok(sim.click(await sim.walk("Maintenance", "Check for Updates"), "Go Back to v2"))
    assert "All data and settings stay" in text(confirm)
    assert title(await _ok(sim.click(confirm, "Back"))).endswith("Bot Update")
    confirm = await _ok(sim.click(sim.current(confirm), "Go Back to v2"))
    click = await sim.click(confirm, "Restart with v2")
    await sim.env.advance_time(2)
    assert not click.raised and calls == [{"allow_update": True, "major": 2}]


async def test_restart_message_becomes_restart_complete(sim, monkeypatch):
    import sys
    health_module = sys.modules["cogs.bot_health"]
    monkeypatch.setattr(health_module, "restart_process", lambda **kwargs: None)
    confirm = await _ok(sim.click(await sim.walk("Maintenance", "Bot Health"), "Restart Bot"))
    click = await sim.click(confirm, "Restart")
    await sim.env.advance_time(2)
    assert not click.raised and "Restarting" in title(sim.current(confirm))
    await sim.bot.get_cog("BotHealth")._consume_restart_marker()
    assert title(sim.current(confirm)).endswith("Restart Complete")


async def test_presence(sim):
    screen = await sim.walk("Maintenance", "Bot Presence")
    screen = await _ok(sim.select(screen, "Pick a type", "Streaming"))
    form = await sim.click(screen, "Text and Link")
    fields = {"Activity text": "Bear Trap", "Stream URL (Twitch or YouTube)": "https://example.com"}
    await _refused(sim.submit_modal(form, fields), "Twitch or YouTube")
    fields["Stream URL (Twitch or YouTube)"] = "https://twitch.tv/wos"
    screen = await _ok(sim.submit_modal(await sim.click(sim.current(screen), "Text and Link"), fields))
    assert "Streaming Bear Trap" in text(screen) and "https://twitch.tv/wos" in text(screen)
    assert "Streaming Bear Trap" in text(await _ok(sim.click(screen, "Back")))


async def test_external_ocr_can_be_switched_off(sim):
    screen = await sim.walk("Maintenance")
    screen = await _ok(sim.submit_modal(await sim.click(screen, "External OCR Service"),
                                        {"OCR service URL": "https://ocr.example.com/"}))
    assert setting_button(screen, "External OCR Service").label == "On"
    screen = await _ok(sim.submit_modal(await sim.click(screen, "External OCR Service"), {"OCR service URL": ""}))
    assert setting_button(screen, "External OCR Service").label == "Off"


async def test_support_and_about(sim):
    support = await sim.walk("Maintenance", "Request Support")
    sent = await sim.click(support, "Gather Logs")
    assert not sent.raised and sent.screen[1]
    assert title(await _ok(sim.click(sim.current(support), "Back"))).endswith("Maintenance")
    assert "Wiki" in text(await sim.walk("Maintenance", "About Project"))


# --- Leave a Server ------------------------------------------------------------------------------


async def test_leave_another_server(sim):
    sim.env.create_guild("Old Server")
    await sim.env.settle()
    servers = await sim.walk("Maintenance", "Leave a Server")
    assert "**WOS Test** (this server)" in text(servers) and "Old Server" in text(servers)
    confirm = await _ok(sim.select(servers, "Pick a server to leave", "Old Server"))
    confirm = await _ok(sim.select(await _ok(sim.click(confirm, "Back")), "Pick a server to leave", "Old Server"))
    servers = await _ok(sim.click(confirm, "Leave Server"))
    assert "The bot left **Old Server**" in text(servers) and [g.name for g in sim.bot.guilds] == ["WOS Test"]
    assert title(await _ok(sim.click(servers, "Back"))).endswith("Maintenance")


# --- Bot Health ----------------------------------------------------------------------------------


async def test_running_now_stops_a_waiting_job(sim):
    queue = sim.bot.get_cog("ProcessQueue")
    job = queue.enqueue("sim_waiting_job", 900, details={})  # no handler, so it stays queued
    running = await sim.walk("Maintenance", "Bot Health", "Running Now")
    confirm = await _ok(sim.select(running, "Pick a job to stop", "sim_waiting_job"))
    running = await _ok(sim.click(confirm, "Back"))
    assert any(p["id"] == job for p in queue.queued_processes())
    running = await _ok(sim.click(await _ok(sim.select(running, "Pick a job to stop", "sim_waiting_job")), "Stop"))
    assert "Removed it from the queue" in text(running)
    assert all(p["id"] != job for p in queue.queued_processes())


async def test_clear_queue(sim):
    queue = sim.bot.get_cog("ProcessQueue")
    for _ in range(12):
        queue.enqueue("sim_waiting_job", 900, details={})
    running = await sim.walk("Maintenance", "Bot Health", "Running Now")
    assert "…and 2 more" in text(running)
    confirm = await _ok(sim.click(running, "Clear Queue"))
    assert "12 waiting jobs and 0 failed jobs" in text(confirm)
    assert "Cleared 12 waiting or failed jobs" in text(await _ok(sim.click(confirm, "Clear")))
    assert not queue.queued_processes()


async def test_health_settings_save_both_timeouts(sim):
    from cogs.pimp_my_bot import confirm_timeout, menu_timeout
    health = await sim.walk("Maintenance", "Bot Health")
    values = {"Daily Cleanup Time (HH:MM UTC)": "03:00", "Monthly Deep Cleanup Day (1-28, 0=off)": "0",
              "Menu timeout (minutes, 0 = never)": "45", "Confirm dialog timeout (seconds, 0 = never)": "90"}
    form = await sim.click(health, "Settings")
    assert set(values) < set(modal_fields(form))
    await _refused(sim.submit_modal(form, {**values, "Daily Cleanup Time (HH:MM UTC)": "ab:cd"}), "HH:MM")
    await _refused(sim.submit_modal(await sim.click(sim.current(health), "Settings"),
                                    {**values, "Monthly Deep Cleanup Day (1-28, 0=off)": "x"}), "0 to 28")
    saved = await _ok(sim.submit_modal(await sim.click(sim.current(health), "Settings"), values))
    assert "Settings saved." in text(saved)
    assert menu_timeout() == 2700.0 and confirm_timeout() == 90.0


async def test_cleanup_and_unused_files(sim, monkeypatch):
    cog = sim.bot.get_cog("BotHealth")
    results = {"db_cleaned_mb": 1.5, "logs_archived": 1, "errors": ["one locked"], "legacy_artifacts_removed": ["old"]}
    unused, archived = [f"file{n}.py" for n in range(40)], []

    async def run_cleanup():
        return results

    async def archive(files):
        archived.extend(files)
        return {"archived": len(files), "archived_files": files, "errors": []}

    monkeypatch.setattr(cog, "run_cleanup", run_cleanup)
    monkeypatch.setattr(cog, "get_unused_cog_files", lambda: [f for f in unused if f[:-3] not in cog.get_custom_helper_files()])
    monkeypatch.setattr(cog, "archive_unused_cogs", archive)
    screen = await _ok(sim.click(await sim.walk("Maintenance", "Bot Health"), "Run Cleanup"))
    assert "Freed 1.5 MB" in text(screen) and "40 files" in text(screen)
    screen = await _ok(sim.submit_modal(await sim.click(screen, "Files to Keep"),
                                        {"File names, one per line, without .py": "file0\nfile1"}))
    assert "38 files" in text(screen)
    screen = await _ok(sim.click(screen, "Archive Files"))
    assert "Archived 38 files." in text(screen) and len(archived) == 38
    unused.clear()
    assert "Cleanup done" in text(await _ok(sim.click(screen, "Run Cleanup")))


async def test_reload_cogs(sim, monkeypatch):
    cog = sim.bot.get_cog("BotHealth")
    asked = []

    async def reload_cogs(names):
        asked.append(names)
        return {"success": names[:1], "failed": names[1:2], "errors": {names[1]: "bad import"} if names[1:] else {}}

    monkeypatch.setattr(cog, "reload_cogs", reload_cogs)
    screen = await sim.walk("Maintenance", "Bot Health", "Reload Cogs")
    assert "Reload Picked" not in labels(screen, enabled_only=True)
    screen = await _ok(_pick(sim, screen, "Pick cogs", "alliance", "attendance"))
    assert "**Picked:** alliance, attendance" in text(screen)
    screen = await _ok(sim.click(screen, "Reload Picked"))
    assert asked == [["alliance", "attendance"]]
    assert "Reloaded 1 cog." in text(screen) and "attendance: bad import" in text(screen)


# --- Backup System -------------------------------------------------------------------------------


def _manual_backups(ending=".zip"):
    return len([name for name in os.listdir("backups") if name.startswith("manual_") and name.endswith(ending)])


async def test_save_send_and_clean_backups(sim):
    menu = await sim.walk("Maintenance", "Backup System")
    menu = await _ok(sim.click(menu, "Save a Backup"))
    assert "**Backup saved**" in text(menu) and _manual_backups() == 1
    menu = await _ok(sim.click(menu, "Send Me a Backup"))
    assert "**Backup sent**" in text(menu)
    for n in range(8):
        with open(f"backups/manual_old{n}.zip", "wb"):
            os.utime(f"backups/manual_old{n}.zip", (n, n))
    files = await _ok(sim.click(menu, "Saved Backups"))
    files = await _ok(sim.click(files, "Clean Up"))
    assert "Removed 4 backups." in text(files) and _manual_backups() == 5
    assert "Nothing to remove." in text(await _ok(sim.click(files, "Clean Up")))


async def test_backup_password(sim):
    menu = await sim.walk("Maintenance", "Backup System")
    menu = await _ok(sim.submit_modal(await sim.click(menu, "Password"), {"Password": "frost"}))
    assert _read("backup", "SELECT backup_password FROM backup_passwords") == [("frost",)]
    assert setting_button(menu, "Password").label == "Change"
    menu = await _ok(sim.click(menu, "Save a Backup"))
    assert _manual_backups("_encrypted.zip") == 1
    await _ok(sim.submit_modal(await sim.click(menu, "Password"), {"Password": ""}))
    assert not _read("backup", "SELECT 1 FROM backup_passwords")


async def test_auto_backup_settings(sim):
    settings = await sim.walk("Maintenance", "Backup System", "Auto Backup")
    before = setting_button(settings, "Auto Backup").label
    settings = await _ok(sim.click(settings, "Auto Backup"))
    assert setting_button(settings, "Auto Backup").label != before
    form = await sim.click(settings, "Interval")
    await _refused(sim.submit_modal(form, {"Hours between backups (1-168)": "169"}), "from 1 to 168")
    settings = await _ok(sim.submit_modal(await sim.click(sim.current(settings), "Interval"),
                                          {"Hours between backups (1-168)": "12"}))
    settings = await _ok(sim.submit_modal(await sim.click(settings, "Backups to Keep"),
                                          {"Automatic backups to keep (1-30)": "3", "Manual backups to keep (1-30)": "9"}))
    assert setting_button(settings, "Interval").label == "12 hours"
    assert setting_button(settings, "Backups to Keep").label == "3 automatic, 9 manual"


async def test_import_from_js_bot(sim, monkeypatch):
    import sys
    module = sys.modules["cogs.bot_backup_import"]
    ran = []

    def run_import(path, folder, game, dry_run):
        ran.append(dry_run)
        return {**dict.fromkeys(module.STAT_KEYS, 0), "alliances_new": 2}

    monkeypatch.setattr(module, "run_import", run_import)
    monkeypatch.setattr(module, "validate_js_db", lambda path: (True, "") if open(path, "rb").read() == b"good"
                        else (False, "That isn't a JS bot database."))
    source = await sim.walk("Maintenance", "Backup System", "Import from JS Bot")

    async def upload(screen, name, content):
        return await _ok(sim.submit_modal(await sim.click(screen, "Upload"), {"Database file": (name, content)}))

    source = await upload(source, "Database.db", b"bad")
    assert "isn't a JS bot database" in text(source)
    empty = io.BytesIO()
    zipfile.ZipFile(empty, "w").close()
    source = await upload(source, "x.zip", empty.getvalue())
    assert "no Database.db" in text(source)

    packed = io.BytesIO()
    with zipfile.ZipFile(packed, "w") as z:
        z.writestr("bot/Database.db", b"good")
    confirm = await upload(source, "x.zip", packed.getvalue())
    assert "**New alliances:** 2" in text(confirm) and "are kept" in text(confirm)
    source = await _ok(sim.click(confirm, "Back"))
    done = await _ok(sim.click(await upload(source, "Database.db", b"good"), "Start Import"))
    assert title(done).endswith("Import Complete") and ran == [True, True, False]
    assert any(name.startswith("preimport_") for name in os.listdir("backups"))
    assert title(await _ok(sim.click(done, "Back"))).endswith("Backup System")


# --- Startup messages ----------------------------------------------------------------------------


async def _last_dm(sim, name="owner"):
    user = await sim.bot.fetch_user(sim.users[name].id)
    channel = user.dm_channel or await user.create_dm()
    return [message async for message in channel.history(limit=1)][0]


async def test_startup_messages(sim):
    cog = sim.bot.get_cog("BotStartup")
    sim.bot.startup_dm_sent = sim.bot.no_dm = False
    await cog.on_ready()
    message = await _last_dm(sim)
    assert title(message).endswith("Your Alliances") and "**Test Alliance**\n-# " in text(message)


async def test_members_without_an_alliance(sim):
    for fid, alliance in ((901, 77), (902, 77), (903, 78), (904, 79)):
        _write("users", "INSERT INTO users (fid, nickname, alliance) VALUES (?, ?, ?)", fid, f"Lost{fid}", str(alliance))
    await sim.bot.get_cog("BotStartup").check_and_notify_orphans()
    message = await _last_dm(sim)
    assert "4 members belonged" in text(message)

    async def answered(action):
        click = await action
        assert not click.raised and not click.logged and click.result.acknowledged
        return click.screen[0]

    message = await answered(sim.select(message, "Pick who to handle", "Alliance ID 77"))
    message = await answered(sim.select(message, "Move 2 members to", "Test Alliance"))
    assert "Moved 2 members to Test Alliance." in text(message) and "2 members belonged" in text(message)
    assert _read("users", "SELECT alliance FROM users WHERE fid = 901") == [(str(ALLIANCE_ID),)]
    message = await answered(sim.click(await answered(sim.click(message, "Delete 2 Members")), "Delete"))
    assert "Deleted 2 members." in text(message)
    assert not _read("users", "SELECT 1 FROM users WHERE fid IN (903, 904)")
    other = await answered(sim.click(await _last_dm(sim, "global"), "Leave as Is", user="global"))
    assert "already handled this" in text(other)
