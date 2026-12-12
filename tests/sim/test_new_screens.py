"""Member States, Running Now, Leave a Server, timeout settings, who may edit an uploaded screenshot review, and Player Sync."""
import sqlite3
from contextlib import closing

import pytest
import pytest_asyncio

from sim_harness import ALLIANCE_ID, labels, modal_fields, title

pytestmark = pytest.mark.asyncio


def _description(message):
    return message.embeds[0].description or ""


# --- Member States -----------------------------------------------------------------------


async def test_member_states_hub_and_submenus(sim):
    hub = await sim.walk("Alliances", "Member States")
    assert labels(hub) == ["Members to Fix (0)", "Alliance States", "State Scan: Off", "Transfer Cap: Off", "Back"]
    for submenu in ("Members to Fix (0)", "Alliance States", "State Scan: Off"):
        click = await sim.click(sim.current(hub), submenu)
        assert not click.problems(), (submenu, click.problems())
        back = await sim.click(click.screen[0], "Back")
        assert not back.problems() and title(back.screen[0]).endswith("Member States")
    cap = await sim.click(sim.current(hub), "Transfer Cap: Off")
    assert cap.result.modal is not None and not cap.problems()


async def test_state_scan_toggle_and_range(sim):
    scan = await sim.walk("Alliances", "Member States", "State Scan: Off")
    toggled = await sim.click(scan, "Auto-scan: Off")
    assert not toggled.problems()
    assert "Auto-scan: On" in labels(toggled.screen[0])

    shown = await sim.click(toggled.screen[0], "Set Range")
    assert shown.result.modal is not None
    saved = await sim.submit_modal(shown, {"Lowest state": "100", "Highest state": "2000"})
    assert not saved.problems()
    assert "states 100-2000" in _description(sim.current(scan))


async def test_state_scan_range_rejects_bad_input(sim):
    scan = await sim.walk("Alliances", "Member States", "State Scan: Off")
    shown = await sim.click(scan, "Set Range")
    refused = await sim.submit_modal(shown, {"Lowest state": "20", "Highest state": "10"})
    message, ephemeral = refused.screen
    assert ephemeral and "can't be higher" in message.content


# --- Bot Health Running Now, timeout settings, and Maintenance Leave a Server ----------------


async def test_running_now_lists_and_stops_a_waiting_job(sim):
    queue = sim.bot.get_cog("ProcessQueue")
    job = queue.enqueue("sim_waiting_job", 900, details={})   # no handler, so it stays queued
    running = await sim.walk("Maintenance", "Bot Health", "Running Now")
    assert "sim_waiting_job" in _description(running)

    picked = await sim.select(running, "Pick a job to stop", "sim_waiting_job")
    assert not picked.problems()
    confirm, ephemeral = picked.screen
    assert ephemeral and title(confirm).endswith("Stop This Job?")
    stopped = await sim.click(confirm, "Stop")
    assert not stopped.problems()
    assert "Removed it from the queue" in _description(sim.current(running))
    assert all(p["id"] != job for p in queue.queued_processes())


async def test_running_now_cancel_leaves_the_job(sim):
    queue = sim.bot.get_cog("ProcessQueue")
    job = queue.enqueue("sim_waiting_job", 900, details={})
    running = await sim.walk("Maintenance", "Bot Health", "Running Now")
    confirm = (await sim.select(running, "Pick a job to stop", "sim_waiting_job")).screen[0]
    cancelled = await sim.click(confirm, "Cancel")
    assert not cancelled.problems()
    assert any(p["id"] == job for p in queue.queued_processes())


async def test_leave_server_leaves_another_server(sim):
    sim.env.create_guild("Old Server")
    await sim.env.settle()
    servers = await sim.walk("Maintenance", "Leave a Server")
    assert "**WOS Test** (this server)" in _description(servers) and "Old Server" in _description(servers)

    picked = await sim.select(servers, "Pick a server to leave", "Old Server")
    assert not picked.problems()
    confirm, ephemeral = picked.screen
    assert ephemeral and title(confirm).endswith("Leave This Server?")
    left = await sim.click(confirm, "Leave Server")
    assert not left.problems()
    assert "The bot left **Old Server**" in _description(sim.current(servers))
    assert [g.name for g in sim.bot.guilds] == ["WOS Test"]

    back = await sim.click(sim.current(servers), "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Maintenance")


async def test_leave_server_is_bot_owner_only(sim):
    own_menu = await sim.walk("Maintenance", user="global")
    assert "Leave a Server" in labels(own_menu) and "Leave a Server" not in labels(own_menu, enabled_only=True)

    owners_menu = await sim.walk("Maintenance")
    refused = await sim.click(owners_menu, "Leave a Server", user="global")
    message, ephemeral = refused.screen
    assert ephemeral and "Only the bot owner" in message.content


async def test_health_settings_save_both_timeouts(sim):
    from cogs.pimp_my_bot import confirm_timeout, menu_timeout
    health = await sim.walk("Maintenance", "Bot Health")
    shown = await sim.click(health, "Settings")
    fields = modal_fields(shown)
    assert "Menu timeout (minutes, 0 = never)" in fields
    assert "Confirm dialog timeout (seconds, 0 = never)" in fields
    saved = await sim.submit_modal(shown, {
        "Daily Cleanup Time (HH:MM UTC)": "03:00",
        "Monthly Deep Cleanup Day (1-28, 0=off)": "0",
        "Menu timeout (minutes, 0 = never)": "45",
        "Confirm dialog timeout (seconds, 0 = never)": "90",
    })
    assert not saved.problems()
    assert menu_timeout() == 2700.0 and confirm_timeout() == 90.0


# --- Who may edit an uploaded review -----------------------------------------------------------


async def test_bear_settings_cycle_edit_permission(sim):
    settings = await sim.walk("Bear Tracking", "Settings")
    picked = await sim.select(settings, "Select an alliance", "Test Alliance")
    assert not picked.problems()
    cycled = await sim.click(picked.screen[0], "Editors: Uploader only")
    assert not cycled.problems()
    assert "Editors set to **Uploader + admins**" in _description(cycled.screen[0])
    assert sim.bot.get_cog("BearTrack").get_bear_settings(ALLIANCE_ID)["review_editors"] == "admins"


async def _post_hunt_review(sim, uploader="owner"):
    from cogs.bear_track import BearHuntReviewView
    cog = sim.bot.get_cog("BearTrack")
    review = BearHuntReviewView(
        cog=cog, data_submit=cog.data_submit,
        hunt_meta={"date": "2026-10-04", "hunting_trap": 1, "rallies": 3,
                   "total_damage": 1000, "event_time": None},
        rows=[{"name": "Frosty", "damage": 1000, "rank": 1}],
        roster=cog.get_match_roster(ALLIANCE_ID), alliance_id=ALLIANCE_ID,
        alliance_name="Test Alliance", original_user_id=sim.users[uploader].id)
    review.message = await sim.bot.get_channel(sim.channel.id).send(embed=review.build_embed(), view=review)
    await sim.env.settle()
    return sim.current(review.message)


def _first_edit_button(message):
    return next(label for label in labels(message, enabled_only=True)
                if label not in ("Submit", "Cancel", "Back", "Main Menu"))


def _set_bear_editors(sim, mode):
    sim.bot.get_cog("BearTrack").update_bear_setting(ALLIANCE_ID, "bear_review_editors", mode)


def _refused(click):
    return click.screen is not None and click.screen[1] and "Only the person who uploaded" in click.screen[0].content


async def test_hunt_review_is_uploader_only_by_default(sim):
    review = await _post_hunt_review(sim)
    click = await sim.click(review, _first_edit_button(review), user="member")
    assert _refused(click)


async def test_hunt_review_admin_mode_lets_alliance_admins_in(sim):
    _set_bear_editors(sim, "admins")
    review = await _post_hunt_review(sim)
    button = _first_edit_button(review)
    assert not _refused(await sim.click(review, button, user="alliance"))
    assert _refused(await sim.click(sim.current(review), button, user="member"))


async def test_hunt_review_anyone_mode_lets_a_member_in(sim):
    _set_bear_editors(sim, "anyone")
    review = await _post_hunt_review(sim)
    click = await sim.click(review, _first_edit_button(review), user="member")
    assert not _refused(click) and not click.problems()


def _configure_upload_channel(sim):
    with closing(sqlite3.connect("db/settings.sqlite")) as db, db:
        db.execute("INSERT INTO ocr_channel_settings (channel_id, alliance_id) VALUES (?, ?)",
                   (sim.channel.id, ALLIANCE_ID))


async def test_attendance_channel_cycles_editors(sim):
    _configure_upload_channel(sim)
    channels = await sim.walk("Attendance", "Screenshot Upload")
    menu = next(item for row in channels.components for item in row.children
                if getattr(item, "placeholder", None) == "Edit a configured channel…")
    edit = await sim.select(channels, "Edit a configured channel…", menu.options[0].label)
    assert not edit.problems()
    assert "Editors: Uploader only" in labels(edit.screen[0])
    cycled = await sim.click(edit.screen[0], "Editors: Uploader only")
    assert not cycled.problems()
    assert "Editors: Uploader + admins" in labels(cycled.screen[0])


async def _post_upload_panel(sim, uploader="owner"):
    from types import SimpleNamespace
    from cogs.attendance_ocr_parsers import _ProgressView
    cancelled = []

    async def cancel(**_kwargs):
        cancelled.append(True)

    session = SimpleNamespace(uploader_id=sim.users[uploader].id,
                              channel=sim.bot.get_channel(sim.channel.id), cancel=cancel)
    view = _ProgressView(session)
    message = await session.channel.send(content="upload panel", view=view)
    await sim.env.settle()
    return sim.current(message), cancelled


async def test_attendance_upload_panel_follows_editors_setting(sim):
    from cogs.attendance_ocr_setup import set_ocr_review_editors
    _configure_upload_channel(sim)
    panel, cancelled = await _post_upload_panel(sim)
    refused = await sim.click(panel, "Cancel", user="member")
    assert refused.screen[1] and "Only the uploader" in refused.screen[0].content and not cancelled

    set_ocr_review_editors(ALLIANCE_ID, "anyone")
    await sim.click(sim.current(panel), "Cancel", user="member")
    assert cancelled


# --- Player Sync -------------------------------------------------------------------------------

API_KEY = "Bearer test-key"
SYNC_SETUP_BUTTONS = {"Auto Sync: Off", "Sync Now", "Sync Alliance", "Test"}
ROSTER_HITS = []


@pytest_asyncio.fixture
async def fake_api():
    """A local player API: needs the test key, answers 404 for player IDs ending in 0 and puts IDs ending in 3 in State 456."""
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    async def player(request):
        if request.headers.get("Authorization") != API_KEY:
            return web.json_response({"ok": False}, status=401)
        fid = request.match_info["fid"]
        if fid.endswith("0"):
            return web.json_response({"ok": False}, status=404)
        return web.json_response({"player": {"nick_name": f"Synced{fid[-3:]}", "furnace_level": 30,
                                             "power": 12345678, "kid": 456 if fid.endswith("3") else 1}})

    async def roster(request):
        ROSTER_HITS.append(request.path)
        if request.headers.get("Authorization") != API_KEY:
            return web.json_response({"ok": False}, status=401)
        return web.json_response({"members": [{"id": 10001, "nick_name": "Roster001"},
                                              {"id": "10002", "nick_name": "Roster002"}]})

    ROSTER_HITS.clear()
    app = web.Application()
    app.router.add_get("/v1/alliances/{kingdom}/{tag}", roster)
    app.router.add_get("/v1/players/{fid}", player)
    server = TestServer(app, host="127.0.0.1")
    await server.start_server()
    yield str(server.make_url("/")).rstrip("/")
    await server.close()


async def _player_sync(sim, user="owner"):
    return await sim.walk("Alliances", "Player Sync", user=user)


async def _submit(sim, hub, button, values):
    shown = await sim.click(sim.current(hub), button)
    assert shown.result.modal is not None, button
    return await sim.submit_modal(shown, values)


async def _saved(sim, hub, button, values):
    saved = await _submit(sim, hub, button, values)
    assert not saved.problems(), (button, saved.problems())
    return sim.current(hub)


async def _open_fields(sim, hub):
    fields = await sim.click(sim.current(hub), "Fields")
    assert not fields.problems()
    return fields.screen[0]


async def _set_field(sim, field_paths, field, path):
    shown = await sim.select(sim.current(field_paths), "Choose a field to edit", field)
    assert list(modal_fields(shown)) == [f"{field} path (leave empty to skip)"]
    saved = await sim.submit_modal(shown, {f"{field} path (leave empty to skip)": path})
    assert not saved.problems(), saved.problems()
    return sim.current(field_paths)


async def _set_up(sim, hub, base_url, key=API_KEY):
    await _saved(sim, hub, "Connection", {"Base URL": base_url,
                                          "Player path ({id} = player ID)": "/v1/players/{id}"})
    await _saved(sim, hub, "API Key", {"Header name": "Authorization",
                                       "Key (include Bearer if the API needs it)": key})
    field_paths = await _open_fields(sim, hub)
    await _set_field(sim, field_paths, "Name", "player.nick_name")
    field_paths = await _set_field(sim, field_paths, "Furnace level", "player.furnace_level")
    back = await sim.click(field_paths, "Back")
    assert not back.problems()
    return sim.current(hub)


def _hold_sync_jobs(sim):
    """Keeps queued syncs waiting, so the menu's queued state is stable while it is checked."""
    sim.bot.get_cog("ProcessQueue")._handlers.pop("api_sync", None)


async def test_player_sync_opens_from_alliances_not_set_up(sim):
    alliances = await sim.walk("Alliances")
    assert "Player Sync" in labels(alliances, enabled_only=True)
    opened = await sim.click(alliances, "Player Sync")
    assert not opened.problems(), opened.problems()
    hub = opened.screen[0]
    assert title(hub).endswith("Player Sync")
    disabled = set(labels(hub)) - set(labels(hub, enabled_only=True))
    assert disabled == SYNC_SETUP_BUTTONS


async def test_player_sync_connection_saves_in_place(sim):
    hub = await _player_sync(sim)
    assert "Still needs the base URL" in _description(hub)
    hub = await _saved(sim, hub, "Connection", {"Base URL": "https://api.example.com",
                                                "Player path ({id} = player ID)": "/v1/players/{id}"})
    assert "Connection saved." in _description(hub)
    assert "Still needs the base URL" not in _description(hub)


async def test_player_sync_connection_refuses_a_bad_url(sim):
    hub = await _player_sync(sim)
    refused = await _submit(sim, hub, "Connection", {"Base URL": "ftp://api.example.com"})
    assert not refused.problems(), refused.problems()
    message, ephemeral = refused.screen
    assert ephemeral and "must start with http:// or https://" in message.content
    assert "Back" in labels(sim.current(hub), enabled_only=True)


async def test_player_sync_key_is_masked(sim):
    hub = await _player_sync(sim)
    hub = await _saved(sim, hub, "API Key", {"Key (include Bearer if the API needs it)": API_KEY})
    assert "API key saved." in _description(hub)
    assert "••••-key" in _description(hub)
    assert API_KEY not in str(hub.embeds[0].to_dict())


async def test_player_sync_fields_set_one_path(sim):
    hub = await _player_sync(sim)
    fields = await sim.click(hub, "Fields")
    assert not fields.problems() and title(fields.screen[0]).endswith("Field Paths")
    back = await sim.click(fields.screen[0], "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Player Sync")
    field_paths = await _set_field(sim, await _open_fields(sim, hub), "Name", "player.nick_name")
    assert title(field_paths).endswith("Field Paths")
    assert "Name path saved." in _description(field_paths)


async def test_player_sync_fields_stay_on_field_paths(sim):
    field_paths = await _open_fields(sim, await _player_sync(sim))
    field_paths = await _set_field(sim, field_paths, "Name", "player.nick_name")
    assert title(field_paths).endswith("Field Paths")
    assert "Name path saved." in _description(field_paths)
    assert "`player.nick_name`" in _description(field_paths)
    field_paths = await _set_field(sim, field_paths, "Power", "")
    assert title(field_paths).endswith("Field Paths")
    assert "Power will be skipped." in _description(field_paths)
    assert "Name path saved." not in _description(field_paths)
    back = await sim.click(field_paths, "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Player Sync")


async def test_player_sync_limits_and_interval(sim):
    from cogs import alliance_api_sync as sync
    hub = await _player_sync(sim)
    hub = await _saved(sim, hub, "Limits", {"Requests per minute": "60", "Requests per day": "5000"})
    assert "up to 60 requests a minute and 5000 a day." in _description(hub)
    hub = await _saved(sim, hub, "Interval", {"Time between syncs": "12h"})
    assert "every 12 hours" in _description(hub)
    hub = await _saved(sim, hub, "Interval", {"Time between syncs": "2d5h"})
    assert "every 2 days and 5 hours" in _description(hub)
    refused = await _submit(sim, hub, "Interval", {"Time between syncs": "0h"})
    message, ephemeral = refused.screen
    assert ephemeral and "Type the time in days and hours" in message.content
    assert sync.load_setting("interval") == 53


def _troop_setup(per_day=1000):
    from cogs import alliance_api_sync as sync
    fields = {"name": "player.nick_name", "infantry_tier": "troops.infantry.tier"}
    sync.save_setting("profile", sync.normalise({
        "base_url": "http://127.0.0.1:9", "player_path": "/v1/players/{id}", "per_day": per_day,
        "fields": fields, "roster_path": "/v1/alliances/{kingdom}/{tag}", "roster_list": "members",
        "roster_id": "id", "roster_fields": {"name": "nick_name"}}))
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", (ALLIANCE_ID,))
    sync.save_tag(ALLIANCE_ID, "TST")


async def test_troop_tiers_shows_the_schedule_and_cost(sim):
    _troop_setup()
    troops = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    text = _description(troops)
    assert title(troops).endswith("Troop Tiers") and "**Schedule:** Every week" in text
    assert "**Each check:** `3` requests" in text
    assert labels(troops) == ["Check Now", "Check Alliance", "Back"]


async def test_troop_tiers_preset_saves_in_place(sim):
    from cogs import alliance_api_sync as sync
    _troop_setup()
    troops = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    picked = await sim.select(troops, "Schedule: Every week", "Every day")
    assert not picked.problems(), picked.problems()
    assert sync.load_setting("troop_interval") == 24
    assert "Troop tiers are checked every day." in _description(sim.current(troops))


async def test_troop_tiers_costly_custom_schedule_asks_first(sim):
    from cogs import alliance_api_sync as sync
    _troop_setup(per_day=20)
    troops = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    shown = await sim.select(troops, "Schedule: Every week", "Custom...")
    assert list(modal_fields(shown)) == ["Time between troop checks"]
    asked = await sim.submit_modal(shown, {"Time between troop checks": "1h"})
    dialog, ephemeral = asked.screen
    assert ephemeral and "more than your daily limit of 20" in _description(dialog)
    assert sync.load_setting("troop_interval") == 168
    saved = await sim.click(dialog, "Save Anyway")
    assert not saved.problems(), saved.problems()
    assert sync.load_setting("troop_interval") == 1
    assert "**Schedule:** Every hour" in _description(sim.current(troops))


async def test_player_sync_import_and_export(sim):
    hub = await _player_sync(sim)
    refused = await _submit(sim, hub, "Import", {"Paste the whole setup file": "not json"})
    message, ephemeral = refused.screen
    assert ephemeral and "look like a Player Sync setup file" in message.content

    profile = ('{"base_url": "https://api.example.com", "player_path": "/v1/players/{fid}", '
               '"fields": {"name": "player.nick_name"}}')
    hub = await _saved(sim, hub, "Import", {"Paste the whole setup file": profile})
    assert "Setup imported." in _description(hub)
    assert "Setup:** Ready" in _description(hub)

    await _saved(sim, hub, "API Key", {"Key (include Bearer if the API needs it)": API_KEY})
    exported = await sim.click(sim.current(hub), "Export")
    assert not exported.problems(), exported.problems()
    message, ephemeral = exported.screen
    assert ephemeral and [a.filename for a in message.attachments] == ["api-profile.json"]
    data = sim.env.backend.cdn.get(message.attachments[0].url).decode("utf-8")
    assert '"base_url": "https://api.example.com"' in data
    assert "test-key" not in data


async def test_player_sync_test_reads_each_field(sim, fake_api):
    from cogs.pimp_my_bot import theme
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    assert not SYNC_SETUP_BUTTONS - set(labels(hub, enabled_only=True))
    tested = await _submit(sim, hub, "Test", {"Player ID": "10001"})
    assert not tested.problems(), tested.problems()
    text = _description(sim.current(hub))
    assert f"{theme.verifiedIcon} Test with player `10001`" in text
    assert "• Name: `Synced001` → Synced001" in text
    assert "• Power: skipped" in text


async def test_player_sync_test_shows_key_rejected(sim, fake_api):
    from cogs.alliance_api_sync import KEY_REJECTED
    from cogs.pimp_my_bot import theme
    hub = await _set_up(sim, await _player_sync(sim), fake_api, key="Bearer wrong-key")
    tested = await _submit(sim, hub, "Test", {"Player ID": "10001"})
    assert not tested.problems(), tested.problems()
    text = _description(sim.current(hub))
    assert f"{theme.deniedIcon} Test with player `10001`" in text
    assert "error 401" in text and KEY_REJECTED in text


async def test_player_sync_now_queues_once(sim, fake_api):
    _hold_sync_jobs(sim)
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    queued = await sim.click(hub, "Sync Now")
    assert not queued.problems(), queued.problems()
    assert "The sync is queued" in _description(queued.screen[0])
    assert "**Waiting to start**" in _description(queued.screen[0])
    again = await sim.click(queued.screen[0], "Sync Now")
    assert not again.problems()
    assert "already running or waiting to start" in _description(again.screen[0])


async def test_player_sync_one_alliance(sim, fake_api):
    _hold_sync_jobs(sim)
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    picker = await sim.click(hub, "Sync Alliance")
    assert not picker.problems(), picker.problems()
    back = await sim.click(picker.screen[0], "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Player Sync")

    picker = await sim.click(back.screen[0], "Sync Alliance")
    picked = await sim.select(picker.screen[0], "Pick an alliance to sync", "Test Alliance")
    assert not picked.problems(), picked.problems()
    assert "The sync is queued" in _description(picked.screen[0])
    jobs = sim.bot.get_cog("ProcessQueue").get_queued_processes_by_action("api_sync")
    assert [job["details"]["alliance_id"] for job in jobs] == [ALLIANCE_ID]


async def test_player_sync_auto_sync_toggles(sim, fake_api):
    _hold_sync_jobs(sim)
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    on = await sim.click(hub, "Auto Sync: Off")
    assert not on.problems(), on.problems()
    assert "Auto Sync: On" in labels(on.screen[0], enabled_only=True)
    assert "Automatic sync is on." in _description(on.screen[0])
    off = await sim.click(on.screen[0], "Auto Sync: On")
    assert not off.problems(), off.problems()
    assert "Auto Sync: Off" in labels(off.screen[0])
    assert "Automatic sync is off." in _description(off.screen[0])


async def test_player_sync_back_returns_to_alliances(sim):
    hub = await _player_sync(sim)
    back = await sim.click(hub, "Back")
    assert not back.problems(), back.problems()
    assert title(back.screen[0]).endswith("Alliances")


async def test_player_sync_refuses_non_global_admins(sim):
    alliances = await sim.walk("Alliances", user="server")
    assert "Player Sync" in labels(alliances)
    assert "Player Sync" not in labels(alliances, enabled_only=True)

    hub = await _player_sync(sim)
    refused = await sim.click(hub, "Connection", user="server")
    assert refused.result.modal is None
    message, ephemeral = refused.screen
    assert ephemeral and "Only global administrators" in message.content


# --- Player Sync: the Sync Log channel, shared with Channel Setup ------------------------------


async def _sync_channels(sim):
    channels = await sim.click(await _player_sync(sim), "Channels")
    assert not channels.problems(), channels.problems()
    assert title(channels.screen[0]).endswith("Sync Log Channels")
    return channels.screen[0]


async def _channel_setup(sim):
    from cogs.pimp_my_bot import theme
    alliances = await sim.walk("Alliances")
    hub = await sim.select(alliances, f"{theme.allianceIcon} Pick an alliance to manage…", "Test Alliance")
    assert not hub.problems(), hub.problems()
    setup = await sim.click(hub.screen[0], "Channel Setup")
    assert not setup.problems(), setup.problems()
    return setup.screen[0]


async def _pick_general(sim, screen, button):
    picker = await sim.click(screen, button)
    assert not picker.problems(), picker.problems()
    picked = await sim.select(picker.screen[0], "Select channel (1/1)", "#general")
    assert not picked.problems(), picked.problems()
    return picked.screen[0]


async def test_sync_log_set_in_player_sync_shows_in_channel_setup(sim):
    channels = await _sync_channels(sim)
    assert "**Test Alliance:** Not set" in _description(channels)
    channels = await _pick_general(sim, channels, "Set Channel")
    assert title(channels).endswith("Sync Log Channels")
    assert f"**Test Alliance:** <#{sim.channel.id}>" in _description(channels)
    assert f"now go to <#{sim.channel.id}>" in _description(channels)

    setup = await _channel_setup(sim)
    assert f"**Sync Log**\n└ <#{sim.channel.id}>" in _description(setup)
    assert {"Set Sync Log", "Back"} <= set(labels(setup))


async def test_sync_log_set_in_channel_setup_shows_in_player_sync(sim):
    setup = await _pick_general(sim, await _channel_setup(sim), "Set Sync Log")
    assert f"**Sync Log**\n└ <#{sim.channel.id}>" in _description(setup)

    channels = await _sync_channels(sim)
    assert f"**Test Alliance:** <#{sim.channel.id}>" in _description(channels)
    cleared = await sim.click(channels, "Clear")
    assert not cleared.problems(), cleared.problems()
    assert "**Test Alliance:** Not set" in _description(cleared.screen[0])


async def test_sync_log_auto_delete_and_keep_results(sim):
    from cogs import alliance_api_sync as sync
    channels = await _sync_channels(sim)
    none = await sim.click(channels, "Keep: Changes")
    assert not none.problems(), none.problems()
    assert "Keep: None" in labels(none.screen[0]) and sync.load_setting("keep") == "none"

    shown = await sim.click(none.screen[0], "Delete After")
    saved = await sim.submit_modal(shown, {"Minutes before deleting (1 to 1440)": "30"})
    assert not saved.problems(), saved.problems()
    assert sync.load_setting("keep_minutes") == 30
    assert "every result is deleted after 30 minutes" in _description(sim.current(channels))

    shown = await sim.click(sim.current(channels), "Delete After")
    refused = await sim.submit_modal(shown, {"Minutes before deleting (1 to 1440)": "0"})
    message, ephemeral = refused.screen
    assert ephemeral and "from 1 to 1440" in message.content and sync.load_setting("keep_minutes") == 30

    back = await sim.click(sim.current(channels), "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Player Sync")


async def test_edit_alliance_asks_only_for_the_name(sim):
    import discord
    view = discord.ui.View(timeout=None)
    view.add_item(discord.ui.Button(label="Edit Alliance", custom_id="edit_alliance"))
    posted = await sim.bot.get_channel(sim.channel.id).send(content="old operations menu", view=view)
    await sim.env.settle()
    picker = await sim.click(sim.current(posted), "Edit Alliance")
    message, ephemeral = picker.screen
    assert ephemeral
    shown = await sim.select(message, "Select alliance (1/1)", "Test Alliance (ID: 1)")
    assert list(modal_fields(shown)) == ["Alliance Name"]
    saved = await sim.submit_modal(shown, {"Alliance Name": "Renamed Alliance"})
    assert not saved.problems(), saved.problems()
    result, ephemeral = saved.screen
    assert ephemeral and title(result).endswith("Alliance Successfully Updated") and not result.components
    with closing(sqlite3.connect("db/alliance.sqlite")) as db:
        assert db.execute("SELECT name FROM alliance_list WHERE alliance_id = ?",
                          (ALLIANCE_ID,)).fetchone() == ("Renamed Alliance",)


async def _wait_for_sync_results(sim, heading, seconds=30.0):
    """The finished Sync Log message, once the queue has no sync left; None on timeout."""
    import asyncio
    queue = sim.bot.get_cog("ProcessQueue")
    deadline = asyncio.get_running_loop().time() + seconds
    while asyncio.get_running_loop().time() < deadline:
        await sim.env.settle()
        done = not queue.get_queued_processes_by_action("api_sync", statuses=("queued", "active"))
        posts = [m for m in sim.channel.history() if m.embeds and title(m).endswith(heading)]
        if done and len(posts) == 1 and _description(posts[0]).startswith("Checked"):
            return posts[0]
        await asyncio.sleep(0.2)
    return None


async def test_sync_run_posts_progress_then_results_in_the_sync_log(sim, fake_api):
    from cogs import alliance_api_sync as sync
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    await _saved(sim, hub, "Limits", {"Requests per minute": "600", "Requests per day": "1000"})
    field_paths = await _set_field(sim, await _open_fields(sim, hub), "State", "player.kid")
    await sim.click(field_paths, "Back")
    hub = sim.current(hub)
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", (ALLIANCE_ID,))
    sync.set_sync_channel(ALLIANCE_ID, sim.channel.id)
    picker = await sim.click(sim.current(hub), "Sync Alliance")
    queued = await sim.select(picker.screen[0], "Pick an alliance to sync", "Test Alliance")
    assert not queued.problems(), queued.problems()

    post = await _wait_for_sync_results(sim, "Player Sync: Test Alliance")
    assert post is not None, "the sync didn't finish within 30 seconds"
    text = _description(post)
    assert text.startswith("Checked `3/3` members.") and "Synced001" in text
    assert f"\u200e**\u2068Blizzard\u2069** · State 1 {sync.theme.forwardIcon} 456 · `10003`" in text
    assert not post.embeds[0].footer.text


async def _wait_for_members(fids, seconds=30.0):
    """{fid: (nickname, furnace_lv, kid)} once every ID is in the alliance; None on timeout."""
    import asyncio
    deadline = asyncio.get_running_loop().time() + seconds
    while asyncio.get_running_loop().time() < deadline:
        with closing(sqlite3.connect("db/users.sqlite")) as db:
            rows = db.execute(f"SELECT fid, nickname, furnace_lv, kid FROM users "
                              f"WHERE fid IN ({','.join('?' * len(fids))})", fids).fetchall()
        if len(rows) == len(fids):
            return {fid: tuple(rest) for fid, *rest in rows}
        await asyncio.sleep(0.2)
    return None


async def test_add_members_takes_names_from_player_sync(sim, fake_api):
    from cogs.pimp_my_bot import theme
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    field_paths = await _set_field(sim, await _open_fields(sim, hub), "State", "player.kid")
    await sim.click(field_paths, "Back")
    alliances = await sim.walk("Alliances")
    alliance_hub = await sim.select(alliances, f"{theme.allianceIcon} Pick an alliance to manage…", "Test Alliance")
    members = await sim.click(alliance_hub.screen[0], "Manage Members")
    assert not members.problems(), members.problems()
    shown = await sim.click(members.screen[0], "Add Members")
    added = await sim.submit_modal(shown, {"Enter IDs or paste CSV/TSV data": "20001\n20010"})
    assert not added.problems(), added.problems()

    stored = await _wait_for_members([20001, 20010])
    assert stored is not None, "the members weren't added within 30 seconds"
    assert stored[20001] == ("Synced001", 30, 1)
    assert stored[20010] == ("Player 20010", 0, None), "an ID the API doesn't know keeps the placeholder"


# --- Minister day post -------------------------------------------------------------------------


async def test_minister_day_post_shows_blocks_and_buttons(sim):
    import simcord
    from cogs.minister_post import BLOCK_TITLES
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'fcfs')",
            (sim.guild.id,),
        )
    post_cog = sim.bot.get_cog("MinisterPost")
    await post_cog.refresh_day_post(sim.guild.id, "Research Day")
    stored = sim.env.backend.get_message(sim.channel.id, post_cog.reference(sim.guild.id, "Research Day"))
    post = simcord.results.to_discord_message(sim.env, stored)
    assert not post.content
    assert [f.name for f in post.embeds[0].fields] == list(BLOCK_TITLES)
    assert labels(post) == ["Sign up", "My Slot"]
    signup = await sim.click(post, "Sign up", user="member")
    assert not signup.problems() and "Player ID" in modal_fields(signup), signup.problems()
    my_slot = await sim.click(post, "My Slot", user="member")
    assert not my_slot.problems() and my_slot.screen[1], my_slot.problems()


# --- Minister sign-up settings -----------------------------------------------------------------


def _signup_setting(key):
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        row = db.execute("SELECT value FROM minister_settings WHERE key = ?", (key,)).fetchone()
    return row and row[0]


async def test_minister_signup_settings_toggle_and_close_time(sim):
    settings = await sim.walk("Minister Scheduling", "Settings")
    assert "Sign-ups" in labels(settings)
    screen = await sim.click(settings, "Sign-ups")
    assert not screen.problems() and title(screen.screen[0]).endswith("Sign-ups"), screen.problems()
    toggled = await sim.click(screen.screen[0], "Open Registration: Off")
    assert not toggled.problems() and _signup_setting("open_registration") == "1", toggled.problems()
    shown = await sim.click(toggled.screen[0], "Close Time")
    refused = await sim.submit_modal(shown, {"Hours before the day starts": "99"})
    assert not refused.problems() and "was not changed" in _description(refused.screen[0]), refused.problems()
    saved = await sim.submit_modal(await sim.click(refused.screen[0], "Close Time"), {"Hours before the day starts": "6"})
    assert not saved.problems() and "6 hours before the day starts" in _description(saved.screen[0])
    back = await sim.click(saved.screen[0], "Back")
    assert not back.problems() and "Sign-ups" in labels(back.screen[0])


async def test_minister_signup_mode_change_asks_first_and_keeps_data(sim):
    settings = await sim.walk("Minister Scheduling", "Settings", "Sign-ups")
    asked = await sim.select(settings, "Choose the sign-up mode...", "Apply")
    assert not asked.problems() and asked.screen[1], asked.problems()
    assert "kept" in _description(asked.screen[0]) and _signup_setting("mode") is None
    done = await sim.click(asked.screen[0], "Confirm")
    assert not done.problems() and _signup_setting("mode") == "apply", done.problems()
    assert "**Mode**: Apply" in _description(sim.current(settings))


# --- Minister identity step --------------------------------------------------------------------


async def _identity_post(sim, monkeypatch):
    import simcord
    import cogs.minister_post as mp
    reached = []

    async def next_step(interaction, fid):
        reached.append(fid)
        await interaction.response.send_message("Registered.", ephemeral=True)

    async def signup_clicked(view, interaction):
        await mp.IdentityFlow(view.cog.bot, view.cog.svs_conn, view.cog.users_conn, sim.guild.id, next_step).start(interaction)

    monkeypatch.setattr(mp.DayPostView, "signup_clicked", signup_clicked)
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'fcfs')",
            (sim.guild.id,),
        )
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.execute("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (10004, 'Player 10004', 0, 1, '1')")
    post_cog = sim.bot.get_cog("MinisterPost")
    await post_cog.refresh_day_post(sim.guild.id, "Research Day")
    sim.bot.add_view(mp.DayPostView(post_cog, "Research Day", "fcfs", False))
    stored = sim.env.backend.get_message(sim.channel.id, post_cog.reference(sim.guild.id, "Research Day"))
    return simcord.results.to_discord_message(sim.env, stored), reached


async def test_minister_identity_first_sign_up_then_no_pop_up(sim, monkeypatch):
    post, reached = await _identity_post(sim, monkeypatch)
    shown = await sim.click(post, "Sign up", user="member")
    assert list(modal_fields(shown)) == ["Player ID", "Alliance tag", "In-game name"]
    done = await sim.submit_modal(shown, {"Player ID": "10001", "Alliance tag": "[SiR]"}, user="member")
    assert not done.problems() and reached == [10001], done.problems()
    again = await sim.click(post, "Sign up", user="member")
    assert not again.problems() and again.result.modal is None and reached == [10001, 10001], again.problems()
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT alliance_tag FROM minister_players WHERE fid = 10001").fetchone() == ("SiR",)


async def test_minister_identity_refusals_and_typed_name(sim, monkeypatch):
    post, reached = await _identity_post(sim, monkeypatch)
    expected = {"abc": "as a number", "99999": "Ask a leader to add you", "10001": "Ask a leader if it is yours"}
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute("INSERT INTO minister_players (fid, discord_id) VALUES (10001, 1)")
    for text, wording in expected.items():
        shown = await sim.click(post, "Sign up", user="member")
        reply = await sim.submit_modal(shown, {"Player ID": text, "Alliance tag": "SiR"}, user="member")
        assert not reply.problems(), reply.problems()
        assert wording in _description(reply.screen[0]), (text, _description(reply.screen[0]))
        assert labels(reply.screen[0]) == ["Try again"]
    shown = await sim.click(post, "Sign up", user="global")
    bad_tag = await sim.submit_modal(shown, {"Player ID": "10004", "Alliance tag": "ab"}, user="global")
    assert "3 letters or digits" in _description(bad_tag.screen[0]) and labels(bad_tag.screen[0]) == ["Try again"]
    retry = await sim.click(bad_tag.screen[0], "Try again", user="global")
    no_name = await sim.submit_modal(retry, {"Player ID": "10004", "Alliance tag": "abc"}, user="global")
    assert "in-game name" in _description(no_name.screen[0]) and reached == []
    retry = await sim.click(no_name.screen[0], "Try again", user="global")
    done = await sim.submit_modal(retry, {"Player ID": "10004", "Alliance tag": "abc", "In-game name": "Phatty"},
                                  user="global")
    assert not done.problems() and reached == [10004], done.problems()
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        assert db.execute("SELECT nickname FROM users WHERE fid = 10004").fetchone() == ("Phatty",)


# --- Minister custom fields --------------------------------------------------------------------


async def test_minister_fields_view_renders_and_opens_pickers(sim):
    from cogs.minister_leaders import FieldsView
    cog = sim.bot.get_cog("MinisterLeaders")

    async def back(interaction):
        await interaction.response.edit_message(content=None, embed=None, view=None)

    view = FieldsView(cog, sim.guild.id, "Research Day", back)
    message = await sim.bot.get_channel(sim.channel.id).send(embed=view.build_embed(), view=view)
    await sim.env.settle()
    shown = sim.current(message)
    assert labels(shown) == ["Add Preset", "Add Custom", "Remove", "Rank By", "Back"]
    assert "Research speedups" in shown.embeds[0].description
    for button in ("Add Preset", "Remove", "Rank By"):
        picker = await sim.click(sim.current(message), button)
        assert not picker.problems() and "Back" in labels(picker.screen[0]), picker.problems()
        assert not (await sim.click(picker.screen[0], "Back")).problems()
    custom = await sim.click(sim.current(message), "Add Custom")
    assert not custom.problems() and "Field name" in modal_fields(custom), custom.problems()


# --- Minister leaders' panel -------------------------------------------------------------------


def _sim_click_ok(click):
    return click.result.acknowledged and not click.raised and not click.logged


async def _leaders_panel(sim):
    import simcord
    role = sim.guild.create_role("Leaders")
    sim.users["leader"] = sim.guild.add_member(sim.env.create_user("leader"), roles=[role])
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute("REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'apply')", (sim.guild.id,))
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'cycle_started_at', '2026-01-01T00:00:00+00:00')",
            (sim.guild.id,),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'leaders_channel', ?)",
            (sim.guild.id, str(sim.channel.id)),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'leader_role', ?)",
            (sim.guild.id, str(role.id)),
        )
        db.execute("""INSERT INTO minister_applications (guild_id, fid, appointment_type, window_from, window_until,
                      field_values, submitted_at, source, draft_time) VALUES (?, 10001, 'Research Day', 13, 20,
                      '{"Research speedups": 1500}', '2026-11-15T12:00:00', 'button', '14:15')""", (sim.guild.id,))
        db.execute("INSERT INTO minister_players (fid, alliance_tag) VALUES (10001, 'SiR')")
    leaders = sim.bot.get_cog("MinisterLeaders")
    assert await leaders.refresh_panel(sim.guild.id)
    stored = sim.env.backend.get_message(sim.channel.id, sim.bot.get_cog("MinisterPost").reference(sim.guild.id, "leaders panel"))
    return simcord.results.to_discord_message(sim.env, stored)


async def test_minister_leaders_panel_refuses_members_and_opens_private_day_screens(sim):
    panel = await _leaders_panel(sim)
    assert not panel.content and labels(panel) == ["Construction Day", "Research Day", "Troops Training Day",
                                                   "Start New Cycle", "Sheet Settings"]
    refused = await sim.click(panel, "Research Day", user="member")
    assert not refused.problems() and refused.screen[1], refused.problems()
    assert "Only leaders can use this" in _description(refused.screen[0])
    for user in ("leader", "owner"):
        day = await sim.click(panel, "Research Day", user=user)
        assert not day.problems() and day.screen[1], (user, day.problems())
        assert labels(day.screen[0]) == ["Applications", "Suggest Schedule", "Edit Slots", "Fill Day", "Publish",
                                          "Fields", "Close Sign-ups"]
    applications = await sim.click(day.screen[0], "Applications")
    assert _sim_click_ok(applications) and "[SiR] Frosty" in _description(applications.screen[0]).replace("\u202a", "").replace("\u202c", "")
    back = await sim.click(applications.screen[0], "Back")
    assert _sim_click_ok(back) and labels(back.screen[0])[0] == "Applications"
    fields = await sim.click(back.screen[0], "Fields")
    assert _sim_click_ok(fields) and "Research speedups" in _description(fields.screen[0])


async def test_minister_leaders_publish_confirms_and_updates_the_day_screen(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="leader")
    asked = await sim.click(day.screen[0], "Publish", user="leader")
    assert not asked.problems() and asked.screen[1] and "1 player" in _description(asked.screen[0]), asked.problems()
    done = await sim.click(asked.screen[0], "Publish", user="leader")
    assert _sim_click_ok(done), (done.raised, done.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time, source FROM appointments WHERE fid = 10001").fetchone() == ("14:15", "apply")
    assert "Published" in _description(sim.current(day.screen[0]))


async def test_minister_leaders_panel_from_settings_menu(sim):
    await _leaders_panel(sim)
    days = await sim.walk("Minister Scheduling", "Leaders' Panel")
    assert labels(days)[-1] == "Back" and title(days).endswith("Leaders' Panel")
    day = await sim.click(days, "Research Day")
    assert not day.problems() and labels(day.screen[0])[-1] == "Back", day.problems()
    closed = await sim.click(day.screen[0], "Close Sign-ups")
    assert not closed.problems() and "Reopen Sign-ups" in labels(closed.screen[0]), closed.problems()
    back = await sim.click(closed.screen[0], "Back")
    assert not back.problems() and title(back.screen[0]).endswith("Leaders' Panel")
    menu = await sim.click(back.screen[0], "Back")
    assert not menu.problems() and "Leaders' Panel" in labels(menu.screen[0])


async def test_minister_leaders_suggest_then_publish(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="leader")
    asked = await sim.click(day.screen[0], "Suggest Schedule", user="leader")
    assert _sim_click_ok(asked) and asked.screen[1]
    assert "This replaces 1 draft slot that isn't locked" in _description(asked.screen[0])
    suggested = await sim.click(asked.screen[0], "Suggest", user="leader")
    assert _sim_click_ok(suggested), (suggested.raised, suggested.logged)
    assert "Draft** (1)" in _description(sim.current(day.screen[0]))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        drafted = db.execute("SELECT draft_time FROM minister_applications WHERE fid = 10001").fetchone()[0]
        assert drafted and db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
    back = await sim.click(sim.current(day.screen[0]), "Back", user="leader")
    asked = await sim.click(back.screen[0], "Publish", user="leader")
    done = await sim.click(asked.screen[0], "Publish", user="leader")
    assert _sim_click_ok(done), (done.raised, done.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time FROM appointments WHERE fid = 10001").fetchone() == (drafted,)


async def test_minister_leaders_edit_slots_adds_a_player_by_id(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="owner")
    edit = await sim.click(day.screen[0], "Edit Slots", user="owner")
    assert _sim_click_ok(edit) and "Move Discord Link" in labels(edit.screen[0])
    block = await sim.select(edit.screen[0], "Pick a six-hour block…", "18:00–23:45 · 0 booked", user="owner")
    assert _sim_click_ok(block), (block.raised, block.logged)
    slot = await sim.select(block.screen[0], "Pick a slot…", "20:00 · free", user="owner")
    shown = await sim.click(slot.screen[0], "Add Player", user="owner")
    added = await sim.submit_modal(shown, {"Player ID": "777", "In-game name": "Outsider", "Alliance tag": "ABC"},
                                   user="owner")
    assert _sim_click_ok(added), (added.raised, added.logged)
    assert "[ABC] Outsider is booked at 20:00" in _description(added.screen[0]).replace("\u202a", "").replace("\u202c", "")
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time, alliance_tag FROM appointments WHERE fid = 777").fetchone() == ("20:00", "ABC")


async def test_minister_leaders_start_new_cycle_archives_and_clears(sim):
    panel = await _leaders_panel(sim)
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                   "VALUES (?, 10001, 'Research Day', '14:15', 0, 'SiR', 'apply')", (sim.guild.id,))
    refused = await sim.click(panel, "Start New Cycle", user="leader")
    assert _sim_click_ok(refused) and "Global Admins and Server Admins" in _description(refused.screen[0])
    asked = await sim.click(panel, "Start New Cycle", user="owner")
    assert _sim_click_ok(asked) and asked.screen[1] and "Event Archive" in _description(asked.screen[0])
    done = await sim.click(asked.screen[0], "Start New Cycle", user="owner")
    assert _sim_click_ok(done), (done.raised, done.logged)
    result = sim.current(asked.screen[0])
    assert "New cycle started" in _description(result) and labels(result) == []
    assert "Start New Cycle" in labels(sim.current(panel))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM minister_applications").fetchone()[0] == 0
        assert db.execute("SELECT alliance_tag FROM minister_archive_appointments").fetchone() == ("SiR",)

# --- Minister Google Sheet import ----------------------------------------------------------------

SHEET_CSV = ("\ufeffTimestamp,Player ID,Name,Day,From,Until\n"
             "11/16/2026 13:05:22,10001,Frosty,Construction,13,18\n")


class _SheetContent:
    async def iter_chunked(self, size):
        yield SHEET_CSV.encode("utf-8")


class _SheetResponse:
    status, content_type, content = 200, "text/csv", _SheetContent()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _SheetSession:
    def __init__(self, **kwargs):
        pass

    def get(self, url, **kwargs):
        return _SheetResponse()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


async def test_minister_sheet_settings_link_then_mapping_preview(sim):
    from cogs.minister_sheet import LINK_REFUSED, PRIVACY_LINE
    await _leaders_panel(sim)
    sim.bot.get_cog("MinisterSheet").session_factory = _SheetSession
    days = await sim.walk("Minister Scheduling", "Leaders' Panel")
    shown = await sim.click(days, "Sheet Settings")
    assert shown.result.modal is not None and "Link of the response sheet" in modal_fields(shown)
    refused = await sim.submit_modal(shown, {"Link of the response sheet": "https://example.com/sheet"})
    assert not refused.problems() and LINK_REFUSED in _description(refused.screen[0]), refused.problems()
    again = await sim.click(refused.screen[0], "Set Link")
    linked = await sim.submit_modal(again, {"Link of the response sheet":
                                            "https://docs.google.com/spreadsheets/d/AbC/edit#gid=0"})
    assert not linked.problems(), linked.problems()
    text = _description(linked.screen[0])
    assert PRIVACY_LINE in text and "Still to map: Player ID, Day" in text
    picked = await sim.select(linked.screen[0], "Player ID column…", "Player ID: Player ID")
    page = await sim.click(picked.screen[0], "Next")
    picked = await sim.select(page.screen[0], "Day column…", "Day: Day")
    assert _sim_click_ok(picked) and "Map **Player ID**, **Day** and **Timestamp**" in _description(picked.screen[0])
    picked = await sim.select(picked.screen[0], "Available from column…", "Available from: From")
    picked = await sim.select(picked.screen[0], "Available until column…", "Available until: Until")
    page = await sim.click(picked.screen[0], "Next")
    picked = await sim.select(page.screen[0], "Timestamp column…", "Timestamp: Timestamp")
    assert _sim_click_ok(picked) and "`10001` · No name · Construction Day" in _description(picked.screen[0])
    assert "Every column the import needs is mapped." in _description(picked.screen[0])
    back = await sim.click(picked.screen[0], "Back")
    assert not back.problems() and "Import Now" in labels(back.screen[0]), back.problems()
    imported = await sim.click(back.screen[0], "Import Now")
    assert _sim_click_ok(imported) and "Imported 1, 0 problems." in _description(sim.current(back.screen[0]))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT window_from, window_until, source FROM minister_applications WHERE fid = 10001 "
                          "AND appointment_type = 'Construction Day'").fetchone() == (13, 18, "sheet")



async def test_minister_sheet_buttons_on_the_public_panel(sim):
    import json
    from cogs.minister_sheet import SHEET_REMOVED
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'sheet_url', ?)",
            (sim.guild.id, "https://docs.google.com/spreadsheets/d/AbC/edit"),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'sheet_mapping', ?)",
            (sim.guild.id, json.dumps({"id": "Player ID", "day": "Day", "from": "From", "until": "Until",
                                       "timestamp": "Timestamp"})),
        )
    panel = await _leaders_panel(sim)
    sim.bot.get_cog("MinisterSheet").session_factory = _SheetSession
    assert labels(panel)[-3:] == ["Sheet Settings", "Import Now", "Sheet Problems"]
    imported = await sim.click(panel, "Import Now", user="leader")
    assert _sim_click_ok(imported) and imported.screen[1], (imported.raised, imported.logged)
    assert "Imported 1, 0 problems." in _description(sim.current(imported.screen[0]))
    problems = await sim.click(panel, "Sheet Problems", user="leader")
    assert not problems.problems() and problems.screen[1], problems.problems()
    assert "Every row from the sheet was imported." in _description(problems.screen[0])
    settings = await sim.click(panel, "Sheet Settings", user="leader")
    assert _sim_click_ok(settings) and settings.screen[1], (settings.raised, settings.logged)
    screen = sim.current(settings.screen[0])
    assert "Every column the import needs is mapped." in _description(screen) and "Back" not in labels(screen)
    asked = await sim.click(screen, "Remove Sheet", user="leader")
    assert _sim_click_ok(asked) and asked.screen[1] and "Remove the sheet?" in asked.screen[0].embeds[0].title
    done = await sim.click(asked.screen[0], "Remove Sheet", user="leader")
    assert _sim_click_ok(done), (done.raised, done.logged)
    after = sim.current(screen)
    assert SHEET_REMOVED in _description(after) and labels(after) == ["Set Link"]
    assert labels(sim.current(panel))[-1] == "Sheet Settings"
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM minister_settings WHERE key LIKE 'sheet_%'").fetchone()[0] == 0
        assert db.execute("SELECT source FROM minister_applications WHERE appointment_type = 'Construction Day'"
                          ).fetchone() == ("sheet",)

# --- Minister Event Archive ----------------------------------------------------------------------


async def test_minister_event_archive_saves_then_clears(sim):
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                   "VALUES (?, 10001, 'Research Day', '14:15', 0, 'SiR', 'button')", (sim.guild.id,))
    archive = await sim.walk("Minister Scheduling", "Event Archive")
    shown = await sim.click(archive, "Save Current Schedule")
    saved = await sim.submit_modal(shown, {"Archive Name": "SvS Sim"})
    assert not saved.raised and not saved.logged, (saved.raised, saved.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT archive_name FROM minister_archives").fetchall() == [("SvS Sim",)]
    assert "Archive Created" in saved.screen[0].embeds[0].title
    cleared = await sim.click(saved.screen[0], "Yes, Clear All")
    assert not cleared.raised and not cleared.logged, (cleared.raised, cleared.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0


async def test_roster_sync_reads_the_alliance_in_one_request(sim, fake_api):
    hub = await _set_up(sim, await _player_sync(sim), fake_api)
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", (ALLIANCE_ID,))
    roster = await sim.click(sim.current(hub), "Roster")
    assert not roster.problems() and title(roster.screen[0]).endswith("Roster")
    screen = roster.screen[0]
    shown = await sim.click(sim.current(screen), "Roster Paths")
    saved = await sim.submit_modal(shown, {"Roster path ({kingdom} and {tag})": "/v1/alliances/{kingdom}/{tag}",
                                           "Member list path": "members", "Player ID path (inside each member)": "id"})
    assert not saved.problems(), saved.problems()
    shown = await sim.select(sim.current(screen), "Choose a member field to edit", "Name")
    saved = await sim.submit_modal(shown, {"Name path (leave empty to skip)": "nick_name"})
    assert not saved.problems(), saved.problems()
    shown = await sim.select(sim.current(screen), "Choose an alliance to set its tag", "Test Alliance")
    saved = await sim.submit_modal(shown, {"Alliance tag, as shown in the game": "TA"})
    assert not saved.problems(), saved.problems()
    text = _description(sim.current(screen))
    assert "**Setup:** Ready" in text and "**Test Alliance:** `TA` in State 1" in text
    back = await sim.click(sim.current(screen), "Back")
    assert "**Roster:** On for 1 alliance" in _description(back.screen[0])

    from cogs import alliance_api_sync as sync
    sync.set_sync_channel(ALLIANCE_ID, sim.channel.id)
    picker = await sim.click(sim.current(hub), "Sync Alliance")
    await sim.select(picker.screen[0], "Pick an alliance to sync", "Test Alliance")
    post = await _wait_for_sync_results(sim, "Player Sync: Test Alliance")
    assert post is not None, "the sync didn't finish within 30 seconds"
    assert _description(post).startswith("Checked `3/3` members.")
    assert ROSTER_HITS == ["/v1/alliances/1/TA"]
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        names = dict(db.execute("SELECT fid, nickname FROM users").fetchall())
    assert names[10001] == "Roster001" and names[10002] == "Roster002" and names[10003] == "Synced003"
