"""Alliances: Member States, Player Sync with its Sync Log, and the /w player lookup."""
import asyncio
import sqlite3
import sys
from contextlib import closing

import pytest
import pytest_asyncio

from sim_harness import ALLIANCE_ID, entries, labels, modal_fields, rows, setting_button, text, title

pytestmark = pytest.mark.asyncio


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


async def _refused(action):
    """The private message that says why something wasn't saved."""
    click = await action
    message, private = click.screen
    assert private and not click.raised, click.problems()
    return message.content


def _change(sql, *args, db="users"):
    with closing(sqlite3.connect(f"db/{db}.sqlite")) as conn, conn:
        conn.execute(sql, args)


def _sync():
    return sys.modules["cogs.alliance_api_sync"]


def _theme():
    return sys.modules["cogs.pimp_my_bot"].theme


async def _submit(sim, page, button, values):
    shown = await sim.click(page, button)
    assert shown.result.modal is not None, button
    return await sim.submit_modal(shown, values)


async def _pick_channel(sim, page, channel):
    picker = next(item for row in rows(page) for item in row.children if getattr(item, "channel_types", None))
    return await sim._interact(sim.users["owner"].select(page, [channel], custom_id=picker.custom_id))


# --- Member States ---


async def test_member_states_opens_every_part(sim):
    page = await sim.walk("Alliances", "Member States")
    parts = ["Members to Fix", "Alliance States", "State Scan"]
    assert entries(page) == [*parts, "Transfer Cap"]
    assert "Every member has a working state" in text(page) and "1 alliance without a state" in text(page)
    for part in parts:
        page = await _ok(sim.click(page, part))
        assert title(page).endswith(part)
        page = await _ok(sim.click(page, "Back"))
        assert title(page).endswith("Member States")
    assert title(await _ok(sim.click(page, "Back"))).endswith("Alliances")


async def test_transfer_cap(sim):
    page = await sim.walk("Alliances", "Member States")
    page = await _ok(_submit(sim, page, "Transfer Cap", {"Most of an alliance removed at once (%)": "25"}))
    assert setting_button(page, "Transfer Cap").label == "25%" and "Transfer cap set to 25%" in text(page)
    assert "from 1 to 99" in await _refused(
        _submit(sim, page, "Transfer Cap", {"Most of an alliance removed at once (%)": "0"}))


async def test_state_scan_toggle_and_range(sim):
    page = await sim.walk("Alliances", "Member States", "State Scan")
    page = await _ok(sim.click(page, "Auto-scan"))
    assert setting_button(page, "Auto-scan").label == "On"
    page = await _ok(_submit(sim, page, "Range", {"Lowest state": "100", "Highest state": "2000"}))
    assert "States 100-2000, set by you" in text(page)
    assert "can't be higher" in await _refused(
        _submit(sim, page, "Range", {"Lowest state": "20", "Highest state": "10"}))
    page = await _ok(sim.click(page, "Back"))
    assert "On, states 100-2000" in text(page)


async def test_fix_one_member(sim):
    _change("UPDATE users SET kid = NULL WHERE fid = 10002")
    page = await sim.walk("Alliances", "Member States", "Members to Fix")
    assert "1 member without a state" in text(page)
    assert setting_button(page, "Wrong States").disabled and not setting_button(page, "Missing States").disabled
    shown = await sim.select(page, "Pick a member to set their state", "Glacier")
    assert "isn't a state number" in await _refused(sim.submit_modal(shown, {"State for Glacier": "abc"}))
    shown = await sim.select(page, "Pick a member to set their state", "Glacier")
    page = await _ok(sim.submit_modal(shown, {"State for Glacier": "245"}))
    assert "Glacier is now in state 245" in text(page) and "Every member has a working state" in text(page)


async def test_fix_groups_of_members(sim):
    _change("UPDATE users SET kid = NULL WHERE fid = 10002")
    _change("UPDATE users SET state_mismatch_at = '2026-12-01' WHERE fid IN (10001, 10003)")
    page = await sim.walk("Alliances", "Member States", "Members to Fix")
    assert "2 members with a state the game rejected" in text(page)
    page = await _ok(sim.click(page, "Missing States"))
    assert "Give the alliances a state first" in text(page)
    _change("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", ALLIANCE_ID, db="alliance")
    page = await _ok(sim.click(page, "Missing States"))
    assert "Gave 1 member their alliance's state" in text(page)
    page = await _ok(_submit(sim, page, "Wrong States", {"State for all 2 members": "300"}))
    assert "Set 2 members to state 300" in text(page)
    _change("UPDATE users SET state_mismatch_at = '2026-12-01' WHERE fid = 10001")
    page = await sim.walk("Alliances", "Member States", "Members to Fix")
    assert "Dismissed 1 warning" in text(await _ok(sim.click(page, "Warnings")))


async def test_members_to_fix_on_a_big_server(big_sim):
    sim = big_sim
    _change("UPDATE users SET kid = NULL")
    page = await sim.walk("Alliances", "Member States", "Members to Fix")
    assert "3003 members without a state" in text(page) and "Members 1/121" in labels(page)
    page = await _ok(sim.click(page, "Next"))
    assert "Members 2/121" in labels(page)


async def test_alliance_states(sim):
    page = await sim.walk("Alliances", "Member States", "Alliance States")
    assert "**Test Alliance** · No state" in text(page)
    page = await _ok(sim.click(page, "Missing States"))
    assert "Gave 1 alliance a state" in text(page) and "**Test Alliance** · State 1" in text(page)
    for status in ("Multistate", "No state"):  # marking it clears its state
        page = await _ok(sim.select(page, "Mark or unmark an alliance as multistate", "Test Alliance"))
        assert f"**Test Alliance** · {status}" in text(page)


async def test_alliance_states_on_a_big_server(big_sim):
    page = await big_sim.walk("Alliances", "Member States", "Alliance States")
    page = await _ok(big_sim.click(page, "Next"))
    page = await _ok(big_sim.select(page, "Mark or unmark an alliance as multistate", "Alliance 29 With A Long Name"))
    assert "**Alliance 29 With A Long Name** · Multistate" in text(page)


async def test_member_states_refuses_who_lost_their_rights(sim):
    page = await sim.walk("Alliances", "Member States", user="global")
    _change("UPDATE admin SET is_initial = 0", db="settings")
    sys.modules["cogs.permission_handler"].PermissionManager._admin_cache.clear()
    assert "Only global administrators" in await _refused(sim.click(page, "State Scan", user="global"))


# --- Player Sync ---


API_KEY = "Bearer test-key"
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

async def _player_sync(sim):
    return await sim.walk("Alliances", "Player Sync")


async def _api_setup(sim):
    return await sim.walk("Alliances", "Player Sync", "API Setup")


async def _set_field(sim, page, field, path):
    label = f"{field} path (leave empty to skip)"
    shown = await sim.select(page, "Pick a field to change its path", field)
    assert list(modal_fields(shown)) == [label]
    return await _ok(sim.submit_modal(shown, {label: path}))


async def _set_up(sim, base_url, key=API_KEY, state_path=""):
    """Sets up the connection, key and fields through the menu. Returns the API Setup screen."""
    page = await _api_setup(sim)
    page = await _ok(_submit(sim, page, "Connection", {"Base URL": base_url,
                                                       "Player path ({id} = player ID)": "/v1/players/{id}"}))
    page = await _ok(_submit(sim, page, "API Key", {"Header name": "Authorization",
                                                    "Key (include Bearer if the API needs it)": key}))
    page = await _ok(sim.click(page, "Fields"))
    page = await _set_field(sim, page, "Name", "player.nick_name")
    page = await _set_field(sim, page, "Furnace level", "player.furnace_level")
    if state_path:
        page = await _set_field(sim, page, "State", state_path)
    return await _ok(sim.click(page, "Back"))


def _hold_sync_jobs(sim):
    """Keeps queued syncs waiting, so the menu's queued state is stable while it is checked."""
    sim.bot.get_cog("ProcessQueue")._handlers.pop("api_sync", None)


async def test_player_sync_not_set_up(sim):
    page = await _player_sync(sim)
    assert title(page).endswith("Player Sync")
    assert entries(page) == ["Auto Sync", "Interval", "Sync Log", "Troop Tiers", "API Setup"]
    assert "Auto Sync" not in entries(page, enabled_only=True)
    assert not {"Sync Now", "Sync One Alliance"} & set(labels(page, enabled_only=True))
    assert "Still needs the base URL, the player path and at least one field" in text(page)
    for part in ("Sync Log", "Troop Tiers", "API Setup"):
        page = await _ok(sim.click(page, part))
        assert title(page).endswith(part)
        page = await _ok(sim.click(page, "Back"))
        assert title(page).endswith("Player Sync")
    assert title(await _ok(sim.click(page, "Back"))).endswith("Alliances")


async def test_connection_and_key(sim):
    page = await _api_setup(sim)
    assert entries(page) == ["Connection", "API Key", "Fields", "Roster", "Request Limits", "Test"]
    assert setting_button(page, "Test").disabled
    assert "must start with http:// or https://" in await _refused(
        _submit(sim, page, "Connection", {"Base URL": "ftp://api.example.com"}))
    page = await _ok(_submit(sim, page, "Connection", {"Base URL": "https://api.example.com",
                                                       "Player path ({id} = player ID)": "/v1/players/{id}"}))
    assert "Connection saved." in text(page) and "https://api.example.com" in text(page)
    page = await _ok(_submit(sim, page, "API Key", {"Key (include Bearer if the API needs it)": API_KEY}))
    assert "API key saved." in text(page) and "••••-key" in text(page) and API_KEY not in text(page)


async def test_fields(sim):
    page = await _ok(sim.click(await _api_setup(sim), "Fields"))
    page = await _set_field(sim, page, "Name", "player.nick_name")
    assert "Name path saved." in text(page) and "**Name:** `player.nick_name`" in text(page)
    page = await _set_field(sim, page, "Power", "")
    assert "Power will be skipped." in text(page) and "Name path saved." not in text(page)
    assert title(await _ok(sim.click(page, "Back"))).endswith("API Setup")


async def test_limits_and_interval(sim):
    page = await _ok(_submit(sim, await _api_setup(sim), "Request Limits",
                             {"Requests per minute": "60", "Requests per day": "5000"}))
    assert "Up to 60 a minute and 5000 a day" in text(page)
    page = await _ok(sim.click(page, "Back"))
    page = await _ok(_submit(sim, page, "Interval", {"Time between syncs": "12h"}))
    assert "runs every 12 hours" in text(page)
    page = await _ok(_submit(sim, page, "Interval", {"Time between syncs": "2d5h"}))
    assert "runs every 2 days and 5 hours" in text(page)
    assert "Type the time in days and hours" in await _refused(
        _submit(sim, page, "Interval", {"Time between syncs": "0h"}))
    assert _sync().load_setting("interval") == 53


def _troop_setup(per_day=1000, alliances=(ALLIANCE_ID,)):
    sync = _sync()
    sync.save_setting("profile", sync.normalise({
        "base_url": "http://127.0.0.1:9", "player_path": "/v1/players/{id}", "per_day": per_day,
        "fields": {"name": "player.nick_name", "infantry_tier": "troops.infantry.tier"},
        "roster_path": "/v1/alliances/{kingdom}/{tag}", "roster_list": "members",
        "roster_id": "id", "roster_fields": {"name": "nick_name"}}))
    for alliance in alliances:
        _change("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", alliance, db="alliance")
        sync.save_tag(alliance, "TST")


async def test_troop_tiers_schedule(sim):
    _troop_setup()
    _hold_sync_jobs(sim)
    page = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    assert "**Each check:** `3` requests" in text(page) and "**Alliances:** Test Alliance" in text(page)
    page = await _ok(sim.select(page, "Pick a schedule", "Every day"))
    assert _sync().load_setting("troop_interval") == 24 and "Troop tiers are checked every day." in text(page)
    page = await _ok(sim.click(page, "Check One Alliance"))
    page = await _ok(sim.select(page, "Pick an alliance to check", "Test Alliance"))
    assert title(page).endswith("Troop Tiers") and "The sync is queued" in text(page)
    assert "already running" in text(await _ok(sim.click(page, "Check Now")))


async def test_costly_troop_schedule_asks_first(sim):
    _troop_setup(per_day=20)
    page = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    shown = await sim.select(page, "Pick a schedule", "Custom...")
    assert list(modal_fields(shown)) == ["Time between troop checks"]
    asked = await _ok(sim.submit_modal(shown, {"Time between troop checks": "1h"}))
    assert title(asked).endswith("Check This Schedule") and "more than your daily limit of 20" in text(asked)
    page = await _ok(sim.click(asked, "Back"))
    assert title(page).endswith("Troop Tiers") and _sync().load_setting("troop_interval") == 168
    shown = await sim.select(page, "Pick a schedule", "Custom...")
    asked = await _ok(sim.submit_modal(shown, {"Time between troop checks": "1h"}))
    asked = await _ok(_submit(sim, asked, "Change It", {"Time between troop checks": "2h"}))
    page = await _ok(sim.click(asked, "Save Anyway"))
    assert _sync().load_setting("troop_interval") == 2 and "checked every 2 hours" in text(page)


async def test_troop_tiers_and_tags_on_a_big_server(big_sim):
    sim = big_sim
    _troop_setup(per_day=100000, alliances=range(100, 130))
    page = await sim.walk("Alliances", "Player Sync", "Troop Tiers")
    assert "All 30 with a roster tag" in text(page) and "Alliances 1/2" in labels(page)
    page = await _ok(sim.click(page, "Next"))
    menu = next(item for row in rows(page) for item in row.children
                if getattr(item, "placeholder", None) == "All alliances with a roster tag")
    assert len(menu.options) == 5
    page = await _ok(sim._interact(sim.users["owner"].select(page, ["125"], custom_id=menu.custom_id)))
    assert "26 of 30 with a roster tag" in text(page)
    assert set(_sync().load_setting("troop_alliances")) == {str(n) for n in range(100, 126)}
    page = await sim.walk("Alliances", "Player Sync", "API Setup", "Roster")
    page = await _ok(sim.click(page, "Next"))
    shown = await sim.select(page, "Pick an alliance to set its tag", "Alliance 28 With A Long Name")
    page = await _ok(sim.submit_modal(shown, {"Alliance tag, as shown in the game": "NEW"}))
    assert "Tag for Alliance 28 With A Long Name saved" in text(page)


async def _upload(sim, page, content):
    return await _submit(sim, page, "Import Setup", {"Setup file": [("api-profile.json", content.encode())]})


async def test_import_and_export(sim):
    page = await _api_setup(sim)
    assert "look like a Player Sync setup file" in await _refused(_upload(sim, page, "not json"))
    page = await _ok(_upload(sim, page, '{"base_url": "https://api.example.com", "player_path": "/v1/players/{fid}", '
                                        '"fields": {"name": "player.nick_name"}}'))
    assert "Setup imported." in text(page) and "Ready to sync" in text(page)
    page = await _ok(_submit(sim, page, "API Key", {"Key (include Bearer if the API needs it)": API_KEY}))
    exported = await sim.click(page, "Export Setup")
    message, private = exported.screen
    assert private and [a.filename for a in message.attachments] == ["api-profile.json"]
    data = sim.env.backend.cdn.get(message.attachments[0].url).decode("utf-8")
    assert '"base_url": "https://api.example.com"' in data and "test-key" not in data


async def test_testing_one_player(sim, fake_api):
    page = await _set_up(sim, fake_api)
    assert "numbers only" in await _refused(_submit(sim, page, "Test", {"Player ID": "abc"}))
    page = await _ok(_submit(sim, page, "Test", {"Player ID": "10001"}))
    assert f"{_theme().verifiedIcon} Test with player `10001`" in text(page)
    assert "• Name: `Synced001` → Synced001" in text(page) and "• Power: skipped" in text(page)


async def test_testing_with_a_rejected_key(sim, fake_api):
    page = await _set_up(sim, fake_api, key="Bearer wrong-key")
    page = await _ok(_submit(sim, page, "Test", {"Player ID": "10001"}))
    assert f"{_theme().deniedIcon} Test with player `10001`" in text(page)
    assert "error 401" in text(page) and _sync().KEY_REJECTED in text(page)


async def test_sync_now_and_auto_sync(sim, fake_api):
    _hold_sync_jobs(sim)
    page = await _ok(sim.click(await _set_up(sim, fake_api), "Back"))
    page = await _ok(sim.click(page, "Sync Now"))
    assert "The sync is queued" in text(page) and "**Waiting to start**" in text(page)
    page = await _ok(sim.click(page, "Sync Now"))
    assert "already running or waiting to start" in text(page)
    page = await _ok(sim.click(page, "Auto Sync"))
    assert setting_button(page, "Auto Sync").label == "On" and "Automatic sync is on." in text(page)
    page = await _ok(sim.click(page, "Auto Sync"))
    assert setting_button(page, "Auto Sync").label == "Off" and "Automatic sync is off." in text(page)


async def test_sync_one_alliance(sim, fake_api):
    _hold_sync_jobs(sim)
    page = await _ok(sim.click(await _set_up(sim, fake_api), "Back"))
    page = await _ok(sim.click(await _ok(sim.click(page, "Sync One Alliance")), "Back"))
    assert title(page).endswith("Player Sync")
    page = await _ok(sim.click(page, "Sync One Alliance"))
    page = await _ok(sim.select(page, "Pick an alliance to sync", "Test Alliance"))
    assert "The sync is queued" in text(page)
    jobs = sim.bot.get_cog("ProcessQueue").get_queued_processes_by_action("api_sync")
    assert [job["details"]["alliance_id"] for job in jobs] == [ALLIANCE_ID]


async def test_player_sync_is_for_global_admins(sim):
    assert "Player Sync" not in entries(await sim.walk("Alliances", user="server"))
    assert "Only global administrators" in await _refused(sim.click(await _player_sync(sim), "Interval", user="server"))


# --- Player Sync: the Sync Log channel, shared with Channel Setup ---


async def test_sync_log_channel_is_shared_with_channel_setup(sim):
    page = await _ok(sim.click(await _player_sync(sim), "Sync Log"))
    assert "**Test Alliance**\n-# No channel yet" in text(page)
    page = await _ok(_pick_channel(sim, page, sim.channel))
    assert f"Results for Test Alliance go to <#{sim.channel.id}>" in text(page)
    alliances = await sim.walk("Alliances")
    setup = await _ok(sim.click(await _ok(sim.select(alliances, "Pick an alliance to manage", "Test Alliance")),
                                "Channel Setup"))
    await _ok(sim.click(setup, "Sync Log"))
    page = await _ok(sim.click(await _player_sync(sim), "Sync Log"))
    assert "No channel yet" in text(page) and setting_button(page, "Test Alliance").disabled


async def test_sync_log_channels_on_a_big_server(big_sim):
    sim = big_sim
    page = await _ok(sim.click(await _player_sync(sim), "Sync Log"))
    page = await _ok(sim.click(page, "Next"))
    page = await _ok(sim.select(page, "Pick an alliance to set its channel", "Alliance 29 With A Long Name"))
    page = await _ok(_pick_channel(sim, page, sim.channel))
    assert f"**Alliance 29 With A Long Name** · <#{sim.channel.id}>" in text(page)
    page = await _ok(sim.click(page, "Alliance 29 With A Long Name"))
    assert "no longer posted" in text(page) and f"<#{sim.channel.id}>" not in text(page)


async def test_sync_log_keep_and_delete_after(sim):
    sync = _sync()
    page = await _ok(sim.click(await _player_sync(sim), "Sync Log"))
    assert setting_button(page, "Keep Results").label == "Changes"
    page = await _ok(sim.click(page, "Keep Results"))
    assert setting_button(page, "Keep Results").label == "None" and sync.load_setting("keep") == "none"
    label = "Minutes before deleting (1 to 1440)"
    page = await _ok(_submit(sim, page, "Delete After", {label: "30"}))
    assert setting_button(page, "Delete After").label == "30 minutes" and sync.load_setting("keep_minutes") == 30
    assert "from 1 to 1440" in await _refused(_submit(sim, page, "Delete After", {label: "0"}))
    assert sync.load_setting("keep_minutes") == 30
    page = await _ok(sim.click(page, "Keep Results"))
    assert setting_button(page, "Keep Results").label == "All" and "Delete After" not in entries(page)


async def _wait_for_sync_results(sim, heading, seconds=30.0):
    """The text of the finished Sync Log message, once the queue has no sync left; None on timeout."""
    queue = sim.bot.get_cog("ProcessQueue")
    deadline = asyncio.get_running_loop().time() + seconds
    while asyncio.get_running_loop().time() < deadline:
        await sim.env.settle()
        done = not queue.get_queued_processes_by_action("api_sync", statuses=("queued", "active"))
        posts = [text(m) for m in sim.channel.history() if title(m).endswith(heading)]
        if done and len(posts) == 1 and "Checked `" in posts[0]:
            return posts[0]
        await asyncio.sleep(0.2)
    return None


async def _sync_test_alliance(sim, page):
    """Syncs the test alliance from the API Setup screen and returns what the Sync Log says."""
    _sync().set_sync_channel(ALLIANCE_ID, sim.channel.id)
    page = await _ok(sim.click(await _ok(sim.click(page, "Back")), "Sync One Alliance"))
    await _ok(sim.select(page, "Pick an alliance to sync", "Test Alliance"))
    post = await _wait_for_sync_results(sim, "Player Sync: Test Alliance")
    assert post is not None, "the sync didn't finish within 30 seconds"
    return post


async def test_sync_run_posts_its_results_in_the_sync_log(sim, fake_api):
    page = await _set_up(sim, fake_api, state_path="player.kid")
    page = await _ok(_submit(sim, page, "Request Limits", {"Requests per minute": "600", "Requests per day": "1000"}))
    _change("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", ALLIANCE_ID, db="alliance")
    post = await _sync_test_alliance(sim, page)
    assert "Checked `3/3` members." in post and "Synced001" in post
    assert f"\u200e**\u2068Blizzard\u2069** · State 1 {_theme().forwardIcon} 456 · `10003`" in post
    assert "removes itself" not in post


async def test_roster_sync_reads_the_alliance_in_one_request(sim, fake_api):
    page = await _set_up(sim, fake_api)
    _change("UPDATE alliance_list SET kid = 1 WHERE alliance_id = ?", ALLIANCE_ID, db="alliance")
    page = await _ok(sim.click(page, "Roster"))
    page = await _ok(_submit(sim, page, "Roster Paths", {
        "Roster path ({kingdom} and {tag})": "/v1/alliances/{kingdom}/{tag}", "Member list path": "members",
        "Player ID path (inside each member)": "id"}))
    shown = await sim.select(page, "Pick a member field to change its path", "Name")
    page = await _ok(sim.submit_modal(shown, {"Name path (leave empty to skip)": "nick_name"}))
    shown = await sim.select(page, "Pick an alliance to set its tag", "Test Alliance")
    page = await _ok(sim.submit_modal(shown, {"Alliance tag, as shown in the game": "TA"}))
    assert "Ready" in text(page) and "**Test Alliance:** `TA` in State 1" in text(page)
    page = await _ok(sim.click(page, "Back"))
    assert "On for 1 alliance" in text(page)
    assert "Checked `3/3` members." in await _sync_test_alliance(sim, page)
    assert ROSTER_HITS == ["/v1/alliances/1/TA"]
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        names = dict(db.execute("SELECT fid, nickname FROM users").fetchall())
    assert names[10001] == "Roster001" and names[10002] == "Roster002" and names[10003] == "Synced003"


async def _wait_for_members(fids, seconds=30.0):
    """{fid: (nickname, furnace_lv, kid)} once every ID is in the alliance; None on timeout."""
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
    await _set_up(sim, fake_api, state_path="player.kid")
    page = await _ok(sim.select(await sim.walk("Alliances"), "Pick an alliance to manage", "Test Alliance"))
    page = await _ok(sim.click(page, "Manage Members"))
    await _ok(_submit(sim, page, "Add Members", {"IDs, or a pasted CSV or TSV table": "20001\n20010"}))
    stored = await _wait_for_members([20001, 20010])
    assert stored is not None, "the members weren't added within 30 seconds"
    assert stored[20001] == ("Synced001", 30, 1)
    assert stored[20010] == ("Player 20010", 0, None), "an ID the API doesn't know keeps the placeholder"


# --- /w ---


async def test_w_shows_a_stored_profile(sim):
    _change("UPDATE users SET power = 1234567, avatar_url = 'https://i.example.com/7.png' WHERE fid = 10001")
    result = await sim.users["member"].slash(sim.channel, "w", id="10001")
    profile = result.followups[-1].message
    assert title(profile).endswith("Frosty") and "Power:** `1,234,567`" in text(profile)
    assert "Test Alliance" in text(profile) and "Stored profile" in text(profile)
