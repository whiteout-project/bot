"""Alliances: the overview, one alliance, its channels, members and history, transfers, exports and rankings."""
import sqlite3
import sys
from contextlib import closing

import pytest

from sim_harness import (ALLIANCE_ID, MEMBERS, entries, labels, rows, setting_button, text, title)

pytestmark = pytest.mark.asyncio

PICK_ALLIANCE = "Pick an alliance to manage"
PICK_MEMBERS = "Pick members to change…"
OTHER = 2


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


def _stored(sql, *args, db="users"):
    with closing(sqlite3.connect(f"db/{db}.sqlite")) as conn:
        return conn.execute(sql, args).fetchall()


def _change(sql, *args, db="users"):
    with closing(sqlite3.connect(f"db/{db}.sqlite")) as conn, conn:
        conn.execute(sql, args)


def _second_alliance(sim, state=None, locked=0):
    _change("INSERT INTO alliance_list (alliance_id, name, discord_server_id, kid, state_locked) "
            "VALUES (?, 'Second Alliance', ?, ?, ?)", OTHER, sim.guild.id, state, locked, db="alliance")


def _options(message, placeholder):
    return next([o.label for o in item.options] for row in rows(message) for item in row.children
                if getattr(item, "placeholder", None) == placeholder)


async def alliance_page(sim, user="owner", name="Test Alliance"):
    return await _ok(sim.select(await sim.walk("Alliances", user=user), PICK_ALLIANCE, name, user=user))


async def manage_members(sim, user="owner"):
    return await _ok(sim.click(await alliance_page(sim, user), "Manage Members", user=user))


async def _posts(sim, count=1):
    """The newest messages the bot posted in the channel."""
    return [message async for message in sim.bot.get_channel(sim.channel.id).history(limit=count)]


# --- The overview ---


async def test_overview_offers_what_the_admin_may_use(sim):
    menu = await sim.walk("Alliances")
    assert "1 alliance · 3 members" in text(menu)
    everything = ["Add Alliance", "Transfer Members", "Export Members", "Self-Registration", "Member States",
                  "Player Sync"]
    assert entries(menu) == everything and "Main Menu" in labels(menu)
    assert entries(await sim.walk("Alliances", user="server")) == everything[:3]
    assert entries(await sim.walk("Alliances", user="alliance")) == []


async def test_big_server_finds_an_alliance_on_any_page(big_sim):
    sim = big_sim
    menu = await sim.walk("Alliances")
    assert "31 alliances · 3003 members" in text(menu)
    menu = await _ok(sim.click(menu, "Next"))
    page = await _ok(sim.select(menu, PICK_ALLIANCE, "Alliance 29 With A Long Name"))
    assert title(page).endswith("Alliance 29 With A Long Name")
    page = await _ok(sim.click(page, "Next"))
    assert "Alliances 2/2" in labels(page)


async def test_empty_server_can_add_its_first_alliance(empty_sim):
    sim = empty_sim
    menu = await sim.walk("Alliances")
    assert "0 alliances" in text(menu)
    form = await sim.click(menu, "Add Alliance")
    page = await _ok(sim.submit_modal(form, {"Alliance Name": "Newcomers", "State # (optional)": "245"}))
    assert title(page).endswith("Newcomers") and "Alliance created" in text(page)
    assert _stored("SELECT name, kid, state_locked FROM alliance_list", db="alliance") == [("Newcomers", 245, 0)]
    assert _stored("SELECT status FROM giftcodecontrol", db="giftcode") == [(1,)]


async def test_add_alliance_refuses_a_bad_state(sim):
    form = await sim.click(await sim.walk("Alliances"), "Add Alliance")
    refused = await sim.submit_modal(form, {"Alliance Name": "Other", "State # (optional)": "north"})
    assert refused.screen[1] and "whole number" in refused.screen[0].content
    assert len(_stored("SELECT 1 FROM alliance_list", db="alliance")) == 1


# --- One alliance ---


async def test_alliance_page_shows_its_settings(sim):
    page = await alliance_page(sim)
    assert "3 members · Highest Level 30 · Average Level 24" in text(page)
    assert entries(page) == ["Manage Members", "Channel Setup", "History", "Power Rankings", "Home State", "State Lock",
                             "Auto-remove Transfers"]
    assert labels(page)[-3:] == ["Back", "Rename", "Delete"]


async def test_home_state_comes_before_the_lock(sim):
    page = await _ok(sim.click(await alliance_page(sim), "State Lock"))
    assert "Set the **Home State** first" in text(page)
    form = await sim.click(page, "Home State")
    page = await _ok(sim.submit_modal(form, {"State # (empty = not set)": "245"}))
    assert setting_button(page, "Home State").label == "#245"
    page = await _ok(sim.click(page, "State Lock"))
    assert setting_button(page, "State Lock").label == "On"
    assert _stored("SELECT kid, state_locked FROM alliance_list", db="alliance") == [(245, 1)]
    page = await _ok(sim.submit_modal(await sim.click(page, "Home State"), {"State # (empty = not set)": ""}))
    assert (setting_button(page, "Home State").label, setting_button(page, "State Lock").label) == ("Not set", "Off")


async def test_auto_remove_transfers_is_a_switch(sim):
    page = await _ok(sim.click(await alliance_page(sim), "Auto-remove Transfers"))
    assert setting_button(page, "Auto-remove Transfers").label == "On"
    page = await _ok(sim.click(page, "Auto-remove Transfers"))
    assert setting_button(page, "Auto-remove Transfers").label == "Off"


async def test_rename(sim):
    page = await _ok(sim.click(await alliance_page(sim), "Channel Setup"))
    page = await _ok(_pick_channel(sim, page, 0, sim.channel))
    page = await _ok(sim.click(page, "Info Message"))
    (message_id,), = _stored("SELECT info_message_id FROM id_channels", db="id_channel")
    page = await _ok(sim.click(page, "Back"))
    page = await _ok(sim.submit_modal(await sim.click(page, "Rename"), {"Alliance Name": "Renamed"}))
    assert title(page).endswith("Renamed")
    posted = await sim.bot.get_channel(sim.channel.id).fetch_message(message_id)
    assert "Renamed" in posted.content


async def test_switching_goes_straight_to_another_alliance(sim):
    _second_alliance(sim)
    page = await _ok(sim.select(await alliance_page(sim), "Switch to another alliance", "Second Alliance"))
    assert title(page).endswith("Second Alliance") and "No members yet" in text(page)


async def test_delete_takes_everything_of_the_alliance_with_it(sim):
    asked = await _ok(sim.click(await alliance_page(sim), "Delete"))
    assert title(asked).endswith("Delete Test Alliance?") and "3 members" in text(asked)
    page = await _ok(sim.click(asked, "Back"))
    assert title(page).endswith("Test Alliance") and len(_stored("SELECT 1 FROM users")) == 3
    menu = await _ok(sim.click(await _ok(sim.click(page, "Delete")), "Delete"))
    assert "Deleted **Test Alliance** and its 3 members" in text(menu)
    assert not _stored("SELECT 1 FROM users") and not _stored("SELECT 1 FROM alliance_list", db="alliance")


async def test_only_admins_of_the_alliance_manage_it(sim):
    page = await alliance_page(sim, user="alliance")
    _change("DELETE FROM admin WHERE id = ?", sim.users["alliance"].id, db="settings")  # while the page is open
    sys.modules["cogs.permission_handler"].PermissionManager._admin_cache = None
    refused = await sim.click(page, "Auto-remove Transfers", user="alliance")
    assert refused.screen[1] and "permission" in refused.screen[0].content


# --- Channel Setup and Self-Registration ---


async def _pick_channel(sim, message, number, channel):
    picker = [item for row in rows(message) for item in row.children if hasattr(item, "channel_types")][number]
    return await sim._interact(sim.users["owner"].select(message, [channel], custom_id=picker.custom_id))


async def test_channel_setup_saves_and_removes_each_channel(sim):
    page = await _ok(sim.click(await alliance_page(sim), "Channel Setup"))
    names = ["ID Channel", "Activity Log", "Redemption Log", "Sync Log"]
    assert entries(page) == names and not entries(page, enabled_only=True)
    for number in range(4):
        page = await _ok(_pick_channel(sim, page, number, sim.channel))
    assert entries(page, enabled_only=True) == [*names, "Info Message"]
    for name in names:
        page = await _ok(sim.click(page, name))
    assert not entries(page, enabled_only=True)


async def test_an_id_channel_belongs_to_one_alliance(sim):
    _second_alliance(sim)
    page = await _ok(sim.click(await alliance_page(sim, name="Second Alliance"), "Channel Setup"))
    await _ok(_pick_channel(sim, page, 0, sim.channel))
    page = await _ok(sim.click(await alliance_page(sim), "Channel Setup"))
    page = await _ok(_pick_channel(sim, page, 0, sim.channel))
    assert "already the ID Channel for **Second Alliance**" in text(page)
    assert _stored("SELECT alliance_id FROM id_channels", db="id_channel") == [(OTHER,)]


async def test_info_message_follows_its_switches(sim):
    page = await _ok(sim.click(await alliance_page(sim), "Channel Setup"))
    page = await _ok(_pick_channel(sim, page, 0, sim.channel))
    page = await _ok(sim.click(page, "Info Message"))
    assert setting_button(page, "Pin Info Message").label == "On"
    saved = "SELECT info_message_id FROM id_channels"
    (message_id,), = _stored(saved, db="id_channel")
    posted = await sim.bot.get_channel(sim.channel.id).fetch_message(message_id)
    assert "Post your in-game ID here" in posted.content and posted.pinned
    page = await _ok(sim.click(page, "Info Message"))
    assert _stored(saved, db="id_channel") == [(None,)] and "Pin Info Message" not in entries(page)


async def test_self_registration_settings(sim):
    page = await sim.walk("Alliances", "Self-Registration")
    names = ["Register Command", "Alliance Moves", "Catch Up", "Reply to Invalid Posts"]
    before = {name: setting_button(page, name).label for name in names}
    for name in names:
        page = await _ok(sim.click(page, name))
        assert {before[name], setting_button(page, name).label} == {"On", "Off"}
    form = await sim.click(page, "Scan Limit")
    refused = await sim.submit_modal(form, {"Messages per channel (1-200)": "500"})
    assert "between 1 and 200" in refused.screen[0].content
    page = await _ok(sim.submit_modal(await sim.click(page, "Scan Limit"), {"Messages per channel (1-200)": "80"}))
    assert setting_button(page, "Scan Limit").label == "80"
    page = await _ok(sim.submit_modal(await sim.click(page, "Delete Replies"),
                                      {"Seconds, 0 = never (0-300)": "0"}))
    assert setting_button(page, "Delete Replies").label == "Never"


# --- Manage Members ---


async def test_member_actions_appear_once_someone_is_picked(sim):
    page = await manage_members(sim)
    assert labels(page)[-5:] == ["Back", "Add Members", "Bulk Edit", "Import", "Export"]
    assert "Remove" not in labels(page)
    page = await _ok(sim.select(page, PICK_MEMBERS, "Frosty"))
    assert "1 member selected:** Frosty (`10001`)" in text(page)
    assert {"Edit", "Discord", "Discipline", "Remove"} <= set(labels(page, enabled_only=True))
    assert "Transfer" not in labels(page, enabled_only=True)  # there is no other alliance


async def test_edit_changes_a_member(sim):
    page = await _ok(sim.select(await manage_members(sim), PICK_MEMBERS, "Frosty"))
    form = await sim.click(page, "Edit")
    page = await _ok(sim.submit_modal(form, {"Name": "Frostier", "Power (optional)": "134.5M"}))
    assert "Frostier" in text(page) and "Power 134.5M" in text(page)


async def test_bulk_edit_lists_the_lines_it_could_not_read(sim):
    page = await manage_members(sim)
    field = "Per line: id, name, level, state, power, CP"
    result = await _ok(sim.submit_modal(await sim.click(page, "Bulk Edit"),
                                        {field: "10001, Snowy\nnonsense\n10002, Ice, high"}))
    assert title(result) == "Member Changes" and "Members updated: 1" in text(result)
    assert "couldn't be read: 2" in text(result)
    page = await _ok(sim.click(result, "Back"))
    assert "Snowy" in text(page)
    page = await _ok(sim.submit_modal(await sim.click(page, "Bulk Edit"), {field: "10001, Frosty"}))
    assert "Members updated: 1" in text(page) and "Manage Members" in title(page)


async def test_filter_sort_and_unnamed(sim):
    _change("UPDATE users SET nickname = 'Player 10003' WHERE fid = 10003")
    page = await manage_members(sim)
    assert "1 member without a name" in text(page)
    page = await _ok(sim.click(page, "Unnamed"))
    assert _options(page, PICK_MEMBERS) == ["Player 10003"]
    page = await _ok(sim.click(page, "Clear Filter"))
    page = await _ok(sim.submit_modal(await sim.click(page, "Filter"), {"Name contains": "GLA"}))
    assert _options(page, PICK_MEMBERS) == ["Glacier"] and "name has `GLA` · 1 found" in text(page)
    page = await _ok(sim.submit_modal(await sim.click(page, "Filter"), {"Name contains": "nobody"}))
    assert "No members match this filter" in text(page)
    page = await _ok(sim.click(page, "Clear Filter"))
    page = await _ok(sim.select(page, "Sort by…", "Sort: Lowest furnace level first"))
    assert _options(page, PICK_MEMBERS)[0] == "Player 10003"


async def test_select_ids_reports_unknown_ones(sim):
    page = await manage_members(sim)
    page = await _ok(sim.submit_modal(await sim.click(page, "Select IDs"),
                                      {"IDs, separated by commas or lines": "10001, 10002, 999"}))
    assert "2 members selected" in text(page) and "Not in this alliance: `999`" in text(page)


async def test_remove_asks_first_and_is_logged(sim):
    _change("INSERT INTO alliance_logs VALUES (?, ?)", ALLIANCE_ID, sim.channel.id, db="settings")
    page = await _ok(sim.select(await manage_members(sim), PICK_MEMBERS, "Frosty"))
    asked = await _ok(sim.click(page, "Remove"))
    assert "Frosty (`10001`)" in text(asked)
    page = await _ok(sim.click(asked, "Back"))
    assert "1 member selected" in text(page)
    page = await _ok(sim.click(await _ok(sim.click(page, "Remove")), "Remove"))
    assert "Removed 1 member" in text(page) and not _stored("SELECT 1 FROM users WHERE fid = 10001")
    log, = await _posts(sim)
    assert title(log).endswith("Members Removed") and "Frosty (`10001`)" in text(log)


async def test_discord_link_is_set_and_removed(sim):
    page = await _ok(sim.select(await manage_members(sim), PICK_MEMBERS, "Frosty"))
    link = await _ok(sim.click(page, "Discord"))
    assert "Not linked" in text(link) and "Remove Link" not in labels(link, enabled_only=True)
    picker = rows(link)[0].children[0]
    link = await _ok(sim._interact(sim.users["owner"].select(link, [sim.users["member"]], custom_id=picker.custom_id)))
    member_id = sim.users["member"].id
    assert f"<@{member_id}>" in text(link)
    assert _stored("SELECT discord_id FROM users WHERE fid = 10001") == [(member_id,)]
    page = await _ok(sim.click(link, "Back"))
    assert f"<@{member_id}>" in text(page)
    link = await _ok(sim.click(await _ok(sim.click(page, "Discord")), "Remove Link"))
    assert "Link removed" in text(link) and _stored("SELECT discord_id FROM users WHERE fid = 10001") == [(None,)]


async def _import(sim, page, content, name="members.csv"):
    form = await sim.click(page, "Import")
    return await sim.submit_modal(form, {"CSV file": [(name, content.encode())]})


async def test_import_updates_members_and_adds_new_ones(sim):
    page = await manage_members(sim)
    click = await _import(sim, page, "ID,Name,FC Level\n10001,Snowy,FC 10\n777,Newbie,20\n")
    assert not click.raised and not click.logged
    page = sim.current(page)
    assert "Members updated: 1" in text(page) and "New members being added: 1" in text(page)
    await sim.env.settle()
    assert _stored("SELECT nickname, furnace_lv FROM users WHERE fid = 10001") == [("Snowy", 80)]
    refused = await _import(sim, page, "hello", name="notes.png")
    assert "Upload a `.csv` file" in refused.screen[0].content
    await _import(sim, page, "Name\nnobody\n")
    assert "has no player IDs" in text(sim.current(page))


async def test_add_members_shows_its_progress_privately(sim):
    page = await manage_members(sim)
    form = await sim.click(page, "Add Members")
    click = await sim.submit_modal(form, {"IDs, or a pasted CSV or TSV table": "10001\n888"})
    assert not click.problems(), click.problems()
    message, private = click.screen
    assert private and "Test Alliance" in title(message) and "Added" in text(message)


async def test_member_added_report_fits_a_message(sim):
    report = sys.modules["cogs.alliance_member_operations"].MemberAddReport("Test Alliance", 900)
    for number in range(300):
        report.added.append((number, f"Player with a long name {number}"))
        report.failed.append(str(100000000 + number))
        report.existing.append((number, f"Known player {number}"))
    from v2_text import v2_text
    for layout in (report.progress("note"), report.result(), report.log("admin", 1)):
        assert len(v2_text(layout)) < 4000


async def test_big_alliance_keeps_picks_across_pages(big_sim):
    sim = big_sim
    _change("UPDATE users SET power = 123456789012, combat_power = 1234567890, discord_id = 123456789012345678, "
            "infantry_tier = 10, lancer_tier = 11, marksman_tier = 12 WHERE alliance = '100'")
    page = await _ok(sim.click(await alliance_page(sim, name="Alliance 00 With A Long Name"), "Manage Members"))
    assert "Page 1/7" in labels(page)
    first = _options(page, PICK_MEMBERS)
    page = await _ok(sim.select(page, PICK_MEMBERS, first[0]))
    page = await _ok(sim.click(page, "Next"))
    page = await _ok(sim.select(page, PICK_MEMBERS, _options(page, PICK_MEMBERS)[0]))
    assert "2 members selected" in text(page) and "more" not in text(page)
    ids = ",".join(str(20000 + n) for n in range(100))
    page = await _ok(sim.submit_modal(await sim.click(page, "Select IDs"),
                                      {"IDs, separated by commas or lines": ids}))
    assert "100 members selected" in text(page) and "and 90 more" in text(page)


# --- Transfer Members ---


async def test_transfer_from_manage_members(sim):
    _second_alliance(sim)
    page = await _ok(sim.select(await manage_members(sim), PICK_MEMBERS, "Frosty"))
    page = await _ok(sim.click(page, "Transfer"))
    assert "1 member selected" in text(page) and "Transfer" not in labels(page, enabled_only=True)
    page = await _ok(sim.select(page, "Pick their new alliance…", "Second Alliance"))
    page = await _ok(sim.click(page, "Transfer"))
    assert "Moved 1 member to **Second Alliance**" in text(page)
    assert _stored("SELECT alliance FROM users WHERE fid = 10001") == [(str(OTHER),)]
    page = await _ok(sim.click(page, "Back"))
    assert "Manage Members" in title(page) and "2 members" in text(page)


async def test_transfer_finds_members_by_id_and_keeps_the_state_lock(sim):
    _second_alliance(sim, state=9, locked=1)
    page = await sim.walk("Alliances", "Transfer Members")
    page = await _ok(sim.submit_modal(await sim.click(page, "Find by ID"),
                                      {"IDs, separated by commas or lines": "10001,5"}))
    assert "1 member selected" in text(page) and "Not in Test Alliance: `5`" in text(page)
    page = await _ok(sim.select(page, "Pick their new alliance…", "Second Alliance"))
    page = await _ok(sim.click(page, "Transfer"))
    assert "Nobody was moved" in text(page) and "only accepts State 9" in text(page)
    assert title(await _ok(sim.click(page, "Back"))).endswith("Alliances")


async def test_transfer_on_a_big_server(big_sim):
    sim = big_sim
    page = await sim.walk("Alliances", "Transfer Members")
    page = await _ok(sim.select(page, "Pick the alliance they're in…", "Alliance 01 With A Long Name"))
    assert {"Alliances 1/2", "Members 1/4"} <= set(labels(page))
    page = await _ok(sim.select(page, "Pick the members to move…", _options(page, "Pick the members to move…")[3]))
    page = await _ok(sim.select(page, "Pick their new alliance…", "Alliance 02 With A Long Name"))
    page = await _ok(sim.click(page, "Transfer"))
    assert "Moved 1 member" in text(page)


# --- Export Members ---


async def _exported(sim, user="owner"):
    dm = await (await sim.bot.fetch_user(sim.users[user].id)).create_dm()
    message = [m async for m in dm.history(limit=1)][0]
    return message.content, (await message.attachments[0].read()).decode().splitlines()


async def test_export_everything_or_the_listed_members(sim):
    _second_alliance(sim)
    page = await sim.walk("Alliances", "Export Members")
    page = await _ok(sim.click(page, "Export"))
    assert "sent to you as a direct message" in text(page)
    content, lines = await _exported(sim)
    assert "All Alliances** · 3 members" in content and lines[1].startswith("Test Alliance,10001,Frosty,30,1")
    page = await _ok(sim.select(await manage_members(sim), PICK_MEMBERS, "Frosty"))
    page = await _ok(sim.submit_modal(await sim.click(page, "Filter"), {"Name contains": "Bliz"}))
    page = await _ok(sim.click(page, "Export"))
    page = await _ok(sim.select(page, "Pick the columns…", "ID"))
    page = await _ok(sim.select(page, "File type", "TSV"))
    page = await _ok(sim.click(page, "Export"))
    assert (await _exported(sim))[1] == ["ID", "10003"]


async def test_export_holds_only_the_alliances_of_the_admin(big_sim):
    sim = big_sim
    _change("DELETE FROM adminserver", db="settings")
    page = await sim.walk("Alliances", "Export Members", user="server")
    page = await _ok(sim.click(await _ok(sim.click(page, "Next", user="server")), "Export", user="server"))
    content, lines = await _exported(sim, "server")
    assert "3003 members" in content and len(lines) == 3004


# --- Power Rankings ---


async def test_power_rankings(big_sim):
    sim = big_sim
    _change("UPDATE users SET power = fid * 100000, power_updated_at = '2026-12-01T10:00:00+00:00', "
            "combat_power = 123456789 WHERE alliance = '100'")
    page = await _ok(sim.click(await alliance_page(sim, name="Alliance 00 With A Long Name"), "Power Rankings"))
    assert "**1\\. Player0099LongName** · 2,009,900,000" in text(page) and "Page 1/5" in labels(page)
    assert "**20\\. " in text(page)
    page = await _ok(sim.click(page, "Next"))
    assert "**21\\. " in text(page)


async def test_power_rankings_without_power(sim):
    page = await _ok(sim.click(await alliance_page(sim), "Power Rankings"))
    assert text(page).count("No power yet") == len(MEMBERS)


# --- History ---


def _seed_changes(rows):
    with closing(sqlite3.connect("db/changes.sqlite")) as db, db:
        for table, *values in rows:
            columns = "old_nickname, new_nickname" if table == "nickname_changes" else "old_furnace_lv, new_furnace_lv"
            db.execute(f"INSERT INTO {table} (fid, {columns}, change_date) VALUES (?, ?, ?, datetime('now', ?))", values)


async def test_history_by_kind_period_and_member(sim):
    _seed_changes([("furnace_changes", 10001, 29, 30, "-1 hours"), ("furnace_changes", 10002, 24, 25, "-20 days"),
                   ("furnace_changes", 555, 1, 2, "-1 hours"), ("nickname_changes", 10003, "Bliz", "Blizzard", "-2 days")])
    page = await _ok(sim.click(await alliance_page(sim), "History"))
    assert "1 change · Last 7 days" in text(page) and "**Frosty** · Level 29 → Level 30" in text(page)
    page = await _ok(sim.select(page, "Pick a period…", "All time"))
    assert "2 changes" in text(page) and "**Glacier**" in text(page)
    page = await _ok(sim.select(page, "Pick a member…", "Glacier"))
    assert "**Glacier** (`10002`) · 1 change" in text(page)
    page = await _ok(sim.submit_modal(await sim.click(page, "Find by ID"), {"Player ID": "10003"}))
    assert "**Blizzard** (`10003`) · 0 changes" in text(page)
    page = await _ok(sim.select(page, "Pick what changed…", "Name"))
    assert "Bliz → Blizzard" in text(page)
    page = await _ok(sim.submit_modal(await sim.click(page, "Find by ID"), {"Player ID": "555"}))
    assert "Not in this alliance: `555`" in text(page)
    assert title(await _ok(sim.click(page, "Back"))).endswith("Test Alliance")


async def test_history_shows_power_changes_and_posts_them(sim):
    changes = sys.modules["cogs.alliance_power_changes"]
    from datetime import datetime, timezone
    changes.record_change(10001, "power", 100_000_000, 134_500_000, datetime.now(timezone.utc).isoformat())
    page = await _ok(sim.click(await alliance_page(sim), "History"))
    page = await _ok(sim.select(page, "Pick what changed…", "Power"))
    assert "100,000,000 → 134,500,000" in text(page) and "+34%" in text(page)
    page = await _ok(sim.click(page, "Post to Channel"))
    page = await _ok(_pick_channel(sim, page, 0, sim.channel))
    assert f"Posted in <#{sim.channel.id}>" in text(page)
    post, = await _posts(sim)
    assert "Power Changes · Test Alliance" in title(post) and "Requested by" in text(post)


async def test_history_of_a_big_alliance(big_sim):
    sim = big_sim
    _seed_changes([("nickname_changes", 20000 + n, f"Old name of player {n}", f"New name of player {n}", "-1 hours")
                   for n in range(100)])
    page = await _ok(sim.click(await alliance_page(sim, name="Alliance 00 With A Long Name"), "History"))
    page = await _ok(sim.select(page, "Pick what changed…", "Name"))
    assert "100 changes" in text(page) and {"Page 1/5", "Members 1/5"} <= set(labels(page))
    page = await _ok(sim.click(page, "Post to Channel"))
    await _ok(_pick_channel(sim, page, 0, sim.channel))
