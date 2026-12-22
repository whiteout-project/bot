"""Moving yourself to another alliance, and deleting several notifications at once."""
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from sim_harness import ALLIANCE_ID, Click, labels, title

pytestmark = pytest.mark.asyncio
OTHER_ALLIANCE = 2


def _description(message):
    return message.embeds[0].description or ""


def _row_labels(message):
    return [[item.label for item in row.children if getattr(item, "label", None)] for row in message.components]


def _alliance_of(fid):
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        return int(db.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()[0])


def seed_moves(sim, *, linked=True):
    """A second alliance, /register on, and Frosty linked to the plain member."""
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (?, 'Second Alliance', ?)",
                   (OTHER_ALLIANCE, sim.guild.id))
    sim.bot.get_cog("AllianceRegistration").set_registration_enabled(True)
    if linked:
        with closing(sqlite3.connect("db/users.sqlite")) as db, db:
            db.execute("UPDATE users SET discord_id = ?, discord_server_id = ? WHERE fid = 10001",
                       (sim.users["member"].id, sim.guild.id))


async def register(sim, alliance=OTHER_ALLIANCE):
    return await sim.users["member"].slash(sim.channel, "register", id=10001, alliance=alliance)


async def turn_moves_on(sim):
    menu = await sim.walk("Alliances", "Self-Registration")
    return await sim.click(menu, "Alliance Moves: Off")


# --- Moving to another alliance ------------------------------------------------------------


async def test_menu_toggles_alliance_moves(sim):
    menu = await sim.walk("Alliances", "Self-Registration")
    assert _row_labels(menu) == [["Self-Registration: Off", "Alliance Moves: Off"],
                                 ["Startup Scan: On", "Reply to Invalid: Off"],
                                 ["Edit Scan Limit", "Edit Auto-Delete", "Back"]]
    assert "**Alliance Moves:** `disabled`" in _description(menu)
    on = await sim.click(menu, "Alliance Moves: Off")
    assert not on.problems(), on.problems()
    assert "**Alliance Moves:** `enabled`" in _description(on.screen[0])
    assert "Alliance Moves: On" in labels(on.screen[0])


async def test_register_only_names_the_alliance_while_moves_are_off(sim):
    seed_moves(sim)
    reply = (await register(sim)).response
    assert reply.ephemeral and "It's in **Test Alliance**, not **Second Alliance**" in reply.message.content
    assert labels(reply.message) == [] and _alliance_of(10001) == ALLIANCE_ID


async def test_register_moves_after_confirming(sim):
    seed_moves(sim)
    await turn_moves_on(sim)
    prompt = (await register(sim)).response
    assert prompt.ephemeral and labels(prompt.message) == ["Move", "Cancel"]
    assert _alliance_of(10001) == ALLIANCE_ID
    moved = await sim.click(prompt.message, "Move", user="member")
    assert not moved.raised and not moved.logged
    after = sim.current(prompt.message)
    assert "moved from **Test Alliance** to **Second Alliance**" in after.content and labels(after) == []
    assert _alliance_of(10001) == OTHER_ALLIANCE


async def post_in_id_channel(sim):
    with closing(sqlite3.connect("db/id_channel.sqlite")) as db, db:
        db.execute("INSERT INTO id_channels (guild_id, alliance_id, channel_id) VALUES (?, ?, ?)",
                   (sim.guild.id, OTHER_ALLIANCE, sim.channel.id))
    await sim.users["member"].send(sim.channel, "10001")
    return await latest_message(sim)


async def latest_message(sim):
    channel = sim.bot.get_channel(sim.channel.id)
    return [m async for m in channel.history(limit=1)][0]


async def test_id_channel_prompt_is_for_the_poster_only(sim):
    seed_moves(sim, linked=False)
    await turn_moves_on(sim)
    prompt = await post_in_id_channel(sim)
    assert "Move it to **Second Alliance**?" in prompt.content and labels(prompt) == ["Move", "Cancel"]

    refused = await sim.click(prompt, "Move", user="owner")
    assert refused.screen[1] and "for someone else" in refused.screen[0].content
    assert _alliance_of(10001) == ALLIANCE_ID

    moved = await sim.click(prompt, "Move", user="member")
    assert not moved.raised and not moved.logged
    assert _alliance_of(10001) == OTHER_ALLIANCE


# --- Deleting several notifications --------------------------------------------------------

EVENTS = ["Bear Trap", "Crazy Joe", "Castle Battle"]
DELETE_PICKER = "Page {}/{} — Pick notifications to delete"


def seed_notifications(sim, count, guild_id=None):
    start = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=2)
    with closing(sqlite3.connect("db/beartime.sqlite")) as db, db:
        db.executemany(
            "INSERT INTO bear_notifications (guild_id, channel_id, hour, minute, timezone, description, "
            "notification_type, mention_type, created_by, next_notification, event_type) "
            "VALUES (?, ?, 12, 0, 'UTC', ?, 5, 'none', 1, ?, ?)",
            [(guild_id or sim.guild.id, sim.channel.id, f"PLAIN_MESSAGE:Reminder {n}",
              (start + timedelta(hours=n)).isoformat(), EVENTS[n % 3]) for n in range(count)])


def _notification_ids(guild_id):
    with closing(sqlite3.connect("db/beartime.sqlite")) as db:
        return [row[0] for row in db.execute(
            "SELECT id FROM bear_notifications WHERE guild_id = ? ORDER BY next_notification", (guild_id,))]


async def open_manage(sim):
    menu = await sim.walk("Notifications")
    return await sim.click(menu, "Manage Notifications")


def _picker(message, placeholder):
    return next(item for row in message.components for item in row.children
                if getattr(item, "placeholder", None) == placeholder)


async def pick(sim, message, placeholder, positions) -> Click:
    menu = _picker(message, placeholder)
    values = [menu.options[n].value for n in positions]
    return await sim._interact(sim.users["owner"].select(message, values, custom_id=menu.custom_id))


async def test_bulk_delete_across_pages(sim):
    seed_notifications(sim, 30)
    seed_notifications(sim, 1, guild_id=555)
    ids = _notification_ids(sim.guild.id)
    opened = await open_manage(sim)
    assert not opened.problems(), opened.problems()
    first, ephemeral = opened.screen
    assert ephemeral and title(first).endswith("Manage Notifications")
    assert labels(first)[-1] == "Delete (0)" and "Delete (0)" not in labels(first, enabled_only=True)

    picked = await pick(sim, first, DELETE_PICKER.format(1, 2), [0, 1])
    second = (await sim.click(picked.screen[0], "Next")).screen[0]
    assert "Delete (2)" in labels(second, enabled_only=True)
    third = (await pick(sim, second, DELETE_PICKER.format(2, 2), [0])).screen[0]
    assert "Delete (3)" in labels(third)
    back = (await sim.click(third, "Previous")).screen[0]
    assert [o.default for o in _picker(back, DELETE_PICKER.format(1, 2)).options[:3]] == [True, True, False]

    confirm = await sim.click(back, "Delete (3)")
    assert title(confirm.screen[0]).endswith("Delete 3 Notifications?")
    assert _description(confirm.screen[0]).count("• ") == 3
    cancelled = await sim.click(confirm.screen[0], "Cancel")
    assert "Delete (3)" in labels(cancelled.screen[0]) and _notification_ids(sim.guild.id) == ids

    confirm = await sim.click(cancelled.screen[0], "Delete (3)")
    deleted = await sim.click(confirm.screen[0], "Confirm Delete")
    assert not deleted.raised and not deleted.logged
    after = sim.current(first)
    assert "Deleted 3 notifications." in _description(after) and "Delete (0)" in labels(after)
    assert _notification_ids(sim.guild.id) == ids[2:25] + ids[26:]
    assert len(_notification_ids(555)) == 1


async def test_bulk_delete_works_on_search_results(sim):
    seed_notifications(sim, 12)
    ids = _notification_ids(sim.guild.id)
    shown = await sim.click((await open_manage(sim)).screen[0], "🔍 Search")
    found = await sim.submit_modal(shown, {"Search Term": "Reminder 11"})
    results = found.screen[0]
    assert "contain `Reminder 11`" in _description(results) and not found.problems()
    picked = await pick(sim, results, DELETE_PICKER.format(1, 1), [0])
    confirm = await sim.click(picked.screen[0], "Delete (1)")
    await sim.click(confirm.screen[0], "Confirm Delete")
    after = sim.current(results)
    assert "Deleted 1 notification." in _description(after) and "contain" not in _description(after).split("Search")[0]
    assert _notification_ids(sim.guild.id) == ids[:-1]
    assert len(_picker(after, DELETE_PICKER.format(1, 1)).options) == 11


async def test_deleting_every_notification_leaves_a_short_note(sim):
    seed_notifications(sim, 2)
    picked = await pick(sim, (await open_manage(sim)).screen[0], DELETE_PICKER.format(1, 1), [0, 1])
    confirm = await sim.click(picked.screen[0], "Delete (2)")
    await sim.click(confirm.screen[0], "Confirm Delete")
    after = sim.current(picked.screen[0])
    assert "No notifications left" in _description(after) and labels(after) == []


async def test_viewing_one_notification_still_works(sim):
    seed_notifications(sim, 2)
    first = (await open_manage(sim)).screen[0]
    details = await pick(sim, first, "Page 1/1 — Select a notification to view", [0])
    assert not details.problems(), details.problems()
    assert title(details.screen[0]).endswith("Notification Details")
    assert "🗑️ Delete" in labels(details.screen[0])
