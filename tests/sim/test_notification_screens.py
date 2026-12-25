"""Notifications: the menu, managing and editing, the setup wizard, event templates and schedule boards."""
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from cogs.notification_event_types import EVENT_CONFIG as EVENTS
from sim_harness import clickable, labels, modal_fields, rows, setting_button, text, title

pytestmark = pytest.mark.asyncio
BY_KIND = list(EVENTS)
TRAP, JOE, FOUNDRY, CANYON, FORTRESS, MINE, CASTLE, SVS, BOSSES, RESET = BY_KIND


def _db(sql, *args):
    with closing(sqlite3.connect("db/beartime.sqlite")) as conn, conn:
        return conn.execute(sql, args).fetchall()


def _seed(sim, count, guild_id=None):
    start = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=2)
    for n in range(count):
        _db("INSERT INTO bear_notifications (guild_id, channel_id, hour, minute, timezone, description, "
            "notification_type, mention_type, repeat_enabled, repeat_minutes, created_by, next_notification, event_type) "
            "VALUES (?, ?, 12, 0, 'UTC', ?, 5, 'none', 1, 2880, 1, ?, ?)", guild_id or sim.guild.id, sim.channel.id,
            f"PLAIN_MESSAGE:Reminder {n}", (start + timedelta(hours=n)).isoformat(), BY_KIND[n % 3])


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


async def _refused(action):
    click = await action
    message, private = click.screen
    assert private and not click.raised, click.problems()
    return message.content


async def _pick(sim, page, placeholder, values):
    """Picks by label in the dropdown with this placeholder."""
    menu = next(item for row in rows(page) for item in row.children if getattr(item, "placeholder", None) == placeholder)
    picked = [next(o.value for o in menu.options if o.label == value) for value in values]
    return await sim._interact(sim.users["owner"].select(page, picked, custom_id=menu.custom_id))


async def _pick_channel(sim, page, channel, nth=0):
    pickers = [item for row in rows(page) for item in row.children if getattr(item, "channel_types", None)]
    return await sim._interact(sim.users["owner"].select(page, [channel], custom_id=pickers[nth].custom_id))


async def _form(sim, page, button, values):
    shown = await sim.click(page, button)
    assert shown.result.modal is not None, button
    return await sim.submit_modal(shown, values)


async def _form_from(sim, shown, values):
    assert shown.result.modal is not None
    return await sim.submit_modal(shown, values)


# --- The menu ---


async def test_menu_shows_facts_and_clean_up(sim):
    page = await sim.walk("Notifications")
    assert "The Setup Wizard is the quickest way" in text(page)
    _seed(sim, 3)
    _db("UPDATE bear_notifications SET is_enabled = 0 WHERE id = 3")
    page = await sim.walk("Notifications")
    assert "2 active notifications, 1 paused" in text(page) and f"**{TRAP}**" in text(page)

    before = setting_button(page, "Clean-Up").label
    page = await _ok(sim.click(page, "Clean-Up"))
    assert setting_button(page, "Clean-Up").label != before
    if setting_button(page, "Clean-Up").label == "Off":
        page = await _ok(sim.click(page, "Clean-Up"))
    label = "Minutes after the event"
    page = await _ok(_form(sim, page, "Clean-Up Delay", {label: "90"}))
    assert setting_button(page, "Clean-Up Delay").label == "90 minutes"
    assert "1 or more" in await _refused(_form(sim, page, "Clean-Up Delay", {label: "soon"}))


async def test_every_entry_opens_and_goes_back(sim):
    page = await sim.walk("Notifications")
    for entry in ("Setup Wizard", "Custom Notification", "Manage Notifications", "Schedule Boards", "Event Templates"):
        page = await _ok(sim.click(page, entry))
        assert not title(page).endswith(" Notifications") or entry == "Manage Notifications"
        page = await _ok(sim.click(page, "Back"))
        assert title(page).endswith("Notifications")
    assert title(await _ok(sim.click(page, "Main Menu"))).endswith("Settings Menu")


# --- One notification ---


async def test_creating_a_notification(sim):
    page = await sim.walk("Notifications", "Custom Notification")
    assert "Create" not in labels(page, enabled_only=True)
    page = await _ok(_pick(sim, page, "Event", [TRAP]))
    page = await _ok(_pick_channel(sim, page, sim.channel))
    day = (datetime.now() + timedelta(days=9)).strftime("%d/%m/%Y")
    page = await _ok(_form(sim, page, "Event Time", {
        "Date (DD/MM/YYYY)": day, "Time (HH:MM)": "19:30", "Timezone": "UTC+3"}))
    assert "19:30 (UTC+3)" in text(page)
    page = await _ok(_pick(sim, page, "Mention", ["@everyone"]))
    page = await _ok(_pick(sim, page, "Repeat", ["Every 2 days"]))
    page = await _ok(_form_from(sim, await _pick(sim, page, "When to send", ["Other times…"]),
                                {"Minutes before the event": "60, 15, 0"}))
    assert "Preview" in labels(page)
    shown = await sim.click(page, "Preview")
    assert shown.screen[1] and not shown.raised
    page = await _ok(sim.click(page, "Create"))
    assert "Notification created" in text(page) and title(page).endswith(TRAP)
    assert _db("SELECT timezone, hour, minute, mention_type, repeat_minutes, notification_type, event_type, "
               "description LIKE 'CUSTOM_TIMES:60-15-0|EMBED_MESSAGE:%' FROM bear_notifications") == [
        ("Etc/GMT-3", 19, 30, "everyone", 2880, 6, TRAP, 1)]


async def test_editing_a_saved_notification(sim):
    _seed(sim, 1)
    page = await _open_first(sim)
    page = await _ok(sim.click(page, "Active"))
    assert "paused" in text(page) and _db("SELECT is_enabled FROM bear_notifications") == [(0,)]
    page = await _ok(sim.click(page, "Active"))
    page = await _ok(_form_from(sim, await _pick(sim, page, "Repeat", ["On certain weekdays…"]),
                                {"Weekdays": ["0", "4"]}))
    assert _db("SELECT weekday FROM notification_days") == [("0|4",)]
    page = await _ok(_form_from(sim, await _pick(sim, page, "Repeat", ["Another interval…"]),
                                {"Repeat every": "1 week 2 days"}))
    assert _db("SELECT repeat_minutes FROM bear_notifications") == [(9 * 1440,)]
    page = await _ok(_form(sim, page, "Clean-Up", {"Delete after (minutes)": "45"}))
    assert "45 minutes after the event" in text(page)
    assert "isn't a time" in await _refused(_form(sim, page, "Event Time", {"Time (HH:MM)": "25:00"}))
    assert "in the past" in await _refused(_form(sim, page, "Event Time", {"Date (DD/MM/YYYY)": "01/01/2020"}))
    assert "don't know the timezone" in await _refused(_form(sim, page, "Event Time", {"Timezone": "Moon"}))


async def test_mention_a_role(sim):
    _seed(sim, 1)
    page = await _open_first(sim)
    shown = await _pick(sim, page, "Mention", ["A role or member…"])
    assert shown.result.modal is not None and "Role or member" in modal_fields(shown)


async def test_message_page(sim):
    _seed(sim, 1)
    page = await _ok(sim.click(await _open_first(sim), "Message"))
    assert "Reminder 0" in text(page) and "Color and Pictures" not in labels(page)
    click = await _form(sim, page, "Text", {"Message": "Hello @Allies"})
    assert "won't ping anyone" in click.screen[0].content
    page = sim.current(page)
    assert "Hello @Allies" in text(page)
    page = await _ok(_pick(sim, page, "Kind of message", ["Embed"]))
    page = await _ok(_form(sim, page, "Text", {"Title": "Bears", "Text": "Soon {tag}"}))
    assert "### Bears" in text(page)
    page = await _ok(_form(sim, page, "Color and Pictures", {
        "Color": "#112233", "Picture link": "https://i.imgur.com/tVExgj4.png"}))
    assert _db("SELECT title, color, image_url FROM bear_notification_embeds") == [
        ("Bears", 0x112233, "https://i.imgur.com/tVExgj4.png")]
    assert "color code" in await _refused(_form(sim, page, "Color and Pictures", {"Color": "red-ish"}))
    assert "https://" in await _refused(_form(sim, page, "Color and Pictures", {"Picture link": "cat.png"}))
    shown = await sim.click(page, "Preview")
    assert shown.screen[1] and shown.screen[0].embeds[0].title == "Bears"
    page = await _ok(sim.click(page, "Back"))
    assert "Embed: Bears" in text(page)
    page = await _ok(sim.click(page, "Delete"))
    page = await _ok(sim.click(page, "Delete"))
    assert title(page).endswith("Manage Notifications") and _db("SELECT * FROM bear_notifications") == []


async def test_deleted_in_the_meantime(sim):
    _seed(sim, 1)
    page = await _open_first(sim)
    _db("DELETE FROM bear_notifications")
    page = await _ok(_pick(sim, page, "Repeat", ["Every day"]))
    assert "deleted in the meantime" in text(page) and title(page).endswith("Manage Notifications")


# --- Managing several ---


async def _open_first(sim):
    page = await sim.walk("Notifications", "Manage Notifications")
    menu = next(item for row in rows(page) for item in row.children if hasattr(item, "options"))
    page = await _ok(_pick(sim, page, "Pick notifications", [menu.options[0].label]))
    return await _ok(sim.click(page, "Edit"))


async def _pick_positions(sim, page, positions):
    menu = next(item for row in rows(page) for item in row.children if hasattr(item, "options"))
    return await sim._interact(sim.users["owner"].select(
        page, [menu.options[n].value for n in positions], custom_id=menu.custom_id))


async def test_bulk_actions_across_pages(sim):
    _seed(sim, 30)
    _seed(sim, 1, guild_id=555)
    page = await sim.walk("Notifications", "Manage Notifications")
    assert "30 notifications" in text(page) and "Edit" not in labels(page)
    page = await _ok(_pick_positions(sim, page, [0, 1]))
    assert "Edit" not in labels(page, enabled_only=True)
    page = await _ok(sim.click(page, "Next"))
    assert "Delete (2)" in labels(page)
    page = await _ok(_pick_positions(sim, page, [0]))
    page = await _ok(sim.click(page, "Pause"))
    assert "Paused 3 notifications" in text(page) and _db(
        "SELECT COUNT(*) FROM bear_notifications WHERE is_enabled = 0") == [(3,)]
    page = await _ok(sim.click(page, "Turn On"))
    assert _db("SELECT COUNT(*) FROM bear_notifications WHERE is_enabled = 0") == [(0,)]
    page = await _ok(sim.click(page, "Delete (3)"))
    assert title(page).endswith("Delete 3 Notifications?")
    page = await _ok(sim.click(page, "Back"))
    page = await _ok(sim.click(page, "Delete (3)"))
    page = await _ok(sim.click(page, "Delete"))
    assert "Deleted 3 notifications" in text(page)
    assert _db("SELECT guild_id = 555, COUNT(*) FROM bear_notifications GROUP BY 1") == [(0, 27), (1, 1)]


async def test_search(sim):
    _seed(sim, 12)
    page = await sim.walk("Notifications", "Manage Notifications")
    assert "No notification contains" in await _refused(_form(sim, page, "Search", {"Search for": "zebra"}))
    page = await _ok(_form(sim, page, "Search", {"Search for": "reminder 11"}))
    assert "1 of 12 notifications match" in text(page)
    page = await _ok(_pick_positions(sim, page, [0]))
    page = await _ok(sim.click(await _ok(sim.click(page, "Delete (1)")), "Delete"))
    assert "11 notifications" in text(page) and "Show All" not in labels(page)


async def test_a_deleted_channel_is_named(sim):
    _seed(sim, 1)
    _db("UPDATE bear_notifications SET channel_id = 4242")
    page = await sim.walk("Notifications", "Manage Notifications")
    assert "deleted channel" in text(page)
    page = await _ok(_pick_positions(sim, page, [0]))
    assert "Its channel is gone" in text(await _ok(sim.click(page, "Edit")))


async def test_paused_notifications_message(sim):
    _seed(sim, 2)
    _db("UPDATE bear_notifications SET is_enabled = 0, auto_disabled_at = '2026-01-01T10:00:00'")
    menu = sys.modules["cogs.notification_menu"]
    system = sim.bot.get_cog("NotificationSystem")
    layout = menu.PausedNotificationsNotice(system, "2026-01-01T10:00:00", sim.guild.id, "Two were paused.")
    message = await sys.modules["cogs.ui_v2"].send(sim.bot.get_channel(sim.channel.id), layout)
    denied = await sim.click(message, "Turn On Again", user="member")
    assert denied.screen[1] and "Only bot admins" in denied.screen[0].content
    done = await sim.click(message, "Turn On Again")
    assert not done.raised and "Turned on 2 notifications" in text(done.screen[0])
    assert _db("SELECT COUNT(*) FROM bear_notifications WHERE is_enabled = 1 AND auto_disabled_at IS NULL") == [(2,)]


# --- Setup wizard ---


async def _to_events(sim, channel=None):
    page = await sim.walk("Notifications", "Setup Wizard")
    assert "Pick Events" not in labels(page, enabled_only=True)
    page = await _ok(_pick_channel(sim, page, channel or sim.channel))
    return await _ok(sim.click(page, "Pick Events"))


async def _event(sim, page, name):
    return await _ok(_pick(sim, page, "Pick an event to set up", [name]))


async def _set_up_all(sim, page):
    """Goes through the page of every event."""
    trap1, trap2 = EVENTS[TRAP]["instance_names"].values()
    day = datetime.now(timezone.utc) + timedelta(days=3)
    page = await _event(sim, page, TRAP)
    page = await _ok(_form(sim, page, "Set Times", {
        f"{trap1} date (DD/MM/YYYY)": day.strftime("%d/%m/%Y"), f"{trap1} time (HH:MM, UTC)": "14:00",
        f"{trap2} time (HH:MM, UTC)": "20:00"}))
    page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, JOE)
    page = await _ok(_form(sim, page, "Set Times", {"Tuesday (HH:MM, UTC)": "19:00", "Thursday (HH:MM, UTC)": ""}))
    page = await _ok(sim.click(page, "Back"))
    for event in (FOUNDRY, CANYON):
        page = await _event(sim, page, event)
        page = await _ok(_pick(sim, page, "Legion 1 time", ["12:00 UTC"]))
        page = await _ok(_pick(sim, page, "Legion 2 time", ["19:00 UTC"]))
        page = await _ok(sim.click(page, "Back"))
    for event, picks in ((FORTRESS, ["09:00 UTC", "14:00 UTC"]), (MINE, ["11:00 UTC"]),
                         (CASTLE, list(EVENTS[CASTLE]["instance_names"].values())),
                         (SVS, list(EVENTS[SVS]["instance_names"].values()))):
        page = await _event(sim, page, event)
        page = await _ok(_pick(sim, page, "Pick one or more", picks))
        page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, BOSSES)
    for day, clock in (("0", "14:00"), ("2", "09:30")):
        page = await _ok(_form(sim, page, "Add Boss", {"Day": [day], "Time (HH:MM, UTC)": clock}))
    page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, RESET)
    page = await _ok(sim.click(page, "Reminder"))
    return await _ok(sim.click(page, "Back"))


EXPECTED = {TRAP: 2, JOE: 2, FOUNDRY: 2, CANYON: 2, FORTRESS: 2, MINE: 1, CASTLE: 2, SVS: 3, BOSSES: 2, RESET: 1}


def _saved(only=""):
    return dict(_db(f"SELECT event_type, COUNT(*) FROM bear_notifications {only} GROUP BY 1"))


async def test_wizard_creates_every_event(sim):
    page = await _set_up_all(sim, await _to_events(sim))
    assert "Not set up" not in text(page)
    page = await _ok(sim.click(page, "Save"))
    assert title(page).endswith("Notifications Saved") and "2 added" in text(page)
    assert _saved() == EXPECTED
    now = datetime.now(timezone.utc)
    for event, instance, repeat, when in _db(
            "SELECT event_type, instance_identifier, repeat_minutes, next_notification FROM bear_notifications"):
        assert instance and repeat, (event, instance)
        assert datetime.fromisoformat(when) > now - timedelta(days=3), (event, instance, when)
    phase = next(iter(EVENTS[SVS]["descriptions"]))
    assert _db("SELECT e.description FROM bear_notification_embeds e JOIN bear_notifications n ON n.id = "
               "e.notification_id WHERE n.event_type = ? AND instance_identifier = ?", SVS, phase) == [
        (EVENTS[SVS]["descriptions"][phase],)]
    page = await _ok(sim.click(page, "Schedule Board"))
    assert "Schedule board posted" in text(page) and "Schedule Board" not in clickable(page)
    assert _db("SELECT board_type, target_channel_id FROM notification_schedule_boards") == [("channel", sim.channel.id)]


async def test_wizard_changes_what_it_made_before(sim):
    page = await _ok(sim.click(await _set_up_all(sim, await _to_events(sim)), "Save"))
    before = _db("SELECT id, event_type, instance_identifier, next_notification FROM bear_notifications ORDER BY id")

    page = await _to_events(sim)
    assert "Not set up" not in text(page) and "texts of the Event Templates" in text(page)
    page = await _ok(sim.click(page, "Save"))
    assert "added" not in text(page) and "paused" not in text(page)
    assert _db("SELECT id, event_type, instance_identifier, next_notification FROM bear_notifications ORDER BY id") == before

    page = await _to_events(sim)
    page = await _event(sim, page, FOUNDRY)
    page = await _ok(sim.click(page, "Clear"))
    page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, FORTRESS)
    page = await _ok(_pick(sim, page, "Pick one or more", ["14:00 UTC", "17:00 UTC"]))
    page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, BOSSES)
    page = await _ok(_pick_positions(sim, page, [0]))
    page = await _ok(sim.click(page, "Back"))
    page = await _ok(sim.click(page, "Save"))
    assert _saved("WHERE is_enabled = 1") == {
        event: count for event, count in (EXPECTED | {BOSSES: 1}).items() if event != FOUNDRY}
    assert f"**{FOUNDRY}** · 2 paused" in text(page)
    assert sorted(_db("SELECT hour FROM bear_notifications WHERE event_type = ? AND is_enabled = 1", FORTRESS)) == [
        (14,), (17,)]

    page = await _to_events(sim)
    page = await _event(sim, page, FOUNDRY)
    page = await _ok(_pick(sim, page, "Legion 1 time", ["14:00 UTC"]))
    page = await _ok(sim.click(await _ok(sim.click(page, "Back")), "Save"))
    assert f"**{FOUNDRY}** · 1 turned on again" in text(page)
    assert _db("SELECT COUNT(*) FROM bear_notifications WHERE event_type = ?", FOUNDRY) == [(2,)]


async def test_wizard_settings_reach_every_notification(sim):
    page = await sim.walk("Notifications", "Setup Wizard")
    page = await _ok(_pick_channel(sim, page, sim.channel))
    page = await _ok(_pick(sim, page, "Mention", ["@everyone"]))
    page = await _ok(_pick(sim, page, "When to send", ["5 minutes before"]))
    assert "don't know the timezone" in await _refused(_form(sim, page, "Timezone", {"Timezone": "Moon"}))
    page = await _ok(_form(sim, page, "Timezone", {"Timezone": "UTC+3"}))
    page = await _ok(sim.click(page, "Pick Events"))
    page = await _event(sim, page, JOE)
    page = await _ok(_form(sim, page, "Set Times", {"Tuesday (HH:MM, UTC+3)": "19:00", "Thursday (HH:MM, UTC+3)": "20:05"}))
    page = await _ok(sim.click(page, "Back"))
    page = await _event(sim, page, RESET)
    page = await _ok(sim.click(await _ok(sim.click(page, "Reminder")), "Back"))
    await _ok(sim.click(page, "Save"))
    assert sorted(_db("SELECT hour, minute, timezone, mention_type, notification_type FROM bear_notifications")) == [
        (0, 0, "UTC", "everyone", 4), (19, 0, "Etc/GMT-3", "everyone", 4), (20, 5, "Etc/GMT-3", "everyone", 4)]


async def test_wizard_bear_trap_rules(sim):
    page = await _event(sim, await _to_events(sim), TRAP)
    trap1, trap2 = EVENTS[TRAP]["instance_names"].values()
    date, first, second = f"{trap1} date (DD/MM/YYYY)", f"{trap1} time (HH:MM, UTC)", f"{trap2} time (HH:MM, UTC)"
    day = (datetime.now(timezone.utc) + timedelta(days=3)).strftime("%d/%m/%Y")
    assert "30 minutes" in await _refused(_form(sim, page, "Set Times", {date: day, first: "14:00", second: "14:10"}))
    old = (datetime.now(timezone.utc) - timedelta(days=9)).strftime("%d/%m/%Y")
    page = await _ok(_form(sim, page, "Set Times", {date: old, first: "14:00"}))  # one trap, counted on from the last
    page = await _ok(_form_from(sim, await _pick(sim, page, "Repeat", ["On certain weekdays…"]), {"Weekdays": ["1"]}))
    assert "Tuesday" in text(page)
    page = await _ok(sim.click(await _ok(sim.click(page, "Back")), "Save"))
    assert _db("SELECT weekday FROM notification_days") == [("1",)] and _saved() == {TRAP: 1}
    page = await _event(sim, await _to_events(sim), TRAP)
    assert "Tuesday" in text(page)
    page = await _ok(_pick(sim, page, "Repeat", ["No repeat"]))
    assert "in the past" in await _refused(_form(sim, page, "Set Times", {date: old, first: "14:00"}))


async def test_wizard_other_channel_starts_empty(sim):
    page = await _event(sim, await _to_events(sim), RESET)
    page = await _ok(sim.click(await _ok(sim.click(page, "Reminder")), "Back"))
    page = await _ok(sim.click(page, "Save"))
    page = await _ok(sim.click(await _ok(sim.click(page, "Back")), "Back"))
    assert "already set up 1 notification here" in text(page)
    other = sim.guild.text_channels[-1] if hasattr(sim.guild, "text_channels") else None
    if other is not None and other.id != sim.channel.id:
        page = await _ok(sim.click(await _ok(_pick_channel(sim, page, other)), "Pick Events"))
        assert "Save" not in labels(page, enabled_only=True)


async def test_wizard_event_dates(sim):
    page = await _ok(sim.click(await _to_events(sim), "Event Dates"))
    ran = datetime.strptime(EVENTS[SVS]["reference_date"], "%Y-%m-%d") + timedelta(weeks=1)
    label = f"A {ran.strftime('%A')} it ran on (DD/MM/YYYY)"
    page = await _ok(_form_from(sim, await _pick(sim, page, "Pick an event to change", [SVS]),
                                {label: ran.strftime("%d/%m/%Y")}))
    assert "changed" in text(page)
    wrong = (ran + timedelta(days=1)).strftime("%d/%m/%Y")
    assert "Enter the date of a" in await _refused(
        _form_from(sim, await _pick(sim, page, "Pick an event to change", [SVS]), {label: wrong}))
    page = await _ok(_form_from(sim, await _pick(sim, page, "Pick an event to change", [SVS]), {label: ""}))
    assert "changed" not in text(page)


# --- Event templates ---


async def test_event_templates(sim):
    page = await sim.walk("Notifications", "Event Templates")
    page = await _ok(_pick(sim, page, "Pick an event", [SVS]))
    page = await _ok(_form(sim, page, "Text", {"Title": "Big day", "Text": "It starts in %t"}))
    assert "### Big day" in text(page)
    page = await _ok(_form(sim, page, "Color and Pictures", {"Color": "#445566"}))
    page = await _ok(sim.click(page, "Use This Text for Every Part"))
    assert "parts now use this text" in text(page)
    page = await _ok(sim.click(await _ok(sim.click(page, "Reset")), "Reset"))
    assert "Back to the default message" in text(page) and "Big day" not in text(page)
    page = await _ok(sim.click(page, "Back"))
    assert "Changed:" in text(page)  # the parts still have the copied text


# --- Schedule boards ---


async def _board_text(sim):
    message_id = _db("SELECT message_id FROM notification_schedule_boards")[0][0]
    return await sim.bot.get_channel(sim.channel.id).fetch_message(message_id)


async def test_schedule_board(sim):
    _seed(sim, 8)
    page = await sim.walk("Notifications", "Schedule Boards")
    assert "No boards yet" in text(page)
    page = await _ok(sim.click(page, "New Board"))
    assert "Create" not in labels(page, enabled_only=True)
    page = await _ok(_pick_channel(sim, page, sim.channel))
    page = await _ok(sim.click(page, "Create"))
    assert "Board posted" in text(page)
    board = await _board_text(sim)
    assert title(board).endswith("Upcoming Events") and "Reminder 0" in text(board)

    assert "1 to 30" in await _refused(_form(sim, page, "Events per Page", {"Events per page (1-30)": "99"}))
    page = await _ok(_form(sim, page, "Events per Page", {"Events per page (1-30)": "3"}))
    board = await _board_text(sim)
    assert "Page 1/" in " ".join(labels(board))
    turned = (await sim.click(board, "Next", user="member")).screen[0]
    assert "Page 2/" in " ".join(labels(turned)) and text(turned) != text(board)

    page = await _ok(_form(sim, page, "Timezone", {"Timezone": "UTC+3"}))
    for toggle in ("Local Times", "Repeats", "Paused Notifications", "Daily Reset", "Pinned"):
        before = setting_button(page, toggle).label
        page = await _ok(sim.click(page, toggle))
        assert setting_button(page, toggle).label != before, toggle
    page = await _ok(_pick_channel(sim, page, sim.channel, nth=1))
    assert _db("SELECT board_type, target_channel_id FROM notification_schedule_boards") == [("channel", sim.channel.id)]
    page = await _ok(sim.click(await _ok(sim.click(page, "Delete")), "Delete"))
    assert "Board deleted" in text(page) and _db("SELECT * FROM notification_schedule_boards") == []


async def test_the_server_board_is_only_made_once_per_channel(sim):
    async def create():
        page = await sim.walk("Notifications", "Schedule Boards")
        page = await _ok(sim.click(page, "New Board"))
        page = await _ok(_pick_channel(sim, page, sim.channel))
        return await _ok(sim.click(page, "Create"))
    assert "Board posted" in text(await create())
    assert "already exists" in text(await create())
    assert len(_db("SELECT * FROM notification_schedule_boards")) == 1


async def test_everything_on_a_big_server(big_sim):
    sim = big_sim
    _seed(sim, 60)
    page = await sim.walk("Notifications", "Manage Notifications")
    assert "60 notifications" in text(page)
    for _ in range(2):
        page = await _ok(sim.click(page, "Next"))
    page = await _ok(sim.click(await sim.walk("Notifications", "Schedule Boards"), "New Board"))
    page = await _ok(_pick_channel(sim, page, sim.channel))
    page = await _ok(_form(sim, page, "Events per Page", {"Events per page (1-30)": "30"}))
    await _ok(sim.click(page, "Create"))
