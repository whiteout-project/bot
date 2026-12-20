"""Discipline Log, opened from Manage Members and from a player in No-Shows."""
import sqlite3
from contextlib import closing

import pytest

from sim_harness import ALLIANCE_ID, labels, modal_fields, title

pytestmark = pytest.mark.asyncio

FORM_FIELDS = ["Reason", "Action", "Expires after", "Event (optional)", "Notes (optional)"]


def _description(message):
    return message.embeds[0].description or ""


async def manage_members_log(sim):
    from cogs.pimp_my_bot import theme
    alliances = await sim.walk("Alliances")
    hub = await sim.select(alliances, f"{theme.allianceIcon} Pick an alliance to manage…", "Test Alliance")
    members = (await sim.click(hub.screen[0], "Manage Members")).screen[0]
    picked = await sim.select(members, f"{theme.membersIcon} Select members on this page (Page 1/1)", "Frosty")
    return picked.screen[0], await sim.click(picked.screen[0], "Discipline")


def seed_no_shows():
    with closing(sqlite3.connect("db/attendance.sqlite")) as db, db:
        db.executemany(
            "INSERT INTO attendance_records (session_id, session_name, event_type, event_date, player_id, "
            "player_name, alliance_id, alliance_name, status) VALUES (?, ?, 'foundry_battle', ?, '10001', "
            "'Frosty', ?, 'Test Alliance', 'absent')",
            [(f"s{day}", f"Foundry {day}", f"2026-12-0{day}", str(ALLIANCE_ID)) for day in (1, 3, 5)])


async def no_shows_player(sim):
    seed_no_shows()
    no_shows = await sim.walk("Attendance", "No-Shows")
    return (await sim.select(no_shows, "Select a player to review...", "Frosty")).screen[0]


async def test_manage_members_logs_and_removes_a_note(sim):
    members, opened = await manage_members_log(sim)
    assert not opened.problems(), opened.problems()
    log, ephemeral = opened.screen
    assert ephemeral and title(log).endswith("Discipline Log - Frosty")
    assert labels(log) == ["Log", "Expired: Off", "Remove"]

    form = await sim.click(log, "Log")
    assert list(modal_fields(form)) == FORM_FIELDS
    saved = await sim.submit_modal(form, {"Reason": ["Wrong Heroes"], "Action": ["Kicked"],
                                          "Expires after": ["Never"], "Notes (optional)": "Used the wrong lineup"})
    assert not saved.problems(), saved.problems()
    assert "Logged: Kicked for Wrong Heroes" in _description(sim.current(log))
    assert "no expiry" in _description(sim.current(log))
    assert "1 active discipline note" in _description(sim.current(members))

    picked = await sim.select(sim.current(log), "Pick a note to remove...", "1. Kicked for Wrong Heroes")
    removed = await sim.click(picked.screen[0], "Remove")
    assert not removed.problems(), removed.problems()
    assert "No active notes." in _description(sim.current(log))
    assert "discipline note" not in _description(sim.current(members))


async def test_no_shows_player_opens_the_log_with_no_show_filled_in(sim):
    player = await no_shows_player(sim)
    assert "Discipline" in labels(player)
    opened = await sim.click(player, "Discipline")
    assert not opened.problems(), opened.problems()
    log = opened.screen[0]
    assert labels(log) == ["Log", "Expired: Off", "Remove", "Back"]

    form = await sim.click(log, "Log")
    saved = await sim.submit_modal(form, {"Reason": ["No Show"], "Action": ["Warning"],
                                          "Expires after": ["30 days"]})
    assert not saved.problems(), saved.problems()
    assert "Warning for No Show · Foundry 2026-12-05" in _description(sim.current(log))

    back = await sim.click(sim.current(log), "Back")
    assert not back.problems() and "Discipline (1)" in labels(back.screen[0])


def _row_labels(message):
    return [[item.label for item in row.children if getattr(item, "label", None)] for row in message.components]


def _has_back_to_back_dividers(text):
    from cogs.pimp_my_bot import theme
    lines = text.split("\n")
    dividers = {theme.upperDivider, theme.middleDivider, theme.lowerDivider}
    return any(a in dividers and b in dividers for a, b in zip(lines, lines[1:]))


async def test_manage_members_explains_its_buttons_in_even_rows(sim):
    members, _ = await manage_members_log(sim)
    text = _description(members)
    assert text.startswith("**Actions**") and "**Discipline**" in text
    assert not _has_back_to_back_dividers(text)
    assert _row_labels(members)[2:] == [["Filter", "Select IDs", "Add Members", "Remove (1)"],
                                        ["Transfer (1)", "Edit", "Discord", "Discipline"],
                                        ["Bulk Edit", "Import", "Export", "Back"]]


async def test_no_shows_player_excuses_the_picked_date(sim):
    player = await no_shows_player(sim)
    assert labels(player) == ["Excuse", "Discipline", "Back"]
    assert "Excuse" not in labels(player, enabled_only=True)
    assert player.embeds[0].footer.text == "ID 10001 · Page 1/1"
    assert not _has_back_to_back_dividers(_description(player))

    picked = await sim.select(player, "Pick a no-show date...", "Foundry 2026-12-03")
    assert not picked.problems() and "Excuse" in labels(picked.screen[0], enabled_only=True)
    form = await sim.click(picked.screen[0], "Excuse")
    saved = await sim.submit_modal(form, {"Reason (optional)": "Told us in advance"})
    assert not saved.problems(), saved.problems()
    assert "Foundry - 2026-12-03 - _Told us in advance_" in _description(sim.current(player))
    assert labels(sim.current(player))[0] == "Un-excuse"

    undone = await sim.click(sim.current(player), "Un-excuse")
    assert not undone.problems(), undone.problems()
    assert "Told us in advance" not in _description(sim.current(player))
    assert labels(sim.current(player))[0] == "Excuse"
