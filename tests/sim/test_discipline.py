"""Discipline Log, opened from Manage Members and from a player in No-Shows."""
import sqlite3
from contextlib import closing

import pytest

from sim_harness import ALLIANCE_ID, entries, labels, modal_fields, text, title

pytestmark = pytest.mark.asyncio

FORM_FIELDS = ["Reason", "Action", "Expires after", "Event (optional)", "Notes (optional)"]


async def manage_members_log(sim):
    alliances = await sim.walk("Alliances")
    hub = (await sim.select(alliances, "Pick an alliance to manage", "Test Alliance")).screen[0]
    members = (await sim.click(hub, "Manage Members")).screen[0]
    picked = (await sim.select(members, "Pick members to change…", "Frosty")).screen[0]
    return picked, await sim.click(picked, "Discipline")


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
    return (await sim.select(no_shows, "Pick a player to review", "Frosty")).screen[0]


async def test_manage_members_logs_and_removes_a_note(sim):
    members, opened = await manage_members_log(sim)
    assert not opened.problems(), opened.problems()
    log, ephemeral = opened.screen
    assert ephemeral and title(log).endswith("Discipline Log · Frosty")
    assert labels(log) == ["Add Note", "Remove"]

    form = await sim.click(log, "Add Note")
    assert list(modal_fields(form)) == FORM_FIELDS
    saved = await sim.submit_modal(form, {"Reason": ["Wrong Heroes"], "Action": ["Kicked"],
                                          "Expires after": ["Never"], "Notes (optional)": "Used the wrong lineup"})
    assert not saved.problems(), saved.problems()
    assert "Logged: Kicked for Wrong Heroes" in text(sim.current(log))
    assert "no expiry" in text(sim.current(log))
    assert "1 active discipline note" in text(sim.current(members))

    picked = await sim.select(sim.current(log), "Pick a note to remove…", "1. Kicked for Wrong Heroes")
    removed = await sim.click(picked.screen[0], "Remove")
    assert not removed.problems(), removed.problems()
    assert "No active notes." in text(sim.current(log))
    assert "discipline note" not in text(sim.current(members))


async def test_no_shows_player_opens_the_log_with_no_show_filled_in(sim):
    player = await no_shows_player(sim)
    assert "Discipline" in entries(player) and "No active notes" in text(player)
    opened = await sim.click(player, "Discipline")
    assert not opened.problems(), opened.problems()
    log = opened.screen[0]
    assert labels(log) == ["Back", "Add Note", "Remove"]

    form = await sim.click(log, "Add Note")
    saved = await sim.submit_modal(form, {"Reason": ["No Show"], "Action": ["Warning"],
                                          "Expires after": ["30 days"]})
    assert not saved.problems(), saved.problems()
    assert "Warning for No Show · Foundry 2026-12-05" in text(sim.current(log))

    back = await sim.click(sim.current(log), "Back")
    assert not back.problems() and "1 active note" in text(back.screen[0])


async def test_no_shows_player_excuses_the_picked_date(sim):
    player = await no_shows_player(sim)
    assert labels(player) == ["Excuse", "Open", "Back"]
    assert "Excuse" not in labels(player, enabled_only=True)
    assert "ID 10001" in text(player)

    picked = await sim.select(player, "Pick a date", "Foundry 2026-12-03")
    assert not picked.problems() and "Excuse" in labels(picked.screen[0], enabled_only=True)
    form = await sim.click(picked.screen[0], "Excuse")
    saved = await sim.submit_modal(form, {"Reason (optional)": "Told us in advance"})
    assert not saved.problems(), saved.problems()
    assert "Foundry · 2026-12-03 · _Told us in advance_" in text(sim.current(player))
    assert labels(sim.current(player))[0] == "Count Again"

    undone = await sim.click(sim.current(player), "Count Again")
    assert not undone.problems(), undone.problems()
    assert "Told us in advance" not in text(sim.current(player))
    assert labels(sim.current(player))[0] == "Excuse"
