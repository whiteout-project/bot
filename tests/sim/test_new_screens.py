"""Uploaded screenshot reviews and who may edit them."""
import sqlite3
from contextlib import closing

import pytest

from sim_harness import ALLIANCE_ID, labels, setting_button, title

pytestmark = pytest.mark.asyncio


# --- Who may edit an uploaded review -----------------------------------------------------------


async def test_bear_settings_cycle_edit_permission(sim):
    settings = await sim.walk("Bear Tracking", "Settings")
    picked = await sim.select(settings, "Select an alliance", "Test Alliance")
    assert not picked.problems()
    assert setting_button(picked.screen[0], "Editors").label == "Uploader only"
    cycled = await sim.click_setting(picked.screen[0], "Editors")
    assert not cycled.problems()
    assert setting_button(cycled.screen[0], "Editors").label == "Uploader + admins"
    assert sim.bot.get_cog("BearTrack").get_bear_settings(ALLIANCE_ID)["review_editors"] == "admins"


async def test_bear_settings_session_timeout_updates_its_button(sim):
    settings = await sim.walk("Bear Tracking", "Settings")
    picked = await sim.select(settings, "Select an alliance", "Test Alliance")
    form = await sim.click_setting(picked.screen[0], "Session Timeout")
    saved = await sim.submit_modal(form, {"Minutes to wait for more screenshots (1-60)": "25"})
    assert not saved.problems()
    assert setting_button(sim.current(settings), "Session Timeout").label == "25 min"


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
    review.message = await sim.bot.get_channel(sim.channel.id).send(view=review)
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
    edit = await sim.select(channels, "Pick a channel to set up", "#general")
    assert not edit.problems()
    assert setting_button(edit.screen[0], "Editors").label == "Uploader only"
    cycled = await sim.click_setting(edit.screen[0], "Editors")
    assert not cycled.problems()
    assert setting_button(cycled.screen[0], "Editors").label == "Uploader + admins"


async def _post_upload_panel(sim, uploader="owner"):
    from cogs.attendance_ocr_parsers import _ProgressView, build_session
    channel = sim.bot.get_channel(sim.channel.id)
    session = build_session("power_rankings", cog=sim.bot.get_cog("AttendanceOCR"), channel=channel,
                            uploader=sim.users[uploader], alliance_id=ALLIANCE_ID)
    session.progress_message = await channel.send(view=_ProgressView(session))
    await sim.env.settle()
    return sim.current(session.progress_message), session


async def test_attendance_upload_panel_follows_editors_setting(sim):
    from cogs.attendance_ocr_setup import set_ocr_review_editors
    _configure_upload_channel(sim)
    panel, session = await _post_upload_panel(sim)
    refused = await sim.click(panel, "Cancel", user="member")
    assert refused.screen[1] and "Only the uploader" in refused.screen[0].content and not session.cancelled

    set_ocr_review_editors(ALLIANCE_ID, "anyone")
    await sim.click(sim.current(panel), "Cancel", user="member")
    assert session.cancelled and title(sim.current(panel)).endswith("Upload Cancelled")
