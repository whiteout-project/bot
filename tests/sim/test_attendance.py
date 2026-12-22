"""Attendance: marking, sessions, reports, history, No-Shows, upload channels and the review of read screenshots."""
import sqlite3
import sys
from contextlib import closing
from datetime import date

import pytest

from sim_harness import (ALLIANCE_ID, clickable, entries, labels, limit_problems, modal_fields, rows, setting_button,
                         text, title)

pytestmark = pytest.mark.asyncio

EVENT = "Bear Trap"


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


def _stored(sql, *args, db="attendance"):
    with closing(sqlite3.connect(f"db/{db}.sqlite")) as conn:
        return conn.execute(sql, args).fetchall()


def _legion_event():
    return sys.modules["cogs.attendance"].LEGION_EVENT_TYPES[0]


def _add_session(session_id, name, players, *, event_type=EVENT, day="2026-12-01", alliance=ALLIANCE_ID, legion=None):
    """players: [(id, name, status, points)]"""
    with closing(sqlite3.connect("db/attendance.sqlite")) as db, db:
        db.executemany(
            "INSERT INTO attendance_records (session_id, session_name, event_type, event_subtype, event_date, player_id, "
            "player_name, alliance_id, alliance_name, status, points) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'Test Alliance', ?, ?)",
            [(session_id, name, event_type, legion, f"{day}T14:00:00", str(fid), nick, str(alliance), status, points)
             for fid, nick, status, points in players])


async def _new_session(sim, name="Weekend", event=EVENT, when=""):
    sessions = await sim.walk("Attendance", "Mark Attendance")
    form = await sim.click(sessions, "New Session")
    screen = await _ok(sim.submit_modal(form, {"Session Name": name, "Event Date/Time (UTC)": when}))
    return await _ok(sim.select(screen, "Pick the event type", event))


async def _mark(sim, screen, player, points=None):
    screen = await _ok(sim.select(screen, "Pick players", player))
    if points is None:
        return await _ok(sim.click(screen, "Absent"))
    return await _ok(sim.submit_modal(await sim.click(screen, "Present"), {"Points for each of them": points}))


# --- Menu ---


async def test_one_alliance_is_picked_already(sim):
    hub = await sim.walk("Attendance")
    assert entries(hub, enabled_only=True) == ["Mark Attendance", "View Attendance", "Player History", "No-Shows",
                                               "Screenshot Upload", "Settings"]


async def test_big_server_picks_an_alliance_on_any_page(big_sim):
    sim = big_sim
    hub = await sim.walk("Attendance")
    assert entries(hub, enabled_only=True) == ["Settings"] and "Pick an alliance to start" in text(hub)
    hub = await _ok(sim.click(hub, "Next"))
    hub = await _ok(sim.select(hub, "Pick an alliance", "Alliance 29 With A Long Name"))
    assert "Mark Attendance" in clickable(hub)
    sessions = await _ok(sim.click(hub, "Mark Attendance"))
    assert "Alliance 29" in title(sessions)
    hub = await _ok(sim.click(sessions, "Back"))
    assert "Alliances 2/2" in labels(hub) and "Mark Attendance" in clickable(hub)


async def test_settings_are_saved_per_user(sim):
    settings = await sim.walk("Attendance", "Settings")
    settings = await _ok(sim.select(settings, "Pick a report type", "Picture"))
    settings = await _ok(sim.select(settings, "Pick a sort order", "Name A-Z"))
    assert _stored("SELECT * FROM user_preferences") == [(sim.users["owner"].id, "matplotlib", "name_asc")]
    assert title(await _ok(sim.click(settings, "Back"))).endswith("Attendance")


# --- Marking ---


async def test_mark_and_save_a_session(sim):
    screen = await _new_session(sim, when="2026-12-05 14:00")
    assert "3 not marked" in text(screen) and not {"Present", "Absent", "Save"} & set(labels(screen, enabled_only=True))
    screen = await _mark(sim, screen, "Frosty", "4.3K")
    assert "1 player marked present with 4,300 points." in text(screen)
    screen = await _mark(sim, screen, "Glacier")
    assert "1 present" in text(screen) and "1 absent" in text(screen) and "1 not marked" in text(screen)
    saved = await _ok(sim.click(screen, "Save"))
    assert title(saved).endswith("Attendance Saved")
    assert _stored("SELECT player_name, status, points, event_type, event_date FROM attendance_records ORDER BY player_id") == [
        ("Frosty", "present", 4300, EVENT, "2026-12-05T14:00:00"), ("Glacier", "absent", 0, EVENT, "2026-12-05T14:00:00"),
        ("Blizzard", "not_recorded", 0, EVENT, "2026-12-05T14:00:00")]
    sessions = await _ok(sim.click(saved, "Back"))
    assert "1 session, newest first" in text(sessions)
    again = await _ok(sim.select(sessions, "Pick a session", "Weekend"))
    assert "1 present" in text(again)
    await _ok(sim.click(await _mark(sim, again, "Blizzard", ""), "Save"))
    assert _stored("SELECT COUNT(*) FROM attendance_records WHERE status = 'present'") == [(2,)]


async def test_legion_events_ask_for_the_legion(sim):
    screen = await _new_session(sim, event=_legion_event())
    screen = await _ok(sim.select(screen, "Pick the legion", "Legion 2"))
    assert f"{_legion_event()} · Legion 2" in text(screen)


async def test_forms_refuse_bad_input_and_keep_the_menu(sim):
    sessions = await sim.walk("Attendance", "Mark Attendance")
    form = await sim.click(sessions, "New Session")
    refused = await sim.submit_modal(form, {"Session Name": "Oops", "Event Date/Time (UTC)": "tomorrow"})
    assert refused.screen[1] and "Write the date like" in refused.screen[0].content
    assert "New Session" in labels(sim.current(sessions))
    screen = await _ok(sim.select(await _new_session(sim), "Pick players", "Frosty"))
    refused = await sim.submit_modal(await sim.click(screen, "Present"), {"Points for each of them": "many"})
    assert refused.screen[1] and "4.3K" in refused.screen[0].content


async def test_marking_across_pages_and_search(big_sim):
    sim = big_sim
    hub = await _ok(sim.select(await sim.walk("Attendance"), "Pick an alliance", "Alliance 02 With A Long Name"))
    form = await sim.click(await _ok(sim.click(hub, "Mark Attendance")), "New Session")
    screen = await _ok(sim.submit_modal(form, {"Session Name": "Big"}))
    screen = await _ok(sim.select(screen, "Pick the event type", EVENT))
    screen = await _ok(sim.select(screen, "Pick players", "Player0200LongName"))
    screen = await _ok(sim.click(screen, "Next"))
    screen = await _ok(sim.select(screen, "Pick players", "Player0230LongName"))
    assert "2 players picked" in text(screen) and "Players 2/4" in labels(screen)
    screen = await _ok(sim.submit_modal(await sim.click(screen, "Search"), {"Name or ID": "player0299"}))
    assert "1 player for" in text(screen)
    screen = await _ok(sim.select(screen, "Pick players", "Player0299LongName"))
    screen = await _ok(sim.click(screen, "Absent"))
    assert "3 players marked absent." in text(screen)
    screen = await _ok(sim.click(screen, "Clear Search"))
    screen = await _ok(sim.submit_modal(await sim.click(screen, "Search"), {"Name or ID": "nobody"}))
    assert "Search" not in labels(screen) and "0 players for" in text(screen)


async def test_edit_and_delete_a_session(sim):
    _add_session("s1", "Old", [(10001, "Frosty", "present", 5), (-1, "Gl4cier", "present", 5)])
    sessions = await sim.walk("Attendance", "Mark Attendance")
    marking = await _ok(sim.select(sessions, "Pick a session", "Old"))
    edit = await _ok(sim.click(marking, "Edit Session"))
    assert "Unmatched Players" in entries(edit)
    edit = await _ok(sim.click(edit, "Unmatched Players"))
    edit = await _ok(sim.submit_modal(await sim.click(edit, "Name"), {"Session Name": "New"}))
    edit = await _ok(sim.submit_modal(await sim.click(edit, "Date"), {"Event Date/Time (UTC)": "2026-11-30 09:30"}))
    refused = await sim.submit_modal(await sim.click(edit, "Date"), {"Event Date/Time (UTC)": "soon"})
    assert refused.screen[1]
    edit = await _ok(sim.select(sim.current(edit), "Pick the event type", _legion_event()))
    edit = await _ok(sim.select(edit, "Pick the legion", "Legion 1"))
    assert _stored("SELECT DISTINCT session_name, event_type, event_subtype, event_date FROM attendance_records") == [
        ("New", _legion_event(), "Legion 1", "2026-11-30T09:30:00")]
    marking = await _ok(sim.click(edit, "Back"))
    assert "**New**" in text(marking)
    confirm = await _ok(sim.click(await _ok(sim.click(marking, "Edit Session")), "Delete Session"))
    confirm = await _ok(sim.click(await _ok(sim.click(confirm, "Back")), "Delete Session"))
    sessions = await _ok(sim.click(confirm, "Delete"))
    assert "**New** deleted." in text(sessions) and not _stored("SELECT 1 FROM attendance_records")


async def test_bear_sessions_point_to_bear_tracking(sim):
    _add_session("b1", "Hunt", [(10001, "Frosty", "present", 5)])
    with closing(sqlite3.connect("db/attendance.sqlite")) as db, db:
        db.execute("INSERT INTO attendance_sessions (session_id, event_type, alliance_id, origin) VALUES ('b1', 'bear', 1, 'bear')")
    shown = await _ok(sim.select(await sim.walk("Attendance", "Mark Attendance"), "Pick a session", "Hunt"))
    assert "Bear Tracking" in title(shown)
    assert "New Session" in labels(await _ok(sim.click(shown, "Back")))


# --- Reports ---


def _crowd(count=100):
    return [(20200 + n, f"Player02{n:02d}LongName", "present" if n % 4 else "absent", 1_000_000 - n) for n in range(count)]


async def _report(sim, name="Weekend"):
    return await _ok(sim.select(await sim.walk("Attendance", "View Attendance"), "Pick a session", name))


async def test_text_report_pages_shares_and_posts(sim):
    _add_session("s0", "Before", _crowd(), day="2026-11-01")
    _add_session("s1", "Weekend", _crowd())
    report = await _report(sim)
    assert "75 present" in text(report) and "last time" in text(report) and not limit_problems(report)
    pages = next(label for label in labels(report) if label.startswith("Page 1/"))
    second = await _ok(sim.click(report, "Next"))
    assert text(second) != text(report) and pages.replace("1/", "2/") in labels(second)
    share = await _ok(sim.click(second, "Share"))
    for name in ("CSV", "TSV", "HTML"):
        sent = await sim.select(sim.current(share), "Pick a file type", name)
        assert not sent.problems() and f"The {name} file is in your DMs" in sent.screen[0].content
    menu = next(item for row in rows(share) for item in row.children if item.placeholder == "Pick a channel")
    posted = await sim._interact(sim.users["owner"].select(share, [sim.channel], custom_id=menu.custom_id))
    assert not posted.problems() and "Posted in" in posted.screen[0].content
    posts = [m async for m in sim.bot.get_channel(sim.channel.id).history(limit=20)
             if "Attendance Report" in title(m) and not labels(m)]
    assert len(posts) == int(pages.split("/")[1]) and not any(limit_problems(m) for m in posts)
    assert pages.replace("1/", "2/") in labels(await _ok(sim.click(sim.current(share), "Back")))


async def test_picture_report_keeps_its_picture(sim):
    _add_session("s1", "Weekend", _crowd(20))
    await _ok(sim.select(await sim.walk("Attendance", "Settings"), "Pick a report type", "Picture"))
    report = await _report(sim)
    assert [a.filename for a in report.attachments] == ["attendance_report.png"]
    share = await _ok(sim.click(report, "Share"))
    assert not share.attachments
    assert (await _ok(sim.click(share, "Back"))).attachments
    edit = await _ok(sim.click(sim.current(share), "Edit"))
    assert "Mark Attendance" in title(edit) and not edit.attachments


async def test_preview_returns_to_marking(sim):
    screen = await _mark(sim, await _new_session(sim), "Frosty", "10")
    preview = await _ok(sim.click(screen, "Preview"))
    assert "Preview" in title(preview) and "Frosty" in text(preview) and "Edit" not in labels(preview)
    share = await _ok(sim.click(preview, "Share"))
    assert "Post to a Channel" not in text(share)
    back = await _ok(sim.click(await _ok(sim.click(share, "Back")), "Back"))
    assert "1 present" in text(back) and not _stored("SELECT 1 FROM attendance_records")


async def test_report_without_marks(sim):
    _add_session("s1", "Weekend", [(10001, "Frosty", "not_recorded", 0)])
    assert "Nobody is marked" in text(await _report(sim))
    assert title(await _ok(sim.click(sim.current(await _report(sim)), "Back"))).endswith("Test Alliance")


async def test_many_sessions_page(sim):
    for n in range(30):
        _add_session(f"s{n}", f"Session {n:02d}", [(10001, "Frosty", "present", 1)], day=f"2026-11-{n + 1:02d}")
    screen = await _ok(sim.click(await sim.walk("Attendance", "View Attendance"), "Next"))
    assert "Weekend" not in text(screen)
    assert "Session 00" in text(await _ok(sim.select(screen, "Pick a session", "Session 00")))


# --- Player history and No-Shows ---


async def test_history_filter_search_and_pages(sim):
    for n in range(12):
        _add_session(f"s{n}", f"Session {n:02d}", [(10001, "Frosty", "present", 100), (999, "Gone", "absent", 0)],
                     day=f"2026-11-{n + 1:02d}", event_type=EVENT if n else _legion_event())
    players = await sim.walk("Attendance", "Player History")
    players = await _ok(sim.submit_modal(await sim.click(players, "Search"), {"Name or ID": "gon"}))
    assert '1 player with history for "gon"' in text(players)
    players = await _ok(sim.click(players, "Clear Search"))
    history = await _ok(sim.select(players, "Pick a player", "Frosty"))
    assert title(history).endswith("Frosty") and "**All points:** 1,200" in text(history)
    assert "2026-11-01" in text(await _ok(sim.click(history, "Next")))
    menu = next(item for row in rows(history) for item in row.children if getattr(item, "placeholder", "") == "Pick an event")
    filtered = await _ok(sim.select(sim.current(history), "Pick an event", menu.options[-1].label))
    assert "Page 1/2" not in labels(filtered)
    assert "Clear Search" not in labels(await _ok(sim.click(filtered, "Back")))


async def test_history_without_records(sim):
    players = await sim.walk("Attendance", "Player History")
    assert "No history yet" in text(players) and labels(players) == ["Back"]


async def test_no_shows_filters_pages_and_exports(sim):
    for day in (1, 3, 5):
        _add_session(f"s{day}", f"Event {day}", _crowd(60), event_type=_legion_event(), day=date.today().isoformat()[:8] + f"0{day}")
    screen = await sim.walk("Attendance", "No-Shows")
    assert "Page 1/4" in labels(screen) and "**1.**" in text(screen)
    screen = await _ok(sim.click(screen, "Next"))
    assert "**16.**" in text(screen)
    screen = await _ok(sim.select(screen, "Pick a period", "All time"))
    sent = await sim.click(screen, "Export CSV")
    assert not sent.problems() and "in your DMs" in sent.screen[0].content
    other = sys.modules["cogs.attendance_no_shows"]._EVENT_LABELS[2]
    screen = await _ok(sim.select(sim.current(screen), "Pick an event", other))
    assert "No no-shows here" in text(screen) and "Export CSV" not in labels(screen, enabled_only=True)


# --- Upload channels ---


async def test_add_set_up_and_remove_an_upload_channel(sim):
    screen = await sim.walk("Attendance", "Screenshot Upload")
    assert "No upload channel yet" in text(screen)
    menu = next(item for row in rows(screen) for item in row.children if getattr(item, "placeholder", "") == "Pick a channel to add")
    screen = await _ok(sim._interact(sim.users["owner"].select(screen, [sim.channel], custom_id=menu.custom_id)))
    assert title(screen).endswith("Upload Channel") and setting_button(screen, "Pin Info").disabled
    screen = await _ok(sim.click(screen, "Info Message"))
    channel = sim.bot.get_channel(sim.channel.id)
    assert any("Upload event screenshots here" in m.content for m in [m async for m in channel.history(limit=5)])
    screen = await _ok(sim.click(screen, "Pin Info"))
    screen = await _ok(sim.click(screen, "Auto-Delete"))
    screen = await _ok(sim.click(screen, "Uploaders"))
    assert setting_button(screen, "Auto-Delete").label == "Off" and setting_button(screen, "Uploaders").label == "Admins only"
    screen = await _ok(sim.select(screen, "Pick the events", "Power Rankings"))
    assert _stored("SELECT event_type FROM ocr_channel_enabled_events", db="settings") == [("power_rankings",)]
    words = await _ok(sim.click(screen, "Keywords"))
    words = await _ok(sim.submit_modal(await sim.select(words, "Pick an event to change", "Power Rankings"),
                                       {"Keywords (one per line)": "power\nrank"}))
    assert "**Power Rankings:** power, rank" in text(words)
    screen = await _ok(sim.click(words, "Back"))
    assert "Only uploads with one of 2 keywords are read" in text(screen)
    words = await _ok(sim.click(await _ok(sim.click(screen, "Keywords")), "Clear All"))
    assert "Clear All" not in labels(words, enabled_only=True)
    channels = await _ok(sim.click(await _ok(sim.click(words, "Back")), "Remove Channel"))
    assert "removed" in text(channels) and not _stored("SELECT 1 FROM ocr_channel_settings", db="settings")
    assert not any("Upload event screenshots here" in m.content for m in [m async for m in channel.history(limit=5)])


async def test_a_taken_channel_is_refused(sim):
    with closing(sqlite3.connect("db/settings.sqlite")) as db, db:
        db.execute("INSERT INTO ocr_channel_settings (channel_id, alliance_id) VALUES (?, 77)", (sim.channel.id,))
    screen = await sim.walk("Attendance", "Screenshot Upload")
    menu = next(item for row in rows(screen) for item in row.children if getattr(item, "placeholder", "") == "Pick a channel to add")
    screen = await _ok(sim._interact(sim.users["owner"].select(screen, [sim.channel], custom_id=menu.custom_id)))
    assert "Screenshot Upload" in title(screen) and _stored("SELECT alliance_id FROM ocr_channel_settings", db="settings") == [(77,)]


# --- Upload and review ---


def _session(sim, event_type="canyon_clash"):
    from cogs.attendance_ocr_parsers import build_session
    cog, channel = sim.bot.get_cog("AttendanceOCR"), sim.bot.get_channel(sim.channel.id)
    session = build_session(event_type, cog=cog, channel=channel, uploader=sim.users["owner"], alliance_id=ALLIANCE_ID)
    cog.active_sessions[(channel.id, sim.users["owner"].id)] = session
    session.known_total_images = session.processed_images = 2
    session.detected_date = date(2026, 12, 5)
    return session


async def _review(sim, session):
    await session.start([])
    await session.finalize()
    session.stop_timer()
    await sim.env.settle()
    return sim.current(session.progress_message)


def _roster_rows(names, first=1_234_567_890):
    return [{"name": name, "value": first - n * 1000} for n, name in enumerate(names)]


def _usable(click):
    """A review ends with Submit or Cancel, so it has no Back button."""
    left = [p for p in click.problems() if "the user is stranded" not in p]
    assert not left, left
    return click.screen[0]


async def test_reading_message_turns_into_progress_and_review(sim):
    session = _session(sim)
    ack = await session.cog._send_reading_ack(session.channel)
    session.result_rows = _roster_rows(["Frosty", "Glacier"])
    await session.start([], status_message=ack)
    await sim.env.settle()
    shown = sim.current(ack)
    assert "**Images read:** 2 of 2" in text(shown) and labels(shown) == ["Done Uploading", "Cancel"]
    await sim.click(shown, "Done Uploading")
    assert "Submit" in labels(sim.current(ack)) and "Results · 2" in text(sim.current(ack))


async def test_an_upload_from_before_the_update_is_recovered(sim):
    import discord
    session = _session(sim)
    old = await session.channel.send(embed=discord.Embed(title="Old progress"))
    session.progress_message_id = old.id
    await session.resume()
    session.stop_timer()
    assert "The bot restarted" in text(sim.current(old))


async def test_a_failed_review_can_be_tried_again(sim, monkeypatch):
    session = _session(sim)
    await session.start([])

    async def broken(**_kwargs):
        raise RuntimeError("no review")

    monkeypatch.setattr(session, "render_review", broken)
    await session.finalize()
    shown = sim.current(session.progress_message)
    assert "couldn't be put together" in text(shown) and "Done Uploading" in labels(shown, enabled_only=True)
    sim.logged_errors.clear()


async def test_complete_review_edits_and_submits(sim):
    session = _session(sim)
    session.registered_rows = _roster_rows(["Frosty", "Glacier"])
    session.result_rows = _roster_rows(["Frosty", "Str4nger"], first=9000)
    review = await _review(sim, session)
    assert "Registration and result are both here" in text(review) and "1 unmatched" in text(review)
    review = _usable(await sim.click(review, "Only Unmatched"))
    assert "Unmatched · 1" in text(review) and "Frosty" not in text(review)
    review = _usable(await sim.click(review, "Show All"))

    bucket = await _ok(sim.click(review, "Add Row"))
    review = _usable(await sim.click(bucket, "Back"))
    form = await sim.click(await _ok(sim.click(review, "Add Row")), "Result")
    fields = list(modal_fields(form))
    await sim.submit_modal(form, {fields[0]: "Blizzard", fields[1]: "7000"})
    review = sim.current(review)
    assert "Blizzard" in text(review) and "Submit" in labels(review)

    time_button = next(label for label in labels(review) if label.startswith("Time:"))
    picker = await _ok(sim.click(review, time_button))
    slot = next(item for row in rows(picker) for item in row.children if getattr(item, "options", None)).options[0].label
    review = _usable(await sim.select(picker, "Pick a time", slot))
    assert f"Time: {slot[:-4]}" in labels(review)

    stats = await _ok(sim.click(review, "Stats & MVPs"))
    menu = next(item for row in rows(stats) for item in row.children if getattr(item, "options", None))
    form = await sim.select(stats, "Pick a stat to change", menu.options[0].label)
    stats = sim.current(review)
    await sim.submit_modal(form, {"Total value (blank to clear)": "5000", "MVP player (ID or name; blank clears)": "Frosty",
                                  "MVP value": "300"})
    assert "MVP Frosty" in text(sim.current(stats))
    review = _usable(await sim.click(sim.current(stats), "Back"))
    assert "Battle Stats" in text(review) and "MVPs" in text(review)

    await sim.click(review, "Submit")
    done = sim.current(review)
    assert "Top Scorers" in text(done) and not labels(done) and not limit_problems(done)
    assert set(_stored("SELECT player_name, status FROM attendance_records")) == {
        ("Frosty", "present"), ("Glacier", "absent"), ("Blizzard", "present"), ("Str4nger", "present")}


async def test_saved_event_reopens_autosaves_and_deletes(sim):
    session = _session(sim)
    session.result_rows = _roster_rows(["Frosty", "Glacier"], first=9000)
    await sim.click(await _review(sim, session), "Submit")
    sessions = await sim.walk("Attendance", "Mark Attendance")
    menu = next(item for row in rows(sessions) for item in row.children if getattr(item, "options", None))
    editor = await _ok(sim.select(sessions, "Pick a session", menu.options[0].label))
    assert "saved as you make them" in text(editor) and "Submit" not in labels(editor)
    form = await sim.click(editor, "Edit Event Info")
    editor = await _ok(sim.submit_modal(form, {"Alliance rank (No. ?)": "4"}))
    assert _stored("SELECT alliance_rank FROM attendance_sessions") == [(4,)] and "No. 4" in text(editor)
    confirm = await _ok(sim.click(await _ok(sim.click(await _ok(sim.click(editor, "Delete Event")), "Back")), "Delete Event"))
    sessions = await _ok(sim.click(confirm, "Delete"))
    assert "No sessions yet" in text(sessions)


async def test_full_reviews_fit_in_one_message(big_sim):
    sim = big_sim
    names = [f"Unmatchable Name Number {n:02d} Of Many" for n in range(100)]
    for registered in (False, True):
        session = _session(sim)
        session.result_rows = _roster_rows(names)
        session.registered_rows = _roster_rows(names) if registered else []
        session.alliance_rank = 3
        session.alliance_scores = [{"rank": 440 + n, "legion": "Legion 1", "tag": "ABC", "name": "A" * 24, "score": 10 ** 9}
                                   for n in range(5)]
        labels_by_key = sys.modules["cogs.attendance_ocr_parsers"]._STAT_LABELS
        session.stats = {key: 10 ** 9 for key in labels_by_key}
        session.mvps = [{"stat_key": key, "name": f"Player Number {n}", "value": 10 ** 9} for n, key in enumerate(labels_by_key)]
        review = await _review(sim, session)
        assert not limit_problems(review), limit_problems(review)
        review = _usable(await sim.click(review, "Next"))
        assert any(label.startswith("Page 2/") for label in labels(review))
        await sim.click(review, "Submit")
        assert not limit_problems(sim.current(review)) and "Top Scorers" in text(sim.current(review))


async def test_power_snapshot_saves_and_lists_players(sim):
    session = _session(sim, "power_rankings")
    session.rows = [{"name": name, "power": 9000 - n} for n, name in enumerate(["Frosty", "Nobody Here"])]
    review = await _review(sim, session)
    assert "Set Date" in labels(review)
    await sim.click(review, "Submit")
    done = sim.current(review)
    assert "Power updated for 1 player." in text(done) and "1 unmatched row skipped" in text(done)


async def test_cancelled_review_saves_nothing(sim):
    session = _session(sim)
    session.result_rows = _roster_rows(["Frosty"])
    review = await _review(sim, session)
    await sim.click(review, "Cancel")
    assert "Nothing was saved" in text(sim.current(review)) and not _stored("SELECT 1 FROM attendance_records")
