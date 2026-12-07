import sqlite3

import pytest

from cogs.minister_signup import (
    scope_minister_tables,
    book_slot,
    ensure_signup_schema,
    free_day,
    free_slot,
    get_application,
    get_player,
    player_for_discord,
    save_application,
    upsert_player,
)
from cogs.minister_slots import (
    SlotTaken,
    apply_fill,
    apply_publish,
    board,
    leader_book,
    move_entry,
    move_link,
    plan_fill,
    publish_plan,
    remove_entry,
    suggest_draft,
    swap_entries,
    toggle_lock,
)

GUILD = 1

DAY = "Research Day"
NOW = "2026-11-15T12:00:00+00:00"
LATER = "2026-11-15T13:00:00+00:00"
SLOTS = ["13:15", "13:45", "14:15", "14:45", "15:15"]


def _create(db):
    db.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
        alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("""CREATE TABLE minister_archive_appointments (archive_id INTEGER, fid INTEGER,
        appointment_type TEXT, time TEXT)""")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    db.execute("""CREATE TABLE IF NOT EXISTS minister_archives (archive_id INTEGER PRIMARY KEY,
        guild_id INTEGER NOT NULL, archive_name TEXT)""")


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    _create(db)
    yield db
    db.close()


@pytest.fixture
def users():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER)")
    yield db
    db.close()


def apply(conn, fid, score, window=(13, 16), submitted_at=NOW):
    save_application(conn, GUILD, fid, DAY, *window, {"Research speedups": score}, "button", submitted_at)


def draft(conn, fid):
    return get_application(conn, GUILD, fid, DAY)["draft_time"]


def set_draft(conn, fid, time, locked=0):
    conn.execute("UPDATE minister_applications SET draft_time = ?, locked = ? WHERE fid = ?", (time, locked, fid))
    conn.commit()


def appointment_time(conn, fid):
    row = conn.execute("SELECT time FROM appointments WHERE fid = ? AND appointment_type = ?", (fid, DAY)).fetchone()
    return row and row[0]


# --- Publish (fix round) -----------------------------------------------------------------------


def test_publish_clash_keeps_old_slot_when_still_free(conn, users):
    apply(conn, 7, 10)
    book_slot(conn, GUILD, 7, DAY, "13:15", None, 0, "apply")
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    plan = publish_plan(conn, GUILD, DAY)
    assert plan.kept == [(7, "13:15")] and plan.flagged == []
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 0
    assert appointment_time(conn, 7) == "13:15" and get_application(conn, GUILD, 7, DAY)["flagged_time"] is None


def test_publish_clash_flags_old_time_when_it_was_given_away(conn, users):
    apply(conn, 7, 10)
    apply(conn, 8, 5)
    book_slot(conn, GUILD, 7, DAY, "13:15", None, 0, "apply")
    set_draft(conn, 7, "14:15")
    set_draft(conn, 8, "13:15")
    book_slot(conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    assert len(apply_publish(conn, GUILD, DAY, users).placements) == 1
    assert appointment_time(conn, 8) == "13:15" and appointment_time(conn, 7) is None
    assert get_application(conn, GUILD, 7, DAY)["flagged_time"] == "13:15"


def test_publish_clash_without_old_slot_flags_the_draft_time(conn):
    apply(conn, 7, 10)
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "14:15", None, 0, "leader")
    assert publish_plan(conn, GUILD, DAY).flagged == [(7, "14:15")]


def test_shared_draft_time_goes_to_the_higher_ranked_applicant(conn):
    apply(conn, 7, 10)
    apply(conn, 8, 50)
    set_draft(conn, 7, "14:15")
    set_draft(conn, 8, "14:15")
    plan = publish_plan(conn, GUILD, DAY)
    assert plan.placements == [(8, "14:15")] and plan.flagged == [(7, "14:15")]


def test_shared_draft_time_tie_goes_to_the_earlier_submission(conn):
    apply(conn, 7, 10, submitted_at=LATER)
    apply(conn, 8, 10, submitted_at=NOW)
    set_draft(conn, 7, "14:15")
    set_draft(conn, 8, "14:15")
    assert publish_plan(conn, GUILD, DAY).placements == [(8, "14:15")]


# --- Suggest -----------------------------------------------------------------------------------


def test_suggest_writes_drafts_and_keeps_locks(conn):
    apply(conn, 7, 100)
    apply(conn, 8, 50)
    apply(conn, 9, 10)
    set_draft(conn, 9, "15:15", locked=1)
    book_slot(conn, GUILD, 20, DAY, "13:15", None, 0, "leader")
    placements, didnt_fit = suggest_draft(conn, GUILD, DAY, SLOTS)
    assert draft(conn, 7) == "13:45" and draft(conn, 8) == "14:15" and draft(conn, 9) == "15:15"
    assert placements[9] == "15:15" and didnt_fit == []
    assert appointment_time(conn, 7) is None, "suggest never publishes"


def test_suggest_clears_unlocked_drafts_that_did_not_fit(conn):
    apply(conn, 7, 100, window=(13, 14))
    apply(conn, 8, 50, window=(13, 14))
    apply(conn, 9, 10, window=(13, 14))
    set_draft(conn, 9, "14:45")
    placements, didnt_fit = suggest_draft(conn, GUILD, DAY, SLOTS)
    assert didnt_fit == [9] and draft(conn, 9) is None


# --- Edit Slots --------------------------------------------------------------------------------


def test_board_in_apply_mode_shows_published_rows_and_drafts_of_unpublished(conn):
    apply(conn, 7, 1)
    apply(conn, 8, 1)
    set_draft(conn, 7, "14:15", locked=1)
    set_draft(conn, 8, "14:45")
    book_slot(conn, GUILD, 7, DAY, "13:15", None, 0, "apply")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    entries = board(conn, GUILD, DAY, "apply")
    assert set(entries) == {"13:15", "14:45", "15:15"}
    published = entries["13:15"]
    assert not published.draft and published.applicant and published.locked
    assert entries["14:45"].draft and not entries["15:15"].applicant
    assert set(board(conn, GUILD, DAY, "fcfs")) == {"13:15", "15:15"}


def test_move_onto_a_published_applicant_time_is_refused(conn):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(conn, 7, None)
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    entries = board(conn, GUILD, DAY, "apply")
    assert "14:15" in entries
    with pytest.raises(SlotTaken):
        move_entry(conn, GUILD, DAY, entries["15:15"], "14:15")
    assert appointment_time(conn, 9) == "15:15"


def test_draft_move_onto_a_booked_time_is_refused(conn):
    apply(conn, 7, 1)
    set_draft(conn, 7, "13:15")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    with pytest.raises(SlotTaken):
        move_entry(conn, GUILD, DAY, board(conn, GUILD, DAY, "apply")["13:15"], "15:15")


def test_published_applicant_moves_publicly_and_keeps_draft_equal(conn):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(conn, 7, "14:15")
    changes = move_entry(conn, GUILD, DAY, board(conn, GUILD, DAY, "apply")["14:15"], "14:45")
    assert changes == [(7, "14:15", "14:45")]
    assert appointment_time(conn, 7) == "14:45" and draft(conn, 7) == "14:45"


def test_swap_published_applicant_with_booking_keeps_one_row_per_time(conn):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    entries = board(conn, GUILD, DAY, "apply")
    changes = swap_entries(conn, GUILD, DAY, entries["14:15"], entries["15:15"])
    rows = conn.execute("SELECT time, fid FROM appointments WHERE appointment_type = ? ORDER BY time", (DAY,)).fetchall()
    assert rows == [("14:15", 9), ("15:15", 7)] and draft(conn, 7) == "15:15"
    assert sorted(changes) == [(7, "14:15", "15:15"), (9, "15:15", "14:15")]


def test_remove_published_applicant_clears_both(conn):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    set_draft(conn, 7, "14:15")
    assert remove_entry(conn, GUILD, DAY, board(conn, GUILD, DAY, "apply")["14:15"]) == [(7, "14:15", None)]
    assert appointment_time(conn, 7) is None and draft(conn, 7) is None


def test_leader_book_published_applicant_moves_the_booking(conn, users):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 0, "apply")
    assert leader_book(conn, GUILD, users, DAY, 7, "13:15", "apply", "SIR") == [(7, "14:15", "13:15")]
    assert appointment_time(conn, 7) == "13:15" and draft(conn, 7) == "13:15"


def test_leader_book_draft_onto_a_booked_time_is_refused(conn, users):
    apply(conn, 7, 1)
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    assert leader_book(conn, GUILD, users, DAY, 7, "15:15", "apply", None) is None and draft(conn, 7) is None


def test_move_draft_changes_draft_only(conn):
    apply(conn, 7, 1)
    set_draft(conn, 7, "14:15")
    entry = board(conn, GUILD, DAY, "apply")["14:15"]
    assert move_entry(conn, GUILD, DAY, entry, "14:45") == []
    assert draft(conn, 7) == "14:45" and appointment_time(conn, 7) is None


def test_move_booking_changes_appointment_and_reports_change(conn):
    book_slot(conn, GUILD, 9, DAY, "15:15", "ABC", 0, "leader")
    entry = board(conn, GUILD, DAY, "apply")["15:15"]
    changes = move_entry(conn, GUILD, DAY, entry, "13:45")
    assert appointment_time(conn, 9) == "13:45" and changes == [(9, "15:15", "13:45")]


def test_swap_draft_with_booking(conn):
    apply(conn, 7, 1)
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    entries = board(conn, GUILD, DAY, "apply")
    changes = swap_entries(conn, GUILD, DAY, entries["14:15"], entries["15:15"])
    assert draft(conn, 7) == "15:15" and appointment_time(conn, 9) == "14:15"
    assert changes == [(9, "15:15", "14:15")]


def test_swap_two_bookings(conn):
    book_slot(conn, GUILD, 8, DAY, "13:15", None, 0, "button")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "button")
    entries = board(conn, GUILD, DAY, "fcfs")
    swap_entries(conn, GUILD, DAY, entries["13:15"], entries["15:15"])
    assert appointment_time(conn, 8) == "15:15" and appointment_time(conn, 9) == "13:15"


def test_remove_draft_vs_booking(conn):
    apply(conn, 7, 1)
    set_draft(conn, 7, "14:15")
    book_slot(conn, GUILD, 9, DAY, "15:15", None, 0, "leader")
    entries = board(conn, GUILD, DAY, "apply")
    assert remove_entry(conn, GUILD, DAY, entries["14:15"]) == [] and draft(conn, 7) is None
    assert remove_entry(conn, GUILD, DAY, entries["15:15"]) == [(9, "15:15", None)] and appointment_time(conn, 9) is None


def test_toggle_lock(conn):
    apply(conn, 7, 1)
    assert toggle_lock(conn, GUILD, DAY, 7) is True and toggle_lock(conn, GUILD, DAY, 7) is False


def test_leader_book_applicant_goes_to_draft_and_others_to_appointments(conn, users):
    apply(conn, 7, 1)
    assert leader_book(conn, GUILD, users, DAY, 7, "14:15", "apply", "SIR") == []
    assert draft(conn, 7) == "14:15" and appointment_time(conn, 7) is None
    assert leader_book(conn, GUILD, users, DAY, 9, "15:15", "apply", "ABC") == [(9, None, "15:15")]
    row = conn.execute("SELECT time, alliance_tag, source FROM appointments WHERE fid = 9").fetchone()
    assert row == ("15:15", "ABC", "leader")
    assert leader_book(conn, GUILD, users, DAY, 10, "15:15", "apply", None) is None
    assert leader_book(conn, GUILD, users, DAY, 7, "13:15", "fcfs", None) == [(7, None, "13:15")]


def test_move_link(conn):
    upsert_player(conn, 7, discord_id=1)
    move_link(conn, 7, 2)
    assert player_for_discord(conn, 2) == 7 and player_for_discord(conn, 1) is None


def test_move_link_takes_the_account_from_another_player(conn):
    upsert_player(conn, 8, discord_id=2)
    move_link(conn, 7, 2)
    assert player_for_discord(conn, 2) == 7 and get_player(conn, 8)["discord_id"] is None


# --- Bookings and drafts stay in step ----------------------------------------------------------


def test_fcfs_booking_then_apply_then_publish_keeps_the_slot(conn, users):
    book_slot(conn, GUILD, 7, DAY, "14:15", "SIR", 0, "button")
    apply(conn, 7, 50, window=(13, 16))
    assert draft(conn, 7) == "14:15"
    apply_publish(conn, GUILD, DAY, users)
    assert appointment_time(conn, 7) == "14:15"


def test_apply_fcfs_rebook_apply_then_publish_keeps_the_new_slot(conn, users):
    apply(conn, 7, 50, window=(13, 16))
    set_draft(conn, 7, "13:15")
    book_slot(conn, GUILD, 7, DAY, "15:15", "SIR", 0, "button")
    assert draft(conn, 7) == "15:15"
    apply(conn, 7, 60, window=(13, 16), submitted_at=LATER)
    apply_publish(conn, GUILD, DAY, users)
    assert appointment_time(conn, 7) == "15:15"


def test_booking_outside_the_new_window_is_not_seeded(conn):
    book_slot(conn, GUILD, 7, DAY, "20:15", "SIR", 0, "button")
    apply(conn, 7, 50, window=(13, 16))
    assert draft(conn, 7) is None and appointment_time(conn, 7) is None


@pytest.mark.parametrize("clear", ["slot", "day", "alliance"])
def test_old_remove_paths_clear_the_draft_so_publish_does_not_restore(conn, users, clear):
    apply(conn, 7, 50)
    set_draft(conn, 7, "14:15")
    apply_publish(conn, GUILD, DAY, users)
    if clear == "slot":
        free_slot(conn, GUILD, 7, DAY)
    elif clear == "day":
        assert free_day(conn, GUILD, DAY) == 1
    else:
        assert free_day(conn, GUILD, DAY, [0]) == 1
    apply_publish(conn, GUILD, DAY, users)
    assert appointment_time(conn, 7) is None and draft(conn, 7) is None


def test_clear_by_alliance_keeps_other_alliances(conn):
    book_slot(conn, GUILD, 7, DAY, "14:15", None, 5, "button")
    book_slot(conn, GUILD, 8, DAY, "15:15", None, 6, "button")
    assert free_day(conn, GUILD, DAY, [5]) == 1
    assert appointment_time(conn, 7) is None and appointment_time(conn, 8) == "15:15"


# --- Fill Day ----------------------------------------------------------------------------------


def known_pair(conn, users):
    users.execute("INSERT INTO users (fid, nickname, alliance) VALUES (7, 'Alice', '5')")
    upsert_player(conn, 8, nickname="Bob", alliance_tag="ABC")


@pytest.mark.parametrize("text", ["7\n-\n8", "7, -, 8", "7 - 8\n"])
def test_fill_places_ids_in_slot_order_and_dash_leaves_a_slot_free(conn, users, text):
    known_pair(conn, users)
    assert plan_fill(conn, users, text, SLOTS) == ([(7, "13:15"), (8, "14:15")], [])


def test_fill_names_every_bad_entry(conn, users):
    known_pair(conn, users)
    placements, problems = plan_fill(conn, users, "7 abc 7 4242", SLOTS)
    assert problems == ["`abc` isn't a player ID.", "`7` is in the list more than once.",
                        "`4242` isn't a player the bot knows. Add them once with **Edit Slots → Add Player**."]


def test_fill_refuses_more_entries_than_slots(conn, users):
    known_pair(conn, users)
    problems = plan_fill(conn, users, "7 8 - - - -", SLOTS)[1]
    assert problems == ["The list has 6 entries, but the day only has 5 slots."]


def test_fill_needs_at_least_one_id(conn, users):
    assert plan_fill(conn, users, "- -", SLOTS) == ([], ["The list has no player IDs."])


def test_fill_replaces_the_day_and_keeps_draft_equal(conn, users):
    save_application(conn, GUILD, 7, DAY, 13, 20, {}, "button", NOW)
    conn.execute("UPDATE minister_applications SET draft_time = '13:45', flagged_time = '15:45' WHERE fid = 7")
    book_slot(conn, GUILD, 8, DAY, "13:15", "LOL", 0, "button")
    book_slot(conn, GUILD, 9, DAY, "15:15", "XYZ", 0, "button")
    book_slot(conn, GUILD, 9, "Construction Day", "15:15", "XYZ", 0, "button")
    changes = apply_fill(conn, GUILD, users, DAY, [(8, "14:15"), (7, "13:15")])
    assert sorted(changes) == [(7, None, "13:15"), (8, "13:15", "14:15"), (9, "15:15", None)]
    rows = conn.execute("SELECT fid, time, alliance_tag, source FROM appointments WHERE appointment_type = ? ORDER BY fid",
                        (DAY,)).fetchall()
    assert rows == [(7, "13:15", None, "leader"), (8, "14:15", "LOL", "leader")]
    application = get_application(conn, GUILD, 7, DAY)
    assert application["draft_time"] == "13:15" and application["flagged_time"] is None
    assert conn.execute("SELECT time FROM appointments WHERE appointment_type = ?", ("Construction Day",)).fetchone() == ("15:15",)
