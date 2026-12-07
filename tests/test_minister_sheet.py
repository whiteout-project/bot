import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from types import SimpleNamespace

import aiohttp
import pytest

import cogs.minister_leaders as ml
import cogs.minister_post as mp
import cogs.minister_sheet as ms
from cogs.minister_schedule import time_slots
from cogs.minister_sheet import ImportRun, export_url, import_rows, missing_columns, parse_rows
from cogs.minister_slots import SlotEntry, remove_entry
from cogs.minister_signup import (
    scope_minister_tables,
    book_slot,
    ensure_signup_schema,
    free_slot,
    get_application,
    get_player,
    save_application,
    set_setting,
    upsert_player,
    withdraw_application,
)

GUILD = 1

SLOTS = time_slots(1)
MAP = {"id": "ID", "name": "Name", "tag": "Tag", "day": "Day", "from": "From", "until": "Until",
       "timestamp": "Timestamp", "fields": {"Research speedups": "Speedups"}}
HEADER = "Timestamp,ID,Name,Tag,Day,From,Until,Speedups"
ADMIN_ID = 1


def sheet(*lines, header=HEADER):
    return "\n".join([header, *lines]) + "\n"


def one_row(**cells):
    base = {"Timestamp": "11/16/2026 13:05:22", "ID": "123", "Name": "Alice", "Tag": "SIR",
            "Day": "Research", "From": "13", "Until": "18", "Speedups": ""}
    base.update(cells)
    return sheet(",".join(f'"{base[column]}"' for column in HEADER.split(",")))


STAMP = datetime(2026, 11, 16, 9, tzinfo=timezone.utc)


def row(fid, day="Research Day", time=None, window=(13, 18), tag="SIR", name=None, stamp=STAMP, values=None,
        order=0):
    window_from, window_until = window or (None, None)
    return {"fid": fid, "day": day, "name": name, "tag": tag, "from": window_from, "until": window_until,
            "time": time, "values": values or {}, "timestamp": stamp, "order": order}


def _create_svs(db):
    db.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
        alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("""CREATE TABLE minister_archive_appointments (archive_id INTEGER, fid INTEGER,
        appointment_type TEXT, time TEXT)""")
    db.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
    db.execute("INSERT INTO reference VALUES ('slot_mode', 1)")
    scope_minister_tables(db)
    ensure_signup_schema(db)


def _create_users(db):
    db.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER)")


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    _create_svs(db)
    yield db
    db.close()


@pytest.fixture
def users():
    db = sqlite3.connect(":memory:")
    _create_users(db)
    db.execute("INSERT INTO users (fid, nickname, alliance) VALUES (1, 'Bob', '5')")
    db.commit()
    yield db
    db.close()


def slot_owner(conn, day, time):
    found = conn.execute("SELECT fid FROM appointments WHERE appointment_type = ? AND time = ?", (day, time)).fetchone()
    return None if found is None else found[0]


def problems(conn):
    return conn.execute("SELECT row_key, reason FROM minister_sheet_problems ORDER BY row_key").fetchall()


# --- export_url ----------------------------------------------------------------------------------


def test_export_url_from_edit_link():
    assert export_url("https://docs.google.com/spreadsheets/d/AbC/edit#gid=42") == \
        "https://docs.google.com/spreadsheets/d/AbC/export?format=csv&gid=42"


def test_export_url_reads_query_gid_and_defaults_to_zero():
    assert export_url("https://docs.google.com/spreadsheets/d/A-b_C/edit?usp=sharing&gid=7") == \
        "https://docs.google.com/spreadsheets/d/A-b_C/export?format=csv&gid=7"
    assert export_url(" https://docs.google.com/spreadsheets/d/AbC/edit?usp=sharing ") == \
        "https://docs.google.com/spreadsheets/d/AbC/export?format=csv&gid=0"


def test_published_csv_link_passes_through():
    link = "https://docs.google.com/spreadsheets/d/e/2PACX-1vQ/pub?output=csv"
    assert export_url(link) == link


@pytest.mark.parametrize("link", ["https://example.com/sheet.csv", "not a link",
                                  "https://docs.google.com/document/d/AbC/edit"])
def test_other_links_are_refused(link):
    assert export_url(link) is None


def test_published_web_page_link_becomes_the_csv_link():
    assert export_url("https://docs.google.com/spreadsheets/d/e/2PACX-1vQ/pubhtml") == \
        "https://docs.google.com/spreadsheets/d/e/2PACX-1vQ/pub?output=csv"
    assert export_url("https://docs.google.com/spreadsheets/d/e/2PACX-1vQ/pubhtml?gid=7&single=true") == \
        "https://docs.google.com/spreadsheets/d/e/2PACX-1vQ/pub?gid=7&single=true&output=csv"


@pytest.mark.parametrize("link", ["https://docs.google.com/spreadsheets/u/1/d/AbC/edit#gid=5",
                                  "https://docs.google.com/a/example.org/spreadsheets/d/AbC/edit?gid=5",
                                  "https://docs.google.com/a/example.org/spreadsheets/u/0/d/AbC/edit#gid=5"])
def test_account_and_domain_links(link):
    assert export_url(link) == "https://docs.google.com/spreadsheets/d/AbC/export?format=csv&gid=5"


def test_published_domain_link_passes_through():
    link = "https://docs.google.com/a/example.org/spreadsheets/d/e/2PACX/pub?gid=0&single=true&output=csv"
    assert export_url(link) == link


# --- parse_rows ----------------------------------------------------------------------------------


def test_bom_blank_rows_and_extra_columns():
    text = ("\ufeffTimestamp,ID,Name,Tag,Day,From,Until,Extra\n\n"
            "11/16/2026 13:05:22,123,Alice,SIR,Research,13,18,x\n"
            ",,,,,,,\n"
            "11/16/2026 13:06:00,124,Bob,LOL,Construction,1 PM,6 PM,y\n")
    rows, probs = parse_rows(text, MAP)
    assert len(rows) == 2 and probs == []
    assert rows[0]["fid"] == 123 and rows[0]["name"] == "Alice" and rows[1]["until"] == 18


def test_header_with_trailing_space_is_read():
    text = "Player ID ,Day,Timestamp\n123,Research,11/16/2026 13:05:22\n"
    rows, probs = parse_rows(text, {"id": "Player ID", "day": "Day", "timestamp": "Timestamp"})
    assert [found["fid"] for found in rows] == [123] and probs == []
    assert ms.sheet_headers(text) == ["Player ID", "Day", "Timestamp"]


def test_duplicate_headers_get_a_number_and_each_can_be_read():
    text = "ID,Day,Speedups,Speedups,Speedups,Timestamp\n123,Research,1,2,3,11/16/2026 13:05:22\n"
    assert ms.sheet_headers(text) == ["ID", "Day", "Speedups", "Speedups (2)", "Speedups (3)", "Timestamp"]
    mapping = {"id": "ID", "day": "Day", "timestamp": "Timestamp", "fields": {"Research speedups": "Speedups (2)"}}
    assert parse_rows(text, mapping)[0][0]["values"] == {"Research speedups": 2}


@pytest.mark.parametrize("cell", ["123 456", "123,456", "123.456", "123456.0", "123456.00", " 123\u00a0456 "])
def test_formatted_ids_are_cleaned(cell):
    rows, probs = parse_rows(one_row(ID=cell), MAP)
    assert probs == [] and rows[0]["fid"] == 123456


@pytest.mark.parametrize("cell", ["1.5", "12.34", "123456.05", "1,23"])
def test_ambiguous_ids_are_unknown(cell):
    rows, probs = parse_rows(one_row(ID=cell), MAP)
    assert rows == [] and [reason for _, reason in probs] == ["ID isn't a number"]


def test_empty_headers_are_named_by_position():
    assert ms.sheet_headers("ID,,Day, \n") == ["ID", "Column 2", "Day", "Column 4"]


def test_parse_rows_stops_at_the_limit():
    text = one_row() + "11/16/2026 13:06:00,124,Bob,LOL,Construction,13,18,\n"
    assert len(parse_rows(text, MAP, limit=1)[0]) == 1


def parsed_from(cell):
    rows, probs = parse_rows(one_row(From=cell), MAP)
    assert probs == []
    return rows[0]["from"]


@pytest.mark.parametrize("cell,hour", [("13", 13), ("13:00", 13), ("13:00:00", 13), ("1 PM", 13), ("1:30 pm", 13),
                                       ("12 AM", 0), ("12 pm", 12)])
def test_time_formats(cell, hour):
    assert parsed_from(cell) == hour


@pytest.mark.parametrize("cell", ["25", "13 PM", "soon", "13:75"])
def test_unreadable_time_goes_to_problems(cell):
    rows, probs = parse_rows(one_row(From=cell), MAP)
    assert rows == [] and probs == [("123|Research Day", "unreadable time")]


def days_of(rows):
    return [found["day"] for found in rows]


def test_multi_day_cell_gives_one_row_per_day():
    multi = one_row(Day="Construction Day, Troops Training Day")
    assert days_of(parse_rows(multi, MAP)[0]) == ["Construction Day", "Troops Training Day"]


def test_unknown_day_and_bad_id():
    rows, probs = parse_rows(one_row(Day="Research, Monday"), MAP)
    assert days_of(rows) == ["Research Day"] and probs == [("123|Monday", "unknown day")]
    rows, probs = parse_rows(one_row(ID="abc"), MAP)
    assert rows == [] and probs == [("abc|Research Day", "ID isn't a number")]


def test_bad_tag_goes_to_problems():
    bad_tag = one_row(Tag="TOOLONG")
    assert ("123|Research Day", "bad tag") in parse_rows(bad_tag, MAP)[1]
    rows, probs = parse_rows(one_row(Tag="[S i R]"), MAP)
    assert rows[0]["tag"] == "SiR" and probs == []


def test_field_values_and_unreadable_number():
    rows, _ = parse_rows(one_row(Speedups="1.5k"), MAP)
    assert rows[0]["values"] == {"Research speedups": 1500}
    rows, probs = parse_rows(one_row(Speedups="lots"), MAP)
    assert rows == [] and probs == [("123|Research Day", "unreadable number")]


def test_fcfs_time_column_must_be_a_real_slot():
    mapping = {**MAP, "time": "Slot"}
    header = HEADER + ",Slot"
    rows, probs = parse_rows(sheet("11/16/2026 13:05:22,123,Alice,SIR,Research,,,,2:15 PM", header=header),
                             mapping, SLOTS)
    assert rows[0]["time"] == "14:15" and probs == []
    rows, probs = parse_rows(sheet("11/16/2026 13:05:22,123,Alice,SIR,Research,,,,14:00", header=header),
                             mapping, SLOTS)
    assert rows == [] and probs == [("123|Research Day", "unreadable time")]


@pytest.mark.parametrize("cell", ["11/16/2026 13:05:22", "2026-11-16 13:05:22", "16.11.2026 13:05:22",
                                  "11/16/2026 1:05:22 PM", "2026-11-16T13:05:22"])
def test_timestamp_formats(cell):
    rows, _ = parse_rows(one_row(Timestamp=cell), MAP)
    assert rows[0]["timestamp"] == datetime(2026, 11, 16, 13, 5, 22, tzinfo=timezone.utc)


def test_unreadable_timestamp_is_a_problem():
    rows, probs = parse_rows(one_row(Timestamp="yesterday"), MAP)
    assert rows == [] and probs == [("123|Research Day", "unreadable timestamp")]


def test_uk_sheet_reads_every_date_day_first():
    text = sheet(*(f"{stamp},{fid},A,SIR,Research,13,18," for fid, stamp in
                   ((1, "03/11/2026 10:00:00"), (2, "12/11/2026 10:00:00"), (3, "13/11/2026 10:00:00"))))
    rows, _ = parse_rows(text, MAP)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 11, 3), date(2026, 11, 12), date(2026, 11, 13)]


def test_us_sheet_reads_every_date_month_first():
    text = sheet(*(f"{stamp},{fid},A,SIR,Research,13,18," for fid, stamp in
                   ((1, "11/03/2026 10:00:00"), (2, "11/12/2026 10:00:00"), (3, "11/13/2026 10:00:00"))))
    rows, _ = parse_rows(text, MAP)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 11, 3), date(2026, 11, 12), date(2026, 11, 13)]


def test_missing_columns_message():
    assert missing_columns({}, "fcfs") == ["Player ID", "Day", "Timestamp"]
    assert missing_columns({"id": "ID", "day": "Day", "timestamp": "T"}, "apply") == ["Available from",
                                                                                     "Available until"]
    assert missing_columns(MAP, "apply") == []
    assert "Still to map: Player ID, Day, Timestamp" in ms.mapping_status({}, "fcfs")


# --- import_rows ---------------------------------------------------------------------------------


def fcfs_run(users=None, **kwargs):
    if users is None:
        users = sqlite3.connect(":memory:")
        _create_users(users)
    return ImportRun(users_conn=users, guild_id=GUILD, slots=SLOTS, **kwargs)


def test_import_never_bumps_button_booking(conn):
    book_slot(conn, GUILD, 1, "Research Day", "14:15", "LOL", 0, "button")
    count = import_rows(conn, [row(2, time="14:15", window=None)], "fcfs", True, fcfs_run())
    assert slot_owner(conn, "Research Day", "14:15") == 1 and count == 0
    assert problems(conn) == [("2|Research Day", "slot taken")]


def test_fcfs_takes_the_time_then_the_first_free_slot_in_the_window(conn):
    book_slot(conn, GUILD, 1, "Research Day", "14:15", "LOL", 0, "button")
    run = fcfs_run()
    count = import_rows(conn, [row(2, time="14:15", window=(14, 16)), row(3, time="15:15", window=None)],
                        "fcfs", True, run)
    assert count == 2 and slot_owner(conn, "Research Day", "14:45") == 2 and slot_owner(conn, "Research Day", "15:15") == 3
    assert conn.execute("SELECT source, alliance_tag FROM appointments WHERE fid = 2").fetchone() == ("sheet", "SIR")
    assert sorted((change.fid, change.new_time) for change in run.changes) == [(2, "14:45"), (3, "15:15")]


def test_fcfs_player_already_booked_is_not_moved(conn):
    book_slot(conn, GUILD, 2, "Research Day", "10:15", None, 0, "button")
    assert import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run()) == 0
    assert slot_owner(conn, "Research Day", "10:15") == 2 and problems(conn) == []


def test_unknown_id_with_open_registration_off(conn, users):
    count = import_rows(conn, [row(1, time="14:15"), row(99, time="15:15")], "fcfs", False, fcfs_run(users))
    assert count == 1 and slot_owner(conn, "Research Day", "15:15") is None
    assert problems(conn) == [("99|Research Day", "not in the member list")]
    assert conn.execute("SELECT alliance FROM appointments WHERE fid = 1").fetchone() == (5,)


def test_player_name_only_when_missing_and_tag_always(conn, users):
    upsert_player(conn, 2, nickname="Known", alliance_tag="OLD")
    import_rows(conn, [row(1, time="14:15", name="Robert"), row(2, time="15:15", name="Other", tag="NEW"),
                       row(3, time="16:15", name="Carol")], "fcfs", True, fcfs_run(users))
    assert (get_player(conn, 1) or {}).get("nickname") is None
    assert get_player(conn, 2)["nickname"] == "Known" and get_player(conn, 2)["alliance_tag"] == "NEW"
    assert get_player(conn, 3)["nickname"] == "Carol"


def test_closed_day_is_skipped(conn):
    run = fcfs_run(closed=lambda day: day == "Research Day")
    assert import_rows(conn, [row(2, time="14:15"), row(2, day="Construction Day", time="14:15")],
                       "fcfs", True, run) == 1
    assert slot_owner(conn, "Research Day", "14:15") is None and slot_owner(conn, "Construction Day", "14:15") == 2


def test_latest_answer_wins(conn):
    early = datetime(2026, 11, 16, 10, tzinfo=timezone.utc)
    late = datetime(2026, 11, 16, 11, tzinfo=timezone.utc)
    rows = [row(2, window=(18, 22), stamp=late, order=0), row(2, window=(13, 18), stamp=early, order=1)]
    assert import_rows(conn, rows, "apply", True, fcfs_run()) == 1
    application = get_application(conn, GUILD, 2, "Research Day")
    assert (application["window_from"], application["window_until"], application["source"]) == (18, 22, "sheet")


def test_same_timestamps_keep_sheet_order(conn):
    rows = [row(4, time="14:15", order=2), row(2, time="14:15", order=0), row(3, time="14:15", order=1)]
    import_rows(conn, rows, "fcfs", True, fcfs_run())
    assert slot_owner(conn, "Research Day", "14:15") == 2


def test_apply_saves_values_for_the_day_fields_only(conn):
    values = {"research speedups": 1500, "Fire Crystals": 3}
    import_rows(conn, [row(2, values=values, stamp=datetime(2026, 11, 16, tzinfo=timezone.utc))], "apply", True,
                fcfs_run())
    application = get_application(conn, GUILD, 2, "Research Day")
    assert application["values"] == {"Research speedups": 1500}
    assert application["submitted_at"] == "2026-11-16T00:00:00+00:00"


def test_apply_never_overwrites_a_button_application(conn):
    save_application(conn, GUILD, 2, "Research Day", 10, 12, {}, "button", "2026-11-15T12:00:00+00:00")
    assert import_rows(conn, [row(2, window=(18, 22))], "apply", True, fcfs_run()) == 0
    assert get_application(conn, GUILD, 2, "Research Day")["window_from"] == 10


def test_apply_unchanged_sheet_row_is_not_counted_again(conn):
    rows = [row(2, window=(18, 22), stamp=datetime(2026, 11, 16, tzinfo=timezone.utc))]
    assert import_rows(conn, rows, "apply", True, fcfs_run()) == 1
    assert import_rows(conn, rows, "apply", True, fcfs_run()) == 0
    changed = [row(2, window=(19, 22), stamp=datetime(2026, 11, 16, 1, tzinfo=timezone.utc))]
    assert import_rows(conn, changed, "apply", True, fcfs_run()) == 1


def test_apply_without_hours_is_a_problem(conn):
    assert import_rows(conn, [row(2, window=None)], "apply", True, fcfs_run()) == 0
    assert problems(conn) == [("2|Research Day", "unreadable time")]


def test_parse_problems_for_closed_days_are_dropped(conn):
    run = fcfs_run(problems=[("abc|Research Day", "unknown ID"), ("abc|Construction Day", "unknown ID")],
                   closed=lambda day: day == "Research Day")
    import_rows(conn, [], "fcfs", True, run)
    assert problems(conn) == [("abc|Construction Day", "unknown ID")]


def test_unknown_day_problem_survives_a_strict_closed_check(conn):
    def closed(day):
        return {"Research Day": True, "Construction Day": False, "Troops Training Day": False}[day]
    _, parse_problems = parse_rows(one_row(Day="Funday, Research"), MAP)
    import_rows(conn, [row(2, day="Construction Day", time="14:15")], "fcfs", True,
                fcfs_run(problems=parse_problems, closed=closed))
    assert problems(conn) == [("123|Funday", "unknown day")]
    assert slot_owner(conn, "Construction Day", "14:15") == 2


def test_import_now_shows_a_plain_message_when_the_import_breaks(cog, monkeypatch, caplog):
    async def broken(now=None):
        raise RuntimeError("boom")
    monkeypatch.setattr(cog, "run_import", broken)
    pressed = FakeInteraction()
    with caplog.at_level("ERROR", logger="bot"):
        run(cog.import_from_panel(pressed, None))
    assert ms.IMPORT_FAILED in pressed.edited["embed"].description
    assert any(record.levelname == "ERROR" for record in caplog.records)


def test_unchanged_player_is_not_written_again(conn, monkeypatch):
    upsert_player(conn, 2, nickname="Known", alliance_tag="SIR")
    calls = []
    monkeypatch.setattr(ms, "upsert_player", lambda *args, **kwargs: calls.append(args))
    import_rows(conn, [row(2, time="14:15", name="Known"), row(3, time="15:15")], "fcfs", True, fcfs_run())
    assert [args[1] for args in calls] == [3]


def test_problems_are_replaced_each_import(conn):
    import_rows(conn, [row(2, time="14:15", window=None)], "fcfs", False,
                fcfs_run(problems=[("abc|Research Day", "unknown ID")]))
    assert problems(conn) == [("2|Research Day", "not in the member list"), ("abc|Research Day", "unknown ID")]
    import_rows(conn, [], "fcfs", False, fcfs_run())
    assert problems(conn) == []


# --- the import ledger ---------------------------------------------------------------------------


LATER_STAMP = datetime(2026, 11, 16, 10, tzinfo=timezone.utc)


def test_cancelled_fcfs_row_is_not_imported_again(conn):
    assert import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run()) == 1
    free_slot(conn, GUILD, 2, "Research Day")
    assert import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run()) == 0
    assert slot_owner(conn, "Research Day", "14:15") is None


def test_withdrawn_application_is_not_imported_again(conn):
    assert import_rows(conn, [row(5)], "apply", True, fcfs_run()) == 1
    withdraw_application(conn, GUILD, 5, "Research Day")
    conn.commit()
    assert import_rows(conn, [row(5)], "apply", True, fcfs_run()) == 0
    assert get_application(conn, GUILD, 5, "Research Day") is None


def test_leader_removal_is_not_undone_by_the_next_import(conn):
    import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run())
    remove_entry(conn, GUILD, "Research Day", SlotEntry(2, "14:15", False, False))
    assert import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run()) == 0
    assert slot_owner(conn, "Research Day", "14:15") is None


def test_new_cycle_clear_keeps_the_ledger(conn):
    import_rows(conn, [row(2, time="14:15"), row(5, day="Construction Day")], "fcfs", True, fcfs_run())
    for table in ("appointments", "minister_applications", "minister_sheet_problems"):
        conn.execute(f"DELETE FROM {table}")
    conn.commit()
    assert import_rows(conn, [row(2, time="14:15"), row(5, day="Construction Day")], "fcfs", True, fcfs_run()) == 0
    assert conn.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0


def test_a_newer_form_answer_still_applies(conn):
    import_rows(conn, [row(2, time="14:15")], "fcfs", True, fcfs_run())
    free_slot(conn, GUILD, 2, "Research Day")
    assert import_rows(conn, [row(2, time="15:15", stamp=LATER_STAMP)], "fcfs", True, fcfs_run()) == 1
    assert slot_owner(conn, "Research Day", "15:15") == 2


def test_deleting_the_newest_row_does_not_bring_back_an_older_answer(conn):
    rows = [row(2, window=(13, 18)), row(2, window=(18, 22), stamp=LATER_STAMP, order=1)]
    import_rows(conn, rows, "apply", True, fcfs_run())
    assert import_rows(conn, rows[:1], "apply", True, fcfs_run()) == 0
    assert get_application(conn, GUILD, 2, "Research Day")["window_from"] == 18


def test_problem_rows_stay_listed_while_the_answer_is_unchanged(conn):
    book_slot(conn, GUILD, 1, "Research Day", "14:15", None, 0, "button")
    import_rows(conn, [row(2, time="14:15", window=None)], "fcfs", True, fcfs_run())
    assert problems(conn) == [("2|Research Day", "slot taken")]
    assert import_rows(conn, [row(2, time="14:15", window=None)], "fcfs", True, fcfs_run()) == 0
    assert problems(conn) == [("2|Research Day", "slot taken")]


# --- fetching ------------------------------------------------------------------------------------


class FakeContent:
    def __init__(self, body: bytes):
        self.body = body

    async def iter_chunked(self, size):
        for start in range(0, len(self.body), size):
            yield self.body[start:start + size]


class FakeResponse:
    def __init__(self, status, body, content_type):
        self.status, self.content_type = status, content_type
        self.content = FakeContent(body if isinstance(body, bytes) else body.encode("utf-8"))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, response=None, error=None):
        self.response, self.error, self.requested = response, error, []

    def __call__(self, **kwargs):
        self.kwargs = kwargs
        return self

    def get(self, url, **kwargs):
        self.requested.append((url, kwargs))
        if self.error is not None:
            raise self.error
        return self.response

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def cog(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as svs:
        _create_svs(svs)
    with closing(sqlite3.connect(tmp_path / "db" / "users.sqlite")) as db:
        _create_users(db)
        db.execute("INSERT INTO users (fid, nickname, alliance) VALUES (123, 'Alice', '5')")
        db.commit()
    with closing(sqlite3.connect(tmp_path / "db" / "alliance.sqlite")) as db:
        db.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
        db.commit()
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: date(2026, 11, 21))
    for module in (mp, ms):
        monkeypatch.setattr(module, "utc_now", lambda: datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc))
    monkeypatch.setattr(ml.PermissionManager, "is_admin", staticmethod(lambda uid: (uid == ADMIN_ID, uid == ADMIN_ID)))
    logged = []

    async def log_change(guild_id, action_type, user, **details):
        logged.append((action_type, user.display_name, details))
    cogs = {"MinisterSchedule": SimpleNamespace(log_change=log_change)}
    bot = SimpleNamespace(get_cog=cogs.get)
    post = mp.MinisterPost(bot)
    leaders = ml.MinisterLeaders(bot)
    sheet_cog = ms.MinisterSheet(bot)
    cogs.update(MinisterPost=post, MinisterLeaders=leaders, MinisterSheet=sheet_cog)
    set_setting(sheet_cog.svs_conn, GUILD, "mode", "fcfs")
    set_setting(sheet_cog.svs_conn, GUILD, "sheet_url", "https://docs.google.com/spreadsheets/d/AbC/edit#gid=3")
    set_setting(sheet_cog.svs_conn, GUILD, "sheet_mapping", json.dumps({**MAP, "time": None}))
    set_setting(sheet_cog.svs_conn, GUILD, "cycle_started_at", "2026-01-01T00:00:00+00:00")
    sheet_cog.refreshed, sheet_cog.logged, sheet_cog.panels = [], logged, []

    async def refresh(guild_id, appointment_type):
        sheet_cog.refreshed.append(appointment_type)
        return True

    async def refresh_panel(guild_id):
        sheet_cog.panels.append(True)
        return True
    post.refresh_day_post = refresh
    leaders.refresh_panel = refresh_panel
    yield sheet_cog
    post.close_connections()


def test_fetch_uses_export_url_timeout_and_redirects(cog):
    session = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    cog.session_factory = session
    assert run(cog.fetch_sheet(GUILD)) == one_row()
    url, kwargs = session.requested[0]
    assert url == "https://docs.google.com/spreadsheets/d/AbC/export?format=csv&gid=3"
    assert kwargs["allow_redirects"] and session.kwargs["timeout"].total == 15


@pytest.mark.parametrize("session", [
    FakeSession(FakeResponse(404, "nope", "text/plain")),
    FakeSession(FakeResponse(200, "<!DOCTYPE html><html>Sign in</html>", "text/html")),
    FakeSession(FakeResponse(200, "  <html>Sign in</html>", "text/plain")),
    FakeSession(error=asyncio.TimeoutError()),
    FakeSession(error=aiohttp.ClientConnectionError("down")),
])
def test_fetch_failure_keeps_previous_data(cog, session, caplog):
    book_slot(cog.svs_conn, GUILD, 5, "Research Day", "10:15", None, 0, "sheet")
    cog.svs_conn.execute(f"INSERT INTO minister_sheet_problems VALUES ({GUILD}, '1|Research Day', 'bad tag', '', '')")
    cog.svs_conn.commit()
    cog.session_factory = session
    with caplog.at_level("WARNING", logger="bot"):
        report = run(cog.run_import(GUILD))
    assert report.failed and ms.SHARE_HINT in report.text()
    assert problems(cog.svs_conn) == [("1|Research Day", "bad tag")]
    assert slot_owner(cog.svs_conn, "Research Day", "10:15") == 5
    assert any(record.levelname == "WARNING" for record in caplog.records)


def test_run_import_books_logs_and_refreshes(cog):
    text = one_row() + "11/16/2026 13:06:00,777,Zed,BAD TAG,Research,13,18,\n"
    cog.session_factory = FakeSession(FakeResponse(200, text, "text/csv; charset=utf-8"))
    report = run(cog.run_import(GUILD))
    assert not report.failed and report.text() == "Imported 1, 1 problem."
    assert slot_owner(cog.svs_conn, "Research Day", "13:15") == 123
    assert cog.refreshed == ["Research Day"]
    assert [(action, who, details["new_time"]) for action, who, details in cog.logged] == \
        [("add", "Google Sheet import", "13:15")]
    assert problems(cog.svs_conn) == [("777|Research Day", "bad tag")]


def test_unshared_sheet_warns_once_until_it_can_be_read_again(cog, caplog):
    cog.session_factory = FakeSession(FakeResponse(403, "no", "text/plain"))
    with caplog.at_level("INFO", logger="bot"):
        run(cog.run_import(GUILD))
        run(cog.run_import(GUILD))
        cog.session_factory = FakeSession(FakeResponse(200, one_row(), "text/csv"))
        run(cog.run_import(GUILD))
    sheet_logs = [record for record in caplog.records if "Google Sheet import" in record.getMessage()]
    assert [record.levelname for record in sheet_logs] == ["WARNING", "INFO"]


def test_sheet_window_change_after_publish_logs_the_freed_slot(cog):
    set_setting(cog.svs_conn, GUILD, "mode", "apply")
    cog.session_factory = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    run(cog.run_import(GUILD))
    book_slot(cog.svs_conn, GUILD, 123, "Research Day", "14:15", "SIR", 5, "apply")
    cog.logged.clear()
    changed = one_row(Timestamp="11/16/2026 14:00:00", From="19", Until="22")
    cog.session_factory = FakeSession(FakeResponse(200, changed, "text/csv"))
    run(cog.run_import(GUILD))
    assert slot_owner(cog.svs_conn, "Research Day", "14:15") is None
    assert [(action, details["old_time"], details["new_time"]) for action, _, details in cog.logged] == \
        [("remove", "14:15", None)]


def test_body_over_five_megabytes_is_refused(cog, caplog):
    body = one_row().encode("utf-8") + b"x" * (5 * 1024 * 1024)
    cog.session_factory = FakeSession(FakeResponse(200, body, "text/csv"))
    with caplog.at_level("WARNING", logger="bot"):
        report = run(cog.run_import(GUILD))
    assert report.failed and report.text() == ms.SHEET_TOO_BIG and problems(cog.svs_conn) == []
    assert any("5 MB" in record.getMessage() for record in caplog.records)


class FakeDeferResponse:
    async def defer(self, **kwargs):
        self.deferred = kwargs


class FakeInteraction:
    def __init__(self):
        self.message = SimpleNamespace(flags=SimpleNamespace(ephemeral=True))
        self.guild = SimpleNamespace(id=GUILD)
        self.response, self.edited = FakeDeferResponse(), None

    async def edit_original_response(self, **kwargs):
        self.edited = kwargs


def test_failed_import_shows_the_warning_icon(cog):
    cog.session_factory = FakeSession(FakeResponse(404, "nope", "text/plain"))

    async def back(interaction):
        pass
    on_panel, in_menu = FakeInteraction(), FakeInteraction()
    run(cog.import_from_panel(on_panel, None))
    run(cog.import_from_panel(in_menu, back))
    from cogs.pimp_my_bot import theme
    assert on_panel.edited["embed"].description.startswith(f"{theme.warnIcon} ")
    assert in_menu.edited["embed"].description.startswith(f"{theme.warnIcon} {ms.SHARE_HINT}")


def test_run_import_with_incomplete_mapping_says_what_is_missing(cog):
    set_setting(cog.svs_conn, GUILD, "sheet_mapping", json.dumps({"id": "ID"}))
    cog.session_factory = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    report = run(cog.run_import(GUILD))
    assert report.failed and "Still to map: Day" in report.text()


def test_loop_runs_only_with_a_link_and_an_open_day(cog):
    session = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    cog.session_factory = session
    now = datetime(2026, 11, 15, 12, tzinfo=timezone.utc)
    run(cog.sheet_tick(now))
    assert len(session.requested) == 1
    set_setting(cog.svs_conn, GUILD, "closed_days", json.dumps(list(mp.DAY_CODES)))
    run(cog.sheet_tick(now))
    set_setting(cog.svs_conn, GUILD, "closed_days", None)
    set_setting(cog.svs_conn, GUILD, "sheet_url", None)
    run(cog.sheet_tick(now))
    assert len(session.requested) == 1


# --- leaders' panel ------------------------------------------------------------------------------


def build(factory):
    async def make():
        return factory()
    return run(make())


def labels_of(view):
    return [item.label for item in view.children if getattr(item, "label", None)]


def test_panel_rows_with_and_without_sheet(cog):
    leaders = cog.leaders()
    plain = build(lambda: ml.LeadersPanelView(leaders, sheet=False))
    assert labels_of(plain)[3:] == ["Start New Cycle", "Sheet Settings"]
    full = build(lambda: ml.LeadersPanelView(leaders, sheet=True))
    assert labels_of(full)[3:] == ["Start New Cycle", "Sheet Settings", "Import Now", "Sheet Problems"]
    assert [item.row for item in full.children] == [0, 0, 0, 1, 1, 1, 1]

    async def back(interaction):
        pass
    days = build(lambda: ml.LeaderDaysView(leaders, GUILD, back))
    assert labels_of(days)[3:] == ["Start New Cycle", "Sheet Settings", "Import Now", "Sheet Problems", "Back"]
    assert [item.row for item in days.children] == [0, 0, 0, 1, 1, 1, 2, 2]
    text = ml.panel_embed(True).description
    assert text.index("Sheet Settings") < text.index("Import Now") < text.index("Sheet Problems")


def test_mapping_view_pages_selects_and_previews(cog):
    cog.sheet_text[GUILD] = one_row() + "11/16/2026 13:06:00,124,Bob,LOL,Construction,1 PM,6 PM,\n"
    view = build(lambda: ms.SheetSettingsView(cog, GUILD, None))
    selects = [item for item in view.children if hasattr(item, "options")]
    assert len(selects) == 3 and all(len(item.options) <= 25 for item in selects)
    assert selects[0].options[-1].label == "Player ID: Not in the sheet"
    assert selects[0].options[1].default and selects[0].options[1].label == "Player ID: ID"
    text = view.build_embed().description
    assert ms.PRIVACY_LINE in text and "Alice" in text and "Bob" in text
    pages = {item.label for item in view.children if getattr(item, "label", None)}
    assert {"Next", "Change Link", "Remove Sheet"} <= pages


ROW_WIDTH_LIMIT, BUTTON_CHROME = 100, 6


def button_rows(view):
    rows = {}
    for item in view.children:
        if getattr(item, "label", None) and not hasattr(item, "options"):
            rows.setdefault(item.row, []).append(item.label)
    return [rows[row] for row in sorted(rows)]


@pytest.mark.parametrize("with_back,linked,counts", [(True, True, [3, 2]), (False, True, [2, 2]),
                                                      (True, False, [2]), (False, False, [1])])
def test_settings_button_rows_stay_even_and_fit(cog, with_back, linked, counts):
    async def back(interaction):
        pass
    if not linked:
        set_setting(cog.svs_conn, GUILD, "sheet_url", None)
    cog.sheet_text[GUILD] = one_row()
    view = build(lambda: ms.SheetSettingsView(cog, GUILD, back if with_back else None))
    rows = button_rows(view)
    assert [len(labels) for labels in rows] == counts
    assert all(sum(map(len, labels)) + BUTTON_CHROME * len(labels) <= ROW_WIDTH_LIMIT for labels in rows)
    assert len({item.row for item in view.children}) <= 5
    if with_back:
        assert rows[-1][-1] == "Back"


def test_select_default_marks_only_the_first_match(cog):
    cog.sheet_text[GUILD] = "ID,ID,Day\n123,124,Research\n"
    view = build(lambda: ms.SheetSettingsView(cog, GUILD, None))
    first = next(item for item in view.children if hasattr(item, "options"))
    assert [option.label for option in first.options if option.default] == ["Player ID: ID"]


def test_problems_screen_lists_rows_plainly_and_explains(cog):
    cog.svs_conn.execute(f"INSERT INTO minister_sheet_problems VALUES ({GUILD}, '12345|Research Day', 'not in the member list', "
                         "'Phatty', '')")
    cog.svs_conn.execute(f"INSERT INTO minister_sheet_problems VALUES ({GUILD}, '77|Construction Day', 'slot taken', '', '')")
    cog.svs_conn.commit()
    text = ms.problems_embed(cog.svs_conn, GUILD).description
    assert "Phatty (12345), Research Day: not in the member list" in text
    assert "77, Construction Day: slot taken" in text and "|" not in text and "Edit Slots" in text
    assert "turn on Open Registration in Sign-ups to allow them" in text


def test_problems_screen_has_no_registration_hint_without_member_problems(cog):
    cog.svs_conn.execute(f"INSERT INTO minister_sheet_problems VALUES ({GUILD}, '77|Construction Day', 'slot taken', '', '')")
    cog.svs_conn.commit()
    assert "Open Registration" not in ms.problems_embed(cog.svs_conn, GUILD).description


CYCLE_START = datetime(2026, 11, 16, 9, 30, tzinfo=timezone.utc)


def test_late_answer_for_a_closed_day_does_not_appear_in_the_new_cycle(conn):
    late = row(2, time="14:15")
    import_rows(conn, [late], "fcfs", True, fcfs_run(closed=lambda day: True))
    assert slot_owner(conn, "Research Day", "14:15") is None
    assert import_rows(conn, [late], "fcfs", True, fcfs_run(started=CYCLE_START)) == 0
    assert slot_owner(conn, "Research Day", "14:15") is None and problems(conn) == []
    assert import_rows(conn, [late], "fcfs", True, fcfs_run(started=CYCLE_START)) == 0


def test_answer_sent_after_the_new_cycle_started_applies(conn):
    fresh = row(2, time="14:15", stamp=datetime(2026, 11, 16, 10, tzinfo=timezone.utc))
    assert import_rows(conn, [fresh], "fcfs", True, fcfs_run(started=CYCLE_START)) == 1
    assert slot_owner(conn, "Research Day", "14:15") == 2


def test_close_and_reopen_inside_a_cycle_still_imports_the_row(conn):
    answer = row(2, time="14:15", stamp=datetime(2026, 11, 16, 10, tzinfo=timezone.utc))
    assert import_rows(conn, [answer], "fcfs", True, fcfs_run(closed=lambda day: True, started=CYCLE_START)) == 0
    assert import_rows(conn, [answer], "fcfs", True, fcfs_run(started=CYCLE_START)) == 1
    assert slot_owner(conn, "Research Day", "14:15") == 2


def test_run_import_reads_the_cycle_start(cog):
    set_setting(cog.svs_conn, GUILD, "cycle_started_at", "2026-11-16T14:00:00+00:00")
    cog.session_factory = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    report = run(cog.run_import(GUILD))
    assert report.text().startswith("Imported 0, 0 problems. 1 answer was sent before this cycle started")
    assert slot_owner(cog.svs_conn, "Research Day", "13:15") is None


# --- timestamp formats and the date order ---------------------------------------------------------


PROBE_NOW = datetime(2026, 11, 15, 12, tzinfo=timezone.utc)


def column(*stamps):
    return sheet(*(f"{stamp},{fid},P{fid},SIR,Research,13,18,3" for fid, stamp in enumerate(stamps, 1)))


@pytest.mark.parametrize("cell", ["13-11-2026 10:00:00", "13/11/2026 10.00.00", "13.11.2026 10.00.00",
                                  "13.11.2026 klo 10.00.00", "2026. 11. 13. 10:00:00", "2026-11-13 10:00:00",
                                  "2026/11/13 10:00:00", "11/13/2026 10:00:00", "11/13/2026 10:00:00 AM",
                                  "13.11.2026 10:00", "2026-11-13T10:00:00"])
def test_locale_timestamp_formats(cell):
    rows, probs = parse_rows(column(cell), MAP, now=PROBE_NOW)
    assert probs == [] and rows[0]["timestamp"] == datetime(2026, 11, 13, 10, tzinfo=timezone.utc)


def test_korean_afternoon_marker():
    rows, _ = parse_rows(column("2026. 11. 13 \uc624\ud6c4 3:00:00"), MAP, now=PROBE_NOW)
    assert rows[0]["timestamp"] == datetime(2026, 11, 13, 15, tzinfo=timezone.utc)


def test_pm_marker_and_twelve_am():
    rows, _ = parse_rows(column("11/13/2026 1:05:22 PM", "11/13/2026 12:10:00 AM"), MAP, now=PROBE_NOW)
    assert [found["timestamp"].hour for found in rows] == [13, 0]


def test_ambiguous_french_column_reads_day_first_and_imports_every_row(conn):
    rows, _ = parse_rows(column("09/11/2026 10:00:00", "10/11/2026 11:00:00", "12/11/2026 09:00:00"), MAP,
                         now=PROBE_NOW)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 11, 9), date(2026, 11, 10), date(2026, 11, 12)]
    started = datetime(2026, 11, 8, tzinfo=timezone.utc)
    assert import_rows(conn, rows, "apply", True, fcfs_run(started=started)) == 3
    assert conn.execute("SELECT imported_at FROM minister_sheet_imports ORDER BY row_key").fetchall() == [
        ("2026-11-09T10:00:00+00:00",), ("2026-11-10T11:00:00+00:00",), ("2026-11-12T09:00:00+00:00",)]


def test_ambiguous_us_column_reads_month_first():
    rows, _ = parse_rows(column("11/03/2026 10:00:00", "11/05/2026 10:00:00"), MAP, now=PROBE_NOW)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 11, 3), date(2026, 11, 5)]


def test_mixed_column_decides_by_the_clear_dates():
    rows, _ = parse_rows(column("03/11/2026 10:00:00", "11/14/2026 10:00:00"), MAP, now=PROBE_NOW)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 3, 11), date(2026, 11, 14)]
    rows, _ = parse_rows(column("03/11/2026 10:00:00", "14/11/2026 10:00:00"), MAP, now=PROBE_NOW)
    assert [found["timestamp"].date() for found in rows] == [date(2026, 11, 3), date(2026, 11, 14)]


def test_rows_before_the_cycle_start_are_not_rewritten_every_tick(conn, monkeypatch):
    late = row(2, time="14:15")
    started = datetime(2026, 11, 16, 9, 30, tzinfo=timezone.utc)
    import_rows(conn, [late], "fcfs", True, fcfs_run(started=started))
    calls = []
    monkeypatch.setattr(ms, "record_import", lambda *args: calls.append(args))
    import_rows(conn, [late], "fcfs", True, fcfs_run(started=started))
    assert calls == []


@pytest.mark.parametrize("cell", ["11/16/2026 13h05", "11/16/2026 5 PM"])
def test_time_without_minutes_is_a_problem(cell):
    rows, probs = parse_rows(column(cell), MAP, now=PROBE_NOW)
    assert rows == [] and probs == [("1|Research Day", "unreadable timestamp")]


def test_date_without_time_reads_as_midnight():
    rows, _ = parse_rows(column("11/13/2026"), MAP, now=PROBE_NOW)
    assert rows[0]["timestamp"] == datetime(2026, 11, 13, tzinfo=timezone.utc)


def test_import_report_counts_answers_from_before_the_cycle(cog):
    set_setting(cog.svs_conn, GUILD, "cycle_started_at", "2026-11-16T14:00:00+00:00")
    text = one_row() + "11/16/2026 13:06:00,124,Bob,LOL,Research,13,18,\n"
    cog.session_factory = FakeSession(FakeResponse(200, text, "text/csv"))
    assert run(cog.run_import(GUILD)).text() == ("Imported 0, 0 problems. 2 answers were sent before this cycle started, "
                                           "so they were skipped.")


def test_import_report_singular_skip():
    assert ms.ImportReport(0, 0, before_cycle=1).text() == (
        "Imported 0, 0 problems. 1 answer was sent before this cycle started, so it was skipped.")


def test_problem_rows_remember_the_name_from_the_sheet(conn, users):
    names = {}
    _, parse_problems = parse_rows(one_row(ID="abc", Name="Phatty"), MAP, names=names)
    import_rows(conn, [row(99, time="15:15", name="Zed")], "fcfs", False,
                fcfs_run(users, problems=parse_problems, names=names))
    assert conn.execute("SELECT row_key, reason, raw FROM minister_sheet_problems ORDER BY row_key").fetchall() == [
        ("99|Research Day", "not in the member list", "Zed"), ("abc|Research Day", "ID isn't a number", "Phatty")]
    import_rows(conn, [row(99, time="15:15", name="Zed")], "fcfs", False, fcfs_run(users))
    assert ("99|Research Day", "not in the member list", "Zed") in ms.problem_rows(conn, GUILD)


def test_an_import_posts_one_summary_to_the_minister_log_channel(cog, monkeypatch):
    sent = []

    async def send(embed):
        sent.append(embed)
    cog.svs_conn.execute("INSERT OR REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', 55)", (GUILD,))
    cog.svs_conn.commit()
    cog.bot.get_channel = lambda channel_id: SimpleNamespace(send=send)
    set_setting(cog.svs_conn, GUILD, "mode", "apply")
    cog.session_factory = FakeSession(FakeResponse(200, one_row(), "text/csv"))
    run(cog.run_import(GUILD))
    run(cog.run_import(GUILD))
    assert [embed.title for embed in sent] == ["Google Sheet import"]
    assert sent[0].description == "**Research Day:** [SIR] Alice (123) applied"
    assert sent[0].author.name == "From Google Sheet import"


def test_unchanged_problems_are_not_rewritten(conn, monkeypatch):
    key = "123|Research Day"
    monkeypatch.setattr(ms, "utc_now", lambda: datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc))
    ms.replace_problems(conn, GUILD, [(key, "Not a member")], {key: "Alice"})
    monkeypatch.setattr(ms, "utc_now", lambda: datetime(2026, 11, 15, 13, 0, tzinfo=timezone.utc))
    ms.replace_problems(conn, GUILD, [(key, "Not a member")], {key: "Alice"})
    assert conn.execute("SELECT seen_at FROM minister_sheet_problems").fetchall() == [("2026-11-15T12:00:00+00:00",)]
    ms.replace_problems(conn, GUILD, [(key, "Day closed")], {key: "Alice"})
    assert conn.execute("SELECT reason, seen_at FROM minister_sheet_problems").fetchall() == [
        ("Day closed", "2026-11-15T13:00:00+00:00")]
    ms.replace_problems(conn, GUILD, [], {})
    assert conn.execute("SELECT COUNT(*) FROM minister_sheet_problems").fetchone()[0] == 0
