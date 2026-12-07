import sqlite3
from datetime import date, datetime, timezone

import pytest
from discord.utils import escape_markdown

import cogs.minister_schedule as ms
import cogs.minister_signup as signup
from cogs.minister_signup import (
    amount_text,
    block_lines,
    cut_name,
    day_closes_at,
    day_date,
    day_number,
    ensure_signup_schema,
    scope_minister_tables,
    is_day_closed,
    next_battle_saturday,
    normalise_tag,
    parse_amount,
    set_day_number,
    slot_blocks,
    usual_slot,
)

GUILD = 1

ARCHIVE_TABLES = """
CREATE TABLE minister_archives (archive_id INTEGER PRIMARY KEY AUTOINCREMENT, guild_id INTEGER NOT NULL, archive_name TEXT,
    created_at TIMESTAMP, created_by_id INTEGER, created_by_name TEXT);
CREATE TABLE minister_archive_appointments (archive_id INTEGER NOT NULL, fid INTEGER NOT NULL,
    appointment_type TEXT NOT NULL, time TEXT NOT NULL, alliance INTEGER NOT NULL, nickname TEXT NOT NULL);
"""


def _archive_db(rows_by_archive):
    conn = sqlite3.connect(":memory:")
    conn.executescript(ARCHIVE_TABLES)
    for archive_id, rows in enumerate(rows_by_archive, start=1):
        conn.execute(
            "INSERT INTO minister_archives (guild_id, archive_name, created_at, created_by_id, created_by_name) VALUES (?, ?, datetime('now'), 0, 'x')",
            (GUILD, f"SvS {archive_id}"),
        )
        for fid, kind, time in rows:
            conn.execute(
                "INSERT INTO minister_archive_appointments VALUES (?, ?, ?, ?, 1, 'n')",
                (archive_id, fid, kind, time),
            )
    return conn


@pytest.fixture
def svs_with_archives():
    training = "Troops Training Day"
    return _archive_db([
        [(7, training, "10:00")],
        [(7, training, "10:00"), (8, training, "03:00")],
        [(7, training, "09:00"), (7, "Research Day", "20:00")],
        [(7, training, "14:15")],
        [(7, training, "14:15")],
    ])


@pytest.mark.parametrize("raw,out", [("[SIR]", "SIR"), ("(SiR)", "SiR"), (" sir ", "sir"), ("S1R", "S1R"), ("SIRX", None), ("S!R", None), ("", None)])
def test_normalise_tag(raw, out):
    assert normalise_tag(raw) == out


@pytest.mark.parametrize("raw,out", [
    ("120", 120), ("1.5k", 1500), ("2m", 2_000_000), ("1,200", 1200), ("-1", None), ("abc", None),
    ("1,5", 1.5), ("1,5k", 1500), ("2.5", 2.5), ("1,200,000", 1_200_000),
])
def test_parse_amount(raw, out):
    assert parse_amount(raw) == out


@pytest.mark.parametrize("value,text", [(1500.0, "1,500"), (1.5, "1.5"), (120, "120"), (2_000_000.0, "2,000,000")])
def test_amount_text_drops_a_trailing_zero(value, text):
    assert amount_text(value) == text


SATURDAY = date(2026, 11, 21)


@pytest.fixture
def settings():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER)")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    yield db
    db.close()


@pytest.mark.parametrize("day", signup.DAYS)
@pytest.mark.parametrize("number,expected", [(1, 16), (2, 17), (3, 18), (4, 19), (5, 20)])
def test_any_day_can_be_on_any_prep_day(settings, day, number, expected):
    set_day_number(settings, GUILD, day, number)
    assert day_number(settings, GUILD, day) == number
    assert day_date(settings, GUILD, day, SATURDAY) == date(2026, 11, expected)


def test_no_day_has_a_date_until_one_is_chosen(settings):
    assert [day_date(settings, GUILD, day, SATURDAY) for day in signup.DAYS] == [None] * 3
    assert day_closes_at(settings, GUILD, "Research Day", SATURDAY) is None


def test_a_chosen_day_has_no_date_without_a_battle_date(settings):
    set_day_number(settings, GUILD, "Research Day", 2)
    assert day_date(settings, GUILD, "Research Day", None) is None


def test_a_cleared_day_has_no_date(settings):
    set_day_number(settings, GUILD, "Research Day", 2)
    set_day_number(settings, GUILD, "Research Day", None)
    assert day_number(settings, GUILD, "Research Day") is None


@pytest.mark.parametrize("stored", ["0", "6", "soon", ""])
def test_an_unreadable_day_number_counts_as_not_set(settings, stored):
    signup.set_setting(settings, GUILD, signup.day_number_key("Research Day"), stored)
    assert day_number(settings, GUILD, "Research Day") is None


def test_a_day_without_a_date_stays_open_until_the_battle_starts(settings):
    friday = datetime(2026, 11, 20, 23, 0, tzinfo=timezone.utc)
    battle = datetime(2026, 11, 21, 12, 0, tzinfo=timezone.utc)
    assert not is_day_closed(settings, GUILD, "Research Day", friday, SATURDAY)
    assert is_day_closed(settings, GUILD, "Research Day", battle, SATURDAY)


def test_next_battle_saturday_uses_event_date(monkeypatch):
    calls = []

    def fake(event_type, from_date=None, guild_id=None):
        calls.append((event_type, from_date, guild_id))
        return datetime(2026, 11, 21, 12, 0)

    monkeypatch.setattr(signup, "calculate_next_occurrence", fake)
    now = datetime(2026, 11, 15, 8, 0)
    assert next_battle_saturday(5, now) == date(2026, 11, 21)
    assert calls == [("SvS", now, 5)]


def test_next_battle_saturday_none_when_unknown(monkeypatch):
    monkeypatch.setattr(signup, "calculate_next_occurrence", lambda *a, **k: None)
    assert next_battle_saturday(5, datetime(2026, 11, 15)) is None


def test_cut_name():
    assert cut_name("Short") == "Short"
    assert cut_name("X" * 16) == "X" * 16
    assert cut_name("X" * 17) == "X" * 16 + "…"


def test_slot_blocks_standard_split_by_hour():
    blocks = slot_blocks(ms.time_slots(0))
    assert [len(b) for b in blocks] == [12, 12, 12, 12]
    assert blocks[1][0] == "06:00" and blocks[3][-1] == "23:30"


def test_offset_mode_blocks_hold_at_most_13():
    blocks = slot_blocks(ms.time_slots(1))
    assert [len(b) for b in blocks] == [13, 12, 12, 12]


def test_block_lines_booked_open_and_no_tag():
    text = block_lines(["00:00", "00:30", "01:00"], {"00:00": ("SIR", "Ann"), "01:00": (None, "Bob")})
    assert text.split("\n") == ["`00:00` [SIR] \u202aAnn\u202c", "`00:30` open", "`01:00` \u202aBob\u202c"]


def test_block_lines_escape_markdown_and_keep_rtl_names_in_order():
    raw = "**bold**__under__xx"
    rtl = "مرحبا"
    text = block_lines(["00:00", "00:30"], {"00:00": ("A_B", raw), "00:30": (None, rtl)})
    first, second = text.split("\n")
    assert first == "`00:00` [A\\_B] \u202a" + escape_markdown(raw[:16]) + "…\u202c"
    assert second == f"`00:30` \u202a{rtl}\u202c"


def test_block_fits_field_limit_with_long_names():
    block = slot_blocks(ms.time_slots(1))[0]
    booked = {t: ("SIR", "X" * 40) for t in block}
    text = block_lines(block, booked)
    assert len(text) <= 1024 and "X" * 16 + "…" in text


def test_usual_slot_prefers_most_frequent_then_recent(svs_with_archives):
    assert usual_slot(svs_with_archives, GUILD, 7, "Troops Training Day") == "14:15"


def test_usual_slot_tie_goes_to_most_recent():
    conn = _archive_db([[(7, "Research Day", t)] for t in ("09:00", "10:00", "14:15")])
    assert usual_slot(conn, GUILD, 7, "Research Day") == "14:15"


def test_usual_slot_none_without_history(svs_with_archives):
    assert usual_slot(svs_with_archives, GUILD, 99, "Troops Training Day") is None


def test_known_players_match_the_single_player_lookups():
    conn, users = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE minister_players (fid INTEGER PRIMARY KEY, nickname TEXT, alliance_tag TEXT,
        discord_id INTEGER, updated_at TEXT, added_by_leader TEXT)""")
    users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT)")
    users.executemany("INSERT INTO users VALUES (?, ?)", [(1, "Alice"), (2, "Player 2"), (3, None)])
    conn.executemany("INSERT INTO minister_players (fid, nickname, alliance_tag) VALUES (?, ?, ?)",
                     [(1, "Old Alice", "SIR"), (2, "Bobby", None), (4, "Player 4", "ABC")])
    fids = [1, 2, 3, 4, 5]
    expected = {fid: (signup.player_name(conn, users, fid), signup.player_tag(conn, fid)) for fid in fids}
    assert signup.known_players(conn, users, fids) == expected
    assert expected[1] == ("Alice", "SIR") and expected[2] == ("Bobby", None) and expected[4] == (None, "ABC")


def test_known_players_reads_long_lists_in_parts(monkeypatch):
    monkeypatch.setattr(signup, "SQL_VARIABLE_LIMIT", 2)
    conn, users = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE minister_players (fid INTEGER PRIMARY KEY, nickname TEXT, alliance_tag TEXT)")
    users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT)")
    users.executemany("INSERT INTO users VALUES (?, ?)", [(fid, f"P{fid}") for fid in range(1, 6)])
    assert signup.known_players(conn, users, range(1, 6)) == {fid: (f"P{fid}", None) for fid in range(1, 6)}


def test_alliance_names_skip_missing_and_empty_ids():
    alliance = sqlite3.connect(":memory:")
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
    alliance.executemany("INSERT INTO alliance_list VALUES (?, ?)", [(5, "TestAlli"), (6, "")])
    assert signup.alliance_names(alliance, [0, 5, 6, 7, None]) == {5: "TestAlli"}
