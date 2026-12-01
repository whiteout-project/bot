import sqlite3

import pytest

from cogs.minister_signup import (
    apply_new_setup_defaults,
    ensure_signup_schema,
    get_player,
    get_setting,
    player_for_discord,
    set_setting,
    upsert_player,
)

OLD_TABLES = """
CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
    PRIMARY KEY (fid, appointment_type));
CREATE TABLE reference (context TEXT PRIMARY KEY, context_id INTEGER);
"""
ARCHIVE_TABLE = """
CREATE TABLE minister_archive_appointments (archive_id INTEGER NOT NULL, fid INTEGER NOT NULL,
    appointment_type TEXT NOT NULL, time TEXT NOT NULL, alliance INTEGER NOT NULL, nickname TEXT NOT NULL);
"""


def _columns(conn, table):
    return [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]


@pytest.fixture
def svs():
    conn = sqlite3.connect(":memory:")
    conn.executescript(OLD_TABLES)
    yield conn
    conn.close()


@pytest.fixture
def svs_with_day_channel(svs):
    svs.execute("INSERT INTO reference VALUES ('Research Day channel', 123)")
    svs.commit()
    return svs


@pytest.fixture
def svs_with_old_tables(svs):
    svs.executescript(ARCHIVE_TABLE)
    return svs


def test_schema_is_idempotent(svs):
    ensure_signup_schema(svs)
    ensure_signup_schema(svs)


def test_existing_install_defaults_to_off(svs_with_day_channel):
    ensure_signup_schema(svs_with_day_channel)
    assert get_setting(svs_with_day_channel, "mode") == "off"
    assert get_setting(svs_with_day_channel, "archive_mode") == "manual"


def test_existing_install_keeps_chosen_mode(svs_with_day_channel):
    ensure_signup_schema(svs_with_day_channel)
    set_setting(svs_with_day_channel, "mode", "fcfs")
    ensure_signup_schema(svs_with_day_channel)
    assert get_setting(svs_with_day_channel, "mode") == "fcfs"


def test_fresh_install_leaves_mode_unset_until_channel_setup(svs):
    ensure_signup_schema(svs)
    assert get_setting(svs, "mode") is None
    apply_new_setup_defaults(svs)
    assert get_setting(svs, "mode") == "fcfs"
    assert get_setting(svs, "archive_mode") == "automatic"


def test_new_setup_defaults_never_override(svs):
    ensure_signup_schema(svs)
    set_setting(svs, "mode", "apply")
    set_setting(svs, "archive_mode", "manual")
    apply_new_setup_defaults(svs)
    assert get_setting(svs, "mode") == "apply" and get_setting(svs, "archive_mode") == "manual"


def test_new_setup_defaults_fill_each_missing_setting(svs):
    ensure_signup_schema(svs)
    set_setting(svs, "mode", "apply")
    apply_new_setup_defaults(svs)
    assert get_setting(svs, "mode") == "apply" and get_setting(svs, "archive_mode") == "automatic"


def test_columns_added_once(svs_with_old_tables):
    ensure_signup_schema(svs_with_old_tables)
    ensure_signup_schema(svs_with_old_tables)
    cols = _columns(svs_with_old_tables, "appointments")
    assert cols.count("alliance_tag") == 1 and cols.count("source") == 1
    assert _columns(svs_with_old_tables, "minister_archive_appointments").count("alliance_tag") == 1


def test_missing_archive_table_is_skipped_then_filled_on_next_call(svs):
    ensure_signup_schema(svs)
    svs.executescript(ARCHIVE_TABLE)
    ensure_signup_schema(svs)
    assert "alliance_tag" in _columns(svs, "minister_archive_appointments")


def test_setting_none_deletes_and_default_applies(svs):
    ensure_signup_schema(svs)
    set_setting(svs, "sheet_url", "x")
    set_setting(svs, "sheet_url", None)
    assert get_setting(svs, "sheet_url", "d") == "d"


def test_player_upsert_keeps_unset_fields(svs):
    ensure_signup_schema(svs)
    upsert_player(svs, 7, nickname="Phatty", alliance_tag="LOL")
    upsert_player(svs, 7, discord_id=99)
    assert get_player(svs, 7)["nickname"] == "Phatty" and player_for_discord(svs, 99) == 7
    assert get_player(svs, 8) is None and player_for_discord(svs, 5) is None
