import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

from cogs.minister_leaders import FieldsView, application_line
from cogs.minister_points import (
    POINTS_LABEL, SLOT_BONUS, SPEED_LABEL, SPEEDUPS_LABEL, TROOPS_LABEL, parse_troops, training_points, troops_text,
)
from cogs.minister_post import parse_answers
from cogs.minister_signup import (
    advanced_scoring, ensure_signup_schema, get_fields, scope_minister_tables, set_advanced_scoring,
    set_fields,
)
from cogs.minister_slots import rank_label

GUILD = 1
DAY = "Troops Training Day"


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    yield db
    db.close()


def _values(days, troops, speed):
    return {SPEEDUPS_LABEL: days, TROOPS_LABEL: parse_troops(troops), SPEED_LABEL: speed}


@pytest.mark.parametrize("text, value", [
    ("10", 10), ("T10", 10), ("9 to 10", 910), ("T9-T10", 910),
    ("8 > 11", 811), ("10 to 9", None), ("12", None), ("0", None), ("ten", None), ("", None),
])
def test_parse_troops(text, value):
    assert parse_troops(text) == value


def test_troops_text():
    assert troops_text(10) == "T10"
    assert troops_text(910) == "T9 to T10"


def test_slot_bonus_is_seat_and_ruler_buff():
    assert SLOT_BONUS == 50 + 30


def test_training_points_trains_new_troops():
    # 7 days at +100% own speed and +80% from the slot: 604,800 s * 2.8 / 152 s = 11,141 troops * 60 points
    assert training_points(_values(7, "10", 100)) == 11_141 * 60


def test_training_points_promotes():
    # T9 to T10 takes 21 s and earns 15 points per troop
    assert training_points(_values(1, "9 to 10", 0)) == int(86_400 * 1.8 // 21) * 15


def test_promoting_beats_training_for_the_same_speedups():
    assert training_points(_values(5, "9 to 10", 100)) > training_points(_values(5, "10", 100))


def test_higher_tier_can_outrank_more_speedups():
    assert training_points(_values(7, "10", 150)) > training_points(_values(10, "6", 80))


def test_training_points_needs_all_three_numbers():
    assert training_points({SPEEDUPS_LABEL: 7, TROOPS_LABEL: 10}) is None


def test_parse_answers_adds_points_and_reads_tier_and_percent():
    values, invalid = parse_answers({SPEEDUPS_LABEL: "7", TROOPS_LABEL: "T10", SPEED_LABEL: "+100%"})
    assert invalid is None
    assert values[TROOPS_LABEL] == 10 and values[SPEED_LABEL] == 100
    assert values[POINTS_LABEL] == 11_141 * 60


def test_parse_answers_names_a_bad_tier():
    assert parse_answers({SPEEDUPS_LABEL: "7", TROOPS_LABEL: "T12", SPEED_LABEL: "100"})[1] == TROOPS_LABEL


def test_parse_answers_without_advanced_fields_adds_no_points():
    assert parse_answers({"Training speedups": "7"}) == ({"Training speedups": 7}, None)


def test_advanced_scoring_only_on_training_day_and_keeps_own_fields(conn):
    own = [{"label": "Gems", "hint": "count", "rank_by": 1}]
    set_fields(conn, GUILD, DAY, own)
    set_advanced_scoring(conn, GUILD, True)
    assert advanced_scoring(conn, GUILD, DAY)
    assert not advanced_scoring(conn, GUILD, "Research Day")
    assert [f["label"] for f in get_fields(conn, GUILD, DAY)] == [SPEEDUPS_LABEL, TROOPS_LABEL, SPEED_LABEL]
    assert rank_label(conn, GUILD, DAY) == POINTS_LABEL
    set_advanced_scoring(conn, GUILD, False)
    assert [f["label"] for f in get_fields(conn, GUILD, DAY)] == ["Gems"]
    assert rank_label(conn, GUILD, DAY) == "Gems"


def _view(conn, day=DAY):
    async def build():
        return FieldsView(SimpleNamespace(svs_conn=conn), GUILD, day, back=None)
    return asyncio.run(build())


def test_fields_view_toggle_only_on_training_day(conn):
    assert "Advanced Scoring: Off" in [b.label for b in _view(conn).children]
    assert not any("Advanced" in b.label for b in _view(conn, "Research Day").children)


def test_fields_view_locks_field_buttons_when_advanced(conn):
    set_advanced_scoring(conn, GUILD, True)
    view = _view(conn)
    buttons = {b.label: b for b in view.children}
    assert buttons["Advanced Scoring: On"]
    assert all(buttons[label].disabled for label in ("Add Preset", "Add Custom", "Remove", "Rank By"))
    assert "Advanced Scoring ranks them" in view.build_embed().description


def test_application_line_shows_tier_and_points():
    values = {**_values(7, "9 to 10", 100), POINTS_LABEL: 1234567}
    app = {"window_from": 13, "window_until": 16, "values": values, "slot": None, "draft_time": None,
           "tag": "ABC", "name": "Tom"}
    line = application_line(1, app, [{"label": TROOPS_LABEL}])
    assert "Troop tier T9 to T10" in line and "Training points 1,234,567" in line


def test_fields_view_has_no_bonus_setting(conn):
    set_advanced_scoring(conn, GUILD, True)
    view = _view(conn)
    assert "Slot Bonus" not in [b.label for b in view.children]
    assert "Advanced Scoring ranks them by the" in view.build_embed().description
