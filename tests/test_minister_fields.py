import sqlite3
from types import SimpleNamespace

import pytest

from v2_text import pick, v2_button, v2_select, v2_text
from cogs.minister_signup import (
    scope_minister_tables,
    FIELD_PRESETS,
    default_fields,
    ensure_signup_schema,
    get_fields,
    preset_hint,
    set_fields,
)

DAY = "Research Day"


def _field(label, rank_by=0):
    return {"label": label, "hint": "days", "rank_by": rank_by}


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    yield db
    db.close()


def test_default_is_speedups_rank_by(conn):
    assert get_fields(conn, GUILD, "Research Day") == [{"position": 0, "label": "Research speedups", "hint": "days", "rank_by": 1}]


def test_default_fields_per_day():
    assert default_fields("Construction Day")[0]["label"] == "Construction speedups"
    assert default_fields("Troops Training Day")[0]["label"] == "Training speedups"


def test_fifth_field_refused(conn):
    fields = [_field(f"F{i}", 1 if i == 0 else 0) for i in range(5)]
    with pytest.raises(ValueError):
        set_fields(conn, GUILD, DAY, fields)


def test_exactly_one_rank_by(conn):
    with pytest.raises(ValueError):
        set_fields(conn, GUILD, DAY, [_field("A", 1), _field("B", 1)])
    with pytest.raises(ValueError):
        set_fields(conn, GUILD, DAY, [_field("A"), _field("B")])


def test_failed_set_keeps_stored_rows(conn):
    set_fields(conn, GUILD, DAY, [_field("A", 1)])
    with pytest.raises(ValueError):
        set_fields(conn, GUILD, DAY, [_field("A"), _field("B")])
    assert [f["label"] for f in get_fields(conn, GUILD, DAY)] == ["A"]


def test_set_renumbers_and_replaces_only_that_day(conn):
    set_fields(conn, GUILD, "Construction Day", [_field("Keep", 1)])
    set_fields(conn, GUILD, DAY, [_field("A"), _field("B", 1), _field("C")])
    set_fields(conn, GUILD, DAY, [_field("B", 1), _field("C")])
    assert get_fields(conn, GUILD, DAY) == [
        {"position": 0, "label": "B", "hint": "days", "rank_by": 1},
        {"position": 1, "label": "C", "hint": "days", "rank_by": 0},
    ]
    assert [f["label"] for f in get_fields(conn, GUILD, "Construction Day")] == ["Keep"]


def test_empty_set_restores_default(conn):
    set_fields(conn, GUILD, DAY, [_field("A", 1)])
    set_fields(conn, GUILD, DAY, [])
    assert get_fields(conn, GUILD, DAY) == default_fields(DAY)


def test_preset_hints():
    assert FIELD_PRESETS[0] == "Construction speedups"
    assert len(FIELD_PRESETS) == 7
    assert [preset_hint(p) for p in FIELD_PRESETS] == ["days"] * 4 + ["count"] * 3


from cogs.minister_leaders import (  # noqa: E402
    CUSTOM_FIELD,
    FieldsPage,
    add_field,
    clean_label,
    remove_field,
    set_rank_by,
)

GUILD = 1


def test_add_field_appends_without_rank_by():
    fields = add_field([_field("A", 1)], "Gems", "count")
    assert [f["label"] for f in fields] == ["A", "Gems"]
    assert fields[1] == {"label": "Gems", "hint": "count", "rank_by": 0}


def test_add_field_refuses_duplicate_and_fifth():
    with pytest.raises(ValueError):
        add_field([_field("A", 1)], "a", "days")
    full = [_field(f"F{i}", 1 if i == 0 else 0) for i in range(4)]
    with pytest.raises(ValueError):
        add_field(full, "Extra", "")


def test_remove_rank_by_hands_it_to_first_remaining():
    fields = [_field("A", 1), _field("B"), _field("C")]
    left = remove_field(fields, "A")
    assert [(f["label"], f["rank_by"]) for f in left] == [("B", 1), ("C", 0)]


def test_remove_other_keeps_rank_by_and_last_gives_empty():
    fields = [_field("A", 1), _field("B")]
    assert [(f["label"], f["rank_by"]) for f in remove_field(fields, "B")] == [("A", 1)]
    assert remove_field([_field("A", 1)], "A") == []


def test_set_rank_by_moves_it():
    fields = set_rank_by([_field("A", 1), _field("B")], "B")
    assert [(f["label"], f["rank_by"]) for f in fields] == [("A", 0), ("B", 1)]


def test_clean_label_rules():
    assert clean_label("  Gems  ") == "Gems"
    with pytest.raises(ValueError):
        clean_label("   ")
    with pytest.raises(ValueError):
        clean_label("x" * 46)


@pytest.fixture
def cog(conn, monkeypatch):
    """The leaders cog, for a user who may use it."""
    async def check_leader(interaction):
        return True
    return SimpleNamespace(svs_conn=conn, check_leader=check_leader)


def _page(cog):
    return FieldsPage(cog, GUILD, DAY, back=None)


def _labels(conn):
    return [(field["label"], field["rank_by"]) for field in get_fields(conn, GUILD, DAY)]


def test_fields_page_marks_the_ranking_field(cog):
    text = v2_text(_page(cog))
    assert "Research speedups" in text and "ranks players" in text


def test_a_preset_and_an_own_field_are_added(cog, conn):
    preset = pick(_page(cog), "Add a field", "Fire Crystals")
    assert "Fire Crystals" in preset.text
    form = preset.pick("Add a field", CUSTOM_FIELD)
    assert "already" in form.submit("fire crystals", "").told[0]
    assert "Gems" in form.submit(" Gems ", "count").text
    assert _labels(conn) == [("Research speedups", 1), ("Fire Crystals", 0), ("Gems", 0)]


def test_a_picked_field_can_rank_players_or_be_removed(cog, conn):
    set_fields(conn, GUILD, DAY, [_field("A", 1), _field("B")])
    assert v2_button(_page(cog), "Remove").disabled
    ranked = pick(_page(cog), "Pick a field to change", "B").press("Rank Players by It")
    assert _labels(conn) == [("A", 0), ("B", 1)]
    ranked.pick("Pick a field to change", "A").press("Remove")
    assert _labels(conn) == [("B", 1)]


def test_nothing_can_be_added_at_three_fields(cog, conn):
    set_fields(conn, GUILD, DAY, [_field(f"F{i}", 1 if i == 0 else 0) for i in range(3)])
    assert v2_select(_page(cog), "All 3 fields are used").disabled
