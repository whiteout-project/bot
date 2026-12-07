import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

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
    FieldsView,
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


def _view(conn):
    async def build():
        return FieldsView(SimpleNamespace(svs_conn=conn), GUILD, DAY, back=None)
    return asyncio.run(build())


def test_fields_embed_explains_buttons_and_marks_rank_by(conn):
    view = _view(conn)
    description = view.build_embed().description
    assert "Research speedups" in description and "ranks players" in description
    assert [b.label for b in view.children] == ["Add Preset", "Add Custom", "Remove", "Rank By", "Back"]


def test_add_buttons_disabled_at_three_fields(conn):
    set_fields(conn, GUILD, DAY, [_field(f"F{i}", 1 if i == 0 else 0) for i in range(3)])
    assert [b.disabled for b in _view(conn).children[:2]] == [True, True]
