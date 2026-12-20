"""Member List shows each member's troop tiers from Player Sync, sorts and filters by them."""
import sqlite3
from contextlib import closing, contextmanager
from types import SimpleNamespace

import pytest

import cogs.alliance_member_operations as amo
import cogs.discord_link as discord_link
from cogs.alliance_api_sync import TROOP_COLUMNS
from cogs.pimp_my_bot import theme


@pytest.fixture
def users(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/settings.sqlite")) as settings:
        settings.execute("CREATE TABLE admin (id INTEGER PRIMARY KEY, is_initial INTEGER)")
    conn = sqlite3.connect(":memory:")
    conn.execute(f"""CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, furnace_lv INTEGER, kid INTEGER,
                     alliance TEXT, power INTEGER, discord_id INTEGER, {', '.join(f'{c} INTEGER' for c in TROOP_COLUMNS)})""")
    conn.executemany(f"INSERT INTO users (fid, nickname, furnace_lv, kid, alliance, power, {', '.join(TROOP_COLUMNS)}) "
                     "VALUES (?, ?, 30, 9, '5', ?, ?, ?, ?)",
                     [(1, "Ann", 1_500_000, 10, 10, 9), (2, "Bea", None, 11, None, None), (3, "Cal", None, None, None, None)])
    conn.commit()

    @contextmanager
    def shared():
        yield conn

    monkeypatch.setattr(discord_link, "users_db", shared)
    yield conn
    conn.close()


def _view(conn):
    rows = conn.execute("SELECT fid, nickname, furnace_lv, kid, discord_id FROM users ORDER BY fid").fetchall()
    return amo.MemberListView(rows, 5, "North", SimpleNamespace(level_mapping={}), 7)


def test_rows_show_troop_tiers_with_a_key(users):
    text = _view(users).build_embed().description
    assert f"{theme.trainingIcon} **Troops:** {amo.TROOPS_KEY}" in text
    assert "`PWR 1.5M` · `Troops T10/T10/T9`" in text and "`Troops T11/?/?`" in text
    assert text.count("Troops T") == 2


def test_no_key_without_any_tiers(users):
    users.execute(f"UPDATE users SET {', '.join(f'{c} = NULL' for c in TROOP_COLUMNS)}")
    assert "**Troops:**" not in _view(users).build_embed().description


def test_troops_sort_puts_the_highest_tier_first(users):
    view = _view(users)
    view.sort_idx = [label for label, *_ in view.SORTS].index("Troops ↓")
    assert [m["nickname"] for m in view._sorted_filtered()] == ["Bea", "Ann", "Cal"]


@pytest.mark.parametrize("value, names", [("10", ["Ann", "Bea"]), ("11", ["Bea"]), ("12", []), ("x", [])])
def test_filter_by_highest_troop_tier(users, value, names):
    view = _view(users)
    view.filter_tier = value
    assert [m["nickname"] for m in view._filtered()] == names and view._has_filter()


def test_filter_box_reads_t10_as_10(users):
    view = _view(users)
    modal = amo.MemberFilterModal(view)
    for item in (modal.name_input, modal.id_input, modal.state_input, modal.discord_input):
        item._value = ""
    modal.tier_input._value = " t10 "

    async def edit_message(**kwargs):
        pass
    import asyncio
    asyncio.run(modal.on_submit(SimpleNamespace(response=SimpleNamespace(edit_message=edit_message))))
    assert view.filter_tier == "10" and "troops≥`T10`" in view.build_embed().description


def test_export_offers_troop_tier_columns(users):
    import asyncio

    async def build():
        return amo.ExportColumnSelectView(5, "North", None)
    view = asyncio.run(build())
    assert view.selected_columns["troops"] is True
    assert any(item.custom_id == "toggle_troops" for item in view.children)


def _manage_view(conn):
    rows = conn.execute("SELECT fid, nickname, furnace_lv, kid, discord_id FROM users ORDER BY fid").fetchall()
    view = amo.ManageMembersView(rows, 5, "North", SimpleNamespace(level_mapping={}), 7)
    view.pending_selections = {row[0] for row in rows}
    return view


def test_manage_members_explains_its_buttons(users):
    text = _manage_view(users).build_embed().description
    assert text.startswith("**Actions**") and f"{theme.warnIcon} **Discipline**" in text


def test_a_full_page_of_busy_members_fits_the_embed_limit(users, monkeypatch):
    users.executemany(f"INSERT INTO users (fid, nickname, furnace_lv, kid, alliance, power, discord_id, "
                      f"{', '.join(TROOP_COLUMNS)}) VALUES (?, ?, 30, 1234, '5', 123456789012, ?, 10, 10, 10)",
                      [(100000000 + i, f"ﺍﻟﻤﺤﺎﺭﺏ_الكبير_{i}", 123456789012345678) for i in range(30)])
    monkeypatch.setattr(amo.minister_reminders, "stopped_member_fids", lambda fids: {int(f) for f in fids})
    monkeypatch.setattr(amo.alliance_discipline, "active_counts", lambda alliance, fids: {int(f): 12 for f in fids})
    view = _manage_view(users)
    view.filter_name = "_"
    text = view.build_embed().description
    assert len(text) <= amo.EMBED_DESCRIPTION_LIMIT and text.count("active discipline notes") == view.PAGE_SIZE
