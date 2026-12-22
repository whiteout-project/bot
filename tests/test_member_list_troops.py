"""Member List shows each member's troop tiers from Player Sync, sorts and filters by them."""
import asyncio
import sqlite3
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

import cogs.alliance_members as am
import cogs.discord_link as discord_link
from cogs.alliance_api_sync import TROOP_COLUMNS
from v2_text import v2_text


@pytest.fixture
def users(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    monkeypatch.setattr(am, "alliance_options", lambda user_id, guild_id: [])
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


def _view():
    return am.ManageMembersView(SimpleNamespace(bot=None), 7, 10, 5, "North")


def _text(view):
    view._build()
    return v2_text(view)


def test_rows_show_troop_tiers_with_a_key(users):
    text = v2_text(_view())
    assert "Troops are Infantry / Lancer / Marksman tiers from Player Sync" in text
    assert "Power 1.5M · Troops T10/T10/T9" in text and "Troops T11/?/?" in text
    assert text.count("Troops T") == 2


def test_no_key_without_any_tiers(users):
    users.execute(f"UPDATE users SET {', '.join(f'{c} = NULL' for c in TROOP_COLUMNS)}")
    assert "Troops" not in v2_text(_view())


def test_troops_sort_puts_the_highest_tier_first(users):
    view = _view()
    view.sort = "troops"
    assert [m["nickname"] for m in view.listed()] == ["Bea", "Ann", "Cal"]


@pytest.mark.parametrize("value, names", [("10", ["Ann", "Bea"]), ("11", ["Bea"]), ("12", []), ("x", [])])
def test_filter_by_highest_troop_tier(users, value, names):
    view = _view()
    view.filters = {"tier": value}
    assert [m["nickname"] for m in view.listed()] == names


def test_filter_box_reads_t10_as_10(users):
    view = _view()

    async def edit_message(**kwargs):
        pass

    async def submit():
        modal = am.MemberFilterModal(view)
        for item in modal.inputs.values():
            item._value = ""
        modal.inputs["tier"]._value = " t10 "
        await modal.on_submit(SimpleNamespace(
            response=SimpleNamespace(edit_message=edit_message, is_done=lambda: False)))
    asyncio.run(submit())
    assert view.filters == {"tier": "10"} and "troops are T10 or better" in _text(view)


def test_a_full_page_of_busy_members_fits_the_message_limit(users, monkeypatch):
    users.executemany(f"INSERT INTO users (fid, nickname, furnace_lv, kid, alliance, power, discord_id, "
                      f"{', '.join(TROOP_COLUMNS)}) VALUES (?, ?, 30, 1234, '5', 123456789012, ?, 10, 10, 10)",
                      [(100000000 + i, f"ﺍﻟﻤﺤﺎﺭﺏ_الكبير_{i}", 123456789012345678) for i in range(30)])
    monkeypatch.setattr(am.minister_reminders, "stopped_member_fids", lambda fids: {int(f) for f in fids})
    monkeypatch.setattr(am.alliance_discipline, "active_counts", lambda alliance, fids: {int(f): 12 for f in fids})
    view = _view()
    view.picked = {m["fid"] for m in view.members}
    view.filters = {"name": "_"}
    text = _text(view)
    assert len(text) <= 4000 and text.count("active discipline notes") == view.PAGE_SIZE
