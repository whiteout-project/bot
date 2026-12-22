"""Manage Members can link, show, change, and clear a Discord user.

The picker is the same kind of user select Settings uses to add an admin.
One Discord user may hold several player IDs. A second claim does not take
a governor who is already linked to someone else. A minister signup row is
kept in agreement through move_link, and link_owner falls back to the roster
for the other player IDs.
"""
import asyncio
import sqlite3
from contextlib import closing, contextmanager
from types import SimpleNamespace

import discord
import pytest

import cogs.alliance_members as am
import cogs.discord_link as discord_link
from cogs.minister_post import link_owner
from cogs.minister_signup import ensure_signup_schema, scope_minister_tables, get_player, upsert_player
from v2_text import v2_text


@pytest.fixture
def roster(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    monkeypatch.setattr(am, "alliance_options", lambda user_id, guild_id: [])

    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE users (
        fid INTEGER PRIMARY KEY,
        nickname TEXT,
        furnace_lv INTEGER,
        kid INTEGER,
        stove_lv_content TEXT,
        alliance TEXT,
        power INTEGER,
        power_updated_at TEXT,
        combat_power INTEGER,
        combat_power_updated_at TEXT,
        discord_id INTEGER,
        discord_server_id INTEGER,
        discord_id_updated_at TEXT
    )""")
    conn.executemany(
        """INSERT INTO users (
            fid, nickname, furnace_lv, kid, stove_lv_content, alliance,
            discord_id, discord_server_id, discord_id_updated_at
        ) VALUES (?, ?, 30, 9, 'keep', '5', ?, ?, ?)""",
        [
            (1, "Ann", 100, 10, "t1"),
            (2, "Bea", 100, 10, "t1"),
            (3, "Cal", None, None, None),
        ],
    )
    conn.commit()

    @contextmanager
    def shared():
        yield conn

    monkeypatch.setattr(discord_link, "users_db", shared)
    yield conn
    conn.close()


@pytest.fixture
def svs():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE minister_players (
        fid INTEGER PRIMARY KEY, nickname TEXT, alliance_tag TEXT,
        discord_id INTEGER UNIQUE, updated_at TEXT, added_by_leader TEXT)""")
    yield conn
    conn.close()


def _use_svs(monkeypatch, svs):
    @contextmanager
    def open_svs():
        yield svs

    monkeypatch.setattr(discord_link, "signup_db", open_svs)


def _full(conn, fid):
    return conn.execute("SELECT * FROM users WHERE fid = ?", (fid,)).fetchone()


def _view():
    return am.ManageMembersView(SimpleNamespace(bot=None), 7, 10, 5, "North")


def _click(screen, item, *values, user_id=7):
    """Clicks something on a screen and returns the text of the screen that shows after it."""
    shown = []

    async def edit_message(**kwargs):
        shown.append(v2_text(kwargs["view"]))

    async def run():
        await item.callback(SimpleNamespace(
            response=SimpleNamespace(edit_message=edit_message, is_done=lambda: False),
            user=SimpleNamespace(id=user_id), guild_id=10, data={"values": [str(value) for value in values]}))
    asyncio.run(run())
    return shown[-1]


def _discord_screen(view, fid):
    member = next(m for m in am.load_members(5) if m["fid"] == fid)

    async def build():
        return am.MemberDiscordView(view, member)
    return asyncio.run(build())


def _picker(screen):
    return next(item for item in screen.walk_children() if isinstance(item, discord.ui.UserSelect))


def _button(screen, label):
    return next(item for item in screen.walk_children() if getattr(item, "label", None) == label)


def _pick(view, fid, discord_id):
    screen = _discord_screen(view, fid)
    return _click(screen, _picker(screen), discord_id)


def _list_text(view):
    view._build()
    return v2_text(view)


def test_member_row_shows_the_linked_user(roster):
    text = v2_text(_view())
    assert text.count("<@100>") == 2
    assert "Ann" in text and "Bea" in text


def test_picker_is_prefilled_and_links_the_selected_governor(roster, svs, monkeypatch):
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    ann_signup = get_player(svs, 1)
    view = _view()
    screen = _discord_screen(view, 1)
    assert _picker(screen).default_values[0].id == 100 and not _button(screen, "Remove Link").disabled
    assert _button(_discord_screen(view, 3), "Remove Link").disabled

    ann_before = _full(roster, 1)
    bea_before = _full(roster, 2)
    _pick(view, 3, 100)

    assert _full(roster, 1) == ann_before
    assert _full(roster, 2) == bea_before
    assert _full(roster, 3)[10:12] == (100, 10)
    assert _full(roster, 3)[12] not in (None, "t1")
    assert _full(roster, 3)[1] == "Cal"
    assert _full(roster, 3)[4] == "keep"
    assert get_player(svs, 3) is None
    assert get_player(svs, 1) == ann_signup
    assert _list_text(view).count("<@100>") == 3


@pytest.mark.parametrize("filters, fids, shown", [
    ({"name": "bea"}, [2], "name has `bea`"),
    ({"discord": "100"}, [1, 2], "Discord user is `100`"),
    ({"discord": "10"}, [], "Discord user is `10`"),
])
def test_filters(roster, filters, fids, shown):
    view = _view()
    view.filters = filters
    assert [m["fid"] for m in view.listed()] == fids and shown in _list_text(view)


def test_filter_form_is_prefilled(roster):
    view = _view()
    view.filters = {"discord": "100"}

    async def build():
        return am.MemberFilterModal(view)
    modal = asyncio.run(build())
    assert [child.label for child in modal.children] == [
        "Name contains", "ID contains", "State (exact match)", "Discord user ID", "Highest troop tier (at least)"]
    assert modal.inputs["discord"].default == "100" and modal.inputs["name"].default == ""


def test_saving_the_same_discord_user_reports_already_linked(roster, svs, monkeypatch):
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    before_signup = get_player(svs, 1)
    before = _full(roster, 1)
    assert "already linked" in _pick(_view(), 1, 100)
    assert _full(roster, 1) == before
    assert _full(roster, 2)[10:13] == (100, 10, "t1")
    assert get_player(svs, 1) == before_signup


def test_a_different_discord_user_moves_only_that_governor(roster, svs, monkeypatch):
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    upsert_player(svs, 2)
    view = _view()
    bea_before = _full(roster, 2)
    cal_before = _full(roster, 3)
    _pick(view, 1, 200)

    ann = _full(roster, 1)
    assert ann[10:12] == (200, 10)
    assert ann[12] not in (None, "t1")
    assert ann[1] == "Ann" and ann[4] == "keep"
    assert _full(roster, 2) == bea_before
    assert _full(roster, 3) == cal_before
    assert get_player(svs, 1)["discord_id"] == 200
    assert get_player(svs, 2)["discord_id"] is None
    assert link_owner(svs, roster, 1) == 200
    assert link_owner(svs, roster, 2) == 100
    shown = _list_text(view)
    assert "<@200>" in shown
    assert shown.count("<@100>") == 1


def test_clear_removes_one_id_and_leaves_the_others(roster, svs, monkeypatch):
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 2, discord_id=100)
    view = _view()
    ann_before = _full(roster, 1)
    screen = _discord_screen(view, 2)
    text = _click(screen, _button(screen, "Remove Link"))

    bea = _full(roster, 2)
    assert bea[10:12] == (None, None)
    assert bea[12] not in (None, "t1")
    assert bea[1] == "Bea" and bea[4] == "keep"
    assert _full(roster, 1) == ann_before
    assert get_player(svs, 2)["discord_id"] is None
    assert link_owner(svs, roster, 1) == 100
    assert link_owner(svs, roster, 2) is None
    assert _list_text(view).count("<@100>") == 1
    assert "Link removed" in text and "Not linked" in text


def test_conflict_leaves_the_row_unchanged(roster, svs):
    upsert_player(svs, 1, discord_id=100)
    before = roster.execute("SELECT * FROM users ORDER BY fid").fetchall()
    before_signup = get_player(svs, 1)
    assert discord_link.set_discord_user(
        roster, 1, 200, 99, replace=False, svs_conn=svs,
    ) == discord_link.CONFLICT
    assert roster.execute("SELECT * FROM users ORDER BY fid").fetchall() == before
    assert get_player(svs, 1) == before_signup


def test_second_signup_keeps_the_other_governor_on_the_roster(roster, svs):
    upsert_player(svs, 1, discord_id=100)
    upsert_player(svs, 2)
    assert discord_link.set_discord_user(roster, 2, 100, 10, replace=True, svs_conn=svs) == discord_link.ALREADY
    assert get_player(svs, 1)["discord_id"] == 100
    assert get_player(svs, 2)["discord_id"] is None
    assert link_owner(svs, roster, 1) == 100
    assert link_owner(svs, roster, 2) == 100

    roster.execute("UPDATE users SET discord_id = NULL WHERE fid = 2")
    roster.commit()
    assert discord_link.set_discord_user(roster, 2, 100, 10, replace=True, svs_conn=svs) == discord_link.LINKED
    assert _full(roster, 1)[10] == 100
    assert _full(roster, 2)[10] == 100
    assert get_player(svs, 1)["discord_id"] is None
    assert get_player(svs, 2)["discord_id"] == 100
    assert link_owner(svs, roster, 1) == 100
    assert link_owner(svs, roster, 2) == 100


def test_edit_slots_writer_creates_a_missing_signup_row(roster, svs):
    assert get_player(svs, 3) is None
    assert discord_link.set_discord_user(
        roster, 3, 100, 10, svs_conn=svs, create_signup=True,
    ) == discord_link.LINKED
    assert _full(roster, 3)[10:12] == (100, 10)
    assert get_player(svs, 3)["discord_id"] == 100


def test_a_signup_row_that_disagrees_with_the_roster_is_corrected():
    with closing(sqlite3.connect(":memory:")) as users, closing(sqlite3.connect(":memory:")) as svs:
        users.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, discord_id INTEGER)")
        users.execute("INSERT INTO users VALUES (1, 100)")
        scope_minister_tables(svs)
        ensure_signup_schema(svs)
        upsert_player(svs, 1, discord_id=200)
        assert discord_link.set_discord_user(users, 1, 100, None, svs_conn=svs) == discord_link.MOVED
        assert link_owner(svs, users, 1) == 100
        assert discord_link.set_discord_user(users, 1, 100, None, svs_conn=svs) == discord_link.ALREADY
