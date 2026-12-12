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

import cogs.alliance_member_operations as amo
import cogs.discord_link as discord_link
from cogs.minister_post import link_owner
from cogs.minister_signup import ensure_signup_schema, scope_minister_tables, get_player, upsert_player
from cogs.permission_handler import PermissionManager


def _reset_admin_cache():
    PermissionManager._admin_cache = None
    PermissionManager._admin_cache_at = 0.0


@pytest.fixture
def roster(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/settings.sqlite")) as settings:
        settings.execute("CREATE TABLE admin (id INTEGER PRIMARY KEY, is_initial INTEGER)")
    _reset_admin_cache()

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
    _reset_admin_cache()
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


def _grant(user_id):
    with closing(sqlite3.connect("db/settings.sqlite")) as settings:
        settings.execute(
            "INSERT OR REPLACE INTO admin (id, is_initial) VALUES (?, 1)",
            (user_id,),
        )
        settings.commit()
    _reset_admin_cache()


def _rows(conn):
    return conn.execute(
        "SELECT fid, nickname, furnace_lv, kid, discord_id "
        "FROM users WHERE alliance = ? ORDER BY fid",
        ("5",),
    ).fetchall()


def _full(conn, fid):
    return conn.execute("SELECT * FROM users WHERE fid = ?", (fid,)).fetchone()


class _Listed:
    def __init__(self):
        self.kwargs = None

    async def edit(self, **kwargs):
        self.kwargs = kwargs


def _view(conn, author_id=7, manage=True):
    cog = SimpleNamespace(level_mapping={}, bot=None)
    rows = _rows(conn)
    if manage:
        view = amo.ManageMembersView(rows, 5, "North", cog, author_id)
    else:
        view = amo.MemberListView(rows, 5, "North", cog, author_id)
    view.message = _Listed()
    return view


def _interaction(user_id=7, guild_id=10):
    state = {"messages": [], "edits": []}

    async def send_message(*args, **kwargs):
        state["messages"].append((args, kwargs))

    async def edit_message(**kwargs):
        state["edits"].append(kwargs)

    interaction = SimpleNamespace(
        response=SimpleNamespace(send_message=send_message, edit_message=edit_message),
        user=SimpleNamespace(id=user_id),
        guild=SimpleNamespace(id=guild_id),
        guild_id=guild_id,
    )
    return interaction, state


def _select(view, *fids):
    view.pending_selections = set(fids)
    view._build_components()


def _discord_button(view):
    return next(c for c in view.children if getattr(c, "custom_id", None) == "member_discord")


def _user_select(view):
    return next(c for c in view.children if isinstance(c, discord.ui.UserSelect))


def _sent_text(state):
    parts = []
    for args, kwargs in state["messages"]:
        if args:
            parts.append(str(args[0]))
        if kwargs.get("content"):
            parts.append(str(kwargs["content"]))
    for kwargs in state["edits"]:
        if kwargs.get("content"):
            parts.append(str(kwargs["content"]))
        embed = kwargs.get("embed")
        if embed is not None and getattr(embed, "description", None):
            parts.append(embed.description)
    return "\n".join(parts)


async def _open(view, fid, user_id=7):
    _select(view, fid)
    interaction, state = _interaction(user_id)
    await _discord_button(view).callback(interaction)
    return state


async def _pick(view, fid, discord_id, user_id=7):
    opened = await _open(view, fid, user_id)
    picker = opened["messages"][-1][1]["view"]
    select = _user_select(picker)
    select._values = [SimpleNamespace(id=discord_id)]
    interaction, state = _interaction(user_id)
    await select.callback(interaction)
    return picker, select, state


def _shown(view):
    embed = view.message.kwargs["embed"]
    return embed.description


def test_edit_modal_stays_at_five_fields(roster):
    view = _view(roster)
    modal = amo.MemberEditModal(view, 1, "Ann", 30, 5, kid=9, power=10, combat_power=10)
    assert len(list(modal.children)) == 5


def test_member_row_shows_the_linked_user(roster):
    text = _view(roster).build_embed().description
    assert text.count("<@100>") == 2
    assert "Ann" in text and "Bea" in text


def test_picker_is_prefilled_and_links_the_selected_governor(roster, svs, monkeypatch):
    _grant(7)
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    ann_signup = get_player(svs, 1)
    view = _view(roster)
    _select(view)
    assert _discord_button(view).disabled
    _select(view, 1, 2)
    assert _discord_button(view).disabled

    opened = asyncio.run(_open(view, 1))
    picker = opened["messages"][-1][1]["view"]
    select = _user_select(picker)
    assert select.default_values[0].id == 100
    assert any(getattr(child, "label", None) == "Remove Link" for child in picker.children)
    assert not any(isinstance(child, discord.ui.UserSelect) for child in view.children)

    ann_before = _full(roster, 1)
    bea_before = _full(roster, 2)
    asyncio.run(_pick(view, 3, 100))

    assert _full(roster, 1) == ann_before
    assert _full(roster, 2) == bea_before
    assert _full(roster, 3)[10:12] == (100, 10)
    assert _full(roster, 3)[12] not in (None, "t1")
    assert _full(roster, 3)[1] == "Cal"
    assert _full(roster, 3)[4] == "keep"
    assert get_player(svs, 3) is None
    assert get_player(svs, 1) == ann_signup
    assert _shown(view).count("<@100>") == 3


def test_filter_by_name(roster):
    view = _view(roster)
    modal = amo.MemberFilterModal(view)
    assert modal.name_input.default == ""
    modal.name_input._value = "bea"
    interaction, _state = _interaction()
    asyncio.run(modal.on_submit(interaction))

    assert view.filter_name == "bea"
    assert [m["fid"] for m in view._filtered()] == [2]
    assert "name~`bea`" in view.build_embed().description


def test_filter_by_discord_user_id(roster):
    view = _view(roster)
    view.filter_discord = "100"
    modal = amo.MemberFilterModal(view)
    labels = [child.label for child in modal.children]
    assert labels == [
        "Name contains", "ID contains", "State (exact match)", "Discord user ID",
        "Highest troop tier (at least)",
    ]
    assert modal.discord_input.default == "100"
    assert modal.id_input.label == "ID contains"
    assert modal.state_input.label == "State (exact match)"

    view.filter_discord = ""
    modal = amo.MemberFilterModal(view)
    modal.discord_input._value = "100"
    interaction, _state = _interaction()
    asyncio.run(modal.on_submit(interaction))

    assert [m["fid"] for m in view._filtered()] == [1, 2]
    assert "discord=`100`" in view.build_embed().description

    view.filter_discord = "10"
    assert view._filtered() == []

    interaction, _state = _interaction()
    asyncio.run(view._on_clear(interaction))
    assert view.filter_discord == ""
    assert view.filter_name == ""
    assert [m["fid"] for m in view._filtered()] == [1, 2, 3]


def test_saving_the_same_discord_user_reports_already_linked(roster, svs, monkeypatch):
    _grant(7)
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    before_signup = get_player(svs, 1)
    view = _view(roster)
    before = _full(roster, 1)
    _picker, _select, state = asyncio.run(_pick(view, 1, 100))

    assert "already linked" in _sent_text(state)
    assert _full(roster, 1) == before
    assert _full(roster, 2)[10:13] == (100, 10, "t1")
    assert get_player(svs, 1) == before_signup
    assert view.message.kwargs is None


def test_a_different_discord_user_moves_only_that_governor(roster, svs, monkeypatch):
    _grant(7)
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 1, discord_id=100)
    upsert_player(svs, 2)
    view = _view(roster)
    bea_before = _full(roster, 2)
    cal_before = _full(roster, 3)
    asyncio.run(_pick(view, 1, 200))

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
    shown = _shown(view)
    assert "<@200>" in shown
    assert shown.count("<@100>") == 1


def test_clear_removes_one_id_and_leaves_the_others(roster, svs, monkeypatch):
    _grant(7)
    _use_svs(monkeypatch, svs)
    upsert_player(svs, 2, discord_id=100)
    view = _view(roster)
    ann_before = _full(roster, 1)
    opened = asyncio.run(_open(view, 2))
    picker = opened["messages"][-1][1]["view"]
    clear = next(c for c in picker.children if getattr(c, "label", None) == "Remove Link")
    remove = next(
        c for c in view.children
        if str(getattr(c, "label", "") or "").startswith("Remove")
    )
    assert clear.label == "Remove Link"
    assert clear.emoji == remove.emoji
    assert clear.style == remove.style == discord.ButtonStyle.danger
    assert clear.disabled is False
    interaction, state = _interaction()
    asyncio.run(clear.callback(interaction))

    bea = _full(roster, 2)
    assert bea[10:12] == (None, None)
    assert bea[12] not in (None, "t1")
    assert bea[1] == "Bea" and bea[4] == "keep"
    assert _full(roster, 1) == ann_before
    assert get_player(svs, 2)["discord_id"] is None
    assert link_owner(svs, roster, 1) == 100
    assert link_owner(svs, roster, 2) is None
    assert _shown(view).count("<@100>") == 1
    assert "Removed" in _sent_text(state)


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


def test_someone_who_cannot_edit_members_does_not_get_the_picker(roster):
    read_only = _view(roster, manage=False)
    assert not any(isinstance(child, discord.ui.UserSelect) for child in read_only.children)
    assert all(getattr(child, "custom_id", None) != "member_discord" for child in read_only.children)

    view = _view(roster, author_id=5)
    _select(view, 1)
    assert _discord_button(view).disabled is False
    interaction, state = _interaction(user_id=5)
    asyncio.run(_discord_button(view).callback(interaction))

    text = _sent_text(state)
    assert "permission" in text
    assert "view" not in state["messages"][-1][1]
    assert not any(isinstance(child, discord.ui.UserSelect) for child in view.children)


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
