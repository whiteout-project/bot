"""Manage Members import links Discord users from the member CSV.

Discord User ID is a column on the normal member file, like Name. One player
per row. The same Discord user may hold several player IDs. A blank cell
leaves the current link. A bad cell rejects that row. A link that changes
counts as a member update, and one that already matches counts as unchanged.
Export writes the same header back.
"""
import asyncio
import csv
import io
import os
import sqlite3
import uuid
from contextlib import closing
from types import SimpleNamespace

import pytest

import cogs.alliance_member_operations as amo
from cogs.permission_handler import PermissionManager


SNOW_A = "123456789012345678"
SNOW_B = "223456789012345678"
SNOW_C = "323456789012345678"

_SCHEMA = """CREATE TABLE users (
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
    discord_id_updated_at TEXT,
    infantry_tier INTEGER,
    lancer_tier INTEGER,
    marksman_tier INTEGER
)"""

_SIGNUP = """CREATE TABLE minister_players (
    fid INTEGER PRIMARY KEY,
    nickname TEXT,
    alliance_tag TEXT,
    discord_id INTEGER UNIQUE,
    updated_at TEXT,
    added_by_leader TEXT
)"""

_BULLETS = (
    "• Header row with an **`ID`** (or `FID`) column, or the bot's export file as-is.",
    "• Add **`Name`**, **`FC Level`**, **`State`**, **`Power`**, **`Combat Power`** or **`Discord User ID`** "
    "columns to set them. Members already in the alliance get updated, new ones "
    "are added already named.",
    "• Give several players the same **`Discord User ID`** to link them all to that person.",
    "• Levels take either form: `82` or `FC 10 - 2`. Power takes `134512345` or `134.5M`.",
    "• A plain list of IDs (one per line or comma-separated) works too.",
)
_CLOSING = (
    "Export this alliance, fill in the names in a spreadsheet, "
    "then import the file back to apply them all at once."
)


def _reset_admin_cache():
    PermissionManager._admin_cache = None
    PermissionManager._admin_cache_at = 0.0


def _add_member(conn, fid, nickname, discord_id=None, server_id=None, updated_at=None):
    conn.execute(
        """INSERT INTO users (
            fid, nickname, furnace_lv, kid, stove_lv_content, alliance,
            discord_id, discord_server_id, discord_id_updated_at
        ) VALUES (?, ?, 30, 9, 'keep', '5', ?, ?, ?)""",
        (fid, nickname, discord_id, server_id, updated_at),
    )
    conn.commit()


def _link(conn, fid):
    return conn.execute(
        "SELECT nickname, furnace_lv, discord_id, discord_server_id, discord_id_updated_at "
        "FROM users WHERE fid = ?",
        (fid,),
    ).fetchone()


def _signup(fid):
    if not os.path.isfile("db/svs.sqlite"):
        return None
    with closing(sqlite3.connect("db/svs.sqlite")) as conn:
        return conn.execute(
            "SELECT discord_id FROM minister_players WHERE fid = ?", (fid,)
        ).fetchone()


def _discord_error(fid, cell) -> str:
    return f"`{fid}` - `{cell}` isn't a Discord user ID (try `123456789012345678`)"


class _Listed:
    def __init__(self):
        self.kwargs = None

    async def edit(self, **kwargs):
        self.kwargs = kwargs


class _Queue:
    def __init__(self):
        self.calls = []
        self.runtime = {}

    def enqueue(self, **kwargs):
        self.calls.append(kwargs)
        return 7

    def attach_runtime_context(self, process_id, ctx):
        self.runtime[process_id] = ctx

    def get_runtime_context(self, process_id):
        return self.runtime.get(process_id, {})

    def get_position(self, process_id):
        return 1

    def get_queue_info(self):
        return {"queue_size": 0}

    def stop_requested(self):
        return False

    def should_preempt(self):
        return False


@pytest.fixture
def members(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    os.makedirs("log", exist_ok=True)
    real_connect = sqlite3.connect
    memory = f"file:memberdiscord-{uuid.uuid4().hex}?mode=memory&cache=shared"
    keeper = real_connect(memory, uri=True)
    keeper.execute(_SCHEMA)
    keeper.execute(
        """INSERT INTO users (
            fid, nickname, furnace_lv, kid, stove_lv_content, alliance,
            discord_id, discord_server_id, discord_id_updated_at
        ) VALUES (1, 'Ann', 30, 9, 'keep', '5', ?, 10, 'kept')""",
        (int(SNOW_A),),
    )
    keeper.commit()

    def connect(database, *args, **kwargs):
        if database == "db/users.sqlite":
            forwarded = dict(kwargs)
            forwarded["uri"] = True
            return real_connect(memory, *args, **forwarded)
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", connect)

    with closing(real_connect("db/alliance.sqlite")) as alliance:
        alliance.execute(
            "CREATE TABLE alliance_list ("
            "alliance_id INTEGER PRIMARY KEY, name TEXT, kid INTEGER, state_locked INTEGER)"
        )
        alliance.execute("INSERT INTO alliance_list VALUES (5, 'North', NULL, 0)")
        alliance.commit()
    with closing(real_connect("db/settings.sqlite")) as settings:
        settings.execute("CREATE TABLE admin (id INTEGER PRIMARY KEY, is_initial INTEGER)")
        settings.execute("INSERT INTO admin VALUES (7, 1)")
        settings.commit()
    with closing(real_connect("db/changes.sqlite")) as changes:
        changes.execute(
            "CREATE TABLE nickname_changes (fid, old_nickname, new_nickname, change_date)"
        )
        changes.execute(
            "CREATE TABLE furnace_changes (fid, old_furnace_lv, new_furnace_lv, change_date)"
        )
        changes.commit()
    _reset_admin_cache()

    queue = _Queue()
    cog = amo.AllianceMemberOperations.__new__(amo.AllianceMemberOperations)
    cog.bot = SimpleNamespace(
        get_cog=lambda name: queue if name == "ProcessQueue" else None,
        get_channel=lambda channel_id: None,
        get_user=lambda user_id: None,
    )
    cog.conn_alliance = connect("db/alliance.sqlite", timeout=30.0, check_same_thread=False)
    cog.c_alliance = cog.conn_alliance.cursor()
    cog.conn_users = connect("db/users.sqlite", timeout=30.0, check_same_thread=False)
    cog.c_users = cog.conn_users.cursor()
    cog.level_mapping = {}
    cog.log_directory = "log"
    cog.log_file = os.path.join("log", "alliance_memberlog.txt")
    cog.queue = queue

    rows = keeper.execute(
        "SELECT fid, nickname, furnace_lv, kid FROM users ORDER BY fid"
    ).fetchall()
    view = amo.ManageMembersView(rows, 5, "North", cog, 7)
    view.message = _Listed()
    yield view, keeper

    _reset_admin_cache()
    cog.conn_users.close()
    cog.conn_alliance.close()
    keeper.close()


def _interaction():
    state = {"edits": [], "followups": [], "messages": []}

    async def send_message(*args, **kwargs):
        state["messages"].append((args, kwargs))

    async def edit_original_response(**kwargs):
        state["edits"].append(kwargs)

    async def followup_send(*args, **kwargs):
        state["followups"].append((args, kwargs))

    async def original_response():
        async def edit(**kwargs):
            state["edits"].append(kwargs)
        return SimpleNamespace(edit=edit)

    interaction = SimpleNamespace(
        response=SimpleNamespace(send_message=send_message, is_done=lambda: True),
        edit_original_response=edit_original_response,
        followup=SimpleNamespace(send=followup_send),
        original_response=original_response,
        user=SimpleNamespace(id=7, name="admin"),
        guild=SimpleNamespace(id=10),
        guild_id=10,
        channel_id=42,
    )
    return interaction, state


def _result(state):
    parts = []
    for kwargs in state["edits"]:
        embed = kwargs.get("embed")
        if embed is not None:
            parts.append(f"{embed.title}\n{embed.description}")
    for args, kwargs in state["followups"]:
        embed = kwargs.get("embed")
        if embed is not None:
            parts.append(f"{embed.title}\n{embed.description}")
    return "\n".join(parts)


def _instructions(state) -> str:
    for args, kwargs in state["messages"]:
        embed = kwargs.get("embed")
        if embed is not None and "Import Members from CSV" in (embed.title or ""):
            return embed.description or ""
    return ""


async def _upload(view, text, filename="members.csv"):
    interaction, state = _interaction()

    class _Attachment:
        def __init__(self):
            self.filename = filename

        async def read(self):
            return text.encode()

    async def delete():
        return None

    message = SimpleNamespace(
        author=SimpleNamespace(id=view.author_id),
        channel=SimpleNamespace(id=42),
        attachments=[_Attachment()],
        delete=delete,
    )

    async def wait_for(event, check, timeout):
        assert check(message)
        return message

    view.cog.bot.wait_for = wait_for
    button = next(c for c in view.children if getattr(c, "label", None) == "Import")
    await button.callback(interaction)
    return state


def _finish_add(view):
    assert view.cog.queue.calls, "the new player was not queued"
    asyncio.run(view.cog.handle_member_add_process({
        "id": 7,
        "details": view.cog.queue.calls[0]["details"],
    }))


def _give_signup(fid, discord_id):
    with closing(sqlite3.connect("db/svs.sqlite")) as conn:
        conn.execute(_SIGNUP)
        conn.execute(
            "INSERT INTO minister_players (fid, discord_id) VALUES (?, ?)",
            (fid, int(discord_id)),
        )
        conn.commit()


@pytest.mark.parametrize("header", ["Discord User ID", "Discord ID", "discord_id", "DiScOrD iD"])
def test_discord_column_headers_match_in_any_capitalization(header):
    cells = amo._discord_cells(f"ID,Name,{header}\n1,Ann,{SNOW_A}\n2,,\n")
    assert cells == [("1", SNOW_A), ("2", "")]
    assert amo._discord_cells("ID,Name\n1,Ann\n") == []


@pytest.mark.parametrize("header", ["Discord User ID", "Discord ID", "discord_id"])
def test_two_rows_with_the_same_discord_user_id_link_both_players(members, header):
    view, keeper = members
    state = asyncio.run(_upload(
        view,
        f"ID,Name,FC Level,{header}\n1,Ann Linked,82,{SNOW_B}\n9,New Gov,30,{SNOW_B}\n",
    ))
    text = _result(state)
    assert "**Members updated:** `1`" in text
    assert "Discord links set" not in text
    assert "Discord links skipped" not in text
    _finish_add(view)

    ann = _link(keeper, 1)
    added = _link(keeper, 9)
    assert ann[:4] == ("Ann Linked", 82, int(SNOW_B), 10)
    assert ann[4] and ann[4] != "kept"
    assert added[:4] == ("New Gov", 30, int(SNOW_B), 10)
    assert added[4]
    assert keeper.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 2
    assert _signup(9) is None


def test_export_includes_the_discord_user_id_column(members):
    view, keeper = members
    _add_member(keeper, 2, "Bea")

    async def _export():
        column_view = amo.ExportColumnSelectView(5, "North", view.cog)
        assert column_view.selected_columns["discord_id"] is True
        captured = {}

        class _Response:
            async def edit_message(self, **kwargs):
                captured["next"] = kwargs

        await column_view.next_button(SimpleNamespace(response=_Response()))
        columns = captured["next"]["view"].selected_columns
        assert ("discord_id", "Discord User ID") in columns

        sent = {}

        class _ExportResponse:
            def is_done(self):
                return True

            async def edit_message(self, **kwargs):
                sent["processing"] = kwargs

        async def edit_original(**kwargs):
            sent["final"] = kwargs

        async def user_send(**kwargs):
            sent["dm"] = kwargs

        interaction = SimpleNamespace(
            response=_ExportResponse(),
            edit_original_response=edit_original,
            user=SimpleNamespace(send=user_send, id=7),
        )
        await view.cog.process_member_export(interaction, 5, "North", columns, "csv")
        return sent

    sent = asyncio.run(_export())
    exported = sent["dm"]["file"]
    exported.fp.seek(0)
    text = exported.fp.read().decode()
    rows = list(csv.reader(io.StringIO(text)))
    column = rows[0].index("Discord User ID")
    assert rows[0][-3:] == ["Infantry Tier", "Lancer Tier", "Marksman Tier"]
    by_fid = {row[0]: row[column] for row in rows[1:]}
    assert by_fid["1"] == SNOW_A
    assert by_fid["2"] == ""


def test_a_blank_discord_cell_alone_counts_as_unchanged(members):
    view, keeper = members
    before = _link(keeper, 1)
    state = asyncio.run(_upload(view, "ID,Name,Discord User ID\n1,,\n"))
    text = _result(state)
    assert "**Unchanged:** `1`" in text
    assert "**Members updated:** `0`" in text
    assert "Discord links" not in text
    assert _link(keeper, 1) == before


def test_a_blank_discord_cell_keeps_the_link_when_other_columns_change(members):
    view, keeper = members
    state = asyncio.run(_upload(
        view,
        "ID,Name,FC Level,Discord User ID\n1,Ann Renamed,82,\n",
    ))
    text = _result(state)
    assert "**Members updated:** `1`" in text
    assert "Discord links" not in text
    assert _link(keeper, 1) == ("Ann Renamed", 82, int(SNOW_A), 10, "kept")


def test_the_same_discord_user_already_stored_counts_as_unchanged(members):
    view, keeper = members
    before = _link(keeper, 1)
    state = asyncio.run(_upload(view, f"ID,Name,Discord User ID\n1,Ann,{SNOW_A}\n"))
    text = _result(state)
    assert "**Unchanged:** `1`" in text
    assert "**Members updated:** `0`" in text
    assert "Discord links" not in text
    assert _link(keeper, 1) == before


def test_setting_or_moving_a_discord_user_counts_as_one_member_update(members):
    view, keeper = members
    state = asyncio.run(_upload(view, f"ID,Discord User ID\n1,{SNOW_B}\n"))
    text = _result(state)
    assert "**Members updated:** `1`" in text
    assert "**Unchanged:**" not in text
    assert "Discord links set" not in text
    assert "Discord links skipped" not in text
    ann = _link(keeper, 1)
    assert ann[0] == "Ann"
    assert ann[2:] == (int(SNOW_B), 10, ann[4])
    assert ann[4] and ann[4] != "kept"


def test_a_bad_discord_cell_rejects_that_row_and_applies_the_valid_row(members):
    view, keeper = members
    keeper.execute("UPDATE users SET power = 111 WHERE fid = 1")
    keeper.commit()
    _add_member(keeper, 2, "Bea")
    state = asyncio.run(_upload(
        view,
        "ID,Name,Power,Discord User ID\n"
        "1,Ann Updated,999,not-a-user\n"
        f"9,New Gov,100,{SNOW_B[:8]}\n"
        f"2,Bea Updated,,{SNOW_B}\n",
    ))
    text = _result(state)
    assert "**Couldn't read 2 line(s):**" in text
    assert _discord_error("1", "not-a-user") in text
    assert _discord_error("9", SNOW_B[:8]) in text
    assert "**Members updated:** `1`" in text
    assert "Discord links set" not in text
    assert "Discord links skipped" not in text
    assert view.cog.queue.calls == []
    assert keeper.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 2

    assert keeper.execute(
        "SELECT nickname, power, discord_id, discord_id_updated_at FROM users WHERE fid = 1"
    ).fetchone() == ("Ann", 111, int(SNOW_A), "kept")
    bea = _link(keeper, 2)
    assert bea[:4] == ("Bea Updated", 30, int(SNOW_B), 10)
    assert bea[4]
    assert keeper.execute("SELECT 1 FROM users WHERE fid = 9").fetchone() is None


def test_moving_one_player_leaves_the_previous_users_other_players(members):
    view, keeper = members
    _add_member(keeper, 2, "Bea", discord_id=int(SNOW_A), server_id=8, updated_at="t-bea")
    state = asyncio.run(_upload(view, f"ID,Discord User ID\n1,{SNOW_B}\n"))
    text = _result(state)
    assert "**Members updated:** `1`" in text
    assert "Discord links set" not in text

    ann = _link(keeper, 1)
    assert ann[:4] == ("Ann", 30, int(SNOW_B), 10)
    assert ann[4] and ann[4] != "kept"
    assert _link(keeper, 2) == ("Bea", 30, int(SNOW_A), 8, "t-bea")


def test_a_discord_user_already_linked_to_another_governor_stays_linked(members):
    view, keeper = members
    _add_member(keeper, 2, "Bea", discord_id=int(SNOW_B), server_id=8, updated_at="t-bea")
    state = asyncio.run(_upload(view, f"ID,Discord User ID\n1,{SNOW_B}\n"))
    text = _result(state)
    assert "**Members updated:** `1`" in text
    assert "Discord links" not in text
    ann = _link(keeper, 1)
    assert ann[:4] == ("Ann", 30, int(SNOW_B), 10)
    assert ann[4] and ann[4] != "kept"
    assert _link(keeper, 2) == ("Bea", 30, int(SNOW_B), 8, "t-bea")


def test_a_member_csv_without_a_discord_column_leaves_links_alone(members):
    view, keeper = members
    before = keeper.execute(
        "SELECT discord_id, discord_server_id, discord_id_updated_at FROM users WHERE fid = 1"
    ).fetchone()
    state = asyncio.run(_upload(view, "ID,Name,FC Level\n1,Ann Updated,82\n9,New Gov,30\n"))
    instructions = _instructions(state)
    assert "within 2 minutes" in instructions
    for bullet in _BULLETS:
        assert bullet in instructions
    assert _CLOSING in instructions

    _finish_add(view)
    ann = keeper.execute(
        "SELECT nickname, furnace_lv, kid, stove_lv_content, alliance, "
        "discord_id, discord_server_id, discord_id_updated_at "
        "FROM users WHERE fid = 1"
    ).fetchone()
    added = keeper.execute(
        "SELECT nickname, furnace_lv, discord_id, discord_server_id, "
        "discord_id_updated_at, alliance FROM users WHERE fid = 9"
    ).fetchone()
    assert ann == ("Ann Updated", 82, 9, "keep", "5", *before)
    assert added == ("New Gov", 30, None, None, None, "5")
    assert keeper.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 2


def test_import_moves_only_the_governor_who_already_has_a_signup_link(members):
    view, keeper = members
    _give_signup(1, SNOW_A)
    _add_member(keeper, 2, "Bea", discord_id=int(SNOW_A), server_id=8, updated_at="t-bea")
    state = asyncio.run(_upload(view, f"ID,Discord User ID\n1,{SNOW_C}\n"))
    assert "**Members updated:** `1`" in _result(state)

    ann = _link(keeper, 1)
    assert ann[2] == int(SNOW_C)
    assert _signup(1) == (int(SNOW_C),)
    assert _link(keeper, 2) == ("Bea", 30, int(SNOW_A), 8, "t-bea")
    assert _signup(2) is None


def test_import_does_not_take_another_governors_signup_row(members):
    view, keeper = members
    _add_member(keeper, 2, "Bea", discord_id=int(SNOW_B), server_id=8, updated_at="t-bea")
    _give_signup(2, SNOW_B)
    state = asyncio.run(_upload(view, f"ID,Discord User ID\n1,{SNOW_B}\n"))
    assert "**Members updated:** `1`" in _result(state)

    assert _link(keeper, 1)[2] == int(SNOW_B)
    assert _signup(1) is None
    assert _signup(2) == (int(SNOW_B),)
    assert _link(keeper, 2) == ("Bea", 30, int(SNOW_B), 8, "t-bea")


@pytest.mark.parametrize("cell", ["1.23457E+17", "1,23457E+17", "123456789012345000"])
def test_an_id_rounded_by_a_spreadsheet_keeps_the_link_and_saves_the_row(members, cell):
    view, keeper = members
    state = asyncio.run(_upload(view, f'ID,Name,Discord User ID\n1,Ann Renamed,"{cell}"\n'))
    assert "**Members updated:** `1`" in _result(state)
    assert _link(keeper, 1)[:3] == ("Ann Renamed", 30, int(SNOW_A))
