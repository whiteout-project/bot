"""Discord links for one player.

One Discord user may hold several player IDs. A save writes that
governor's ``users.discord_id``, plus ``discord_server_id`` and
``discord_id_updated_at`` when the roster has those columns. Other
player IDs stay as they are.

When that governor already has a minister signup row, the save calls
``move_link`` so the signup row stores the same Discord user.
``minister_players.discord_id`` is unique, so only one signup row holds
the id and ``link_owner`` falls back to ``users.discord_id`` for the
others. Manage Members does not create a signup row. Edit Slots passes
``create_signup`` so Move Discord Link still creates one.
"""
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone

ALREADY = "already"
LINKED = "linked"
MOVED = "moved"
CONFLICT = "conflict"
CLEARED = "cleared"
MISSING = "missing"

_USER_LINK_COLUMNS = ("discord_id", "discord_server_id", "discord_id_updated_at")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def users_db():
    conn = sqlite3.connect("db/users.sqlite", timeout=30.0)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def signup_db():
    """The minister database, when this install has one."""
    path = os.path.join("db", "svs.sqlite")
    if not os.path.isfile(path):
        yield None
        return
    conn = sqlite3.connect(path, timeout=30.0)
    try:
        yield conn
    finally:
        conn.close()


def _link_columns(conn: sqlite3.Connection) -> list[str]:
    present = {row[1] for row in conn.execute("PRAGMA table_info(users)")}
    return [name for name in _USER_LINK_COLUMNS if name in present]


def _link_row(conn: sqlite3.Connection, fid: int):
    """The roster link columns for this player, or None when the row is absent.

    ``[0]`` is ``discord_id``. Older databases may only have that column.
    """
    columns = _link_columns(conn)
    if "discord_id" not in columns:
        found = conn.execute("SELECT 1 FROM users WHERE fid = ?", (int(fid),)).fetchone()
        return None if found is None else (None,)
    selected = ", ".join(columns)
    return conn.execute(
        f"SELECT {selected} FROM users WHERE fid = ?",
        (int(fid),),
    ).fetchone()


def _write_user_link(conn: sqlite3.Connection, fid: int, discord_id, server_id, *, clear: bool) -> None:
    columns = _link_columns(conn)
    if not columns:
        return
    now = _now()
    values = {
        "discord_id": None if clear else discord_id,
        "discord_server_id": None if clear else server_id,
        "discord_id_updated_at": now,
    }
    assignments = ", ".join(f"{name} = ?" for name in columns)
    conn.execute(
        f"UPDATE users SET {assignments} WHERE fid = ?",
        [values[name] for name in columns] + [int(fid)],
    )


def _player(conn: sqlite3.Connection, fid: int):
    if conn is None:
        return None
    try:
        from .minister_signup import get_player
        return get_player(conn, int(fid))
    except sqlite3.Error:
        return None


def _move_signup(conn: sqlite3.Connection, fid: int, discord_id: int, *, create: bool) -> None:
    if conn is None:
        return
    if not create and _player(conn, fid) is None:
        return
    from .minister_slots import move_link
    move_link(conn, int(fid), int(discord_id))


def _clear_signup(conn: sqlite3.Connection, fid: int) -> bool:
    player = _player(conn, fid)
    if not player or player.get("discord_id") is None:
        return False
    conn.execute(
        "UPDATE minister_players SET discord_id = NULL WHERE fid = ?",
        (int(fid),),
    )
    conn.commit()
    return True


def set_discord_user(conn: sqlite3.Connection, fid: int, discord_id: int, server_id,
                     *, replace: bool = True, svs_conn: sqlite3.Connection | None = None,
                     create_signup: bool = False) -> str:
    """Link this player to a Discord user.

    A pair already stored in both places reports already linked. A
    different Discord user replaces the link on this player when
    ``replace`` is set. With ``replace`` off, a governor already linked
    to someone else is left unchanged. Other player IDs are not touched.
    """
    fid = int(fid)
    wanted = int(discord_id)
    row = _link_row(conn, fid)
    signup_id = (_player(svs_conn, fid) or {}).get("discord_id")
    roster_id = row[0] if row is not None else None
    linked = {int(value) for value in (signup_id, roster_id) if value}
    if linked == {wanted} and (row is None or roster_id):
        return ALREADY
    if linked - {wanted} and not replace:
        return CONFLICT
    if row is None:
        if create_signup and svs_conn is not None:
            _move_signup(svs_conn, fid, wanted, create=True)
            return LINKED
        return MISSING
    _write_user_link(conn, fid, wanted, server_id, clear=False)
    conn.commit()
    result = MOVED if linked else LINKED
    _move_signup(svs_conn, fid, wanted, create=create_signup)
    return result


def clear_discord_user(conn: sqlite3.Connection, fid: int,
                       svs_conn: sqlite3.Connection | None = None) -> str:
    """Remove the Discord link from this player. Other player IDs stay."""
    fid = int(fid)
    row = _link_row(conn, fid)
    if row is None:
        return CLEARED if _clear_signup(svs_conn, fid) else MISSING
    cleared_signup = _clear_signup(svs_conn, fid)
    if row[0] is None and not cleared_signup:
        return CLEARED
    if row[0] is not None:
        _write_user_link(conn, fid, None, None, clear=True)
        conn.commit()
    return CLEARED
