"""Small database helpers that several cogs share."""
import sqlite3
from contextlib import closing


def add_missing_columns(conn: sqlite3.Connection | sqlite3.Cursor, table: str, columns: dict[str, str]) -> list[str]:
    """Adds the columns (name -> declaration) that a table from an older version lacks. Returns the added names.
    A table that doesn't exist is left alone."""
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    missing = [name for name in columns if existing and name not in existing]
    for name in missing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {columns[name]}")
    return missing


def alliance_name_of(alliance_id) -> str | None:
    """The alliance's name, or None when it no longer exists."""
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn:
        row = conn.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()
    return row[0] if row else None
