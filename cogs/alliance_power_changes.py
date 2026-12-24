"""Power / Combat Power change history: record, read, and format deltas."""
import logging
import os
import sqlite3
from contextlib import closing

from .pimp_my_bot import theme

logger = logging.getLogger(__name__)

_CHANGES_DB = "db/changes.sqlite"
_tables_ready: set[str] = set()

METRICS = ("power", "combat_power")  # table <metric>_changes with the columns old_<metric> and new_<metric>


def ensure_tables() -> None:
    """Create the history tables once per database file rather than on every read and write."""
    path = os.path.abspath(_CHANGES_DB)
    if path in _tables_ready:
        return
    with closing(sqlite3.connect(_CHANGES_DB, timeout=30.0)) as conn:
        for metric in METRICS:
            conn.execute(
                f"CREATE TABLE IF NOT EXISTS {metric}_changes ("
                f"id INTEGER PRIMARY KEY AUTOINCREMENT, "
                f"fid INTEGER NOT NULL, "
                f"old_{metric} INTEGER NOT NULL, "
                f"new_{metric} INTEGER NOT NULL, "
                f"change_date TEXT NOT NULL)"
            )
            conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{metric}_changes_fid ON {metric}_changes(fid)")
        conn.commit()
    _tables_ready.add(path)


def record_change(fid, metric, old_value, new_value, change_date) -> None:
    if old_value is None or new_value is None or int(new_value) in (0, int(old_value)):
        return
    try:
        ensure_tables()
        with closing(sqlite3.connect(_CHANGES_DB, timeout=30.0)) as conn:
            conn.execute(
                f"INSERT INTO {metric}_changes (fid, old_{metric}, new_{metric}, change_date) VALUES (?, ?, ?, ?)",
                (fid, int(old_value), int(new_value), change_date),
            )
            conn.commit()
    except Exception as e:
        logger.error(f"record_change failed for fid={fid} metric={metric}: {e}")
        print(f"record_change failed for fid={fid} metric={metric}: {e}")


def _deltas(fids, metric, condition="", *args) -> dict:
    """{fid: its most recent change} of the matching rows."""
    if not fids:
        return {}
    ensure_tables()
    placeholders = ",".join("?" for _ in fids)
    with closing(sqlite3.connect(_CHANGES_DB, timeout=30.0)) as conn:
        rows = conn.execute(
            f"SELECT fid, old_{metric}, new_{metric}, change_date FROM {metric}_changes "
            f"WHERE fid IN ({placeholders}) {condition} ORDER BY change_date ASC, id ASC", (*fids, *args)).fetchall()
    # Ascending, so the last one seen is the most recent.
    return {fid: {"old": old, "new": new, "pct": (new - old) / old * 100.0 if old else None, "change_date": date}
            for fid, old, new, date in rows}


def latest_deltas(fids, metric) -> dict:
    return _deltas(fids, metric)


def deltas_at(fids, metric, change_date) -> dict:
    return _deltas(fids, metric, "AND change_date = ?", change_date)


def format_delta(pct) -> str:
    if pct is None:
        return theme.newIcon
    if pct > 0:
        return f"{theme.upIcon} +{pct:.0f}%"
    if pct < 0:
        return f"{theme.downIcon} {pct:.0f}%"
    return f"{theme.forwardIcon} 0%"
