import asyncio
import json
import logging
import re
import sqlite3
from datetime import date, datetime, time, timedelta, timezone
from typing import NamedTuple

from discord.utils import escape_markdown

from .alliance_member_edit import is_placeholder_name
from .minister_reminders import LINE_OFF
from .notification_event_types import calculate_next_occurrence

logger = logging.getLogger('bot')

SIGNUP_MODE_LABELS = {"off": "Off", "fcfs": "First come, first served", "apply": "Apply"}
LIST_SHOW_ALLIANCE = "list_show_alliance"
LIST_CODE_ALLIANCE = "list_code_alliance"
LIST_CODE_NAME = "list_code_name"


class ListStyle(NamedTuple):
    show_alliance: bool
    code_alliance: bool
    code_name: bool


DEFAULT_LIST_STYLE = ListStyle(True, False, False)

DAYS = ("Construction Day", "Research Day", "Troops Training Day")
DAY_CHANNEL_CONTEXTS = tuple(f"{day} channel" for day in DAYS)
MAX_ID_DIGITS = 18
SQL_VARIABLE_LIMIT = 900  # stays under SQLite's 999 bound parameters on older builds
CYCLE_LOCK = asyncio.Lock()

SIGNUP_TABLES = """
CREATE TABLE IF NOT EXISTS minister_settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS minister_players (
    fid INTEGER PRIMARY KEY, nickname TEXT, alliance_tag TEXT,
    discord_id INTEGER UNIQUE, updated_at TEXT, added_by_leader TEXT);
CREATE TABLE IF NOT EXISTS minister_applications (
    fid INTEGER, appointment_type TEXT, window_from INTEGER, window_until INTEGER,
    field_values TEXT, submitted_at TEXT, source TEXT, draft_time TEXT,
    locked INTEGER DEFAULT 0, flagged_time TEXT, PRIMARY KEY (fid, appointment_type));
CREATE TABLE IF NOT EXISTS minister_fields (
    appointment_type TEXT, position INTEGER, label TEXT, hint TEXT,
    rank_by INTEGER DEFAULT 0, PRIMARY KEY (appointment_type, position));
CREATE TABLE IF NOT EXISTS minister_sheet_problems (
    row_key TEXT PRIMARY KEY, reason TEXT, raw TEXT, seen_at TEXT);
CREATE TABLE IF NOT EXISTS minister_sheet_imports (row_key TEXT PRIMARY KEY, imported_at TEXT);
"""

ADDED_COLUMNS = (
    ("appointments", "alliance_tag"),
    ("appointments", "source"),
    ("minister_archive_appointments", "alliance_tag"),
    ("minister_players", "added_by_leader"),
    ("minister_applications", "flagged_time"),
)


def _table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    return [row[1] for row in conn.execute(f"PRAGMA table_info({table})")]


def _add_missing_columns(conn: sqlite3.Connection) -> None:
    for table, column in ADDED_COLUMNS:
        columns = _table_columns(conn, table)
        if columns and column not in columns:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} TEXT")


def _has_day_channel(conn: sqlite3.Connection) -> bool:
    if not _table_columns(conn, "reference"):
        return False
    marks = ",".join("?" * len(DAY_CHANNEL_CONTEXTS))
    row = conn.execute(
        f"SELECT 1 FROM reference WHERE context IN ({marks}) LIMIT 1", DAY_CHANNEL_CONTEXTS
    ).fetchone()
    return row is not None


def _apply_existing_install_defaults(conn: sqlite3.Connection) -> None:
    if get_setting(conn, "mode") is None and _has_day_channel(conn):
        set_setting(conn, "mode", "off")
        set_setting(conn, "archive_mode", "manual")


def _build_signup_schema(conn: sqlite3.Connection) -> None:
    for statement in SIGNUP_TABLES.split(";"):
        if statement.strip():
            conn.execute(statement)
    _add_missing_columns(conn)
    _apply_existing_install_defaults(conn)
    if get_setting(conn, "cycle_started_at") is None:
        set_setting(conn, "cycle_started_at", datetime.now(timezone.utc).isoformat())
    conn.commit()


def ensure_signup_schema(conn: sqlite3.Connection) -> None:
    # An open write would keep svs.sqlite locked for every other minister cog.
    try:
        _build_signup_schema(conn)
    except sqlite3.Error:
        conn.rollback()
        raise


def get_setting(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM minister_settings WHERE key = ?", (key,)).fetchone()
    return default if row is None else row[0]


def list_style(conn: sqlite3.Connection) -> ListStyle:
    # A missing key is the default. This read does not insert a row.
    return ListStyle(
        get_setting(conn, LIST_SHOW_ALLIANCE) != "0",
        get_setting(conn, LIST_CODE_ALLIANCE) == "1",
        get_setting(conn, LIST_CODE_NAME) == "1",
    )


def _put_setting(conn: sqlite3.Connection, key: str, value: str | None) -> None:
    if value is None:
        conn.execute("DELETE FROM minister_settings WHERE key = ?", (key,))
    else:
        conn.execute("INSERT OR REPLACE INTO minister_settings (key, value) VALUES (?, ?)", (key, value))


def set_setting(conn: sqlite3.Connection, key: str, value: str | None) -> None:
    _put_setting(conn, key, value)
    conn.commit()


def get_reference(conn: sqlite3.Connection, context: str) -> int | None:
    row = conn.execute("SELECT context_id FROM reference WHERE context = ?", (context,)).fetchone()
    return None if row is None or row[0] is None else int(row[0])


def set_reference(conn: sqlite3.Connection, context: str, value: int | None) -> None:
    conn.execute("REPLACE INTO reference (context, context_id) VALUES (?, ?)", (context, value))
    conn.commit()


def apply_new_setup_defaults(conn: sqlite3.Connection) -> None:
    if get_setting(conn, "mode") is None:
        set_setting(conn, "mode", "fcfs")
    if get_setting(conn, "archive_mode") is None:
        set_setting(conn, "archive_mode", "automatic")


def get_player(conn: sqlite3.Connection, fid: int) -> dict | None:
    cursor = conn.execute(
        "SELECT fid, nickname, alliance_tag, discord_id, updated_at FROM minister_players WHERE fid = ?",
        (fid,),
    )
    row = cursor.fetchone()
    return None if row is None else dict(zip((c[0] for c in cursor.description), row))


def upsert_player(
    conn: sqlite3.Connection,
    fid: int,
    nickname: str | None = None,
    alliance_tag: str | None = None,
    discord_id: int | None = None,
    added_by_leader: bool = False,
) -> None:
    conn.execute("INSERT OR IGNORE INTO minister_players (fid) VALUES (?)", (fid,))
    conn.execute(
        """UPDATE minister_players SET
               nickname = COALESCE(?, nickname),
               alliance_tag = COALESCE(?, alliance_tag),
               discord_id = COALESCE(?, discord_id),
               added_by_leader = COALESCE(?, added_by_leader),
               updated_at = datetime('now')
           WHERE fid = ?""",
        (nickname, alliance_tag, discord_id, "1" if added_by_leader else None, fid),
    )
    conn.commit()


def may_sign_up(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int) -> bool:
    if users_conn.execute("SELECT 1 FROM users WHERE fid = ?", (fid,)).fetchone():
        return True
    row = conn.execute("SELECT added_by_leader FROM minister_players WHERE fid = ?", (fid,)).fetchone()
    return bool(row and row[0])


def set_player_tag(conn: sqlite3.Connection, fid: int, tag: str) -> list[str]:
    days = [row[0] for row in conn.execute(
        "SELECT appointment_type FROM appointments WHERE fid = ? AND alliance_tag IS NOT ?", (fid, tag))]
    conn.execute("UPDATE appointments SET alliance_tag = ? WHERE fid = ?", (tag, fid))
    upsert_player(conn, fid, alliance_tag=tag)
    return days


def _real_name(fid: int, *names: str | None) -> str | None:
    return next((name for name in names if name and not is_placeholder_name(name, fid)), None)


def player_name(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int) -> str | None:
    row = users_conn.execute("SELECT nickname FROM users WHERE fid = ?", (fid,)).fetchone()
    return _real_name(fid, row[0] if row else None, (get_player(conn, fid) or {}).get("nickname"))


def _rows_by_ids(conn: sqlite3.Connection, query: str, ids) -> list[tuple]:
    ids, rows = list(dict.fromkeys(ids)), []
    for start in range(0, len(ids), SQL_VARIABLE_LIMIT):
        chunk = ids[start:start + SQL_VARIABLE_LIMIT]
        rows += conn.execute(query.format(marks=",".join("?" * len(chunk))), chunk).fetchall()
    return rows


def known_players(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fids
                  ) -> dict[int, tuple[str | None, str | None]]:
    stored = {fid: (nickname, tag) for fid, nickname, tag in _rows_by_ids(
        conn, "SELECT fid, nickname, alliance_tag FROM minister_players WHERE fid IN ({marks})", fids)}
    members: dict[int, str | None] = {}
    for fid, nickname in _rows_by_ids(users_conn, "SELECT fid, nickname FROM users WHERE fid IN ({marks})", fids):
        members.setdefault(fid, nickname)
    players = {}
    for fid in fids:
        nickname, tag = stored.get(fid, (None, None))
        players[fid] = (_real_name(fid, members.get(fid), nickname), tag)
    return players


def alliance_names(alliance_conn: sqlite3.Connection, alliance_ids) -> dict[int, str]:
    rows = _rows_by_ids(alliance_conn, "SELECT alliance_id, name FROM alliance_list WHERE alliance_id IN ({marks})",
                        [alliance_id for alliance_id in alliance_ids if alliance_id])
    return {alliance_id: name for alliance_id, name in rows if name}


def player_tag(conn: sqlite3.Connection, fid: int) -> str | None:
    return (get_player(conn, fid) or {}).get("alliance_tag")


def slot_label(alliance_name: str | None, tag: str | None) -> str:
    label = tag or alliance_name
    return f"[{label}]" if label else ""


def player_label(tag: str | None, name: str) -> str:
    prefix = f"[{escape_markdown(tag)}] " if tag else ""
    return f"{prefix}{LTR_OPEN}{escape_markdown(cut_name(name))}{LTR_CLOSE}"


def parse_player_id(text: str) -> int | None:
    text = text.strip()
    return int(text) if text.isascii() and text.isdigit() and len(text) <= MAX_ID_DIGITS else None


def alliance_name(alliance_conn: sqlite3.Connection, alliance_id) -> str | None:
    if not alliance_id:
        return None
    row = alliance_conn.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()
    return row[0] if row and row[0] else None


def member_alliance(users_conn: sqlite3.Connection, fid: int) -> int:
    row = users_conn.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()
    try:
        return int(row[0]) if row and row[0] else 0
    except ValueError:
        return 0


def booking_text(conn: sqlite3.Connection, alliance_conn: sqlite3.Connection, fid: int, alliance_id,
                 alliance_tag: str | None = None) -> str | None:
    return (alliance_tag or player_tag(conn, fid)) or alliance_name(alliance_conn, alliance_id) or None


def booking_label(conn: sqlite3.Connection, alliance_conn: sqlite3.Connection, fid: int, alliance_id,
                  alliance_tag: str | None = None) -> str:
    text = booking_text(conn, alliance_conn, fid, alliance_id, alliance_tag)
    return f"[{text}]" if text else ""


def log_player(conn: sqlite3.Connection, users_conn: sqlite3.Connection, alliance_conn: sqlite3.Connection, fid: int,
               alliance_tag: str | None = None) -> str:
    name = escape_markdown(player_name(conn, users_conn, fid) or "Unknown")
    label = booking_label(conn, alliance_conn, fid, member_alliance(users_conn, fid), alliance_tag)
    return f"{label} {name} ({fid})".strip()


def player_for_discord(conn: sqlite3.Connection, discord_id: int) -> int | None:
    row = conn.execute("SELECT fid FROM minister_players WHERE discord_id = ?", (discord_id,)).fetchone()
    return None if row is None else row[0]


PREP_DAY_NUMBERS = range(1, 6)
BATTLE_DAY_NUMBER = 6
EVENT_KEY = "SvS"
SLOT_MODE_NAMES = {0: "Standard", 1: "Offset"}
EVENT_NAME = "SvS"
ARCHIVE_PREFIX = EVENT_NAME
BATTLE_START = time(12)

TAG_PATTERN = re.compile(r"[A-Za-z0-9]{3}")
AMOUNT_PATTERN = re.compile(r"(\d+(?:\.\d+)?)([km]?)")
THOUSANDS_COMMA = re.compile(r",(?=\d{3}(?!\d))")
AMOUNT_MULTIPLIERS = {"": 1, "k": 1_000, "m": 1_000_000}
HOURS_PER_BLOCK = 6
LTR_OPEN, LTR_CLOSE = "\u202a", "\u202c"


def normalise_tag(text: str) -> str | None:
    tag = re.sub(r"[\[\]()\s]", "", text)
    return tag if TAG_PATTERN.fullmatch(tag) else None


def parse_amount(text: str) -> float | None:
    cleaned = THOUSANDS_COMMA.sub("", text.strip().lower()).replace(",", ".")
    match = AMOUNT_PATTERN.fullmatch(cleaned)
    if match is None:
        return None
    return round(float(match.group(1)) * AMOUNT_MULTIPLIERS[match.group(2)], 1)


def amount_text(value: float) -> str:
    return f"{value:,.1f}".removesuffix(".0")


def day_number_key(appointment_type: str) -> str:
    return f"{appointment_type} number"


def day_number(conn: sqlite3.Connection, appointment_type: str) -> int | None:
    value = get_setting(conn, day_number_key(appointment_type)) or ""
    return int(value) if value in map(str, PREP_DAY_NUMBERS) else None


def set_day_number(conn: sqlite3.Connection, appointment_type: str, number: int | None) -> None:
    set_setting(conn, day_number_key(appointment_type), str(number) if number else None)


def prep_date(battle_saturday: date, number: int) -> date:
    return battle_saturday + timedelta(days=number - BATTLE_DAY_NUMBER)


def day_date(conn: sqlite3.Connection, appointment_type: str, battle_saturday: date | None) -> date | None:
    number = day_number(conn, appointment_type)
    return prep_date(battle_saturday, number) if battle_saturday and number else None


def date_text(day: date) -> str:
    return f"{day:%a} {day.day} {day:%b}"


def cycle_archive_name(day: date) -> str:
    return f"{ARCHIVE_PREFIX} {day:%Y-%m-%d}"


def next_battle_saturday(guild_id: int | None, now: datetime) -> date | None:
    occurrence = calculate_next_occurrence(EVENT_KEY, from_date=now, guild_id=guild_id)
    return None if occurrence is None else occurrence.date()


def day_closes_at(conn: sqlite3.Connection, appointment_type: str, battle_saturday: date | None) -> datetime | None:
    day = day_date(conn, appointment_type, battle_saturday)
    if day is None:
        return None
    day_start = datetime.combine(day, time(0), tzinfo=timezone.utc)
    return day_start - timedelta(hours=float(get_setting(conn, "close_offset_hours") or 0))


def closed_days(conn: sqlite3.Connection) -> list[str]:
    raw = get_setting(conn, "closed_days") or "[]"
    try:
        days = json.loads(raw)
    except ValueError:
        days = None
    if not isinstance(days, list):
        logger.warning(f"Minister sign-ups: ignoring unreadable closed_days setting {raw!r}")
        return []
    return days


def _aware(now: datetime) -> datetime:
    return now if now.tzinfo else now.replace(tzinfo=timezone.utc)


def closed_by_time(conn: sqlite3.Connection, appointment_type: str, now: datetime, battle_saturday: date | None
                   ) -> bool:
    if battle_saturday is None:
        return False
    closes_at = day_closes_at(conn, appointment_type, battle_saturday)
    return battle_started(battle_saturday, now) if closes_at is None else _aware(now) >= closes_at


def is_day_closed(conn: sqlite3.Connection, appointment_type: str, now: datetime, battle_saturday: date | None) -> bool:
    return appointment_type in closed_days(conn) or closed_by_time(conn, appointment_type, now, battle_saturday)


def _stored_date(conn: sqlite3.Connection, key: str) -> date | None:
    value = get_setting(conn, key)
    try:
        return date.fromisoformat(value) if value else None
    except ValueError:
        logger.warning(f"Minister sign-ups: ignoring unreadable {key} setting {value!r}")
        return None


def battle_started(saturday: date, now: datetime) -> bool:
    return _aware(now) >= datetime.combine(saturday, BATTLE_START, tzinfo=timezone.utc)


def following_cycle(saturday: date, now: datetime, calendar) -> date | None:
    return calendar(max(_aware(now), datetime.combine(saturday + timedelta(days=1), time(0), tzinfo=timezone.utc)))


def has_cycle_data(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT EXISTS (SELECT 1 FROM appointments) OR EXISTS (SELECT 1 FROM minister_applications)")
    return bool(row.fetchone()[0])


def current_cycle(conn: sqlite3.Connection, now: datetime, calendar) -> date | None:
    stored = _stored_date(conn, "cycle_saturday")
    if stored is not None and battle_started(stored, now) and has_cycle_data(conn):
        return stored
    found = calendar(_aware(now))
    archived = _stored_date(conn, "last_archived_saturday")
    if found is None or found == stored or (archived is not None and found <= archived):
        return stored
    if stored is not None and battle_started(stored, now):
        start_cycle_state(conn, found, now)
    else:
        set_setting(conn, "cycle_saturday", found.isoformat())
    return found


def _put_cycle_state(conn: sqlite3.Connection, saturday: date | None, now: datetime) -> None:
    _put_setting(conn, "cycle_saturday", saturday.isoformat() if saturday else None)
    _put_setting(conn, "cycle_started_at", _aware(now).isoformat())
    _put_setting(conn, "closed_days", None)
    for day in DAYS:
        _put_setting(conn, day_number_key(day), None)


def start_cycle_state(conn: sqlite3.Connection, saturday: date | None, now: datetime) -> None:
    _put_cycle_state(conn, saturday, now)
    conn.commit()


def _link_change_history(conn: sqlite3.Connection, archive_id: int, created_at: str) -> None:
    previous = conn.execute(
        "SELECT created_at FROM minister_archives WHERE archive_id < ? ORDER BY archive_id DESC LIMIT 1",
        (archive_id,)).fetchone()
    conn.execute(
        """UPDATE minister_change_history SET archive_id = ?
           WHERE archive_id IS NULL AND (? IS NULL OR timestamp > ?) AND timestamp <= ?""",
        (archive_id, previous and previous[0], previous and previous[0], created_at))


def write_archive(conn: sqlite3.Connection, users_conn: sqlite3.Connection, name: str, actor_id: int,
                  actor_name: str) -> int:
    appointments = conn.execute("SELECT fid, appointment_type, time, alliance, alliance_tag FROM appointments").fetchall()
    created_at = datetime.now().isoformat()
    archive_id = conn.execute(
        "INSERT INTO minister_archives (archive_name, created_at, created_by_id, created_by_name) VALUES (?, ?, ?, ?)",
        (name, created_at, actor_id, actor_name)).lastrowid
    conn.executemany(
        """INSERT INTO minister_archive_appointments
           (archive_id, fid, appointment_type, time, alliance, nickname, alliance_tag)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        [(archive_id, fid, appointment_type, time, alliance or 0,
          player_name(conn, users_conn, fid) or f"ID: {fid}", alliance_tag or player_tag(conn, fid))
         for fid, appointment_type, time, alliance, alliance_tag in appointments])
    _link_change_history(conn, archive_id, created_at)
    return archive_id


def _clear_cycle_rows(conn: sqlite3.Connection) -> int:
    cleared = conn.execute("DELETE FROM appointments").rowcount
    conn.execute("DELETE FROM minister_applications")
    conn.execute("DELETE FROM minister_sheet_problems")
    return cleared


def new_cycle(conn: sqlite3.Connection, users_conn: sqlite3.Connection, finished: date | None,
              upcoming: date | None, now: datetime, archive_as: tuple[str, int, str] | None = None
              ) -> tuple[int | None, int]:
    # One transaction, so a failed step leaves the old cycle as it was and the next try starts over.
    with conn:
        archive_id = write_archive(conn, users_conn, *archive_as) if archive_as else None
        cleared = _clear_cycle_rows(conn)
        if finished is not None:
            _put_setting(conn, "last_archived_saturday", finished.isoformat())
        _put_cycle_state(conn, upcoming, now)
    return archive_id, cleared


def archive_due(conn: sqlite3.Connection, now: datetime, guild_id) -> date | None:
    saturday = current_cycle(conn, now, lambda when: next_battle_saturday(guild_id, when))
    if saturday is None:
        return None
    if _aware(now) < datetime.combine(saturday + timedelta(days=1), time(0), tzinfo=timezone.utc):
        return None
    archived = _stored_date(conn, "last_archived_saturday")
    return saturday if archived is None or archived < saturday else None


def cut_name(name: str, limit: int = 16) -> str:
    return name if len(name) <= limit else name[:limit] + "…"


def block_of(time: str) -> int:
    return int(time[:2]) // HOURS_PER_BLOCK


def slot_blocks(slots: list[str]) -> list[list[str]]:
    blocks: list[list[str]] = [[] for _ in range(24 // HOURS_PER_BLOCK)]
    for slot in slots:
        blocks[block_of(slot)].append(slot)
    return blocks


def _flat_text(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n").replace("\n", " ")


def _code_span(text: str) -> str:
    longest = run = 0
    for char in text:
        if char == "`":
            run += 1
            if run > longest:
                longest = run
        else:
            run = 0
    fence = "`" * (longest + 1)
    if text.startswith("`") or text.endswith("`"):
        return f"{fence} {text} {fence}"
    return f"{fence}{text}{fence}"


def _present(text: str, as_code: bool, limit: int | None) -> str:
    flat = _flat_text(text)
    if limit is not None:
        flat = cut_name(flat, limit)
    return _code_span(flat) if as_code else escape_markdown(flat)


def _alliance_prefix(label: str | None, style: ListStyle) -> str:
    if not style.show_alliance or not label:
        return ""
    return f"[{_present(label, style.code_alliance, None)}] "


def _styled_body(label: str | None, name: str, style: ListStyle, name_limit: int | None) -> str:
    # LTR marks keep a right-to-left name from reversing the line.
    return f"{_alliance_prefix(label, style)}{LTR_OPEN}{_present(name, style.code_name, name_limit)}{LTR_CLOSE}"


def day_list_text(label: str | None, name: str, style: ListStyle) -> str:
    return _styled_body(label, name, style, 16)


def list_booked_line(slot: str, label: str | None, name: str, fid, style: ListStyle) -> str:
    return f"`{slot}` - {_styled_body(label, name, style, None)} - {fid}"


def _slot_line(slot: str, booking: tuple[str | None, str] | None, style: ListStyle | None = None,
               clock: str | None = None, reminders_off: bool = False) -> str:
    shown = clock or f"`{slot}`"
    if booking is None:
        return f"{shown} open"
    label, nickname = booking
    line = f"{shown} " + day_list_text(label, nickname, style or DEFAULT_LIST_STYLE)
    return f"{line} {LINE_OFF}" if reminders_off else line


def block_lines(block: list[str], booked: dict[str, tuple[str | None, str]], style: ListStyle | None = None,
                *, clock_for=None, off_slots=None) -> str:
    off = {str(slot) for slot in (off_slots or ())}
    return "\n".join(
        _slot_line(slot, booked.get(slot), style, clock_for(slot) if clock_for else None, slot in off)
        for slot in block)


def usual_slot(conn: sqlite3.Connection, fid: int, appointment_type: str, last_n: int = 3) -> str | None:
    rows = conn.execute(
        """SELECT time FROM minister_archive_appointments
           WHERE fid = ? AND appointment_type = ?
           ORDER BY archive_id DESC LIMIT ?""",
        (fid, appointment_type, last_n),
    ).fetchall()
    times = [row[0] for row in rows]
    if not times:
        return None
    return max(times, key=lambda time: (times.count(time), -times.index(time)))


MAX_FIELDS = 3
RESOURCE_PRESETS = ["Fire Crystals", "Refined Fire Crystals", "Fire Crystal Shards"]
FIELD_PRESETS = [
    "Construction speedups", "Research speedups", "Training speedups", "General speedups", *RESOURCE_PRESETS,
]
DEFAULT_FIELD_LABELS = {
    "Construction Day": "Construction speedups",
    "Research Day": "Research speedups",
    "Troops Training Day": "Training speedups",
}


def preset_hint(label: str) -> str:
    return "days" if label.endswith("speedups") else "count"


def default_fields(appointment_type: str) -> list[dict]:
    return [{"position": 0, "label": DEFAULT_FIELD_LABELS[appointment_type], "hint": "days", "rank_by": 1}]


def get_fields(conn: sqlite3.Connection, appointment_type: str) -> list[dict]:
    rows = conn.execute(
        "SELECT position, label, hint, rank_by FROM minister_fields WHERE appointment_type = ? ORDER BY position",
        (appointment_type,),
    ).fetchall()
    if not rows:
        return default_fields(appointment_type)
    return [{"position": p, "label": label, "hint": hint or "", "rank_by": int(rank_by or 0)}
            for p, label, hint, rank_by in rows]


def _check_labels(fields: list[dict]) -> None:
    labels = [field["label"].strip().lower() for field in fields]
    if not all(labels):
        raise ValueError("Every field needs a name")
    if len(set(labels)) != len(labels):
        raise ValueError("Two fields have the same name")


def set_fields(conn: sqlite3.Connection, appointment_type: str, fields: list[dict]) -> None:
    if len(fields) > MAX_FIELDS:
        raise ValueError(f"At most {MAX_FIELDS} fields per day")
    if fields and sum(1 for field in fields if field.get("rank_by")) != 1:
        raise ValueError("Exactly one field must be the rank by field")
    _check_labels(fields)
    with conn:
        conn.execute("DELETE FROM minister_fields WHERE appointment_type = ?", (appointment_type,))
        conn.executemany(
            "INSERT INTO minister_fields (appointment_type, position, label, hint, rank_by) VALUES (?, ?, ?, ?, ?)",
            [(appointment_type, index, field["label"], field.get("hint") or "", 1 if field.get("rank_by") else 0)
             for index, field in enumerate(fields)],
        )


def in_window(time: str, window_from: int, window_until: int) -> bool:
    hour = int(time[:2])
    if window_until > window_from:
        return window_from <= hour < window_until
    return hour >= window_from or hour < window_until


def get_application(conn: sqlite3.Connection, fid: int, appointment_type: str) -> dict | None:
    cursor = conn.execute(
        """SELECT window_from, window_until, field_values, submitted_at, source, draft_time, locked, flagged_time
           FROM minister_applications WHERE fid = ? AND appointment_type = ?""",
        (fid, appointment_type),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    application = dict(zip((c[0] for c in cursor.description), row))
    application["values"] = json.loads(application.pop("field_values") or "{}")
    return application


def set_draft_time(conn: sqlite3.Connection, fid: int, appointment_type: str, time: str | None) -> None:
    conn.execute("UPDATE minister_applications SET draft_time = ? WHERE fid = ? AND appointment_type = ?",
                 (time, fid, appointment_type))


def booked_time(conn: sqlite3.Connection, fid: int, appointment_type: str) -> str | None:
    row = conn.execute("SELECT time FROM appointments WHERE fid = ? AND appointment_type = ?",
                       (fid, appointment_type)).fetchone()
    return None if row is None else row[0]


def book_slot(conn: sqlite3.Connection, fid: int, appointment_type: str, time: str, tag: str | None,
              alliance: int, source: str) -> bool:
    owner = conn.execute("SELECT fid FROM appointments WHERE appointment_type = ? AND time = ?",
                         (appointment_type, time)).fetchone()
    if owner is not None and owner[0] != fid:
        return False
    conn.execute(
        """INSERT OR REPLACE INTO appointments (fid, appointment_type, time, alliance, alliance_tag, source)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (fid, appointment_type, time, alliance, tag, source),
    )
    set_draft_time(conn, fid, appointment_type, time)
    conn.commit()
    return True


def free_slot(conn: sqlite3.Connection, fid: int, appointment_type: str) -> bool:
    cursor = conn.execute("DELETE FROM appointments WHERE fid = ? AND appointment_type = ?", (fid, appointment_type))
    set_draft_time(conn, fid, appointment_type, None)
    conn.commit()
    return cursor.rowcount > 0


def free_day(conn: sqlite3.Connection, appointment_type: str, alliances: list | None = None) -> int:
    query, params = "SELECT fid FROM appointments WHERE appointment_type = ?", [appointment_type]
    if alliances is not None:
        query += f" AND alliance IN ({','.join('?' * len(alliances))})"
        params += list(alliances)
    pairs = [(row[0], appointment_type) for row in conn.execute(query, params).fetchall()]
    with conn:
        conn.executemany("DELETE FROM appointments WHERE fid = ? AND appointment_type = ?", pairs)
        conn.executemany("UPDATE minister_applications SET draft_time = NULL WHERE fid = ? AND appointment_type = ?",
                         pairs)
    return len(pairs)


def application_count(conn: sqlite3.Connection, appointment_type: str) -> int:
    row = conn.execute("SELECT COUNT(*) FROM minister_applications WHERE appointment_type = ?",
                       (appointment_type,)).fetchone()
    return row[0]


def _free_slot_outside_window(conn: sqlite3.Connection, fid: int, appointment_type: str, window_from: int,
                              window_until: int) -> None:
    time = booked_time(conn, fid, appointment_type)
    if time is None or in_window(time, window_from, window_until):
        return
    conn.execute("DELETE FROM appointments WHERE fid = ? AND appointment_type = ?", (fid, appointment_type))
    conn.execute("UPDATE minister_applications SET flagged_time = ? WHERE fid = ? AND appointment_type = ?",
                 (time, fid, appointment_type))


def save_application(conn: sqlite3.Connection, fid: int, appointment_type: str, window_from: int,
                     window_until: int, values: dict[str, float], source: str, submitted_at: str) -> None:
    existing = get_application(conn, fid, appointment_type) or {}
    hours_changed = (existing.get("window_from"), existing.get("window_until")) != (window_from, window_until)
    draft = existing.get("draft_time") or booked_time(conn, fid, appointment_type)
    if hours_changed and draft and not in_window(draft, window_from, window_until):
        draft = None
    conn.execute(
        """INSERT OR REPLACE INTO minister_applications
           (fid, appointment_type, window_from, window_until, field_values, submitted_at, source, draft_time, locked,
            flagged_time)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (fid, appointment_type, window_from, window_until, json.dumps(values),
         existing.get("submitted_at") or submitted_at, source, draft, existing.get("locked") or 0,
         existing.get("flagged_time")),
    )
    if hours_changed:
        _free_slot_outside_window(conn, fid, appointment_type, window_from, window_until)
    conn.commit()


def withdraw_application(conn: sqlite3.Connection, fid: int, appointment_type: str) -> None:
    conn.execute("DELETE FROM minister_applications WHERE fid = ? AND appointment_type = ?", (fid, appointment_type))
    conn.execute("DELETE FROM appointments WHERE fid = ? AND appointment_type = ?", (fid, appointment_type))
    conn.commit()
