import asyncio
import csv
import io
import json
import logging
import re
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable

import aiohttp
import discord
from discord.ext import commands, tasks
from discord.utils import escape_markdown

from .minister_archive import Actor
from .minister_leaders import LeaderConfirmView, LeaderDaysView, LeaderView, balanced_rows, fit_lines, show_view
from .minister_post import SIGNUP_MODES, WarnOnce, claim_id, is_private, show_privately, utc_now, window_text
from .minister_signup import (
    CYCLE_LOCK,
    DAYS,
    configured_guilds,
    book_slot,
    booked_time,
    field_text,
    get_application,
    get_fields,
    get_player,
    get_setting,
    in_window,
    member_alliance,
    normalise_tag,
    parse_field,
    parse_player_id,
    player_name,
    player_tag,
    save_application,
    set_setting,
    upsert_player,
    with_points,
)
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('bot')

SYNC_MINUTES = 5
FETCH_TIMEOUT_SECONDS = 15
SOURCE_SHEET = "sheet"
SHEET_ACTOR = Actor(0, "Google Sheet import")
IMPORT_APPLICATION_TEXT = {"sent": "applied", "changed": "changed their application"}
GOOGLE_SHEETS = r"https://docs\.google\.com/(?:a/[A-Za-z0-9.-]+/)?spreadsheets/(?:u/\d+/)?d/"
SHEET_LINK = re.compile(GOOGLE_SHEETS + r"([A-Za-z0-9_-]+)(?:[/?#].*)?")
PUBLISHED_LINK = re.compile(GOOGLE_SHEETS + r"e/[A-Za-z0-9_-]+/pub\?(?:.*&)?output=csv(?:&.*)?")
PUBHTML_LINK = re.compile(GOOGLE_SHEETS + r"e/([A-Za-z0-9_-]+)/pubhtml(?:[/?#].*)?")
ID_SPACES = re.compile(r"[\s\u00a0\u202f]")
ID_DECIMAL_ZEROS = re.compile(r"\.(?!0{3}$)0+$")
ID_THOUSANDS = re.compile(r"[.,](?=\d{3}(?!\d))")
BOM = "\ufeff"
GID = re.compile(r"[#?&]gid=(\d+)")
CLOCK = re.compile(r"(\d{1,2})(?::(\d{2}))?(?::\d{2})?\s*(?:([ap])\.?\s*m\.?)?")
DAY_KEYWORDS = {"construction": "Construction Day", "research": "Research Day", "training": "Troops Training Day"}
DATE_SEPARATOR = r"[\s./-]+"
YEAR_FIRST_DATE = re.compile(rf"(\d{{4}}){DATE_SEPARATOR}(\d{{1,2}}){DATE_SEPARATOR}(\d{{1,2}})(?!\d)\.?")
YEAR_LAST_DATE = re.compile(rf"(\d{{1,2}})({DATE_SEPARATOR})(\d{{1,2}}){DATE_SEPARATOR}(\d{{4}})(?!\d)")
STAMP_CLOCK = re.compile(r"(\d{1,2})[:.](\d{2})(?:[:.](\d{2}))?")
PM_MARKS, AM_MARKS = ("pm", "p.m.", "오후"), ("am", "a.m.", "오전")
FUTURE_SLACK = timedelta(days=1)
REQUIRED_COLUMNS = ("id", "day", "timestamp")
COLUMN_LABELS = {
    "id": "Player ID", "name": "Name", "tag": "Alliance tag", "day": "Day", "from": "Available from",
    "until": "Available until", "time": "Time slot", "timestamp": "Timestamp",
}
FIELD_PREFIX = "field:"
NOT_IN_SHEET = "none"
NOT_IN_SHEET_LABEL = "Not in the sheet"
MAX_HEADER_OPTIONS = 24
SELECTS_PER_PAGE = 3
BUTTONS_PER_ROW = 3
MAX_SHEET_BYTES = 5 * 1024 * 1024
READ_CHUNK_BYTES = 64 * 1024
OPTION_LIMIT = 100
PREVIEW_ROWS = 3
PRIVACY_LINE = "Anyone with the link can see the names and IDs in this sheet."
SHARE_LINE = 'The sheet must be shared as "Anyone with the link can view", or published to the web.'
SHARE_HINT = ("The bot couldn't read the sheet. In Google Sheets, share it as \"Anyone with the link can view\", "
              "then try again.")
LINK_REFUSED = ("That isn't a Google Sheets link. Open the response sheet in your browser and copy the link from "
                "the address bar.")
SHEET_TOO_BIG = "The sheet is bigger than 5 MB, so the bot didn't read it. Clear out old answers, then try again."
IMPORT_FAILED = "Something went wrong while importing the sheet. Some rows may already be in. Please try again later."
SIGNUPS_OFF = "Sign-ups are off, so the bot didn't import anything."
NO_SHEET = "No Google Sheet is linked yet. Link one in **Sheet Settings**."
SHEET_REMOVED = "The sheet is removed. Sign-ups that were already imported stay."
SETTINGS_TITLE = f"{theme.settingsIcon} Sheet Settings"
SETTINGS_INTRO = ("Import sign-ups from a Google Form. Link the form's response sheet and pick which column holds "
                  "what. New rows are read every 5 minutes while sign-ups are open. The sheet is never changed.")
PROBLEMS_HELP = "Each form answer is read once. To retry a row, the player sends the form again, or add them with **Edit Slots**."
ID_NOT_NUMBER = "ID isn't a number"
NOT_MEMBER = "not in the member list"
OPEN_REGISTRATION_HINT = f"{theme.infoIcon} Not in the member list: turn on Open Registration in Sign-ups to allow them."
NO_PROBLEMS = "Every row from the sheet was imported."


def export_url(sheet_link: str) -> str | None:
    link = sheet_link.strip()
    if PUBLISHED_LINK.fullmatch(link):
        return link
    published = PUBHTML_LINK.fullmatch(link)
    if published is not None:
        gid = GID.search(link)
        sheet_tab = f"gid={gid.group(1)}&single=true&" if gid else ""
        return f"https://docs.google.com/spreadsheets/d/e/{published.group(1)}/pub?{sheet_tab}output=csv"
    match = SHEET_LINK.fullmatch(link)
    if match is None or match.group(1) == "e":
        return None
    gid = GID.search(link)
    return f"https://docs.google.com/spreadsheets/d/{match.group(1)}/export?format=csv&gid={gid.group(1) if gid else 0}"


def clock_time(text: str) -> tuple[int, int] | None:
    match = CLOCK.fullmatch(text.strip().lower().removesuffix("utc").strip())
    if match is None:
        return None
    hour, minute, half = int(match.group(1)), int(match.group(2) or 0), match.group(3)
    if minute > 59:
        return None
    if half:
        if not 1 <= hour <= 12:
            return None
        hour = hour % 12 + (12 if half == "p" else 0)
    return (hour, minute) if hour < 24 else None


def parse_hour(text: str) -> int | None:
    found = clock_time(text)
    return None if found is None else found[0]


def parse_slot(text: str, slots: list[str] | None) -> str | None:
    found = clock_time(text)
    slot = None if found is None else f"{found[0]:02d}:{found[1]:02d}"
    return slot if slot and (slots is None or slot in slots) else None


def _clock(rest: str) -> tuple[int, int, int] | None:
    found = STAMP_CLOCK.search(rest)
    if found is None:
        return None if any(char.isdigit() for char in rest) else (0, 0, 0)
    hour, minute, second = int(found.group(1)), int(found.group(2)), int(found.group(3) or 0)
    marks = rest.lower()
    if any(mark in marks for mark in PM_MARKS) and hour < 12:
        hour += 12
    elif any(mark in marks for mark in AM_MARKS) and hour == 12:
        hour = 0
    return hour, minute, second


def _date_parts(text: str, day_first: bool) -> tuple[tuple[int, int, int], str] | None:
    found = YEAR_FIRST_DATE.match(text)
    if found is not None:
        return (int(found.group(1)), int(found.group(2)), int(found.group(3))), text[found.end():]
    found = YEAR_LAST_DATE.match(text)
    if found is None:
        return None
    first, second, year = int(found.group(1)), int(found.group(3)), int(found.group(4))
    if day_first or "." in found.group(2):
        return (year, second, first), text[found.end():]
    return (year, first, second), text[found.end():]


def parse_timestamp(text: str, day_first: bool = False) -> datetime | None:
    text = text.strip()
    if not text:
        return None
    try:
        found = datetime.fromisoformat(text)
        return found if found.tzinfo else found.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    parts = _date_parts(text, day_first)
    if parts is None:
        return None
    (year, month, day), rest = parts
    clock = _clock(rest)
    if clock is None:
        return None
    try:
        return datetime(year, month, day, *clock, tzinfo=timezone.utc)
    except ValueError:
        return None


def _ambiguous_pairs(stamps: list[str]) -> list[tuple[int, int]]:
    matches = (YEAR_LAST_DATE.match(stamp.strip()) for stamp in stamps)
    return [(int(found.group(1)), int(found.group(3))) for found in matches if found and "." not in found.group(2)]


def _latest(stamps: list[str], day_first: bool) -> datetime | None:
    return max(filter(None, (parse_timestamp(stamp, day_first) for stamp in stamps)), default=None)


def reads_day_first(stamps: list[str], now: datetime) -> bool:
    pairs = _ambiguous_pairs(stamps)
    if any(first > 12 for first, _ in pairs):
        return True
    if not pairs or any(second > 12 for _, second in pairs):
        return False
    latest = {order: _latest(stamps, order) for order in (False, True)}
    readings = [order for order in (False, True) if latest[order] is not None]
    plausible = [order for order in readings if latest[order] <= now + FUTURE_SLACK] or readings
    return min(plausible, key=lambda order: abs(now - latest[order]), default=False)


def split_days(text: str) -> tuple[list[str], list[str]]:
    parts = [part.strip() for part in re.split(r"[,;]", text) if part.strip()] or [""]
    days, unknown = [], []
    for part in parts:
        day = next((name for keyword, name in DAY_KEYWORDS.items() if keyword in part.lower()), None)
        if day is None:
            unknown.append(part)
        elif day not in days:
            days.append(day)
    return days, unknown


def mapped_column(mapping: dict, key: str) -> str | None:
    if key.startswith(FIELD_PREFIX):
        return (mapping.get("fields") or {}).get(key[len(FIELD_PREFIX):])
    return mapping.get(key)


def _cell(cells: dict[str, str], mapping: dict, key: str) -> str:
    column = mapped_column(mapping, key)
    return cells.get(column, "") if column else ""


def clean_id(text: str) -> str:
    return ID_THOUSANDS.sub("", ID_DECIMAL_ZEROS.sub("", ID_SPACES.sub("", text)))


def _parse_player(cells: dict[str, str], mapping: dict, slots: list[str] | None, day_first: bool
                  ) -> tuple[dict, str | None]:
    fid, tag_text = parse_player_id(clean_id(_cell(cells, mapping, "id"))), _cell(cells, mapping, "tag")
    if fid is None:
        return {}, ID_NOT_NUMBER
    stamp = parse_timestamp(_cell(cells, mapping, "timestamp"), day_first)
    if stamp is None:
        return {}, "unreadable timestamp"
    tag = normalise_tag(tag_text) if tag_text else None
    if tag_text and tag is None:
        return {}, "bad tag"
    times = {key: _cell(cells, mapping, key) for key in ("from", "until", "time")}
    hours = {key: parse_hour(times[key]) if times[key] else None for key in ("from", "until")}
    slot = parse_slot(times["time"], slots) if times["time"] else None
    if any(times[key] and hours[key] is None for key in hours) or (times["time"] and slot is None):
        return {}, "unreadable time"
    values = {}
    for label in (mapping.get("fields") or {}):
        text = _cell(cells, mapping, FIELD_PREFIX + label)
        if text:
            values[label] = parse_field(label, text)
            if values[label] is None:
                return {}, "unreadable number"
    return {"fid": fid, "name": _cell(cells, mapping, "name") or None, "tag": tag, "from": hours["from"],
            "until": hours["until"], "time": slot, "values": values, "timestamp": stamp}, None


def _parse_record(cells: dict[str, str], mapping: dict, slots: list[str] | None, order: int, line: int,
                  day_first: bool, names: dict[str, str]) -> tuple[list[dict], list[tuple[str, str]]]:
    id_label = clean_id(_cell(cells, mapping, "id")) or f"row {line}"
    days, unknown = split_days(_cell(cells, mapping, "day"))
    problems = [(f"{id_label}|{part}", "unknown day") for part in unknown]
    player, reason = _parse_player(cells, mapping, slots, day_first)
    if reason is not None:
        problems += [(f"{id_label}|{day}", reason) for day in days]
    name = _cell(cells, mapping, "name")
    if name:
        names.update((key, name) for key, _ in problems)
    if reason is not None:
        return [], problems
    return [{**player, "day": day, "order": order} for day in days], problems


def unique_headers(raw: list[str]) -> list[str]:
    headers: list[str] = []
    for position, header in enumerate(raw, start=1):
        name, copy = header.strip() or f"Column {position}", 1
        while (name if copy == 1 else f"{name} ({copy})") in headers:
            copy += 1
        headers.append(name if copy == 1 else f"{name} ({copy})")
    return headers


def sheet_lines(text: str):
    return csv.reader(io.StringIO(text.lstrip(BOM)))


def parse_rows(text: str, mapping: dict, slots: list[str] | None = None, limit: int | None = None,
               now: datetime | None = None, names: dict[str, str] | None = None
               ) -> tuple[list[dict], list[tuple[str, str]]]:
    names = {} if names is None else names
    rows, problems = [], []
    reader = sheet_lines(text)
    headers = unique_headers(next(reader, []))
    records = [(reader.line_num, {column: value.strip() for column, value in zip(headers, record)})
               for record in reader]
    day_first = reads_day_first([_cell(cells, mapping, "timestamp") for _, cells in records], now or utc_now())
    for order, (line, cells) in enumerate(records):
        if not any(cells.values()):
            continue
        found, found_problems = _parse_record(cells, mapping, slots, order, line, day_first, names)
        rows += found
        problems += found_problems
        if limit is not None and len(rows) >= limit:
            break
    return rows, problems


def sheet_headers(text: str | None) -> list[str]:
    return unique_headers(next(sheet_lines(text), [])) if text else []


def missing_columns(mapping: dict, mode: str) -> list[str]:
    required = [*REQUIRED_COLUMNS, *(["from", "until"] if mode == "apply" else [])]
    return [COLUMN_LABELS[key] for key in required if not mapping.get(key)]


def mapping_status(mapping: dict, mode: str) -> str:
    missing = missing_columns(mapping, mode)
    if not missing:
        return "Every column the import needs is mapped."
    return f"Still to map: {', '.join(missing)}."


def load_mapping(conn: sqlite3.Connection, guild_id: int) -> dict:
    raw = get_setting(conn, guild_id, "sheet_mapping") or "{}"
    try:
        mapping = json.loads(raw)
    except ValueError:
        mapping = None
    if not isinstance(mapping, dict):
        logger.warning(f"Google Sheet import: ignoring unreadable sheet_mapping setting {raw!r}")
        return {}
    return mapping


def store_column(conn: sqlite3.Connection, guild_id: int, key: str, column: str | None) -> None:
    mapping = load_mapping(conn, guild_id)
    target = mapping.setdefault("fields", {}) if key.startswith(FIELD_PREFIX) else mapping
    name = key[len(FIELD_PREFIX):] if key.startswith(FIELD_PREFIX) else key
    if column is None:
        target.pop(name, None)
    else:
        target[name] = column
    set_setting(conn, guild_id, "sheet_mapping", json.dumps(mapping))


def field_labels(conn: sqlite3.Connection, guild_id: int) -> list[str]:
    labels: list[str] = []
    for day in DAYS:
        for found in get_fields(conn, guild_id, day):
            if found["label"].casefold() not in {label.casefold() for label in labels}:
                labels.append(found["label"])
    return labels


def mapping_keys(conn: sqlite3.Connection, guild_id: int, mode: str) -> list[tuple[str, str]]:
    keys = [(key, label) for key, label in COLUMN_LABELS.items() if key != "time" or mode == "fcfs"]
    return keys + [(FIELD_PREFIX + label, label) for label in field_labels(conn, guild_id)]


@dataclass
class SlotChange:
    fid: int
    day: str
    alliance: int
    old_time: str | None
    new_time: str | None


def _never_closed(day: str) -> bool:
    return False


@dataclass
class ImportRun:
    users_conn: sqlite3.Connection
    guild_id: int
    slots: list[str] = field(default_factory=list)
    closed: Callable[[str], bool] = _never_closed
    problems: list[tuple[str, str]] = field(default_factory=list)
    changes: list[SlotChange] = field(default_factory=list)
    applications: list[tuple[int, str, str]] = field(default_factory=list)
    changed_days: set[str] = field(default_factory=set)
    answered: set[str] = field(default_factory=set)
    names: dict[str, str] = field(default_factory=dict)
    started: datetime | None = None
    before_cycle: int = 0


def row_key(found: dict) -> str:
    return f"{found['fid']}|{found['day']}"


def import_order(found: dict) -> tuple:
    return found["timestamp"], found.get("order", 0)


def latest_rows(rows: list[dict]) -> list[dict]:
    latest = {}
    for found in sorted(rows, key=import_order):
        latest[row_key(found)] = found
    return sorted(latest.values(), key=import_order)


def imported_stamp(conn: sqlite3.Connection, guild_id: int, key: str) -> datetime | None:
    row = conn.execute(
        "SELECT imported_at FROM minister_sheet_imports WHERE guild_id = ? AND row_key = ?",
        (guild_id, key)).fetchone()
    try:
        return datetime.fromisoformat(row[0]) if row and row[0] else None
    except ValueError:
        return None


def is_new_answer(conn: sqlite3.Connection, guild_id: int, found: dict) -> bool:
    stored = imported_stamp(conn, guild_id, row_key(found))
    return stored is None or found["timestamp"] > stored


def record_import(conn: sqlite3.Connection, guild_id: int, found: dict) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO minister_sheet_imports (guild_id, row_key, imported_at) VALUES (?, ?, ?)",
        (guild_id, row_key(found), found["timestamp"].isoformat()))
    conn.commit()


def cycle_start(conn: sqlite3.Connection, guild_id: int) -> datetime | None:
    value = get_setting(conn, guild_id, "cycle_started_at")
    try:
        return datetime.fromisoformat(value) if value else None
    except ValueError:
        logger.warning(f"Google Sheet import: ignoring unreadable cycle_started_at setting {value!r}")
        return None


def _problem(run: ImportRun, found: dict, reason: str) -> bool:
    run.problems.append((row_key(found), reason))
    if found.get("name"):
        run.names[row_key(found)] = found["name"]
    return False


def _is_unknown(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int, open_registration: bool) -> bool:
    return not open_registration and claim_id(conn, users_conn, None, fid, False) == "unknown"


def _save_player(conn: sqlite3.Connection, users_conn: sqlite3.Connection, found: dict) -> None:
    name = None if player_name(conn, users_conn, found["fid"]) else found["name"]
    stored = get_player(conn, found["fid"])
    if stored is not None and name in (None, stored["nickname"]) and found["tag"] in (None, stored["alliance_tag"]):
        return
    upsert_player(conn, found["fid"], nickname=name, alliance_tag=found["tag"])


def _window(found: dict) -> tuple[int, int] | None:
    window_from, window_until = found["from"], found["until"]
    if window_from is None or window_until is None or window_from == window_until:
        return None
    return window_from, window_until


def _book_row(conn: sqlite3.Connection, found: dict, run: ImportRun) -> bool:
    fid, day = found["fid"], found["day"]
    if booked_time(conn, run.guild_id, fid, day) is not None:
        return False
    window = _window(found)
    candidates = [found["time"]] if found["time"] else []
    candidates += [slot for slot in run.slots if window and in_window(slot, *window)]
    if not candidates:
        return _problem(run, found, "unreadable time")
    tag = found["tag"] or player_tag(conn, fid)
    alliance = member_alliance(run.users_conn, fid)
    for time in candidates:
        if book_slot(conn, run.guild_id, fid, day, time, tag, alliance, SOURCE_SHEET):
            run.changes.append(SlotChange(fid, day, alliance, None, time))
            run.changed_days.add(day)
            return True
    return _problem(run, found, "slot taken")


def _day_values(conn: sqlite3.Connection, guild_id: int, day: str, values: dict[str, float]) -> dict[str, float]:
    folded = {label.casefold(): value for label, value in values.items()}
    return with_points({found["label"]: folded[found["label"].casefold()] for found in get_fields(conn, guild_id, day)
                        if found["label"].casefold() in folded})


def _keeps_stored(existing: dict, found: dict, window: tuple[int, int], values: dict[str, float]) -> bool:
    if existing["source"] != SOURCE_SHEET:
        return True
    if (existing["window_from"], existing["window_until"]) == window and existing["values"] == values:
        return True
    try:
        stored = datetime.fromisoformat(existing["submitted_at"])
    except (TypeError, ValueError):
        return False
    return found["timestamp"] < stored


def _apply_row(conn: sqlite3.Connection, found: dict, run: ImportRun) -> bool:
    fid, day = found["fid"], found["day"]
    window = _window(found)
    if window is None:
        return _problem(run, found, "unreadable time")
    values = _day_values(conn, run.guild_id, day, found["values"])
    existing = get_application(conn, run.guild_id, fid, day)
    if existing is not None and _keeps_stored(existing, found, window, values):
        return False
    old_time = booked_time(conn, run.guild_id, fid, day)
    save_application(conn, run.guild_id, fid, day, *window, values, SOURCE_SHEET, found["timestamp"].isoformat())
    run.applications.append((fid, day, "sent" if existing is None else "changed"))
    if old_time and booked_time(conn, run.guild_id, fid, day) is None:
        run.changes.append(SlotChange(fid, day, member_alliance(run.users_conn, fid), old_time, None))
    run.changed_days.add(day)
    return True


def _import_row(conn: sqlite3.Connection, found: dict, mode: str, open_registration: bool, run: ImportRun) -> bool:
    if _is_unknown(conn, run.users_conn, found["fid"], open_registration):
        return _problem(run, found, NOT_MEMBER)
    _save_player(conn, run.users_conn, found)
    if mode == "fcfs":
        return _book_row(conn, found, run)
    return mode == "apply" and _apply_row(conn, found, run)


def import_log_lines(run: ImportRun, player) -> list[str]:
    lines = [f"**{day}:** {player(fid)} {IMPORT_APPLICATION_TEXT[action]}" for fid, day, action in run.applications]
    for change in run.changes:
        text = (f"was removed from {change.old_time}" if change.new_time is None
                else f"moved from {change.old_time} to {change.new_time}" if change.old_time
                else f"booked {change.new_time}")
        lines.append(f"**{change.day}:** {player(change.fid)} {text}")
    return lines


def stored_problems(conn: sqlite3.Connection, guild_id: int, keys: set[str], names: dict[str, str]
                    ) -> list[tuple[str, str]]:
    stored = {key: (reason, name) for key, reason, name in
              conn.execute("SELECT row_key, reason, raw FROM minister_sheet_problems WHERE guild_id = ?",
                           (guild_id,)).fetchall()}
    carried = [key for key in sorted(keys) if key in stored]
    names.update((key, stored[key][1]) for key in carried if stored[key][1])
    return [(key, stored[key][0]) for key in carried]


def replace_problems(conn: sqlite3.Connection, guild_id: int, problems: list[tuple[str, str]],
                     names: dict[str, str]) -> None:
    wanted = {key: (reason, names.get(key, "")) for key, reason in problems}
    stored = {key: (reason, raw) for key, reason, raw in
              conn.execute("SELECT row_key, reason, raw FROM minister_sheet_problems WHERE guild_id = ?",
                           (guild_id,)).fetchall()}
    if wanted == stored:
        return
    seen_at = utc_now().isoformat()
    with conn:
        conn.execute("DELETE FROM minister_sheet_problems WHERE guild_id = ?", (guild_id,))
        conn.executemany(
            """INSERT OR REPLACE INTO minister_sheet_problems
               (guild_id, row_key, reason, raw, seen_at) VALUES (?, ?, ?, ?, ?)""",
            [(guild_id, key, reason, raw, seen_at) for key, (reason, raw) in wanted.items()],
        )


def _closed_problem(problem: tuple[str, str], run: ImportRun) -> bool:
    day = problem[0].rsplit("|", 1)[-1]
    return day in DAYS and run.closed(day)


def import_rows(conn: sqlite3.Connection, rows: list[dict], mode: str, open_registration: bool,
                run: ImportRun) -> int:
    run.problems = [problem for problem in run.problems if not _closed_problem(problem, run)]
    count = 0
    for found in latest_rows(rows):
        if run.started is not None and found["timestamp"] < run.started:
            run.before_cycle += 1
            if is_new_answer(conn, run.guild_id, found):
                record_import(conn, run.guild_id, found)
            continue
        if run.closed(found["day"]):
            continue
        if not is_new_answer(conn, run.guild_id, found):
            run.answered.add(row_key(found))
            continue
        count += _import_row(conn, found, mode, open_registration, run)
        record_import(conn, run.guild_id, found)
    replace_problems(conn, run.guild_id, run.problems + stored_problems(conn, run.guild_id, run.answered, run.names),
                     run.names)
    return count


def problem_rows(conn: sqlite3.Connection, guild_id: int) -> list[tuple[str, str, str]]:
    return conn.execute(
        """SELECT row_key, reason, raw FROM minister_sheet_problems
           WHERE guild_id = ? ORDER BY seen_at, row_key""",
        (guild_id,)).fetchall()


def problem_line(key: str, reason: str, name: str | None) -> str:
    player, _, day = key.rpartition("|")
    who = f"{escape_markdown(name)} ({escape_markdown(player)})" if name else escape_markdown(player)
    return f"{who}, {escape_markdown(day)}: {reason}"


def problems_embed(conn: sqlite3.Connection, guild_id: int) -> discord.Embed:
    rows = problem_rows(conn, guild_id)
    lines = [PROBLEMS_HELP, ""] + ([problem_line(*row) for row in rows] or [NO_PROBLEMS])
    if any(reason == NOT_MEMBER for _, reason, _ in rows):
        lines += ["", OPEN_REGISTRATION_HINT]
    return discord.Embed(title=f"{theme.documentIcon} Sheet Problems ({len(rows)})", description=fit_lines(lines),
                         color=theme.emColor1)


def _preview_line(found: dict) -> str:
    parts = [f"`{found['fid']}`", escape_markdown(found["name"] or "No name")]
    if found["tag"]:
        parts.append(f"[{escape_markdown(found['tag'])}]")
    parts.append(found["day"])
    if found["time"]:
        parts.append(f"{found['time']} UTC")
    if found["from"] is not None and found["until"] is not None:
        parts.append(window_text(found["from"], found["until"]))
    parts += [f"{escape_markdown(label)} {field_text(label, value)}" for label, value in found["values"].items()]
    return " · ".join(parts)


def preview_lines(text: str | None, mapping: dict, slots: list[str] | None) -> list[str]:
    if not text:
        return ["The bot couldn't read the sheet yet, so there is nothing to preview."]
    if not all(mapping.get(key) for key in REQUIRED_COLUMNS):
        return ["Map **Player ID**, **Day** and **Timestamp** to see a preview."]
    names: dict[str, str] = {}
    rows, problems = parse_rows(text, mapping, slots, limit=PREVIEW_ROWS, names=names)
    lines = [_preview_line(found) for found in rows[:PREVIEW_ROWS]] or ["No rows to import yet."]
    if problems:
        key, reason = problems[0]
        lines.append(f"{count_text(len(problems), 'row')} can't be imported as mapped, for example "
                     f"{problem_line(key, reason, names.get(key))}.")
    return lines


class SheetUnavailable(Exception):
    def __init__(self, hint: str, detail: str | None = None):
        super().__init__(hint)
        self.hint, self.detail = hint, detail


async def read_body(response) -> bytes | None:
    body = bytearray()
    async for chunk in response.content.iter_chunked(READ_CHUNK_BYTES):
        body += chunk
        if len(body) > MAX_SHEET_BYTES:
            return None
    return bytes(body)


async def read_sheet(response) -> str:
    if response.status != 200:
        raise SheetUnavailable(SHARE_HINT, f"the sheet answered with HTTP {response.status}")
    body = await read_body(response)
    if body is None:
        raise SheetUnavailable(SHEET_TOO_BIG, "the sheet is bigger than 5 MB")
    text = body.decode("utf-8", errors="replace")
    if "html" in (response.content_type or "") or text.lstrip().startswith("<"):
        raise SheetUnavailable(SHARE_HINT, "the sheet sent a web page instead of CSV, it is probably not shared "
                                           "with anyone who has the link")
    return text


@dataclass
class ImportReport:
    count: int = 0
    problems: int = 0
    error: str | None = None
    before_cycle: int = 0

    @property
    def failed(self) -> bool:
        return self.error is not None

    def text(self) -> str:
        if self.error:
            return self.error
        text = f"Imported {self.count}, {count_text(self.problems, 'problem')}."
        if self.before_cycle:
            if self.before_cycle == 1:
                text += " 1 answer was sent before this cycle started, so it was skipped."
            else:
                text += f" {self.before_cycle} answers were sent before this cycle started, so they were skipped."
        return text


def _option_label(label: str, column: str) -> str:
    return f"{label}: {column}"[:OPTION_LIMIT]


class SheetLinkModal(discord.ui.Modal):
    def __init__(self, cog, guild_id: int, back):
        super().__init__(title="Google Sheet link", timeout=menu_timeout())
        self.cog, self.guild_id, self.back = cog, guild_id, back
        self.link = discord.ui.TextInput(label="Link of the response sheet", max_length=400,
                                         placeholder="https://docs.google.com/spreadsheets/d/...",
                                         default=get_setting(cog.svs_conn, guild_id, "sheet_url"))
        self.add_item(self.link)

    async def on_submit(self, interaction: discord.Interaction):
        await self.cog.link_entered(interaction, self.link.value, self.back)


class SheetSettingsView(LeaderView):
    def __init__(self, cog, guild_id: int, back, page: int = 0, notice: str | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.back, self.notice = back, notice
        self.url = get_setting(cog.svs_conn, guild_id, "sheet_url")
        self.mode = cog.current_mode(guild_id)
        self.mapping = load_mapping(cog.svs_conn, guild_id)
        self.headers = sheet_headers(cog.sheet_text.get(guild_id))
        self.keys = mapping_keys(cog.svs_conn, guild_id, self.mode)
        self.pages = -(-len(self.keys) // SELECTS_PER_PAGE)
        self.page = min(page, self.pages - 1)
        selects = self.add_selects() if self.url else 0
        for row, buttons in enumerate(balanced_rows(self.button_specs(), BUTTONS_PER_ROW), start=selects):
            for label, emoji, callback, style, disabled in buttons:
                self.add_button(label, emoji, callback, row, disabled=disabled, style=style)

    def add_selects(self) -> int:
        start = self.page * SELECTS_PER_PAGE
        shown = self.keys[start:start + SELECTS_PER_PAGE]
        for row, (key, label) in enumerate(shown):
            self.add_item(self.column_select(key, label, row))
        return len(shown)

    def button_specs(self) -> list[tuple]:
        secondary = discord.ButtonStyle.secondary
        if self.url:
            specs = [("Previous", theme.prevIcon, self.previous_clicked, secondary, self.page == 0),
                     ("Next", theme.nextIcon, self.next_clicked, secondary, self.page >= self.pages - 1),
                     ("Change Link", theme.linkIcon, self.link_clicked, secondary, False),
                     ("Remove Sheet", theme.trashIcon, self.remove_clicked, discord.ButtonStyle.danger, False)]
        else:
            specs = [("Set Link", theme.linkIcon, self.link_clicked, discord.ButtonStyle.success, False)]
        if self.back is not None:
            specs.append(("Back", theme.backIcon, self.back_clicked, discord.ButtonStyle.primary, False))
        return specs

    def column_select(self, key: str, label: str, row: int) -> discord.ui.Select:
        headers = self.headers[:MAX_HEADER_OPTIONS]
        chosen = mapped_column(self.mapping, key)
        picked = headers.index(chosen) if chosen in headers else None
        options = [discord.SelectOption(label=_option_label(label, header), value=str(index), default=index == picked)
                   for index, header in enumerate(headers)]
        options.append(discord.SelectOption(label=_option_label(label, NOT_IN_SHEET_LABEL), value=NOT_IN_SHEET,
                                            default=picked is None))
        select = discord.ui.Select(placeholder=f"{label} column…", options=options, row=row)

        async def chosen_callback(interaction: discord.Interaction):
            await self.column_chosen(interaction, key, interaction.data["values"][0])
        select.callback = chosen_callback
        return select

    def help_lines(self) -> list[str]:
        if not self.url:
            lines = [f"{theme.linkIcon} **Set Link**", "└ Paste the link of the Google Sheet with the form answers."]
        else:
            lines = [
                "Each list picks the sheet column for one detail. Pick **Not in the sheet** when the form "
                "doesn't ask for it.",
                f"{theme.prevIcon} **Previous** {theme.nextIcon} **Next**", "└ Show the other columns to map.",
                f"{theme.linkIcon} **Change Link**", "└ Use a different sheet.",
                f"{theme.trashIcon} **Remove Sheet**", "└ Stop importing from this sheet. Imported sign-ups stay.",
            ]
        if self.back is not None:
            lines += [f"{theme.backIcon} **Back**", "└ Returns to the Leaders' Panel."]
        return lines

    def mapping_lines(self) -> list[str]:
        lines = [f"**Sheet:** {self.url}", mapping_status(self.mapping, self.mode),
                 f"Page {self.page + 1} of {self.pages}"]
        if len(self.headers) > MAX_HEADER_OPTIONS:
            lines.append(f"The sheet has {len(self.headers)} columns, the lists show the first {MAX_HEADER_OPTIONS}.")
        slots = self.cog.post().day_slots(self.guild_id) if self.mode == "fcfs" else None
        return lines + ["", "**Preview**", *preview_lines(self.cog.sheet_text.get(self.guild_id), self.mapping, slots)]

    def build_embed(self) -> discord.Embed:
        lines = [f"{theme.warnIcon} {self.notice}", ""] if self.notice else []
        lines += [SETTINGS_INTRO, "", SHARE_LINE, PRIVACY_LINE, ""]
        if self.url:
            lines += [*self.mapping_lines(), ""]
        lines += self.help_lines()
        return discord.Embed(title=SETTINGS_TITLE, description=fit_lines(lines), color=theme.emColor1)

    async def show(self, interaction: discord.Interaction, page: int, notice: str | None = None):
        await show_view(interaction, SheetSettingsView(self.cog, self.guild_id, self.back, page, notice))

    async def column_chosen(self, interaction: discord.Interaction, key: str, value: str):
        column = None if value == NOT_IN_SHEET else self.headers[int(value)]
        store_column(self.cog.svs_conn, self.guild_id, key, column)
        await self.show(interaction, self.page)

    async def previous_clicked(self, interaction: discord.Interaction):
        await self.show(interaction, self.page - 1)

    async def next_clicked(self, interaction: discord.Interaction):
        await self.show(interaction, self.page + 1)

    async def link_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(SheetLinkModal(self.cog, self.guild_id, self.back))

    async def remove_clicked(self, interaction: discord.Interaction):
        await interaction.response.defer()
        confirm = RemoveSheetConfirmView(self.cog, self.guild_id, interaction, self.back)
        await interaction.followup.send(embed=confirm.build_embed(), view=confirm, ephemeral=True)


class RemoveSheetConfirmView(LeaderConfirmView):
    def __init__(self, cog, guild_id: int, parent: discord.Interaction, back):
        super().__init__(cog, parent, back, "Remove Sheet", discord.ButtonStyle.danger)
        self.guild_id = guild_id

    def build_embed(self) -> discord.Embed:
        text = ("The bot stops reading the Google Sheet and forgets the column choices. "
                "Sign-ups that were already imported stay.")
        return discord.Embed(title=f"{theme.warnIcon} Remove the sheet?", description=text, color=theme.emColor1)

    async def confirm(self, interaction: discord.Interaction):
        await self.dismiss(interaction)
        await self.cog.remove_sheet(self.guild_id)
        await self.update_parent(SheetSettingsView(self.cog, self.guild_id, self.back, notice=SHEET_REMOVED),
                                 "Google Sheet import: could not update the settings screen after removing the sheet")


class SheetProblemsView(LeaderView):
    def __init__(self, cog, back):
        super().__init__(cog, timeout=menu_timeout())
        self.back = back
        self.add_button("Back", theme.backIcon, self.back_clicked, 0, style=discord.ButtonStyle.primary)


def edits_in_place(interaction: discord.Interaction, back) -> bool:
    return back is not None or is_private(interaction)


async def defer_screen(interaction: discord.Interaction, back) -> None:
    if edits_in_place(interaction, back):
        await interaction.response.defer()
    else:
        await interaction.response.defer(ephemeral=True, thinking=True)


class MinisterSheet(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.session_factory = aiohttp.ClientSession
        self.sheet_text: dict[int, str | None] = {}
        self.sheet_problem: dict[int, WarnOnce] = {}
        self.import_lock = asyncio.Lock()

    @property
    def svs_conn(self) -> sqlite3.Connection:
        return self.post().svs_conn

    @property
    def users_conn(self) -> sqlite3.Connection:
        return self.post().users_conn

    async def cog_load(self):
        self.sheet_loop.start()

    async def cog_unload(self):
        self.sheet_loop.cancel()

    def post(self):
        return self.bot.get_cog("MinisterPost")

    def leaders(self):
        return self.bot.get_cog("MinisterLeaders")

    def current_mode(self, guild_id: int) -> str:
        return self.post().current_mode(guild_id)

    def problem_for(self, guild_id: int) -> WarnOnce:
        return self.sheet_problem.setdefault(
            guild_id, WarnOnce("Google Sheet import: {detail}, keeping the previous sign-ups",
                               "Google Sheet import: the sheet can be read again"))

    async def check_leader(self, interaction: discord.Interaction) -> bool:
        return await self.leaders().check_leader(interaction)

    @tasks.loop(minutes=SYNC_MINUTES)
    async def sheet_loop(self):
        await self.sheet_tick(utc_now())

    @sheet_loop.before_loop
    async def before_sheet_loop(self):
        await self.bot.wait_until_ready()

    async def sheet_tick(self, now: datetime):
        for guild_id in configured_guilds(self.svs_conn):
            try:
                if self.sync_due(guild_id, now):
                    await self.run_import(guild_id, now)
            except (discord.HTTPException, asyncio.TimeoutError) as e:
                logger.warning(f"Google Sheet import hit a Discord problem, it runs again in {SYNC_MINUTES} minutes: {e}")
            except Exception as e:
                logger.error(f"Google Sheet import failed: {type(e).__name__}: {e}")

    def sync_due(self, guild_id: int, now: datetime) -> bool:
        if not get_setting(self.svs_conn, guild_id, "sheet_url") or self.current_mode(guild_id) not in SIGNUP_MODES:
            return False
        return any(not self.post().day_state(guild_id, day, now).closed for day in DAYS)

    async def fetch_sheet(self, guild_id: int) -> str:
        url = export_url(get_setting(self.svs_conn, guild_id, "sheet_url") or "")
        if url is None:
            raise SheetUnavailable(NO_SHEET)
        try:
            async with self.session_factory(timeout=aiohttp.ClientTimeout(total=FETCH_TIMEOUT_SECONDS)) as session:
                async with session.get(url, allow_redirects=True) as response:
                    return await read_sheet(response)
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            raise SheetUnavailable(SHARE_HINT, f"could not download the sheet ({type(e).__name__})") from e

    async def load_sheet(self, guild_id: int) -> str | None:
        try:
            self.sheet_text[guild_id] = await self.fetch_sheet(guild_id)
        except SheetUnavailable as e:
            self.problem_for(guild_id).note(e.detail)
            return e.hint
        self.problem_for(guild_id).note(None)
        return None

    async def run_import(self, guild_id: int, now: datetime | None = None) -> ImportReport:
        async with self.import_lock:
            now = now or utc_now()
            mode = self.current_mode(guild_id)
            if mode not in SIGNUP_MODES:
                return ImportReport(error=SIGNUPS_OFF)
            mapping = load_mapping(self.svs_conn, guild_id)
            if missing_columns(mapping, mode):
                return ImportReport(error=mapping_status(mapping, mode))
            error = await self.load_sheet(guild_id)
            if error is not None:
                return ImportReport(error=error)
            return await self.import_text(guild_id, self.sheet_text.get(guild_id), mapping, mode, now)

    async def import_text(self, guild_id: int, text: str, mapping: dict, mode: str, now: datetime) -> ImportReport:
        async with CYCLE_LOCK:
            slots = self.post().day_slots(guild_id)
            names: dict[str, str] = {}
            rows, problems = parse_rows(text, mapping, slots if mode == "fcfs" else None, now=now, names=names)
            closed = {day: self.post().day_state(guild_id, day, now).closed for day in DAYS}
            run = ImportRun(users_conn=self.users_conn, guild_id=guild_id, slots=slots, problems=problems,
                            names=names, closed=closed.__getitem__, started=cycle_start(self.svs_conn, guild_id))
            open_registration = get_setting(self.svs_conn, guild_id, "open_registration") == "1"
            count = import_rows(self.svs_conn, rows, mode, open_registration, run)
        await self.publish_changes(run)
        return ImportReport(count, len(problem_rows(self.svs_conn, guild_id)), before_cycle=run.before_cycle)

    async def publish_changes(self, run: ImportRun):
        post = self.post()
        for change in run.changes:
            await post.record_history(run.guild_id, SHEET_ACTOR, change.day, change.fid, change.alliance,
                                      change.old_time, change.new_time)
        lines = import_log_lines(run, post.log_line)
        if lines:
            await post.send_log(run.guild_id, "Google Sheet import", fit_lines(lines), SHEET_ACTOR, "From", "emColor1")
        await post.refresh_days(run.guild_id, [day for day in DAYS if day in run.changed_days])

    async def open_settings(self, interaction: discord.Interaction, back):
        guild_id = interaction.guild.id
        if not get_setting(self.svs_conn, guild_id, "sheet_url"):
            await interaction.response.send_modal(SheetLinkModal(self, guild_id, back))
            return
        await defer_screen(interaction, back)
        await self.show_settings_after_defer(interaction, back)

    async def show_settings_after_defer(self, interaction: discord.Interaction, back):
        guild_id = interaction.guild.id
        notice = await self.load_sheet(guild_id)
        view = SheetSettingsView(self, guild_id, back, notice=notice)
        await interaction.edit_original_response(content=None, embed=view.build_embed(), view=view)

    async def link_entered(self, interaction: discord.Interaction, text: str, back):
        guild_id = interaction.guild.id
        if export_url(text) is None:
            view = SheetSettingsView(self, guild_id, back, notice=LINK_REFUSED)
            await show_privately(interaction, view.build_embed(), view, edits_in_place(interaction, back))
            return
        had_sheet = bool(get_setting(self.svs_conn, guild_id, "sheet_url"))
        set_setting(self.svs_conn, guild_id, "sheet_url", text.strip())
        await defer_screen(interaction, back)
        await self.show_settings_after_defer(interaction, back)
        if not had_sheet:
            await self.leaders().refresh_panel(guild_id)

    async def remove_sheet(self, guild_id: int):
        set_setting(self.svs_conn, guild_id, "sheet_url", None)
        set_setting(self.svs_conn, guild_id, "sheet_mapping", None)
        self.sheet_text.pop(guild_id, None)
        await self.leaders().refresh_panel(guild_id)

    async def import_from_panel(self, interaction: discord.Interaction, back):
        await defer_screen(interaction, back)
        report = await self.forced_import(interaction.guild.id)
        icon = theme.warnIcon if report.failed else theme.verifiedIcon
        if back is None:
            embed = discord.Embed(title=f"{theme.importIcon} Import Now", description=f"{icon} {report.text()}",
                                  color=theme.emColor1)
            await interaction.edit_original_response(content=None, embed=embed, view=None)
            return
        view = LeaderDaysView(self.leaders(), interaction.guild.id, back, report.text(), icon)
        await interaction.edit_original_response(content=None, embed=view.build_embed(), view=view)

    async def forced_import(self, guild_id: int) -> ImportReport:
        if not get_setting(self.svs_conn, guild_id, "sheet_url"):
            return ImportReport(error=NO_SHEET)
        try:
            return await self.run_import(guild_id)
        except Exception as e:
            logger.error(f"Google Sheet import from the leaders' panel failed: {type(e).__name__}: {e}")
            return ImportReport(error=IMPORT_FAILED)

    async def show_problems(self, interaction: discord.Interaction, back):
        view = None if back is None else SheetProblemsView(self, back)
        await show_privately(interaction, problems_embed(self.svs_conn, interaction.guild.id), view,
                             edits_in_place(interaction, back))


async def setup(bot):
    await bot.add_cog(MinisterSheet(bot))
