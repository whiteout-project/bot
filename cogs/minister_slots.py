import json
import re
import sqlite3
from typing import NamedTuple

from .minister_points import POINTS_LABEL
from .minister_schedule import LEADER_SOURCE
from .minister_signup import (
    advanced_scoring, book_slot, booked_time, free_slot, get_fields, known_players, member_alliance, parse_player_id,
    player_tag, set_draft_time, upsert_player, usual_slot,
)
from .minister_suggest import rank_key, suggest

FREE_SLOT = "-"


class PublishPlan(NamedTuple):
    placements: list[tuple[int, str]]
    kept: list[tuple[int, str]]
    flagged: list[tuple[int, str]]
    cleared: list[int]


class Change(NamedTuple):
    fid: int
    old_time: str | None
    new_time: str | None


class SlotEntry(NamedTuple):
    fid: int
    time: str
    draft: bool
    locked: bool
    applicant: bool = False


class SlotTaken(Exception):
    pass


def rank_label(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> str | None:
    if advanced_scoring(conn, guild_id, appointment_type):
        return POINTS_LABEL
    return next((field["label"] for field in get_fields(conn, guild_id, appointment_type) if field["rank_by"]), None)


def application_rows(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> list[dict]:
    cursor = conn.execute(
        """SELECT fid, window_from, window_until, field_values, submitted_at, draft_time, locked
           FROM minister_applications WHERE guild_id = ? AND appointment_type = ?""",
        (guild_id, appointment_type),
    )
    columns = [c[0] for c in cursor.description]
    rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
    label = rank_label(conn, guild_id, appointment_type)
    for row in rows:
        row["values"] = json.loads(row.pop("field_values") or "{}")
    return sorted(rows, key=lambda row: rank_key(row["values"].get(label), row["submitted_at"]))


def _appointments(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> dict[int, str]:
    return dict(conn.execute(
        "SELECT fid, time FROM appointments WHERE guild_id = ? AND appointment_type = ?",
        (guild_id, appointment_type),
    ))


def _plan(rows: list[dict], booked: dict[int, str]) -> PublishPlan:
    drafts = [(row["fid"], row["draft_time"]) for row in rows]
    applicants = {fid for fid, _ in drafts}
    taken = {time for fid, time in booked.items() if fid not in applicants}
    placements, clashed = [], []
    for fid, time in drafts:
        if time and time in taken:
            clashed.append((fid, time))
        elif time:
            placements.append((fid, time))
            taken.add(time)
    kept, flagged = [], []
    for fid, draft in clashed:
        old = booked.get(fid)
        if old and old not in taken:
            kept.append((fid, old))
            taken.add(old)
        else:
            flagged.append((fid, old or draft))
    cleared = [fid for fid, time in drafts if not time and fid in booked]
    return PublishPlan(placements, kept, flagged, cleared)


def publish_plan(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> PublishPlan:
    return _plan(application_rows(conn, guild_id, appointment_type), _appointments(conn, guild_id, appointment_type))


def apply_publish(conn: sqlite3.Connection, guild_id: int, appointment_type: str, users_conn: sqlite3.Connection
                  ) -> PublishPlan:
    rows = application_rows(conn, guild_id, appointment_type)
    plan = _plan(rows, _appointments(conn, guild_id, appointment_type))
    kept = {fid for fid, _ in plan.kept}
    applicants = [row["fid"] for row in rows]
    with conn:
        conn.executemany(
            "DELETE FROM appointments WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
            [(guild_id, fid, appointment_type) for fid in applicants if fid not in kept],
        )
        for fid, time in plan.placements:
            alliance = member_alliance(users_conn, fid)
            conn.execute(
                """INSERT INTO appointments
                   (guild_id, fid, appointment_type, time, alliance, alliance_tag, source)
                   VALUES (?, ?, ?, ?, ?, ?, 'apply')""",
                (guild_id, fid, appointment_type, time, alliance, player_tag(conn, fid)),
            )
        conn.executemany(
            """UPDATE minister_applications SET flagged_time = ?
               WHERE guild_id = ? AND fid = ? AND appointment_type = ?""",
            [(None, guild_id, fid, appointment_type) for fid, _ in plan.placements + plan.kept]
            + [(time, guild_id, fid, appointment_type) for fid, time in plan.flagged],
        )
    return plan


def suggest_draft(conn: sqlite3.Connection, guild_id: int, appointment_type: str, slots: list[str]
                  ) -> tuple[dict[int, str], list[int]]:
    rows = application_rows(conn, guild_id, appointment_type)
    label = rank_label(conn, guild_id, appointment_type)
    applicants = [{"fid": row["fid"], "score": row["values"].get(label), "submitted_at": row["submitted_at"] or "",
                   "window_from": row["window_from"], "window_until": row["window_until"],
                   "usual": usual_slot(conn, guild_id, row["fid"], appointment_type),
                   "locked_time": row["draft_time"] if row["locked"] else None}
                  for row in rows]
    fids = {row["fid"] for row in rows}
    taken = {time: fid for fid, time in _appointments(conn, guild_id, appointment_type).items() if fid not in fids}
    placements, didnt_fit = suggest(slots, applicants, taken)
    with conn:
        conn.executemany(
            """UPDATE minister_applications SET draft_time = ?
               WHERE guild_id = ? AND fid = ? AND appointment_type = ?""",
            [(placements.get(ap["fid"]), guild_id, ap["fid"], appointment_type)
             for ap in applicants if not ap["locked_time"]],
        )
    return placements, didnt_fit


def is_applicant(conn: sqlite3.Connection, guild_id: int, fid: int, appointment_type: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM minister_applications WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
        (guild_id, fid, appointment_type),
    ).fetchone()
    return row is not None


def board(conn: sqlite3.Connection, guild_id: int, appointment_type: str, mode: str) -> dict[str, SlotEntry]:
    booked = _appointments(conn, guild_id, appointment_type)
    applicants = {row["fid"]: row for row in application_rows(conn, guild_id, appointment_type)} if mode == "apply" else {}
    entries = {}
    for fid, time in booked.items():
        row = applicants.get(fid)
        entries.setdefault(time, SlotEntry(fid, time, False, bool(row and row["locked"]), row is not None))
    for fid, row in applicants.items():
        if fid not in booked and row["draft_time"]:
            entries.setdefault(row["draft_time"], SlotEntry(fid, row["draft_time"], True, bool(row["locked"]), True))
    return entries


def _time_owners(conn: sqlite3.Connection, guild_id: int, appointment_type: str, time: str) -> set[int]:
    rows = conn.execute(
        "SELECT fid FROM appointments WHERE guild_id = ? AND appointment_type = ? AND time = ?",
        (guild_id, appointment_type, time),
    )
    return {row[0] for row in rows}


def _place(conn: sqlite3.Connection, guild_id: int, appointment_type: str, entry: SlotEntry, time: str,
           swapping_with: int | None = None) -> list[Change]:
    if _time_owners(conn, guild_id, appointment_type, time) - {entry.fid, swapping_with}:
        raise SlotTaken(time)
    if entry.draft:
        set_draft_time(conn, guild_id, entry.fid, appointment_type, time)
        return []
    conn.execute(
        "UPDATE appointments SET time = ? WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
        (time, guild_id, entry.fid, appointment_type),
    )
    set_draft_time(conn, guild_id, entry.fid, appointment_type, time)
    return [Change(entry.fid, entry.time, time)]


def move_entry(conn: sqlite3.Connection, guild_id: int, appointment_type: str, entry: SlotEntry, time: str
               ) -> list[Change]:
    with conn:
        return _place(conn, guild_id, appointment_type, entry, time)


def swap_entries(conn: sqlite3.Connection, guild_id: int, appointment_type: str, first: SlotEntry, second: SlotEntry
                 ) -> list[Change]:
    with conn:
        changes = _place(conn, guild_id, appointment_type, first, second.time, swapping_with=second.fid)
        return changes + _place(conn, guild_id, appointment_type, second, first.time, swapping_with=first.fid)


def remove_entry(conn: sqlite3.Connection, guild_id: int, appointment_type: str, entry: SlotEntry) -> list[Change]:
    free_slot(conn, guild_id, entry.fid, appointment_type)
    return [] if entry.draft else [Change(entry.fid, entry.time, None)]


def toggle_lock(conn: sqlite3.Connection, guild_id: int, appointment_type: str, fid: int) -> bool:
    with conn:
        conn.execute(
            """UPDATE minister_applications SET locked = 1 - COALESCE(locked, 0)
               WHERE guild_id = ? AND fid = ? AND appointment_type = ?""",
            (guild_id, fid, appointment_type),
        )
    row = conn.execute(
        "SELECT locked FROM minister_applications WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
        (guild_id, fid, appointment_type),
    ).fetchone()
    return bool(row and row[0])


def leader_book(conn: sqlite3.Connection, guild_id: int, users_conn: sqlite3.Connection, appointment_type: str,
                fid: int, time: str, mode: str, tag: str | None) -> list[Change] | None:
    applicant = mode == "apply" and is_applicant(conn, guild_id, fid, appointment_type)
    old = booked_time(conn, guild_id, fid, appointment_type)
    if applicant and old is None:
        if _time_owners(conn, guild_id, appointment_type, time) - {fid}:
            return None
        with conn:
            set_draft_time(conn, guild_id, fid, appointment_type, time)
        return []
    if not book_slot(conn, guild_id, fid, appointment_type, time, tag, member_alliance(users_conn, fid), LEADER_SOURCE):
        return None
    return [Change(fid, old, time)]


def fill_entries(text: str) -> list[str]:
    return [entry for entry in re.split(r"[\s,;]+", text.strip()) if entry]


def _fill_problem(entry: str, fid: int | None, seen: set[int], names: dict) -> str | None:
    if entry == FREE_SLOT:
        return None
    if fid is None:
        return f"`{entry}` isn't a player ID."
    if fid in seen:
        return f"`{entry}` is in the list more than once."
    if names[fid][0] is None:
        return f"`{entry}` isn't a player the bot knows. Add them once with **Edit Slots → Add Player**."
    return None


def plan_fill(conn: sqlite3.Connection, users_conn: sqlite3.Connection, text: str, slots: list[str]
              ) -> tuple[list[tuple[int, str]], list[str]]:
    entries = fill_entries(text)
    fids = [None if entry == FREE_SLOT else parse_player_id(entry) for entry in entries]
    names = known_players(conn, users_conn, [fid for fid in fids if fid is not None])
    problems, placements, seen = [], [], set()
    if len(entries) > len(slots):
        problems.append(f"The list has {len(entries)} entries, but the day only has {len(slots)} slots.")
    for entry, fid, slot in zip(entries, fids, slots + [None] * len(entries)):
        problem = _fill_problem(entry, fid, seen, names)
        if problem:
            problems.append(problem)
        elif fid is not None:
            placements.append((fid, slot))
        if fid is not None:
            seen.add(fid)
    if not problems and not placements:
        problems.append("The list has no player IDs.")
    return placements, problems


def apply_fill(conn: sqlite3.Connection, guild_id: int, users_conn: sqlite3.Connection, appointment_type: str,
               placements: list[tuple[int, str]]) -> list[Change]:
    old = {fid: (time, tag) for fid, time, tag in conn.execute(
        "SELECT fid, time, alliance_tag FROM appointments WHERE guild_id = ? AND appointment_type = ?",
        (guild_id, appointment_type))}
    new = dict(placements)
    with conn:
        conn.execute(
            "DELETE FROM appointments WHERE guild_id = ? AND appointment_type = ?",
            (guild_id, appointment_type),
        )
        conn.executemany(
            """INSERT INTO appointments
               (guild_id, fid, appointment_type, time, alliance, alliance_tag, source)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            [(guild_id, fid, appointment_type, time, member_alliance(users_conn, fid),
              old[fid][1] if fid in old and old[fid][1] else player_tag(conn, fid), LEADER_SOURCE)
             for fid, time in placements])
        conn.execute(
            """UPDATE minister_applications SET draft_time = NULL, flagged_time = NULL
               WHERE guild_id = ? AND appointment_type = ?""",
            (guild_id, appointment_type),
        )
        conn.executemany(
            """UPDATE minister_applications SET draft_time = ?
               WHERE guild_id = ? AND fid = ? AND appointment_type = ?""",
            [(time, guild_id, fid, appointment_type) for fid, time in placements],
        )
    removed = [Change(fid, time, None) for fid, (time, _) in old.items() if fid not in new]
    return removed + [Change(fid, old.get(fid, (None,))[0], time) for fid, time in placements
                      if old.get(fid, (None,))[0] != time]


def move_link(conn: sqlite3.Connection, fid: int, discord_id: int) -> None:
    with conn:
        conn.execute("UPDATE minister_players SET discord_id = NULL WHERE discord_id = ? AND fid != ?", (discord_id, fid))
    upsert_player(conn, fid, discord_id=discord_id)
