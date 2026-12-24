"""No-Shows: alliance-wide registered-no-show ranking for Foundry / Canyon Clash."""
import asyncio
import csv
import io
import sqlite3
from datetime import date, timedelta

import discord

from . import ui_v2
from .alliance_discipline import DisciplineLogView, active_counts
from .attendance import id_text
from .attendance_ocr_parsers import MANUAL_EVENT_KEYS
from .bear_track import _isolate_rtl, _ltr_line
from .pimp_my_bot import theme, menu_timeout, count_text

_ATT_DB = "db/attendance.sqlite"
_USERS_DB = "db/users.sqlite"

# attendance_sessions stores internal event keys; the UI shows the labels below.
NO_SHOW_EVENT_TYPES = ["foundry_battle", "canyon_clash"]
_EVENT_LABEL_BY_KEY = {"foundry_battle": "Foundry", "canyon_clash": "Canyon Clash"}

# What the list's event and period dropdowns offer.
_EVENT_STATES = [tuple(NO_SHOW_EVENT_TYPES)] + [(e,) for e in NO_SHOW_EVENT_TYPES]
_EVENT_LABELS = ["All events"] + [_EVENT_LABEL_BY_KEY[e] for e in NO_SHOW_EVENT_TYPES]
_WINDOW_STATES = [90, 30, None]
_WINDOW_LABELS = {90: "Last 90 days", 30: "Last 30 days", None: "All time"}


def _window_start(days: int | None) -> str | None:
    return None if days is None else (date.today() - timedelta(days=days)).isoformat()


def _format_rank_line(rank, r):
    """One ranked list line; RTL names are isolated so they can't reorder the stats."""
    name = _isolate_rtl(r.get("display_name") or r["name"])
    marker = " · former" if r.get("left_alliance") else ""
    return _ltr_line(
        f"**{rank}.** {name}{marker}{id_text(r['fid'])} · **{count_text(r['no_shows'], 'no-show')}** "
        f"({int(r['rate'] * 100)}%) · {r['attended']} attended · {r['excused']} excused"
    )


def _stored_event_types(event_types):
    """OCR keys plus the manual-marking labels that mean the same event."""
    return [*event_types, *(label for label, key in MANUAL_EVENT_KEYS.items() if key in event_types)]


# Manual sessions have no attendance_sessions row; OCR ones are skipped until results are in.
def _closed_records(alliance_id, event_types, since_date, player_id=None):
    """Present/absent records of closed sessions, one dict per record, newest first."""
    stored = _stored_event_types(event_types)
    placeholders = ",".join("?" for _ in stored)
    sql = (
        "SELECT ar.session_id, ar.player_id, ar.player_name, "
        "COALESCE(s.event_type, ar.event_type) AS et, "
        "COALESCE(s.event_date, ar.event_date) AS ed, "
        "ar.status, ar.excused, ar.excused_reason "
        "FROM attendance_records ar "
        "LEFT JOIN attendance_sessions s ON s.session_id = ar.session_id "
        "WHERE ar.alliance_id = ? AND COALESCE(s.awaiting_result, 0) = 0 "
        f"AND et IN ({placeholders}) AND ar.status IN ('present', 'absent') "
        "AND (? IS NULL OR ed >= ?) AND (? IS NULL OR ar.player_id = ?) "
        "ORDER BY ed DESC"
    )
    params = [alliance_id, *stored, since_date, since_date, player_id, player_id]
    with sqlite3.connect(_ATT_DB, timeout=30.0) as conn:
        rows = conn.execute(sql, params).fetchall()
    return [{"session_id": sid, "player_id": pid, "name": name,
             "event_type": MANUAL_EVENT_KEYS.get(et, et), "event_date": (ed or "")[:10],
             "status": status, "excused": bool(exc), "reason": reason}
            for sid, pid, name, et, ed, status, exc, reason in rows]


def _event_day(rec):
    """Both legions of one event day share this key, so a player counts once per event."""
    return str(rec["player_id"]), rec["event_type"], rec["event_date"]


def _tally_events(records):
    """Per player: attended if present in any legion, else one no-show unless every absence is excused."""
    days = {}
    for rec in records:
        days.setdefault(_event_day(rec), []).append(rec)
    totals = {}
    for (pid, _et, _ed), recs in days.items():
        t = totals.setdefault(pid, {"name": "", "attended": 0, "no_shows": 0, "excused": 0})
        t["name"] = max(t["name"], *(r["name"] or "" for r in recs))
        if any(r["status"] == "present" for r in recs):
            t["attended"] += 1
        elif all(r["excused"] for r in recs):
            t["excused"] += 1
        else:
            t["no_shows"] += 1
    return totals


def compute_no_shows(alliance_id, event_types, since_date=None, min_events=3):
    """Ranked per-player no-show aggregates over closed sessions of the given event types."""
    if not event_types:
        return []
    totals = _tally_events(_closed_records(alliance_id, event_types, since_date))
    out = []
    for player_id, t in totals.items():
        tracked = t["attended"] + t["no_shows"] + t["excused"]
        if tracked < min_events:
            continue
        denom = t["attended"] + t["no_shows"]
        rate = (t["no_shows"] / denom) if denom else 0.0
        try:
            fid = int(player_id)
        except (TypeError, ValueError):
            continue
        out.append({"fid": fid, "name": t["name"] or str(fid), "attended": t["attended"],
                    "no_shows": t["no_shows"], "excused": t["excused"], "tracked": tracked,
                    "rate": rate})
    out.sort(key=lambda r: (-r["no_shows"], -r["rate"], r["name"].lower()))
    return out


def player_no_show_incidents(alliance_id, player_id, event_types, since_date=None):
    """One player's absences for the excuse drill-down, minus days they attended in the other legion."""
    if not event_types:
        return []
    records = _closed_records(alliance_id, event_types, since_date, player_id)
    attended = {_event_day(r) for r in records if r["status"] == "present"}
    return [r for r in records if r["status"] == "absent" and _event_day(r) not in attended]


def set_excused(session_id, player_id, excused, reason=None):
    """Flag or clear excused on one absence row."""
    with sqlite3.connect(_ATT_DB, timeout=30.0) as conn:
        conn.execute(
            "UPDATE attendance_records SET excused = ?, excused_reason = ? "
            "WHERE session_id = ? AND player_id = ?",
            (1 if excused else 0, reason if excused else None, session_id, player_id),
        )
        conn.commit()


def _enrich_names(rows, alliance_id):
    """Attach current nickname + alliance-membership flag from users.sqlite.
    Cross-DB, so it stays in the view layer rather than compute_no_shows."""
    if not rows:
        return rows
    fids = [r["fid"] for r in rows]
    nick_by_fid = {}
    current = set()
    try:
        with sqlite3.connect(_USERS_DB, timeout=30.0) as conn:
            placeholders = ",".join("?" * len(fids))
            for fid, nick, alliance in conn.execute(
                f"SELECT fid, nickname, alliance FROM users WHERE fid IN ({placeholders})",
                fids,
            ).fetchall():
                nick_by_fid[fid] = nick or ""
                if str(alliance) == str(alliance_id):
                    current.add(fid)
    except sqlite3.OperationalError:
        pass
    for r in rows:
        r["display_name"] = nick_by_fid.get(r["fid"]) or r["name"]
        r["left_alliance"] = r["fid"] not in current
    return rows


def _load_rows(alliance_id, event_types, since_date, min_events):
    """Compute + enrich in one thread hop since the second step depends on the first."""
    rows = compute_no_shows(alliance_id, event_types, since_date, min_events)
    return _enrich_names(rows, alliance_id)


# ── list view ────────────────────────────────────────────────────────────

class NoShowsView(ui_v2.MenuLayout):
    """The alliance's no-shows, most first. Pick a player to excuse one."""

    PAGE_SIZE = 15

    def __init__(self, cog, user_id, alliance_id, alliance_name):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self._event_idx = 0
        self._window_idx = 0
        self.min_events = 3
        self.page = 0
        self.rows = []

    @property
    def event_types(self):
        return list(_EVENT_STATES[self._event_idx])

    @property
    def window_days(self):
        return _WINDOW_STATES[self._window_idx]

    async def reload(self, interaction: discord.Interaction):
        self.rows = await asyncio.to_thread(
            _load_rows, self.alliance_id, self.event_types, _window_start(self.window_days), self.min_events)
        await self._go(interaction, self.page)

    async def _go(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    def _build(self):
        pages = max(1, -(-len(self.rows) // self.PAGE_SIZE))
        self.page = min(self.page, pages - 1)
        first = self.page * self.PAGE_SIZE
        shown = self.rows[first:first + self.PAGE_SIZE]
        events = [discord.SelectOption(label=name, value=str(n),
                                       default=n == self._event_idx) for n, name in enumerate(_EVENT_LABELS)]
        windows = [discord.SelectOption(label=_WINDOW_LABELS[days], value=str(n), default=n == self._window_idx)
                   for n, days in enumerate(_WINDOW_STATES)]
        players = [discord.SelectOption(
            label=r["display_name"][:100], value=str(r["fid"]),
            description=f"{count_text(r['no_shows'], 'no-show')} · {r['attended']} attended · ID {r['fid']}")
            for r in shown]
        lines = [_format_rank_line(n, r) for n, r in enumerate(shown, first + 1)]
        self.show(
            ui_v2.header(theme.deniedIcon, f"No-Shows · {self.alliance_name}"),
            ui_v2.note(f"Most no-shows first, for players with {self.min_events} or more events."),
            ui_v2.select("Pick an event", events, self._on_event),
            ui_v2.select("Pick a period", windows, self._on_window),
            ui_v2.separator(),
            ui_v2.listing(lines, "more", 3000) if lines else ui_v2.text(f"{theme.verifiedIcon} No no-shows here."),
            *ui_v2.pager(self.page, pages, lambda i: self._go(i, self.page - 1), lambda i: self._go(i, self.page + 1)),
            *([ui_v2.select("Pick a player to review", players, self._on_player)] if players else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Export CSV", self._export_csv, emoji=theme.exportIcon, disabled=not self.rows)))

    async def _on_event(self, interaction: discord.Interaction):
        self._event_idx, self.page = int(interaction.data["values"][0]), 0
        await self.reload(interaction)

    async def _on_window(self, interaction: discord.Interaction):
        self._window_idx, self.page = int(interaction.data["values"][0]), 0
        await self.reload(interaction)

    async def _on_player(self, interaction: discord.Interaction):
        fid = int(interaction.data["values"][0])
        name = next(r["display_name"] for r in self.rows if r["fid"] == fid)
        await PlayerExcuseView(self, fid, name).refresh(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_attendance_hub(interaction, self.alliance_id)

    async def _export_csv(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["FID", "Name", "No-Shows", "Attended", "Excused", "Tracked", "No-Show Rate %"])
        for r in self.rows:
            w.writerow([r["fid"], r["display_name"], r["no_shows"], r["attended"],
                        r["excused"], r["tracked"], round(r["rate"] * 100)])
        file = discord.File(io.BytesIO(buf.getvalue().encode("utf-8")), filename=f"no_shows_{self.alliance_id}.csv")
        try:
            await interaction.user.send(file=file)
            await ui_v2.tell(interaction, f"{theme.verifiedIcon} The file is in your DMs.")
        except discord.Forbidden:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Your DMs are closed. Allow DMs from this server "
                                          "and try again.")


# ── excuse drill-down ──────────────────────────────────────────────────────

def _incident_label(incident: dict, separator: str = " ") -> str:
    event = _EVENT_LABEL_BY_KEY.get(incident["event_type"], incident["event_type"])
    return f"{event}{separator}{incident['event_date']}"


def _incident_status(incident: dict) -> str:
    if not incident["excused"]:
        return "Counted as a no-show"
    return f"Excused: {incident['reason']}" if incident["reason"] else "Excused"


class ExcuseReasonModal(discord.ui.Modal, title="Excuse No-Show"):
    def __init__(self, parent_view, session_id):
        super().__init__()
        self.parent_view = parent_view
        self.session_id = session_id
        self.reason = discord.ui.TextInput(
            label="Reason (optional)", required=False, max_length=200, placeholder="Told us in advance")
        self.add_item(self.reason)

    async def on_submit(self, interaction: discord.Interaction):
        await asyncio.to_thread(set_excused, self.session_id, self.parent_view.fid, True,
                                self.reason.value.strip() or None)
        await self.parent_view.refresh(interaction)


class PlayerExcuseView(ui_v2.MenuLayout):
    """One player's absences. Pick a date to excuse it or count it again."""

    PAGE_SIZE = 20

    def __init__(self, parent_view: NoShowsView, fid: int, name: str):
        super().__init__(timeout=menu_timeout())
        self.parent_view = parent_view
        self.original_user_id = parent_view.original_user_id
        self.alliance_id = parent_view.alliance_id
        self.fid = fid
        self.name = name
        self.incidents = []
        self.discipline_notes = 0
        self.picked = None
        self.page = 0

    async def refresh(self, interaction: discord.Interaction):
        self.incidents = await asyncio.to_thread(
            player_no_show_incidents, self.alliance_id, self.fid, self.parent_view.event_types,
            _window_start(self.parent_view.window_days))
        counts = await asyncio.to_thread(active_counts, self.alliance_id, [self.fid])
        self.discipline_notes = counts.get(self.fid, 0)
        await self._go(interaction, self.page)

    async def _go(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    def _picked_incident(self) -> dict | None:
        return next((inc for inc in self.incidents if str(inc["session_id"]) == self.picked), None)

    def _build(self):
        pages = max(1, -(-len(self.incidents) // self.PAGE_SIZE))
        self.page = min(self.page, pages - 1)
        shown = self.incidents[self.page * self.PAGE_SIZE:(self.page + 1) * self.PAGE_SIZE]

        def icon(incident):
            return theme.verifiedIcon if incident["excused"] else theme.deniedIcon

        lines = [f"{icon(inc)} {_incident_label(inc, ' · ')}"
                 + (f" · _{inc['reason']}_" if inc["excused"] and inc["reason"] else "") for inc in shown]
        options = [discord.SelectOption(
            label=_incident_label(inc)[:100], value=str(inc["session_id"]), description=_incident_status(inc)[:100],
            emoji=icon(inc), default=str(inc["session_id"]) == self.picked) for inc in shown]
        picked = self._picked_incident()
        excused = bool(picked and picked["excused"])
        blocks = [
            ui_v2.header(theme.deniedIcon, f"No-Shows · {_isolate_rtl(self.name)}"),
            ui_v2.note(f"ID {self.fid} · {theme.deniedIcon} counted · {theme.verifiedIcon} excused"),
            ui_v2.separator(),
            ui_v2.listing(lines) if lines else ui_v2.text("No absences for this event and period."),
            *ui_v2.pager(self.page, pages, lambda i: self._go(i, self.page - 1), lambda i: self._go(i, self.page + 1)),
        ]
        if options:
            blocks += [ui_v2.select("Pick a date", options, self._on_pick),
                       ui_v2.row(ui_v2.button("Count Again" if excused else "Excuse", self._on_excuse,
                                              emoji=theme.deniedIcon if excused else theme.verifiedIcon,
                                              style=discord.ButtonStyle.success, disabled=picked is None))]
        notes = count_text(self.discipline_notes, "active note") if self.discipline_notes else "No active notes"
        self.show(*blocks, ui_v2.separator(),
                  ui_v2.open_row(theme.warnIcon, "Discipline", f"{notes}. Log a warning or kick.", self._on_discipline),
                  ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Back", self._on_back, emoji=theme.backIcon)))

    def _discipline_prefill(self) -> dict:
        latest = next((inc for inc in self.incidents if not inc["excused"]), None)
        if latest is None:
            return {"reason": "No Show"}
        return {"reason": "No Show", "event": _incident_label(latest)}

    async def _on_discipline(self, interaction: discord.Interaction):
        view = DisciplineLogView(self.original_user_id, self.alliance_id, self.fid, self.name,
                                 on_back=self.refresh, prefill=self._discipline_prefill())
        await view.open(interaction)

    async def _on_pick(self, interaction: discord.Interaction):
        self.picked = interaction.data["values"][0]
        await self._go(interaction, self.page)

    async def _on_excuse(self, interaction: discord.Interaction):
        picked = self._picked_incident()
        if picked["excused"]:
            await asyncio.to_thread(set_excused, picked["session_id"], self.fid, False)
            await self.refresh(interaction)
        else:
            await interaction.response.send_modal(ExcuseReasonModal(self, picked["session_id"]))

    async def _on_back(self, interaction: discord.Interaction):
        await self.parent_view.reload(interaction)
