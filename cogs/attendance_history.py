"""Per-player attendance history — a read-only, ID-keyed lens over
`attendance_records` (every other view is event-centric). Shows one player's
participation across all events over time plus current Power / Combat Power;
lookup by ID so former/transferred members still appear.
"""
import logging
import sqlite3
from datetime import datetime

import discord

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, count_text
from .attendance_ocr_parsers import EVENT_TYPES, MANUAL_EVENT_KEYS
from .bear_track import _isolate_rtl, _ltr_line

logger = logging.getLogger(__name__)

ATTENDANCE_DB = "db/attendance.sqlite"
USERS_DB = "db/users.sqlite"

# Status -> (icon, label). Mirrors the review legend.
_STATUS = {
    "present": ("verifiedIcon", "Present"),
    "absent": ("deniedIcon", "Absent"),
    "registered": ("hourglassIcon", "Registered"),
    "needs_review": ("warnIcon", "Needs review"),
    "no_match": ("warnIcon", "Unmatched"),
}
# Event types that have a sign-up phase, so present/(present+absent) is a
# meaningful attendance ratio. Others (Showdown) are plain participation counts.
_RATIO_EVENTS = {"foundry_battle", "canyon_clash"}


def _event_label(event_type: str, subtype: str | None, session_name: str | None = None) -> str:
    cfg = EVENT_TYPES.get(event_type)
    label = cfg.label if cfg else (event_type or "Event")
    # "Other" is uninformative — show the admin-given session name in brackets.
    if (event_type or "").lower() == "other" and session_name and session_name.lower() != "other":
        label = f"{label} ({session_name})"
    return f"{label} · {subtype}" if subtype else label


def _fmt_date(raw) -> str:
    if not raw:
        return "—"
    s = str(raw)
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).strftime("%Y-%m-%d")
    except ValueError:
        return s[:10]


def _compact_power(n) -> str:
    try:
        n = int(n)
    except (TypeError, ValueError):
        return "—"
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.2f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n / 1_000:.0f}K"
    return str(n)


def _relative(ts_iso) -> str:
    if not ts_iso:
        return ""
    try:
        dt = datetime.fromisoformat(str(ts_iso).replace("Z", "+00:00"))
        return f" · <t:{int(dt.timestamp())}:R>"
    except (TypeError, ValueError):
        return ""


# ── queries ────────────────────────────────────────────────────────────────

def history_players(alliance_id: int) -> list[dict]:
    """Players with at least one matched attendance record under this alliance
    (lookup by ID, so former/transferred members are included). Returns dicts
    sorted by most-recent activity: {fid, nickname, current, events, last}."""
    try:
        with sqlite3.connect(ATTENDANCE_DB, timeout=30.0) as conn:
            rows = conn.execute(
                "SELECT player_id, COUNT(*), MAX(event_date), MAX(player_name) "
                "FROM attendance_records "
                "WHERE alliance_id = ? AND CAST(player_id AS INTEGER) > 0 "
                "AND status != 'not_recorded' "
                "GROUP BY player_id",
                (str(alliance_id),),
            ).fetchall()
    except sqlite3.OperationalError:
        return []
    if not rows:
        return []

    fids = [int(r[0]) for r in rows]
    nick_by_fid: dict[int, str] = {}
    current: set[int] = set()
    try:
        with sqlite3.connect(USERS_DB, timeout=30.0) as conn:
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

    players = []
    for pid, count, last, last_name in rows:
        fid = int(pid)
        players.append({
            "fid": fid,
            "nickname": nick_by_fid.get(fid) or last_name or f"ID {fid}",
            "current": fid in current,
            "events": count,
            "last": last,
        })
    players.sort(key=lambda p: (str(p["last"] or ""), p["events"]), reverse=True)
    return players


def player_timeline(alliance_id: int, fid: int) -> list[dict]:
    try:
        with sqlite3.connect(ATTENDANCE_DB, timeout=30.0) as conn:
            rows = conn.execute(
                "SELECT event_type, event_date, event_subtype, status, points, "
                "alliance_rank, player_name, session_name FROM attendance_records "
                "WHERE alliance_id = ? AND player_id = ? AND status != 'not_recorded' "
                "ORDER BY event_date DESC",
                (str(alliance_id), str(fid)),
            ).fetchall()
    except sqlite3.OperationalError:
        return []
    return [
        {
            "event_type": MANUAL_EVENT_KEYS.get(r[0], r[0]), "event_date": r[1], "event_subtype": r[2],
            "status": r[3], "points": r[4] or 0, "alliance_rank": r[5],
            "player_name": r[6], "session_name": r[7],
        }
        for r in rows
    ]


def player_power(fid: int) -> dict:
    out = {"nickname": None, "alliance": None, "power": None, "power_at": None,
           "combat_power": None, "combat_power_at": None}
    try:
        with sqlite3.connect(USERS_DB, timeout=30.0) as conn:
            row = conn.execute(
                "SELECT nickname, alliance, power, power_updated_at, combat_power, "
                "combat_power_updated_at FROM users WHERE fid = ?",
                (fid,),
            ).fetchone()
    except sqlite3.OperationalError:
        return out
    if row:
        (out["nickname"], out["alliance"], out["power"], out["power_at"],
         out["combat_power"], out["combat_power_at"]) = row
    return out


def summarize(timeline: list[dict]) -> dict:
    """Per-event-type rollup. Ratio events report present/(present+absent);
    others report a participation count."""
    by_type: dict[str, dict] = {}
    for r in timeline:
        et = r["event_type"]
        d = by_type.setdefault(et, {"present": 0, "absent": 0, "other": 0,
                                    "points": 0, "count": 0})
        d["count"] += 1
        d["points"] += r["points"] or 0
        if r["status"] == "present":
            d["present"] += 1
        elif r["status"] == "absent":
            d["absent"] += 1
        else:
            d["other"] += 1
    return by_type


# ── player picker ────────────────────────────────────────────────────────

class HistoryPlayerSelectView(ui_v2.MenuLayout):
    """Picks one of the players with attendance history, former members included."""

    def __init__(self, cog, user_id, alliance_id, alliance_name, players):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.players = players
        self.filter_text = ""
        self.page = 0
        self._build()

    def _filtered(self) -> list[dict]:
        wanted = self.filter_text.casefold()
        return [p for p in self.players if wanted in p["nickname"].casefold() or wanted in str(p["fid"])]

    def _build(self):
        players = self._filtered()
        options = [discord.SelectOption(
            label=_ltr_line(p["nickname"])[:100] or f"ID {p['fid']}", value=str(p["fid"]),
            description=f"ID {p['fid']} · {count_text(p['events'], 'event')}{'' if p['current'] else ' · former'}")
            for p in players]
        if not self.players:
            blocks = [ui_v2.text("No history yet. It starts with the first marked session or uploaded screenshot.")]
        else:
            found = f' for "{self.filter_text}"' if self.filter_text else ""
            blocks = [ui_v2.text(f"{count_text(len(players), 'player')} with history{found}."),
                      *ui_v2.paged_select("Pick a player", options, self._on_select, self.page, self._on_page,
                                          name="Players", empty="No players found")]
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if self.players:
            buttons.append(ui_v2.button("Clear Search", self._clear, emoji=theme.searchIcon) if self.filter_text
                           else ui_v2.button("Search", self._search, emoji=theme.searchIcon))
        self.show(ui_v2.header(theme.userIcon, f"Player History · {self.alliance_name}"), *blocks,
                  ui_v2.separator(), ui_v2.row(*buttons))

    async def search(self, interaction: discord.Interaction, wanted: str):
        self.filter_text, self.page = wanted, 0
        self._build()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _on_select(self, interaction: discord.Interaction):
        await PlayerHistoryView(self, int(interaction.data["values"][0])).display(interaction)

    async def _search(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_HistorySearchModal(self))

    async def _clear(self, interaction: discord.Interaction):
        await self.search(interaction, "")

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_attendance_hub(interaction, self.alliance_id)


class _HistorySearchModal(discord.ui.Modal, title="Search Players"):
    def __init__(self, view: HistoryPlayerSelectView):
        super().__init__()
        self.view = view
        self.query = discord.ui.TextInput(label="Name or ID", required=False, max_length=50,
                                          default=view.filter_text)
        self.add_item(self.query)

    async def on_submit(self, interaction: discord.Interaction):
        await self.view.search(interaction, self.query.value.strip())


# ── history view ───────────────────────────────────────────────────────────

class PlayerHistoryView(ui_v2.MenuLayout):
    PAGE_SIZE = 10

    def __init__(self, parent: HistoryPlayerSelectView, fid: int):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.original_user_id = parent.original_user_id
        self.alliance_id = parent.alliance_id
        self.fid = fid
        self.page = 0
        self.event_filter = None  # None = all event types
        self.timeline = player_timeline(parent.alliance_id, fid)
        self.power = player_power(fid)
        self._build()

    def _nickname(self) -> str:
        return self.power.get("nickname") or (
            self.timeline[0]["player_name"] if self.timeline else f"ID {self.fid}")

    def _event_types(self) -> list[str]:
        return list(dict.fromkeys(r["event_type"] for r in self.timeline))

    def _summary_lines(self) -> list[str]:
        summary = summarize(self.timeline)
        lines = []
        for event_type, d in summary.items():
            if event_type in _RATIO_EVENTS:
                played = f"played {d['present']} of {d['present'] + d['absent']}"
            else:
                played = count_text(d["count"], "event")
            lines.append(f"**{_event_label(event_type, None)}:** {played}")
        points = sum(d["points"] for d in summary.values())
        if points:
            lines.append(f"**All points:** {points:,}")
        return lines or ["No attendance yet."]

    def _record_line(self, r: dict) -> str:
        icon = getattr(theme, _STATUS.get(r["status"], ("listIcon", ""))[0], "")
        line = (f"`{_fmt_date(r['event_date'])}` {icon} "
                f"{_event_label(r['event_type'], r['event_subtype'], r.get('session_name'))}")
        if r["points"]:
            line += f" · {r['points']:,}"
        if r["alliance_rank"]:
            line += f" · rank #{r['alliance_rank']}"
        return _ltr_line(line)

    def _build(self):
        former = self.power.get("alliance") is not None and str(self.power["alliance"]) != str(self.alliance_id)
        about = [f"`{self.fid}` · {self.parent.alliance_name}{' (former member)' if former else ''}"]
        for icon, name, key in ((theme.chartIcon, "Power", "power"), (theme.shieldIcon, "Combat Power", "combat_power")):
            if self.power.get(key) is not None:
                about.append(f"{icon} **{name}:** {_compact_power(self.power[key])}"
                             f"{_relative(self.power[f'{key}_at'])}")

        records = [r for r in self.timeline if self.event_filter in (None, r["event_type"])]
        pages = max(1, -(-len(records) // self.PAGE_SIZE))
        shown = records[self.page * self.PAGE_SIZE:(self.page + 1) * self.PAGE_SIZE]
        blocks = [
            ui_v2.header(theme.userIcon, _isolate_rtl(self._nickname())),
            ui_v2.text("\n".join(about)),
            ui_v2.separator(),
            ui_v2.text("\n".join(self._summary_lines())),
        ]
        types = self._event_types()
        if shown:
            blocks += [ui_v2.separator(), ui_v2.listing([self._record_line(r) for r in shown], "more", 2000),
                       ui_v2.note(f"{theme.verifiedIcon} present · {theme.deniedIcon} absent · "
                                  f"{theme.hourglassIcon} registered · {theme.warnIcon} needs review")]
        if len(types) > 1:
            blocks.append(ui_v2.select("Pick an event", [
                discord.SelectOption(label="All events", value="__all__", default=self.event_filter is None),
                *(discord.SelectOption(label=_event_label(t, None)[:100], value=t, default=t == self.event_filter)
                  for t in types[:24])], self._on_filter))
        self.show(*blocks, *ui_v2.pager(self.page, pages, self._prev, self._next), ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _on_filter(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        self.event_filter, self.page = None if value == "__all__" else value, 0
        self._build()
        await self.display(interaction)

    async def _prev(self, interaction: discord.Interaction):
        self.page -= 1
        self._build()
        await self.display(interaction)

    async def _next(self, interaction: discord.Interaction):
        self.page += 1
        self._build()
        await self.display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent.display(interaction)
