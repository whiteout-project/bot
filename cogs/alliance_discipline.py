"""Discipline Log: warnings and kicks noted on alliance members, seen only by alliance admins."""
import asyncio
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import discord
from discord.utils import escape_markdown

from .pimp_my_bot import theme, safe_edit_message, menu_timeout, count_text

logger = logging.getLogger('alliance')

DB_PATH = "db/discipline.sqlite"
REASONS = ("No Show", "Wrong Heroes", "Wrong Troop Ratio", "Other")
ACTIONS = ("Warning", "Final Warning", "Kicked", "Other")
EXPIRY_DAYS = {"7 days": 7, "30 days": 30, "90 days": 90, "Never": None}
DEFAULT_EXPIRY = "30 days"
SHOWN_LIMIT = 15

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS discipline_records ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, alliance_id INTEGER NOT NULL, fid INTEGER NOT NULL, "
    "nickname TEXT, reason TEXT NOT NULL, action TEXT NOT NULL, event TEXT, notes TEXT, "
    "created_by INTEGER NOT NULL, created_at TEXT NOT NULL, expires_at TEXT)",
    "CREATE INDEX IF NOT EXISTS idx_discipline_member ON discipline_records (alliance_id, fid)",
)
_COLUMNS = ("id", "nickname", "reason", "action", "event", "notes", "created_by", "created_at", "expires_at")


def _connect():
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    for statement in _SCHEMA:
        conn.execute(statement)
    return conn


def _utc_now():
    return datetime.now(timezone.utc)


def _stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def add_record(alliance_id, fid, nickname, reason, action, event, notes, expiry_days, admin_id, now=None) -> int:
    now = now or _utc_now()
    expires = _stamp(now + timedelta(days=expiry_days)) if expiry_days else None
    with closing(_connect()) as conn, conn:
        cursor = conn.execute(
            "INSERT INTO discipline_records (alliance_id, fid, nickname, reason, action, event, notes, "
            "created_by, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (int(alliance_id), int(fid), nickname, reason, action, event or None, notes or None,
             int(admin_id), _stamp(now), expires))
        return cursor.lastrowid


def member_records(alliance_id, fid, now=None) -> list[dict]:
    """Active notes first, newest first within each group."""
    cutoff = _stamp(now or _utc_now())
    with closing(_connect()) as conn:
        rows = conn.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM discipline_records WHERE alliance_id = ? AND fid = ? "
            "ORDER BY created_at DESC, id DESC", (int(alliance_id), int(fid))).fetchall()
    records = [dict(zip(_COLUMNS, row)) for row in rows]
    for record in records:
        record["active"] = record["expires_at"] is None or record["expires_at"] > cutoff
    return sorted(records, key=lambda record: not record["active"])


def remove_record(alliance_id, record_id) -> bool:
    with closing(_connect()) as conn, conn:
        cursor = conn.execute("DELETE FROM discipline_records WHERE id = ? AND alliance_id = ?",
                              (int(record_id), int(alliance_id)))
        return cursor.rowcount > 0


def active_counts(alliance_id, fids, now=None) -> dict[int, int]:
    fids = [int(fid) for fid in fids]
    if not fids:
        return {}
    cutoff = _stamp(now or _utc_now())
    placeholders = ",".join("?" * len(fids))
    try:
        with closing(_connect()) as conn:
            rows = conn.execute(
                "SELECT fid, COUNT(*) FROM discipline_records WHERE alliance_id = ? "
                f"AND fid IN ({placeholders}) AND (expires_at IS NULL OR expires_at > ?) GROUP BY fid",
                (int(alliance_id), *fids, cutoff)).fetchall()
    except sqlite3.Error as e:
        logger.warning(f"Discipline Log: could not count notes: {e}")
        return {}
    return dict(rows)


def _summary(record) -> str:
    text = f"{record['action']} for {record['reason']}"
    return f"{text} · {record['event']}" if record["event"] else text


def _record_lines(number, record) -> list[str]:
    icon = theme.warnIcon if record["active"] else theme.hourglassIcon
    expiry = (f"expires {record['expires_at'][:10]}" if record["active"] else f"expired {record['expires_at'][:10]}"
              ) if record["expires_at"] else "no expiry"
    lines = [f"**{number}.** {icon} {escape_markdown(_summary(record))}",
             f"└ {record['created_at'][:10]} by <@{record['created_by']}> · {expiry}"]
    if record["notes"]:
        lines.append(f"└ _{escape_markdown(record['notes'])}_")
    return lines


def _may_manage(user_id, guild_id, alliance_id) -> bool:
    from .bot_main_menu import _can_manage_alliance
    return _can_manage_alliance(user_id, guild_id, alliance_id)


class DisciplineFormModal(discord.ui.Modal):
    def __init__(self, log_view: "DisciplineLogView", prefill: dict):
        super().__init__(title="Log Discipline", timeout=menu_timeout())
        self.log_view = log_view
        self.reason = self._select(REASONS, prefill.get("reason", REASONS[0]))
        self.action = self._select(ACTIONS, ACTIONS[0])
        self.expiry = self._select(tuple(EXPIRY_DAYS), DEFAULT_EXPIRY)
        self.event = discord.ui.TextInput(required=False, max_length=60, default=prefill.get("event"),
                                          placeholder="Bear Trap, Foundry, SvS...")
        self.notes = discord.ui.TextInput(required=False, max_length=300, style=discord.TextStyle.paragraph,
                                          placeholder="What happened")
        self.add_item(discord.ui.Label(text="Reason", component=self.reason))
        self.add_item(discord.ui.Label(text="Action", component=self.action))
        self.add_item(discord.ui.Label(text="Expires after", description="Expired notes stay in the log",
                                       component=self.expiry))
        self.add_item(discord.ui.Label(text="Event (optional)", component=self.event))
        self.add_item(discord.ui.Label(text="Notes (optional)", component=self.notes))

    @staticmethod
    def _select(choices, chosen) -> discord.ui.Select:
        return discord.ui.Select(options=[discord.SelectOption(label=choice, default=choice == chosen)
                                          for choice in choices])

    @staticmethod
    def _chosen(select: discord.ui.Select) -> str:
        return select.values[0] if select.values else next(o.label for o in select.options if o.default)

    async def on_submit(self, interaction: discord.Interaction):
        view = self.log_view
        reason, action = self._chosen(self.reason), self._chosen(self.action)
        await asyncio.to_thread(
            add_record, view.alliance_id, view.fid, view.name, reason, action,
            self.event.value.strip(), self.notes.value.strip(), EXPIRY_DAYS[self._chosen(self.expiry)],
            interaction.user.id)
        await view.refresh(interaction, f"{theme.verifiedIcon} Logged: {action} for {reason}.")


class DisciplineLogView(discord.ui.View):
    """One member's discipline notes for one alliance."""

    def __init__(self, user_id, alliance_id, fid, name, *, on_back=None, on_change=None, prefill=None):
        super().__init__(timeout=menu_timeout())
        self.user_id = user_id
        self.alliance_id = alliance_id
        self.fid = int(fid)
        self.name = name
        self.on_back = on_back
        self.on_change = on_change
        self.prefill = prefill or {}
        self.records = []
        self.show_expired = False
        self.picked = None

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id == self.user_id and await asyncio.to_thread(
                _may_manage, interaction.user.id, interaction.guild_id, self.alliance_id):
            return True
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only the alliance admin who opened this log can use it.", ephemeral=True)
        return False

    async def load(self):
        self.records = await asyncio.to_thread(member_records, self.alliance_id, self.fid)
        if self.picked not in {record["id"] for record in self._shown()}:
            self.picked = None
        self._build_components()

    def _shown(self) -> list[dict]:
        records = self.records if self.show_expired else [r for r in self.records if r["active"]]
        return records[:SHOWN_LIMIT]

    def _expired_count(self) -> int:
        return sum(not record["active"] for record in self.records)

    def build_embed(self, notice: str | None = None) -> discord.Embed:
        lines = [notice, ""] if notice else []
        lines += [
            f"Warnings and kicks noted for **{escape_markdown(self.name)}** (`{self.fid}`).",
            "Only alliance admins see them.",
            "",
            "**Actions**",
            theme.upperDivider,
            f"{theme.addIcon} **Log**",
            "└ Add a warning, kick or other note",
            "",
            f"{theme.archiveIcon} **Expired**",
            "└ Also list notes past their expiry date",
            "",
            f"{theme.trashIcon} **Remove**",
            "└ Delete the picked note",
            theme.lowerDivider,
            "",
            "**Notes**",
            theme.upperDivider,
        ]
        shown = self._shown()
        if not shown:
            lines.append("No active notes.")
        for number, record in enumerate(shown, start=1):
            lines += _record_lines(number, record)
        hidden_expired = 0 if self.show_expired else self._expired_count()
        if hidden_expired:
            lines.append(f"{theme.hourglassIcon} {count_text(hidden_expired, 'expired note')} hidden")
        lines.append(theme.lowerDivider)
        return discord.Embed(title=f"{theme.warnIcon} Discipline Log - {escape_markdown(self.name)}",
                             description="\n".join(lines), color=theme.emColor1)

    def _build_components(self):
        self.clear_items()
        shown = self._shown()
        if shown:
            options = [discord.SelectOption(label=f"{number}. {_summary(record)}"[:100], value=str(record["id"]),
                                            description=f"Logged {record['created_at'][:10]}",
                                            default=record["id"] == self.picked)
                       for number, record in enumerate(shown, start=1)]
            picker = discord.ui.Select(placeholder="Pick a note to remove...", options=options, row=0)
            picker.callback = self._on_pick
            self.add_item(picker)
        buttons = [
            ("Log", theme.addIcon, discord.ButtonStyle.success, False, self._on_log),
            (f"Expired: {'On' if self.show_expired else 'Off'}", theme.archiveIcon,
             discord.ButtonStyle.success if self.show_expired else discord.ButtonStyle.secondary,
             not self._expired_count(), self._on_toggle_expired),
            ("Remove", theme.trashIcon, discord.ButtonStyle.danger, self.picked is None, self._on_remove),
        ]
        if self.on_back:
            buttons.append(("Back", theme.backIcon, discord.ButtonStyle.secondary, False, self._on_back))
        for label, emoji, style, disabled, callback in buttons:
            button = discord.ui.Button(label=label, emoji=emoji, style=style, disabled=disabled, row=1)
            button.callback = callback
            self.add_item(button)

    async def show(self, interaction: discord.Interaction, *, ephemeral=False):
        await self.load()
        if ephemeral:
            await interaction.response.send_message(embed=self.build_embed(), view=self, ephemeral=True)
        else:
            await safe_edit_message(interaction, embed=self.build_embed(), view=self, content=None)

    async def refresh(self, interaction: discord.Interaction, notice: str | None = None, changed=True):
        await self.load()
        await safe_edit_message(interaction, embed=self.build_embed(notice), view=self, content=None)
        if changed and self.on_change:
            await self.on_change()

    async def _on_log(self, interaction: discord.Interaction):
        await interaction.response.send_modal(DisciplineFormModal(self, self.prefill))

    async def _on_toggle_expired(self, interaction: discord.Interaction):
        self.show_expired = not self.show_expired
        await self.refresh(interaction, changed=False)

    async def _on_pick(self, interaction: discord.Interaction):
        self.picked = int(interaction.data["values"][0])
        await self.refresh(interaction, changed=False)

    async def _on_remove(self, interaction: discord.Interaction):
        record = next((r for r in self.records if r["id"] == self.picked), None)
        removed = record is not None and await asyncio.to_thread(remove_record, self.alliance_id, self.picked)
        notice = (f"{theme.verifiedIcon} Removed: {escape_markdown(_summary(record))}." if removed
                  else f"{theme.deniedIcon} That note was already removed.")
        self.picked = None
        await self.refresh(interaction, notice)

    async def _on_back(self, interaction: discord.Interaction):
        self.stop()
        await self.on_back(interaction)
