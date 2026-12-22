"""Discipline Log: warnings and kicks noted on alliance members, seen only by alliance admins."""
import asyncio
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import discord
from discord.utils import escape_markdown

from . import ui_v2
from .alliance_menu import may_manage
from .pimp_my_bot import theme, menu_timeout, count_text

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


def _record_text(number, record) -> str:
    icon = theme.warnIcon if record["active"] else theme.hourglassIcon
    expiry = (f"{'expires' if record['active'] else 'expired'} {record['expires_at'][:10]}" if record["expires_at"]
              else "no expiry")
    text = (f"**{number}.** {icon} {escape_markdown(_summary(record))}\n"
            f"-# {record['created_at'][:10]} by <@{record['created_by']}> · {expiry}")
    return text + (f"\n-# {escape_markdown(' '.join(record['notes'].split()))}" if record["notes"] else "")


class DisciplineFormModal(discord.ui.Modal):
    def __init__(self, log_view: "DisciplineLogView", prefill: dict):
        super().__init__(title="Add Note", timeout=menu_timeout())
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


class DisciplineLogView(ui_v2.MenuLayout):
    """One member's discipline notes for one alliance."""

    def __init__(self, user_id, alliance_id, fid, name, *, on_back=None, on_change=None, prefill=None):
        super().__init__(timeout=menu_timeout())
        self.original_user_id = user_id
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
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    def _shown(self) -> list[dict]:
        records = self.records if self.show_expired else [r for r in self.records if r["active"]]
        return records[:SHOWN_LIMIT]

    async def load(self, notice: str = ""):
        self.records = await asyncio.to_thread(member_records, self.alliance_id, self.fid)
        shown = self._shown()
        if self.picked not in {record["id"] for record in shown}:
            self.picked = None
        expired = sum(not record["active"] for record in self.records)
        blocks = [ui_v2.listing([_record_text(n, record) for n, record in enumerate(shown, 1)]) if shown
                  else ui_v2.text("No active notes.")]
        if shown:
            blocks.append(ui_v2.select("Pick a note to remove…", [
                discord.SelectOption(label=f"{n}. {_summary(record)}"[:100], value=str(record["id"]),
                                     description=f"Logged {record['created_at'][:10]}",
                                     default=record["id"] == self.picked)
                for n, record in enumerate(shown, 1)], self._on_pick))
        if expired:
            blocks += [ui_v2.separator(), ui_v2.setting_row(
                theme.hourglassIcon, "Expired Notes", f"{count_text(expired, 'note')} past the expiry date",
                ui_v2.button("Hide" if self.show_expired else "Show", self._on_toggle_expired))]
        self.show(
            ui_v2.header(theme.warnIcon, f"Discipline Log · {escape_markdown(self.name)}"),
            ui_v2.text(f"ID `{self.fid}` · Only alliance admins see these notes" + (f"\n{notice}" if notice else "")),
            ui_v2.separator(), *blocks, ui_v2.separator(),
            ui_v2.row(
                *([ui_v2.button("Back", self._on_back, emoji=theme.backIcon)] if self.on_back else []),
                ui_v2.button("Add Note", self._on_log, emoji=theme.addIcon, style=discord.ButtonStyle.success),
                ui_v2.button("Remove", self._on_remove, emoji=theme.trashIcon, style=discord.ButtonStyle.danger,
                             disabled=self.picked is None)))

    async def open(self, interaction: discord.Interaction, *, private=False):
        """Shows the log on the clicked message, or in a private message of its own."""
        await self.load()
        if private:
            await interaction.response.send_message(view=self, ephemeral=True, allowed_mentions=ui_v2.NO_PINGS)
        else:
            await self.display(interaction)

    async def refresh(self, interaction: discord.Interaction, notice: str = "", changed=True):
        await self.load(notice)
        await self.display(interaction)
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
