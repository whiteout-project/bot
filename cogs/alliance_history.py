"""
Alliance history. Shows how furnace levels, names and power of an alliance's members changed.
"""
import logging
import sqlite3
from contextlib import closing
from datetime import datetime

import discord
from discord.ext import commands

from . import alliance_power_changes, ui_v2
from .alliance_channels import channel_picker
from .alliance_member_operations import alliance_name_of
from .alliance_members import SelectIdsModal, load_members, member_option, not_found_text
from .alliance_menu import may_manage
from .bear_track import _isolate_rtl, _ltr_line
from .bot_level_mapping import format_furnace_level
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('alliance')

PERIODS = {"1": "Last 24 hours", "7": "Last 7 days", "30": "Last 30 days", "90": "Last 90 days", "all": "All time"}

# key: (label, icon, table, old column, new column, how a value reads)
KINDS = {
    "level": ("Furnace Level", "levelIcon", "furnace_changes", "old_furnace_lv", "new_furnace_lv",
              format_furnace_level),
    "name": ("Name", "userIcon", "nickname_changes", "old_nickname", "new_nickname", lambda name: _isolate_rtl(name)),
    **{key: (label, "chartIcon", metric["table"], metric["old_col"], metric["new_col"], lambda n: f"{int(n):,}")
       for key, label in (("power", "Power"), ("combat_power", "Combat Power"))
       for metric in (alliance_power_changes.METRICS[key],)},
}


def load_changes(kind: str, period: str, fids) -> list[tuple]:
    """(fid, old, new, date), newest first."""
    _, _, table, old, new, _ = KINDS[kind]
    alliance_power_changes.ensure_tables()
    sql, args = f"SELECT fid, {old}, {new}, change_date FROM {table}", []
    if period != "all":
        sql += " WHERE datetime(change_date) >= datetime('now', ?)"
        args.append(f"-{period} days")
    fids = {str(fid) for fid in fids}
    with closing(sqlite3.connect("db/changes.sqlite", timeout=30.0)) as db:
        rows = db.execute(f"{sql} ORDER BY datetime(change_date) DESC, rowid DESC", args).fetchall()
    return [row for row in rows if str(row[0]) in fids]


def _date(stamp: str) -> str:
    try:
        return f"<t:{int(datetime.fromisoformat(stamp.replace('Z', '+00:00')).timestamp())}:d>"
    except (AttributeError, ValueError):
        return str(stamp)


class AllianceHistory(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    async def show_history_for(self, interaction: discord.Interaction, alliance_id: int):
        name = alliance_name_of(alliance_id)
        if name is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Alliance not found.")
            return
        await HistoryView(self, interaction.user.id, alliance_id, name).display(interaction)


class HistoryView(ui_v2.MenuLayout):
    """The changes of one alliance, or of one of its members."""

    PAGE_SIZE = 20
    EVERYONE = "all"

    def __init__(self, cog, user_id: int, alliance_id: int, alliance_name: str):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.members = sorted(load_members(alliance_id), key=lambda m: (-m["furnace_lv"], m["nickname"].casefold()))
        self.names = {str(m["fid"]): _isolate_rtl(m["nickname"] or f"ID {m['fid']}") for m in self.members}
        self.kind = "level"
        self.period = "7"
        self.member = self.EVERYONE
        self.page = 0
        self.member_page = 0
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    def _row(self, change) -> str:
        fid, old, new, date = change
        show = KINDS[self.kind][5]
        what = f"{show(old)} → {show(new)}" if old not in (None, "") else str(show(new))
        if self.kind in alliance_power_changes.METRICS and old:
            what += f" {alliance_power_changes.format_delta((new - old) / old * 100)}"
        who = f"**{self.names[str(fid)]}** · " if self.member == self.EVERYONE else ""
        return _ltr_line(f"{who}{what} · {_date(date)}")

    def _summary(self) -> str:
        who = "" if self.member == self.EVERYONE else f"**{self.names[self.member]}** (`{self.member}`) · "
        return f"{who}{count_text(len(self.changes), 'change')} · {PERIODS[self.period]}"

    def _shown(self) -> discord.ui.TextDisplay:
        if not self.changes:
            return ui_v2.text("No changes in this period.")
        first = self.page * self.PAGE_SIZE
        return ui_v2.listing([self._row(change) for change in self.changes[first:first + self.PAGE_SIZE]])

    def _build(self, notice: str = ""):
        fids = self.names if self.member == self.EVERYONE else [self.member]
        self.changes = load_changes(self.kind, self.period, fids)
        pages = max(1, -(-len(self.changes) // self.PAGE_SIZE))
        self.page = min(self.page, pages - 1)
        everyone = discord.SelectOption(label="All members", value=self.EVERYONE, emoji=theme.membersIcon or None,
                                        default=self.member == self.EVERYONE)
        picked = () if self.member == self.EVERYONE else (int(self.member),)
        self.show(
            ui_v2.header(theme.listIcon, f"History · {self.alliance_name}"),
            ui_v2.select("Pick what changed…", [
                discord.SelectOption(label=label, value=key, emoji=getattr(theme, icon) or None,
                                     default=key == self.kind)
                for key, (label, icon, *_) in KINDS.items()], self._set("kind")),
            ui_v2.select("Pick a period…", [
                discord.SelectOption(label=label, value=key, emoji=theme.calendarIcon or None,
                                     default=key == self.period)
                for key, label in PERIODS.items()], self._set("period")),
            *ui_v2.paged_select("Pick a member…", [member_option(m, picked) for m in self.members],
                                self._set("member"), self.member_page, self._turn_members, name="Members",
                                extra=[everyone], empty="No members"),
            ui_v2.separator(),
            ui_v2.text(self._summary() + (f"\n{notice}" if notice else "")),
            self._shown(),
            *ui_v2.pager(self.page, pages, self._go(-1), self._go(1)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Find by ID", self._find, emoji=theme.searchIcon, disabled=not self.members),
                      ui_v2.button("Post to Channel", self._pick_channel, style=discord.ButtonStyle.primary,
                                   emoji=theme.announceIcon, disabled=not self.changes)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    def _set(self, choice: str):
        async def pick(interaction: discord.Interaction):
            setattr(self, choice, interaction.data["values"][0])
            self.page = 0
            await self.refresh(interaction)
        return pick

    def _go(self, step: int):
        async def go(interaction: discord.Interaction):
            self.page += step
            await self.refresh(interaction)
        return go

    async def _turn_members(self, interaction: discord.Interaction, page: int):
        self.member_page = page
        await self.refresh(interaction)

    async def _find(self, interaction: discord.Interaction):
        await interaction.response.send_modal(SelectIdsModal(self._pick_id, title="Find a Member", label="Player ID"))

    async def _pick_id(self, interaction: discord.Interaction, ids: list[str]):
        found = next((fid for fid in ids if fid in self.names), None)
        if found is not None:
            self.member, self.page = found, 0
        await self.refresh(interaction, "" if found else not_found_text(ids, "in this alliance"))

    # --- Posting the shown changes for everyone ---

    async def _pick_channel(self, interaction: discord.Interaction):
        page = ui_v2.MenuLayout(timeout=menu_timeout())
        page.original_user_id = self.original_user_id
        page.show(ui_v2.header(theme.announceIcon, "Post to Channel"),
                  ui_v2.text("Everyone in the channel can read the list, with your name below it."),
                  channel_picker(None, self._post), ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Back", self.refresh, emoji=theme.backIcon)))
        await page.display(interaction)

    async def _post(self, interaction: discord.Interaction):
        channel_id = int(interaction.data["values"][0])
        label, icon, *_ = KINDS[self.kind]
        post = ui_v2.post(f"{getattr(theme, icon)} {label} Changes · {self.alliance_name}", self._summary(),
                          self._shown(), ui_v2.note(f"Requested by {interaction.user.mention}"))
        try:
            channel = self.cog.bot.get_channel(channel_id) or await self.cog.bot.fetch_channel(channel_id)
            await ui_v2.send(channel, post)
        except discord.HTTPException as e:
            logger.warning(f"History: could not post in {channel_id}: {e}")
            await self.refresh(interaction, f"{theme.deniedIcon} The bot can't post in <#{channel_id}>.")
            return
        await self.refresh(interaction, f"{theme.verifiedIcon} Posted in <#{channel_id}>.")

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_hub(interaction, self.alliance_id)


async def setup(bot):
    await bot.add_cog(AllianceHistory(bot))
