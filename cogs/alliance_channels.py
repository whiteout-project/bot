"""Channel Setup: the ID Channel, Activity Log, Redemption Log and Sync Log of an alliance on one screen."""

import asyncio
import sqlite3
from contextlib import closing
from datetime import datetime

import discord
from discord.ext import commands

from . import ui_v2
from .alliance_api_sync import clear_sync_channel, set_sync_channel
from .alliance_id_channel import channel_row_for_alliance, info_settings, set_info_settings
from .alliance_menu import may_manage
from .pimp_my_bot import menu_timeout, theme


class AllianceChannels(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    async def show_channel_setup_for(self, interaction: discord.Interaction, alliance_id: int):
        """Open Channel Setup for a specific alliance."""
        name = _one("alliance", "SELECT name FROM alliance_list WHERE alliance_id = ?", alliance_id)
        if name is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Alliance not found.")
            return
        await ChannelSetupView(self, interaction, alliance_id, name).display(interaction)


def _one(database: str, sql: str, *args):
    with closing(sqlite3.connect(f"db/{database}.sqlite", timeout=30.0)) as db:
        row = db.execute(sql, args).fetchone()
    return row[0] if row else None


def _write(database: str, sql: str, *args) -> None:
    with closing(sqlite3.connect(f"db/{database}.sqlite", timeout=30.0)) as db, db:
        db.execute(sql, args)


def channel_picker(channel: discord.abc.GuildChannel | None, callback) -> discord.ui.ActionRow:
    """A dropdown with the server's text channels, showing the saved one."""
    picker = discord.ui.ChannelSelect(
        placeholder="Pick a channel…", default_values=[channel] if channel else [],
        channel_types=[discord.ChannelType.text, discord.ChannelType.news])
    picker.callback = callback
    return ui_v2.row(picker)


class ChannelSetupView(ui_v2.MenuLayout):
    KINDS = (("id", "fidIcon", "ID Channel", "Players post their ID here to join"),
             ("log", "documentIcon", "Activity Log", "Members added, removed and moved"),
             ("redeem", "giftIcon", "Redemption Log", "Gift code progress and results"),
             ("sync", "retryIcon", "Sync Log", "Changes found by Player Sync"))

    def __init__(self, cog, interaction: discord.Interaction, alliance_id: int, alliance_name: str):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = interaction.user.id
        self.guild_id = interaction.guild_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    # --- Stored channels ---

    def _channel_ids(self) -> dict[str, int | None]:
        aid = self.alliance_id
        id_channel = channel_row_for_alliance(self.guild_id, aid)
        sync_log = _one("alliance", "SELECT channel_id FROM alliancesettings WHERE alliance_id = ?", aid)
        return {
            "id": id_channel[0] if id_channel else None,
            "log": _one("settings", "SELECT channel_id FROM alliance_logs WHERE alliance_id = ?", aid),
            "redeem": _one("alliance", "SELECT redemption_channel_id FROM alliancesettings WHERE alliance_id = ?", aid),
            "sync": int(sync_log) if sync_log else None,
        }

    def _id_channel_owner(self, channel_id: int) -> str | None:
        """The other alliance that uses this channel as its ID channel."""
        other = _one("id_channel", "SELECT alliance_id FROM id_channels WHERE guild_id = ? AND channel_id = ? "
                     "AND alliance_id != ?", self.guild_id, channel_id, self.alliance_id)
        if other is None:
            return None
        return _one("alliance", "SELECT name FROM alliance_list WHERE alliance_id = ?", other) or f"alliance {other}"

    def _save_channel(self, kind: str, channel_id: int | None, user_id: int) -> None:
        aid = self.alliance_id
        if kind == "id":
            _write("id_channel", "DELETE FROM id_channels WHERE guild_id = ? AND alliance_id = ?", self.guild_id, aid)
            if channel_id:
                _write("id_channel", "INSERT INTO id_channels (guild_id, alliance_id, channel_id, created_at, "
                       "created_by) VALUES (?, ?, ?, ?, ?)",
                       self.guild_id, aid, channel_id, datetime.now().isoformat(), user_id)
        elif kind == "log" and channel_id:
            _write("settings", "INSERT INTO alliance_logs (alliance_id, channel_id) VALUES (?, ?) "
                   "ON CONFLICT(alliance_id) DO UPDATE SET channel_id = excluded.channel_id", aid, channel_id)
        elif kind == "log":
            _write("settings", "DELETE FROM alliance_logs WHERE alliance_id = ?", aid)
        elif kind == "redeem":
            _write("alliance", "INSERT INTO alliancesettings (alliance_id, redemption_channel_id) VALUES (?, ?) "
                   "ON CONFLICT(alliance_id) DO UPDATE SET redemption_channel_id = excluded.redemption_channel_id",
                   aid, channel_id)
        elif channel_id:
            set_sync_channel(aid, channel_id)
        else:
            clear_sync_channel(aid)

    # --- The screen ---

    def _build(self, notice: str = ""):
        channels = self._channel_ids()
        blocks = []
        for kind, icon, name, text in self.KINDS:
            channel_id = channels[kind]
            channel = self.cog.bot.get_channel(channel_id) if channel_id else None
            blocks += [
                ui_v2.setting_row(getattr(theme, icon), name,
                                  "The saved channel no longer exists" if channel_id and not channel else text,
                                  ui_v2.button("Remove", self._remove(kind), disabled=not channel_id)),
                channel_picker(channel, self._pick(kind))]
        if channels["id"]:
            post, pin = info_settings(self.alliance_id)
            blocks += [ui_v2.separator(), ui_v2.setting_row(
                theme.infoIcon, "Info Message", "Explains in the ID Channel how to join",
                ui_v2.toggle_button(post, self._toggle_info(post=not post)))]
            if post:
                blocks.append(ui_v2.setting_row(
                    theme.pinIcon, "Pin Info Message", "Keeps it in the channel's pinned messages",
                    ui_v2.toggle_button(pin, self._toggle_info(pin=not pin))))
        self.show(
            ui_v2.header(theme.announceIcon, f"Channel Setup · {self.alliance_name}"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.separator(), *blocks, ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    @property
    def _id_cog(self):
        return self.cog.bot.get_cog("AllianceIDChannel")

    async def _change(self, interaction: discord.Interaction, kind: str, channel_id: int | None):
        await interaction.response.defer()
        if kind == "id":
            old = await asyncio.to_thread(channel_row_for_alliance, self.guild_id, self.alliance_id)
            if old and old[0] == channel_id:
                await self.refresh(interaction)
                return
            if old:
                await self._id_cog.remove_info_message(*old)
        await asyncio.to_thread(self._save_channel, kind, channel_id, interaction.user.id)
        if kind == "id":
            await self._id_cog.refresh_alliance_info_message(self.guild_id, self.alliance_id)
        await self.refresh(interaction)

    def _pick(self, kind: str):
        async def pick(interaction: discord.Interaction):
            channel_id = int(interaction.data["values"][0])
            owner = self._id_channel_owner(channel_id) if kind == "id" else None
            if owner:
                await self.refresh(interaction, f"{theme.warnIcon} <#{channel_id}> is already the ID Channel for "
                                                f"**{owner}**. Remove it there first or pick another channel.")
                return
            await self._change(interaction, kind, channel_id)
        return pick

    def _remove(self, kind: str):
        async def remove(interaction: discord.Interaction):
            await self._change(interaction, kind, None)
        return remove

    def _toggle_info(self, **change):
        async def toggle(interaction: discord.Interaction):
            await interaction.response.defer()
            await asyncio.to_thread(set_info_settings, self.alliance_id, **change)
            await self._id_cog.refresh_alliance_info_message(self.guild_id, self.alliance_id)
            await self.refresh(interaction)
        return toggle

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_hub(interaction, self.alliance_id)


async def setup(bot):
    await bot.add_cog(AllianceChannels(bot))
