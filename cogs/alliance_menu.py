"""
The Alliances menus: the overview, one alliance, and Self-Registration.
"""
import asyncio
import logging
import sqlite3
from contextlib import closing

import discord

from . import ui_v2
from .bot_level_mapping import format_furnace_level
from .db_helpers import alliance_name_of
from .permission_handler import TIER_GLOBAL, TIER_OWNER, TIER_SERVER, PermissionManager
from .permissions_menu import TIER_NAMES, tier_icon
from .pimp_my_bot import count_text, menu_timeout, require_global_admin, theme

logger = logging.getLogger('alliance')

ONLY_GLOBAL = "Only Global Admins can manage Self-Registration."


def can_manage_alliance(user_id: int, guild_id: int | None, alliance_id: int) -> bool:
    alliance_ids, is_global = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
    return is_global or str(alliance_id) in {str(aid) for aid in alliance_ids}


async def may_manage(interaction: discord.Interaction, alliance_id: int) -> bool:
    """Tells the person when they may not manage this alliance."""
    if await asyncio.to_thread(can_manage_alliance, interaction.user.id, interaction.guild_id, alliance_id):
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} You don't have permission to manage this alliance.")
    return False


def _rows(database: str, sql: str, args=()) -> list[tuple]:
    with closing(sqlite3.connect(f"db/{database}.sqlite", timeout=30.0)) as db:
        return db.execute(sql, args).fetchall()


class AllianceLayout(ui_v2.MenuLayout):
    """A screen about `self.alliance_id`, only for admins who may manage that alliance."""

    def __init__(self, user_id: int, alliance_id: int, cog=None, alliance_name: str = ""):
        super().__init__(timeout=menu_timeout())
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.cog = cog
        self.alliance_name = alliance_name

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_hub(interaction, self.alliance_id)


async def show_alliance_screen(interaction: discord.Interaction, alliance_id: int, build):
    """Opens the screen that `build(alliance name)` makes."""
    name = alliance_name_of(alliance_id)
    if name is None:
        await ui_v2.tell(interaction, f"{theme.deniedIcon} Alliance not found.")
        return
    await build(name).display(interaction)


def alliance_options(user_id: int, guild_id: int | None, picked: int | None = None) -> list[discord.SelectOption]:
    """Every alliance this admin manages, for a dropdown."""
    counts = {str(aid): count for aid, count in
              _rows("users", "SELECT alliance, COUNT(*) FROM users GROUP BY alliance")}
    return [discord.SelectOption(label=name[:100], value=str(aid), emoji=theme.allianceIcon or None,
                                 description=count_text(counts.get(str(aid), 0), "member"), default=aid == picked)
            for aid, name in PermissionManager.get_admin_alliances(user_id, guild_id)[0]]


def opens(bot, cog_name: str, method: str, *args):
    """A button callback that opens a screen of another cog."""
    async def open_screen(interaction: discord.Interaction):
        from .bot_main_menu import _route_to_cog
        await _route_to_cog(interaction, bot, cog_name, method, *args)
    return open_screen


class AlliancesView(ui_v2.MenuLayout):
    """Pick an alliance, or do something that covers several of them. Shows what the opener may use."""

    def __init__(self, menu, interaction: discord.Interaction, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.menu = menu
        self.original_user_id = interaction.user.id
        self.guild_id = interaction.guild_id
        self.tier = PermissionManager.tier_with_roles(interaction.user.id, interaction.guild_id)
        self.page = 0
        self._build(notice)

    def _facts(self, options) -> str:
        ids = [option.value for option in options]
        marks = ",".join("?" * len(ids))
        total, stateless = _rows("users", "SELECT COUNT(*), SUM(kid IS NULL OR state_mismatch_at IS NOT NULL) "
                                 f"FROM users WHERE alliance IN ({marks})", ids)[0]
        lines = [f"{tier_icon(self.tier)} {TIER_NAMES[self.tier]} · "
                 f"{count_text(len(ids), 'alliance')} · {count_text(total, 'member')}"]
        if stateless:
            lines.append(f"{theme.warnIcon} {count_text(stateless, 'member')} without a working state")
        return "\n".join(lines)

    def _build(self, notice: str = ""):
        options = alliance_options(self.original_user_id, self.guild_id)
        is_global = self.tier in (TIER_OWNER, TIER_GLOBAL)
        is_server = is_global or self.tier == TIER_SERVER
        bot = self.menu.bot
        rows = [
            (is_server, theme.addIcon, "Add Alliance", "Register a new alliance",
             opens(bot, "Alliance", "show_add_alliance_for")),
            (is_server or len(options) > 1, theme.transferIcon, "Transfer Members", "Move members between alliances",
             opens(bot, "AllianceMemberOperations", "show_transfer_members")),
            (is_server, theme.exportIcon, "Export Members", "Save the member lists as a file",
             opens(bot, "AllianceMemberOperations", "show_export_members")),
            (is_global, theme.userIcon, "Self-Registration", "How players join their alliance through the bot",
             self.menu.show_self_registration),
            (is_global, theme.globeIcon, "Member States", "Fix missing or wrong states for gift codes",
             opens(bot, "GiftOperations", "show_state_management")),
            (is_global, theme.retryIcon, "Player Sync", "Keep names, levels, states and power up to date",
             opens(bot, "AllianceApiSync", "show_player_sync")),
        ]
        allowed = [ui_v2.open_row(*row) for may_use, *row in rows if may_use]
        self.show(
            ui_v2.header(theme.allianceIcon, "Alliances"), ui_v2.text(self._facts(options)),
            *([ui_v2.text(notice)] if notice else []),
            *ui_v2.paged_select("Pick an alliance to manage", options, self._pick, self.page, self._turn,
                                name="Alliances", empty="No alliances yet"),
            ui_v2.separator(), *allowed, *([ui_v2.separator()] if allowed else []),
            ui_v2.row(ui_v2.button("Main Menu", self.menu.show_main_menu, emoji=theme.homeIcon)))

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        await self.menu.show_alliance_hub(interaction, int(interaction.data["values"][0]))


class AllianceView(AllianceLayout):
    """Everything about one alliance."""

    def __init__(self, menu, interaction: discord.Interaction, alliance_id: int, notice: str = ""):
        super().__init__(interaction.user.id, alliance_id)
        self.menu = menu
        self.guild_id = interaction.guild_id
        self.page = 0
        self._build(notice)

    def _load(self):
        self.name, self.state, self.locked, self.multistate = _rows(
            "alliance", "SELECT name, kid, COALESCE(state_locked, 0), COALESCE(multistate, 0) FROM alliance_list "
            "WHERE alliance_id = ?", (self.alliance_id,))[0]
        stored = _rows("alliance", "SELECT COALESCE(auto_remove_on_transfer, 0) FROM alliancesettings "
                       "WHERE alliance_id = ?", (self.alliance_id,))
        self.auto_remove = bool(stored and stored[0][0])

    def _member_facts(self) -> str:
        count, average, highest = _rows("users", "SELECT COUNT(*), AVG(furnace_lv), MAX(furnace_lv) FROM users "
                                        "WHERE alliance = ?", (self.alliance_id,))[0]
        if not count:
            return "No members yet. Add them under **Manage Members**."
        return (f"{count_text(count, 'member')} · Highest {format_furnace_level(highest or 0)} · "
                f"Average {format_furnace_level(int(average or 0))}")

    def _state_text(self) -> str:
        if self.multistate:
            return "Members come from several states"
        return "New members get this state" if self.state is not None else "Not set yet"

    def _build(self, notice: str = ""):
        self._load()
        bot, aid = self.menu.bot, self.alliance_id
        primary = discord.ButtonStyle.primary
        options = [option for option in alliance_options(self.original_user_id, self.guild_id)
                   if option.value != str(aid)]
        self.show(
            ui_v2.header(theme.allianceIcon, self.name),
            ui_v2.text(f"{theme.membersIcon} {self._member_facts()}" + (f"\n{notice}" if notice else "")),
            *(ui_v2.paged_select("Switch to another alliance", options, self._switch, self.page, self._turn,
                                 name="Alliances") if options else []),
            ui_v2.separator(),
            ui_v2.open_row(theme.membersIcon, "Manage Members", "Add, edit, transfer and remove members",
                           opens(bot, "AllianceMemberOperations", "show_manage_members_for", aid)),
            ui_v2.open_row(theme.announceIcon, "Channel Setup", "Where players register and where the bot posts",
                           opens(bot, "AllianceChannels", "show_channel_setup_for", aid)),
            ui_v2.open_row(theme.listIcon, "History", "Furnace level, name and power changes",
                           opens(bot, "AllianceHistory", "show_history_for", aid)),
            ui_v2.open_row(theme.chartIcon, "Power Rankings", "Members ranked by power",
                           opens(bot, "AllianceMemberOperations", "show_power_rankings_for", aid)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.globeIcon, "Home State", self._state_text(),
                              ui_v2.button("Not set" if self.state is None else f"#{self.state}",
                                           opens(bot, "Alliance", "show_edit_state_for", aid), style=primary)),
            ui_v2.setting_row(theme.lockIcon, "State Lock", "Only allow members from the home state",
                              ui_v2.toggle_button(bool(self.locked), self._toggle_lock)),
            ui_v2.setting_row(theme.transferIcon, "Auto-remove Transfers", "Remove members who move to another state",
                              ui_v2.toggle_button(self.auto_remove, self._toggle_auto_remove)),
            ui_v2.separator(),
            ui_v2.row(
                ui_v2.button("Back", self.menu.show_alliance_management, emoji=theme.backIcon),
                ui_v2.button("Rename", opens(bot, "Alliance", "show_edit_name_for", aid), style=primary,
                             emoji=theme.editListIcon),
                ui_v2.button("Delete", opens(bot, "Alliance", "show_delete_alliance_for", aid),
                             style=discord.ButtonStyle.danger, emoji=theme.trashIcon)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _switch(self, interaction: discord.Interaction):
        await self.menu.show_alliance_hub(interaction, int(interaction.data["values"][0]))

    async def _toggle_lock(self, interaction: discord.Interaction):
        self._load()
        if self.state is None:
            await self.refresh(interaction, f"{theme.warnIcon} Set the **Home State** first, then lock it.")
            return
        with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
            conn.execute("UPDATE alliance_list SET state_locked = ? WHERE alliance_id = ?",
                         (int(not self.locked), self.alliance_id))
        await self.refresh(interaction)

    async def _toggle_auto_remove(self, interaction: discord.Interaction):
        self._load()
        with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
            conn.execute("INSERT OR IGNORE INTO alliancesettings (alliance_id) VALUES (?)", (self.alliance_id,))
            conn.execute("UPDATE alliancesettings SET auto_remove_on_transfer = ? WHERE alliance_id = ?",
                         (int(not self.auto_remove), self.alliance_id))
        await self.refresh(interaction)


class SelfRegistrationView(ui_v2.MenuLayout):
    """How players join: the /register command, and how the ID channels of this server behave."""

    def __init__(self, menu, user_id: int, guild_id: int | None):
        super().__init__(timeout=menu_timeout())
        self.menu = menu
        self.original_user_id = user_id
        self.guild_id = guild_id
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await require_global_admin(interaction, ONLY_GLOBAL)

    @property
    def _registration(self):
        return self.menu.bot.get_cog("AllianceRegistration")

    @property
    def _id_channels(self):
        return self.menu.bot.get_cog("AllianceIDChannel")

    def _settings(self) -> dict:
        return self._id_channels.get_guild_settings(self.guild_id)

    def _build(self):
        from .alliance_registration import moves_allowed
        settings = self._settings()
        delete_after = settings["delete_after"]
        primary = discord.ButtonStyle.primary
        self.show(
            ui_v2.header(theme.userIcon, "Self-Registration"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.userIcon, "Register Command", "Players add themselves with `/register`",
                              ui_v2.toggle_button(self._registration.is_registration_enabled(), self._toggle_register)),
            ui_v2.setting_row(theme.transferIcon, "Alliance Moves", "Registered players may move to another alliance",
                              ui_v2.toggle_button(moves_allowed(), self._toggle_moves)),
            ui_v2.separator(),
            ui_v2.text(f"{theme.fidIcon} **ID Channels on this server**\n"
                       "-# Pick each alliance's ID channel under its Channel Setup"),
            ui_v2.setting_row(theme.refreshIcon, "Catch Up", "Reads IDs posted while the bot was offline",
                              ui_v2.toggle_button(bool(settings["scan_enabled"]), self._toggle("scan_enabled"))),
            ui_v2.setting_row(theme.listIcon, "Scan Limit", "Messages read per channel to catch up",
                              ui_v2.button(str(settings["scan_limit"]), self._edit_scan_limit, style=primary)),
            ui_v2.setting_row(theme.chatIcon, "Reply to Invalid Posts", "Explains the format when a post isn't an ID",
                              ui_v2.toggle_button(bool(settings["respond_to_invalid"]),
                                                  self._toggle("respond_to_invalid"))),
            ui_v2.setting_row(theme.timeIcon, "Delete Replies", "How long warnings and errors stay in the channel",
                              ui_v2.button("Never" if delete_after is None else count_text(delete_after, "second"),
                                           self._edit_delete_after, style=primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.menu.show_alliance_management, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _toggle_register(self, interaction: discord.Interaction):
        self._registration.set_registration_enabled(not self._registration.is_registration_enabled())
        await self.refresh(interaction)

    async def _toggle_moves(self, interaction: discord.Interaction):
        from .alliance_registration import moves_allowed, set_moves_allowed
        set_moves_allowed(not moves_allowed())
        await self.refresh(interaction)

    def save(self, setting: str, value: int):
        self._id_channels.save_guild_setting(self.guild_id, setting, value)

    def _toggle(self, setting: str):
        async def toggle(interaction: discord.Interaction):
            self.save(setting, int(not self._settings()[setting]))
            await self.refresh(interaction)
        return toggle

    async def _edit_scan_limit(self, interaction: discord.Interaction):
        from .alliance_id_channel import scan_limit_modal
        await interaction.response.send_modal(scan_limit_modal(self, self._settings()["scan_limit"]))

    async def _edit_delete_after(self, interaction: discord.Interaction):
        from .alliance_id_channel import delete_after_modal
        await interaction.response.send_modal(delete_after_modal(self, self._settings()["delete_after"]))
