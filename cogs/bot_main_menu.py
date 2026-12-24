"""
Centralized menu system that handles all main menu logic and routing.
"""

import discord
from discord.ext import commands
from contextlib import closing
from datetime import datetime, timezone
import logging
import sqlite3
import asyncio
from . import ui_v2
from .alliance_menu import ONLY_GLOBAL, AlliancesView, AllianceView, SelfRegistrationView, may_manage
from .maintenance_menu import MaintenanceView
from .permissions_menu import show_permissions
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, has_live_handler, report_failed_click, count_text

logger = logging.getLogger('bot')

MENU_OPEN_FAILED = "This menu couldn't be opened. The error was written to the bot log."
DEAD_CLICK_GRACE = 2.0  # seconds; Discord drops an unanswered click after 3


class MainMenu(commands.Cog):
    """Centralized main menu cog for bot navigation."""

    def __init__(self, bot):
        self.bot = bot

    async def main_menu(self, user_id: int, guild_id: int | None) -> "MainMenuView":
        facts = await asyncio.to_thread(menu_facts, user_id, guild_id)
        return MainMenuView(self, facts, PermissionManager.is_admin(user_id)[1])

    async def show_main_menu(self, interaction: discord.Interaction):
        """Display the main settings menu - entry point for all navigation."""
        try:
            menu = await self.main_menu(interaction.user.id, interaction.guild_id)
            await menu.display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_main_menu", e, MENU_OPEN_FAILED)

    @commands.Cog.listener()
    async def on_interaction(self, interaction: discord.Interaction):
        """A click on a menu that timed out or predates a restart reopens the main menu in place."""
        if interaction.type != discord.InteractionType.component or interaction.response.is_done():
            return
        if has_live_handler(self.bot._connection._view_store, interaction):
            return
        await asyncio.sleep(DEAD_CLICK_GRACE)  # raw on_interaction listeners and stop()-ing views answer first
        if interaction.response.is_done():
            return
        # Only a menu /settings opened, for its opener; Discord's older interaction field names the command.
        origin = getattr(interaction.message, "_interaction", None)
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if (origin is None or origin.name != "settings" or origin.user.id != interaction.user.id
                or not is_admin):
            await interaction.response.send_message(
                f"{theme.hourglassIcon} This button stopped working because its menu expired "
                f"or the bot restarted. Open the menu again to continue.",
                ephemeral=True)
            return
        await self.show_main_menu(interaction)

    async def show_alliance_management(self, interaction: discord.Interaction, notice: str = ""):
        """The Alliances menu."""
        try:
            if not PermissionManager.is_admin(interaction.user.id)[0]:
                await ui_v2.tell(interaction, f"{theme.deniedIcon} You don't have admin permissions.")
                return
            await AlliancesView(self, interaction, notice).display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_alliance_management", e, MENU_OPEN_FAILED)

    async def show_alliance_hub(self, interaction: discord.Interaction, alliance_id: int, notice: str = ""):
        """The page of one alliance."""
        try:
            if not await may_manage(interaction, alliance_id):
                return
            if not await asyncio.to_thread(_query, "alliance", "SELECT 1 FROM alliance_list WHERE alliance_id = ?",
                                           (alliance_id,)):
                await self.show_alliance_management(interaction, f"{theme.warnIcon} That alliance no longer exists.")
                return
            await AllianceView(self, interaction, alliance_id, notice).display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_alliance_hub", e, MENU_OPEN_FAILED)

    async def show_self_registration(self, interaction: discord.Interaction):
        """How players join: /register and the ID channels."""
        try:
            if not PermissionManager.is_admin(interaction.user.id)[1]:
                await ui_v2.tell(interaction, f"{theme.deniedIcon} {ONLY_GLOBAL}")
                return
            await SelfRegistrationView(self, interaction.user.id, interaction.guild_id).display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_self_registration", e, MENU_OPEN_FAILED)

    async def show_permissions(self, interaction: discord.Interaction, notice: str = ""):
        """Display the Permissions sub-menu (admin management)."""
        try:
            if not PermissionManager.is_admin(interaction.user.id)[1]:
                await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can manage permissions.")
                return
            await show_permissions(self, interaction, notice)
        except Exception as e:
            await report_failed_click(interaction, "show_permissions", e, MENU_OPEN_FAILED)

    async def show_maintenance(self, interaction: discord.Interaction, notice: str = ""):
        """Display the Maintenance sub-menu."""
        try:
            await MaintenanceView(self, interaction.user.id, notice).display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_maintenance", e, MENU_OPEN_FAILED)


# ============================================================================
# Main Menu View
# ============================================================================

def _short_number(value: int) -> str:
    for size, letter in ((10**12, "T"), (10**9, "B"), (10**6, "M"), (10**3, "K")):
        if value >= size:
            return f"{value / size:.1f}{letter}"
    return str(value)


def _query(database: str, sql: str, args=()) -> list[tuple]:
    with closing(sqlite3.connect(f"db/{database}.sqlite", timeout=30.0)) as db:
        return db.execute(sql, args).fetchall()


def _next_notification(guild_id: int | None) -> str:
    now, upcoming = datetime.now(timezone.utc), []
    for event_type, stamp in _query("beartime", "SELECT event_type, next_notification FROM bear_notifications "
                                    "WHERE guild_id = ? AND is_enabled = 1 AND next_notification IS NOT NULL",
                                    (guild_id,)):
        when = datetime.fromisoformat(stamp)
        if when.tzinfo and when > now:
            upcoming.append((when, event_type or "Custom"))
    if not upcoming:
        return ""
    when, event_type = min(upcoming)
    return f"Next: {event_type} <t:{int(when.timestamp())}:R>"


def menu_facts(user_id: int, guild_id: int | None) -> dict[str, str]:
    """The line under each area of the Settings Menu, about the alliances this admin manages.
    An area without anything to tell is left out."""
    alliances = [str(aid) for aid, _ in PermissionManager.get_admin_alliances(user_id, guild_id)[0]]
    marks = ",".join("?" * len(alliances))

    def alliance_fact():
        members = _query("users", f"SELECT COUNT(*) FROM users WHERE alliance IN ({marks})", alliances)[0][0]
        return f"{count_text(len(alliances), 'alliance')}, {count_text(members, 'member')}" if alliances else ""

    def gift_fact():
        codes = _query("giftcode", "SELECT COUNT(*) FROM gift_codes WHERE validation_status = 'validated'")[0][0]
        return count_text(codes, "active code") if codes else ""

    def attendance_fact():
        from .attendance import event_type_display
        last = _query("attendance", "SELECT event_type, event_date FROM attendance_records WHERE event_date IS NOT NULL "
                      f"AND alliance_id IN ({marks}) ORDER BY event_date DESC LIMIT 1", alliances)
        return f"Last event: {event_type_display(last[0][0])[0]}, {str(last[0][1])[:10]}" if last else ""

    def bear_fact():
        last = _query("bear_data", f"SELECT total_damage, date FROM bear_hunts WHERE alliance_id IN ({marks}) "
                      "ORDER BY date DESC LIMIT 1", alliances)
        return f"Last hunt: {_short_number(last[0][0] or 0)} damage, {last[0][1]}" if last else ""

    facts = {}
    for name, fact in (
            ("Alliances", alliance_fact), ("Gift Codes", gift_fact), ("Attendance", attendance_fact),
            ("Notifications", lambda: _next_notification(guild_id)), ("Bear Tracking", bear_fact),
            ("Permissions", lambda: count_text(len(PermissionManager.list_admins()), "admin"))):
        try:
            facts[name] = fact()
        except (sqlite3.Error, ValueError) as e:
            logger.warning(f"Settings Menu: no details for {name}: {e}")
    return {name: fact for name, fact in facts.items() if fact}


class MainMenuView(ui_v2.MenuLayout):
    """The Settings Menu: one row per area of the bot."""

    def __init__(self, cog, facts: dict[str, str], is_global: bool):
        super().__init__(timeout=None)
        self.cog = cog
        areas = [
            (theme.allianceIcon, "Alliances", "Alliances, members and registration", cog.show_alliance_management),
            (theme.giftIcon, "Gift Codes", "Codes and redemption", self._cog_menu("GiftOperations", "show_gift_menu")),
            (theme.bellIcon, "Notifications", "Reminders for Bear, KE and other events",
             self._cog_menu("NotificationSystem", "show_notification_menu")),
            (theme.listIcon, "Attendance", "Who joined which event",
             self._cog_menu("Attendance", "show_attendance_menu")),
            (theme.chartIcon, "Bear Tracking", "Bear hunt damage and statistics",
             self._cog_menu("BearTrack", "show_bear_track_menu")),
            (theme.ministerIcon, "Minister Scheduling", "Appointments for the minister days",
             self._cog_menu("MinisterMenu", "show_minister_channel_menu")),
            (theme.paletteIcon, "Themes", "Icons and colors", self._cog_menu("Theme", "show_theme_menu")),
        ]
        if is_global:
            areas.append((theme.lockIcon, "Permissions", "Who can manage the bot", cog.show_permissions))
        areas.append((theme.robotIcon, "Maintenance", "Updates, backups and support", cog.show_maintenance))
        self.show(ui_v2.header(theme.settingsIcon, "Settings Menu"), ui_v2.separator(),
                  *(ui_v2.open_row(icon, name, facts.get(name, text), callback)
                    for icon, name, text, callback in areas))

    def _cog_menu(self, cog_name: str, method: str):
        async def open_menu(interaction: discord.Interaction):
            try:
                await _route_to_cog(interaction, self.cog.bot, cog_name, method)
            except Exception as e:
                await report_failed_click(interaction, method, e, MENU_OPEN_FAILED)
        return open_menu


async def _route_to_cog(interaction: discord.Interaction, bot, cog_name: str,
                        method_name: str, *args, missing_label: str | None = None):
    """Call cog.method(interaction, *args), with friendly errors if the cog or
    method is unavailable."""
    cog = bot.get_cog(cog_name)
    if cog is None:
        await interaction.response.send_message(
            f"{theme.deniedIcon} {missing_label or cog_name} module not found.",
            ephemeral=True,
        )
        return
    method = getattr(cog, method_name, None)
    if callable(method):
        await method(interaction, *args)
        return
    await interaction.response.send_message(
        f"{theme.deniedIcon} {missing_label or cog_name} entry point not found.",
        ephemeral=True,
    )


async def setup(bot):
    await bot.add_cog(MainMenu(bot))
