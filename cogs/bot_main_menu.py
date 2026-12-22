"""
Centralized menu system that handles all main menu logic and routing.
"""

import discord
from discord.ext import commands
from datetime import datetime
import logging
import sqlite3
import asyncio
from .permission_handler import (
    PermissionManager, TIER_OWNER, TIER_GLOBAL, TIER_SERVER, TIER_ALLIANCE, TIER_NONE,
)
from .pimp_my_bot import theme, safe_edit_message, check_interaction_user, menu_timeout, has_live_handler, ConfirmView, report_failed_click

logger = logging.getLogger('bot')


def _tier_icon(tier: str) -> str:
    return {
        TIER_OWNER: theme.crownIcon,
        TIER_GLOBAL: theme.medalIcon,
        TIER_SERVER: theme.shieldIcon,
        TIER_ALLIANCE: theme.pinIcon,
    }.get(tier, theme.userIcon)


def _tier_label(tier: str) -> str:
    return {
        TIER_OWNER: "Bot Owner",
        TIER_GLOBAL: "Global Admin",
        TIER_SERVER: "Server Admin",
        TIER_ALLIANCE: "Alliance Admin",
    }.get(tier, "Unknown")


def _tier_blurb(tier: str, alliance_count: int = 0) -> str:
    """Plain-language scope description shown in admin context views."""
    if tier == TIER_OWNER:
        return "Full access everywhere · recovery anchor · cannot be removed except by Transfer Owner."
    if tier == TIER_GLOBAL:
        return "Full access to every alliance on every server, plus admin management."
    if tier == TIER_SERVER:
        return "Manages **ALL** alliances on the Discord server they operate from."
    if tier == TIER_ALLIANCE:
        return f"Limited to **{alliance_count}** specific alliance(s). Adding more or clearing all changes their tier."
    return "No permissions."


_TIER_OPTION_DESC = {
    TIER_GLOBAL: "Full access to every alliance",
    TIER_SERVER: "All alliances on the Discord server they operate from",
    TIER_ALLIANCE: "Limited to specific alliances picked below",
}


def _build_tier_select(staged_tier: str, *, disabled: bool = False,
                      placeholder: str = "Tier", row: int = 0) -> discord.ui.Select:
    """Settable-tier dropdown (Global / Server / Alliance). Owner is never
    selectable here — that's transferred via TransferOwnerView."""
    options = [
        discord.SelectOption(
            label=_tier_label(t), value=t,
            description=_TIER_OPTION_DESC[t],
            emoji=_tier_icon(t),
            default=(staged_tier == t),
        )
        for t in (TIER_GLOBAL, TIER_SERVER, TIER_ALLIANCE)
    ]
    return discord.ui.Select(
        placeholder=placeholder, options=options,
        min_values=1, max_values=1, row=row, disabled=disabled,
    )


def _build_alliance_select(all_alliances, staged_ids,
                          *, max_options: int = 25,
                          placeholder: str = "Pick alliances (any number)…",
                          row: int = 1) -> discord.ui.Select:
    """Multi-select for alliance assignments. Capped at `max_options` because
    Discord doesn't allow more options per select."""
    options = [
        discord.SelectOption(
            label=name[:100], value=str(aid),
            default=(aid in staged_ids),
        )
        for aid, name in all_alliances[:max_options]
    ]
    return discord.ui.Select(
        placeholder=placeholder, options=options,
        min_values=0, max_values=len(options) if options else 1, row=row,
    )


def _merge_alliance_pick(all_alliances, staged_ids, picked_values, max_options: int = 25) -> list:
    # Staged alliances past the select's option cap aren't pickable, so keep them.
    visible = {aid for aid, _ in all_alliances[:max_options]}
    picked = [int(v) for v in picked_values]
    return picked + [aid for aid in staged_ids if aid not in visible and aid not in picked]


def _can_manage_alliance(user_id: int, guild_id: int, alliance_id: int) -> bool:
    alliance_ids, is_global = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
    return is_global or str(alliance_id) in {str(aid) for aid in alliance_ids}


async def _deny_alliance_access(interaction: discord.Interaction, alliance_id: int) -> bool:
    if await asyncio.to_thread(_can_manage_alliance, interaction.user.id, interaction.guild_id, alliance_id):
        return False
    send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
    await send(
        f"{theme.deniedIcon} You don't have permission to manage this alliance.",
        ephemeral=True,
    )
    return True


async def _require_registration_admin(interaction: discord.Interaction) -> bool:
    _, is_global = PermissionManager.is_admin(interaction.user.id)
    if not is_global:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only global administrators can manage Self-Registration.",
            ephemeral=True,
        )
    return is_global


MENU_OPEN_FAILED = "This menu couldn't be opened. The error was written to the bot log."
DEAD_CLICK_GRACE = 2.0  # seconds; Discord drops an unanswered click after 3


class MainMenu(commands.Cog):
    """Centralized main menu cog for bot navigation."""

    def __init__(self, bot):
        self.bot = bot

    def build_main_menu_embed(self) -> discord.Embed:
        """Single source of truth for the top-level Settings Menu embed."""
        return discord.Embed(
            title=f"{theme.settingsIcon} Settings Menu",
            description=(
                f"Welcome to the bot settings. Select a category to get started:\n\n"
                f"**Menu Categories**\n"
                f"{theme.upperDivider}\n"
                f"{theme.allianceIcon} **Alliances**\n"
                f"└ Manage alliances, members, and registration\n\n"
                f"{theme.giftIcon} **Gift Codes**\n"
                f"└ Manage gift codes and rewards\n\n"
                f"{theme.bellIcon} **Notifications**\n"
                f"└ Event notification system for Bear, KE, and more\n\n"
                f"{theme.listIcon} **Attendance**\n"
                f"└ Track and export event attendance\n\n"
                f"{theme.chartIcon} **Bear Tracking**\n"
                f"└ Track bear hunt damage and view statistics\n\n"
                f"{theme.ministerIcon} **Minister Scheduling**\n"
                f"└ Manage state minister appointments\n\n"
                f"{theme.paletteIcon} **Themes**\n"
                f"└ Customize bot icons and colors\n\n"
                f"{theme.lockIcon} **Permissions**\n"
                f"└ Manage bot administrators (Global Admin only)\n\n"
                f"{theme.robotIcon} **Maintenance**\n"
                f"└ Updates, backups, and support\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )

    async def show_main_menu(self, interaction: discord.Interaction):
        """Display the main settings menu - entry point for all navigation."""
        try:
            embed = self.build_main_menu_embed()
            view = MainMenuView(self)
            await safe_edit_message(interaction, embed=embed, view=view, content=None)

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

    @staticmethod
    def _member_counts() -> dict:
        """{str(alliance_id): member_count} for all alliances, in one query."""
        with sqlite3.connect('db/users.sqlite') as db:
            return {
                str(a): c for a, c in db.execute(
                    "SELECT alliance, COUNT(*) FROM users GROUP BY alliance"
                ).fetchall()
            }

    async def show_alliance_management(self, interaction: discord.Interaction):
        """Entry to Alliances — pick an alliance to manage, or run a bulk
        action across alliances (gated by tier)."""
        try:
            tier = PermissionManager.get_tier(interaction.user.id)
            if tier == TIER_NONE:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} You don't have admin permissions.",
                    ephemeral=True,
                )
                return

            alliances, _ = PermissionManager.get_admin_alliances(
                interaction.user.id, interaction.guild_id
            )

            counts = self._member_counts()
            alliances_with_counts = [
                (alliance_id, name, counts.get(str(alliance_id), 0))
                for alliance_id, name in alliances
            ]

            tier_label = {
                TIER_OWNER: "Bot Owner",
                TIER_GLOBAL: "Global Admin",
                TIER_SERVER: "Server Admin",
                TIER_ALLIANCE: "Alliance Admin",
            }.get(tier, "Admin")

            # Quick stats for the overview section
            visible_ids = [aid for aid, _, _ in alliances_with_counts]
            total_members = sum(count for _, _, count in alliances_with_counts)
            # No state on file, or one the game API rejected.
            needs_state = 0
            if visible_ids:
                placeholders = ",".join("?" * len(visible_ids))
                try:
                    with sqlite3.connect('db/users.sqlite', timeout=30.0) as udb:
                        needs_state = udb.execute(
                            f"SELECT COUNT(*) FROM users WHERE alliance IN ({placeholders}) "
                            f"AND (kid IS NULL OR state_mismatch_at IS NOT NULL)",
                            [str(a) for a in visible_ids],
                        ).fetchone()[0] or 0
                except sqlite3.Error:
                    needs_state = 0
            servers_visible = (
                len(self.bot.guilds) if tier in (TIER_OWNER, TIER_GLOBAL) else 1
            )

            overview_lines = [
                f"{_tier_icon(tier)} **Access:** `{tier_label}`",
                f"{theme.allianceIcon} **Alliances:** `{len(alliances_with_counts)}`",
                f"{theme.membersIcon} **Total Members:** `{total_members}`",
            ]
            if needs_state:
                overview_lines.append(
                    f"{theme.warnIcon} **Missing States:** `{needs_state}`"
                )
            if tier in (TIER_OWNER, TIER_GLOBAL):
                overview_lines.insert(
                    1, f"{theme.globeIcon} **Servers:** `{servers_visible}`"
                )

            description = (
                f"**Overview**\n"
                f"{theme.upperDivider}\n"
                + "\n".join(overview_lines) + "\n"
                f"{theme.lowerDivider}\n\n"
                f"Pick an alliance from the dropdown to manage members, history, "
                f"ID channel, and activity log, or use a bulk action below. "
                f"Buttons greyed out are above your permission level.\n\n"
                f"**Bulk Actions**\n"
                f"{theme.upperDivider}\n"
                f"{theme.addIcon} **Add Alliance**\n"
                f"└ Register a new alliance\n\n"
                f"{theme.userIcon} **Self-Registration**\n"
                f"└ Manage the global Self-Registration system\n\n"
                f"{theme.transferIcon} **Transfer Members**\n"
                f"└ Move members between alliances\n\n"
                f"{theme.exportIcon} **Export Members**\n"
                f"└ Export one alliance or all of them to CSV/TSV\n\n"
                f"{theme.globeIcon} **Member States**\n"
                f"└ Fix missing or wrong states so gift codes can redeem\n\n"
                f"{theme.retryIcon} **Player Sync**\n"
                f"└ Keep member names, levels, states and power up to date automatically\n"
                f"{theme.lowerDivider}"
            )
            if not alliances_with_counts:
                description += (
                    f"\n\n{theme.deniedIcon} No alliances are visible to you yet. "
                    f"Use **Add Alliance** to create one."
                )

            embed = discord.Embed(
                title=f"{theme.allianceIcon} Alliances",
                description=description,
                color=theme.emColor1,
            )

            view = AllianceManagementEntryView(self, alliances_with_counts, tier)
            await safe_edit_message(interaction, embed=embed, view=view, content=None)

        except Exception as e:
            await report_failed_click(interaction, "show_alliance_management", e, MENU_OPEN_FAILED)

    async def show_alliance_hub(self, interaction: discord.Interaction, alliance_id: int):
        """Per-alliance hub — all per-alliance actions for one alliance."""
        try:
            if await _deny_alliance_access(interaction, alliance_id):
                return
            with sqlite3.connect('db/alliance.sqlite') as db:
                cursor = db.cursor()
                cursor.execute(
                    "SELECT name, kid, COALESCE(state_locked, 0), COALESCE(multistate, 0) "
                    "FROM alliance_list WHERE alliance_id = ?",
                    (alliance_id,),
                )
                row = cursor.fetchone()
            if not row:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Alliance {alliance_id} not found.",
                    ephemeral=True,
                )
                return
            alliance_name, alliance_kid, state_locked, multistate = row

            with sqlite3.connect('db/alliance.sqlite') as db:
                cursor = db.cursor()
                cursor.execute(
                    "SELECT COALESCE(auto_remove_on_transfer, 0) FROM alliancesettings WHERE alliance_id = ?",
                    (alliance_id,),
                )
                arow = cursor.fetchone()
            auto_remove = bool(arow[0]) if arow else False

            with sqlite3.connect('db/users.sqlite') as db:
                cursor = db.cursor()
                cursor.execute(
                    "SELECT COUNT(*), AVG(furnace_lv), MAX(furnace_lv) "
                    "FROM users WHERE alliance = ?",
                    (alliance_id,),
                )
                count, avg_fl, max_fl = cursor.fetchone()
            count = count or 0

            if count > 0:
                avg_label = self._fc_label(int(avg_fl) if avg_fl else 0)
                max_label = self._fc_label(int(max_fl) if max_fl else 0)
                stats_line = (
                    f"`{count}` member{'s' if count != 1 else ''} · "
                    f"Highest `{max_label}` · Avg `{avg_label}`"
                )
            else:
                stats_line = "_No members yet. Use **Add Members** to get started_"

            if multistate:
                state_line = f"{theme.globeIcon} **State:** _multistate_ (members from many states)"
            elif state_locked and alliance_kid is not None:
                state_line = f"{theme.globeIcon} **State:** locked to `#{alliance_kid}`"
            elif alliance_kid is not None:
                state_line = f"{theme.globeIcon} **State:** `#{alliance_kid}` (home state, not locked)"
            else:
                state_line = f"{theme.globeIcon} **State:** _not set_"

            tier = PermissionManager.get_tier(interaction.user.id)
            accessible, _ = PermissionManager.get_admin_alliances(
                interaction.user.id, interaction.guild_id
            )
            counts = self._member_counts()
            alliances_with_counts = [
                (aid, name, counts.get(str(aid), 0)) for aid, name in accessible
            ]

            embed = discord.Embed(
                title=f"{theme.allianceIcon} {alliance_name}",
                description=(
                    f"{theme.membersIcon} {stats_line}\n"
                    f"{state_line}\n\n"
                    f"Pick an action below, or use the dropdown to switch "
                    f"to a different alliance.\n\n"
                    f"**Actions**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.membersIcon} **Manage Members**\n"
                    f"└ View, add, transfer, export and remove members\n\n"
                    f"{theme.announceIcon} **Channel Setup**\n"
                    f"└ Set this alliance's ID, Activity Log, Redemption Log and Sync Log channels\n\n"
                    f"{theme.editListIcon} **Edit Name**\n"
                    f"└ Rename this alliance\n\n"
                    f"{theme.globeIcon} **Set State**\n"
                    f"└ Set the home state new members inherit\n\n"
                    f"{theme.listIcon} **History**\n"
                    f"└ Furnace level, power and nickname changes per member\n\n"
                    f"{theme.chartIcon} **Power Rankings**\n"
                    f"└ Members ranked by power and attendance\n\n"
                    f"{theme.lockIcon} **State Lock**\n"
                    f"└ Only allow members from the home state\n\n"
                    f"{theme.membersIcon} **Auto-remove Transfers**\n"
                    f"└ Drop members who transfer to another state\n\n"
                    f"{theme.trashIcon} **Delete Alliance**\n"
                    f"└ Permanently remove this alliance and all related data\n"
                    f"{theme.lowerDivider}"
                ),
                color=theme.emColor1,
            )

            view = AllianceHubView(
                self, alliance_id, alliance_name, tier, alliances_with_counts,
                state_locked=state_locked, alliance_kid=alliance_kid,
                auto_remove=auto_remove,
            )
            await safe_edit_message(interaction, embed=embed, view=view, content=None)

        except Exception as e:
            await report_failed_click(interaction, "show_alliance_hub", e, MENU_OPEN_FAILED)


    def _fc_label(self, fl: int) -> str:
        """Render a furnace_lv int as e.g. 'FC 8 - 2'. Falls back to the int."""
        cog = self.bot.get_cog("AllianceMemberOperations")
        if cog and hasattr(cog, 'level_mapping'):
            return cog.level_mapping.get(fl, str(fl))
        return str(fl)

    async def show_self_registration(self, interaction: discord.Interaction):
        """Unified Self-Registration menu — global toggle + ID channel scan settings."""
        try:
            if not await _require_registration_admin(interaction):
                return
            view = SelfRegistrationView(self)
            await view.show(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_self_registration", e, MENU_OPEN_FAILED)

    async def show_permissions(self, interaction: discord.Interaction):
        """Display the Permissions sub-menu (admin management).

        Entry point for the rebuilt admin manager: a paginated list of
        admins with tier badges, plus the claim-owner banner when an
        unowned bot needs a Bot Owner picked.
        """
        try:
            _, is_global = PermissionManager.is_admin(interaction.user.id)
            if not is_global:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Only global administrators can access permissions management.",
                    ephemeral=True,
                )
                return
            view = AdminManagerView(self, interaction.user.id)
            # refresh_data resolves each admin's name; defer first so the later edit can't 404 (10062).
            if not interaction.response.is_done():
                await interaction.response.defer()
            await view.refresh_data(self.bot)
            embed = view.build_embed()
            await safe_edit_message(interaction, embed=embed, view=view, content=None)
        except Exception as e:
            await report_failed_click(interaction, "show_permissions", e, MENU_OPEN_FAILED)

    async def show_maintenance(self, interaction: discord.Interaction):
        """Display the Maintenance sub-menu."""
        try:
            _, is_global = PermissionManager.is_admin(interaction.user.id)

            embed = discord.Embed(
                title=f"{theme.robotIcon} Maintenance",
                description=(
                    f"Bot maintenance and support options:\n\n"
                    f"**Available Operations**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.refreshIcon} **Check for Updates**\n"
                    f"└ Check for and install bot updates (Global Admin only)\n\n"
                    f"{theme.archiveIcon} **Backup System**\n"
                    f"└ Create / view / clean local + DM backups (Global Admin only)\n\n"
                    f"{theme.heartIcon} **Bot Health**\n"
                    f"└ API status, DB health, system info, restart, cleanup tools (Global Admin only)\n\n"
                    f"{theme.robotIcon} **Bot Presence**\n"
                    f"└ Set the bot's Discord activity status (Global Admin only)\n\n"
                    f"{theme.supportIcon} **Request Support**\n"
                    f"└ Open a support DM with logs attached\n\n"
                    f"{theme.infoIcon} **About Project**\n"
                    f"└ View project info, links, and credits\n\n"
                    f"{theme.globeIcon} **External OCR Service**\n"
                    f"└ Set the OCR service URL, or blank for local OCR (Global Admin only)\n\n"
                    f"{theme.shutdownDoorIcon} **Leave a Server**\n"
                    f"└ See every server the bot is in and make it leave one (Bot Owner only)\n"
                    f"{theme.lowerDivider}"
                ),
                color=theme.emColor1
            )

            view = MaintenanceView(self, is_global, PermissionManager.is_owner(interaction.user.id))
            await safe_edit_message(interaction, embed=embed, view=view, content=None)

        except Exception as e:
            await report_failed_click(interaction, "show_maintenance", e, MENU_OPEN_FAILED)


# ============================================================================
# Main Menu View
# ============================================================================

class MainMenuView(discord.ui.View):
    """Main menu with 8 category buttons."""

    def __init__(self, cog):
        super().__init__(timeout=None)
        self.cog = cog

    @discord.ui.button(
        label="Alliances",
        emoji=theme.allianceIcon,
        style=discord.ButtonStyle.primary,
        custom_id="alliance_management",
        row=0
    )
    async def alliance_management_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_alliance_management(interaction)

    @discord.ui.button(
        label="Gift Codes",
        emoji=theme.giftIcon,
        style=discord.ButtonStyle.primary,
        custom_id="gift_codes",
        row=0
    )
    async def gift_codes_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            gift_cog = self.cog.bot.get_cog("GiftOperations")
            if gift_cog:
                await gift_cog.show_gift_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Gift Operations module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Gift Codes menu: {e}")
            print(f"Error loading Gift Codes menu: {e}")

    @discord.ui.button(
        label="Notifications",
        emoji=theme.bellIcon,
        style=discord.ButtonStyle.primary,
        custom_id="notifications",
        row=0
    )
    async def notifications_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            notification_cog = self.cog.bot.get_cog("NotificationSystem")
            if notification_cog:
                await notification_cog.show_notification_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Notification System module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Notifications menu: {e}")
            print(f"Error loading Notifications menu: {e}")

    @discord.ui.button(
        label="Attendance",
        emoji=theme.listIcon,
        style=discord.ButtonStyle.primary,
        custom_id="attendance_tracking",
        row=1
    )
    async def attendance_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            attendance_cog = self.cog.bot.get_cog("Attendance")
            if attendance_cog:
                await attendance_cog.show_attendance_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Attendance System module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Attendance menu: {e}")
            print(f"Error loading Attendance menu: {e}")

    @discord.ui.button(
        label="Bear Tracking",
        emoji=theme.chartIcon,
        style=discord.ButtonStyle.primary,
        custom_id="bear_tracking",
        row=1
    )
    async def bear_tracking_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            bear_cog = self.cog.bot.get_cog("BearTrack")
            if bear_cog:
                await bear_cog.show_bear_track_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Bear Tracking module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Bear Tracking menu: {e}")
            print(f"Error loading Bear Tracking menu: {e}")

    @discord.ui.button(
        label="Minister Scheduling",
        emoji=theme.ministerIcon,
        style=discord.ButtonStyle.primary,
        custom_id="minister_scheduling",
        row=1
    )
    async def minister_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            minister_cog = self.cog.bot.get_cog("MinisterMenu")
            if minister_cog:
                await minister_cog.show_minister_channel_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Minister Scheduling module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Minister menu: {e}")
            print(f"Error loading Minister menu: {e}")

    @discord.ui.button(
        label="Themes",
        emoji=theme.paletteIcon,
        style=discord.ButtonStyle.primary,
        custom_id="themes",
        row=2
    )
    async def themes_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            theme_cog = self.cog.bot.get_cog("Theme")
            if theme_cog:
                await theme_cog.show_theme_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Theme module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Theme menu: {e}")
            print(f"Error loading Theme menu: {e}")

    @discord.ui.button(
        label="Permissions",
        emoji=theme.lockIcon,
        style=discord.ButtonStyle.primary,
        custom_id="permissions_top",
        row=2
    )
    async def permissions_top_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_permissions(interaction)

    @discord.ui.button(
        label="Maintenance",
        emoji=theme.robotIcon,
        style=discord.ButtonStyle.primary,
        custom_id="maintenance",
        row=2
    )
    async def maintenance_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_maintenance(interaction)


# ============================================================================
# Alliances View
# ============================================================================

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


class AllianceManagementEntryView(discord.ui.View):
    """Entry view: pick an alliance to manage, or run a bulk action across
    alliances. Bulk action buttons gate on tier (Owner/Global/Server can use
    them all; Alliance tier can only use Transfer if they cover 2+ alliances)."""

    def __init__(self, cog, alliances_with_counts, tier: str):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.alliances = alliances_with_counts  # [(alliance_id, name, count), ...]
        self.tier = tier
        self.page = 0
        self.max_page = max(0, (len(alliances_with_counts) - 1) // 25)
        self._build_select()
        self._apply_permission_gates()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have admin permissions.",
                ephemeral=True,
            )
        return is_admin

    def _apply_permission_gates(self):
        is_server_or_above = self.tier in (TIER_OWNER, TIER_GLOBAL, TIER_SERVER)
        is_global_or_above = self.tier in (TIER_OWNER, TIER_GLOBAL)
        can_transfer = is_server_or_above or len(self.alliances) >= 2

        gates = {
            "alliance_entry_add": is_server_or_above,
            "alliance_entry_transfer": can_transfer,
            "alliance_entry_export": is_server_or_above,
            "alliance_entry_registration": is_global_or_above,
            "alliance_entry_member_states": is_global_or_above,
            "alliance_entry_player_sync": is_global_or_above,
        }
        for child in self.children:
            if isinstance(child, discord.ui.Button):
                allowed = gates.get(getattr(child, "custom_id", None))
                if allowed is False:
                    child.disabled = True

    def _build_select(self):
        for item in self.children[:]:
            if isinstance(item, discord.ui.Select):
                self.remove_item(item)

        if not self.alliances:
            return

        start = self.page * 25
        end = min(start + 25, len(self.alliances))
        page_items = self.alliances[start:end]

        options = [
            discord.SelectOption(
                label=name[:50],
                value=str(aid),
                description=f"ID: {aid} · {count} member{'s' if count != 1 else ''}"[:100],
                emoji=theme.allianceIcon,
            )
            for aid, name, count in page_items
        ]
        placeholder = f"{theme.allianceIcon} Pick an alliance to manage…"
        if self.max_page > 0:
            placeholder += f" (Page {self.page + 1}/{self.max_page + 1})"
        select = discord.ui.Select(placeholder=placeholder, options=options, row=0)
        select.callback = self._on_select
        self.add_item(select)

        for item in self.children:
            if isinstance(item, discord.ui.Button) and getattr(item, 'custom_id', None) == "alliance_entry_prev":
                item.disabled = self.page == 0
            elif isinstance(item, discord.ui.Button) and getattr(item, 'custom_id', None) == "alliance_entry_next":
                item.disabled = self.page >= self.max_page

    async def _on_select(self, interaction: discord.Interaction):
        select = next(c for c in self.children if isinstance(c, discord.ui.Select))
        alliance_id = int(select.values[0])
        await self.cog.show_alliance_hub(interaction, alliance_id)

    @discord.ui.button(
        emoji=theme.prevIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="alliance_entry_prev",
        row=1,
    )
    async def prev_page(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self._build_select()
        await interaction.response.edit_message(view=self)

    @discord.ui.button(
        emoji=theme.nextIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="alliance_entry_next",
        row=1,
    )
    async def next_page(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.max_page, self.page + 1)
        self._build_select()
        await interaction.response.edit_message(view=self)

    @discord.ui.button(
        label="Add Alliance",
        emoji=theme.addIcon,
        style=discord.ButtonStyle.success,
        custom_id="alliance_entry_add",
        row=2,
    )
    async def add_alliance(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "Alliance",
            "show_add_alliance_for",
            missing_label="Alliance",
        )

    @discord.ui.button(
        label="Self-Registration",
        emoji=theme.userIcon,
        style=discord.ButtonStyle.success,
        custom_id="alliance_entry_registration",
        row=2,
    )
    async def registration(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_self_registration(interaction)

    @discord.ui.button(
        label="Transfer Members",
        emoji=theme.transferIcon,
        style=discord.ButtonStyle.primary,
        custom_id="alliance_entry_transfer",
        row=2,
    )
    async def transfer_members(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceMemberOperations",
            "show_transfer_members",
            missing_label="Member Management",
        )

    @discord.ui.button(
        label="Export Members",
        emoji=theme.exportIcon,
        style=discord.ButtonStyle.primary,
        custom_id="alliance_entry_export",
        row=2,
    )
    async def export_members(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceMemberOperations",
            "show_export_members",
            missing_label="Member Management",
        )

    @discord.ui.button(
        label="Member States",
        emoji=theme.globeIcon,
        style=discord.ButtonStyle.primary,
        custom_id="alliance_entry_member_states",
        row=3,
    )
    async def member_states(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "GiftOperations",
            "show_state_management",
            missing_label="Gift Codes",
        )

    @discord.ui.button(
        label="Player Sync",
        emoji=theme.retryIcon,
        style=discord.ButtonStyle.primary,
        custom_id="alliance_entry_player_sync",
        row=3,
    )
    async def player_sync(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceApiSync",
            "show_player_sync",
            missing_label="Player Sync",
        )

    @discord.ui.button(
        label="Main Menu",
        emoji=theme.homeIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="alliance_entry_main_menu",
        row=3,
    )
    async def main_menu(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_main_menu(interaction)


class AllianceHubView(discord.ui.View):
    """Per-alliance hub. Layout:
      row 0: alliance switch dropdown
      row 1: Manage Members | Channel Setup
      row 2: Edit Name | Set State | History | Power Rankings
      row 3: State Lock | Auto-remove Transfers   (long toggle labels, own row)
      row 4: Back | Delete Alliance
    """

    def __init__(self, cog, alliance_id: int, alliance_name: str,
                 tier: str, alliances_with_counts: list,
                 state_locked: bool = False, alliance_kid=None,
                 auto_remove: bool = False):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.tier = tier
        self.alliances = alliances_with_counts  # [(aid, name, count), ...]
        self.state_locked = bool(state_locked)
        self.alliance_kid = alliance_kid
        self.auto_remove = bool(auto_remove)
        self._build_select()
        self._build_lock_toggle()
        self._build_auto_remove_toggle()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return not await _deny_alliance_access(interaction, self.alliance_id)

    def _build_lock_toggle(self):
        # State Lock reads/writes state_locked; label + color reflect the current state.
        btn = discord.ui.Button(
            label=f"State Lock: {'On' if self.state_locked else 'Off'}",
            emoji=theme.lockIcon,
            style=discord.ButtonStyle.success if self.state_locked else discord.ButtonStyle.secondary,
            row=3,
        )
        btn.callback = self._on_lock_toggle
        self.add_item(btn)

    async def _on_lock_toggle(self, interaction: discord.Interaction):
        if self.alliance_kid is None:
            await interaction.response.send_message(
                f"{theme.warnIcon} Set a home state first (**Set State**) before locking.",
                ephemeral=True,
            )
            return
        new_val = 0 if self.state_locked else 1
        try:
            with sqlite3.connect('db/alliance.sqlite', timeout=30.0) as conn:
                conn.execute(
                    "UPDATE alliance_list SET state_locked = ? WHERE alliance_id = ?",
                    (new_val, self.alliance_id),
                )
                conn.commit()
        except Exception as e:
            logger.error(f"Error toggling state lock on alliance {self.alliance_id}: {e}")
            print(f"Error toggling state lock on alliance {self.alliance_id}: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to update the state lock.", ephemeral=True
            )
            return
        await self.cog.show_alliance_hub(interaction, self.alliance_id)

    def _build_auto_remove_toggle(self):
        # Auto-remove Transfers reads/writes auto_remove_on_transfer; label + color reflect the current state.
        btn = discord.ui.Button(
            label=f"Auto-remove Transfers: {'On' if self.auto_remove else 'Off'}",
            emoji=theme.membersIcon,
            style=discord.ButtonStyle.success if self.auto_remove else discord.ButtonStyle.secondary,
            row=3,
        )
        btn.callback = self._on_auto_remove_toggle
        self.add_item(btn)

    async def _on_auto_remove_toggle(self, interaction: discord.Interaction):
        new_val = 0 if self.auto_remove else 1
        try:
            with sqlite3.connect('db/alliance.sqlite', timeout=30.0) as conn:
                conn.execute(
                    "INSERT OR IGNORE INTO alliancesettings (alliance_id) VALUES (?)",
                    (self.alliance_id,),
                )
                conn.execute(
                    "UPDATE alliancesettings SET auto_remove_on_transfer = ? WHERE alliance_id = ?",
                    (new_val, self.alliance_id),
                )
                conn.commit()
        except Exception as e:
            logger.error(f"Error toggling auto-remove on alliance {self.alliance_id}: {e}")
            print(f"Error toggling auto-remove on alliance {self.alliance_id}: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to update auto-remove.", ephemeral=True
            )
            return
        await self.cog.show_alliance_hub(interaction, self.alliance_id)

    def _build_select(self):
        # Drop any existing select first (for rebuilds)
        for item in self.children[:]:
            if isinstance(item, discord.ui.Select):
                self.remove_item(item)

        # Show only when there's something to switch TO
        switchable = [a for a in self.alliances if a[0] != self.alliance_id]
        if not switchable:
            return

        # Discord caps at 25 options; if there are more, show the first 25
        # alphabetically (acceptable simplification — large guilds are rare).
        options = [
            discord.SelectOption(
                label=name[:50],
                value=str(aid),
                description=f"ID: {aid} · {count} member{'s' if count != 1 else ''}"[:100],
                emoji=theme.allianceIcon,
            )
            for aid, name, count in sorted(switchable, key=lambda a: a[1].lower())[:25]
        ]
        select = discord.ui.Select(
            placeholder=f"{theme.refreshIcon} Switch alliance…",
            options=options, row=0,
        )
        select.callback = self._on_switch
        self.add_item(select)

    async def _on_switch(self, interaction: discord.Interaction):
        select = next(c for c in self.children if isinstance(c, discord.ui.Select))
        await self.cog.show_alliance_hub(interaction, int(select.values[0]))

    # ── Primary actions (row 1, green) ──

    @discord.ui.button(label="Manage Members", emoji=theme.membersIcon,
                       style=discord.ButtonStyle.success, row=1)
    async def manage_members(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceMemberOperations",
            "show_manage_members_for", self.alliance_id,
            missing_label="Member Management",
        )

    @discord.ui.button(label="Channel Setup", emoji=theme.announceIcon,
                       style=discord.ButtonStyle.success, row=1)
    async def channel_setup(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceChannels",
            "show_channel_setup_for", self.alliance_id,
            missing_label="Channel Setup",
        )

    # ── Secondary actions (row 2) ──

    @discord.ui.button(label="Edit Name", emoji=theme.editListIcon,
                       style=discord.ButtonStyle.primary, row=2)
    async def edit_name(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "Alliance",
            "show_edit_name_for", self.alliance_id,
            missing_label="Alliance",
        )

    @discord.ui.button(label="Set State", emoji=theme.globeIcon,
                       style=discord.ButtonStyle.primary, row=2)
    async def set_state(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "Alliance",
            "show_edit_state_for", self.alliance_id,
            missing_label="Alliance",
        )

    @discord.ui.button(label="History", emoji=theme.listIcon,
                       style=discord.ButtonStyle.secondary, row=2)
    async def history(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceHistory",
            "show_history_for", self.alliance_id,
            missing_label="Alliance History",
        )

    @discord.ui.button(label="Power Rankings", emoji=theme.chartIcon,
                       style=discord.ButtonStyle.secondary, row=2)
    async def power_rankings(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "AllianceMemberOperations",
            "show_power_rankings_for", self.alliance_id,
            missing_label="Alliance Members",
        )

    # ── Nav (row 4) ──

    @discord.ui.button(label="Back", emoji=theme.backIcon,
                       style=discord.ButtonStyle.secondary, row=4)
    async def back(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_alliance_management(interaction)

    @discord.ui.button(label="Delete Alliance", emoji=theme.trashIcon,
                       style=discord.ButtonStyle.danger, row=4)
    async def delete_alliance(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(
            interaction, self.cog.bot, "Alliance",
            "show_delete_alliance_for", self.alliance_id,
            missing_label="Alliance",
        )


# ============================================================================
# Self-Registration View
# ============================================================================

class SelfRegistrationView(discord.ui.View):
    """Unified Self-Registration menu. Surfaces global state + lets the admin
    toggle the `/register` slash command and tweak how ID channels behave
    (startup scan, scan limit, auto-delete timer)."""

    DEFAULT_SETTINGS = {
        "scan_enabled": 1,
        "scan_limit": 50,
        "delete_after": 10,
        "respond_to_invalid": 0,
    }

    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _require_registration_admin(interaction)

    def _get_settings(self, guild_id):
        id_cog = self.cog.bot.get_cog("AllianceIDChannel")
        if id_cog and guild_id is not None:
            try:
                return id_cog.get_guild_settings(guild_id)
            except Exception:
                pass
        return dict(self.DEFAULT_SETTINGS)

    def _is_register_enabled(self) -> bool:
        register_cog = self.cog.bot.get_cog("AllianceRegistration")
        return bool(register_cog and register_cog.is_registration_enabled())

    def _moves_allowed(self) -> bool:
        from .alliance_registration import moves_allowed
        return moves_allowed()

    def build_embed(self, interaction: discord.Interaction) -> discord.Embed:
        register_enabled = self._is_register_enabled()
        settings = self._get_settings(interaction.guild_id)
        scan_enabled = bool(settings.get("scan_enabled", 1))
        scan_limit = settings.get("scan_limit", 50)
        delete_after = settings.get("delete_after")
        respond_invalid = bool(settings.get("respond_to_invalid", 0))
        delete_text = (
            "Permanent (no auto-delete)" if delete_after is None
            else f"{delete_after} seconds"
        )

        register_status = (
            f"{theme.verifiedIcon} **Self-Registration:** `enabled`"
            if register_enabled
            else f"{theme.deniedIcon} **Self-Registration:** `disabled`"
        )
        moves_status = (
            f"{theme.verifiedIcon} **Alliance Moves:** `enabled`"
            if self._moves_allowed()
            else f"{theme.deniedIcon} **Alliance Moves:** `disabled`"
        )
        scan_status = (
            f"{theme.verifiedIcon} **Startup Scan:** `enabled`"
            if scan_enabled
            else f"{theme.deniedIcon} **Startup Scan:** `disabled`"
        )
        respond_status = (
            f"{theme.verifiedIcon} **Reply to Invalid Posts:** `enabled`"
            if respond_invalid
            else f"{theme.deniedIcon} **Reply to Invalid Posts:** `disabled`"
        )

        return discord.Embed(
            title=f"{theme.userIcon} Self-Registration",
            description=(
                f"Configure how players join their alliance through the bot.\n\n"
                f"**Joining and Moving**\n"
                f"{theme.upperDivider}\n"
                f"{register_status}\n"
                f"└ Players run `/register <id> <alliance>` to add themselves\n"
                f"└ Doesn't require the bot to read messages in any channel\n\n"
                f"{moves_status}\n"
                f"└ Players can move themselves with `/register` or an ID channel\n"
                f"{theme.lowerDivider}\n\n"
                f"**ID Channel Behavior** _(applies to all configured ID channels)_\n"
                f"{theme.upperDivider}\n"
                f"{scan_status}\n"
                f"└ Catch IDs posted while the bot was offline\n\n"
                f"{respond_status}\n"
                f"└ React + reply when someone posts non-numeric content\n"
                f"└ Disable this to silently ignore chatter in misconfigured channels\n\n"
                f"{theme.listIcon} **Scan Limit:** `{scan_limit}` messages per channel\n"
                f"└ Max messages checked on each scan\n\n"
                f"{theme.editListIcon} **Auto-Delete Replies:** `{delete_text}`\n"
                f"└ How long bot replies (errors, warnings) stay visible\n"
                f"{theme.lowerDivider}\n\n"
                f"_Per-alliance ID channels are configured in_ "
                f"**Alliances → _alliance_ → Channel Setup**."
            ),
            color=theme.emColor1,
        )

    def _add_toggle(self, label_prefix: str, emoji, enabled: bool, callback, row: int):
        btn = discord.ui.Button(
            label=f"{label_prefix}: {'On' if enabled else 'Off'}",
            emoji=emoji,
            style=discord.ButtonStyle.success if enabled else discord.ButtonStyle.secondary,
            row=row,
        )
        btn.callback = callback
        self.add_item(btn)

    def _build_components(self, interaction: discord.Interaction):
        self.clear_items()
        register_enabled = self._is_register_enabled()
        settings = self._get_settings(interaction.guild_id)
        scan_enabled = bool(settings.get("scan_enabled", 1))
        respond_invalid = bool(settings.get("respond_to_invalid", 0))

        self._add_toggle("Self-Registration", theme.userIcon, register_enabled,
                         self._toggle_register, row=0)
        self._add_toggle("Alliance Moves", theme.transferIcon, self._moves_allowed(),
                         self._toggle_moves, row=0)
        self._add_toggle("Startup Scan", theme.refreshIcon, scan_enabled,
                         self._toggle_scan, row=1)
        self._add_toggle("Reply to Invalid", theme.deniedIcon, respond_invalid,
                         self._toggle_respond, row=1)

        scan_limit_btn = discord.ui.Button(
            label="Edit Scan Limit", emoji=theme.listIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        scan_limit_btn.callback = self._edit_scan_limit
        self.add_item(scan_limit_btn)

        delete_btn = discord.ui.Button(
            label="Edit Auto-Delete", emoji=theme.editListIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        delete_btn.callback = self._edit_delete_after
        self.add_item(delete_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        back_btn.callback = self._back
        self.add_item(back_btn)

    async def show(self, interaction: discord.Interaction):
        self._build_components(interaction)
        await safe_edit_message(
            interaction, embed=self.build_embed(interaction), view=self, content=None
        )

    async def _toggle_register(self, interaction: discord.Interaction):
        register_cog = self.cog.bot.get_cog("AllianceRegistration")
        if not register_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Registration module not found.",
                ephemeral=True,
            )
            return
        register_cog.set_registration_enabled(not register_cog.is_registration_enabled())
        await self.show(interaction)

    async def _toggle_moves(self, interaction: discord.Interaction):
        from .alliance_registration import set_moves_allowed
        set_moves_allowed(not self._moves_allowed())
        await self.show(interaction)

    async def _toggle_scan(self, interaction: discord.Interaction):
        id_cog = self.cog.bot.get_cog("AllianceIDChannel")
        if not id_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID Channel module not found.",
                ephemeral=True,
            )
            return
        settings = self._get_settings(interaction.guild_id)
        new_value = 0 if settings.get("scan_enabled", 1) else 1
        id_cog.ensure_guild_settings(interaction.guild_id)
        with sqlite3.connect('db/id_channel.sqlite') as db:
            cursor = db.cursor()
            cursor.execute(
                "UPDATE id_channel_settings SET scan_enabled = ? WHERE guild_id = ?",
                (new_value, interaction.guild_id),
            )
            db.commit()
        await self.show(interaction)

    async def _toggle_respond(self, interaction: discord.Interaction):
        id_cog = self.cog.bot.get_cog("AllianceIDChannel")
        if not id_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID Channel module not found.",
                ephemeral=True,
            )
            return
        settings = self._get_settings(interaction.guild_id)
        new_value = 0 if settings.get("respond_to_invalid", 0) else 1
        id_cog.ensure_guild_settings(interaction.guild_id)
        with sqlite3.connect('db/id_channel.sqlite') as db:
            cursor = db.cursor()
            cursor.execute(
                "UPDATE id_channel_settings SET respond_to_invalid = ? WHERE guild_id = ?",
                (new_value, interaction.guild_id),
            )
            db.commit()
        await self.show(interaction)

    async def _edit_scan_limit(self, interaction: discord.Interaction):
        from .alliance_id_channel import ScanLimitModal
        id_cog = self.cog.bot.get_cog("AllianceIDChannel")
        if not id_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID Channel module not found.", ephemeral=True
            )
            return
        settings = self._get_settings(interaction.guild_id)
        await interaction.response.send_modal(
            ScanLimitModal(id_cog, settings.get("scan_limit", 50), refresh=self.show)
        )

    async def _edit_delete_after(self, interaction: discord.Interaction):
        from .alliance_id_channel import DeleteAfterModal
        id_cog = self.cog.bot.get_cog("AllianceIDChannel")
        if not id_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID Channel module not found.", ephemeral=True
            )
            return
        settings = self._get_settings(interaction.guild_id)
        delete_after = settings.get("delete_after")
        current = delete_after if delete_after is not None else 0
        await interaction.response.send_modal(
            DeleteAfterModal(id_cog, current, refresh=self.show)
        )

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_alliance_management(interaction)


# ============================================================================
# Permissions View
# ============================================================================

class AdminManagerView(discord.ui.View):
    """Paginated admin list with tier badges, claim-owner banner, and the
    Add-Admin entry point. Selecting an admin opens AdminContextView."""

    PAGE_SIZE = 25  # Discord SelectOption max per dropdown

    def __init__(self, cog, viewer_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.page = 0
        # Populated by refresh_data():
        self.admins: list = []
        self.owner_id = None
        self._names: dict = {}

    async def refresh_data(self, bot):
        """Reload admin list + display names. Call before build_embed/_build."""
        self.admins = PermissionManager.list_admins()
        self.owner_id = PermissionManager.get_owner_id()
        names = await asyncio.gather(
            *(_resolve_user_name(bot, a['id']) for a in self.admins)
        )
        self._names = {a['id']: n for a, n in zip(self.admins, names)}
        self._build()

    def _total_pages(self) -> int:
        return max(1, -(-len(self.admins) // self.PAGE_SIZE))

    def build_embed(self) -> discord.Embed:
        owner_admin = next((a for a in self.admins if a['is_owner']), None)
        owner_name = self._names.get(owner_admin['id']) if owner_admin else None

        if owner_admin is not None:
            owner_line = f"{theme.crownIcon} `{owner_name}` (`{owner_admin['id']}`)"
        else:
            owner_line = (
                f"{theme.warnIcon} **Not yet claimed.** The first Global admin to "
                f"click **Claim Bot Owner** below becomes the permanent owner."
            )

        # Tier breakdown
        counts = {TIER_OWNER: 0, TIER_GLOBAL: 0, TIER_SERVER: 0, TIER_ALLIANCE: 0}
        for a in self.admins:
            counts[a['tier']] = counts.get(a['tier'], 0) + 1

        embed = discord.Embed(
            title=f"{theme.lockIcon} Permissions",
            description=(
                f"Permissions system allows you to configure access levels for admins. "
                f"Higher tiers can do everything lower tiers can, and when someone holds "
                f"more than one grant (their own or via roles) the broadest one wins, with "
                f"alliance scopes combined. Use the dropdowns below to add a new admin or "
                f"open an existing one to change their tier, scope, or remove them.\n\n"
                f"**Tiers**\n"
                f"{theme.upperDivider}\n"
                f"{theme.crownIcon} **Bot Owner** — recovery anchor; only one; "
                f"changed via Transfer Owner\n"
                f"{theme.medalIcon} **Global Admin** — admin management + every "
                f"alliance on all servers\n"
                f"{theme.shieldIcon} **Server Admin** — manages all alliances "
                f"on their Discord server\n"
                f"{theme.pinIcon} **Alliance Admin** — limited to the specific "
                f"alliance(s) they're assigned to\n"
                f"{theme.membersIcon} **Roles** — any tier can also be granted to a "
                f"Discord role; every holder inherits it (**Manage Roles** below)\n"
                f"{theme.lowerDivider}\n\n"
                f"**Current state**\n"
                f"{theme.upperDivider}\n"
                f"**Bot Owner:** {owner_line}\n"
                f"**Total admins:** {len(self.admins)} "
                f"· {counts[TIER_GLOBAL]} Global · {counts[TIER_SERVER]} Server · "
                f"{counts[TIER_ALLIANCE]} Alliance\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        if self.admins:
            total_pages = self._total_pages()
            start = self.page * self.PAGE_SIZE
            end = min(start + self.PAGE_SIZE, len(self.admins))
            lines = []
            for a in self.admins[start:end]:
                name = self._names.get(a['id']) or f"User {a['id']}"
                icon = _tier_icon(a['tier'])
                tier_text = _tier_label(a['tier'])
                if a['tier'] == TIER_ALLIANCE:
                    tier_text += f" ({a['alliance_count']})"
                lines.append(f"{icon} **{name}** — {tier_text}")
            header = (
                f"Admins {start + 1}–{end} of {len(self.admins)}"
                if total_pages > 1 else f"Admins ({len(self.admins)})"
            )
            embed.add_field(name=header, value="\n".join(lines)[:1024], inline=False)
        else:
            embed.add_field(
                name="Admins (0)",
                value="*No admins yet. Use the user picker below to add the first one.*",
                inline=False,
            )
        return embed

    def _build(self):
        self.clear_items()

        # Row 0: Claim-Owner banner button (only when no owner exists).
        # Anyone with Global tier can click it; first click wins.
        if self.owner_id is None:
            claim_btn = discord.ui.Button(
                label="Claim Bot Owner",
                emoji=theme.crownIcon,
                style=discord.ButtonStyle.success,
                row=0,
            )
            claim_btn.callback = self._on_claim_owner
            self.add_item(claim_btn)

        # Row 1: Add admin via UserSelect (single user).
        add_select = discord.ui.UserSelect(
            placeholder="+ Add admin (pick a user)…",
            min_values=0, max_values=1, row=1,
        )
        add_select.callback = self._on_add_user_picked
        self.add_item(add_select)

        # Row 2: open-admin Select for the current page.
        if self.admins:
            start = self.page * self.PAGE_SIZE
            end = min(start + self.PAGE_SIZE, len(self.admins))
            options = []
            for a in self.admins[start:end]:
                name = self._names.get(a['id']) or f"User {a['id']}"
                tier = a['tier']
                desc = {
                    TIER_OWNER: "Bot Owner — recovery anchor",
                    TIER_GLOBAL: "Global — full access",
                    TIER_SERVER: "Server — all alliances on the server",
                    TIER_ALLIANCE: f"Alliance — {a['alliance_count']} alliance(s)",
                }.get(tier, tier)
                options.append(discord.SelectOption(
                    label=f"{name}"[:100],
                    value=str(a['id']),
                    description=desc[:100],
                    emoji=_tier_icon(tier),
                ))
            admin_select = discord.ui.Select(
                placeholder="Open an admin…",
                options=options, min_values=1, max_values=1, row=2,
            )
            admin_select.callback = self._on_admin_picked
            self.add_item(admin_select)

        # Row 3: pagination (only when needed).
        total_pages = self._total_pages()
        if total_pages > 1:
            prev_btn = discord.ui.Button(
                label="◀ Prev", style=discord.ButtonStyle.secondary,
                row=3, disabled=(self.page == 0),
            )
            prev_btn.callback = self._on_prev
            page_lbl = discord.ui.Button(
                label=f"Page {self.page + 1}/{total_pages}",
                style=discord.ButtonStyle.secondary,
                row=3, disabled=True,
            )
            next_btn = discord.ui.Button(
                label="Next ▶", style=discord.ButtonStyle.secondary,
                row=3, disabled=(self.page >= total_pages - 1),
            )
            next_btn.callback = self._on_next
            self.add_item(prev_btn)
            self.add_item(page_lbl)
            self.add_item(next_btn)

        # Row 4: View Audit Log + Back.
        audit_btn = discord.ui.Button(
            label="View Audit Log", style=discord.ButtonStyle.secondary,
            emoji=theme.infoIcon, row=4,
        )
        audit_btn.callback = self._on_view_audit
        self.add_item(audit_btn)

        roles_btn = discord.ui.Button(
            label="Manage Roles", style=discord.ButtonStyle.secondary,
            emoji=theme.membersIcon, row=4,
        )
        roles_btn.callback = self._on_manage_roles
        self.add_item(roles_btn)

        back_btn = discord.ui.Button(
            label="Back", style=discord.ButtonStyle.secondary,
            emoji=theme.backIcon, row=4,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    # ───── callbacks ─────

    async def _on_manage_roles(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        view = RoleManagerView(self.cog, self.viewer_id, parent_view=self)
        await view.refresh_data(self.cog.bot)
        await interaction.response.edit_message(embed=view.build_embed(), view=view)

    async def _on_view_audit(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        # Owner + Global only — re-check at click time.
        _, is_global = PermissionManager.is_admin(interaction.user.id)
        if not is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only Global admins and the Owner can view the audit log.",
                ephemeral=True,
            )
            return
        view = AuditLogView(self.cog.bot, viewer_id=interaction.user.id)
        await view.render(interaction)

    async def _on_claim_owner(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        _, is_global = PermissionManager.is_admin(self.viewer_id)
        if not is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only Global admins can claim ownership.",
                ephemeral=True,
            )
            return
        PermissionManager.claim_owner(self.viewer_id)
        await interaction.response.defer()
        await self.refresh_data(self.cog.bot)
        await interaction.edit_original_response(embed=self.build_embed(), view=self)

    async def _on_add_user_picked(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        users = interaction.data.get('values') or []
        if not users:
            await interaction.response.defer()
            return
        target_id = int(users[0])
        if any(a['id'] == target_id for a in self.admins):
            await interaction.response.send_message(
                f"{theme.warnIcon} <@{target_id}> is already an admin. Pick them from the list to edit.",
                ephemeral=True,
            )
            return
        view = AddAdminView(self.cog, self.viewer_id, target_id, parent_view=self)
        await view.refresh_data(self.cog.bot)
        await interaction.response.edit_message(embed=view.build_embed(), view=view)

    async def _on_admin_picked(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        target_id = int(interaction.data['values'][0])
        view = AdminContextView(self.cog, self.viewer_id, target_id, parent_view=self)
        await view.refresh_data(self.cog.bot)
        await interaction.response.edit_message(embed=view.build_embed(), view=view)

    async def _on_prev(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.page > 0:
            self.page -= 1
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_next(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.page < self._total_pages() - 1:
            self.page += 1
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await self.cog.show_main_menu(interaction)


def _format_audit_state(state):
    """Render a stored audit state. Translates legacy 'tier=X, alliances=[...]' entries too."""
    if not state:
        return "—"
    if state.startswith("tier="):
        tier_part = state.split(",", 1)[0].split("=", 1)[1].strip()
        tier_map = {"Owner": "Bot Owner", "Global": "Global Admin",
                    "Server": "Server Admin", "Alliance": "Alliance Admin"}
        label = tier_map.get(tier_part, tier_part)
        if "alliances=[" in state:
            try:
                inner = state.split("alliances=[", 1)[1].rsplit("]", 1)[0].strip()
                count = (inner.count(",") + 1) if inner else 0
                if count:
                    label += f" ({count} alliance{'s' if count != 1 else ''})"
            except Exception:
                pass
        return label
    return state


class AuditLogView(discord.ui.View):
    """Ephemeral, pagination-only viewer for permission_audit_log."""

    PAGE_SIZE = 10

    def __init__(self, bot, viewer_id: int):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.viewer_id = viewer_id
        self.page = 0
        self.total = 0

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.viewer_id:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This audit log was opened by someone else.",
                ephemeral=True,
            )
            return False
        return True

    def _total_pages(self) -> int:
        return max(1, -(-self.total // self.PAGE_SIZE))

    async def _build_embed(self) -> discord.Embed:
        rows, total = PermissionManager.get_audit_log_page(
            offset=self.page * self.PAGE_SIZE, limit=self.PAGE_SIZE,
        )
        self.total = total
        embed = discord.Embed(
            title=f"{theme.infoIcon} Permission Audit Log",
            color=theme.emColor1,
        )
        if not rows:
            embed.description = "*No permission changes have been logged yet.*"
            return embed
        action_meta = {
            "add_admin":      (theme.addIcon,      "Admin Added",       "added"),
            "set_tier":       (theme.transferIcon, "Tier Changed",      "updated"),
            "remove_admin":   (theme.trashIcon,    "Admin Removed",     "removed"),
            "transfer_owner": (theme.crownIcon,    "Owner Transferred", "transferred ownership to"),
        }
        blocks = []
        for r in rows:
            icon, label, verb = action_meta.get(
                r['action'], (theme.infoIcon, r['action'], "changed"),
            )
            try:
                ts = int(datetime.fromisoformat(r['timestamp']).timestamp())
                when = f"<t:{ts}:R>"
            except Exception:
                when = r['timestamp']
            before = _format_audit_state(r['before_state'])
            after = _format_audit_state(r['after_state'])
            blocks.append(
                f"{icon} **{label}** · {when}\n"
                f"<@{r['actor_id']}> {verb} <@{r['target_id']}>\n"
                f"{before} → **{after}**"
            )
        embed.description = "\n\n".join(blocks)
        start = self.page * self.PAGE_SIZE + 1
        end = min(start + self.PAGE_SIZE - 1, total)
        embed.set_footer(text=f"Entries {start}–{end} of {total}")
        return embed

    def _build_buttons(self):
        self.clear_items()
        total_pages = self._total_pages()
        prev_btn = discord.ui.Button(
            label="◀ Prev", style=discord.ButtonStyle.secondary,
            disabled=(self.page == 0),
        )
        prev_btn.callback = self._on_prev
        page_lbl = discord.ui.Button(
            label=f"Page {self.page + 1}/{total_pages}",
            style=discord.ButtonStyle.secondary, disabled=True,
        )
        next_btn = discord.ui.Button(
            label="Next ▶", style=discord.ButtonStyle.secondary,
            disabled=(self.page >= total_pages - 1),
        )
        next_btn.callback = self._on_next
        self.add_item(prev_btn)
        self.add_item(page_lbl)
        self.add_item(next_btn)

    async def render(self, interaction: discord.Interaction):
        embed = await self._build_embed()
        self._build_buttons()
        await interaction.response.send_message(embed=embed, view=self, ephemeral=True)

    async def _on_prev(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        embed = await self._build_embed()
        self._build_buttons()
        await interaction.response.edit_message(embed=embed, view=self)

    async def _on_next(self, interaction: discord.Interaction):
        self.page = min(self._total_pages() - 1, self.page + 1)
        embed = await self._build_embed()
        self._build_buttons()
        await interaction.response.edit_message(embed=embed, view=self)


async def _resolve_user_name(bot, user_id: int) -> str:
    user = bot.get_user(user_id)
    if user is None:
        try:
            user = await bot.fetch_user(user_id)
        except Exception:
            user = None
    return user.display_name if user else f"User {user_id}"


async def _resolve_role_name(bot, guild_id: int, role_id: int) -> str:
    """Role name if the guild + role are still cached, else a raw-id fallback
    (the grant is still removable even when the role no longer exists)."""
    guild = bot.get_guild(guild_id) if guild_id else None
    role = guild.get_role(role_id) if guild else None
    return role.name if role else f"Role {role_id}"


async def _return_to_parent(interaction, parent_view, bot):
    """Refresh the parent admin-list view and show it on the interaction's
    original message. Shared by every "go back" / "save and exit" callback.
    """
    if not interaction.response.is_done():
        await interaction.response.defer()
    await parent_view.refresh_data(bot)
    await interaction.edit_original_response(
        embed=parent_view.build_embed(), view=parent_view,
    )


class AdminContextView(discord.ui.View):
    """Per-admin actions: change tier, assign/unassign alliances, remove
    admin. Owner is tier-locked; only the owner sees Transfer Owner."""

    MAX_ALLIANCE_OPTIONS = 25  # Discord SelectOption limit

    def __init__(self, cog, viewer_id: int, target_id: int, parent_view: AdminManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.target_id = target_id
        self.parent_view = parent_view
        # Populated by refresh_data():
        self.target_name = None
        self.target_tier = TIER_NONE
        self.is_target_owner = False
        self.target_alliance_ids: list = []
        self.all_alliances: list = []          # [(id, name), ...]
        self.staged_tier = TIER_GLOBAL          # what the admin will be saved as
        self.staged_alliance_ids: list = []     # diffed against current on Save

    async def refresh_data(self, bot):
        self.target_name = await _resolve_user_name(bot, self.target_id)
        self.target_tier = PermissionManager.get_tier(self.target_id)
        self.is_target_owner = PermissionManager.is_owner(self.target_id)
        self.all_alliances = PermissionManager.list_alliances()
        self.target_alliance_ids = PermissionManager.get_admin_alliance_assignments(self.target_id)
        self.staged_tier = self.target_tier if self.target_tier != TIER_OWNER else TIER_GLOBAL
        self.staged_alliance_ids = list(self.target_alliance_ids)
        self._build()

    def build_embed(self) -> discord.Embed:
        tier = self.target_tier
        icon = _tier_icon(tier)
        embed = discord.Embed(
            title=f"{icon} {self.target_name}",
            description=(
                f"{theme.upperDivider}\n"
                f"**Tier:** {_tier_label(tier)}\n"
                f"**ID:** `{self.target_id}`\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        embed.add_field(
            name="Scope",
            value=_tier_blurb(tier, alliance_count=len(self.target_alliance_ids)),
            inline=False,
        )
        if tier == TIER_ALLIANCE and self.target_alliance_ids:
            id_to_name = {aid: name for aid, name in self.all_alliances}
            assigned = [
                f"`{id_to_name.get(aid, f'#{aid}')}`"
                for aid in self.target_alliance_ids
            ]
            embed.add_field(
                name=f"Assigned Alliances ({len(assigned)})",
                value=", ".join(assigned)[:1024],
                inline=False,
            )
        if self.is_target_owner:
            embed.set_footer(
                text="Bot Owner — tier locked. Use Transfer Owner to hand off to another Global."
            )
        elif tier == TIER_SERVER and self.staged_tier == TIER_ALLIANCE:
            embed.set_footer(
                text="⚠ Selecting alliances below will narrow access from 'all alliances on the server' to just those."
            )
        return embed

    def _build(self):
        self.clear_items()
        tier_select = _build_tier_select(
            self.staged_tier,
            disabled=self.is_target_owner,
            placeholder=("Owner — tier locked" if self.is_target_owner else "Tier"),
        )
        tier_select.callback = self._on_tier_change
        self.add_item(tier_select)

        if self.staged_tier == TIER_ALLIANCE and not self.is_target_owner and self.all_alliances:
            alliance_select = _build_alliance_select(
                self.all_alliances, self.staged_alliance_ids,
                max_options=self.MAX_ALLIANCE_OPTIONS,
            )
            alliance_select.callback = self._on_alliances_change
            self.add_item(alliance_select)

        # Row 2: Save / Remove / Back
        save_btn = discord.ui.Button(
            label="Save", emoji=theme.saveIcon,
            style=discord.ButtonStyle.success, row=2,
            disabled=self.is_target_owner,
        )
        save_btn.callback = self._on_save
        self.add_item(save_btn)

        remove_btn = discord.ui.Button(
            label="Remove Admin", emoji=theme.trashIcon,
            style=discord.ButtonStyle.danger, row=2,
            disabled=self.is_target_owner,
        )
        remove_btn.callback = self._on_remove
        self.add_item(remove_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

        # Row 3: Transfer Owner — only the actual current owner can hand off
        # ownership, and only when looking at themselves.
        if (self.is_target_owner and self.viewer_id == self.target_id):
            transfer_btn = discord.ui.Button(
                label="Transfer Owner", emoji=theme.crownIcon,
                style=discord.ButtonStyle.primary, row=3,
            )
            transfer_btn.callback = self._on_transfer_owner
            self.add_item(transfer_btn)

    # ───── callbacks ─────

    async def _on_tier_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_tier = interaction.data['values'][0]
        # Demoting to Server clears staged alliances (Server has none by definition).
        # Promoting to Alliance keeps current selections to allow editing.
        if self.staged_tier == TIER_SERVER:
            self.staged_alliance_ids = []
        elif self.staged_tier == TIER_GLOBAL:
            self.staged_alliance_ids = []
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_alliances_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_alliance_ids = _merge_alliance_pick(
            self.all_alliances, self.staged_alliance_ids,
            interaction.data.get('values') or [], self.MAX_ALLIANCE_OPTIONS,
        )
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_save(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.is_target_owner:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Owner tier cannot be changed via Save. Use Transfer Owner.",
                ephemeral=True,
            )
            return
        if self.staged_tier == TIER_ALLIANCE and not self.staged_alliance_ids:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Alliance tier needs at least one alliance picked. "
                f"Pick alliances or change tier to Server (manages all alliances).",
                ephemeral=True,
            )
            return
        before_state = PermissionManager.describe_state(self.target_id)
        try:
            PermissionManager.set_tier(
                self.target_id, self.staged_tier,
                alliance_ids=self.staged_alliance_ids if self.staged_tier == TIER_ALLIANCE else None,
            )
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "set_tier", self.target_id,
            before_state, PermissionManager.describe_state(self.target_id),
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _on_remove(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.is_target_owner:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Owner cannot be removed. Use Transfer Owner first.",
                ephemeral=True,
            )
            return
        if self.target_id == self.viewer_id:
            # Allowed — admin removing themselves — but block if it'd leave the bot with no Globals.
            if (self.target_tier in (TIER_OWNER, TIER_GLOBAL)
                    and PermissionManager.count_globals() <= 1):
                await interaction.response.send_message(
                    f"{theme.deniedIcon} You're the last Global admin; promote someone "
                    f"else to Global before removing yourself.",
                    ephemeral=True,
                )
                return
        confirm_view = _ConfirmActionView(
            self.viewer_id,
            on_confirm=lambda i: self._do_remove(i),
            on_cancel=lambda i: self._refresh_self(i),
        )
        embed = discord.Embed(
            title=f"{theme.warnIcon} Confirm Remove",
            description=(
                f"Remove **{self.target_name}** (`{self.target_id}`) — currently "
                f"**{_tier_label(self.target_tier)}**?\nThis cannot be undone."
            ),
            color=theme.emColor2,
        )
        await confirm_view.show(interaction, embed)

    async def _do_remove(self, interaction):
        before_state = PermissionManager.describe_state(self.target_id)
        try:
            PermissionManager.remove_admin(self.target_id)
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "remove_admin", self.target_id,
            before_state, "removed",
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _refresh_self(self, interaction):
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _on_transfer_owner(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        view = TransferOwnerView(self.cog, self.viewer_id, parent_view=self.parent_view)
        await view.refresh_data(self.cog.bot)
        await interaction.response.edit_message(embed=view.build_embed(), view=view)


class _ConfirmActionView(ConfirmView):
    """Generic Yes/No confirmation. Yes/No callbacks receive the interaction."""
    def __init__(self, viewer_id, *, on_confirm, on_cancel):
        super().__init__()
        self.viewer_id = viewer_id
        self._on_confirm = on_confirm
        self._on_cancel = on_cancel

    async def show(self, interaction, embed):
        await interaction.response.edit_message(embed=embed, view=self)
        self.message = interaction.message

    @discord.ui.button(label="Confirm", style=discord.ButtonStyle.danger, emoji=theme.verifiedIcon, row=0)
    async def confirm(self, interaction, _btn):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.stop()
        await self._on_confirm(interaction)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=theme.backIcon, row=0)
    async def cancel(self, interaction, _btn):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.stop()
        await self._on_cancel(interaction)


# ============================================================================
# Add Admin View
# ============================================================================

class AddAdminView(discord.ui.View):
    """Pick tier + (conditional) alliances for a freshly-selected Discord
    user, then Confirm to insert them as an admin in one shot."""

    MAX_ALLIANCE_OPTIONS = 25

    def __init__(self, cog, viewer_id: int, target_id: int, parent_view: AdminManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.target_id = target_id
        self.parent_view = parent_view
        self.target_name = None
        self.all_alliances: list = []
        self.staged_tier = TIER_SERVER  # safest default — server-wide, no specific assignments
        self.staged_alliance_ids: list = []

    async def refresh_data(self, bot):
        self.target_name = await _resolve_user_name(bot, self.target_id)
        self.all_alliances = PermissionManager.list_alliances()
        if PermissionManager.get_owner_id() is None and not PermissionManager.list_admins():
            self.staged_tier = TIER_GLOBAL
        self._build()

    def build_embed(self) -> discord.Embed:
        embed = discord.Embed(
            title=f"{theme.addIcon} Add Admin: {self.target_name}",
            description=(
                f"{theme.upperDivider}\n"
                f"**User:** <@{self.target_id}> (`{self.target_id}`)\n"
                f"**Tier:** {_tier_label(self.staged_tier)} {_tier_icon(self.staged_tier)}\n"
                f"{theme.lowerDivider}\n"
                f"{_tier_blurb(self.staged_tier, alliance_count=len(self.staged_alliance_ids))}"
            ),
            color=theme.emColor1,
        )
        if PermissionManager.get_owner_id() is None and not PermissionManager.list_admins():
            embed.set_footer(text=f"No admins yet, so {self.target_name} will become the Bot Owner automatically.")
        return embed

    def _build(self):
        self.clear_items()
        tier_select = _build_tier_select(self.staged_tier)
        tier_select.callback = self._on_tier_change
        self.add_item(tier_select)

        if self.staged_tier == TIER_ALLIANCE and self.all_alliances:
            alliance_select = _build_alliance_select(
                self.all_alliances, self.staged_alliance_ids,
                max_options=self.MAX_ALLIANCE_OPTIONS,
                placeholder="Pick alliances (one or more)…",
            )
            alliance_select.callback = self._on_alliances_change
            self.add_item(alliance_select)

        confirm_btn = discord.ui.Button(
            label="Add Admin", emoji=theme.verifiedIcon,
            style=discord.ButtonStyle.success, row=2,
        )
        confirm_btn.callback = self._on_confirm
        self.add_item(confirm_btn)

        cancel_btn = discord.ui.Button(
            label="Cancel", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        cancel_btn.callback = self._on_cancel
        self.add_item(cancel_btn)

    async def _on_tier_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_tier = interaction.data['values'][0]
        if self.staged_tier != TIER_ALLIANCE:
            self.staged_alliance_ids = []
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_alliances_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_alliance_ids = _merge_alliance_pick(
            self.all_alliances, self.staged_alliance_ids,
            interaction.data.get('values') or [], self.MAX_ALLIANCE_OPTIONS,
        )
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_confirm(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.staged_tier == TIER_ALLIANCE and not self.staged_alliance_ids:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Pick at least one alliance, or switch tier to Server (manages all).",
                ephemeral=True,
            )
            return
        before_state = PermissionManager.describe_state(self.target_id)
        try:
            PermissionManager.add_admin(
                self.target_id, tier=self.staged_tier,
                alliance_ids=self.staged_alliance_ids if self.staged_tier == TIER_ALLIANCE else None,
            )
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "add_admin", self.target_id,
            before_state, PermissionManager.describe_state(self.target_id),
        )
        # If they auto-became owner (brand-new install path), the parent
        # list view will show them with the crown — no extra messaging needed.
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _on_cancel(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)


# ============================================================================
# Transfer Owner View
# ============================================================================

class TransferOwnerView(discord.ui.View):
    """Current owner picks another Global to receive the owner badge.
    Recipient must already be Global tier."""

    def __init__(self, cog, viewer_id: int, parent_view: AdminManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.parent_view = parent_view
        self.candidates: list = []  # [(id, name)]

    async def refresh_data(self, bot):
        admins = PermissionManager.list_admins()
        self.candidates = []
        for a in admins:
            if a['tier'] == TIER_GLOBAL:  # only non-owner Globals are valid recipients
                name = await _resolve_user_name(bot, a['id'])
                self.candidates.append((a['id'], name))
        self._build()

    def build_embed(self) -> discord.Embed:
        if not self.candidates:
            description = (
                f"{theme.warnIcon} **No eligible recipients.**\n\n"
                f"Transfer Owner moves the bot ownership to another Global admin. "
                f"There aren't any other Global admins yet. Promote someone to "
                f"Global first (Permissions → pick admin → tier select → Global)."
            )
        else:
            description = (
                f"{theme.upperDivider}\n"
                f"Pick a Global admin to receive the Bot Owner badge. "
                f"This is **immediate and atomic**. You become a regular Global, "
                f"the recipient becomes the Owner.\n"
                f"{theme.lowerDivider}"
            )
        return discord.Embed(
            title=f"{theme.crownIcon} Transfer Bot Owner",
            description=description,
            color=theme.emColor2,
        )

    def _build(self):
        self.clear_items()
        if self.candidates:
            options = [
                discord.SelectOption(
                    label=name[:100], value=str(uid),
                    description=f"User ID {uid}",
                    emoji=_tier_icon(TIER_GLOBAL),
                )
                for uid, name in self.candidates[:25]
            ]
            select = discord.ui.Select(
                placeholder="Pick the new Bot Owner…",
                options=options, min_values=1, max_values=1, row=0,
            )
            select.callback = self._on_pick
            self.add_item(select)
        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=1,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    async def _on_pick(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        target_id = int(interaction.data['values'][0])
        target_name = next((n for uid, n in self.candidates if uid == target_id), str(target_id))
        confirm_view = _ConfirmActionView(
            self.viewer_id,
            on_confirm=lambda i: self._do_transfer(i, target_id),
            on_cancel=lambda i: self._refresh_self(i),
        )
        embed = discord.Embed(
            title=f"{theme.warnIcon} Confirm Transfer",
            description=(
                f"Transfer Bot Owner to **{target_name}** (`{target_id}`)?\n\n"
                f"You will become a regular Global Admin. They become the recovery anchor."
            ),
            color=theme.emColor2,
        )
        await confirm_view.show(interaction, embed)

    async def _do_transfer(self, interaction, target_id):
        before_target = PermissionManager.describe_state(target_id)
        try:
            PermissionManager.transfer_owner(self.viewer_id, target_id)
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "transfer_owner", target_id,
            before_target, PermissionManager.describe_state(target_id),
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _refresh_self(self, interaction):
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)


# ============================================================================
# Role Grant Views (an admin tier granted to a Discord role instead of a user)
# ============================================================================

class RoleManagerView(discord.ui.View):
    """Paginated list of role-based admin grants. Selecting a role opens
    RoleContextView. Mirrors AdminManagerView, scoped to roles."""

    PAGE_SIZE = 25

    def __init__(self, cog, viewer_id: int, parent_view: AdminManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.parent_view = parent_view
        self.page = 0
        # Populated by refresh_data():
        self.grants: list = []
        self._names: dict = {}
        self.add_select: discord.ui.RoleSelect = None

    async def refresh_data(self, bot):
        self.grants = PermissionManager.list_role_grants()
        names = await asyncio.gather(
            *(_resolve_role_name(bot, g['guild_id'], g['role_id']) for g in self.grants)
        )
        self._names = {g['role_id']: n for g, n in zip(self.grants, names)}
        self._build()

    def _total_pages(self) -> int:
        return max(1, -(-len(self.grants) // self.PAGE_SIZE))

    def build_embed(self) -> discord.Embed:
        counts = {TIER_GLOBAL: 0, TIER_SERVER: 0, TIER_ALLIANCE: 0}
        for g in self.grants:
            counts[g['tier']] = counts.get(g['tier'], 0) + 1

        embed = discord.Embed(
            title=f"{theme.membersIcon} Role Grants",
            description=(
                f"Grant an admin tier to a Discord role so every member holding "
                f"it inherits the permission. Pick a role below to add a grant, "
                f"or open an existing one to change its tier, scope, or remove it.\n\n"
                f"{theme.upperDivider}\n"
                f"**Total role grants:** {len(self.grants)} "
                f"· {counts[TIER_GLOBAL]} Global · {counts[TIER_SERVER]} Server · "
                f"{counts[TIER_ALLIANCE]} Alliance\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        if self.grants:
            total_pages = self._total_pages()
            start = self.page * self.PAGE_SIZE
            end = min(start + self.PAGE_SIZE, len(self.grants))
            lines = []
            for g in self.grants[start:end]:
                name = self._names.get(g['role_id']) or f"Role {g['role_id']}"
                icon = _tier_icon(g['tier'])
                tier_text = _tier_label(g['tier'])
                if g['tier'] == TIER_ALLIANCE:
                    tier_text += f" ({g['alliance_count']})"
                lines.append(f"{icon} **{name}** (<@&{g['role_id']}>) — {tier_text}")
            header = (
                f"Role Grants {start + 1}–{end} of {len(self.grants)}"
                if total_pages > 1 else f"Role Grants ({len(self.grants)})"
            )
            embed.add_field(name=header, value="\n".join(lines)[:1024], inline=False)
        else:
            embed.add_field(
                name="Role Grants (0)",
                value="*No role grants yet. Use the role picker below to add the first one.*",
                inline=False,
            )
        return embed

    def _build(self):
        self.clear_items()

        # Row 0: Add a grant via RoleSelect (single role).
        self.add_select = discord.ui.RoleSelect(
            placeholder="+ Add role grant (pick a role)…",
            min_values=1, max_values=1, row=0,
        )
        self.add_select.callback = self._on_add_role_picked
        self.add_item(self.add_select)

        # Row 1: open-grant Select for the current page.
        if self.grants:
            start = self.page * self.PAGE_SIZE
            end = min(start + self.PAGE_SIZE, len(self.grants))
            options = []
            for g in self.grants[start:end]:
                name = self._names.get(g['role_id']) or f"Role {g['role_id']}"
                tier = g['tier']
                desc = {
                    TIER_GLOBAL: "Global — full access",
                    TIER_SERVER: "Server — all alliances on the server",
                    TIER_ALLIANCE: f"Alliance — {g['alliance_count']} alliance(s)",
                }.get(tier, tier)
                options.append(discord.SelectOption(
                    label=f"{name}"[:100],
                    value=str(g['role_id']),
                    description=desc[:100],
                    emoji=_tier_icon(tier),
                ))
            role_select = discord.ui.Select(
                placeholder="Open a role grant…",
                options=options, min_values=1, max_values=1, row=1,
            )
            role_select.callback = self._on_role_picked
            self.add_item(role_select)

        # Row 2: pagination (only when needed).
        total_pages = self._total_pages()
        if total_pages > 1:
            prev_btn = discord.ui.Button(
                label="◀ Prev", style=discord.ButtonStyle.secondary,
                row=2, disabled=(self.page == 0),
            )
            prev_btn.callback = self._on_prev
            page_lbl = discord.ui.Button(
                label=f"Page {self.page + 1}/{total_pages}",
                style=discord.ButtonStyle.secondary,
                row=2, disabled=True,
            )
            next_btn = discord.ui.Button(
                label="Next ▶", style=discord.ButtonStyle.secondary,
                row=2, disabled=(self.page >= total_pages - 1),
            )
            next_btn.callback = self._on_next
            self.add_item(prev_btn)
            self.add_item(page_lbl)
            self.add_item(next_btn)

        # Row 3: Back (to the user-admin list).
        back_btn = discord.ui.Button(
            label="Back", style=discord.ButtonStyle.secondary,
            emoji=theme.backIcon, row=3,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    # ───── callbacks ─────

    async def _on_add_role_picked(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if not self.add_select.values:
            await interaction.response.defer()
            return
        role = self.add_select.values[0]
        if any(g['role_id'] == role.id for g in self.grants):
            await interaction.response.send_message(
                f"{theme.warnIcon} {role.mention} already has a grant. Pick it from the list to edit.",
                ephemeral=True,
            )
            return
        view = AddRoleView(self.cog, self.viewer_id, role, parent_view=self)
        await view.refresh_data()
        await interaction.response.edit_message(embed=view.build_embed(), view=view)

    async def _on_role_picked(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        role_id = int(interaction.data['values'][0])
        grant = next((g for g in self.grants if g['role_id'] == role_id), None)
        guild_id = grant['guild_id'] if grant else interaction.guild_id
        view = RoleContextView(self.cog, self.viewer_id, role_id, guild_id, parent_view=self)
        await view.refresh_data(self.cog.bot)
        await interaction.response.edit_message(embed=view.build_embed(), view=view)

    async def _on_prev(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.page > 0:
            self.page -= 1
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_next(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.page < self._total_pages() - 1:
            self.page += 1
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)


class AddRoleView(discord.ui.View):
    """Pick tier + (conditional) alliances for a freshly-selected role, then
    Confirm to insert the grant in one shot. Mirrors AddAdminView for roles."""

    MAX_ALLIANCE_OPTIONS = 25

    def __init__(self, cog, viewer_id: int, role: discord.Role, parent_view: RoleManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.role = role
        self.parent_view = parent_view
        self.all_alliances: list = []
        self.staged_tier = TIER_SERVER  # safest default — server-wide, no specific assignments
        self.staged_alliance_ids: list = []

    async def refresh_data(self):
        self.all_alliances = PermissionManager.list_alliances()
        self._build()

    def build_embed(self) -> discord.Embed:
        return discord.Embed(
            title=f"{theme.addIcon} Add Role Grant: {self.role.name}",
            description=(
                f"{theme.upperDivider}\n"
                f"**Role:** {self.role.mention} (`{self.role.id}`)\n"
                f"**Tier:** {_tier_label(self.staged_tier)} {_tier_icon(self.staged_tier)}\n"
                f"{theme.lowerDivider}\n"
                f"{_tier_blurb(self.staged_tier, alliance_count=len(self.staged_alliance_ids))}\n\n"
                f"_Every member holding this role inherits the tier below._"
            ),
            color=theme.emColor1,
        )

    def _build(self):
        self.clear_items()
        tier_select = _build_tier_select(self.staged_tier)
        tier_select.callback = self._on_tier_change
        self.add_item(tier_select)

        if self.staged_tier == TIER_ALLIANCE and self.all_alliances:
            alliance_select = _build_alliance_select(
                self.all_alliances, self.staged_alliance_ids,
                max_options=self.MAX_ALLIANCE_OPTIONS,
                placeholder="Pick alliances (one or more)…",
            )
            alliance_select.callback = self._on_alliances_change
            self.add_item(alliance_select)

        confirm_btn = discord.ui.Button(
            label="Add Role Grant", emoji=theme.verifiedIcon,
            style=discord.ButtonStyle.success, row=2,
        )
        confirm_btn.callback = self._on_confirm
        self.add_item(confirm_btn)

        cancel_btn = discord.ui.Button(
            label="Cancel", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        cancel_btn.callback = self._on_cancel
        self.add_item(cancel_btn)

    async def _on_tier_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_tier = interaction.data['values'][0]
        if self.staged_tier != TIER_ALLIANCE:
            self.staged_alliance_ids = []
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_alliances_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_alliance_ids = _merge_alliance_pick(
            self.all_alliances, self.staged_alliance_ids,
            interaction.data.get('values') or [], self.MAX_ALLIANCE_OPTIONS,
        )
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_confirm(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.staged_tier == TIER_ALLIANCE and not self.staged_alliance_ids:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Pick at least one alliance, or switch tier to Server (manages all).",
                ephemeral=True,
            )
            return
        try:
            PermissionManager.add_role_grant(
                self.role.id, self.role.guild.id, tier=self.staged_tier,
                alliance_ids=self.staged_alliance_ids if self.staged_tier == TIER_ALLIANCE else None,
            )
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "role_add", self.role.id,
            "Not a granted role", PermissionManager.describe_role_state(self.role.id),
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _on_cancel(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)


class RoleContextView(discord.ui.View):
    """Per-role-grant actions: change tier, assign/unassign alliances, remove
    the grant. Mirrors AdminContextView for roles (no Owner tier, no transfer)."""

    MAX_ALLIANCE_OPTIONS = 25

    def __init__(self, cog, viewer_id: int, role_id: int, guild_id: int, parent_view: RoleManagerView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.viewer_id = viewer_id
        self.role_id = role_id
        self.guild_id = guild_id
        self.parent_view = parent_view
        # Populated by refresh_data():
        self.role_name = None
        self.target_tier = TIER_NONE
        self.target_alliance_ids: list = []
        self.all_alliances: list = []
        self.staged_tier = TIER_GLOBAL          # what the grant will be saved as
        self.staged_alliance_ids: list = []     # diffed against current on Save

    async def refresh_data(self, bot):
        self.role_name = await _resolve_role_name(bot, self.guild_id, self.role_id)
        self.target_tier = PermissionManager.get_role_tier(self.role_id)
        self.all_alliances = PermissionManager.list_alliances()
        self.target_alliance_ids = PermissionManager.get_role_alliance_assignments(self.role_id)
        self.staged_tier = self.target_tier
        self.staged_alliance_ids = list(self.target_alliance_ids)
        self._build()

    def build_embed(self) -> discord.Embed:
        tier = self.target_tier
        icon = _tier_icon(tier)
        embed = discord.Embed(
            title=f"{icon} {self.role_name}",
            description=(
                f"{theme.upperDivider}\n"
                f"**Tier:** {_tier_label(tier)}\n"
                f"**Role:** <@&{self.role_id}> (`{self.role_id}`)\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        embed.add_field(
            name="Scope",
            value=_tier_blurb(tier, alliance_count=len(self.target_alliance_ids)),
            inline=False,
        )
        if tier == TIER_ALLIANCE and self.target_alliance_ids:
            id_to_name = {aid: name for aid, name in self.all_alliances}
            assigned = [
                f"`{id_to_name.get(aid, f'#{aid}')}`"
                for aid in self.target_alliance_ids
            ]
            embed.add_field(
                name=f"Assigned Alliances ({len(assigned)})",
                value=", ".join(assigned)[:1024],
                inline=False,
            )
        return embed

    def _build(self):
        self.clear_items()
        tier_select = _build_tier_select(self.staged_tier)
        tier_select.callback = self._on_tier_change
        self.add_item(tier_select)

        if self.staged_tier == TIER_ALLIANCE and self.all_alliances:
            alliance_select = _build_alliance_select(
                self.all_alliances, self.staged_alliance_ids,
                max_options=self.MAX_ALLIANCE_OPTIONS,
            )
            alliance_select.callback = self._on_alliances_change
            self.add_item(alliance_select)

        # Row 2: Save / Remove / Back
        save_btn = discord.ui.Button(
            label="Save", emoji=theme.saveIcon,
            style=discord.ButtonStyle.success, row=2,
        )
        save_btn.callback = self._on_save
        self.add_item(save_btn)

        remove_btn = discord.ui.Button(
            label="Remove Grant", emoji=theme.trashIcon,
            style=discord.ButtonStyle.danger, row=2,
        )
        remove_btn.callback = self._on_remove
        self.add_item(remove_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    # ───── callbacks ─────

    async def _on_tier_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_tier = interaction.data['values'][0]
        if self.staged_tier != TIER_ALLIANCE:
            self.staged_alliance_ids = []
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_alliances_change(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        self.staged_alliance_ids = _merge_alliance_pick(
            self.all_alliances, self.staged_alliance_ids,
            interaction.data.get('values') or [], self.MAX_ALLIANCE_OPTIONS,
        )
        self._build()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_save(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        if self.staged_tier == TIER_ALLIANCE and not self.staged_alliance_ids:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Alliance tier needs at least one alliance picked. "
                f"Pick alliances or change tier to Server (manages all alliances).",
                ephemeral=True,
            )
            return
        before_state = PermissionManager.describe_role_state(self.role_id)
        try:
            PermissionManager.set_role_tier(
                self.role_id, self.staged_tier,
                alliance_ids=self.staged_alliance_ids if self.staged_tier == TIER_ALLIANCE else None,
            )
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True,
            )
            return
        PermissionManager.log_change(
            self.viewer_id, "role_set_tier", self.role_id,
            before_state, PermissionManager.describe_role_state(self.role_id),
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _on_remove(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        confirm_view = _ConfirmActionView(
            self.viewer_id,
            on_confirm=lambda i: self._do_remove(i),
            on_cancel=lambda i: self._refresh_self(i),
        )
        embed = discord.Embed(
            title=f"{theme.warnIcon} Confirm Remove",
            description=(
                f"Remove the grant on **{self.role_name}** — currently "
                f"**{_tier_label(self.target_tier)}**?\nThis cannot be undone."
            ),
            color=theme.emColor2,
        )
        await confirm_view.show(interaction, embed)

    async def _do_remove(self, interaction):
        before_state = PermissionManager.describe_role_state(self.role_id)
        PermissionManager.remove_role_grant(self.role_id)
        PermissionManager.log_change(
            self.viewer_id, "role_remove", self.role_id,
            before_state, "removed",
        )
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)

    async def _refresh_self(self, interaction):
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.viewer_id):
            return
        await _return_to_parent(interaction, self.parent_view, self.cog.bot)


# ============================================================================
# Maintenance View
# ============================================================================

class ExternalOcrModal(discord.ui.Modal):
    """Set the external OCR service URL. Blank = local OCR on this bot."""

    def __init__(self, cog, is_global: bool):
        super().__init__(title="External OCR Service")
        self.cog = cog
        self.is_global = is_global
        from .bear_track import remote_ocr_setting, OCR_REMOTE_URL_DEFAULT, OCR_REMOTE_URL_ENV
        stored = remote_ocr_setting()
        prefill = stored if stored is not None else (OCR_REMOTE_URL_ENV or OCR_REMOTE_URL_DEFAULT)
        self.url_input = discord.ui.TextInput(
            label="OCR Service URL",
            placeholder="Blank = local OCR. Default is the free shared service.",
            default=prefill,
            required=False,
            max_length=300,
        )
        self.add_item(self.url_input)

    async def on_submit(self, interaction: discord.Interaction):
        # Re-verify the submitter - this writes a bot-wide setting.
        _, submitter_is_global = PermissionManager.is_admin(interaction.user.id)
        if not submitter_is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Global Admin only.", ephemeral=True)
            return
        url = self.url_input.value.strip().rstrip("/")
        try:
            from .bear_track import invalidate_remote_ocr_cache
            with sqlite3.connect("db/settings.sqlite", timeout=30.0) as conn:
                conn.execute(
                    "INSERT INTO bot_global_settings (setting_key, setting_value) VALUES (?, ?) "
                    "ON CONFLICT(setting_key) DO UPDATE SET setting_value=excluded.setting_value",
                    ("remote_ocr_url", url),
                )
                conn.commit()
            invalidate_remote_ocr_cache()
        except Exception as e:
            logger.error(f"Failed to save External OCR URL: {e}")
            print(f"Failed to save External OCR URL: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Could not save the setting.", ephemeral=True)
            return
        await self.cog.show_maintenance(interaction)


class MaintenanceView(discord.ui.View):
    """Maintenance sub-menu."""

    def __init__(self, cog, is_global: bool = False, is_owner: bool = False):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.is_global = is_global

        # Gate Global-Admin-only buttons by stable custom_id, not label text.
        global_only = {"check_updates", "backup_system", "bot_health", "bot_presence",
                       "toggle_remote_ocr"}
        for child in self.children:
            if isinstance(child, discord.ui.Button) and child.custom_id in global_only:
                child.disabled = not is_global
            if isinstance(child, discord.ui.Button) and child.custom_id == "leave_server":
                child.disabled = not is_owner

        # Reflect current External OCR state on its toggle (dynamic label/style).
        try:
            from .bear_track import remote_ocr_url
            ocr_on = remote_ocr_url() is not None
        except Exception:
            ocr_on = False
        for child in self.children:
            if isinstance(child, discord.ui.Button) and child.custom_id == "toggle_remote_ocr":
                child.label = f"External OCR Service: {'On' if ocr_on else 'Off'}"
                child.style = discord.ButtonStyle.success if ocr_on else discord.ButtonStyle.secondary

    @discord.ui.button(
        label="Check for Updates",
        emoji=theme.refreshIcon,
        style=discord.ButtonStyle.primary,
        custom_id="check_updates",
        row=0
    )
    async def check_updates_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Handled by bot_operations.py on_interaction listener
        pass

    @discord.ui.button(
        label="Backup System",
        emoji=theme.archiveIcon,
        style=discord.ButtonStyle.primary,
        custom_id="backup_system",
        row=0
    )
    async def backup_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            backup_cog = self.cog.bot.get_cog("BackupOperations")
            if backup_cog:
                await backup_cog.show_backup_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Backup System module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Backup System: {e}")
            print(f"Error loading Backup System: {e}")

    @discord.ui.button(
        label="Bot Health",
        emoji=theme.heartIcon,
        style=discord.ButtonStyle.primary,
        custom_id="bot_health",
        row=0
    )
    async def bot_health_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            health_cog = self.cog.bot.get_cog("BotHealth")
            if health_cog:
                await health_cog.show_health_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Bot Health module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Bot Health: {e}")
            print(f"Error loading Bot Health: {e}")

    @discord.ui.button(
        label="Bot Presence",
        emoji=theme.robotIcon,
        style=discord.ButtonStyle.primary,
        custom_id="bot_presence",
        row=1
    )
    async def presence_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            bot_ops = self.cog.bot.get_cog("BotOperations")
            if bot_ops:
                await bot_ops.show_bot_presence(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Bot Operations module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Bot Presence: {e}")
            print(f"Error loading Bot Presence: {e}")

    @discord.ui.button(
        label="Request Support",
        emoji=theme.supportIcon,
        style=discord.ButtonStyle.primary,
        custom_id="request_support",
        row=1
    )
    async def support_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            support_cog = self.cog.bot.get_cog("SupportOperations")
            if support_cog:
                # Skip the intermediate Support Operations submenu — show the
                # support info directly. Gather Logs lives under Bot Health now.
                await support_cog.show_support_info(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Support Operations module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading Support menu: {e}")
            print(f"Error loading Support menu: {e}")

    @discord.ui.button(
        label="About Project",
        emoji=theme.infoIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="about_project",
        row=1
    )
    async def about_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            support_cog = self.cog.bot.get_cog("SupportOperations")
            if support_cog:
                await support_cog.show_about_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Support Operations module not found.",
                    ephemeral=True
                )
        except Exception as e:
            logger.error(f"Error loading About menu: {e}")
            print(f"Error loading About menu: {e}")

    @discord.ui.button(
        label="External OCR Service",
        emoji=theme.globeIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="toggle_remote_ocr",
        row=2
    )
    async def toggle_remote_ocr_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Re-verify the clicker: the view is persistent and gated by the opener.
        _, clicker_is_global = PermissionManager.is_admin(interaction.user.id)
        if not clicker_is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Global Admin only.", ephemeral=True)
            return
        await interaction.response.send_modal(ExternalOcrModal(self.cog, clicker_is_global))

    @discord.ui.button(
        label="Leave a Server",
        emoji=theme.shutdownDoorIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="leave_server",
        row=2
    )
    async def leave_server_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await _route_to_cog(interaction, self.cog.bot, "BotHealth", "show_servers", missing_label="Bot Health")

    @discord.ui.button(
        label="Main Menu",
        emoji=theme.homeIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="main_menu_from_maintenance",
        row=3
    )
    async def main_menu_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_main_menu(interaction)


async def setup(bot):
    await bot.add_cog(MainMenu(bot))
