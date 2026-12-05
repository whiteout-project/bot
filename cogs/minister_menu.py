"""
Minister scheduling menu. UI for managing state minister appointments and rotations.
"""
import asyncio
import json
import discord
from discord.ext import commands
import sqlite3
import logging
from contextlib import closing
from datetime import datetime, timezone
from .permission_handler import PermissionManager
from .pimp_my_bot import (
    theme, safe_edit_message, menu_timeout, confirm_timeout, check_interaction_user, require_global_admin,
)
from .alliance_api_sync import syncs_names
from .alliance_member_edit import apply_member_edit
from .minister_schedule import day_slots
from . import minister_reminders
from .minister_signup import (
    DAYS, EVENT_NAME, LIST_CODE_ALLIANCE, LIST_CODE_NAME, LIST_SHOW_ALLIANCE, SIGNUP_MODE_LABELS,
    SLOT_MODE_NAMES, book_slot, booking_label, day_list_text, free_day, free_slot, get_setting, list_style,
    member_alliance, player_name, set_draft_time, set_setting, upsert_player,
)
from .minister_timestamps import CHOICES, OFF_VALUE, choice_name, read_style, save_style, slot_clock

logger = logging.getLogger('bot')
UNKNOWN_ID_LIMIT = 10


async def update_names_guide() -> str:
    try:
        auto = await asyncio.to_thread(syncs_names)
    except Exception as e:
        logger.warning(f"Minister menu: could not read the Player Sync settings: {e}")
        auto = False
    if auto:
        return "Set booked ministers' names by hand. Player Sync fills them in on each sync"
    return "Manually set booked ministers' names"


async def minister_settings_embed(notice: str | None = None) -> discord.Embed:
    names_guide = await update_names_guide()
    actions = (
        f"Administrative settings for minister scheduling:\n\n"
        f"Available Actions\n"
        f"{theme.upperDivider}\n\n"
        f"{theme.editListIcon} **Update Names**\n"
        f"└ {names_guide}\n\n"
        f"{theme.timeIcon} **Time Slot Mode**\n"
        f"└ Toggle between standard (00:00/00:30) and offset (00:00/00:15/00:45) time slots\n\n"
        f"{theme.bellIcon} **{minister_reminders.BUTTON_LABEL}**\n"
        f"└ {minister_reminders.MENU_SENTENCE}\n\n"
        f"{theme.calendarIcon} **Sign-ups**\n"
        f"└ Let players book their own slots, and set how sign-ups open, close and archive\n\n"
        f"{theme.listIcon} **List Display**\n"
        f"└ {LIST_GUIDE}\n\n"
        f"{theme.calendarIcon} **Delete All Reservations**\n"
        f"└ Clear appointments for a specific day\n\n"
        f"{theme.announceIcon} **Clear Channels**\n"
        f"└ Clear channel configurations\n\n"
        f"{theme.fidIcon} **Delete Server ID**\n"
        f"└ Remove configured server from database\n\n"
        f"{theme.lowerDivider}"
    )
    description = actions if notice is None else f"{theme.verifiedIcon} **{notice}**\n\n{actions}"
    return discord.Embed(title=f"{theme.settingsIcon} Minister Settings", description=description,
                         color=theme.emColor1 if notice is None else theme.emColor3)


class UserFilterModal(discord.ui.Modal, title="Filter Users"):
    def __init__(self, parent_view):
        super().__init__()
        self.parent_view = parent_view
        
        self.filter_input = discord.ui.TextInput(
            label="Filter by ID or Name",
            placeholder="Enter ID or nickname (partial match supported)",
            required=False,
            max_length=100,
            default=self.parent_view.filter_text
        )
        self.add_item(self.filter_input)
    
    async def on_submit(self, interaction: discord.Interaction):
        self.parent_view.filter_text = self.filter_input.value.strip()
        self.parent_view.page = 0  # Reset to first page when filtering
        self.parent_view.apply_filter()
        self.parent_view.update_select_menu()
        self.parent_view.update_navigation_buttons()
        await self.parent_view.update_embed(interaction)

class UpdateNamesModal(discord.ui.Modal):
    """Manually set booked ministers' names, one `id, name` per line."""

    def __init__(self, cog, activity_name, prefill=""):
        super().__init__(title="Update Names")
        self.cog = cog
        self.activity_name = activity_name
        self.lines_input = discord.ui.TextInput(
            label="Per line: id, name",
            style=discord.TextStyle.paragraph,
            placeholder="12345678, PlayerName\n23456789, Another Name",
            default=prefill,
            required=True,
            max_length=4000,
        )
        self.add_item(self.lines_input)

    def is_member(self, fid: int) -> bool:
        return self.cog.users_conn.execute("SELECT 1 FROM users WHERE fid = ?", (fid,)).fetchone() is not None

    def is_signed_up(self, fid: int) -> bool:
        return self.cog.svs_conn.execute(
            """SELECT 1 FROM appointments WHERE fid = ?
               UNION SELECT 1 FROM minister_applications WHERE fid = ?
               UNION SELECT 1 FROM minister_players WHERE fid = ?""", (fid, fid, fid)).fetchone() is not None

    def save_name(self, fid: int, name: str) -> bool:
        if self.is_member(fid):
            return bool(apply_member_edit(fid, nickname=name))
        upsert_player(self.cog.svs_conn, fid, nickname=name)
        return True

    async def on_submit(self, interaction: discord.Interaction):
        updated = 0
        skipped = 0
        unknown = []
        for line in self.lines_input.value.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split(",", 1)
            if len(parts) != 2:
                skipped += 1
                continue
            fid_str, name = parts[0].strip(), parts[1].strip()
            if not fid_str.isdigit() or not name:
                skipped += 1
                continue
            fid = int(fid_str)
            if not self.is_member(fid) and not self.is_signed_up(fid):
                unknown.append(fid_str)
            elif self.save_name(fid, name):
                updated += 1

        result_msg = f"Updated {updated} name(s) for {self.activity_name}"
        if skipped:
            result_msg += f" ({skipped} line(s) skipped)"
        if unknown:
            shown = ", ".join(unknown[:UNKNOWN_ID_LIMIT]) + (" and more" if len(unknown) > UNKNOWN_ID_LIMIT else "")
            result_msg += f". These IDs aren't booked or signed up, so their names weren't saved: {shown}"

        _, is_global, _ = await self.cog.get_admin_permissions(interaction.user.id)
        embed = await minister_settings_embed(result_msg)
        view = MinisterSettingsView(self.cog.bot, self.cog, is_global)
        await interaction.response.edit_message(embed=embed, view=view, content=None)

class FilteredUserSelectView(discord.ui.View):
    def __init__(self, bot, cog, activity_name, users, booked_times, page=0):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.activity_name = activity_name
        self.users = [(fid, nickname or "Unknown", alliance_id) for fid, nickname, alliance_id in users]
        self.booked_times = booked_times  # Dict of time: (fid, alliance) for this activity
        self.page = page
        self.filter_text = ""
        self.filtered_users = self.users.copy()
        self.max_page = (len(self.filtered_users) - 1) // 25 if self.filtered_users else 0

        # Get list of IDs that are already booked for this activity
        self.booked_fids = {fid for time, (fid, alliance) in self.booked_times.items() if fid}
        
        self.update_select_menu()
        self.update_navigation_buttons()
    
    def apply_filter(self):
        """Apply the filter to the users list"""
        if not self.filter_text:
            self.filtered_users = self.users.copy()
        else:
            filter_lower = self.filter_text.lower()
            self.filtered_users = []
            
            for fid, nickname, alliance_id in self.users:
                # Check if filter matches ID or nickname (partial, case-insensitive)
                if filter_lower in str(fid).lower() or filter_lower in nickname.lower():
                    self.filtered_users.append((fid, nickname, alliance_id))
        
        # Update max page based on filtered results
        self.max_page = (len(self.filtered_users) - 1) // 25 if self.filtered_users else 0
        
        # Ensure current page is valid
        if self.page > self.max_page:
            self.page = self.max_page
    
    def update_navigation_buttons(self):
        """Update the state of navigation and filter buttons"""
        # Update navigation button states
        prev_button = next((item for item in self.children if hasattr(item, 'custom_id') and item.custom_id == 'prev_page'), None)
        next_button = next((item for item in self.children if hasattr(item, 'custom_id') and item.custom_id == 'next_page'), None)
        clear_button = next((item for item in self.children if hasattr(item, 'custom_id') and item.custom_id == 'clear_filter'), None)
        
        if prev_button:
            prev_button.disabled = self.page == 0
        if next_button:
            next_button.disabled = self.page >= self.max_page
        if clear_button:
            clear_button.disabled = not bool(self.filter_text)
    
    def update_select_menu(self):
        """Update the user selection dropdown"""
        # Remove existing select menu
        for item in self.children[:]:
            if isinstance(item, discord.ui.Select):
                self.remove_item(item)
        
        # Calculate page boundaries
        start_idx = self.page * 25
        end_idx = min(start_idx + 25, len(self.filtered_users))
        current_users = self.filtered_users[start_idx:end_idx]
        
        if not current_users:
            # No users to display
            placeholder = "No users found" if self.filter_text else "No users available"
            select = discord.ui.Select(
                placeholder=placeholder,
                options=[discord.SelectOption(label="No users", value="none")],
                disabled=True
            )
        else:
            # Create options for users
            options = []
            for fid, nickname, alliance_id in current_users:
                # Check if user is already booked
                emoji = f"{theme.calendarIcon}" if fid in self.booked_fids else ""
                # Avoid nested f-strings for Python 3.9+ compatibility
                if emoji:
                    label = f"{emoji} {nickname} ({fid})"
                else:
                    label = f"{nickname} ({fid})"

                option = discord.SelectOption(
                    label=label[:100],  # Discord limit
                    value=str(fid)
                )
                options.append(option)
            
            select = discord.ui.Select(
                placeholder=f"Select a user... (Page {self.page + 1}/{self.max_page + 1})",
                options=options,
                min_values=1,
                max_values=1
            )
            
            select.callback = self.user_select_callback
        
        self.add_item(select)
    
    async def user_select_callback(self, interaction: discord.Interaction):
        """Handle user selection"""
        selected_fid = int(interaction.data['values'][0])
        
        # Find the selected user's data
        user_data = next((user for user in self.users if user[0] == selected_fid), None)
        if not user_data:
            await interaction.response.send_message(f"{theme.deniedIcon} User not found.", ephemeral=True)
            return
        
        fid, nickname, alliance_id = user_data
        
        # Check if user is already booked
        if fid in self.booked_fids:
            # Find their current time slot
            current_time = next((time for time, (booked_fid, _) in self.booked_times.items() if booked_fid == fid), None)
            await self.cog.show_time_selection(interaction, self.activity_name, str(fid), current_time)
        else:
            await self.cog.show_time_selection(interaction, self.activity_name, str(fid), None)
    
    @discord.ui.button(label="", style=discord.ButtonStyle.secondary, emoji=f"{theme.prevIcon}", custom_id="prev_page", row=1)
    async def prev_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self.update_select_menu()
        self.update_navigation_buttons()
        await self.update_embed(interaction)

    @discord.ui.button(label="", style=discord.ButtonStyle.secondary, emoji=f"{theme.nextIcon}", custom_id="next_page", row=1)
    async def next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.max_page, self.page + 1)
        self.update_select_menu()
        self.update_navigation_buttons()
        await self.update_embed(interaction)
    
    @discord.ui.button(label="Filter", style=discord.ButtonStyle.secondary, emoji=f"{theme.searchIcon}", custom_id="filter", row=1)
    async def filter_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        modal = UserFilterModal(self)
        await interaction.response.send_modal(modal)
    
    @discord.ui.button(label="Clear", style=discord.ButtonStyle.danger, emoji=f"{theme.deniedIcon}", custom_id="clear_filter", row=1, disabled=True)
    async def clear_filter_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.filter_text = ""
        self.page = 0
        self.apply_filter()
        self.update_select_menu()
        self.update_navigation_buttons()
        await self.update_embed(interaction)
    
    @discord.ui.button(label="List", style=discord.ButtonStyle.secondary, emoji=f"{theme.listIcon}", custom_id="list", row=1)
    async def list_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_current_schedule_list(interaction, self.activity_name)
    
    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=2)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_minister_channel_menu(interaction)
    
    async def update_embed(self, interaction: discord.Interaction):
        """Update the main embed with current information"""
        # Get current stats
        total_booked = len(self.booked_fids)
        available_slots = 48 - total_booked
        
        # Create description based on filter status
        description = f"Select a user to manage their {self.activity_name} appointment.\n\n"
        
        if self.filter_text:
            description += f"**Filter:** `{self.filter_text}`\n"
            description += f"**Filtered Users:** {len(self.filtered_users)}/{len(self.users)}\n\n"
        
        description += (
            f"**Current Status**\n"
            f"{theme.upperDivider}\n"
            f"{theme.calendarIcon} **Booked Slots:** `{total_booked}/48`\n"
            f"{theme.timeIcon} **Available Slots:** `{available_slots}/48`\n"
            f"{theme.lowerDivider}\n\n"
            f"{theme.calendarIcon} = User already has a booking"
        )
        
        embed = discord.Embed(
            title=f"🧑‍💼 {self.activity_name} Management",
            description=description,
            color=theme.emColor1
        )
        
        await safe_edit_message(interaction, embed=embed, view=self)

class ClearConfirmationView(discord.ui.View):
    def __init__(self, bot, cog, activity_name, is_global_admin, alliance_ids, original_user_id):
        super().__init__(timeout=confirm_timeout())
        self.bot = bot
        self.cog = cog
        self.activity_name = activity_name
        self.is_global_admin = is_global_admin
        self.alliance_ids = alliance_ids
        self.original_user_id = original_user_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await check_interaction_user(interaction, self.original_user_id)

    @discord.ui.button(label="Confirm", style=discord.ButtonStyle.danger, emoji=f"{theme.verifiedIcon}")
    async def confirm_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        
        if self.is_global_admin:
            cleared_count = await self.bot.get_cog("MinisterSchedule").log_and_clear_day(self.activity_name)
            message = f"Cleared all {cleared_count} appointments for {self.activity_name}"
        else:
            cleared_count = free_day(self.cog.svs_conn, self.activity_name, self.alliance_ids)
            message = f"Cleared {cleared_count} alliance appointments for {self.activity_name}"

        post = self.bot.get_cog("MinisterPost")
        if post and cleared_count > 0:
            await post.send_log(f"Appointments Cleared - {self.activity_name}", f"{cleared_count} appointments were cleared",
                                interaction.user, "Cleared by", "emColor2")
            await post.refresh_days([self.activity_name])
        
        embed = await minister_settings_embed(message)
        view = MinisterSettingsView(self.cog.bot, self.cog, self.is_global_admin)
        await interaction.edit_original_response(content=None, embed=embed, view=view)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=f"{theme.deniedIcon}")
    async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_filtered_user_select(interaction, self.activity_name)

class ActivitySelectView(discord.ui.View):
    def __init__(self, bot, cog, action_type):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.action_type = action_type  # "update_names" or "clear_reservations"
    
    @discord.ui.select(
        placeholder="Select an activity day...",
        options=[
            discord.SelectOption(label="Construction Day", value="Construction Day", emoji=theme.constructionIcon),
            discord.SelectOption(label="Research Day", value="Research Day", emoji=theme.researchIcon),
            discord.SelectOption(label="Troops Training Day", value="Troops Training Day", emoji=theme.trainingIcon)
        ]
    )
    async def activity_select(self, interaction: discord.Interaction, select: discord.ui.Select):
        activity_name = select.values[0]
        
        if self.action_type == "update_names":
            await self.cog.update_minister_names(interaction, activity_name)
        elif self.action_type == "clear_reservations":
            await self.cog.show_clear_confirmation(interaction, activity_name)
    
    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_settings_menu(interaction)

MODE_DESCRIPTIONS = {
    "off": "Leaders book every slot. The day posts have no sign-up button.",
    "fcfs": "Players pick a free time and it is theirs at once.",
    "apply": "Players apply with the times they are online. Leaders hand out the slots.",
}
PANEL_REMOVED = f"{theme.verifiedIcon} The leaders' panel is removed. Pick a channel again to post it."
PANEL_NOT_POSTED = (f"{theme.warnIcon} The bot can't post in <#{{channel}}>. "
                    "Give it Send Messages and Embed Links there.")
RESERVATION_MOVED = "{name} is no longer at {time}. Someone changed it in the meantime, so nothing was removed."
CLOSE_TIME_MAX_HOURS = 72
CLOSE_TIME_REFUSAL = f"{theme.deniedIcon} Close Time was not changed. Please enter a whole number of hours from 0 to {CLOSE_TIME_MAX_HOURS}."


def signup_settings_embed(conn: sqlite3.Connection, notice: str | None = None) -> discord.Embed:
    mode = get_setting(conn, "mode", "off")
    registration = "On" if get_setting(conn, "open_registration") == "1" else "Off"
    auto_cycle = "On" if get_setting(conn, "archive_mode") == "automatic" else "Off"
    hours = int(get_setting(conn, "close_offset_hours", "0"))
    close_time = f"{hours} hour{'' if hours == 1 else 's'} before the day starts" if hours else "when the day starts"
    channel, role = get_setting(conn, "leaders_channel"), get_setting(conn, "leader_role")
    lines = [
        f"{theme.calendarIcon} **Mode**: {SIGNUP_MODE_LABELS[mode]}",
        f"└ {MODE_DESCRIPTIONS[mode]} Changing it keeps all bookings and applications.",
        f"{theme.announceIcon} **Leaders Channel**: {f'<#{channel}>' if channel else 'not set'}",
        "└ The channel where the leaders' panel will be posted. Clear the choice to remove the panel.",
        f"{theme.shieldIcon} **Leader Role**: {f'<@&{role}>' if role else 'not set'}",
        "└ Optional. Members with this role can use the leaders' panel besides bot admins.",
        f"{theme.userIcon} **Open Registration**: {registration}",
        "└ On: any player ID can sign up. Off: only IDs in the bot's member list, plus players a leader added by hand.",
        f"{theme.archiveIcon} **Auto-Cycle**: {auto_cycle}",
        f"└ On: the Sunday after the battle (00:00 UTC), the schedule is archived and cleared for the next "
        f"{EVENT_NAME}. Off: a bot admin taps **Start New Cycle**.",
        f"{theme.timeIcon} **Close Time**: {close_time}",
        "└ How long before a day starts that sign-ups close. Leaders pick the day in the leaders' panel.",
    ]
    description = "Let players book their own minister slots from the day posts.\n\n" + "\n".join(lines)
    if notice:
        description = f"{notice}\n\n{description}"
    return discord.Embed(title=f"{theme.calendarIcon} Sign-ups", description=description, color=theme.emColor1)


SIGNUPS_DENIED = "You do not have permission to change sign-up settings."
LIST_DENIED = "You do not have permission to change list settings."
LIST_GUIDE = "Choose how booked slots look on the day posts and in /minister_list"


def list_settings_embed(conn: sqlite3.Connection) -> discord.Embed:
    style, letter = list_style(conn), read_style(conn)
    clock = slot_clock("12:00", letter, datetime.now(timezone.utc).date())
    lines = [
        f"{theme.allianceIcon} **Alliance**",
        "└ Show the alliance before the name.",
        f"{theme.allianceIcon} **Alliance in code**",
        "└ Put the alliance in a grey box.",
        f"{theme.userIcon} **Name in code**",
        "└ Put the name in a grey box.",
        f"{theme.timeIcon} **Local time**: {choice_name(letter)}",
        "└ Show each reader's local time after the UTC time on the day posts. Needs a date for the day.",
    ]
    description = (f"{LIST_GUIDE}. Changes show on the day posts right away.\n\n" + "\n".join(lines)
                   + f"\n\n**Preview**\n{clock} {day_list_text('ABC', 'Player', style)}")
    return discord.Embed(title=f"{theme.listIcon} List Display", description=description, color=theme.emColor1)


class CloseTimeModal(discord.ui.Modal):
    def __init__(self, cog):
        super().__init__(title="Close Time", timeout=menu_timeout())
        self.cog = cog
        self.hours = discord.ui.TextInput(
            label="Hours before the day starts",
            placeholder=f"Whole hours, 0 to {CLOSE_TIME_MAX_HOURS}",
            default=get_setting(cog.svs_conn, "close_offset_hours", "0"),
            max_length=3,
        )
        self.add_item(self.hours)

    async def on_submit(self, interaction: discord.Interaction):
        if not await require_global_admin(interaction, SIGNUPS_DENIED):
            return
        text = self.hours.value.strip()
        valid = text.isascii() and text.isdigit() and int(text) <= CLOSE_TIME_MAX_HOURS
        if valid:
            set_setting(self.cog.svs_conn, "close_offset_hours", str(int(text)))
        await self.cog.show_signup_settings(interaction, None if valid else CLOSE_TIME_REFUSAL)
        post = self.cog.bot.get_cog("MinisterPost")
        if valid and post:
            await post.refresh_days(DAYS)


class ModeConfirmView(discord.ui.View):
    def __init__(self, cog, new_mode: str, parent_interaction: discord.Interaction):
        super().__init__(timeout=confirm_timeout())
        self.cog, self.new_mode, self.parent_interaction = cog, new_mode, parent_interaction

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await require_global_admin(interaction, SIGNUPS_DENIED)

    @discord.ui.button(label="Confirm", style=discord.ButtonStyle.success, emoji=f"{theme.verifiedIcon}")
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        set_setting(self.cog.svs_conn, "mode", self.new_mode)
        await interaction.response.defer()
        post = self.cog.bot.get_cog("MinisterPost")
        if post:
            await post.refresh_days(DAYS)
        await self.close(interaction)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=f"{theme.deniedIcon}")
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()
        await self.close(interaction)

    async def close(self, interaction: discord.Interaction):
        self.stop()
        await interaction.delete_original_response()
        # Rebuilt either way, so a canceled pick doesn't stay selected in the mode picker.
        try:
            await self.parent_interaction.message.edit(
                content=None, embed=signup_settings_embed(self.cog.svs_conn), view=SignupSettingsView(self.cog))
        except discord.HTTPException as e:
            logger.warning(f"Minister sign-ups: could not update the settings message: {e}")


class ModeSelect(discord.ui.Select):
    def __init__(self, current: str):
        super().__init__(
            placeholder="Choose the sign-up mode...",
            options=[discord.SelectOption(label=label, value=value, default=value == current)
                     for value, label in SIGNUP_MODE_LABELS.items()],
            row=0,
        )

    async def callback(self, interaction: discord.Interaction):
        new_mode = self.values[0]
        embed = discord.Embed(
            title=f"{theme.warnIcon} Change sign-up mode?",
            description=(f"Switch to **{SIGNUP_MODE_LABELS[new_mode]}**: {MODE_DESCRIPTIONS[new_mode]}\n\n"
                         "All bookings and applications are kept."),
            color=theme.emColor1,
        )
        await interaction.response.send_message(
            embed=embed, view=ModeConfirmView(self.view.cog, new_mode, interaction), ephemeral=True)


class LeadersChannelSelect(discord.ui.ChannelSelect):
    def __init__(self, current: str | None = None):
        chosen = [discord.SelectDefaultValue(id=int(current), type=discord.SelectDefaultValueType.channel)] if current else []
        super().__init__(placeholder="Choose the leaders channel...", channel_types=[discord.ChannelType.text],
                         min_values=0, default_values=chosen, row=1)

    async def callback(self, interaction: discord.Interaction):
        cog = self.view.cog
        await interaction.response.defer()
        leaders = cog.bot.get_cog("MinisterLeaders")
        if not self.values:
            if leaders is not None:
                await leaders.remove_panel_setup()
            set_setting(cog.svs_conn, "leaders_channel", None)
            await cog.show_signup_settings(interaction, PANEL_REMOVED)
            return
        channel_id = self.values[0].id
        set_setting(cog.svs_conn, "leaders_channel", str(channel_id))
        posted = leaders is None or await leaders.refresh_panel()
        await cog.show_signup_settings(interaction, None if posted else PANEL_NOT_POSTED.format(channel=channel_id))


class LeaderRoleSelect(discord.ui.RoleSelect):
    def __init__(self, current: str | None = None):
        chosen = [discord.SelectDefaultValue(id=int(current), type=discord.SelectDefaultValueType.role)] if current else []
        super().__init__(placeholder="Choose the leader role (optional)...", min_values=0, max_values=1,
                         default_values=chosen, row=2)

    async def callback(self, interaction: discord.Interaction):
        role = self.values[0].id if self.values else None
        set_setting(self.view.cog.svs_conn, "leader_role", None if role is None else str(role))
        await self.view.cog.show_signup_settings(interaction)


def show_toggle(button: discord.ui.Button, feature: str, enabled: bool) -> None:
    button.label = f"{feature}: {'On' if enabled else 'Off'}"
    button.style = discord.ButtonStyle.success if enabled else discord.ButtonStyle.secondary


class SignupSettingsView(discord.ui.View):
    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.add_item(ModeSelect(get_setting(cog.svs_conn, "mode", "off")))
        self.add_item(LeadersChannelSelect(get_setting(cog.svs_conn, "leaders_channel")))
        self.add_item(LeaderRoleSelect(get_setting(cog.svs_conn, "leader_role")))
        show_toggle(self.open_registration, "Open Registration", get_setting(cog.svs_conn, "open_registration") == "1")
        show_toggle(self.auto_cycle, "Auto-Cycle", get_setting(cog.svs_conn, "archive_mode") == "automatic")

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await require_global_admin(interaction, SIGNUPS_DENIED)

    @discord.ui.button(label="Open Registration", style=discord.ButtonStyle.secondary, emoji=f"{theme.userIcon}", row=3)
    async def open_registration(self, interaction: discord.Interaction, button: discord.ui.Button):
        turned_on = get_setting(self.cog.svs_conn, "open_registration") != "1"
        set_setting(self.cog.svs_conn, "open_registration", "1" if turned_on else "0")
        await self.cog.show_signup_settings(interaction)

    @discord.ui.button(label="Auto-Cycle", style=discord.ButtonStyle.secondary, emoji=f"{theme.archiveIcon}", row=3)
    async def auto_cycle(self, interaction: discord.Interaction, button: discord.ui.Button):
        automatic = get_setting(self.cog.svs_conn, "archive_mode") == "automatic"
        set_setting(self.cog.svs_conn, "archive_mode", "manual" if automatic else "automatic")
        await self.cog.show_signup_settings(interaction)

    @discord.ui.button(label="Close Time", style=discord.ButtonStyle.secondary, emoji=f"{theme.timeIcon}", row=3)
    async def close_time(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.send_modal(CloseTimeModal(self.cog))

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=3)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_settings_menu(interaction)


class ListSettingsView(discord.ui.View):
    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        style = list_style(cog.svs_conn)
        show_toggle(self.alliance, "Alliance", style.show_alliance)
        show_toggle(self.code_alliance, "Alliance in code", style.code_alliance)
        show_toggle(self.code_name, "Name in code", style.code_name)
        current = read_style(cog.svs_conn) or OFF_VALUE
        for option in self.local_time.options:
            option.default = option.value == current

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await require_global_admin(interaction, LIST_DENIED)

    async def _flip(self, interaction: discord.Interaction, key: str):
        if not await require_global_admin(interaction, LIST_DENIED):
            return
        style = list_style(self.cog.svs_conn)
        current = {
            LIST_SHOW_ALLIANCE: style.show_alliance,
            LIST_CODE_ALLIANCE: style.code_alliance,
            LIST_CODE_NAME: style.code_name,
        }[key]
        set_setting(self.cog.svs_conn, key, "0" if current else "1")
        await self._show_and_refresh(interaction)

    async def _show_and_refresh(self, interaction: discord.Interaction):
        await self.cog.show_list_settings(interaction)
        post = self.cog.bot.get_cog("MinisterPost")
        if post:
            await post.refresh_days(DAYS)

    @discord.ui.button(label="Alliance: On", style=discord.ButtonStyle.success, row=0)
    async def alliance(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._flip(interaction, LIST_SHOW_ALLIANCE)

    @discord.ui.button(label="Alliance in code: Off", style=discord.ButtonStyle.secondary, row=0)
    async def code_alliance(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._flip(interaction, LIST_CODE_ALLIANCE)

    @discord.ui.button(label="Name in code: Off", style=discord.ButtonStyle.secondary, row=0)
    async def code_name(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._flip(interaction, LIST_CODE_NAME)

    @discord.ui.select(placeholder="Choose a local time style", row=1, options=[
        discord.SelectOption(label=f"Local time: {label}", description=description, value=value)
        for label, value, description in CHOICES
    ])
    async def local_time(self, interaction: discord.Interaction, select: discord.ui.Select):
        if not await require_global_admin(interaction, LIST_DENIED):
            return
        if select.values[0] == (read_style(self.cog.svs_conn) or OFF_VALUE):
            await self.cog.show_list_settings(interaction)
            return
        save_style(self.cog.svs_conn, select.values[0])
        await self._show_and_refresh(interaction)

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=2)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_settings_menu(interaction)


class MinisterSettingsView(discord.ui.View):
    def __init__(self, bot, cog, is_global: bool = False):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.is_global = is_global

        # Disable global-admin-only buttons for non-global admins
        if not is_global:
            for child in self.children:
                if isinstance(child, discord.ui.Button) and child.label in [
                    "Time Slot Mode", minister_reminders.BUTTON_LABEL, "Sign-ups", "List Display",
                    "Delete All Reservations", "Clear Channels", "Delete Server ID",
                ]:
                    child.disabled = True

    @discord.ui.button(label="Update Names", style=discord.ButtonStyle.secondary, emoji=f"{theme.editListIcon}", row=1)
    async def update_names(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is admin
        if not await self.cog.is_admin(interaction.user.id):
            await interaction.response.send_message(f"{theme.deniedIcon} You do not have permission to update names.", ephemeral=True)
            return

        await self.cog.show_activity_selection_for_update(interaction)

    @discord.ui.button(label="Time Slot Mode", style=discord.ButtonStyle.secondary, emoji=f"{theme.timeIcon}", row=1)
    async def time_slot_mode(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is admin
        if not await self.cog.is_admin(interaction.user.id):
            await interaction.response.send_message(f"{theme.deniedIcon} You do not have permission to change time slot mode.", ephemeral=True)
            return

        await self.cog.show_time_slot_mode_menu(interaction)

    @discord.ui.button(label=minister_reminders.BUTTON_LABEL, style=discord.ButtonStyle.secondary,
                       emoji=f"{theme.bellIcon}", row=1)
    async def slot_reminders(self, interaction: discord.Interaction, button: discord.ui.Button):
        await minister_reminders.open_leads(self.cog, interaction)

    @discord.ui.button(label="Sign-ups", style=discord.ButtonStyle.secondary, emoji=f"{theme.calendarIcon}", row=2)
    async def signups(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await require_global_admin(interaction, SIGNUPS_DENIED):
            return
        await self.cog.show_signup_settings(interaction)

    @discord.ui.button(label="List Display", style=discord.ButtonStyle.secondary, emoji=f"{theme.listIcon}", row=2)
    async def open_list(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await require_global_admin(interaction, LIST_DENIED):
            return
        await self.cog.show_list_settings(interaction)

    @discord.ui.button(label="Delete All Reservations", style=discord.ButtonStyle.danger, emoji=f"{theme.calendarIcon}", row=2)
    async def clear_reservations(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is global admin
        is_admin, is_global_admin, _ = await self.cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can clear reservations.", ephemeral=True)
            return
        
        await self.cog.show_activity_selection_for_clear(interaction)
    
    @discord.ui.button(label="Clear Channels", style=discord.ButtonStyle.danger, emoji=f"{theme.announceIcon}", row=3)
    async def clear_channels(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is global admin
        is_admin, is_global_admin, _ = await self.cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can clear channel configurations.", ephemeral=True)
            return
        
        await self.cog.show_clear_channels_selection(interaction)
    
    @discord.ui.button(label="Delete Server ID", style=discord.ButtonStyle.danger, emoji=f"{theme.fidIcon}", row=3)
    async def delete(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is global admin
        is_admin, is_global_admin, _ = await self.cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can delete server configuration.", ephemeral=True)
            return
        
        try:
            with closing(sqlite3.connect("db/svs.sqlite")) as svs_conn:
                svs_cursor = svs_conn.cursor()
                svs_cursor.execute("DELETE FROM reference WHERE context=?", ("minister guild id",))
                svs_conn.commit()
            await interaction.response.send_message(f"{theme.verifiedIcon} Server ID deleted from the database.", ephemeral=True)
        except Exception as e:
            await interaction.response.send_message(f"{theme.deniedIcon} Failed to delete server ID: {e}", ephemeral=True)

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=3)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_minister_channel_menu(interaction)

class MinisterChannelView(discord.ui.View):
    def __init__(self, bot, cog, is_global: bool = False):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.is_global = is_global

        # Disable global-admin-only buttons for non-global admins
        # Note: Channel Setup is server-specific, so it's allowed for server admins
        if not is_global:
            for child in self.children:
                if isinstance(child, discord.ui.Button) and child.label in [
                    "Event Archive"
                ]:
                    child.disabled = True

    @discord.ui.button(label="Construction Day", style=discord.ButtonStyle.primary, emoji=f"{theme.constructionIcon}", row=0)
    async def construction_day(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_activity_selection(interaction, "Construction Day")

    @discord.ui.button(label="Research Day", style=discord.ButtonStyle.primary, emoji=f"{theme.researchIcon}", row=0)
    async def research_day(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_activity_selection(interaction, "Research Day")

    @discord.ui.button(label="Troops Training Day", style=discord.ButtonStyle.primary, emoji=f"{theme.trainingIcon}", row=0)
    async def troops_training_day(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_activity_selection(interaction, "Troops Training Day")

    @discord.ui.button(label="Leaders' Panel", style=discord.ButtonStyle.success, emoji=f"{theme.ministerIcon}", row=1)
    async def leaders_panel(self, interaction: discord.Interaction, button: discord.ui.Button):
        leaders = self.cog.bot.get_cog("MinisterLeaders")
        if leaders is None:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Leaders module not found.", ephemeral=True)
            return
        if await leaders.check_leader(interaction):
            await leaders.show_days(interaction, back=self.cog.show_minister_channel_menu)

    @discord.ui.button(label="Channel Setup", style=discord.ButtonStyle.success, emoji=f"{theme.editListIcon}", row=1)
    async def channel_setup(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Channel setup is server-specific, so any admin can configure it
        if not await self.cog.is_admin(interaction.user.id):
            await interaction.response.send_message(f"{theme.deniedIcon} You do not have permission to configure channels.", ephemeral=True)
            return

        await self.cog.show_channel_setup_menu(interaction)

    @discord.ui.button(label="Event Archive", style=discord.ButtonStyle.secondary, emoji=f"{theme.archiveIcon}", row=1)
    async def event_archive(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Check if user is global admin
        is_admin, is_global_admin, _ = await self.cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can access archives.", ephemeral=True)
            return

        # Get archive cog
        archive_cog = self.bot.get_cog("MinisterArchive")
        if not archive_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Archive module not found.", ephemeral=True)
            return

        await archive_cog.show_archive_menu(interaction)

    @discord.ui.button(label="Settings", style=discord.ButtonStyle.secondary, emoji=f"{theme.settingsIcon}", row=2)
    async def settings(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_settings_menu(interaction)

    @discord.ui.button(label="Main Menu", style=discord.ButtonStyle.secondary, emoji=f"{theme.homeIcon}", row=2)
    async def main_menu_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            main_menu_cog = self.cog.bot.get_cog("MainMenu")
            if main_menu_cog:
                await main_menu_cog.show_main_menu(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Main Menu module not found.",
                    ephemeral=True
                )
        except Exception as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} An error occurred while returning to Main Menu: {e}",
                ephemeral=True
            )

    async def _handle_activity_selection(self, interaction: discord.Interaction, activity_name: str):
        minister_schedule_cog = self.cog.bot.get_cog("MinisterSchedule")
        if not minister_schedule_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Schedule module not found.", ephemeral=True)
            return

        channel_context = f"{activity_name} channel"
        log_context = "minister log channel"

        channel_id = await minister_schedule_cog.get_channel_id(channel_context)
        log_channel_id = await minister_schedule_cog.get_channel_id(log_context)
        log_guild = await minister_schedule_cog.get_log_guild(interaction.guild)

        if not log_guild:
            await interaction.response.send_message(
                "Could not find the minister log server. Make sure the bot is in that server.\n\nIf issue persists, run `/settings` → Minister Scheduling → Delete Server ID and try again in the desired server",
                ephemeral=True
            )
            return

        channel = log_guild.get_channel(channel_id)
        log_channel = log_guild.get_channel(log_channel_id)

        if not channel or not log_channel:
            await interaction.response.send_message(
                f"Could not find {activity_name} channel or log channel. Make sure to select a channel for each minister type for the bot to send the updated list, and a log channel.\n\nYou can do so by running `/settings` → Minister Scheduling → Channel Setup",
                ephemeral=True
            )
            return


        if interaction.guild.id != log_guild.id:
            await interaction.response.send_message(
                f"This menu must be used in the configured server: `{log_guild}`.\n\n"
                "If you want to change the server, run `/settings` → Minister Scheduling → Delete Server ID and try again in the desired server",
                ephemeral=True
            )
            return

        # Show the filtered user selection menu for this activity
        await self.cog.show_filtered_user_select(interaction, activity_name)

class ChannelConfigurationView(discord.ui.View):
    def __init__(self, bot, cog):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog

    @discord.ui.button(label="Construction Channel", style=discord.ButtonStyle.secondary, emoji=f"{theme.constructionIcon}")
    async def construction_channel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_channel_selection(interaction, "Construction Day channel", "Construction Day")

    @discord.ui.button(label="Research Channel", style=discord.ButtonStyle.secondary, emoji=f"{theme.researchIcon}")
    async def research_channel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_channel_selection(interaction, "Research Day channel", "Research Day")

    @discord.ui.button(label="Training Channel", style=discord.ButtonStyle.secondary, emoji=f"{theme.trainingIcon}")
    async def training_channel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_channel_selection(interaction, "Troops Training Day channel", "Troops Training Day")

    @discord.ui.button(label="Log Channel", style=discord.ButtonStyle.secondary, emoji=f"{theme.documentIcon}")
    async def log_channel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._handle_channel_selection(interaction, "minister log channel", "Log")

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=1)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_minister_channel_menu(interaction)

    async def _handle_channel_selection(self, interaction: discord.Interaction, channel_context: str, activity_name: str):
        minister_schedule_cog = self.cog.bot.get_cog("MinisterSchedule")
        if not minister_schedule_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Schedule module not found.", ephemeral=True)
            return

        import sys
        minister_module = minister_schedule_cog.__class__.__module__
        ChannelSelect = getattr(sys.modules[minister_module], 'ChannelSelect')
        
        # Create a custom view with a back button
        class ChannelSelectWithBackView(discord.ui.View):
            def __init__(self, bot, context, cog):
                super().__init__(timeout=menu_timeout())
                self.bot = bot
                self.context = context
                self.cog = cog
                self.add_item(ChannelSelect(bot, context))
                
            @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=1)
            async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
                # Restore the menu with embed
                embed = discord.Embed(
                    title=f"{theme.listIcon} Channel Setup",
                    description=(
                        f"Configure channels for minister scheduling:\n\n"
                        f"Channel Types\n"
                        f"{theme.upperDivider}\n\n"
                        f"{theme.constructionIcon} **Construction Channel**\n"
                        f"└ Shows available Construction Day slots\n\n"
                        f"{theme.researchIcon} **Research Channel**\n"
                        f"└ Shows available Research Day slots\n\n"
                        f"{theme.trainingIcon} **Training Channel**\n"
                        f"└ Shows available Training Day slots\n\n"
                        f"{theme.listIcon} **Log Channel**\n"
                        f"└ Receives add/remove notifications\n\n"
                        f"{theme.lowerDivider}\n\n"
                        f"Select a channel type to configure:"
                    ),
                    color=theme.emColor1
                )

                import sys
                minister_menu_module = self.cog.__class__.__module__
                ChannelConfigurationView = getattr(sys.modules[minister_menu_module], 'ChannelConfigurationView')
                
                view = ChannelConfigurationView(self.bot, self.cog)
                
                await interaction.response.edit_message(
                    content=None,
                    embed=embed,
                    view=view
                )

        embed = discord.Embed(title=f"{theme.announceIcon} {activity_name} Channel",
                              description="Pick a channel from the list.", color=theme.emColor1)
        await interaction.response.edit_message(
            content=None,
            view=ChannelSelectWithBackView(self.bot, channel_context, self.cog),
            embed=embed
        )

class TimeSelectView(discord.ui.View):
    def __init__(self, bot, cog, activity_name, fid, available_times, current_time=None, page=0):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.activity_name = activity_name
        self.fid = fid
        self.available_times = available_times
        self.current_time = current_time
        self.page = page
        self.max_page = (len(available_times) - 1) // 25 if available_times else 0

        self.update_components()

    def update_components(self):
        # Clear existing components
        self.clear_items()

        # Calculate page boundaries
        start_idx = self.page * 25
        end_idx = min(start_idx + 25, len(self.available_times))
        page_times = self.available_times[start_idx:end_idx]

        # Add time select dropdown
        self.add_item(TimeSelect(page_times, self.page, self.max_page))

        # Add pagination buttons if needed
        if self.max_page > 0:
            # Previous page button
            prev_button = discord.ui.Button(
                label="",
                emoji=f"{theme.prevIcon}",
                style=discord.ButtonStyle.secondary,
                custom_id="prev_page",
                row=1,
                disabled=self.page == 0
            )
            prev_button.callback = self.prev_page_callback
            self.add_item(prev_button)

            # Next page button
            next_button = discord.ui.Button(
                label="",
                emoji=f"{theme.nextIcon}",
                style=discord.ButtonStyle.secondary,
                custom_id="next_page",
                row=1,
                disabled=self.page >= self.max_page
            )
            next_button.callback = self.next_page_callback
            self.add_item(next_button)

        # Add clear reservation button if user has existing booking
        if self.current_time:
            clear_button = discord.ui.Button(
                label="Clear Reservation",
                style=discord.ButtonStyle.danger,
                emoji=f"{theme.trashIcon}",
                row=2 if self.max_page > 0 else 1
            )
            clear_button.callback = self.clear_reservation_callback
            self.add_item(clear_button)

        # Add back button
        back_button = discord.ui.Button(
            label="Back",
            style=discord.ButtonStyle.secondary,
            emoji=f"{theme.backIcon}",
            row=2 if self.max_page > 0 else 1
        )
        back_button.callback = self.back_button_callback
        self.add_item(back_button)

    async def prev_page_callback(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        self.update_components()
        await interaction.response.edit_message(view=self)

    async def next_page_callback(self, interaction: discord.Interaction):
        self.page = min(self.max_page, self.page + 1)
        self.update_components()
        await interaction.response.edit_message(view=self)

    async def back_button_callback(self, interaction: discord.Interaction):
        await self.cog.show_filtered_user_select(interaction, self.activity_name)
    
    async def clear_reservation_callback(self, interaction: discord.Interaction):
        await self.cog.clear_user_reservation(interaction, self.activity_name, self.fid, self.current_time)

    async def on_timeout(self):
        for item in self.children:
            item.disabled = True

class TimeSelect(discord.ui.Select):
    def __init__(self, available_times, page=0, max_page=0):
        options = []
        for time_slot in available_times:  # Already sliced in TimeSelectView
            options.append(discord.SelectOption(
                label=time_slot,
                value=time_slot
            ))

        placeholder = "Select an available time slot..."
        if max_page > 0:
            placeholder = f"Select time... (Page {page + 1}/{max_page + 1})"

        super().__init__(
            placeholder=placeholder,
            options=options,
            min_values=1,
            max_values=1
        )

    async def callback(self, interaction: discord.Interaction):
        selected_time = self.values[0]
        
        minister_cog = self.view.cog
        await minister_cog.complete_booking(interaction, self.view.activity_name, self.view.fid, selected_time)

class MinisterMenu(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.users_conn = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.users_cursor = self.users_conn.cursor()
        self.alliance_conn = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.svs_conn = sqlite3.connect("db/svs.sqlite", timeout=30.0, check_same_thread=False)
        self.svs_cursor = self.svs_conn.cursor()

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        try:
            self.users_conn.close()
            self.alliance_conn.close()
            self.svs_conn.close()
        except Exception:
            pass

    async def is_admin(self, user_id: int) -> bool:
        is_admin, _ = PermissionManager.is_admin(user_id)
        return is_admin

    async def show_minister_channel_menu(self, interaction: discord.Interaction):
        # Store the original interaction for later updates

        # Get channel status and permissions
        channel_status, embed_color = await self.get_channel_status_display()
        _, is_global, _ = await self.get_admin_permissions(interaction.user.id, interaction.guild.id if interaction.guild else None)

        embed = discord.Embed(
            title="🏛️ Minister Scheduling",
            description=(
                f"Manage your minister appointments here:\n\n"
                f"**Channel Status**\n"
                f"{theme.upperDivider}\n"
                f"{channel_status}\n"
                f"{theme.middleDivider}\n\n"
                f"**Available Operations**\n"
                f"{theme.middleDivider}\n"
                f"{theme.constructionIcon} **Construction Day**\n"
                f"└ Manage Construction Day appointments\n\n"
                f"{theme.researchIcon} **Research Day**\n"
                f"└ Manage Research Day appointments\n\n"
                f"{theme.trainingIcon} **Training Day**\n"
                f"└ Manage Troops Training Day appointments\n\n"
                f"{theme.ministerIcon} **Leaders' Panel**\n"
                f"└ Run sign-ups: see applications, publish the slots, close or reopen days\n\n"
                f"{theme.editListIcon} **Channel Setup**\n"
                f"└ Configure channels for appointments and logging\n\n"
                f"{theme.archiveIcon} **Event Archive**\n"
                f"└ Save and view past {EVENT_NAME} minister schedules\n\n"
                f"{theme.settingsIcon} **Settings**\n"
                f"└ Update names, clear reservations and more\n"
                f"{theme.lowerDivider}"
            ),
            color=embed_color
        )

        view = MinisterChannelView(self.bot, self, is_global)
        await safe_edit_message(interaction, embed=embed, view=view)

    async def show_channel_setup_menu(self, interaction: discord.Interaction):
        embed = discord.Embed(
            title=f"{theme.listIcon} Channel Setup",
            description=(
                f"Configure channels for minister scheduling:\n\n"
                f"Channel Types\n"
                f"{theme.upperDivider}\n\n"
                f"{theme.constructionIcon} **Construction Channel**\n"
                f"└ Shows available Construction Day slots\n\n"
                f"{theme.researchIcon} **Research Channel**\n"
                f"└ Shows available Research Day slots\n\n"
                f"{theme.trainingIcon} **Training Channel**\n"
                f"└ Shows available Training Day slots\n\n"
                f"{theme.documentIcon} **Log Channel**\n"
                f"└ Receives all change notifications\n\n"
                f"{theme.lowerDivider}\n\n"
                f"Select a channel type to configure:"
            ),
            color=theme.emColor1
        )

        view = ChannelConfigurationView(self.bot, self)
        await safe_edit_message(interaction, embed=embed, view=view)

    async def get_channel_status_display(self) -> tuple[str, discord.Color]:
        """
        Generate channel status display for main menu.
        Returns (status_text, embed_color)
        """
        minister_schedule_cog = self.bot.get_cog("MinisterSchedule")
        if not minister_schedule_cog:
            return f"{theme.warnIcon} **Minister Schedule module not loaded**\n", discord.Color.red()

        # Get the log guild to check channels
        try:
            log_guild = await minister_schedule_cog.get_log_guild(None)
        except Exception:
            log_guild = None

        # Define channels to check
        channels_config = [
            ("Construction Day channel", f"{theme.constructionIcon} Construction"),
            ("Research Day channel", f"{theme.researchIcon} Research"),
            ("Troops Training Day channel", f"{theme.trainingIcon} Training"),
            ("minister log channel", f"{theme.listIcon} Log Channel")
        ]

        status_lines = []
        configured_count = 0

        for context, label in channels_config:
            channel_id = await minister_schedule_cog.get_channel_id(context)

            if not channel_id:
                status_lines.append(f"{label}: {theme.warnIcon} Not Configured")
            else:
                # Try to get the channel
                channel = None
                if log_guild:
                    channel = log_guild.get_channel(channel_id)

                if channel:
                    status_lines.append(f"{label}: {theme.verifiedIcon} {channel.mention}")
                    configured_count += 1
                else:
                    status_lines.append(f"{label}: {theme.deniedIcon} Invalid Channel")

        # Determine embed color based on status
        total_channels = len(channels_config)
        if configured_count == total_channels:
            embed_color = discord.Color.green()
        elif configured_count > 0:
            embed_color = discord.Color.orange()
        else:
            embed_color = discord.Color.red()

        status_text = "\n".join(status_lines)
        return status_text, embed_color

    async def get_admin_permissions(self, user_id: int, guild_id: int | None = None):
        """Get admin permissions - delegates to centralized PermissionManager (role-aware)."""
        is_admin, is_global = PermissionManager.is_admin(user_id)
        if not is_admin:
            return False, False, []
        if is_global:
            return True, True, []
        alliance_ids, _ = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
        return True, False, alliance_ids

    async def show_filtered_user_select(self, interaction: discord.Interaction, activity_name: str):
        """Show the filtered user selection view"""
        # Check admin permissions
        is_admin, is_global_admin, alliance_ids = await self.get_admin_permissions(interaction.user.id, interaction.guild.id if interaction.guild else None)

        if not is_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} You do not have permission to manage minister appointments.", ephemeral=True)
            return

        # Get users based on permissions
        guild_id = interaction.guild.id if interaction.guild else None
        users = PermissionManager.get_admin_users(interaction.user.id, guild_id)
        
        if not users:
            await interaction.response.send_message(f"{theme.deniedIcon} No users found in your allowed alliances.", ephemeral=True)
            return
        
        # Get current bookings for this activity
        self.svs_cursor.execute("SELECT time, fid, alliance FROM appointments WHERE appointment_type=?", (activity_name,))
        booked_times = {row[0]: (row[1], row[2]) for row in self.svs_cursor.fetchall()}
        
        # Create the view
        view = FilteredUserSelectView(self.bot, self, activity_name, users, booked_times)
        
        # Initial embed
        await view.update_embed(interaction)
    
    async def show_current_schedule_list(self, interaction: discord.Interaction, activity_name: str):
        """Show a paginated list of current bookings"""
        await interaction.response.defer()
        
        # Get bookings
        self.svs_cursor.execute("SELECT time, fid, alliance, alliance_tag FROM appointments WHERE appointment_type=? ORDER BY time", (activity_name,))
        bookings = self.svs_cursor.fetchall()
        
        if not bookings:
            embed = discord.Embed(
                title=f"{theme.listIcon} {activity_name} Schedule",
                description="No appointments currently booked.",
                color=theme.emColor1
            )
            await interaction.followup.send(embed=embed, ephemeral=True)
            return
        
        # Build booking list with user info
        booking_lines = []
        for time, fid, alliance_id, alliance_tag in bookings:
            nickname = player_name(self.svs_conn, self.users_conn, fid) or "Unknown"
            label = booking_label(self.svs_conn, self.alliance_conn, fid, alliance_id, alliance_tag)
            prefix = f"{label} " if label else ""
            booking_lines.append(f"`{time}` - {prefix}{nickname} ({fid})")
        
        # Create embed with all bookings
        embed = discord.Embed(
            title=f"{theme.listIcon} {activity_name} Schedule",
            description="\n".join(booking_lines),
            color=theme.emColor1
        )
        embed.set_footer(text=f"Total bookings: {len(bookings)}/48")
        
        await interaction.followup.send(embed=embed, ephemeral=True)
    
    async def show_filtered_user_select_with_message(self, interaction: discord.Interaction, activity_name: str, message: str, is_error: bool = False):
        """Show the filtered user selection view with a status message"""
        # Get users based on permissions
        guild_id = interaction.guild.id if interaction.guild else None
        users = PermissionManager.get_admin_users(interaction.user.id, guild_id)
        
        if not users:
            await interaction.response.send_message(f"{theme.deniedIcon} No users found in your allowed alliances.", ephemeral=True)
            return
        
        # Get current bookings for this activity
        self.svs_cursor.execute("SELECT time, fid, alliance FROM appointments WHERE appointment_type=?", (activity_name,))
        booked_times = {row[0]: (row[1], row[2]) for row in self.svs_cursor.fetchall()}
        
        # Create the view
        view = FilteredUserSelectView(self.bot, self, activity_name, users, booked_times)
        
        # Get current stats
        total_booked = len({fid for time, (fid, alliance) in booked_times.items() if fid})
        available_slots = 48 - total_booked
        
        # Create description with message
        status_emoji = f"{theme.deniedIcon}" if is_error else f"{theme.verifiedIcon}"
        description = f"{status_emoji} **{message}**\n\n"
        description += f"Select a user to manage their {activity_name} appointment.\n\n"
        
        if view.filter_text:
            description += f"**Filter:** `{view.filter_text}`\n"
            description += f"**Filtered Users:** {len(view.filtered_users)}/{len(view.users)}\n\n"
        
        description += (
            f"**Current Status**\n"
            f"{theme.upperDivider}\n"
            f"{theme.calendarIcon} **Booked Slots:** `{total_booked}/48`\n"
            f"{theme.timeIcon} **Available Slots:** `{available_slots}/48`\n"
            f"{theme.lowerDivider}\n\n"
            f"{theme.calendarIcon} = User already has a booking"
        )
        
        embed = discord.Embed(
            title=f"🧑‍💼 {activity_name} Management",
            description=description,
            color=theme.emColor2 if is_error else discord.Color.green()
        )
        
        try:
            await interaction.edit_original_response(embed=embed, view=view)
        except Exception:
            await interaction.followup.send(embed=embed, view=view)
    
    async def update_minister_names(self, interaction: discord.Interaction, activity_name: str):
        """Open a modal to manually set booked ministers' names for this activity."""
        self.svs_cursor.execute("SELECT fid FROM appointments WHERE appointment_type=? ORDER BY time", (activity_name,))
        fids = [row[0] for row in self.svs_cursor.fetchall()]

        if not fids:
            await interaction.response.send_message(f"{theme.deniedIcon} No booked ministers to update for {activity_name}.", ephemeral=True)
            return

        prefill_lines = [f"{fid}, {player_name(self.svs_conn, self.users_conn, fid) or ''}" for fid in fids]

        modal = UpdateNamesModal(self, activity_name, "\n".join(prefill_lines))
        await interaction.response.send_modal(modal)
    
    async def show_clear_confirmation(self, interaction: discord.Interaction, activity_name: str):
        """Show confirmation for clearing appointments"""
        # Check permissions
        is_admin, is_global_admin, alliance_ids = await self.get_admin_permissions(interaction.user.id, interaction.guild.id if interaction.guild else None)
        
        if is_global_admin:
            # Count all appointments
            self.svs_cursor.execute("SELECT COUNT(*) FROM appointments WHERE appointment_type=?", (activity_name,))
            count = self.svs_cursor.fetchone()[0]
            
            embed = discord.Embed(
                title=f"{theme.warnIcon} Clear All Appointments",
                description=f"Are you sure you want to clear **ALL {count} appointments** for {activity_name}?\n\nThis action cannot be undone.",
                color=theme.emColor2
            )
        else:
            # Count appointments for allowed alliances
            if not alliance_ids:
                await interaction.response.send_message(f"{theme.deniedIcon} You don't have permission to clear appointments.", ephemeral=True)
                return
            
            placeholders = ','.join('?' for _ in alliance_ids)
            query = f"SELECT COUNT(*) FROM appointments WHERE appointment_type=? AND alliance IN ({placeholders})"
            self.svs_cursor.execute(query, [activity_name] + alliance_ids)
            count = self.svs_cursor.fetchone()[0]
            
            embed = discord.Embed(
                title=f"{theme.warnIcon} Clear Alliance Appointments",
                description=f"Are you sure you want to clear **{count} appointments** for your alliance(s) in {activity_name}?\n\nThis action cannot be undone.",
                color=theme.emColor2
            )
        
        view = ClearConfirmationView(self.bot, self, activity_name, is_global_admin, alliance_ids, interaction.user.id)
        
        await safe_edit_message(interaction, embed=embed, view=view)

    async def show_time_selection(self, interaction: discord.Interaction, activity_name: str, fid: str, current_time: str = None):
        # Get available time slots
        self.svs_cursor.execute("SELECT time FROM appointments WHERE appointment_type=?", (activity_name,))
        booked_times = {row[0] for row in self.svs_cursor.fetchall()}

        available_times = [time_slot for time_slot in day_slots(self.svs_conn)
                           if time_slot not in booked_times or time_slot == current_time]

        if not available_times:
            await interaction.response.send_message(
                f"{theme.deniedIcon} No available time slots for {activity_name}.",
                ephemeral=True
            )
            return

        # Get user info
        self.users_cursor.execute("SELECT nickname FROM users WHERE fid=?", (fid,))
        user_data = self.users_cursor.fetchone()
        nickname = user_data[0] if user_data else f"ID: {fid}"

        description = f"Choose an available time slot for **{nickname}** in {activity_name}:"
        if current_time:
            description += f"\n\n**Current booking:** `{current_time}`"
            description += "\n\nSelecting a new time will move the booking."

        embed = discord.Embed(
            title=f"{theme.timeIcon} Select Time for {nickname}",
            description=description,
            color=theme.emColor1
        )

        view = TimeSelectView(self.bot, self, activity_name, fid, available_times, current_time)
        await safe_edit_message(interaction, embed=embed, view=view)

    async def complete_booking(self, interaction: discord.Interaction, activity_name: str, fid: str, selected_time: str):
        try:
            # Defer to prevent timeout
            if not interaction.response.is_done():
                await interaction.response.defer()

            # Conflict check runs first so a taken slot leaves the existing booking untouched.
            self.svs_cursor.execute(
                "SELECT fid FROM appointments WHERE appointment_type=? AND time=? AND fid != ?",
                (activity_name, selected_time, fid)
            )
            conflicting_booking = self.svs_cursor.fetchone()
            if conflicting_booking:
                booked_fid = conflicting_booking[0]
                self.users_cursor.execute("SELECT nickname FROM users WHERE fid=?", (booked_fid,))
                booked_user = self.users_cursor.fetchone()
                booked_nickname = booked_user[0] if booked_user else "Unknown"

                error_msg = f"The time {selected_time} for {activity_name} is already taken by {booked_nickname}"
                # Return to user selection with error in embed
                await self.show_filtered_user_select_with_message(interaction, activity_name, error_msg, is_error=True)
                return

            # Get user and alliance info
            self.users_cursor.execute("SELECT alliance, nickname FROM users WHERE fid=?", (fid,))
            user_data = self.users_cursor.fetchone()

            if not user_data:
                await interaction.followup.send(
                    f"{theme.deniedIcon} User {fid} is not registered.",
                    ephemeral=True
                )
                return

            alliance_id, _ = user_data
            nickname = player_name(self.svs_conn, self.users_conn, int(fid)) or "Unknown"

            self.svs_cursor.execute("SELECT time, alliance_tag, source FROM appointments WHERE fid=? AND appointment_type=?",
                                    (fid, activity_name))
            existing_booking = self.svs_cursor.fetchone()
            old_time, alliance_tag, source = existing_booking if existing_booking else (None, None, None)
            book_slot(self.svs_conn, int(fid), activity_name, selected_time, alliance_tag, alliance_id, source)
            post = self.bot.get_cog("MinisterPost")
            if post:
                await post.record_change(interaction.user, activity_name, int(fid), alliance_id, old_time,
                                         selected_time, alliance_tag=alliance_tag)

            if existing_booking:
                success_msg = f"Successfully moved {nickname} from {old_time} to {selected_time}"
            else:
                success_msg = f"Successfully added {nickname} to {activity_name} at {selected_time}"
            
            await self.show_filtered_user_select_with_message(interaction, activity_name, success_msg)

        except Exception as e:
            try:
                error_msg = f"{theme.deniedIcon} Error booking appointment: {e}"
                await interaction.followup.send(error_msg, ephemeral=True)
            except Exception:
                logger.error(f"Failed to show error message for booking: {e}")
                print(f"Failed to show error message for booking: {e}")

    async def clear_user_reservation(self, interaction: discord.Interaction, activity_name: str, fid: str, current_time: str):
        """Clear a user's reservation and return to the day management page"""
        try:
            # Defer to prevent timeout
            if not interaction.response.is_done():
                await interaction.response.defer()
            
            nickname = player_name(self.svs_conn, self.users_conn, int(fid)) or "Unknown"
            booking = self.svs_conn.execute("SELECT alliance_tag FROM appointments WHERE fid=? AND appointment_type=? AND time=?",
                                            (fid, activity_name, current_time)).fetchone()
            if booking is None:
                await self.show_filtered_user_select_with_message(
                    interaction, activity_name, RESERVATION_MOVED.format(name=nickname, time=current_time), is_error=True)
                return
            free_slot(self.svs_conn, int(fid), activity_name)
            post = self.bot.get_cog("MinisterPost")
            if post:
                await post.record_change(interaction.user, activity_name, int(fid),
                                         member_alliance(self.users_conn, int(fid)), current_time, None,
                                         alliance_tag=booking[0])

            # Return to day management with confirmation
            success_msg = f"Successfully cleared {nickname}'s reservation at {current_time}"
            await self.show_filtered_user_select_with_message(interaction, activity_name, success_msg)
            
        except Exception as e:
            try:
                error_msg = f"{theme.deniedIcon} Error clearing reservation: {e}"
                await interaction.followup.send(error_msg, ephemeral=True)
            except Exception:
                logger.error(f"Failed to show error message for clearing reservation: {e}")
                print(f"Failed to show error message for clearing reservation: {e}")
    
    async def show_clear_channels_selection(self, interaction: discord.Interaction):
        """Show channel selection menu for clearing configurations"""
        class ClearChannelsConfirmView(discord.ui.View):
            def __init__(self, parent_cog):
                super().__init__(timeout=confirm_timeout())
                self.parent_cog = parent_cog
                
            @discord.ui.select(
                placeholder="Select channels to clear...",
                options=[
                    discord.SelectOption(label="Construction Channel", value="Construction Day", emoji=theme.constructionIcon),
                    discord.SelectOption(label="Research Channel", value="Research Day", emoji=theme.researchIcon),
                    discord.SelectOption(label="Training Channel", value="Troops Training Day", emoji=theme.trainingIcon),
                    discord.SelectOption(label="Log Channel", value="minister log", emoji=theme.documentIcon),
                    discord.SelectOption(label="All Channels", value="ALL", emoji=theme.trashIcon, description="Clear all channel configurations")
                ],
                min_values=1,
                max_values=5
            )
            async def select_channels(self, interaction: discord.Interaction, select: discord.ui.Select):
                try:
                    await interaction.response.defer()
                    
                    cleared_channels = []
                    with closing(sqlite3.connect("db/svs.sqlite")) as svs_conn:
                        svs_cursor = svs_conn.cursor()

                        for value in select.values:
                            if value == "ALL":
                                # Clear all minister channels
                                for activity in DAYS:
                                    await self._clear_channel_config(svs_cursor, activity, interaction.guild)
                                    cleared_channels.append(f"{activity} channel")

                                # Clear log channel
                                svs_cursor.execute("DELETE FROM reference WHERE context=?", ("minister log channel",))
                                cleared_channels.append("Log channel")
                            else:
                                if value == "minister log":
                                    svs_cursor.execute("DELETE FROM reference WHERE context=?", ("minister log channel",))
                                    cleared_channels.append("Log channel")
                                else:
                                    await self._clear_channel_config(svs_cursor, value, interaction.guild)
                                    cleared_channels.append(f"{value} channel")

                        svs_conn.commit()

                    # Show success message
                    success_message = "Successfully cleared the following configurations:\n" + "\n".join([f"• {ch}" for ch in cleared_channels])
                    
                    embed = await minister_settings_embed(success_message)
                    view = MinisterSettingsView(self.parent_cog.bot, self.parent_cog, is_global=True)
                    await interaction.followup.edit_message(
                        message_id=interaction.message.id,
                        embed=embed,
                        view=view
                    )

                except Exception as e:
                    await interaction.followup.send(f"{theme.deniedIcon} Error clearing channels: {e}", ephemeral=True)
            
            async def _clear_channel_config(self, svs_cursor, activity_name, guild):
                """Clear channel configuration and delete associated message - preserves appointment records"""
                # Get the channel and message IDs
                channel_context = f"{activity_name} channel"
                svs_cursor.execute("SELECT context_id FROM reference WHERE context=?", (channel_context,))
                channel_row = svs_cursor.fetchone()
                
                if channel_row and guild:
                    channel_id = int(channel_row[0])
                    channel = guild.get_channel(channel_id)
                    
                    # Get the message ID
                    svs_cursor.execute("SELECT context_id FROM reference WHERE context=?", (activity_name,))
                    message_row = svs_cursor.fetchone()
                    
                    if message_row and channel:
                        message_id = int(message_row[0])
                        try:
                            message = await channel.fetch_message(message_id)
                            await message.delete()
                        except Exception:
                            pass  # Message might already be deleted
                    
                    # Delete the message reference
                    svs_cursor.execute("DELETE FROM reference WHERE context=?", (activity_name,))
                
                # Delete the channel reference
                svs_cursor.execute("DELETE FROM reference WHERE context=?", (channel_context,))
                # NOTE: We do NOT delete appointment records - only channel configuration
            
            @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=f"{theme.deniedIcon}")
            async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
                await self.parent_cog.show_settings_menu(interaction)
        
        embed = discord.Embed(
            title="🗑️ Clear Channel Configurations",
            description="Select which channel configurations you want to clear.\n\n**Warning:** This will remove the channel configuration and delete any existing appointment messages in those channels.\n\n**Note:** Appointment records will be preserved.",
            color=theme.emColor2
        )
        
        await interaction.response.edit_message(embed=embed, view=ClearChannelsConfirmView(self))
    
    async def show_settings_menu(self, interaction: discord.Interaction):
        """Show the minister settings menu"""
        _, is_global, _ = await self.get_admin_permissions(interaction.user.id, interaction.guild.id if interaction.guild else None)
        embed = await minister_settings_embed()
        view = MinisterSettingsView(self.bot, self, is_global)
        await safe_edit_message(interaction, embed=embed, view=view, content=None)

    async def show_signup_settings(self, interaction: discord.Interaction, notice: str | None = None):
        view = SignupSettingsView(self)
        await safe_edit_message(interaction, embed=signup_settings_embed(self.svs_conn, notice), view=view, content=None)

    async def show_list_settings(self, interaction: discord.Interaction):
        await safe_edit_message(interaction, embed=list_settings_embed(self.svs_conn), view=ListSettingsView(self), content=None)

    async def show_activity_selection_for_update(self, interaction: discord.Interaction):
        """Show activity selection for updating names"""
        embed = discord.Embed(
            title=f"{theme.editListIcon} Update Names",
            description="Select which activity day you want to update names for:",
            color=theme.emColor1
        )
        
        view = ActivitySelectView(self.bot, self, "update_names")
        await safe_edit_message(interaction, embed=embed, view=view)

    async def show_activity_selection_for_clear(self, interaction: discord.Interaction):
        """Show activity selection for clearing reservations"""

        minister_schedule_cog = self.bot.get_cog("MinisterSchedule")
        if not minister_schedule_cog:
            await interaction.followup.send("Couldn't load minister_schedule.py cog")
            return

        log_guild = await minister_schedule_cog.get_log_guild(interaction.guild)
        if not log_guild:
            await interaction.response.send_message(
                "Could not find the minister log server. Make sure the bot is in that server.\n\nIf issue persists, run `/settings` → Minister Scheduling → Delete Server ID and try again in the desired server",
                ephemeral=True
            )
            return

        log_channel_id = await minister_schedule_cog.get_channel_id("minister log channel")
        log_channel = log_guild.get_channel(log_channel_id)

        if not log_channel:
            await interaction.response.send_message(
                f"[Warning] Could not find a log channel. Log channel is needed before clearing the appointment \n\nRun `/settings` → Minister Scheduling → Channel Setup and choose a log channel", ephemeral=True)
            return

        embed = discord.Embed(
            title=f"{theme.calendarIcon} Delete All Reservations",
            description="Select which activity day you want to clear reservations for:",
            color=theme.emColor2
        )
        
        view = ActivitySelectView(self.bot, self, "clear_reservations")
        await safe_edit_message(interaction, embed=embed, view=view)

    async def show_time_slot_mode_menu(self, interaction: discord.Interaction, notice: str | None = None):
        """Show time slot mode selection menu"""
        self.svs_cursor.execute("SELECT context_id FROM reference WHERE context=?", ("slot_mode",))
        row = self.svs_cursor.fetchone()
        current_mode = int(row[0]) if row else 0

        mode_labels = {
            0: "Standard (00:00, 00:30, 01:00...)",
            1: "Offset (00:00, 00:15, 00:45, 01:15...)"
        }
        current_label = mode_labels[current_mode]

        embed = discord.Embed(
            title=f"{theme.timeIcon} Time Slot Mode",
            description=(
                f"**Current Mode:** {current_label}\n\n"
                "**Mode 0 (Standard):**\n"
                "└ 48 slots: 00:00, 00:30, 01:00, 01:30... 23:30\n"
                "└ Each slot is 30 minutes\n\n"
                "**Mode 1 (Offset):**\n"
                "└ 48 slots: 00:00 (15min), 00:15, 00:45, 01:15... 23:45 (15min to midnight)\n"
                "└ First slot: 00:00-00:15 (15 min)\n"
                "└ Middle slots: 30 min each\n"
                "└ Last slot: 23:45-00:00 (15 min, ends at daily reset)\n\n"
                f"{theme.warnIcon} **Warning:** Changing modes will automatically migrate all existing reservations to the new time slots."
            ),
            color=theme.emColor1
        )
        if notice:
            embed.description = f"{notice}\n\n{embed.description}"

        view = discord.ui.View(timeout=confirm_timeout())

        select = discord.ui.Select(
            placeholder="Choose a time slot mode:",
            options=[
                discord.SelectOption(label="Standard", description="00:00, 00:30, 01:00... (30min slots)", value="0"),
                discord.SelectOption(label="Offset", description="00:00, 00:15, 00:45... (offset 15min)", value="1")
            ]
        )

        async def select_callback(interaction: discord.Interaction):
            new_mode = int(select.values[0])

            if new_mode == current_mode:
                await self.show_time_slot_mode_menu(interaction, f"{theme.infoIcon} Already using this mode.")
                return

            # Migrate reservations
            await self.migrate_time_slots(interaction, current_mode, new_mode)

        select.callback = select_callback
        view.add_item(select)

        back_button = discord.ui.Button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")

        async def back_callback(interaction: discord.Interaction):
            await self.show_settings_menu(interaction)

        back_button.callback = back_callback
        view.add_item(back_button)
        await safe_edit_message(interaction, embed=embed, view=view, content=None)

    async def migrate_time_slots(self, interaction: discord.Interaction, old_mode: int, new_mode: int):
        """Migrate all reservations and draft slots from old mode to new mode"""
        try:
            await interaction.response.defer()

            self.svs_cursor.execute("SELECT fid, appointment_type, time, alliance FROM appointments")
            migrations = [(fid, appointment_type, old_time, self.convert_time_slot(old_time, old_mode, new_mode), alliance)
                          for fid, appointment_type, old_time, alliance in self.svs_cursor.fetchall()]
            self.svs_cursor.execute(
                "SELECT fid, appointment_type, draft_time FROM minister_applications "
                "WHERE draft_time IS NOT NULL AND draft_time != ''")
            draft_moves = [(fid, appointment_type, old_time, self.convert_time_slot(old_time, old_mode, new_mode), None)
                           for fid, appointment_type, old_time in self.svs_cursor.fetchall()]
            self.svs_cursor.execute(
                "SELECT fid, appointment_type, flagged_time FROM minister_applications WHERE flagged_time IS NOT NULL")
            flag_moves = [(self.convert_time_slot(old_time, old_mode, new_mode), fid, appointment_type)
                          for fid, appointment_type, old_time in self.svs_cursor.fetchall()]

            collisions = self.find_slot_collisions(migrations + draft_moves)
            if collisions:
                await interaction.followup.send(
                    f"{theme.deniedIcon} The mode stays as it is. These reservations would end up in the same new time slot:\n"
                    + "\n".join(collisions)
                    + "\n\nMove or remove one of each pair, then switch modes again.",
                    ephemeral=True
                )
                return

            for fid, appointment_type, old_time, new_time, alliance in migrations:
                self.svs_cursor.execute(
                    "UPDATE appointments SET time=? WHERE fid=? AND appointment_type=?",
                    (new_time, fid, appointment_type)
                )
            for fid, appointment_type, old_time, new_time, _ in draft_moves:
                set_draft_time(self.svs_conn, fid, appointment_type, new_time)
            self.svs_cursor.executemany(
                "UPDATE minister_applications SET flagged_time=? WHERE fid=? AND appointment_type=?", flag_moves)

            self.svs_cursor.execute("UPDATE reference SET context_id=? WHERE context=?", (new_mode, "slot_mode"))
            self.svs_conn.commit()

            minister_schedule_cog = self.bot.get_cog("MinisterSchedule")
            if minister_schedule_cog and migrations:
                await self.log_slot_migration(minister_schedule_cog, interaction.user, old_mode, new_mode, migrations)

            post = self.bot.get_cog("MinisterPost")
            if post:
                await post.refresh_days(DAYS)

            moved = f"{len(migrations)} reservations were moved." if migrations else "There were no reservations to move."
            await self.show_time_slot_mode_menu(
                interaction, f"{theme.verifiedIcon} Switched to **{SLOT_MODE_NAMES[new_mode]}**. {moved}")

        except Exception as e:
            await interaction.followup.send(f"{theme.deniedIcon} Error migrating time slots: {e}", ephemeral=True)

    async def log_slot_migration(self, minister_schedule_cog, user, old_mode: int, new_mode: int, migrations):
        migration_text = "\n".join([f"`{old}` → `{new}` - {atype}" for _, atype, old, new, _ in migrations[:20]])
        if len(migrations) > 20:
            migration_text += f"\n... and {len(migrations) - 20} more"
        embed = discord.Embed(
            title=f"Time Slot Mode Changed: {SLOT_MODE_NAMES[old_mode]} → {SLOT_MODE_NAMES[new_mode]}",
            description=f"**Migrated {len(migrations)} reservations:**\n\n{migration_text}",
            color=discord.Color.orange()
        )
        post = self.bot.get_cog("MinisterPost")
        if post:
            await post.post_log(embed, user, "Changed by")
        additional_data = json.dumps({"old_mode": old_mode, "new_mode": new_mode, "migrations_count": len(migrations)})
        await minister_schedule_cog.log_change(
            action_type="time_slot_mode_change", user=user, appointment_type=None, fid=None, nickname=None,
            old_time=None, new_time=None, alliance_name=None, additional_data=additional_data
        )

    def find_slot_collisions(self, migrations) -> list[str]:
        sources = {}
        for fid, appointment_type, old_time, new_time, _ in migrations:
            sources.setdefault((appointment_type, new_time), {})[fid] = old_time
        return [
            f"{appointment_type}: {', '.join(f'`{t}`' for t in sorted(set(owners.values())))} → `{new_time}`"
            for (appointment_type, new_time), owners in sources.items()
            if len(owners) > 1
        ]

    def convert_time_slot(self, time_str: str, old_mode: int, new_mode: int) -> str:
        """Convert a time slot from old mode to new mode"""
        hour, minute = map(int, time_str.split(":"))
        total_minutes = hour * 60 + minute

        if old_mode == 0 and new_mode == 1:
            # Standard → Offset
            if total_minutes == 0:
                return "00:00"
            new_minutes = total_minutes - 15
            new_hour = new_minutes // 60
            new_min = new_minutes % 60
            return f"{new_hour:02}:{new_min:02}"
        elif old_mode == 1 and new_mode == 0:
            # Offset → Standard
            # Special case: 23:45 → 23:30 (no 00:00 available as it's first slot)
            if total_minutes == 0:
                return "00:00"
            if time_str == "23:45":
                return "23:30"
            new_minutes = total_minutes + 15
            new_hour = new_minutes // 60
            new_min = new_minutes % 60
            return f"{new_hour:02}:{new_min:02}"

        return time_str

async def setup(bot):
    await bot.add_cog(MinisterMenu(bot))