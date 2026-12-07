"""
Minister archive. Stores and displays historical minister appointment data.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from datetime import datetime, timezone
from typing import NamedTuple
import json
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, safe_edit_message, menu_timeout, confirm_timeout, check_interaction_user, count_text
from .minister_signup import (
    CYCLE_LOCK, EVENT_NAME, LTR_CLOSE, LTR_OPEN, SLOT_MODE_NAMES, alliance_name, appointments_are_scoped,
    cycle_archive_name, ensure_signup_schema, slot_label, write_archive, _put_setting,
)

logger = logging.getLogger('bot')


class Actor(NamedTuple):
    id: int
    display_name: str
    avatar: object = None


def archive_line(alliance_conn: sqlite3.Connection, row: tuple) -> str:
    time, fid, nickname, alliance_id, tag = row
    label = slot_label(alliance_name(alliance_conn, alliance_id), tag)
    prefix = f"{label} " if label else ""
    return f"`{time}` - {prefix}{LTR_OPEN}{nickname}{LTR_CLOSE} - {fid}"


def archive_menu_embed(notice: str | None = None) -> discord.Embed:
    menu = (
        f"Manage minister schedule archives and change history:\n\n"
        f"Available Operations\n"
        f"{theme.middleDivider}\n\n"
        f"{theme.saveIcon} **Save Current Schedule**\n"
        f"└ Archive current minister appointments\n\n"
        f"{theme.archiveIcon} **View Archives**\n"
        f"└ Browse previously saved archives\n\n"
        f"{theme.documentIcon} **Current Change History**\n"
        f"└ See all changes made since the last archive\n\n"
        f"{theme.lowerDivider}"
    )
    description = menu if notice is None else f"{theme.verifiedIcon} **{notice}**\n\n{menu}"
    return discord.Embed(title=f"{theme.documentIcon} Minister Schedule Archives", description=description,
                         color=theme.emColor1 if notice is None else theme.emColor3)

class ArchiveDetailsView(discord.ui.View):
    def __init__(self, bot, cog, archive_id, archive_info, type_counts):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.archive_id = archive_id
        self.archive_info = archive_info
        self.type_counts = type_counts  # List of (appointment_type, count) tuples

    @discord.ui.button(label="View Construction", style=discord.ButtonStyle.primary, emoji=f"{theme.constructionIcon}", row=0)
    async def view_construction(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_appointments(interaction, self.archive_id, "Construction Day")

    @discord.ui.button(label="View Research", style=discord.ButtonStyle.primary, emoji=f"{theme.researchIcon}", row=0)
    async def view_research(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_appointments(interaction, self.archive_id, "Research Day")

    @discord.ui.button(label="View Training", style=discord.ButtonStyle.primary, emoji=f"{theme.trainingIcon}", row=0)
    async def view_training(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_appointments(interaction, self.archive_id, "Troops Training Day")

    @discord.ui.button(label="View Change History", style=discord.ButtonStyle.secondary, emoji=f"{theme.documentIcon}", row=1)
    async def view_history(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_change_history(interaction, self.archive_id)

    @discord.ui.button(label="Delete Archive", style=discord.ButtonStyle.danger, emoji=f"{theme.trashIcon}", row=1)
    async def delete_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_delete_archive_confirmation(interaction, self.archive_id, self.archive_info)

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=2)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_list(interaction)

class ArchiveAppointmentsView(discord.ui.View):
    def __init__(self, bot, cog, archive_id, appointment_type, appointments, page=0):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.archive_id = archive_id
        self.appointment_type = appointment_type
        self.appointments = appointments  # List of (time, fid, nickname, alliance, alliance_tag) tuples sorted by time
        self.page = page
        self.max_page = (len(appointments) - 1) // 25 if appointments else 0

        self.update_components()

    def update_components(self):
        self.clear_items()

        # Pagination buttons
        if self.max_page > 0:
            prev_button = discord.ui.Button(
                label="", emoji=f"{theme.prevIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page == 0,
                row=0
            )
            prev_button.callback = self.prev_page_callback
            self.add_item(prev_button)

            next_button = discord.ui.Button(
                label="", emoji=f"{theme.nextIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page >= self.max_page,
                row=0
            )
            next_button.callback = self.next_page_callback
            self.add_item(next_button)

        # Post to Channel button
        post_button = discord.ui.Button(
            label="Post to Channel",
            style=discord.ButtonStyle.success,
            emoji=f"{theme.exportIcon}",
            row=1 if self.max_page > 0 else 0
        )
        post_button.callback = self.post_to_channel_callback
        self.add_item(post_button)

        # Back button
        back_button = discord.ui.Button(
            label="Back",
            style=discord.ButtonStyle.primary,
            emoji=f"{theme.backIcon}",
            row=1 if self.max_page > 0 else 0
        )
        back_button.callback = self.back_button_callback
        self.add_item(back_button)

    async def prev_page_callback(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        self.update_components()
        await self.cog.update_appointments_embed(interaction, self)

    async def next_page_callback(self, interaction: discord.Interaction):
        self.page = min(self.max_page, self.page + 1)
        self.update_components()
        await self.cog.update_appointments_embed(interaction, self)

    async def post_to_channel_callback(self, interaction: discord.Interaction):
        await self.cog.show_channel_selector_for_post(interaction, self.archive_id, self.appointment_type, self.appointments)

    async def back_button_callback(self, interaction: discord.Interaction):
        await self.cog.show_archive_details(interaction, self.archive_id)

class ArchiveListView(discord.ui.View):
    def __init__(self, bot, cog, archives, page=0):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.archives = archives
        self.page = page
        self.max_page = (len(archives) - 1) // 10 if archives else 0

        self.update_components()

    def update_components(self):
        self.clear_items()

        # Calculate page boundaries
        start_idx = self.page * 10
        end_idx = min(start_idx + 10, len(self.archives))
        page_archives = self.archives[start_idx:end_idx]

        # Add archive selection dropdown
        if page_archives:
            options = []
            for archive_id, name, created_at, created_by_name, count in page_archives:
                created_date = datetime.fromisoformat(created_at).strftime("%Y-%m-%d %H:%M")
                label = f"{name} ({created_date})"[:100]
                description = f"By {created_by_name} - {count} appointments"[:100]
                options.append(discord.SelectOption(
                    label=label,
                    value=str(archive_id),
                    description=description
                ))

            select = discord.ui.Select(
                placeholder=f"Select an archive... (Page {self.page + 1}/{self.max_page + 1})",
                options=options
            )
            select.callback = self.archive_select_callback
            self.add_item(select)

        # Pagination buttons
        if self.max_page > 0:
            prev_button = discord.ui.Button(
                label="", emoji=f"{theme.prevIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page == 0,
                row=1
            )
            prev_button.callback = self.prev_page_callback
            self.add_item(prev_button)

            next_button = discord.ui.Button(
                label="", emoji=f"{theme.nextIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page >= self.max_page,
                row=1
            )
            next_button.callback = self.next_page_callback
            self.add_item(next_button)

        # Back button
        back_button = discord.ui.Button(
            label="Back",
            style=discord.ButtonStyle.primary,
            emoji=f"{theme.backIcon}",
            row=2 if self.max_page > 0 else 1
        )
        back_button.callback = self.back_button_callback
        self.add_item(back_button)

    async def archive_select_callback(self, interaction: discord.Interaction):
        archive_id = int(interaction.data['values'][0])
        await self.cog.show_archive_details(interaction, archive_id)

    async def prev_page_callback(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        self.update_components()
        await interaction.response.edit_message(view=self)

    async def next_page_callback(self, interaction: discord.Interaction):
        self.page = min(self.max_page, self.page + 1)
        self.update_components()
        await interaction.response.edit_message(view=self)

    async def back_button_callback(self, interaction: discord.Interaction):
        await self.cog.show_archive_menu(interaction)

class ClearAfterSaveView(discord.ui.View):
    def __init__(self, bot, cog, archive_id, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.archive_id = archive_id
        self.original_user_id = original_user_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await check_interaction_user(interaction, self.original_user_id)

    @discord.ui.button(label="Yes, Clear All", style=discord.ButtonStyle.danger, emoji=f"{theme.trashIcon}")
    async def yes_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.clear_all_after_archive(interaction, self.archive_id)

    @discord.ui.button(label="No, Keep Appointments", style=discord.ButtonStyle.secondary, emoji=f"{theme.deniedIcon}")
    async def no_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_menu(interaction)

class DeleteArchiveConfirmView(discord.ui.View):
    def __init__(self, bot, cog, archive_id, archive_info):
        super().__init__(timeout=confirm_timeout())
        self.bot = bot
        self.cog = cog
        self.archive_id = archive_id
        self.archive_info = archive_info

    @discord.ui.button(label="Confirm Delete", style=discord.ButtonStyle.danger, emoji=f"{theme.warnIcon}")
    async def confirm_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.delete_archive(interaction, self.archive_id)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=f"{theme.deniedIcon}")
    async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_details(interaction, self.archive_id)

class PostArchiveChannelSelect(discord.ui.ChannelSelect):
    def __init__(self, cog, archive_id, appointment_type, appointments):
        super().__init__(
            placeholder="Select a channel to post to...",
            channel_types=[discord.ChannelType.text],
            min_values=1,
            max_values=1
        )
        self.cog = cog
        self.archive_id = archive_id
        self.appointment_type = appointment_type
        self.appointments = appointments

    async def callback(self, interaction: discord.Interaction):
        selected_channel = self.values[0]
        # Fetch the actual channel object from the guild
        channel = interaction.guild.get_channel(selected_channel.id)
        if not channel:
            await interaction.response.send_message(f"{theme.deniedIcon} Could not access the selected channel.", ephemeral=True)
            return
        await self.cog.post_archive_to_channel(interaction, channel, self.archive_id, self.appointment_type, self.appointments)

class PostArchiveChannelView(discord.ui.View):
    def __init__(self, bot, cog, archive_id, appointment_type, appointments):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.archive_id = archive_id
        self.appointment_type = appointment_type
        self.appointments = appointments

        # Add channel select
        self.add_item(PostArchiveChannelSelect(cog, archive_id, appointment_type, appointments))

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=1)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_appointments(interaction, self.archive_id, self.appointment_type)

class SaveArchiveModal(discord.ui.Modal, title="Save Minister Schedule Archive"):
    def __init__(self, cog, guild_id: int):
        super().__init__()
        self.cog = cog
        self.guild_id = guild_id

        default_name = cog.default_archive_name(guild_id)

        self.archive_name = discord.ui.TextInput(
            label="Archive Name",
            placeholder="Enter a name for this archive...",
            default=default_name,
            required=True,
            max_length=100
        )
        self.add_item(self.archive_name)

    async def on_submit(self, interaction: discord.Interaction):
        archive_name = self.archive_name.value.strip()
        if not archive_name:
            archive_name = self.cog.default_archive_name(self.guild_id)

        await self.cog.save_current_schedule(interaction, archive_name)

class ArchiveMenuView(discord.ui.View):
    def __init__(self, bot, cog):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog

    @discord.ui.button(label="Save Current Schedule", style=discord.ButtonStyle.success, emoji=f"{theme.saveIcon}")
    async def save_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        modal = SaveArchiveModal(self.cog, interaction.guild.id)
        await interaction.response.send_modal(modal)

    @discord.ui.button(label="View Archives", style=discord.ButtonStyle.primary, emoji=f"{theme.archiveIcon}")
    async def view_archives(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_archive_list(interaction)

    @discord.ui.button(label="Current Change History", style=discord.ButtonStyle.primary, emoji=f"{theme.documentIcon}")
    async def view_history(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_change_history(interaction)

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        minister_menu_cog = self.bot.get_cog("MinisterMenu")
        if minister_menu_cog:
            await minister_menu_cog.show_minister_channel_menu(interaction)

class ChangeHistoryView(discord.ui.View):
    def __init__(self, bot, cog, history_records, page=0, archive_id=None):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        self.cog = cog
        self.history_records = history_records
        self.page = page
        self.archive_id = archive_id
        self.max_page = (len(history_records) - 1) // 25 if history_records else 0

        self.update_components()

    def update_components(self):
        self.clear_items()

        # Pagination buttons
        if self.max_page > 0:
            prev_button = discord.ui.Button(
                label="", emoji=f"{theme.prevIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page == 0
            )
            prev_button.callback = self.prev_page_callback
            self.add_item(prev_button)

            next_button = discord.ui.Button(
                label="", emoji=f"{theme.nextIcon}",
                style=discord.ButtonStyle.secondary,
                disabled=self.page >= self.max_page
            )
            next_button.callback = self.next_page_callback
            self.add_item(next_button)

        # Back button
        back_button = discord.ui.Button(
            label="Back",
            style=discord.ButtonStyle.primary,
            emoji=f"{theme.backIcon}",
            row=1 if self.max_page > 0 else 0
        )
        back_button.callback = self.back_button_callback
        self.add_item(back_button)

    async def prev_page_callback(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        self.update_components()
        await self.cog.update_history_embed(interaction, self.history_records, self.page, self.archive_id, self)

    async def next_page_callback(self, interaction: discord.Interaction):
        self.page = min(self.max_page, self.page + 1)
        self.update_components()
        await self.cog.update_history_embed(interaction, self.history_records, self.page, self.archive_id, self)

    async def back_button_callback(self, interaction: discord.Interaction):
        if self.archive_id:
            await self.cog.show_archive_details(interaction, self.archive_id)
        else:
            await self.cog.show_archive_menu(interaction)

class MinisterArchive(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.svs_conn = sqlite3.connect("db/svs.sqlite", timeout=30.0, check_same_thread=False)
        self.svs_cursor = self.svs_conn.cursor()
        self.users_conn = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.users_cursor = self.users_conn.cursor()

        # A refused rebuild leaves the file unchanged, including these tables.
        if not appointments_are_scoped(self.svs_conn):
            return

        # Create archive tables. guild_id is a column, not part of the primary key.
        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_archives (
                archive_id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                archive_name TEXT NOT NULL,
                created_at TIMESTAMP NOT NULL,
                created_by_id INTEGER NOT NULL,
                created_by_name TEXT NOT NULL
            );
        """)

        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_archive_appointments (
                archive_id INTEGER NOT NULL,
                fid INTEGER NOT NULL,
                appointment_type TEXT NOT NULL,
                time TEXT NOT NULL,
                alliance INTEGER NOT NULL,
                nickname TEXT NOT NULL,
                FOREIGN KEY (archive_id) REFERENCES minister_archives(archive_id)
            );
        """)
        self.svs_cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_minister_archive_fid "
            "ON minister_archive_appointments(fid, appointment_type, archive_id)"
        )

        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_change_history (
                history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                archive_id INTEGER,
                timestamp TIMESTAMP NOT NULL,
                discord_user_id INTEGER NOT NULL,
                discord_username TEXT NOT NULL,
                action_type TEXT NOT NULL,
                appointment_type TEXT,
                fid INTEGER,
                nickname TEXT,
                old_time TEXT,
                new_time TEXT,
                alliance_name TEXT,
                additional_data TEXT,
                guild_id INTEGER,
                FOREIGN KEY (archive_id) REFERENCES minister_archives(archive_id)
            );
        """)

        ensure_signup_schema(self.svs_conn)
        self.svs_conn.commit()

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        try:
            self.svs_conn.close()
            self.users_conn.close()
        except Exception:
            pass

    async def is_global_admin(self, user_id: int) -> bool:
        return PermissionManager.is_admin(user_id)[1]

    async def show_archive_menu(self, interaction: discord.Interaction, notice: str | None = None):
        """Show the main archive menu"""
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        # Check global admin permission
        if not await self.is_global_admin(interaction.user.id):
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can access archives.", ephemeral=True)
            return

        view = ArchiveMenuView(self.bot, self)
        await safe_edit_message(interaction, embed=archive_menu_embed(notice), view=view, content=None)

    def default_archive_name(self, guild_id: int, now: datetime | None = None) -> str:
        post = self.bot.get_cog("MinisterPost")
        now = now or datetime.now(timezone.utc)
        saturday = post.battle_saturday(guild_id, now) if post else None
        return cycle_archive_name(saturday or now.date())

    def appointment_count(self, guild_id: int) -> int:
        return self.svs_conn.execute(
            "SELECT COUNT(*) FROM appointments WHERE guild_id = ?", (guild_id,)
        ).fetchone()[0]

    def archive_now(self, guild_id: int, name: str, actor_id: int, actor_name: str, finished_saturday=None) -> int:
        with self.svs_conn:
            archive_id = write_archive(self.svs_conn, self.users_conn, guild_id, name, actor_id, actor_name)
            if finished_saturday is not None:
                _put_setting(self.svs_conn, guild_id, "last_archived_saturday", finished_saturday.isoformat())
        return archive_id

    async def log_archive(self, guild_id: int, actor, archive_id: int, name: str) -> None:
        schedule = self.bot.get_cog("MinisterSchedule")
        if not schedule:
            return
        saved = self.svs_conn.execute("SELECT COUNT(*) FROM minister_archive_appointments WHERE archive_id = ?",
                                      (archive_id,)).fetchone()[0]
        details = {"archive_id": archive_id, "archive_name": name, "appointment_count": saved}
        await schedule.log_change(guild_id, action_type="archive_created", user=actor,
                                  additional_data=json.dumps(details), archive_id=archive_id)

    async def announce_clear(self, guild_id: int, actor, archive_id: int | None, cleared: int) -> None:
        schedule = self.bot.get_cog("MinisterSchedule")
        if not schedule:
            return
        details = {"archive_id": archive_id, "cleared_count": cleared, "post_archive_clear": True}
        await schedule.log_change(guild_id, action_type="clear_all", user=actor, appointment_type="All Types",
                                  additional_data=json.dumps(details))
        embed = discord.Embed(
            title=f"{theme.trashIcon} All Minister Appointments Cleared",
            description=f"All {cleared} appointments cleared after archiving.\n\nReady for next {EVENT_NAME} prep week.",
            color=discord.Color.orange()
        )
        post = self.bot.get_cog("MinisterPost")
        if post:
            await post.post_log(guild_id, embed, actor, "Cleared by")

    async def save_for_menu(self, guild_id: int, name: str, actor) -> tuple[int | None, int]:
        leaders = self.bot.get_cog("MinisterLeaders")
        async with CYCLE_LOCK:
            saved = self.appointment_count(guild_id)
            if not saved:
                return None, 0
            finished = leaders.finished_cycle(guild_id) if leaders else None
            return self.archive_now(guild_id, name, actor.id, actor.display_name, finished), saved

    async def save_current_schedule(self, interaction: discord.Interaction, archive_name: str):
        """Save the current minister schedule to an archive"""
        await interaction.response.defer()

        try:
            archive_id, saved = await self.save_for_menu(interaction.guild.id, archive_name, interaction.user)
            if archive_id is None:
                await interaction.followup.send(f"{theme.deniedIcon} No appointments to archive.", ephemeral=True)
                return

            created_by_name = interaction.user.display_name
            await self.log_archive(interaction.guild.id, interaction.user, archive_id, archive_name)

            # Show confirmation and prompt for clearing
            embed = discord.Embed(
                title=f"{theme.verifiedIcon} Archive Created Successfully",
                description=(
                    f"**Archive Name:** {archive_name}\n"
                    f"**Archive ID:** {archive_id}\n"
                    f"**Appointments Saved:** {saved}\n"
                    f"**Created By:** {created_by_name}\n\n"
                    f"{theme.middleDivider}\n\n"
                    f"**Would you like to clear all minister appointments to prepare for the next {EVENT_NAME}?**\n\n"
                    f"{theme.warnIcon} This removes every booking and application across Construction, Research "
                    f"and Training days, and sign-ups open again for the next {EVENT_NAME}."
                ),
                color=theme.emColor3
            )
            embed.set_footer(text=f"Created at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

            view = ClearAfterSaveView(self.bot, self, archive_id, interaction.user.id)
            await safe_edit_message(interaction, embed=embed, view=view, content=None)

        except Exception as e:
            logger.error(f"Error creating archive: {e}")
            print(f"Error creating archive: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} Error creating archive: {e}", ephemeral=True)

    async def clear_all_after_archive(self, interaction: discord.Interaction, archive_id: int):
        """Clear all minister appointments after archiving"""
        await interaction.response.defer()

        try:
            leaders = self.bot.get_cog("MinisterLeaders")
            if not leaders:
                await interaction.followup.send(f"{theme.deniedIcon} Minister Leaders module not found.", ephemeral=True)
                return

            guild_id = interaction.guild.id
            row = self.svs_conn.execute(
                "SELECT archive_name FROM minister_archives WHERE archive_id = ? AND guild_id = ?",
                (archive_id, guild_id)).fetchone()
            name = row[0] if row else f"archive {archive_id}"
            await leaders.start_new_cycle(guild_id, interaction.user, saved=(archive_id, name))
            notice = (f"Saved as {name} and cleared. Every booking and application is gone, "
                      f"and sign-ups are open for the next {EVENT_NAME}.")
            await safe_edit_message(interaction, embed=archive_menu_embed(notice), view=ArchiveMenuView(self.bot, self),
                                    content=None)

        except Exception as e:
            logger.error(f"Error clearing appointments: {e}")
            print(f"Error clearing appointments: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} Error clearing appointments: {e}", ephemeral=True)

    async def show_in_place(self, interaction: discord.Interaction, embed, view):
        # Slash commands have no message to edit, so they open a new ephemeral
        if interaction.type == discord.InteractionType.application_command and not interaction.response.is_done():
            await interaction.response.send_message(embed=embed, view=view, ephemeral=True)
        else:
            await safe_edit_message(interaction, embed=embed, view=view)

    async def show_archive_list(self, interaction: discord.Interaction):
        """Show list of all archives"""
        try:
            # Get all archives with appointment counts
            self.svs_cursor.execute("""
                SELECT
                    ma.archive_id,
                    ma.archive_name,
                    ma.created_at,
                    ma.created_by_name,
                    COUNT(maa.fid) as appointment_count
                FROM minister_archives ma
                LEFT JOIN minister_archive_appointments maa ON ma.archive_id = maa.archive_id
                WHERE ma.guild_id = ?
                GROUP BY ma.archive_id
                ORDER BY ma.created_at DESC
            """, (interaction.guild.id,))
            archives = self.svs_cursor.fetchall()

            if not archives:
                embed = discord.Embed(
                    title=f"{theme.archiveIcon} Minister Schedule Archives",
                    description="No archives found.\n\nUse the **Save Current Schedule** button to create your first archive.",
                    color=theme.emColor1
                )
                view = discord.ui.View(timeout=menu_timeout())
                back_button = discord.ui.Button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")

                async def back_callback(inter: discord.Interaction):
                    await self.show_archive_menu(inter)

                back_button.callback = back_callback
                view.add_item(back_button)

                await self.show_in_place(interaction, embed, view)
                return

            embed = discord.Embed(
                title=f"{theme.documentIcon} Minister Schedule Archives",
                description=f"**Total Archives:** {len(archives)}\n\nSelect an archive to view details:",
                color=theme.emColor1
            )

            view = ArchiveListView(self.bot, self, archives)
            await self.show_in_place(interaction, embed, view)

        except Exception as e:
            logger.error(f"Error loading archives: {e}")
            print(f"Error loading archives: {e}")
            await interaction.response.send_message(f"{theme.deniedIcon} Error loading archives: {e}", ephemeral=True)

    async def show_archive_details(self, interaction: discord.Interaction, archive_id: int):
        """Show details of a specific archive"""
        try:
            # Get archive info
            self.svs_cursor.execute("""
                SELECT archive_name, created_at, created_by_name
                FROM minister_archives
                WHERE archive_id = ? AND guild_id = ?
            """, (archive_id, interaction.guild.id))
            archive_info = self.svs_cursor.fetchone()

            if not archive_info:
                await interaction.response.send_message(f"{theme.deniedIcon} Archive not found.", ephemeral=True)
                return

            archive_name, created_at, created_by_name = archive_info

            # Get appointments by type
            self.svs_cursor.execute("""
                SELECT appointment_type, COUNT(*) as count
                FROM minister_archive_appointments
                WHERE archive_id = ?
                GROUP BY appointment_type
            """, (archive_id,))
            type_counts = self.svs_cursor.fetchall()

            type_breakdown = "\n".join([f"• {atype}: {count} appointments" for atype, count in type_counts])
            total_count = sum(count for _, count in type_counts)

            created_date = datetime.fromisoformat(created_at).strftime("%Y-%m-%d %H:%M:%S")

            embed = discord.Embed(
                title=f"{theme.documentIcon} Archive: {archive_name}",
                description=(
                    f"**Archive ID:** {archive_id}\n"
                    f"**Created:** {created_date}\n"
                    f"**Created By:** {created_by_name}\n\n"
                    f"{theme.middleDivider}\n\n"
                    f"**Total Appointments:** {total_count}\n\n"
                    f"{type_breakdown if type_breakdown else 'No appointments in this archive.'}\n\n"
                    f"Click a button below to view appointments for each day:"
                ),
                color=theme.emColor1
            )

            view = ArchiveDetailsView(self.bot, self, archive_id, archive_info, type_counts)
            await safe_edit_message(interaction, embed=embed, view=view)

        except Exception as e:
            logger.error(f"Error loading archive details: {e}")
            print(f"Error loading archive details: {e}")
            await interaction.response.send_message(f"{theme.deniedIcon} Error loading archive details: {e}", ephemeral=True)

    async def show_archive_appointments(self, interaction: discord.Interaction, archive_id: int, appointment_type: str):
        """Show detailed appointment list for a specific activity day in an archive"""
        try:
            appointments = self.archive_rows(archive_id, appointment_type)

            if not appointments:
                embed = discord.Embed(
                    title=f"{theme.listIcon} {appointment_type} Appointments",
                    description=f"No appointments found for {appointment_type} in this archive.",
                    color=theme.emColor1
                )
                view = discord.ui.View(timeout=menu_timeout())
                back_button = discord.ui.Button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")

                async def back_callback(inter: discord.Interaction):
                    await self.show_archive_details(inter, archive_id)

                back_button.callback = back_callback
                view.add_item(back_button)

                await interaction.response.edit_message(embed=embed, view=view)
                return

            # Create view with appointments
            view = ArchiveAppointmentsView(self.bot, self, archive_id, appointment_type, appointments)
            await self.update_appointments_embed(interaction, view)

        except Exception as e:
            logger.error(f"Error loading appointments: {e}")
            print(f"Error loading appointments: {e}")
            await interaction.response.send_message(f"{theme.deniedIcon} Error loading appointments: {e}", ephemeral=True)

    def archive_rows(self, archive_id: int, appointment_type: str) -> list[tuple]:
        return self.svs_conn.execute(
            """SELECT time, fid, nickname, alliance, alliance_tag FROM minister_archive_appointments
               WHERE archive_id = ? AND appointment_type = ? ORDER BY time""",
            (archive_id, appointment_type)).fetchall()

    def archive_lines(self, appointments) -> list[str]:
        alliance_conn = sqlite3.connect('db/alliance.sqlite')
        try:
            return [archive_line(alliance_conn, row) for row in appointments]
        finally:
            alliance_conn.close()

    async def update_appointments_embed(self, interaction: discord.Interaction, view: ArchiveAppointmentsView):
        """Update the appointments embed with paginated records"""
        try:
            start_idx = view.page * 25
            appointment_lines = self.archive_lines(view.appointments[start_idx:start_idx + 25])
            description = "\n".join(appointment_lines) if appointment_lines else "No appointments to display."

            embed = discord.Embed(
                title=f"{theme.listIcon} {view.appointment_type} - Archive Appointments",
                description=description,
                color=theme.emColor1
            )
            embed.set_footer(text=f"Page {view.page + 1}/{view.max_page + 1} • Total: {len(view.appointments)} appointments")
            await safe_edit_message(interaction, embed=embed, view=view)

        except Exception as e:
            logger.error(f"Error updating appointments embed: {e}")
            print(f"Error updating appointments embed: {e}")

    async def show_channel_selector_for_post(self, interaction: discord.Interaction, archive_id: int, appointment_type: str, appointments):
        """Show channel selector for posting archive appointments"""
        embed = discord.Embed(
            title=f"{theme.announceIcon} Post {appointment_type} to Channel",
            description=(
                f"Select a channel to post the archived **{appointment_type}** appointments.\n\n"
                f"**Total Appointments:** {len(appointments)}\n\n"
                "This will create a formatted message in the selected channel showing all appointments."
            ),
            color=theme.emColor3
        )

        view = PostArchiveChannelView(self.bot, self, archive_id, appointment_type, appointments)
        await safe_edit_message(interaction, embed=embed, view=view)

    async def post_archive_to_channel(self, interaction: discord.Interaction, channel: discord.TextChannel, archive_id: int, appointment_type: str, appointments):
        """Post archive appointments to selected channel"""
        await interaction.response.defer()

        try:
            # Get archive info
            self.svs_cursor.execute("""
                SELECT archive_name, created_at
                FROM minister_archives
                WHERE archive_id = ? AND guild_id = ?
            """, (archive_id, interaction.guild.id))
            archive_info = self.svs_cursor.fetchone()

            if not archive_info:
                await interaction.followup.send(f"{theme.deniedIcon} Archive not found.", ephemeral=True)
                return

            archive_name, created_at = archive_info
            created_date = datetime.fromisoformat(created_at).strftime("%Y-%m-%d")

            appointment_lines = self.archive_lines(appointments)

            # Split into chunks if too long (Discord embed description limit is 4096 characters)
            description_text = "\n".join(appointment_lines)

            if len(description_text) > 4000:
                # Split into multiple embeds if needed
                chunks = []
                current_chunk = []
                current_length = 0

                for line in appointment_lines:
                    line_length = len(line) + 1  # +1 for newline
                    if current_length + line_length > 4000:
                        chunks.append("\n".join(current_chunk))
                        current_chunk = [line]
                        current_length = line_length
                    else:
                        current_chunk.append(line)
                        current_length += line_length

                if current_chunk:
                    chunks.append("\n".join(current_chunk))

                # Post first embed with header
                embed = discord.Embed(
                    title=f"{theme.listIcon} {appointment_type} - {archive_name}",
                    description=chunks[0],
                    color=theme.emColor1
                )
                embed.set_footer(text=f"Archive from {created_date} • Part 1/{len(chunks)} • Total: {len(appointments)} appointments")
                await channel.send(embed=embed)

                # Post remaining chunks
                for i, chunk in enumerate(chunks[1:], start=2):
                    embed = discord.Embed(
                        description=chunk,
                        color=theme.emColor1
                    )
                    embed.set_footer(text=f"Part {i}/{len(chunks)}")
                    await channel.send(embed=embed)
            else:
                # Single embed
                embed = discord.Embed(
                    title=f"{theme.listIcon} {appointment_type} - {archive_name}",
                    description=description_text,
                    color=theme.emColor1
                )
                embed.set_footer(text=f"Archive from {created_date} • Total: {len(appointments)} appointments")
                await channel.send(embed=embed)

            # Show success message
            success_embed = discord.Embed(
                title=f"{theme.verifiedIcon} Posted to Channel",
                description=f"Successfully posted **{len(appointments)} {appointment_type}** appointments to {channel.mention}",
                color=theme.emColor3
            )

            await interaction.followup.send(embed=success_embed, ephemeral=True)

            # Return to appointments view
            await self.show_archive_appointments(interaction, archive_id, appointment_type)

        except Exception as e:
            logger.error(f"Error posting to channel: {e}")
            print(f"Error posting to channel: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} Error posting to channel: {e}", ephemeral=True)

    async def show_delete_archive_confirmation(self, interaction: discord.Interaction, archive_id: int, archive_info):
        """Show confirmation dialog before deleting an archive"""
        archive_name, created_at, created_by_name = archive_info
        created_date = datetime.fromisoformat(created_at).strftime("%Y-%m-%d %H:%M:%S")

        # Get appointment count
        self.svs_cursor.execute("""
            SELECT COUNT(*) FROM minister_archive_appointments WHERE archive_id = ?
        """, (archive_id,))
        appointment_count = self.svs_cursor.fetchone()[0]

        embed = discord.Embed(
            title=f"{theme.warnIcon} Delete Archive Confirmation",
            description=(
                f"**Are you sure you want to delete this archive?**\n\n"
                f"**Archive Name:** {archive_name}\n"
                f"**Archive ID:** {archive_id}\n"
                f"**Created:** {created_date}\n"
                f"**Created By:** {created_by_name}\n"
                f"**Appointments:** {appointment_count}\n\n"
                f"{theme.middleDivider}\n\n"
                f"{theme.warnIcon} **This action cannot be undone!**\n\n"
                f"This will permanently delete:\n"
                f"• All {appointment_count} archived appointments\n"
                f"• Associated change history for this archive\n"
                f"• Archive metadata"
            ),
            color=theme.emColor2
        )

        view = DeleteArchiveConfirmView(self.bot, self, archive_id, archive_info)
        await safe_edit_message(interaction, embed=embed, view=view)

    async def delete_archive(self, interaction: discord.Interaction, archive_id: int):
        """Delete an archive and all associated data"""
        await interaction.response.defer()

        try:
            # Get archive info for logging
            self.svs_cursor.execute("""
                SELECT archive_name, created_at, created_by_name
                FROM minister_archives
                WHERE archive_id = ? AND guild_id = ?
            """, (archive_id, interaction.guild.id))
            archive_info = self.svs_cursor.fetchone()

            if not archive_info:
                await interaction.followup.send(f"{theme.deniedIcon} Archive not found.", ephemeral=True)
                return

            archive_name, created_at, created_by_name = archive_info

            # Count appointments before deletion
            self.svs_cursor.execute("""
                SELECT COUNT(*) FROM minister_archive_appointments WHERE archive_id = ?
            """, (archive_id,))
            appointment_count = self.svs_cursor.fetchone()[0]

            # Delete all associated data
            # 1. Delete archived appointments
            self.svs_cursor.execute("""
                DELETE FROM minister_archive_appointments WHERE archive_id = ?
            """, (archive_id,))

            # 2. Delete change history associated with this archive
            self.svs_cursor.execute("""
                DELETE FROM minister_change_history WHERE archive_id = ?
            """, (archive_id,))

            # 3. Delete the archive record itself
            self.svs_cursor.execute("""
                DELETE FROM minister_archives WHERE archive_id = ? AND guild_id = ?
            """, (archive_id, interaction.guild.id))

            self.svs_conn.commit()

            post = self.bot.get_cog("MinisterPost")
            if post:
                embed = discord.Embed(
                    title=f"{theme.trashIcon} Archive Deleted",
                    description=(
                        f"**Archive:** {archive_name}\n"
                        f"**Archive ID:** {archive_id}\n"
                        f"**Appointments Deleted:** {appointment_count}\n"
                        f"**Originally Created:** {datetime.fromisoformat(created_at).strftime('%Y-%m-%d %H:%M:%S')}\n"
                        f"**Originally Created By:** {created_by_name}"
                    ),
                    color=discord.Color.dark_red()
                )
                await post.post_log(interaction.guild.id, embed, interaction.user, "Deleted by")

            # Show success message and return to archive list
            success_embed = discord.Embed(
                title=f"{theme.verifiedIcon} Archive Deleted Successfully",
                description=(
                    f"**Archive:** {archive_name}\n"
                    f"**Archive ID:** {archive_id}\n\n"
                    f"Deleted {appointment_count} appointments and all associated data."
                ),
                color=theme.emColor3
            )

            await interaction.followup.send(embed=success_embed, ephemeral=True)
            await self.show_archive_list(interaction)

        except Exception as e:
            logger.error(f"Error deleting archive: {e}")
            print(f"Error deleting archive: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} Error deleting archive: {e}", ephemeral=True)

    async def show_change_history(self, interaction: discord.Interaction, archive_id: int = None):
        """Show change history (for specific archive or all current changes)"""
        try:
            # Get change history
            guild_id = interaction.guild.id
            if archive_id:
                self.svs_cursor.execute("""
                    SELECT
                        timestamp, discord_username, action_type, appointment_type,
                        fid, nickname, old_time, new_time, alliance_name, additional_data
                    FROM minister_change_history
                    WHERE guild_id = ? AND archive_id = ?
                    ORDER BY timestamp DESC
                """, (guild_id, archive_id))
            else:
                self.svs_cursor.execute("""
                    SELECT
                        timestamp, discord_username, action_type, appointment_type,
                        fid, nickname, old_time, new_time, alliance_name, additional_data
                    FROM minister_change_history
                    WHERE guild_id = ? AND archive_id IS NULL
                    ORDER BY timestamp DESC
                """, (guild_id,))

            history_records = self.svs_cursor.fetchall()

            if not history_records:
                title = f"{theme.listIcon} Change History - Archive #{archive_id}" if archive_id else f"{theme.listIcon} Current Change History"
                embed = discord.Embed(
                    title=title,
                    description="No change history found.",
                    color=theme.emColor1
                )
                view = discord.ui.View(timeout=menu_timeout())
                back_button = discord.ui.Button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}")

                async def back_callback(inter: discord.Interaction):
                    if archive_id:
                        await self.show_archive_details(inter, archive_id)
                    else:
                        await self.show_archive_menu(inter)

                back_button.callback = back_callback
                view.add_item(back_button)

                await interaction.response.edit_message(embed=embed, view=view)
                return

            view = ChangeHistoryView(self.bot, self, history_records, page=0, archive_id=archive_id)
            await self.update_history_embed(interaction, history_records, 0, archive_id, view)

        except Exception as e:
            logger.error(f"Error loading change history: {e}")
            print(f"Error loading change history: {e}")
            await interaction.response.send_message(f"{theme.deniedIcon} Error loading change history: {e}", ephemeral=True)

    async def show_archive_change_history(self, interaction: discord.Interaction, archive_id: int):
        """Show change history for a specific archive"""
        await self.show_change_history(interaction, archive_id)

    async def update_history_embed(self, interaction: discord.Interaction, history_records, page, archive_id, view):
        """Update the history embed with paginated records"""
        start_idx = page * 25
        end_idx = min(start_idx + 25, len(history_records))
        page_records = history_records[start_idx:end_idx]

        history_lines = []
        action_emojis = {
            "add": f"{theme.addIcon}",
            "remove": f"{theme.trashIcon}",
            "reschedule": f"{theme.refreshIcon}",
            "clear_all": f"{theme.trashIcon}",
            "time_slot_mode_change": f"{theme.timeIcon}",
            "archive_created": f"{theme.saveIcon}",
            "publish": f"{theme.announceIcon}",
            "discord_link": f"{theme.linkIcon}",
        }

        for timestamp, username, action_type, appointment_type, fid, nickname, old_time, new_time, alliance_name, additional_data in page_records:
            emoji = action_emojis.get(action_type, f"{theme.listIcon}")
            dt = datetime.fromisoformat(timestamp).strftime("%m/%d %H:%M")

            if action_type == "add":
                history_lines.append(f"{emoji} `{dt}` **{username}** added **{nickname}** to {appointment_type} at `{new_time}`")
            elif action_type == "remove":
                history_lines.append(f"{emoji} `{dt}` **{username}** removed **{nickname}** from {appointment_type}")
            elif action_type == "reschedule":
                history_lines.append(f"{emoji} `{dt}` **{username}** moved **{nickname}** from `{old_time}` to `{new_time}` ({appointment_type})")
            elif action_type == "clear_all":
                history_lines.append(f"{emoji} `{dt}` **{username}** cleared {appointment_type} appointments")
            elif action_type == "time_slot_mode_change":
                modes = json.loads(additional_data or "{}")
                old_mode, new_mode = (SLOT_MODE_NAMES.get(modes.get(key), "?") for key in ("old_mode", "new_mode"))
                direction = f"{old_mode} → {new_mode}"
                history_lines.append(f"{emoji} `{dt}` **{username}** changed time slot mode ({direction})")
            elif action_type == "archive_created":
                if additional_data:
                    try:
                        data = json.loads(additional_data)
                        archive_name = data.get("archive_name", "Unknown")
                        history_lines.append(f"{emoji} `{dt}` **{username}** created archive: **{archive_name}**")
                    except Exception:
                        history_lines.append(f"{emoji} `{dt}` **{username}** created an archive")
                else:
                    history_lines.append(f"{emoji} `{dt}` **{username}** created an archive")
            elif action_type == "publish":
                placed = json.loads(additional_data or "{}").get("placed", 0)
                history_lines.append(f"{emoji} `{dt}` **{username}** published {appointment_type} ({count_text(placed, 'player')} placed)")
            elif action_type == "discord_link":
                discord_id = json.loads(additional_data or "{}").get("discord_id")
                history_lines.append(f"{emoji} `{dt}` **{username}** linked **{nickname or fid}** to <@{discord_id}>")
            else:
                history_lines.append(f"{emoji} `{dt}` **{username}** - {action_type}")

        title = f"{theme.listIcon} Change History - Archive #{archive_id}" if archive_id else f"{theme.listIcon} Current Change History"
        description = "\n".join(history_lines) if history_lines else "No changes to display."

        embed = discord.Embed(
            title=title,
            description=description,
            color=theme.emColor1
        )
        embed.set_footer(text=f"Page {page + 1}/{((len(history_records) - 1) // 25) + 1} • Total: {len(history_records)} changes")
        await self.show_in_place(interaction, embed, view)

async def setup(bot):
    await bot.add_cog(MinisterArchive(bot))