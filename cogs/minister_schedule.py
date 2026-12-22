"""
Minister rotation logic. Handles scheduling, swaps, and automatic role assignments.
"""
import discord
from discord import app_commands
from discord.ext import commands
import asyncio
import sqlite3
import logging
from datetime import datetime
from .pimp_my_bot import count_text, require_global_admin, theme
from . import minister_reminders, ui_v2
from .minister_signup import (
    DAY_CHANNEL_CONTEXTS, DAYS, alliance_name, apply_new_setup_defaults, book_slot, booking_text, ensure_signup_schema,
    free_day, free_slot, get_reference, list_booked_line, list_style, member_alliance, normalise_tag, player_name,
    player_tag, remove_reference, scope_minister_tables, set_reference, upsert_player,
)
from .permission_handler import PermissionManager

logger = logging.getLogger('bot')

WAITING_FOR_SERVER = (
    "Minister schedule waits for a server: none is saved as the minister server and the bot "
    "is in {count} servers. The first server to open Minister Scheduling keeps it."
)

DAY_CHANNEL_TYPES = [discord.ChannelType.text]
LOG_CHANNEL_TYPES = [
    discord.ChannelType.text,
    discord.ChannelType.private,
    discord.ChannelType.news,
    discord.ChannelType.forum,
    discord.ChannelType.news_thread,
    discord.ChannelType.public_thread,
    discord.ChannelType.private_thread,
    discord.ChannelType.stage_voice,
]

def time_slots(slot_mode: int) -> list[str]:
    if slot_mode == 0:
        return [f"{hour:02}:{minute:02}" for hour in range(24) for minute in (0, 30)]
    # Offset mode: the first and last slots are 15 minutes, around daily reset
    return ["00:00"] + [f"{hour:02}:{minute:02}" for hour in range(24) for minute in (15, 45)]


def day_slots(conn: sqlite3.Connection, guild_id: int) -> list[str]:
    return time_slots(get_reference(conn, guild_id, "slot_mode") or 0)


LEADER_SOURCE = "leader"
LOG_CHANNEL = "minister log channel"
PART_LIMIT = 3700  # a message holds 4000 characters
TAG_REFUSED = "Please enter the alliance tag as shown in the game: exactly 3 letters or digits."


def booking_tag(conn: sqlite3.Connection, fid: int, typed: str | None) -> str | None:
    if typed and typed.strip():
        tag = normalise_tag(typed)
        if tag is None:
            raise ValueError(TAG_REFUSED)
        return tag
    return player_tag(conn, fid)



async def send_text(interaction: discord.Interaction, text: str):
    await send_page(interaction, ui_v2.page(ui_v2.text(text)))


async def send_page(interaction: discord.Interaction, layout: ui_v2.MenuLayout):
    """The answer to a slash command that was deferred. The names in it don't ping anyone."""
    await interaction.followup.send(view=layout, allowed_mentions=ui_v2.NO_PINGS)


def clear_page(conn: sqlite3.Connection, interaction: discord.Interaction, day: str, on_confirm,
               on_back) -> ui_v2.ConfirmPage:
    booked = conn.execute("SELECT COUNT(*) FROM appointments WHERE guild_id = ? AND appointment_type = ?",
                          (interaction.guild.id, day)).fetchone()[0]
    return ui_v2.ConfirmPage(f"Clear {day}?", f"This removes {count_text(booked, 'booking')}. The minister log "
                             "keeps a copy of the schedule.", "Clear", on_confirm, on_back, user_id=interaction.user.id)


class MinisterSchedule(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.users_conn = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.users_cursor = self.users_conn.cursor()
        self.settings_conn = sqlite3.connect('db/settings.sqlite', timeout=30.0, check_same_thread=False)
        self.settings_cursor = self.settings_conn.cursor()
        self.alliance_conn = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.svs_conn = sqlite3.connect("db/svs.sqlite", timeout=30.0, check_same_thread=False)
        self.svs_cursor = self.svs_conn.cursor()

        # Enable WAL mode for better concurrent access
        self.users_conn.execute("PRAGMA journal_mode=WAL")
        self.users_conn.execute("PRAGMA synchronous=NORMAL")
        self.settings_conn.execute("PRAGMA journal_mode=WAL")
        self.settings_conn.execute("PRAGMA synchronous=NORMAL")
        self.alliance_conn.execute("PRAGMA journal_mode=WAL")
        self.alliance_conn.execute("PRAGMA synchronous=NORMAL")
        self.svs_conn.execute("PRAGMA journal_mode=WAL")
        self.svs_conn.execute("PRAGMA synchronous=NORMAL")

        self.scope_waits_for_guilds = not scope_minister_tables(self.svs_conn)
        if not self.scope_waits_for_guilds:
            self.open_minister_tables()

    def open_minister_tables(self):
        ensure_signup_schema(self.svs_conn)
        minister_reminders.ensure_schema(self.svs_conn)
        self.svs_conn.commit()

    async def cog_load(self):
        minister_reminders.start(self.bot)
        if self.scope_waits_for_guilds:
            self.scope_task = asyncio.create_task(self.scope_onto_only_guild())

    async def scope_onto_only_guild(self):
        await self.bot.wait_until_ready()
        guilds = self.bot.guilds
        if len(guilds) == 1:
            self.scope_onto(guilds[0].id)
        else:
            logger.warning(WAITING_FOR_SERVER.format(count=len(guilds)))

    def scope_onto(self, guild_id: int):
        # Only a schedule with no saved minister server waits for one
        if self.scope_waits_for_guilds and scope_minister_tables(self.svs_conn, guild_id):
            self.scope_waits_for_guilds = False
            self.open_minister_tables()
            logger.info(f"Minister schedule moved onto server {guild_id}")

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        minister_reminders.stop()
        try:
            self.users_conn.close()
            self.settings_conn.close()
            self.alliance_conn.close()
            self.svs_conn.close()
        except Exception:
            pass

    def post(self):
        return self.bot.get_cog("MinisterPost")

    async def is_admin(self, user_id: int) -> bool:
        is_admin, _ = PermissionManager.is_admin(user_id)
        return is_admin

    async def log_change(self, guild_id: int, action_type: str, user, appointment_type: str = None, fid: int = None,
                        nickname: str = None, old_time: str = None, new_time: str = None,
                        alliance_name: str = None, additional_data: str = None, archive_id: int = None):
        """
        Log a change to the minister change history table.

        Args:
            action_type: Type of action (add, remove, reschedule, clear_all, time_slot_mode_change, archive_created)
            user: Discord user object who made the change
            appointment_type: Type of appointment (Construction Day, Research Day, etc.)
            fid: User FID
            nickname: User nickname
            old_time: Previous time slot (for reschedule)
            new_time: New time slot (for add/reschedule)
            alliance_name: Alliance name
            additional_data: JSON string with extra context
            archive_id: Archive ID if this change is associated with an archive
        """
        try:
            timestamp = datetime.now().isoformat()
            discord_user_id = user.id
            discord_username = user.display_name

            self.svs_cursor.execute("""
                INSERT INTO minister_change_history
                (guild_id, archive_id, timestamp, discord_user_id, discord_username, action_type,
                 appointment_type, fid, nickname, old_time, new_time, alliance_name, additional_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (guild_id, archive_id, timestamp, discord_user_id, discord_username, action_type,
                  appointment_type, fid, nickname, old_time, new_time, alliance_name, additional_data))

            self.svs_conn.commit()
        except Exception as e:
            logger.error(f"Error logging change: {e}")
            print(f"Error logging change: {e}")

    # Autocomplete handler for appointment type
    async def appointment_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            choices = [discord.app_commands.Choice(name=day, value=day) for day in DAYS]
            if current:
                filtered_choices = [choice for choice in choices if current.lower() in choice.name.lower()]
            else:
                filtered_choices = choices

            return filtered_choices
        except Exception as e:
            logger.error(f"Error in appointment type autocomplete: {e}")
            print(f"Error in appointment type autocomplete: {e}")
            return []

    # Autocomplete handler for names
    async def fid_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            # Fetch selected appointment type from interaction
            appointment_type = next(
                (option["value"] for option in interaction.data.get("options", []) if option["name"] == "appointment_type"),
                None
            )

            if not appointment_type:
                return []  # If no appointment type is selected, return an empty list

            # Fetch all registered users
            self.users_cursor.execute("SELECT fid, nickname FROM users")
            users = self.users_cursor.fetchall()

            if interaction.guild is None:
                return []
            guild_id = interaction.guild.id

            # Fetch users already booked for the selected appointment type
            self.svs_cursor.execute(
                "SELECT fid FROM appointments WHERE guild_id = ? AND appointment_type=?",
                (guild_id, appointment_type),
            )
            booked_fids = {row[0] for row in self.svs_cursor.fetchall()}  # Convert to a set for quick lookup

            # Filter out booked users
            available_choices = [
                discord.app_commands.Choice(name=f"{nickname} ({fid})", value=str(fid))
                for fid, nickname in users if fid not in booked_fids
            ]

            # Apply search filtering if the user is typing
            if current:
                filtered_choices = [choice for choice in available_choices if current.lower() in choice.name.lower()][:25]
            else:
                filtered_choices = available_choices[:25]

            return filtered_choices
        except Exception as e:
            logger.error(f"Autocomplete for fid failed: {e}")
            print(f"Autocomplete for fid failed: {e}")
            return []

    # Autocomplete handler for registered names
    async def registered_fid_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            # Fetch selected appointment type from interaction
            appointment_type = next(
                (option["value"] for option in interaction.data.get("options", []) if option["name"] == "appointment_type"),
                None
            )

            if not appointment_type:
                return []

            if interaction.guild is None:
                return []
            guild_id = interaction.guild.id

            # Fetch users already booked for the selected appointment type
            self.svs_cursor.execute(
                "SELECT fid FROM appointments WHERE guild_id = ? AND appointment_type = ?",
                (guild_id, appointment_type),
            )
            fids = [row[0] for row in self.svs_cursor.fetchall()]
            if not fids:
                return []

            choices = [
                discord.app_commands.Choice(name=f"{self.booked_name(fid)} ({fid})", value=str(fid))
                for fid in fids
            ]

            # Apply search filtering if the user is typing
            if current:
                filtered_choices = [choice for choice in choices if current.lower() in choice.name.lower()][:25]
            else:
                filtered_choices = choices[:25]

            return filtered_choices
        except Exception as e:
            logger.error(f"Autocomplete for registered fid failed: {e}")
            print(f"Autocomplete for registered fid failed: {e}")
            return []

    # Autocomplete handler for time
    async def time_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            appointment_type = next(
                (option["value"] for option in interaction.data.get("options", []) if option["name"] == "appointment_type"),
                None
            )

            if not appointment_type:
                return []

            if interaction.guild is None:
                return []
            guild_id = interaction.guild.id

            # Get booked times
            self.svs_cursor.execute(
                "SELECT time FROM appointments WHERE guild_id = ? AND appointment_type=?",
                (guild_id, appointment_type),
            )
            booked_times = {row[0] for row in self.svs_cursor.fetchall()}

            slots = day_slots(self.svs_conn, guild_id)
            available_times = [time_slot for time_slot in slots if time_slot not in booked_times]

            # Ensure user input is properly formatted (normalize input)
            if current:
                # Normalize single-digit hours (e.g., "1:00" -> "01:00")
                parts = current.split(":")
                if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
                    formatted_input = f"{int(parts[0]):02}:{int(parts[1]):02}"
                else:
                    return []  # Invalid format

                # Ensure input is valid for current slot mode
                valid_times = set(slots)
                if formatted_input not in valid_times:
                    return []

                # Filter choices based on input
                filtered_choices = [
                    discord.app_commands.Choice(name=time, value=time)
                    for time in available_times if formatted_input in time
                ][:25]
            else:
                filtered_choices = [
                    discord.app_commands.Choice(name=time, value=time)
                    for time in available_times
                ][:25]

            return filtered_choices
        except Exception as e:
            logger.error(f"Error in time autocomplete: {e}")
            print(f"Error in time autocomplete: {e}")
            return []

    # Autocomplete handler for choices of what to show
    async def choice_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            choices = [
                discord.app_commands.Choice(name="Show full minister list", value="all"),
                discord.app_commands.Choice(name="Show available slots only", value="available only")
            ]

            if current:
                filtered_choices = [choice for choice in choices if current.lower() in choice.name.lower()]
            else:
                filtered_choices = choices

            return filtered_choices
        except Exception as e:
            logger.error(f"Error in all_or_available autocomplete: {e}")
            print(f"Error in all_or_available autocomplete: {e}")
            return []

    def booked_times(self, guild_id: int, appointment_type: str) -> dict[str, tuple]:
        rows = self.svs_conn.execute(
            """SELECT time, fid, alliance, alliance_tag FROM appointments
               WHERE guild_id = ? AND appointment_type = ?""",
            (guild_id, appointment_type),
        )
        return {time: (fid, alliance, tag) for time, fid, alliance, tag in rows}

    # handler for looping through all times, reading current nicknames from the database
    def generate_time_list(self, guild_id: int, booked_times):
        """
        Generates a list of time slots with their booking details.
        """
        time_list = []
        booked_fids = {}
        style = list_style(self.svs_conn, guild_id)

        for time_slot in day_slots(self.svs_conn, guild_id):
            booked_fid, booked_alliance, booked_tag = booked_times.get(time_slot, ("", "", None))
            if booked_fid:
                booked_nickname = player_name(self.svs_conn, self.users_conn, booked_fid) or f"ID: {booked_fid}"
                label = booking_text(self.svs_conn, self.alliance_conn, booked_fid, booked_alliance, booked_tag)
                time_list.append(list_booked_line(time_slot, label, booked_nickname, booked_fid, style))
            else:
                time_list.append(f"`{time_slot}` - ")
            booked_fids[time_slot] = booked_fid

        return time_list, booked_fids

    def book_for_leader(self, guild_id: int, fid: int, appointment_type: str, time: str, alliance_id,
                        tag: str | None) -> None:
        book_slot(self.svs_conn, guild_id, fid, appointment_type, time, tag, alliance_id, LEADER_SOURCE)
        upsert_player(self.svs_conn, fid, alliance_tag=tag, added_by_leader=True)

    def booked_name(self, fid: int) -> str:
        return player_name(self.svs_conn, self.users_conn, fid) or "Unknown"

    # handler for looping through available times
    def generate_available_time_list(self, guild_id: int, booked_times):
        """
        Generates a list of only available (non-booked) time slots.
        """
        time_list = []

        for time_slot in day_slots(self.svs_conn, guild_id):
            if time_slot not in booked_times:  # Only add unbooked slots
                time_list.append(f"`{time_slot}` - ")

        return time_list

    def split_message_content(self, header: str, time_list: list, max_length: int = 1900) -> list:
        """
        Splits message content into chunks that fit within Discord's character limit.
        Returns a list of message strings.
        """
        if not time_list:
            return [header]

        messages = []
        current_lines = []
        current_length = len(header) + 1  # for newline after header

        for line in time_list:
            line_length = len(line) + 1
            if current_length + line_length > max_length:
                # Save current chunk
                if current_lines:
                    messages.append(header + "\n" + "\n".join(current_lines))
                else:
                    messages.append(header)
                current_lines = [line]
                current_length = len(header) + 1 + line_length
            else:
                current_lines.append(line)
                current_length += line_length

        # Add remaining lines
        if current_lines:
            messages.append(header + "\n" + "\n".join(current_lines))
        elif not messages:
            messages.append(header)

        return messages

    async def save_channel(self, guild: discord.Guild, context: str, channel_id: int | None):
        """Moves a day's post or the log to another channel, or removes it. Bookings always stay."""
        day = context.removesuffix(" channel") if context in DAY_CHANNEL_CONTEXTS else None
        old_channel_id = get_reference(self.svs_conn, guild.id, context)
        if day and old_channel_id and old_channel_id != channel_id:
            await self.delete_day_post(guild, day, old_channel_id)
        if channel_id is None:
            remove_reference(self.svs_conn, guild.id, context)
            self.svs_conn.commit()
            return
        set_reference(self.svs_conn, guild.id, context, channel_id)
        if day:
            apply_new_setup_defaults(self.svs_conn, guild.id)
            if self.post():
                await self.post().refresh_days(guild.id, [day])

    async def delete_day_post(self, guild: discord.Guild, day: str, channel_id: int):
        message_id, channel = get_reference(self.svs_conn, guild.id, day), guild.get_channel(channel_id)
        if message_id and channel:
            try:
                await channel.get_partial_message(message_id).delete()
            except discord.HTTPException as e:
                logger.info(f"Minister schedule: the old {day} post could not be deleted: {e}")
        remove_reference(self.svs_conn, guild.id, day)
        self.svs_conn.commit()

    async def has_channels(self, interaction: discord.Interaction, *contexts: str) -> bool:
        """Opens Channel Setup when one of these channels isn't picked yet or was deleted."""
        missing = [context for context in contexts if interaction.guild.get_channel(
            get_reference(self.svs_conn, interaction.guild.id, context) or 0) is None]
        if missing:
            names = " and a ".join(context.replace("minister log", "log") for context in missing)
            await self.bot.get_cog("MinisterMenu").show_channel_setup_menu(interaction, f"Pick a {names} first.")
        return not missing

    async def log_and_clear_day(self, guild_id: int, appointment_type: str) -> int:
        booked = self.booked_times(guild_id, appointment_type)
        time_list, _ = self.generate_time_list(guild_id, booked)
        header = f"**Previous {appointment_type} schedule** (before clearing):"
        post = self.post()
        if post is not None:
            for index, chunk in enumerate(self.split_message_content(header, time_list, max_length=PART_LIMIT)):
                title = f"Cleared {appointment_type}" if index == 0 else f"Cleared {appointment_type} (continued)"
                await post.send_log(guild_id, title, chunk, color="emColor4")
        free_day(self.svs_conn, guild_id, appointment_type)
        return len(booked)

    @discord.app_commands.command(name='minister_add', description='Book an appointment slot for a user.')
    @app_commands.rename(fid='id')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete, fid=fid_autocomplete, time=time_autocomplete)
    @app_commands.describe(tag="Alliance tag, 3 letters or digits. Leave empty to keep the player's last tag")
    async def minister_add(self, interaction: discord.Interaction, appointment_type: str, fid: str, time: str,
                           tag: str | None = None):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        if not await self.is_admin(interaction.user.id):
            await interaction.response.send_message("You do not have permission to use this command.", ephemeral=True)
            return

        await interaction.response.defer(ephemeral=True)
        guild_id = interaction.guild.id

        try:
            if not await self.has_channels(interaction, f"{appointment_type} channel", LOG_CHANNEL):
                return

            slot_mode = get_reference(self.svs_conn, guild_id, "slot_mode") or 0

            # Normalize time input to always be HH:MM format
            try:
                hours, minutes = map(int, time.split(":"))
                normalized_time = f"{hours:02}:{minutes:02}"
            except ValueError:
                await send_text(interaction, "Invalid time format. Please use HH:MM (e.g., 08:00, 14:30).")
                return

            # Validate time based on slot mode
            if slot_mode == 0:
                # Standard mode: only 0 and 30 minutes
                if minutes not in {0, 30}:
                    await send_text(interaction, "Invalid time. In Standard mode, appointments can only be booked at :00 or :30 (e.g., 08:00, 08:30).")
                    return
            else:
                # Offset mode: 0, 15, and 45 minutes
                if minutes not in {0, 15, 45}:
                    await send_text(interaction, "Invalid time. In Offset mode, appointments can only be booked at :00, :15, or :45 (e.g., 08:00, 08:15, 08:45).")
                    return

            # Validate time is in valid slot list for current mode
            valid_slots = time_slots(slot_mode)
            if normalized_time not in valid_slots:
                await send_text(interaction, f"Invalid time slot `{normalized_time}` for current slot mode.")
                return

            # Retrieve alliance_id based on fid
            self.users_cursor.execute("SELECT alliance, nickname FROM users WHERE fid=?", (fid,))
            user_data = self.users_cursor.fetchone()

            if not user_data:
                await send_text(interaction, f"This ID {fid} is not registered.")
                return

            alliance_id, nickname = user_data

            booked_alliance = alliance_name(self.alliance_conn, alliance_id)
            if not booked_alliance:
                await send_text(interaction, "Alliance not found for this user.")
                return

            try:
                booked_tag = booking_tag(self.svs_conn, int(fid), tag)
            except ValueError as error:
                await send_text(interaction, str(error))
                return

            # Check if the user is already booked for the same appointment type
            self.svs_cursor.execute(
                "SELECT time FROM appointments WHERE guild_id=? AND fid=? AND appointment_type=?",
                (guild_id, fid, appointment_type),
            )
            existing_booking = self.svs_cursor.fetchone()
            if existing_booking:
                await send_text(interaction, f"{nickname} already has an appointment for {appointment_type} at {existing_booking[0]}.")
                return

            # Check if the time is already booked for this appointment type
            self.svs_cursor.execute(
                "SELECT fid FROM appointments WHERE guild_id=? AND appointment_type=? AND time=?",
                (guild_id, appointment_type, normalized_time),
            )
            conflicting_booking = self.svs_cursor.fetchone()
            if conflicting_booking:
                booked_fid = conflicting_booking[0]
                self.users_cursor.execute("SELECT nickname FROM users WHERE fid=?", (booked_fid,))
                booked_user = self.users_cursor.fetchone()
                booked_nickname = booked_user[0] if booked_user else "Unknown"
                await send_text(interaction, f"The time {normalized_time} for {appointment_type} is already taken by {booked_nickname}.")
                return

            self.book_for_leader(guild_id, int(fid), appointment_type, normalized_time, alliance_id, booked_tag)
            post = self.post()
            if post is not None:
                await post.record_change(guild_id, interaction.user, appointment_type, int(fid), alliance_id, None,
                                         normalized_time, alliance_tag=booked_tag, refresh=False)
            await send_text(interaction, f"{theme.verifiedIcon} Added {nickname} to {appointment_type} at {normalized_time}.")
            if post is not None:
                await post.refresh_days(guild_id, [appointment_type])

        except Exception as e:
            logger.error(f"minister_add unexpected error: {e}")
            print(f"An unexpected error occurred: {e}")
            await send_text(interaction, f"An unexpected error occurred while processing the request: {e}")

    @discord.app_commands.command(name='minister_remove', description='Cancel an appointment slot for a user.')
    @app_commands.rename(fid='id')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete, fid=registered_fid_autocomplete)
    async def minister_remove(self, interaction: discord.Interaction, appointment_type: str, fid: str):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        if not await self.is_admin(interaction.user.id):
            await interaction.response.send_message("You do not have permission to use this command.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        guild_id = interaction.guild.id

        try:
            if not await self.has_channels(interaction, f"{appointment_type} channel", LOG_CHANNEL):
                return

            booking = self.svs_conn.execute(
                "SELECT time, alliance_tag FROM appointments WHERE guild_id=? AND fid=? AND appointment_type=?",
                (guild_id, fid, appointment_type),
            ).fetchone()
            nickname = self.booked_name(fid)
            if not booking:
                await send_text(interaction, f"{nickname} is not on the minister list for {appointment_type}.")
                return
            old_time, booked_tag = booking
            free_slot(self.svs_conn, guild_id, int(fid), appointment_type)
            post = self.post()
            if post is not None:
                await post.record_change(guild_id, interaction.user, appointment_type, int(fid),
                                         member_alliance(self.users_conn, int(fid)), old_time, None,
                                         alliance_tag=booked_tag, refresh=False)
            await send_text(interaction, f"{theme.verifiedIcon} Removed {nickname} from {appointment_type}.")
            if post is not None:
                await post.refresh_days(guild_id, [appointment_type])

        except Exception as e:
            logger.error(f"minister_remove error: {e}")
            print(f"An error occurred: {e}")
            await send_text(interaction, f"An error occurred while canceling the slot: {e}")

    @discord.app_commands.command(name='minister_clear_all', description='Cancel all appointments for a selected appointment type.')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete)
    async def minister_clear_all(self, interaction: discord.Interaction, appointment_type: str):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        if not await self.is_admin(interaction.user.id):
            await interaction.response.send_message("You do not have permission to use this command.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        if not await self.has_channels(interaction, LOG_CHANNEL):
            return

        async def clear(inter: discord.Interaction):
            await inter.response.defer()
            cleared = await self.clear_day(inter.guild.id, appointment_type, inter.user)
            await ui_v2.page(ui_v2.text(
                f"{theme.verifiedIcon} Removed {count_text(cleared, 'booking')} from {appointment_type}.")).display(inter)

        async def keep(inter: discord.Interaction):
            await ui_v2.page(ui_v2.text(f"Nothing was removed from {appointment_type}.")).display(inter)
        await send_page(interaction, clear_page(self.svs_conn, interaction, appointment_type, clear, keep))

    async def clear_day(self, guild_id: int, appointment_type: str, user) -> int:
        """Removes every booking of a day. The log keeps the old schedule."""
        cleared = await self.log_and_clear_day(guild_id, appointment_type)
        await self.log_change(guild_id, "clear_all", user, appointment_type=appointment_type)
        post = self.post()
        if post is not None:
            await post.send_log(guild_id, f"{appointment_type} cleared", f"{count_text(cleared, 'booking')} removed.",
                                user, "Cleared by", "emColor2")
            await post.refresh_days(guild_id, [appointment_type])
        return cleared

    @discord.app_commands.command(name='minister_list', description='View the schedule for an appointment type.')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete, all_or_available=choice_autocomplete)
    @app_commands.describe(
        appointment_type="The type of minister appointment to view.",
        all_or_available="Show full schedule or only available slots.",
    )
    async def minister_list(self, interaction: discord.Interaction, appointment_type: str, all_or_available: str):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        try:
            await interaction.response.defer()
            guild_id = interaction.guild.id

            # Fetch the booked times for the specific appointment type
            booked_times = self.booked_times(guild_id, appointment_type)

            if all_or_available == "all":
                time_list, _ = self.generate_time_list(guild_id, booked_times)

                for index, chunk in enumerate(self.split_message_content("", time_list, max_length=PART_LIMIT)):
                    title = f"Schedule for {appointment_type}" + (" (continued)" if index else "")
                    await send_page(interaction, ui_v2.post(title, chunk.removeprefix("\n")))

            elif all_or_available == "available only":
                available_slots = self.generate_available_time_list(guild_id, booked_times)
                if available_slots:
                    await send_page(interaction, ui_v2.post(f"Free slots on {appointment_type}", "\n".join(available_slots)))
                else:
                    await send_text(interaction, f"All appointment slots are filled for {appointment_type}")

        except Exception as e:
            logger.error(f"minister_list error: {e}")
            print(f"An error occurred: {e}")
            await send_text(interaction, f"An error occurred while fetching the schedule: {e}")

    @discord.app_commands.command(name='minister_archive_save', description='Save current minister schedule to an archive (Global Admin only)')
    @app_commands.describe(name="Optional name for the archive (defaults to current date)")
    async def minister_archive_save(self, interaction: discord.Interaction, name: str = None):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        if not await require_global_admin(interaction, "Only Global Admins can save archives."):
            return
        archive_cog = self.bot.get_cog("MinisterArchive")
        await interaction.response.defer(ephemeral=True)
        await archive_cog.save_current_schedule(interaction, name or archive_cog.default_archive_name(interaction.guild.id))

    @discord.app_commands.command(name='minister_archive_list', description='View all saved minister archives (Global Admin only)')
    async def minister_archive_list(self, interaction: discord.Interaction):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        await self.bot.get_cog("MinisterArchive").show_archive_menu(interaction)

    async def archive_id_autocomplete(self, interaction: discord.Interaction, current: str):
        """Autocomplete for archive IDs"""
        try:
            if interaction.guild is None:
                return []
            # Get all archives
            self.svs_cursor.execute("""
                SELECT archive_id, archive_name, created_at
                FROM minister_archives
                WHERE guild_id = ?
                ORDER BY created_at DESC
                LIMIT 25
            """, (interaction.guild.id,))
            archives = self.svs_cursor.fetchall()

            choices = []
            for archive_id, archive_name, created_at in archives:
                created_date = datetime.fromisoformat(created_at).strftime("%Y-%m-%d")
                label = f"{archive_name} ({created_date})"

                if current and current.lower() not in label.lower():
                    continue

                choices.append(discord.app_commands.Choice(name=label[:100], value=archive_id))

            return choices[:25]
        except Exception as e:
            logger.error(f"Error in archive autocomplete: {e}")
            print(f"Error in archive autocomplete: {e}")
            return []

    @discord.app_commands.command(name='minister_archive_history', description='View change history for minister appointments (Global Admin only)')
    @app_commands.describe(
        archive_id="Optional: Select an archive to view its change history (leave empty for current changes)",
        appointment_type="Optional: Filter by appointment type (Construction/Research/Training Day)",
        discord_user="Optional: Filter by specific Discord user who made changes"
    )
    @app_commands.autocomplete(archive_id=archive_id_autocomplete, appointment_type=appointment_autocomplete)
    async def minister_archive_history(
        self,
        interaction: discord.Interaction,
        archive_id: int = None,
        appointment_type: str = None,
        discord_user: discord.User = None
    ):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        if not await require_global_admin(interaction, "Only Global Admins can view the change history."):
            return
        await interaction.response.defer(ephemeral=True)
        await self.bot.get_cog("MinisterArchive").show_change_history(
            interaction, archive_id, appointment_type, discord_user.id if discord_user else None)


async def setup(bot):
    await bot.add_cog(MinisterSchedule(bot))
