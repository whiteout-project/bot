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
from .pimp_my_bot import theme, menu_timeout
from . import minister_reminders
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


class ChannelSelectView(discord.ui.View):
    def __init__(self, bot, context: str):
        super().__init__(timeout=menu_timeout())
        self.add_item(ChannelSelect(bot, context))

class ChannelSelect(discord.ui.ChannelSelect):
    def __init__(self, bot, context: str):
        self.bot = bot
        self.context = context

        super().__init__(
            placeholder="Select a channel...",
            channel_types=DAY_CHANNEL_TYPES if context in DAY_CHANNEL_CONTEXTS else LOG_CHANNEL_TYPES,
            min_values=1,
            max_values=1
        )

    async def callback(self, interaction: discord.Interaction):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        selected_channel = self.values[0]
        channel_id = selected_channel.id
        guild = interaction.guild
        guild_id = guild.id

        svs_conn = sqlite3.connect("db/svs.sqlite")
        try:
            if self.context in DAY_CHANNEL_CONTEXTS:
                # Get the activity name from the context (e.g., "Construction Day channel" -> "Construction Day")
                activity_name = self.context.replace(" channel", "")
                # Get the old channel ID if it exists
                old_channel_id = get_reference(svs_conn, guild_id, self.context)
                
                if old_channel_id is not None:
                    # Get the message ID for this activity
                    message_id = get_reference(svs_conn, guild_id, activity_name)
                    
                    if message_id is not None and old_channel_id != channel_id:
                        # Delete the old message if channel has changed
                        old_channel = guild.get_channel(old_channel_id)
                        if old_channel:
                            try:
                                old_message = await old_channel.fetch_message(message_id)
                                await old_message.delete()
                            except Exception:
                                pass  # Message might already be deleted
                        
                        # Remove the message reference so it will be recreated in the new channel
                        remove_reference(svs_conn, guild_id, activity_name)

            set_reference(svs_conn, guild_id, self.context, channel_id)
            if self.context in DAY_CHANNEL_CONTEXTS:
                apply_new_setup_defaults(svs_conn, guild_id)

            # Check if this is being called from the minister menu system
            minister_menu_cog = self.bot.get_cog("MinisterMenu")
            if minister_menu_cog and self.context.endswith("channel"):
                # Return to channel configuration menu with confirmation
                embed = discord.Embed(
                    title=f"{theme.editListIcon} Channel Setup",
                    description=(
                        f"{theme.verifiedIcon} **{self.context}** set to <#{channel_id}>\n\n"
                        f"Configure channels for minister scheduling:\n\n"
                        f"**Channel Types**\n"
                        f"{theme.upperDivider}\n"
                        f"{theme.settingsIcon} **Construction Channel** - Shows available Construction Day slots\n"
                        f"{theme.searchIcon} **Research Channel** - Shows available Research Day slots\n"
                        f"{theme.allianceIcon} **Training Channel** - Shows available Training Day slots\n"
                        f"{theme.documentIcon} **Log Channel** - Receives add/remove notifications\n"
                        f"{theme.lowerDivider}\n\n"
                        f"Select a channel type to configure:"
                    ),
                    color=theme.emColor3
                )

                # Get the ChannelConfigurationView from minister_menu
                import sys
                minister_menu_module = minister_menu_cog.__class__.__module__
                ChannelConfigurationView = getattr(sys.modules[minister_menu_module], 'ChannelConfigurationView')
                
                view = ChannelConfigurationView(self.bot, minister_menu_cog)
                
                await interaction.response.edit_message(
                    content=None,
                    embed=embed,
                    view=view
                )
            else:
                # Fallback for other contexts
                await interaction.response.edit_message(
                    content=f"{theme.verifiedIcon} `{self.context}` set to <#{channel_id}>.\n\nChannel configured successfully!",
                    view=None
                )
            await self.after_channel_saved(interaction)

        except Exception as e:
            try:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Failed to update:\n```{e}```",
                    ephemeral=True
                )
            except discord.InteractionResponded:
                await interaction.followup.send(
                    f"{theme.deniedIcon} Failed to update:\n```{e}```",
                    ephemeral=True
                )
        finally:
            svs_conn.close()

    async def after_channel_saved(self, interaction: discord.Interaction):
        post = self.bot.get_cog("MinisterPost")
        if self.context in DAY_CHANNEL_CONTEXTS and post and interaction.guild:
            await post.refresh_days(interaction.guild.id, [self.context.removesuffix(" channel")])

LEADER_SOURCE = "leader"
TAG_REFUSED = "Please enter the alliance tag as shown in the game: exactly 3 letters or digits."


def booking_tag(conn: sqlite3.Connection, fid: int, typed: str | None) -> str | None:
    if typed and typed.strip():
        tag = normalise_tag(typed)
        if tag is None:
            raise ValueError(TAG_REFUSED)
        return tag
    return player_tag(conn, fid)



async def send_text(interaction: discord.Interaction, text: str, **kwargs):
    await interaction.followup.send(embed=discord.Embed(description=text, color=theme.emColor1), **kwargs)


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

    # handler to get minister channel
    async def get_channel_id(self, context: str, guild_id: int):
        return get_reference(self.svs_conn, guild_id, context)

    async def log_and_clear_day(self, guild_id: int, appointment_type: str) -> int:
        booked = self.booked_times(guild_id, appointment_type)
        time_list, _ = self.generate_time_list(guild_id, booked)
        header = f"**Previous {appointment_type} schedule** (before clearing):"
        post = self.post()
        if post is not None:
            # Embed descriptions hold 4096 characters, so a long schedule goes out in parts
            for index, chunk in enumerate(self.split_message_content(header, time_list, max_length=4000)):
                title = f"Cleared {appointment_type}" if index == 0 else f"Cleared {appointment_type} (continued)"
                await post.post_log(guild_id, discord.Embed(title=title, description=chunk, color=discord.Color.orange()))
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
        guild = interaction.guild
        guild_id = guild.id

        try:
            # Check minister and log channels
            channel_context = f"{appointment_type} channel"
            log_context = "minister log channel"

            channel_id = await self.get_channel_id(channel_context, guild_id)
            log_channel_id = await self.get_channel_id(log_context, guild_id)

            channel = guild.get_channel(channel_id) if channel_id else None
            log_channel = guild.get_channel(log_channel_id) if log_channel_id else None

            if not channel:
                try:
                    await send_text(interaction,
                        f"Please select a channel to use for `{appointment_type}` notifications:",
                        view=ChannelSelectView(self.bot, channel_context)
                    )
                    return
                except Exception as e:
                    logger.error(f"Failed to select channel: {e}")
                    print(f"Failed to select channel: {e}")
                    await send_text(interaction, f"Could not select the channel: {e}")
                    return

            if not log_channel:
                try:
                    await send_text(interaction,
                        f"Please select a log channel to use:",
                        view=ChannelSelectView(self.bot, log_context)
                    )
                    return
                except Exception as e:
                    logger.error(f"Failed to select channel: {e}")
                    print(f"Failed to select channel: {e}")
                    await send_text(interaction, f"Could not select the channel: {e}")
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
        guild = interaction.guild
        guild_id = guild.id

        try:
            # Check minister and log channels
            channel_context = f"{appointment_type} channel"
            log_context = "minister log channel"

            channel_id = await self.get_channel_id(channel_context, guild_id)
            log_channel_id = await self.get_channel_id(log_context, guild_id)

            channel = guild.get_channel(channel_id) if channel_id else None
            log_channel = guild.get_channel(log_channel_id) if log_channel_id else None

            if not channel:
                try:
                    await send_text(interaction,
                        f"Please select a channel to use for `{appointment_type}` notifications:",
                        view=ChannelSelectView(self.bot, channel_context)
                    )
                    return
                except Exception as e:
                    logger.error(f"Failed to select channel: {e}")
                    print(f"Failed to select channel: {e}")
                    await send_text(interaction, f"Could not select the channel: {e}")
                    return

            if not log_channel:
                try:
                    await send_text(interaction,
                        f"Please select a log channel to use:",
                        view=ChannelSelectView(self.bot, log_context)
                    )
                    return
                except Exception as e:
                    logger.error(f"Failed to select channel: {e}")
                    print(f"Failed to select channel: {e}")
                    await send_text(interaction, f"Could not select the channel: {e}")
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
        await interaction.response.defer()
        guild = interaction.guild
        guild_id = guild.id

        # Check minister log channels
        log_context = "minister log channel"
        log_channel_id = await self.get_channel_id(log_context, guild_id)
        log_channel = guild.get_channel(log_channel_id) if log_channel_id else None

        if not log_channel:
            await send_text(interaction,
                f"[Warning] Could not find a log channel. Log channel is needed before clearing the appointment \n\nRun `/settings` → Minister Scheduling → Channel Setup and choose a log channel")
            return

        try:
            # Send a confirmation prompt
            embed = discord.Embed(
                title=f"{theme.warnIcon} Confirm clearing {appointment_type} list.",
                description=f"Are you sure you want to remove all minister appointment slots for: {appointment_type}?\n"
                            f"**{theme.warnIcon} This action cannot be undone and all names will be removed {theme.warnIcon}**.\n"
                            f"You have 10 seconds to reply with 'Yes' to confirm or 'No' to cancel.",
                color=discord.Color.orange()
            )
            confirmation_message = await interaction.followup.send(embed=embed)

            # Wait for user confirmation
            def check(message):
                return message.author == interaction.user and message.channel == interaction.channel

            try:
                response = await self.bot.wait_for('message', check=check, timeout=10.0)

                if response.content.lower() == "yes":
                    await self.log_and_clear_day(guild_id, appointment_type)
                    post = self.post()
                    if not (post and await post.refresh_days(guild_id, [appointment_type])):
                        await confirmation_message.reply(f"[Warning] Could not find message or channel for {appointment_type}, skipping message update.\n\nNext time you run the `/minister_add` command that channel will be used")

                    # Log the change
                    await self.log_change(
                        guild_id,
                        action_type="clear_all",
                        user=interaction.user,
                        appointment_type=appointment_type,
                        fid=None,
                        nickname=None,
                        old_time=None,
                        new_time=None,
                        alliance_name=None
                    )

                    if post is not None:
                        await post.send_log(guild_id, f"Cleared {appointment_type} list",
                                            f"All appointments for {appointment_type} have been successfully removed.",
                                            interaction.user, "Cleared by", "emColor2")
                    await send_text(interaction, f"{theme.verifiedIcon} Deleted all {appointment_type} appointments.")
                else:
                    await confirmation_message.reply(f"Cancelled the action. Nothing was removed from {appointment_type}.")

            except asyncio.TimeoutError:
                await send_text(interaction, "Time ran out. Run the command again if you want to clear the appointment", ephemeral=True)
                await confirmation_message.reply(f"<@{interaction.user.id}> did not respond in time. The action has been cancelled.")

        except Exception as e:
            logger.error(f"minister_clear_all error: {e}")
            print(f"An error occurred: {e}")
            await send_text(interaction, f"An error occurred while clearing the appointments: {e}", ephemeral=True)
        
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

                if time_list:
                    # Embed descriptions hold 4096 characters, so a long schedule goes out in parts.
                    # The title is the schedule label, so the description is the slot lines.
                    for index, chunk in enumerate(self.split_message_content("", time_list, max_length=4000)):
                        title = f"Schedule for {appointment_type}" if index == 0 else f"Schedule for {appointment_type} (continued)"
                        embed = discord.Embed(
                            title=title,
                            description=chunk.removeprefix("\n"),
                            color=theme.emColor1
                        )
                        try:
                            if index == 0:
                                await interaction.edit_original_response(embed=embed)
                            else:
                                await interaction.followup.send(embed=embed)
                        except discord.NotFound:
                            pass  # Interaction expired; nothing to do

            elif all_or_available == "available only":
                available_slots = self.generate_available_time_list(guild_id, booked_times)
                if available_slots:
                    time_list = "\n".join(available_slots)
                    await send_text(interaction, f"{appointment_type} available slots:\n{time_list}")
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
        # Check if user is global admin
        minister_menu_cog = self.bot.get_cog("MinisterMenu")
        if not minister_menu_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Menu module not found.", ephemeral=True)
            return

        is_admin, is_global_admin, _ = await minister_menu_cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can save archives.", ephemeral=True)
            return

        # Get archive cog
        archive_cog = self.bot.get_cog("MinisterArchive")
        if not archive_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Archive module not found.", ephemeral=True)
            return

        # Generate name if not provided
        if not name:
            name = archive_cog.default_archive_name(interaction.guild.id)

        # Save the current schedule
        await archive_cog.save_current_schedule(interaction, name)

    @discord.app_commands.command(name='minister_archive_list', description='View all saved minister archives (Global Admin only)')
    async def minister_archive_list(self, interaction: discord.Interaction):
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return
        # Check if user is global admin
        minister_menu_cog = self.bot.get_cog("MinisterMenu")
        if not minister_menu_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Menu module not found.", ephemeral=True)
            return

        is_admin, is_global_admin, _ = await minister_menu_cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can view archives.", ephemeral=True)
            return

        # Get archive cog
        archive_cog = self.bot.get_cog("MinisterArchive")
        if not archive_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Archive module not found.", ephemeral=True)
            return

        # Show archive list
        await archive_cog.show_archive_list(interaction)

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
        # Check if user is global admin
        minister_menu_cog = self.bot.get_cog("MinisterMenu")
        if not minister_menu_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Menu module not found.", ephemeral=True)
            return

        is_admin, is_global_admin, _ = await minister_menu_cog.get_admin_permissions(interaction.user.id)
        if not is_global_admin:
            await interaction.response.send_message(f"{theme.deniedIcon} Only global administrators can view change history.", ephemeral=True)
            return

        # Get archive cog
        archive_cog = self.bot.get_cog("MinisterArchive")
        if not archive_cog:
            await interaction.response.send_message(f"{theme.deniedIcon} Minister Archive module not found.", ephemeral=True)
            return

        # Build query based on filters
        query = """
            SELECT
                timestamp, discord_username, action_type, appointment_type,
                fid, nickname, old_time, new_time, alliance_name, additional_data
            FROM minister_change_history
            WHERE guild_id = ?
        """
        params = [interaction.guild.id]

        if archive_id is not None:
            query += " AND archive_id = ?"
            params.append(archive_id)
        else:
            query += " AND archive_id IS NULL"

        if appointment_type:
            query += " AND appointment_type = ?"
            params.append(appointment_type)

        if discord_user:
            query += " AND discord_user_id = ?"
            params.append(discord_user.id)

        query += " ORDER BY timestamp DESC"

        self.svs_cursor.execute(query, params)
        history_records = self.svs_cursor.fetchall()

        if not history_records:
            await interaction.response.send_message("No change history found with the specified filters.", ephemeral=True)
            return

        # Show history via archive cog
        from .minister_archive import ChangeHistoryView
        view = ChangeHistoryView(self.bot, archive_cog, history_records, page=0, archive_id=archive_id)
        await archive_cog.update_history_embed(interaction, history_records, 0, archive_id, view)

async def setup(bot):
    await bot.add_cog(MinisterSchedule(bot))
