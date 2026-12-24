"""
Minister rotation logic. Handles scheduling, swaps, and automatic role assignments.
"""
import discord
from discord import app_commands
from discord.ext import commands
import asyncio
import functools
import sqlite3
import logging
from datetime import datetime
from .pimp_my_bot import count_text, require_global_admin, theme
from . import minister_reminders, ui_v2
from .minister_signup import (
    DAY_CHANNEL_CONTEXTS, DAYS, alliance_name, apply_new_setup_defaults, book_slot, booked_time, booking_text,
    ensure_signup_schema, free_day, free_slot, get_reference, list_booked_line, list_style, member_alliance, normalise_tag, player_name,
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


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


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


async def in_server(interaction: discord.Interaction) -> bool:
    if interaction.guild is None:
        await ui_v2.tell(interaction, f"{theme.deniedIcon} This command must be used in a server, not in DMs.")
        return False
    return True


async def may_use(interaction: discord.Interaction) -> bool:
    if not await in_server(interaction):
        return False
    if not PermissionManager.is_admin(interaction.user.id)[0]:
        await ui_v2.tell(interaction, "You do not have permission to use this command.")
        return False
    return True


def suggests(problem: str):
    """An autocomplete whose method returns (label, value) options. An error is logged as `problem`."""
    def decorate(method):
        @functools.wraps(method)
        async def autocomplete(self, interaction: discord.Interaction, current: str):
            try:
                return [app_commands.Choice(name=label, value=value)
                        for label, value in method(self, interaction, current)[:25]]
            except Exception as e:
                logger.error(f"{problem}: {e}")
                print(f"{problem}: {e}")
                return []
        return autocomplete
    return decorate


def matching(options, current: str) -> list[tuple]:
    return [option for option in options if current.lower() in option[0].lower()]


def picked_day(interaction: discord.Interaction) -> str | None:
    """The day filled in for the command so far. None in DMs."""
    if interaction.guild is None:
        return None
    return next((option["value"] for option in interaction.data.get("options", [])
                 if option["name"] == "appointment_type"), None)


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
        self.users_conn = connect('db/users.sqlite')
        self.alliance_conn = connect('db/alliance.sqlite')
        self.svs_conn = connect('db/svs.sqlite')
        # Nothing else turns on WAL for the settings, and the file remembers it
        connect('db/settings.sqlite').close()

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
        for conn in (self.users_conn, self.alliance_conn, self.svs_conn):
            conn.close()

    def post(self):
        return self.bot.get_cog("MinisterPost")

    async def log_change(self, guild_id: int, action_type: str, user, appointment_type: str = None, fid: int = None,
                        nickname: str = None, old_time: str = None, new_time: str = None,
                        alliance_name: str = None, additional_data: str = None, archive_id: int = None):
        """Saves a change for the change history. `additional_data` is JSON."""
        try:
            self.svs_conn.execute("""
                INSERT INTO minister_change_history
                (guild_id, archive_id, timestamp, discord_user_id, discord_username, action_type,
                 appointment_type, fid, nickname, old_time, new_time, alliance_name, additional_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (guild_id, archive_id, datetime.now().isoformat(), user.id, user.display_name, action_type,
                  appointment_type, fid, nickname, old_time, new_time, alliance_name, additional_data))
            self.svs_conn.commit()
        except Exception as e:
            logger.error(f"Error logging change: {e}")
            print(f"Error logging change: {e}")

    @suggests("Error in appointment type autocomplete")
    def appointment_autocomplete(self, interaction: discord.Interaction, current: str):
        return matching([(day, day) for day in DAYS], current)

    def _booked_fids(self, interaction: discord.Interaction) -> list[int]:
        return [row[0] for row in self.svs_conn.execute(
            "SELECT fid FROM appointments WHERE guild_id = ? AND appointment_type = ?",
            (interaction.guild.id, picked_day(interaction)))]

    @suggests("Autocomplete for fid failed")
    def fid_autocomplete(self, interaction: discord.Interaction, current: str):
        if not picked_day(interaction):
            return []
        booked = set(self._booked_fids(interaction))
        users = self.users_conn.execute("SELECT fid, nickname FROM users")
        return matching([(f"{nickname} ({fid})", str(fid)) for fid, nickname in users if fid not in booked], current)

    @suggests("Autocomplete for registered fid failed")
    def registered_fid_autocomplete(self, interaction: discord.Interaction, current: str):
        if not picked_day(interaction):
            return []
        return matching([(f"{self.booked_name(fid)} ({fid})", str(fid)) for fid in self._booked_fids(interaction)], current)

    @suggests("Error in time autocomplete")
    def time_autocomplete(self, interaction: discord.Interaction, current: str):
        day = picked_day(interaction)
        if not day:
            return []
        booked = self.booked_times(interaction.guild.id, day)
        free = [time for time in day_slots(self.svs_conn, interaction.guild.id) if time not in booked]
        if current:
            hour, _, minute = current.partition(":")
            if not (hour.isdigit() and minute.isdigit()):
                return []
            typed = f"{int(hour):02}:{int(minute):02}"
            free = [time for time in free if time == typed]
        return [(time, time) for time in free]

    @suggests("Error in all_or_available autocomplete")
    def choice_autocomplete(self, interaction: discord.Interaction, current: str):
        return matching([("Show full minister list", "all"), ("Show available slots only", "available only")], current)

    def booked_times(self, guild_id: int, appointment_type: str) -> dict[str, tuple]:
        rows = self.svs_conn.execute(
            """SELECT time, fid, alliance, alliance_tag FROM appointments
               WHERE guild_id = ? AND appointment_type = ?""",
            (guild_id, appointment_type),
        )
        return {time: (fid, alliance, tag) for time, fid, alliance, tag in rows}

    def generate_time_list(self, guild_id: int, booked_times: dict[str, tuple]) -> list[str]:
        """Every slot of the day with its booking."""
        time_list = []
        style = list_style(self.svs_conn, guild_id)
        for time_slot in day_slots(self.svs_conn, guild_id):
            if time_slot not in booked_times:
                time_list.append(f"`{time_slot}` - ")
                continue
            fid, alliance, tag = booked_times[time_slot]
            nickname = player_name(self.svs_conn, self.users_conn, fid) or f"ID: {fid}"
            label = booking_text(self.svs_conn, self.alliance_conn, fid, alliance, tag)
            time_list.append(list_booked_line(time_slot, label, nickname, fid, style))
        return time_list

    def book_for_leader(self, guild_id: int, fid: int, appointment_type: str, time: str, alliance_id,
                        tag: str | None) -> None:
        book_slot(self.svs_conn, guild_id, fid, appointment_type, time, tag, alliance_id, LEADER_SOURCE)
        upsert_player(self.svs_conn, fid, alliance_tag=tag, added_by_leader=True)

    def booked_name(self, fid: int) -> str:
        return player_name(self.svs_conn, self.users_conn, fid) or "Unknown"

    def split_message_content(self, header: str, time_list: list[str], max_length: int = PART_LIMIT) -> list[str]:
        """Messages of at most `max_length` characters that each start with the header."""
        messages, message = [], header
        for line in time_list:
            if len(message) + len(line) + 2 > max_length:
                messages.append(message)
                message = header
            message += f"\n{line}"
        return [*messages, message]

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
        time_list = self.generate_time_list(guild_id, booked)
        header = f"**Previous {appointment_type} schedule** (before clearing):"
        post = self.post()
        if post is not None:
            for index, chunk in enumerate(self.split_message_content(header, time_list)):
                title = f"Cleared {appointment_type}" + (" (continued)" if index else "")
                await post.send_log(guild_id, title, chunk, color="emColor4")
        free_day(self.svs_conn, guild_id, appointment_type)
        return len(booked)

    def check_new_booking(self, guild_id: int, appointment_type: str, fid: str, time: str, tag: str | None
                          ) -> tuple[str, int, str, str | None]:
        """The slot, alliance, name and tag for a new booking. Raises ValueError with what is wrong."""
        slot_mode = get_reference(self.svs_conn, guild_id, "slot_mode") or 0
        try:
            hours, minutes = map(int, time.split(":"))
        except ValueError:
            raise ValueError("Invalid time format. Please use HH:MM (e.g., 08:00, 14:30).") from None
        slot = f"{hours:02}:{minutes:02}"
        if slot_mode == 0 and minutes not in {0, 30}:
            raise ValueError("Invalid time. In Standard mode, appointments can only be booked at :00 or :30 (e.g., 08:00, 08:30).")
        if slot_mode != 0 and minutes not in {0, 15, 45}:
            raise ValueError("Invalid time. In Offset mode, appointments can only be booked at :00, :15, or :45 (e.g., 08:00, 08:15, 08:45).")
        if slot not in time_slots(slot_mode):
            raise ValueError(f"Invalid time slot `{slot}` for current slot mode.")

        user = self.users_conn.execute("SELECT alliance, nickname FROM users WHERE fid=?", (fid,)).fetchone()
        if not user:
            raise ValueError(f"This ID {fid} is not registered.")
        alliance_id, nickname = user
        if not alliance_name(self.alliance_conn, alliance_id):
            raise ValueError("Alliance not found for this user.")
        tag = booking_tag(self.svs_conn, int(fid), tag)

        booked_at = booked_time(self.svs_conn, guild_id, int(fid), appointment_type)
        if booked_at:
            raise ValueError(f"{nickname} already has an appointment for {appointment_type} at {booked_at}.")
        booking = self.booked_times(guild_id, appointment_type).get(slot)
        if booking:
            other = self.users_conn.execute("SELECT nickname FROM users WHERE fid=?", (booking[0],)).fetchone()
            raise ValueError(f"The time {slot} for {appointment_type} is already taken by {other[0] if other else 'Unknown'}.")
        return slot, alliance_id, nickname, tag

    async def answer_change(self, interaction: discord.Interaction, appointment_type: str, fid: int, alliance_id: int,
                            old_time: str | None, new_time: str | None, tag: str | None, text: str):
        """Logs a change that a command made, answers, then updates the day post."""
        post = self.post()
        if post is not None:
            await post.record_change(interaction.guild.id, interaction.user, appointment_type, fid, alliance_id, old_time,
                                     new_time, alliance_tag=tag, refresh=False)
        await send_text(interaction, f"{theme.verifiedIcon} {text}")
        if post is not None:
            await post.refresh_days(interaction.guild.id, [appointment_type])

    @discord.app_commands.command(name='minister_add', description='Book an appointment slot for a user.')
    @app_commands.rename(fid='id')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete, fid=fid_autocomplete, time=time_autocomplete)
    @app_commands.describe(tag="Alliance tag, 3 letters or digits. Leave empty to keep the player's last tag")
    async def minister_add(self, interaction: discord.Interaction, appointment_type: str, fid: str, time: str,
                           tag: str | None = None):
        if not await may_use(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        guild_id = interaction.guild.id

        try:
            if not await self.has_channels(interaction, f"{appointment_type} channel", LOG_CHANNEL):
                return
            try:
                slot, alliance_id, nickname, booked_tag = self.check_new_booking(guild_id, appointment_type, fid, time, tag)
            except ValueError as problem:
                await send_text(interaction, str(problem))
                return
            self.book_for_leader(guild_id, int(fid), appointment_type, slot, alliance_id, booked_tag)
            await self.answer_change(interaction, appointment_type, int(fid), alliance_id, None, slot, booked_tag,
                                     f"Added {nickname} to {appointment_type} at {slot}.")

        except Exception as e:
            logger.error(f"minister_add unexpected error: {e}")
            print(f"An unexpected error occurred: {e}")
            await send_text(interaction, f"An unexpected error occurred while processing the request: {e}")

    @discord.app_commands.command(name='minister_remove', description='Cancel an appointment slot for a user.')
    @app_commands.rename(fid='id')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete, fid=registered_fid_autocomplete)
    async def minister_remove(self, interaction: discord.Interaction, appointment_type: str, fid: str):
        if not await may_use(interaction):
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
            await self.answer_change(interaction, appointment_type, int(fid), member_alliance(self.users_conn, int(fid)),
                                     old_time, None, booked_tag, f"Removed {nickname} from {appointment_type}.")

        except Exception as e:
            logger.error(f"minister_remove error: {e}")
            print(f"An error occurred: {e}")
            await send_text(interaction, f"An error occurred while canceling the slot: {e}")

    @discord.app_commands.command(name='minister_clear_all', description='Cancel all appointments for a selected appointment type.')
    @app_commands.autocomplete(appointment_type=appointment_autocomplete)
    async def minister_clear_all(self, interaction: discord.Interaction, appointment_type: str):
        if not await may_use(interaction):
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
        if not await in_server(interaction):
            return
        try:
            await interaction.response.defer()
            guild_id = interaction.guild.id

            booked_times = self.booked_times(guild_id, appointment_type)

            if all_or_available == "all":
                time_list = self.generate_time_list(guild_id, booked_times)
                for index, chunk in enumerate(self.split_message_content("", time_list)):
                    title = f"Schedule for {appointment_type}" + (" (continued)" if index else "")
                    await send_page(interaction, ui_v2.post(title, chunk.removeprefix("\n")))

            elif all_or_available == "available only":
                available_slots = [f"`{slot}` - " for slot in day_slots(self.svs_conn, guild_id) if slot not in booked_times]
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
        if not await in_server(interaction):
            return
        if not await require_global_admin(interaction, "Only Global Admins can save archives."):
            return
        archive_cog = self.bot.get_cog("MinisterArchive")
        await interaction.response.defer(ephemeral=True)
        await archive_cog.save_current_schedule(interaction, name or archive_cog.default_archive_name(interaction.guild.id))

    @discord.app_commands.command(name='minister_archive_list', description='View all saved minister archives (Global Admin only)')
    async def minister_archive_list(self, interaction: discord.Interaction):
        if not await in_server(interaction):
            return
        await interaction.response.defer(ephemeral=True)
        await self.bot.get_cog("MinisterArchive").show_archive_menu(interaction)

    @suggests("Error in archive autocomplete")
    def archive_id_autocomplete(self, interaction: discord.Interaction, current: str):
        if interaction.guild is None:
            return []
        archives = self.svs_conn.execute("""
            SELECT archive_id, archive_name, created_at
            FROM minister_archives
            WHERE guild_id = ?
            ORDER BY created_at DESC
            LIMIT 25
        """, (interaction.guild.id,))
        options = [(f"{name} ({datetime.fromisoformat(created_at):%Y-%m-%d})", archive_id)
                   for archive_id, name, created_at in archives]
        return [(label[:100], archive_id) for label, archive_id in matching(options, current)]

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
        if not await in_server(interaction):
            return
        if not await require_global_admin(interaction, "Only Global Admins can view the change history."):
            return
        await interaction.response.defer(ephemeral=True)
        await self.bot.get_cog("MinisterArchive").show_change_history(
            interaction, archive_id, appointment_type, discord_user.id if discord_user else None)


async def setup(bot):
    await bot.add_cog(MinisterSchedule(bot))
