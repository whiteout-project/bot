"""
Notification scheduler. Runs background tasks that send event notifications on time.
"""
import discord
from discord.ext import commands
import sqlite3
from datetime import datetime, timedelta
from itertools import groupby
from typing import NamedTuple
import pytz
import os
import re
import traceback
import logging
import asyncio
from . import ui_v2
from .notification_boards import DEFAULT_SETTINGS, MAX_EVENTS, BoardPost, BoardsView
from .db_helpers import add_missing_columns
from .notification_event_types import get_event_icon, get_instance_display_name, get_timezone
from .notification_fields import check_admin, fill_marks, weekdays_of, zone_label
from .pimp_my_bot import theme, use_guild_theme

EVENT_FIELDS = ("id, channel_id, hour, minute, timezone, description, is_enabled, repeat_enabled, repeat_minutes, "
                "next_notification, event_type, instance_identifier")


class BoardEvent(NamedTuple):
    """One line of a board. `time` is the next event, or one of its repeats."""
    time: datetime
    notification_id: int
    channel_id: int
    description: str
    is_enabled: int
    event_type: str | None
    instance: str | None


def _repeats(next_time: datetime, hour: int, minute: int, timezone: str, repeat_minutes, weekdays, until: datetime):
    """When a notification repeats after `next_time`."""
    if repeat_minutes == -1:
        tz = get_timezone(timezone)
        for offset in range(1, 31):
            day = next_time.date() + timedelta(days=offset)
            if day.weekday() in weekdays:
                time = tz.localize(datetime(day.year, day.month, day.day, hour, minute)).astimezone(pytz.UTC)
                if time > until:
                    return
                yield time
    elif isinstance(repeat_minutes, int) and repeat_minutes > 0:
        time = next_time + timedelta(minutes=repeat_minutes)
        while time <= until:
            yield time
            time += timedelta(minutes=repeat_minutes)


def _section(hours_until: float) -> tuple[str, int]:
    """The heading for an event that far ahead, and the color of a board that starts with it."""
    if hours_until < 1:
        return "🔴 **IMMINENT** (< 1 hour)", 0xFF0000
    if hours_until < 6:
        return "🟡 **SOON** (1-6 hours)", 0xFF8C00
    if hours_until < 24:
        return "🟢 **UPCOMING** (6-24 hours)", 0x00FF00
    if hours_until < 7 * 24:
        return f"{theme.calendarIcon} **2-7 DAYS**", 0x0080FF
    if hours_until < 14 * 24:
        return f"{theme.calendarIcon} **1-2 WEEKS**", 0x0080FF
    return "🗓️ **FUTURE** (14+ days)", 0x0080FF


class NotificationSchedule(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

        # Use centralized notification logger
        self.logger = logging.getLogger('notification')
        self.logger.info("[SCHEDULE] Cog initializing...")

        # Database connection with timeout to prevent locking
        self.db_path = 'db/beartime.sqlite'
        os.makedirs('db', exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        self.cursor = self.conn.cursor()

        # Enable WAL mode for better concurrency
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.commit()

        # Create schedule boards table
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_schedule_boards (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                board_type TEXT NOT NULL,
                target_channel_id INTEGER,
                max_events INTEGER DEFAULT 15,
                show_disabled INTEGER DEFAULT 0,
                auto_pin INTEGER DEFAULT 1,
                timezone TEXT DEFAULT 'UTC',
                filter_name TEXT,
                filter_time_range INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                created_by INTEGER NOT NULL,
                last_updated TIMESTAMP,
                UNIQUE(guild_id, channel_id, board_type, target_channel_id)
            )
        """)

        add_missing_columns(self.cursor, "notification_schedule_boards", {
            "show_repeating_events": "INTEGER DEFAULT 1",
            "use_user_timezone": "INTEGER DEFAULT 0",
            "hide_daily_reset": "INTEGER DEFAULT 1",
        })
        self.conn.commit()

        # Single lock for board updates
        self._board_update_lock = asyncio.Lock()

        self.logger.info("[SCHEDULE] Cog initialized successfully")

    async def cog_load(self):
        """Start background tasks when cog loads"""
        self.logger.info("[SCHEDULE] Starting background tasks...")
        self.refresh_task = asyncio.create_task(self.daily_refresh_loop())
        self.urgency_task = asyncio.create_task(self.urgency_update_loop())

        # Refresh all boards on startup
        self.logger.info("[SCHEDULE] Refreshing all boards on startup...")
        asyncio.create_task(self._refresh_all_boards_on_startup())

    async def cog_unload(self):
        """Cleanup when cog is unloaded"""
        self.logger.info("[SCHEDULE] Cog unloading...")

        self.refresh_task.cancel()
        self.urgency_task.cancel()
        self.conn.close()
        self.logger.info("[SCHEDULE] Cog unloaded")

    def _board_ids(self, where: str = "1", params: tuple = ()) -> list[int]:
        self.cursor.execute(f"SELECT id FROM notification_schedule_boards WHERE {where} ORDER BY board_type, id", params)
        return [row[0] for row in self.cursor.fetchall()]

    def _boards_showing(self, guild_id: int, channel_ids: list[int]) -> list[int]:
        """The boards that show the notifications of any of these channels."""
        placeholders = ",".join("?" * len(channel_ids))
        return self._board_ids(f"guild_id = ? AND (board_type = 'server' OR (board_type = 'channel' "
                               f"AND target_channel_id IN ({placeholders})))", (guild_id, *channel_ids))

    async def _refresh_all_boards_on_startup(self):
        """Refresh all schedule boards on bot startup"""
        await self.bot.wait_until_ready()

        try:
            board_ids = self._board_ids()
            self.logger.info(f"[SCHEDULE] Found {len(board_ids)} board(s) to refresh on startup")

            refreshed = 0
            for board_id in board_ids:
                try:
                    await self.update_schedule_board(board_id)
                    refreshed += 1
                except Exception as e:
                    self.logger.error(f"[SCHEDULE] Failed to refresh board {board_id} on startup: {e}")

            self.logger.info(f"[SCHEDULE] Startup refresh complete: {refreshed}/{len(board_ids)} boards updated")

        except Exception as e:
            self.logger.error(f"[SCHEDULE] Error during startup refresh: {e}")

    async def daily_refresh_loop(self):
        """Background task that refreshes all boards daily at midnight in their timezone"""
        await self.bot.wait_until_ready()

        while not self.bot.is_closed():
            try:
                self.cursor.execute("SELECT DISTINCT timezone FROM notification_schedule_boards")
                timezones = [row[0] for row in self.cursor.fetchall()]
                now_utc = datetime.now(pytz.UTC)

                for tz_str in timezones:
                    try:
                        now_in_tz = now_utc.astimezone(self._get_timezone_object(tz_str))
                        if (now_in_tz.hour, now_in_tz.minute) != (0, 1):
                            continue
                        self.logger.info(f"[SCHEDULE] Daily refresh triggered for timezone: {tz_str}")
                        board_ids = self._board_ids("timezone = ?", (tz_str,))
                        for board_id in board_ids:
                            await self.update_schedule_board(board_id)
                        self.logger.info(f"[SCHEDULE] Refreshed {len(board_ids)} board(s) for timezone {tz_str}")
                    except Exception as e:
                        self.logger.error(f"[SCHEDULE] Error refreshing timezone {tz_str}: {e}")
                        print(f"[ERROR] Error refreshing timezone {tz_str}: {e}")
                        self.conn.rollback()

            except Exception as e:
                self.logger.error(f"[SCHEDULE] Error in daily refresh loop: {e}")
                print(f"[ERROR] Error in daily refresh loop: {e}")
                self.conn.rollback()

            await asyncio.sleep(60)

    def _boards_changing_section(self) -> set[int]:
        """The boards with an event that became SOON or IMMINENT since the last check, 5 minutes ago."""
        # bear_notifications is created by the notification_system cog
        self.cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='bear_notifications'")
        if not self.cursor.fetchone():
            return set()

        now_utc = datetime.now(pytz.UTC)
        self.cursor.execute("""
            SELECT id, channel_id, next_notification
            FROM bear_notifications
            WHERE is_enabled = 1 AND next_notification IS NOT NULL
        """)
        board_ids = set()
        for notif_id, channel_id, next_notif_str in self.cursor.fetchall():
            try:
                next_time = datetime.fromisoformat(next_notif_str)
                if next_time.tzinfo is None:
                    next_time = pytz.UTC.localize(next_time)

                hours_until = (next_time - now_utc).total_seconds() / 3600.0
                if 5.9 <= hours_until < 6.0 or 0.9 <= hours_until < 1.0:
                    channel = self.bot.get_channel(channel_id)
                    if channel:
                        board_ids.update(self._boards_showing(channel.guild.id, [channel_id]))
            except Exception as e:
                self.logger.error(f"[SCHEDULE] Error processing notification {notif_id}: {e}")
        return board_ids

    async def urgency_update_loop(self):
        """Background task that updates boards when events transition to SOON or IMMINENT"""
        await self.bot.wait_until_ready()

        # Stagger by 30 seconds to reduce collision with daily_refresh_loop
        await asyncio.sleep(30)

        while not self.bot.is_closed():
            try:
                boards_to_update = self._boards_changing_section()
                if boards_to_update:
                    self.logger.info(f"[SCHEDULE] Urgency update - refreshing {len(boards_to_update)} board(s)")
                    for board_id in boards_to_update:
                        await self.update_schedule_board(board_id)

            except Exception as e:
                self.logger.error(f"[SCHEDULE] Error in urgency update loop: {e}")
                print(f"[ERROR] Error in urgency update loop: {e}")
                self.conn.rollback()

            await asyncio.sleep(300)

    async def create_schedule_board(self, guild_id: int, channel_id: int, board_type: str,
                                    target_channel_id: int, creator_id: int, settings: dict) -> tuple:
        """
        Creates a new schedule board and posts it to Discord.
        Returns (board_id, error_message) - board_id is None if error
        """
        settings = DEFAULT_SETTINGS | settings
        try:
            channel = self.bot.get_channel(channel_id)
            if not channel:
                return (None, "Channel not found!")
            if not channel.permissions_for(channel.guild.me).send_messages:
                return (None, "Bot doesn't have permission to send messages in that channel!")

            # Check if a board with same configuration already exists
            self.cursor.execute("""
                SELECT id FROM notification_schedule_boards
                WHERE guild_id = ? AND channel_id = ? AND board_type = ? AND target_channel_id IS ?
            """, (guild_id, channel_id, board_type, target_channel_id))
            if self.cursor.fetchone():
                return (None, "A board with this configuration already exists in this channel. Delete the existing board first or choose a different channel.")

            post = await self._board_page(None, guild_id, board_type, target_channel_id, settings)
            message = await ui_v2.send(channel, post)

            if settings["auto_pin"]:
                try:
                    await message.pin()
                except discord.HTTPException:
                    pass  # No pin permission or too many pins, continue anyway

            self.cursor.execute("""
                INSERT INTO notification_schedule_boards
                (guild_id, channel_id, message_id, board_type, target_channel_id, max_events, show_disabled, auto_pin,
                 timezone, show_repeating_events, use_user_timezone, hide_daily_reset, created_by, last_updated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (guild_id, channel_id, message.id, board_type, target_channel_id, settings["max_events"],
                  settings["show_disabled"], settings["auto_pin"], settings["timezone"],
                  settings["show_repeating_events"], settings["use_user_timezone"], settings["hide_daily_reset"],
                  creator_id, datetime.now(pytz.UTC).isoformat()))

            self.conn.commit()
            board_id = self.cursor.lastrowid

            # The page buttons need the id of the board
            await ui_v2.change(message, await self.board_page(board_id))

            self.logger.info(f"[SCHEDULE] Board created - ID: {board_id}, Type: {board_type}, Guild: {guild_id}, "
                           f"Channel: {channel_id}, Creator: {creator_id}, Target: {target_channel_id}")

            return (board_id, None)

        except Exception as e:
            self.logger.error(f"[SCHEDULE] Failed to create board - Guild: {guild_id}, Error: {e}")
            print(f"[ERROR] Failed to create schedule board: {e}")
            traceback.print_exc()
            return (None, f"An error occurred: {str(e)}")

    async def delete_schedule_board(self, board_id: int) -> tuple:
        """
        Deletes a schedule board.
        Returns (success, error_message)
        """
        try:
            board = self.get_board(board_id)
            if not board:
                return (False, "Board not found!")

            try:
                await self._delete_board_message(board)
            except discord.NotFound:
                pass  # Message already deleted
            except Exception as e:
                self.logger.error(f"[ERROR] Failed to delete Discord message: {e}")
                print(f"[ERROR] Failed to delete Discord message: {e}")

            self._delete_board_row(board_id)
            self.logger.info(f"[SCHEDULE] Board deleted - ID: {board_id}, Guild: {board['guild_id']}, "
                             f"Channel: {board['channel_id']}")

            return (True, None)

        except Exception as e:
            self.logger.error(f"[SCHEDULE] Failed to delete board - ID: {board_id}, Error: {e}")
            print(f"[ERROR] Failed to delete schedule board: {e}")
            traceback.print_exc()
            return (False, f"An error occurred: {str(e)}")

    async def move_schedule_board(self, board_id: int, new_channel_id: int) -> tuple:
        """
        Moves a schedule board to a different channel.
        Returns (success, error_message)
        """
        try:
            board = self.get_board(board_id)
            if not board:
                return (False, "Board not found!")

            new_channel = self.bot.get_channel(new_channel_id)
            if not new_channel:
                return (False, "New channel not found!")

            if not new_channel.permissions_for(new_channel.guild.me).send_messages:
                return (False, "Bot doesn't have permission to send messages in the new channel!")

            self.cursor.execute("""
                SELECT 1 FROM notification_schedule_boards
                WHERE guild_id = ? AND channel_id = ? AND board_type = ? AND target_channel_id IS ?
            """, (board["guild_id"], new_channel_id, board["board_type"], board.get("target_channel_id")))
            if self.cursor.fetchone():
                return (False, "That channel already has the same board.")

            new_message = await ui_v2.send(new_channel, await self.board_page(board_id))

            if board["auto_pin"]:
                try:
                    await new_message.pin()
                except Exception:
                    pass

            self.cursor.execute("""
                UPDATE notification_schedule_boards
                SET channel_id = ?, message_id = ?, last_updated = ?
                WHERE id = ?
            """, (new_channel_id, new_message.id, datetime.now(pytz.UTC).isoformat(), board_id))

            self.conn.commit()

            try:
                await self._delete_board_message(board)
            except Exception:
                pass  # Old message already deleted

            self.logger.info(f"[SCHEDULE] Board moved - ID: {board_id}, From: {board['channel_id']}, To: {new_channel_id}")

            return (True, None)

        except Exception as e:
            self.conn.rollback()
            self.logger.error(f"[SCHEDULE] Failed to move board - ID: {board_id}, Error: {e}")
            print(f"[ERROR] Failed to move schedule board: {e}")
            traceback.print_exc()
            return (False, f"An error occurred: {str(e)}")

    async def _delete_board_message(self, board: dict):
        channel = self.bot.get_channel(board["channel_id"])
        if channel:
            message = await channel.fetch_message(board["message_id"])
            await message.delete()

    def _delete_board_row(self, board_id: int):
        self.cursor.execute("DELETE FROM notification_schedule_boards WHERE id = ?", (board_id,))
        self.conn.commit()

    def get_board(self, board_id: int) -> dict | None:
        """A saved board with its settings"""
        self.cursor.execute("SELECT * FROM notification_schedule_boards WHERE id = ?", (board_id,))
        row = self.cursor.fetchone()
        if not row:
            return None
        board = dict(zip((column[0] for column in self.cursor.description), row))
        return DEFAULT_SETTINGS | {name: value for name, value in board.items() if value is not None}

    async def board_page(self, board_id: int, page: int = 0) -> BoardPost:
        """One page of a saved board, ready to post"""
        board = self.get_board(board_id)
        if not board:
            return BoardPost(self, board_id, "This board was removed.")
        return await self._board_page(board_id, board["guild_id"], board["board_type"], board.get("target_channel_id"),
                                      board, page)

    def _board_events(self, guild_id: int, board_type: str, target_channel_id: int | None, settings: dict,
                      now: datetime) -> list[BoardEvent]:
        """The events of a board and their repeats of the next 30 days, in order."""
        query = f"SELECT {EVENT_FIELDS} FROM bear_notifications WHERE guild_id = ?"
        params = [guild_id]
        if board_type == 'channel' and target_channel_id:
            query += " AND channel_id = ?"
            params.append(target_channel_id)
        if not settings["show_disabled"]:
            query += " AND is_enabled = 1"
        if settings.get('filter_name'):
            names = [name.strip() for name in settings['filter_name'].split(',')]
            query += f" AND ({' OR '.join(['description LIKE ?'] * len(names))})"
            params += [f"%{name}%" for name in names]
        if settings.get('filter_time_range'):
            query += " AND datetime(next_notification) <= datetime('now', '+' || ? || ' hours')"
            params.append(settings['filter_time_range'])
        if settings["hide_daily_reset"]:
            query += " AND event_type IS NOT 'Daily Reset'"
        query += " AND datetime(next_notification) > datetime('now') ORDER BY next_notification ASC"

        events = []
        self.cursor.execute(query, params)
        for (notification_id, channel_id, hour, minute, timezone, description, is_enabled, repeat_enabled,
             repeat_minutes, next_notification, event_type, instance) in self.cursor.fetchall():
            times = [datetime.fromisoformat(next_notification)]
            if settings["show_repeating_events"] and repeat_enabled:
                weekdays = weekdays_of(notification_id) if repeat_minutes == -1 else ()
                times += _repeats(times[0], hour, minute, timezone, repeat_minutes, weekdays, now + timedelta(days=30))
            events += [BoardEvent(time, notification_id, channel_id, description, is_enabled, event_type, instance)
                       for time in times if time > now]
        return sorted(events, key=lambda event: event.time)

    def _event_lines(self, events: list[BoardEvent], tz, show_channel: bool, local_times: bool, now: datetime) -> str:
        """The events under a line for each day."""
        lines = []
        for date, on_day in groupby(events, key=lambda event: event.time.astimezone(tz).date()):
            year = "" if date <= now.date() + timedelta(days=365) else " %Y"
            lines.append(f"- **{date.strftime(f'%d %B{year} - %A')}**")
            lines += [f"└ {self._format_event_line(event, tz, show_channel, local_times)}" for event in on_day]
        return "\n".join(lines)

    async def _board_page(self, board_id: int | None, guild_id: int, board_type: str, target_channel_id: int | None,
                          settings: dict, page: int = 0) -> BoardPost:
        try:
            only = f"Events of <#{target_channel_id}>. " if board_type == 'channel' else ""
            local_times = settings["use_user_timezone"]
            zone = "your own timezone" if local_times else zone_label(settings["timezone"])
            intro = f"{only}Times are in {zone}.\n\n"
            tz = self._get_timezone_object(settings["timezone"])
            now = datetime.now(pytz.UTC)
            updated = f"Last updated <t:{int(now.timestamp())}:f>" if local_times else \
                f"Last updated {now.astimezone(tz).strftime('%b %d, %H:%M')} ({zone})"

            events = self._board_events(guild_id, board_type, target_channel_id, settings, now)
            if not events:
                hours = settings.get('filter_time_range')
                nothing = f"No events in the next {hours} hours." if hours else "No upcoming events."
                return BoardPost(self, board_id, intro + nothing, updated, 0x808080)

            max_events = min(settings["max_events"], MAX_EVENTS)
            pages = -(-len(events) // max_events)
            page = max(0, min(page, pages - 1))
            shown = events[page * max_events:(page + 1) * max_events]

            def section(event: BoardEvent) -> tuple[str, int]:
                return _section((event.time - now).total_seconds() / 3600)
            content = intro + "\n\n".join(
                f"{heading}\n{self._event_lines(list(in_section), tz, board_type == 'server', local_times, now)}"
                for (heading, _), in_section in groupby(shown, key=section))
            return BoardPost(self, board_id, content.strip(), updated, section(shown[0])[1], page, pages)

        except Exception as e:
            self.logger.error(f"[ERROR] Failed to build schedule board {board_id}: {e}")
            print(f"[ERROR] Failed to build schedule board {board_id}: {e}")
            traceback.print_exc()
            return BoardPost(self, board_id, f"{theme.deniedIcon} The events couldn't be read. "
                                             "The error was written to the bot log.")

    def _event_name(self, event: BoardEvent, emoji: str, time: datetime) -> str:
        if "EMBED_MESSAGE:" in event.description:
            self.cursor.execute("SELECT title FROM bear_notification_embeds WHERE notification_id = ?",
                                (event.notification_id,))
            row = self.cursor.fetchone()
            name = row[0] if row and row[0] else "Event"
        elif "PLAIN_MESSAGE:" in event.description:
            name = event.description.split("PLAIN_MESSAGE:")[-1].strip()
            if len(name) > 30:
                name = name[:27] + "..."
        else:
            name = event.description[:30]

        # The time left and the mention make no sense in the title on a board
        name = fill_marks(name.replace("%i", emoji), event.event_type, time, time_left="", mention="")
        name = re.sub(" {2,}", " ", name).strip()
        # Titles of older versions end with it
        name = name.removesuffix(" Notification")

        # Tell phases and legions of the same event apart
        part = get_instance_display_name(event.event_type, event.instance)
        return f"{name} - {part}" if part and part.lower() not in name.lower() else name

    def _format_event_line(self, event: BoardEvent, tz, show_channel: bool, local_times: bool) -> str:
        """`local_times` shows the time in the timezone of whoever reads it, instead of in `tz`."""
        try:
            time = event.time.astimezone(tz)
            time_str = f"<t:{int(time.timestamp())}:t>" if local_times else time.strftime('%H:%M')
            emoji = get_event_icon(event.event_type) if event.event_type else theme.calendarIcon
            name = self._event_name(event, emoji, time)
            if not name.startswith(emoji):
                name = f"{emoji} {name}"
            channel = f" <#{event.channel_id}>" if show_channel else ""
            disabled = "" if event.is_enabled else f" {theme.warnIcon} [DISABLED]"
            return f"**{time_str}** - {name}{channel}{disabled}"

        except Exception as e:
            self.logger.error(f"[ERROR] Failed to format event line: {e}")
            print(f"[ERROR] Failed to format event line: {e}")
            return "• Error formatting event"

    def _get_timezone_object(self, tz_string: str):
        """The timezone, or UTC when the stored name is unknown"""
        try:
            return get_timezone(tz_string)
        except Exception:
            return pytz.UTC

    async def update_schedule_board(self, board_id: int) -> bool:
        """
        Updates a schedule board by regenerating and editing the Discord message.
        Returns True if successful, False otherwise.
        """
        self.cursor.execute("SELECT guild_id FROM notification_schedule_boards WHERE id = ?", (board_id,))
        row = self.cursor.fetchone()
        with use_guild_theme(row[0] if row else None):
            return await self._render_schedule_board(board_id)

    async def _render_schedule_board(self, board_id: int) -> bool:
        async with self._board_update_lock:
            try:
                board = self.get_board(board_id)
                if not board:
                    self.logger.warning(f"[SCHEDULE] Board {board_id} not found in database")
                    return False

                channel_id, message_id = board["channel_id"], board["message_id"]
                channel = self.bot.get_channel(channel_id)
                if not channel:
                    try:
                        channel = await self.bot.fetch_channel(channel_id)
                    except discord.NotFound:
                        self.logger.warning(f"[SCHEDULE] Channel {channel_id} not found, removing board {board_id}")
                        self._delete_board_row(board_id)
                        return False
                    except Exception as e:
                        self.logger.warning(f"[SCHEDULE] Could not fetch channel {channel_id} for board {board_id}: {e}")
                        return False

                try:
                    message = await channel.fetch_message(message_id)
                except discord.NotFound:
                    self.logger.warning(f"[SCHEDULE] Message {message_id} not found, removing board {board_id}")
                    self._delete_board_row(board_id)
                    return False
                except Exception as e:
                    self.logger.error(f"[ERROR] Failed to fetch message: {e}")
                    print(f"[ERROR] Failed to fetch message: {e}")
                    return False

                await ui_v2.change(message, await self.board_page(board_id))

                self.cursor.execute("UPDATE notification_schedule_boards SET last_updated = ? WHERE id = ?",
                                    (datetime.now(pytz.UTC).isoformat(), board_id))
                self.conn.commit()

                self.logger.debug(f"[SCHEDULE] Board updated - ID: {board_id}")

                return True

            except Exception as e:
                self.logger.error(f"[SCHEDULE] Failed to update board {board_id}: {e}")
                print(f"[ERROR] Failed to update board {board_id}: {e}")
                self.conn.rollback()
                return False

    async def change_board(self, board_id: int, **settings) -> bool:
        """Saves settings of a board and shows them on its message. False when the same board exists already"""
        try:
            self.cursor.execute(f"UPDATE notification_schedule_boards SET {', '.join(f'{name} = ?' for name in settings)} "
                                "WHERE id = ?", (*settings.values(), board_id))
            self.conn.commit()
        except sqlite3.IntegrityError:
            self.conn.rollback()
            return False
        if "auto_pin" in settings:
            await self._pin_board(board_id, bool(settings["auto_pin"]))
        else:
            await self.update_schedule_board(board_id)
        return True

    async def _pin_board(self, board_id: int, pin: bool):
        board = self.get_board(board_id)
        channel = self.bot.get_channel(board["channel_id"]) if board else None
        if not channel:
            return
        try:
            message = await channel.fetch_message(board["message_id"])
            if message.pinned != pin:
                await (message.pin() if pin else message.unpin())
        except discord.HTTPException as e:
            self.logger.warning(f"[SCHEDULE] Could not {'pin' if pin else 'unpin'} board {board_id}: {e}")

    async def update_boards_for_notification_channels(self, guild_id: int, channel_ids: list):
        """Updates every board that shows any of these channels, each board once"""
        try:
            for board_id in self._boards_showing(guild_id, channel_ids):
                await self.update_schedule_board(board_id)
        except Exception as e:
            self.logger.error(f"[ERROR] Failed to update boards for channels {channel_ids}: {e}")
            print(f"[ERROR] Failed to update boards for channels {channel_ids}: {e}")

    async def on_notifications_changed(self, event: str, guild_id: int, channel_ids: list):
        """Called when notifications were sent, created, deleted or toggled"""
        self.logger.log(logging.DEBUG if event == "sent" else logging.INFO,
                        f"[SCHEDULE] Notifications {event} event - Guild: {guild_id}, Channels: {channel_ids}")
        await self.update_boards_for_notification_channels(guild_id, channel_ids)

    async def show_main_menu(self, interaction: discord.Interaction):
        if await check_admin(interaction):
            await BoardsView(self, interaction.user.id, interaction.guild).display(interaction)


async def setup(bot):
    await bot.add_cog(NotificationSchedule(bot))