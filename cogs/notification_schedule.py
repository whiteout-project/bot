"""
Notification scheduler. Runs background tasks that send event notifications on time.
"""
import discord
from discord.ext import commands
import sqlite3
from datetime import datetime, timedelta
import pytz
import os
import math
import traceback
import logging
import asyncio
from . import ui_v2
from .notification_boards import DEFAULT_SETTINGS, BoardPost, BoardsView
from .notification_event_types import get_event_icon, get_instance_display_name, get_timezone
from .notification_fields import zone_label
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, use_guild_theme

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

        # Add show_repeating_events column if it doesn't exist
        try:
            self.cursor.execute("SELECT show_repeating_events FROM notification_schedule_boards LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_schedule_boards ADD COLUMN show_repeating_events INTEGER DEFAULT 1")

        # Add use_user_timezone column if it doesn't exist
        try:
            self.cursor.execute("SELECT use_user_timezone FROM notification_schedule_boards LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_schedule_boards ADD COLUMN use_user_timezone INTEGER DEFAULT 0")

        # Add hide_daily_reset column if it doesn't exist
        try:
            self.cursor.execute("SELECT hide_daily_reset FROM notification_schedule_boards LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_schedule_boards ADD COLUMN hide_daily_reset INTEGER DEFAULT 1")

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

        # Cancel background tasks
        if hasattr(self, 'refresh_task'):
            self.refresh_task.cancel()
        if hasattr(self, 'urgency_task'):
            self.urgency_task.cancel()

        if hasattr(self, 'conn'):
            self.conn.close()
        self.logger.info("[SCHEDULE] Cog unloaded")

    async def _refresh_all_boards_on_startup(self):
        """Refresh all schedule boards on bot startup"""
        await self.bot.wait_until_ready()

        try:
            # Get all board IDs
            self.cursor.execute("SELECT id FROM notification_schedule_boards")
            board_ids = [row[0] for row in self.cursor.fetchall()]

            self.logger.info(f"[SCHEDULE] Found {len(board_ids)} board(s) to refresh on startup")

            # Refresh each board
            refreshed = 0
            for board_id in board_ids:
                try:
                    await self.update_schedule_board(board_id)
                    refreshed += 1
                except Exception as e:
                    self.logger.error(f"[SCHEDULE] Failed to refresh board {board_id} on startup: {e}")
                    continue

            self.logger.info(f"[SCHEDULE] Startup refresh complete: {refreshed}/{len(board_ids)} boards updated")

        except Exception as e:
            self.logger.error(f"[SCHEDULE] Error during startup refresh: {e}")

    async def daily_refresh_loop(self):
        """Background task that refreshes all boards daily at midnight in their timezone"""
        await self.bot.wait_until_ready()

        while not self.bot.is_closed():
            try:
                # Get all unique timezones from boards
                self.cursor.execute("""
                    SELECT DISTINCT timezone FROM notification_schedule_boards
                """)
                timezones = [row[0] for row in self.cursor.fetchall()]

                # For each timezone, check if it's midnight (00:01)
                now_utc = datetime.now(pytz.UTC)

                for tz_str in timezones:
                    try:
                        tz = self._get_timezone_object(tz_str)
                        now_in_tz = now_utc.astimezone(tz)

                        # Check if it's 00:01 in this timezone (1-minute window)
                        if now_in_tz.hour == 0 and now_in_tz.minute == 1:
                            self.logger.info(f"[SCHEDULE] Daily refresh triggered for timezone: {tz_str}")

                            # Get all boards in this timezone
                            self.cursor.execute("""
                                SELECT id FROM notification_schedule_boards
                                WHERE timezone = ?
                            """, (tz_str,))
                            board_ids = [row[0] for row in self.cursor.fetchall()]

                            # Refresh each board
                            for board_id in board_ids:
                                await self.update_schedule_board(board_id)

                            self.logger.info(f"[SCHEDULE] Refreshed {len(board_ids)} board(s) for timezone {tz_str}")

                    except Exception as e:
                        self.logger.error(f"[SCHEDULE] Error refreshing timezone {tz_str}: {e}")
                        print(f"[ERROR] Error refreshing timezone {tz_str}: {e}")
                        self.conn.rollback()
                        continue

                # Sleep for 60 seconds before next check
                await asyncio.sleep(60)

            except Exception as e:
                self.logger.error(f"[SCHEDULE] Error in daily refresh loop: {e}")
                print(f"[ERROR] Error in daily refresh loop: {e}")
                self.conn.rollback()
                await asyncio.sleep(60)  # Continue even if error occurs

    async def urgency_update_loop(self):
        """Background task that updates boards when events transition to SOON or IMMINENT"""
        await self.bot.wait_until_ready()

        # Stagger by 30 seconds to reduce collision with daily_refresh_loop
        await asyncio.sleep(30)

        while not self.bot.is_closed():
            try:
                # Check if bear_notifications table exists (created by notification_system cog)
                self.cursor.execute("""
                    SELECT name FROM sqlite_master
                    WHERE type='table' AND name='bear_notifications'
                """)
                if not self.cursor.fetchone():
                    await asyncio.sleep(300)
                    continue

                now_utc = datetime.now(pytz.UTC)

                # Get all notifications that are approaching
                self.cursor.execute("""
                    SELECT id, channel_id, next_notification
                    FROM bear_notifications
                    WHERE is_enabled = 1 AND next_notification IS NOT NULL
                """)
                notifications = self.cursor.fetchall()

                boards_to_update = set()

                for notif_id, channel_id, next_notif_str in notifications:
                    try:
                        # Parse next notification time
                        next_time = datetime.fromisoformat(next_notif_str.replace('Z', '+00:00'))
                        if next_time.tzinfo is None:
                            next_time = pytz.UTC.localize(next_time)

                        # Calculate time until notification
                        time_until = (next_time - now_utc).total_seconds() / 3600.0  # in hours

                        # Check if we're crossing the 6-hour or 1-hour threshold
                        crossing_threshold = False

                        if 6.0 < time_until <= 6.083:  # Just crossed 6-hour threshold
                            crossing_threshold = True
                        elif 1.0 < time_until <= 1.083:  # Just crossed 1-hour threshold
                            crossing_threshold = True

                        if crossing_threshold:
                            # Find all boards that should show this notification
                            channel = self.bot.get_channel(channel_id)
                            if not channel:
                                continue  # Skip if channel not accessible

                            guild_id = channel.guild.id

                            self.cursor.execute("""
                                SELECT DISTINCT nsb.id
                                FROM notification_schedule_boards nsb
                                WHERE nsb.guild_id = ?
                                AND (
                                    (nsb.board_type = 'server')
                                    OR (nsb.board_type = 'channel' AND nsb.target_channel_id = ?)
                                )
                            """, (guild_id, channel_id))

                            for (board_id,) in self.cursor.fetchall():
                                boards_to_update.add(board_id)

                    except Exception as e:
                        self.logger.error(f"[SCHEDULE] Error processing notification {notif_id}: {e}")
                        continue

                # Update all affected boards
                if boards_to_update:
                    self.logger.info(f"[SCHEDULE] Urgency update - refreshing {len(boards_to_update)} board(s)")
                    for board_id in boards_to_update:
                        await self.update_schedule_board(board_id)

                # Check every 5 minutes
                await asyncio.sleep(300)

            except Exception as e:
                self.logger.error(f"[SCHEDULE] Error in urgency update loop: {e}")
                print(f"[ERROR] Error in urgency update loop: {e}")
                self.conn.rollback()
                await asyncio.sleep(300)  # Continue even if error occurs

    async def create_schedule_board(self, guild_id: int, channel_id: int, board_type: str,
                                    target_channel_id: int, creator_id: int, settings: dict) -> tuple:
        """
        Creates a new schedule board and posts it to Discord.
        Returns (board_id, error_message) - board_id is None if error
        """
        try:
            channel = self.bot.get_channel(channel_id)
            if not channel:
                return (None, "Channel not found!")

            # Check bot permissions
            if not channel.permissions_for(channel.guild.me).send_messages:
                return (None, "Bot doesn't have permission to send messages in that channel!")

            # Check if a board with same configuration already exists
            self.cursor.execute("""
                SELECT id FROM notification_schedule_boards
                WHERE guild_id = ? AND channel_id = ? AND board_type = ? AND target_channel_id = ?
            """, (guild_id, channel_id, board_type, target_channel_id))
            existing = self.cursor.fetchone()
            if existing:
                return (None, "A board with this configuration already exists in this channel. Delete the existing board first or choose a different channel.")

            post = await self._board_page(None, guild_id, board_type, target_channel_id, DEFAULT_SETTINGS | settings)
            message = await ui_v2.send(channel, post)

            # Auto-pin if enabled
            if settings.get('auto_pin', True):
                try:
                    await message.pin()
                except discord.Forbidden:
                    pass  # Bot lacks pin permissions, continue anyway

            # Save to database
            self.cursor.execute("""
                INSERT INTO notification_schedule_boards
                (guild_id, channel_id, message_id, board_type, target_channel_id,
                 max_events, show_disabled, auto_pin, timezone, filter_name, filter_time_range, show_repeating_events, use_user_timezone, hide_daily_reset, created_by, last_updated)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                guild_id, channel_id, message.id, board_type, target_channel_id,
                settings.get('max_events', 15),
                1 if settings.get('show_disabled', False) else 0,
                1 if settings.get('auto_pin', True) else 0,
                settings.get('timezone', 'UTC'),
                settings.get('filter_name'),
                settings.get('filter_time_range'),
                1 if settings.get('show_repeating_events', True) else 0,
                1 if settings.get('use_user_timezone', False) else 0,
                1 if settings.get('hide_daily_reset', True) else 0,
                creator_id,
                datetime.now(pytz.UTC).isoformat()
            ))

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
            # Fetch board info
            self.cursor.execute("""
                SELECT guild_id, channel_id, message_id, auto_pin FROM notification_schedule_boards
                WHERE id = ?
            """, (board_id,))
            result = self.cursor.fetchone()

            if not result:
                return (False, "Board not found!")

            guild_id, channel_id, message_id, auto_pin = result

            # Try to delete Discord message
            try:
                channel = self.bot.get_channel(channel_id)
                if channel:
                    message = await channel.fetch_message(message_id)
                    if message:
                        # Unpin if it was auto-pinned
                        if auto_pin and message.pinned:
                            try:
                                await message.unpin()
                            except Exception:
                                pass
                        await message.delete()
            except discord.NotFound:
                pass  # Message already deleted
            except Exception as e:
                self.logger.error(f"[ERROR] Failed to delete Discord message: {e}")
                print(f"[ERROR] Failed to delete Discord message: {e}")

            # Remove from database
            self.cursor.execute("DELETE FROM notification_schedule_boards WHERE id = ?", (board_id,))
            self.conn.commit()

            self.logger.info(f"[SCHEDULE] Board deleted - ID: {board_id}, Guild: {guild_id}, Channel: {channel_id}")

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
            old_channel_id, old_message_id, auto_pin = board["channel_id"], board["message_id"], board["auto_pin"]

            # Get new channel
            new_channel = self.bot.get_channel(new_channel_id)
            if not new_channel:
                return (False, "New channel not found!")

            # Check permissions
            if not new_channel.permissions_for(new_channel.guild.me).send_messages:
                return (False, "Bot doesn't have permission to send messages in the new channel!")

            new_message = await ui_v2.send(new_channel, await self.board_page(board_id))

            # Auto-pin if enabled
            if auto_pin:
                try:
                    await new_message.pin()
                except Exception:
                    pass

            # Delete old message
            try:
                old_channel = self.bot.get_channel(old_channel_id)
                if old_channel:
                    old_message = await old_channel.fetch_message(old_message_id)
                    if old_message:
                        if auto_pin and old_message.pinned:
                            try:
                                await old_message.unpin()
                            except Exception:
                                pass
                        await old_message.delete()
            except Exception:
                pass  # Old message already deleted

            # Update database
            self.cursor.execute("""
                UPDATE notification_schedule_boards
                SET channel_id = ?, message_id = ?, last_updated = ?
                WHERE id = ?
            """, (new_channel_id, new_message.id, datetime.now(pytz.UTC).isoformat(), board_id))

            self.conn.commit()

            self.logger.info(f"[SCHEDULE] Board moved - ID: {board_id}, From: {old_channel_id}, To: {new_channel_id}")

            return (True, None)

        except Exception as e:
            self.logger.error(f"[SCHEDULE] Failed to move board - ID: {board_id}, Error: {e}")
            print(f"[ERROR] Failed to move schedule board: {e}")
            traceback.print_exc()
            return (False, f"An error occurred: {str(e)}")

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

    async def _board_page(self, board_id: int, guild_id: int, board_type: str, target_channel_id: int | None,
                          settings: dict, page: int = 0) -> BoardPost:
        try:
            only = f"Events of <#{target_channel_id}>. " if board_type == 'channel' else ""
            local_times = settings.get('use_user_timezone', 0)
            zone = "your own timezone" if local_times else zone_label(settings.get('timezone', 'UTC'))
            intro = f"{only}Times are in {zone}.\n\n"
            tz = self._get_timezone_object(settings.get('timezone', 'UTC'))
            now = datetime.now(pytz.UTC)
            updated = f"Last updated <t:{int(now.timestamp())}:f>" if local_times else \
                f"Last updated {now.astimezone(tz).strftime('%b %d, %H:%M')} ({zone})"

            # Query notifications based on board type
            query = """
                SELECT id, channel_id, hour, minute, timezone, description,
                       notification_type, next_notification, is_enabled, repeat_enabled, repeat_minutes, event_type,
                       instance_identifier
                FROM bear_notifications
                WHERE guild_id = ?
            """
            params = [guild_id]

            # Filter by channel if per-channel board
            if board_type == 'channel' and target_channel_id:
                query += " AND channel_id = ?"
                params.append(target_channel_id)

            # Filter by enabled status
            if not settings.get('show_disabled', False):
                query += " AND is_enabled = 1"

            # Filter by name if specified
            if settings.get('filter_name'):
                names = [n.strip() for n in settings['filter_name'].split(',')]
                name_conditions = " OR ".join(["description LIKE ?" for _ in names])
                query += f" AND ({name_conditions})"
                params.extend([f"%{name}%" for name in names])

            # Filter by time range if specified
            if settings.get('filter_time_range'):
                hours = settings['filter_time_range']
                query += " AND datetime(next_notification) <= datetime('now', '+' || ? || ' hours')"
                params.append(hours)

            # Exclude past events
            query += " AND next_notification IS NOT NULL AND datetime(next_notification) > datetime('now') ORDER BY next_notification ASC"

            self.cursor.execute(query, params)
            notifications = self.cursor.fetchall()

            # Filter out Daily Reset events
            if settings.get('hide_daily_reset', True):
                notifications = [n for n in notifications if n[11] != 'Daily Reset']  # n[11] is event_type

            # No notifications found
            nothing = f"No events in the next {settings['filter_time_range']} hours." \
                if settings.get('filter_time_range') else "No upcoming events."
            if not notifications:
                return BoardPost(self, board_id, intro + nothing, updated, 0x808080)

            # Expand repeating events if enabled
            show_repeating = settings.get('show_repeating_events', True)
            expanded_events = []

            # Determine time window for expanding repeating events (30 days)
            max_future_time = now + timedelta(days=30)

            for notif in notifications:
                (notif_id, channel_id, hour, minute, notif_timezone, description,
                 notification_type, next_notification, is_enabled, repeat_enabled, repeat_minutes, event_type,
                 instance_identifier) = notif

                next_time = datetime.fromisoformat(next_notification)

                # Add the first occurrence
                expanded_events.append((next_time, notif))

                # If repeating events are enabled and this event repeats, generate future occurrences
                if show_repeating and repeat_enabled:
                    if isinstance(repeat_minutes, int) and repeat_minutes > 0:
                        # Handle interval-based repeating (every X minutes)
                        current_time = next_time
                        while True:
                            current_time = current_time + timedelta(minutes=repeat_minutes)
                            if current_time > max_future_time:
                                break
                            # Create a modified notification tuple with updated next_notification
                            modified_notif = list(notif)
                            modified_notif[7] = current_time.isoformat()  # Update next_notification
                            expanded_events.append((current_time, tuple(modified_notif)))

                    elif repeat_minutes == -1:
                        # Handle fixed weekday repeating
                        self.cursor.execute("""
                            SELECT weekday FROM notification_days
                            WHERE notification_id = ?
                        """, (notif_id,))
                        rows = self.cursor.fetchall()
                        notification_days = set()

                        for row in rows:
                            parts = row[0].split('|')
                            notification_days.update(int(p) for p in parts if p)

                        # Generate occurrences for each matching weekday
                        current_date = next_time.date()
                        event_tz = get_timezone(notif_timezone)

                        for day_offset in range(1, 31):  # Check next 30 days
                            check_date = current_date + timedelta(days=day_offset)
                            if check_date.weekday() in notification_days:
                                occurrence_time = event_tz.localize(
                                    datetime.combine(check_date, datetime.min.time()).replace(hour=hour, minute=minute)
                                )
                                occurrence_time_utc = occurrence_time.astimezone(pytz.UTC)

                                if occurrence_time_utc > max_future_time:
                                    break

                                # Create a modified notification tuple
                                modified_notif = list(notif)
                                modified_notif[7] = occurrence_time_utc.isoformat()
                                expanded_events.append((occurrence_time_utc, tuple(modified_notif)))

            # Sort all events by time
            expanded_events.sort(key=lambda x: x[0])

            # Filter to only future events
            future_events = [(time, notif) for time, notif in expanded_events if time > now]

            if not future_events:
                return BoardPost(self, board_id, intro + nothing, updated, 0x808080)

            # Pagination (cap at 30 events per page)
            max_events = min(settings.get('max_events', 15), 30)
            total_events = len(future_events)
            total_pages = math.ceil(total_events / max_events) if total_events > 0 else 1
            page = max(0, min(page, total_pages - 1))  # Clamp page

            start_idx = page * max_events
            end_idx = min(start_idx + max_events, total_events)
            page_events = future_events[start_idx:end_idx]

            # Format notifications by urgency
            sections = {
                'imminent': [],   # < 1 hour
                'soon': [],       # 1-6 hours
                'upcoming': [],   # 6-24 hours
                'this_week': [],  # 1-7 days
                'next_week': [],  # 7-14 days
                'later': []       # 14-30 days
            }

            for event_time, notif in page_events:
                time_until = event_time - now
                hours_until = time_until.total_seconds() / 3600
                days_until = hours_until / 24

                # Store event with its time for later grouping by date
                event_data = (event_time, notif)

                if hours_until < 1:
                    sections['imminent'].append(event_data)
                elif hours_until < 6:
                    sections['soon'].append(event_data)
                elif hours_until < 24:
                    sections['upcoming'].append(event_data)
                elif days_until < 7:
                    sections['this_week'].append(event_data)
                elif days_until < 14:
                    sections['next_week'].append(event_data)
                else:
                    sections['later'].append(event_data)

            description = intro

            # Helper function to format section with day grouping
            async def format_section_with_days(events, show_channel):
                from collections import defaultdict
                days_dict = defaultdict(list)

                # Group events by date
                for event_time, notif in events:
                    event_time_tz = event_time.astimezone(tz)
                    date_key = event_time_tz.date()
                    days_dict[date_key].append((event_time, notif))

                # Build formatted output
                output_lines = []
                one_year_from_now = now.date() + timedelta(days=365)

                for date in sorted(days_dict.keys()):
                    # Date header
                    if date <= one_year_from_now:
                        # "27 November - Saturday"
                        date_str = date.strftime('%d %B - %A')
                    else:
                        # "27 November 2025 - Saturday"
                        date_str = date.strftime('%d %B %Y - %A')

                    output_lines.append(f"- **{date_str}**")

                    # Format events for this day
                    for event_time, notif in days_dict[date]:
                        line = await self._format_event_line(notif, tz, show_channel, settings.get('use_user_timezone', 0))
                        output_lines.append(f"└ {line}")

                return "\n".join(output_lines)

            if sections['imminent']:
                description += "🔴 **IMMINENT** (< 1 hour)\n"
                description += await format_section_with_days(sections['imminent'], board_type == 'server') + "\n\n"

            if sections['soon']:
                description += "🟡 **SOON** (1-6 hours)\n"
                description += await format_section_with_days(sections['soon'], board_type == 'server') + "\n\n"

            if sections['upcoming']:
                description += "🟢 **UPCOMING** (6-24 hours)\n"
                description += await format_section_with_days(sections['upcoming'], board_type == 'server') + "\n\n"

            if sections['this_week']:
                description += f"{theme.calendarIcon} **2-7 DAYS**\n"
                description += await format_section_with_days(sections['this_week'], board_type == 'server') + "\n\n"

            if sections['next_week']:
                description += f"{theme.calendarIcon} **1-2 WEEKS**\n"
                description += await format_section_with_days(sections['next_week'], board_type == 'server') + "\n\n"

            if sections['later']:
                description += "🗓️ **FUTURE** (14+ days)\n"
                description += await format_section_with_days(sections['later'], board_type == 'server') + "\n\n"

            # Determine the color based on nearest event
            if sections['imminent']:
                color = 0xFF0000  # Red
            elif sections['soon']:
                color = 0xFF8C00  # Orange
            elif sections['upcoming']:
                color = 0x00FF00  # Green
            else:
                color = 0x0080FF  # Blue

            return BoardPost(self, board_id, description.strip(), updated, color, page, total_pages)

        except Exception as e:
            self.logger.error(f"[ERROR] Failed to build schedule board {board_id}: {e}")
            print(f"[ERROR] Failed to build schedule board {board_id}: {e}")
            traceback.print_exc()
            return BoardPost(self, board_id, f"{theme.deniedIcon} The events couldn't be read. "
                                             "The error was written to the bot log.")

    async def _format_event_line(self, notification, timezone_obj, show_channel: bool, use_user_timezone: int = 0) -> str:
        """Formats a single notification as a line in the schedule

        Args:
            notification: The notification tuple
            timezone_obj: Timezone object for calculations
            show_channel: Whether to show channel info
            use_user_timezone: Whether to use Discord timestamps for local timezone (1) or custom format (0)
        """
        try:
            (notif_id, channel_id, hour, minute, notif_timezone, description,
             notification_type, next_notification, is_enabled, repeat_enabled, repeat_minutes, event_type,
             instance_identifier) = notification

            # Parse next notification time
            next_time = datetime.fromisoformat(next_notification)
            next_time_tz = next_time.astimezone(timezone_obj)

            # Format time
            if use_user_timezone:
                timestamp = int(next_time.timestamp())
                time_str = f"<t:{timestamp}:t>"  # :t = short time only
            else:
                time_str = next_time_tz.strftime('%H:%M')

            # Get emoji for this event type
            emoji = get_event_icon(event_type) if event_type else f"{theme.calendarIcon}"
            event_name = event_type if event_type else "Event"
            event_time_str = next_time_tz.strftime('%H:%M')
            event_date_str = next_time_tz.strftime('%b %d')

            # Extract notification name
            if "EMBED_MESSAGE:" in description:
                # Get embed title
                self.cursor.execute("""
                    SELECT title FROM bear_notification_embeds
                    WHERE notification_id = ?
                """, (notif_id,))
                embed_result = self.cursor.fetchone()
                name = embed_result[0] if embed_result and embed_result[0] else "Event"
            elif "PLAIN_MESSAGE:" in description:
                # Extract from plain message
                name = description.split("PLAIN_MESSAGE:")[-1].split("|")[0].strip()
                if len(name) > 30:
                    name = name[:27] + "..."
            else:
                name = description[:30] if len(description) > 30 else description

            # Replace all placeholders in the name (from templates)
            name = (name
                .replace("%i", emoji)
                .replace("%n", event_name)
                .replace("%e", event_time_str)
                .replace("%d", event_date_str)
                .replace("%t", "")  # Time remaining doesn't make sense in schedule board title
                .replace("{time}", "")
                .replace("{tag}", "")  # Mentions don't make sense in schedule board title
                .replace("@tag", "")
            )
            # Clean up any double spaces from removed placeholders
            while "  " in name:
                name = name.replace("  ", " ")
            name = name.strip()

            # Strip "Notification" suffix if present (for backwards compatibility)
            if name.endswith(" Notification"):
                name = name[:-13]

            # Tell phases and legions of the same event apart
            instance_label = get_instance_display_name(event_type, instance_identifier)
            if instance_label and instance_label.lower() not in name.lower():
                name = f"{name} - {instance_label}"

            # Build line: **time** - emoji name (avoid duplicate emoji if name already starts with it)
            if name.startswith(emoji):
                line = f"**{time_str}** - {name}"
            else:
                line = f"**{time_str}** - {emoji} {name}"
            if show_channel:
                line += f" <#{channel_id}>"

            if not is_enabled:
                line += f" {theme.warnIcon} [DISABLED]"

            return line

        except Exception as e:
            self.logger.error(f"[ERROR] Failed to format event line: {e}")
            print(f"[ERROR] Failed to format event line: {e}")
            return "• Error formatting event"

    def _get_timezone_object(self, tz_string: str):
        """Convert timezone string to a usable timezone object

        Handles:
            - "UTC" -> pytz.UTC
            - "Etc/GMT+3" -> pytz timezone
            - "UTC+05:30" -> Fixed offset timezone
        """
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
        # Acquire lock to prevent concurrent updates
        async with self._board_update_lock:
            try:
                # Fetch board info
                self.cursor.execute("""
                    SELECT channel_id, message_id FROM notification_schedule_boards
                    WHERE id = ?
                """, (board_id,))
                result = self.cursor.fetchone()

                if not result:
                    self.logger.warning(f"[SCHEDULE] Board {board_id} not found in database")
                    return False

                channel_id, message_id = result

                # Get channel and message
                channel = self.bot.get_channel(channel_id)
                if not channel:
                    try:
                        channel = await self.bot.fetch_channel(channel_id)
                    except discord.NotFound:
                        self.logger.warning(f"[SCHEDULE] Channel {channel_id} not found, removing board {board_id}")
                        self.cursor.execute("DELETE FROM notification_schedule_boards WHERE id = ?", (board_id,))
                        self.conn.commit()
                        return False
                    except Exception as e:
                        self.logger.warning(f"[SCHEDULE] Could not fetch channel {channel_id} for board {board_id}: {e}")
                        return False

                try:
                    message = await channel.fetch_message(message_id)
                except discord.NotFound:
                    self.logger.warning(f"[SCHEDULE] Message {message_id} not found, removing board {board_id}")
                    self.cursor.execute("DELETE FROM notification_schedule_boards WHERE id = ?", (board_id,))
                    self.conn.commit()
                    return False
                except Exception as e:
                    self.logger.error(f"[ERROR] Failed to fetch message: {e}")
                    print(f"[ERROR] Failed to fetch message: {e}")
                    return False

                await ui_v2.change(message, await self.board_page(board_id))

                # Update last_updated timestamp
                self.cursor.execute("""
                    UPDATE notification_schedule_boards
                    SET last_updated = ?
                    WHERE id = ?
                """, (datetime.now(pytz.UTC).isoformat(), board_id))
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

    async def update_boards_for_notification_channel(self, guild_id: int, notification_channel_id: int):
        """Updates boards that show notifications for a specific channel"""
        await self.update_boards_for_notification_channels(guild_id, [notification_channel_id])

    async def update_boards_for_notification_channels(self, guild_id: int, channel_ids: list):
        """Updates every board that shows any of these channels, each board once"""
        try:
            # Update channel-specific boards
            placeholders = ",".join("?" * len(channel_ids))
            self.cursor.execute(f"""
                SELECT id FROM notification_schedule_boards
                WHERE guild_id = ? AND board_type = 'channel' AND target_channel_id IN ({placeholders})
            """, (guild_id, *channel_ids))
            channel_boards = self.cursor.fetchall()

            for (board_id,) in channel_boards:
                await self.update_schedule_board(board_id)

            # Also update server-wide boards
            self.cursor.execute("""
                SELECT id FROM notification_schedule_boards
                WHERE guild_id = ? AND board_type = 'server'
            """, (guild_id,))
            server_boards = self.cursor.fetchall()

            for (board_id,) in server_boards:
                await self.update_schedule_board(board_id)

        except Exception as e:
            self.logger.error(f"[ERROR] Failed to update boards for channels {channel_ids}: {e}")
            print(f"[ERROR] Failed to update boards for channels {channel_ids}: {e}")

    async def on_notification_sent(self, guild_id: int, channel_id: int):
        """Called when a notification is sent"""
        self.logger.debug(f"[SCHEDULE] Notification sent event - Guild: {guild_id}, Channel: {channel_id}")
        await self.update_boards_for_notification_channel(guild_id, channel_id)

    async def on_notification_created(self, guild_id: int, channel_id: int):
        """Called when a notification is created"""
        self.logger.info(f"[SCHEDULE] Notification created event - Guild: {guild_id}, Channel: {channel_id}")
        await self.update_boards_for_notification_channel(guild_id, channel_id)

    async def on_notification_deleted(self, guild_id: int, channel_id: int):
        """Called when a notification is deleted"""
        self.logger.info(f"[SCHEDULE] Notification deleted event - Guild: {guild_id}, Channel: {channel_id}")
        await self.update_boards_for_notification_channel(guild_id, channel_id)

    async def on_notifications_deleted(self, guild_id: int, channel_ids: list):
        """Called when several notifications are deleted at once"""
        self.logger.info(f"[SCHEDULE] Notifications deleted event - Guild: {guild_id}, Channels: {channel_ids}")
        await self.update_boards_for_notification_channels(guild_id, channel_ids)

    async def on_notification_toggled(self, guild_id: int, channel_id: int):
        """Called when a notification is enabled/disabled"""
        self.logger.info(f"[SCHEDULE] Notification toggled event - Guild: {guild_id}, Channel: {channel_id}")
        await self.update_boards_for_notification_channel(guild_id, channel_id)

    async def check_admin(self, interaction: discord.Interaction) -> bool:
        """Check if user is admin"""
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have permission to use this command!",
                ephemeral=True
            )
        return is_admin

    async def show_main_menu(self, interaction: discord.Interaction):
        if await self.check_admin(interaction):
            await BoardsView(self, interaction.user.id, interaction.guild).display(interaction)


async def setup(bot):
    await bot.add_cog(NotificationSchedule(bot))