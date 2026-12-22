"""
Notification management cog. Handles notification channel setup and event configuration.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from datetime import datetime, timedelta
import pytz
import os
import asyncio
import traceback
import time
from . import ui_v2
from .notification_event_types import get_timezone
from .notification_menu import NotificationMenu, PausedNotificationsNotice
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, theme, use_guild_theme

logger = logging.getLogger('notification')

def _format_paused_line(event_type, hour, minute, timezone, description, channel_label=None):
    """One human-readable line per paused notification for the quarantine DM."""
    description = description or ""
    if description.startswith("CUSTOM_TIMES:"):
        parts = description.split("|", 1)
        description = parts[1] if len(parts) > 1 else ""
    short = (description[:50] + "...") if len(description) > 50 else description
    if "EMBED_MESSAGE:" in short:
        short = "(Embed notification)"
    where = f" in {channel_label}" if channel_label else ""
    return f"- **{event_type or 'Custom'} {hour:02d}:{minute:02d} ({timezone})**{where} - {short}"


def next_weekday_time(after, weekdays, hour, minute, tz):
    # Localize each candidate date separately so the UTC offset follows DST.
    local_date = after.astimezone(tz).date()
    for offset in range(8):
        day = local_date + timedelta(days=offset)
        if day.weekday() in weekdays:
            candidate = tz.localize(datetime(day.year, day.month, day.day, hour, minute))
            if candidate > after:
                return candidate
    return None


# Friendly wording for pause reasons shown to admins (console + quarantine DM).
_PAUSE_REASON_PHRASES = {
    "channel_deleted": "the channel was deleted",
    "channel_forbidden": "the bot lost access to the channel",
    "send_forbidden": "the bot lost permission to send in the channel",
    "guild_kicked": "the bot was removed from the server",
    "startup_sweep": "the bot is no longer in the server",
}


class NotificationSystem(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

        self.db_path = 'db/beartime.sqlite'
        os.makedirs('db', exist_ok=True)
        self.conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        self.cursor = self.conn.cursor()

        # Enable WAL mode for better concurrency with other cogs
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.commit()

        # Channel access is confirmed only when a notification is actually due to send.
        # (channel_id -> {'fails', 'last'}).
        self.channel_confirm_state = {}
        self.CHANNEL_CONFIRM_INTERVAL = 300    # re-confirm at most every 5 minutes
        self.CHANNEL_CONFIRM_REQUIRED = 3      # confirmation failures before pausing

        # Tracks Forbidden from actual sends, separate from the cache-miss state above.
        self.send_forbidden_state = {}

        # repeat_minutes value -1 means weekday-based repeat, 0 means no repeat
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                hour INTEGER NOT NULL,
                minute INTEGER NOT NULL,
                timezone TEXT NOT NULL,
                description TEXT NOT NULL,
                notification_type INTEGER NOT NULL,
                mention_type TEXT NOT NULL,
                repeat_enabled INTEGER NOT NULL DEFAULT 0,
                repeat_minutes INTEGER DEFAULT 0,
                is_enabled INTEGER DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                created_by INTEGER NOT NULL,
                last_notification TIMESTAMP,
                next_notification TIMESTAMP
            )
        """)

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_id INTEGER NOT NULL,
                notification_time INTEGER NOT NULL,
                sent_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (notification_id) REFERENCES bear_notifications(id) ON DELETE CASCADE
            )
        """)

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_notification_embeds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                notification_id INTEGER NOT NULL,
                title TEXT,
                description TEXT,
                color INTEGER,
                image_url TEXT,
                thumbnail_url TEXT,
                footer TEXT,
                author TEXT,
                mention_message TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (notification_id) REFERENCES bear_notifications(id) ON DELETE CASCADE
            )
        """)

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_days (
                notification_id INTEGER,
                weekday TEXT,
                FOREIGN KEY (notification_id) REFERENCES bear_notifications(id) ON DELETE CASCADE
            )
        """)

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS event_reference_overrides (
                guild_id INTEGER,
                event_type TEXT,
                reference_date TEXT,
                PRIMARY KEY (guild_id, event_type)
            )
        """)

        # Fix corrupted weekday-based repeats: "fixed" string was silently converted to 0 by SQLite.
        self.cursor.execute("""
            UPDATE bear_notifications
            SET repeat_minutes = -1
            WHERE id IN (SELECT DISTINCT notification_id FROM notification_days)
            AND repeat_minutes = 0
        """)
        self.conn.commit()

        try:
            self.cursor.execute("SELECT mention_message FROM bear_notification_embeds LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notification_embeds ADD COLUMN mention_message TEXT")

        try:
            self.cursor.execute("SELECT event_type FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN event_type TEXT")
        try:
            self.cursor.execute("SELECT wizard_batch_id FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN wizard_batch_id TEXT")
        try:
            self.cursor.execute("SELECT instance_identifier FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN instance_identifier TEXT")
        try:
            self.cursor.execute("SELECT auto_disabled_at FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN auto_disabled_at TEXT")

        # Message deletion settings
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_trap_settings (
                guild_id INTEGER PRIMARY KEY,
                delete_messages_enabled INTEGER DEFAULT 1,
                default_delete_delay_minutes INTEGER DEFAULT 60,
                show_daily_reset_on_schedule INTEGER DEFAULT 0
            )
        """)

        # Add custom delete delay column to notifications
        try:
            self.cursor.execute("SELECT custom_delete_delay_minutes FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN custom_delete_delay_minutes INTEGER DEFAULT NULL")

        # Last-known channel name, so quarantine messages can name a deleted channel
        try:
            self.cursor.execute("SELECT channel_name FROM bear_notifications LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_notifications ADD COLUMN channel_name TEXT DEFAULT NULL")

        # Add message tracking columns to notification_history
        try:
            self.cursor.execute("SELECT message_id FROM notification_history LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_history ADD COLUMN message_id BIGINT DEFAULT NULL")

        try:
            self.cursor.execute("SELECT channel_id FROM notification_history LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_history ADD COLUMN channel_id BIGINT DEFAULT NULL")

        try:
            self.cursor.execute("SELECT scheduled_delete_at FROM notification_history LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_history ADD COLUMN scheduled_delete_at TIMESTAMP DEFAULT NULL")

        try:
            self.cursor.execute("SELECT deleted_at FROM notification_history LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE notification_history ADD COLUMN deleted_at TIMESTAMP DEFAULT NULL")

        # Add schedule board settings column
        try:
            self.cursor.execute("SELECT show_daily_reset_on_schedule FROM bear_trap_settings LIMIT 1")
        except sqlite3.OperationalError:
            self.cursor.execute("ALTER TABLE bear_trap_settings ADD COLUMN show_daily_reset_on_schedule INTEGER DEFAULT 0")

        # Initialize default settings for all guilds with notifications
        self.cursor.execute("""
            INSERT OR IGNORE INTO bear_trap_settings (guild_id, delete_messages_enabled, default_delete_delay_minutes, show_daily_reset_on_schedule)
            SELECT DISTINCT guild_id, 1, 60, 0 FROM bear_notifications
        """)

        self.conn.commit()
        self._apply_instance_descriptions()
        self._realign_biweekly_cycle()

    def _realign_biweekly_cycle(self):
        """One-time repair for 2-weekly events that shipped configured as 4-weekly."""
        from .notification_event_types import EVENT_CONFIG, cycle_repeat_minutes

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_repairs (
                name TEXT PRIMARY KEY,
                applied_at TEXT
            )
        """)
        if self.cursor.execute("SELECT 1 FROM notification_repairs WHERE name = ?",
                               ("biweekly_cycle",)).fetchone():
            return

        four_weekly = 28 * 24 * 60
        updated = 0
        for event_type, config in EVENT_CONFIG.items():
            if config.get("cycle_weeks") != 2:
                continue
            repeat_minutes = cycle_repeat_minutes(event_type)
            self.cursor.execute("""
                UPDATE bear_notifications
                SET repeat_minutes = ?
                WHERE event_type = ? AND repeat_minutes = ?
            """, (repeat_minutes, event_type, four_weekly))
            updated += self.cursor.rowcount

        self.cursor.execute(
            "INSERT INTO notification_repairs (name, applied_at) VALUES (?, ?)",
            ("biweekly_cycle", datetime.now().isoformat(timespec="seconds")))
        self.conn.commit()
        if updated:
            logger.info(f"Corrected {updated} notifications from a 4-week to a 2-week repeat")
            print(f"[NOTIFICATIONS] Corrected {updated} notification(s) from a 4-week to a 2-week "
                  f"repeat - the mine event runs every 2 weeks")

    def _apply_instance_descriptions(self):
        """One-time repair giving phase and legion embeds their own default text."""
        from .notification_event_types import EVENT_CONFIG, get_instance_defaults

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_repairs (
                name TEXT PRIMARY KEY,
                applied_at TEXT
            )
        """)
        if self.cursor.execute("SELECT 1 FROM notification_repairs WHERE name = ?",
                               ("instance_descriptions",)).fetchone():
            return

        updated = 0
        for event_type, config in EVENT_CONFIG.items():
            generic = config.get("description")
            descriptions = get_instance_defaults(event_type)
            if not generic:
                continue
            for instance_identifier, instance_description in descriptions.items():
                self.cursor.execute("""
                    UPDATE bear_notification_embeds
                    SET description = ?
                    WHERE description = ?
                    AND notification_id IN (
                        SELECT id FROM bear_notifications
                        WHERE event_type = ? AND instance_identifier = ?
                    )
                """, (instance_description, generic, event_type, instance_identifier))
                updated += self.cursor.rowcount

        self.cursor.execute(
            "INSERT INTO notification_repairs (name, applied_at) VALUES (?, ?)",
            ("instance_descriptions", datetime.now().isoformat(timespec="seconds")))
        self.conn.commit()
        if updated:
            logger.info(f"Applied per-instance default descriptions to {updated} notification embeds")
            print(f"[NOTIFICATIONS] Applied per-instance default descriptions to {updated} notification embeds")

    async def cog_load(self):

        self.notification_task = asyncio.create_task(self.check_notifications())
        self.deletion_task = asyncio.create_task(self.check_message_deletions())
        self._register_quarantine_views()
        asyncio.create_task(self._sweep_orphaned_notifications())

    async def cog_unload(self):

        if hasattr(self, 'notification_task'):
            self.notification_task.cancel()
        if hasattr(self, 'deletion_task'):
            self.deletion_task.cancel()

        # Close database connection
        if hasattr(self, 'conn'):
            self.conn.close()

    async def _resolve_send_channel(self, channel_id: int):
        """Resolve the channel to deliver to, checked only when a notification is
        actually due. Returns a reachable channel (from cache, or a live fetch if
        it just was not cached), or None if it is unreachable or was recently
        checked. After repeated confirmed failures it pauses the channel's
        notifications; a single transient blip does not pause."""
        channel = self.bot.get_channel(channel_id)
        if channel is not None:
            self.channel_confirm_state.pop(channel_id, None)
            return channel

        # Not in cache - throttle how often we hit the API to confirm access.
        state = self.channel_confirm_state.setdefault(channel_id, {'fails': 0, 'last': 0.0})
        now = time.time()
        if now - state['last'] < self.CHANNEL_CONFIRM_INTERVAL:
            return None
        state['last'] = now

        try:
            channel = await self.bot.fetch_channel(channel_id)
            # Reachable, it just was not cached - deliver via this and clear state.
            self.channel_confirm_state.pop(channel_id, None)
            return channel
        except discord.NotFound as e:
            reason, err = "channel_deleted", e
        except discord.Forbidden as e:
            reason, err = "channel_forbidden", e
        except Exception as e:
            # Transient (rate limit, network) - skip this send, do not count it.
            logger.warning(f"Notifications: transient error resolving channel {channel_id}: {type(e).__name__}: {e}")
            return None

        state['fails'] += 1
        logger.warning(
            f"Notifications: channel {channel_id} unreachable ({reason}: {err}); "
            f"confirmation {state['fails']}/{self.CHANNEL_CONFIRM_REQUIRED}"
        )
        if state['fails'] >= self.CHANNEL_CONFIRM_REQUIRED:
            self.channel_confirm_state.pop(channel_id, None)
            await self._pause_and_notify(channel_id=channel_id, reason=reason)
        return None

    async def _handle_send_forbidden(self, channel_id: int):
        """Count throttled 403-send confirmations; pause the channel after repeated failures."""
        state = self.send_forbidden_state.setdefault(channel_id, {'fails': 0, 'last': 0.0})
        now = time.time()
        if now - state['last'] < self.CHANNEL_CONFIRM_INTERVAL:
            return
        state['last'] = now
        state['fails'] += 1
        logger.warning(
            f"Notifications: send to channel {channel_id} forbidden; "
            f"confirmation {state['fails']}/{self.CHANNEL_CONFIRM_REQUIRED}"
        )
        if state['fails'] >= self.CHANNEL_CONFIRM_REQUIRED:
            self.send_forbidden_state.pop(channel_id, None)
            await self._pause_and_notify(channel_id=channel_id, reason="send_forbidden")

    async def _pause_and_notify(self, *, channel_id: int | None = None,
                                guild_id: int | None = None, reason: str):
        if channel_id is not None:
            where_sql, where_params = "channel_id = ?", (channel_id,)
        elif guild_id is not None:
            where_sql, where_params = "guild_id = ?", (guild_id,)
        else:
            return 0
        try:
            self.cursor.execute(
                f"SELECT id, description, guild_id, event_type, hour, minute, timezone, "
                f"channel_id, channel_name FROM bear_notifications "
                f"WHERE {where_sql} AND is_enabled = 1",
                where_params,
            )
            affected = self.cursor.fetchall()
            if not affected:
                return 0
            gid = affected[0][2]
            channel_label = self._channel_label(channel_id, affected[0][8]) if channel_id else None
            ts_iso = datetime.now(pytz.UTC).isoformat()
            self.cursor.execute(
                f"UPDATE bear_notifications SET is_enabled = 0, auto_disabled_at = ? "
                f"WHERE {where_sql} AND is_enabled = 1",
                (ts_iso, *where_params),
            )
            self.conn.commit()
            logger.info(f"Notifications: paused {len(affected)} notification(s) - {reason} (guild {gid}, channel {channel_id})")
            in_channel = f" in {channel_label}" if channel_label else ""
            print(f"[NOTIFICATIONS] Paused {len(affected)} notification(s){in_channel} - {_PAUSE_REASON_PHRASES.get(reason, reason)}")
            await self._send_quarantine_dm(
                ts_iso=ts_iso, guild_id=gid, channel_id=channel_id,
                channel_label=channel_label, reason=reason, affected=affected,
            )
            return len(affected)
        except Exception as e:
            logger.error(f"Pause+notify failed ({reason}): {e}")
            print(f"[NOTIFICATIONS] Could not pause notifications: {e}")
            return 0

    def _channel_label(self, channel_id, last_known_name=None):
        """Best available human name for a channel, surviving its deletion."""
        channel = self.bot.get_channel(channel_id) if channel_id else None
        if channel is not None:
            return f"#{channel.name}"
        if last_known_name:
            return f"#{last_known_name} (deleted)"
        return f"channel ID {channel_id}"

    async def _send_quarantine_dm(self, *, ts_iso, guild_id, channel_id,
                                  reason, affected, channel_label=None):
        try:
            with sqlite3.connect('db/settings.sqlite') as db:
                admins = db.cursor().execute(
                    "SELECT id FROM admin WHERE is_initial = 1"
                ).fetchall()
            if not admins:
                return
            guild = self.bot.get_guild(guild_id)
            guild_label = f"**{guild.name}**" if guild else f"guild `{guild_id}`"
            scope = f"{channel_label} in {guild_label}" if channel_label else guild_label
            reason_phrase = _PAUSE_REASON_PHRASES.get(reason, reason)
            notif_lines = []
            for row in affected[:10]:
                _nid, desc, _gid, event_type, hour, minute, tz_name, row_channel_id, row_channel_name = row
                # Guild-wide pauses span channels, so name each one per line.
                per_line_label = None if channel_label else self._channel_label(row_channel_id, row_channel_name)
                notif_lines.append(_format_paused_line(event_type, hour, minute, tz_name, desc, per_line_label))
            more = (f"\n*…and {len(affected) - 10} more*"
                    if len(affected) > 10 else "")
            was = "was" if len(affected) == 1 else "were"
            content = (f"{count_text(len(affected), 'notification')} in {scope} {was} "
                       f"paused because {reason_phrase}.\n\n" + "\n".join(notif_lines) + more
                       + "\n\nTurn them on again once the bot has access, or delete them if you don't need them.")
            layout = PausedNotificationsNotice(self, ts_iso, guild_id, content)
            for (admin_id,) in admins:
                try:
                    user = await self.bot.fetch_user(admin_id)
                    if user:
                        await ui_v2.send(user, layout)
                except Exception:
                    pass
        except Exception as e:
            logger.error(f"Quarantine DM failed: {e}")
            print(f"[NOTIFICATIONS] Could not DM admins about paused notifications: {e}")

    @commands.Cog.listener()
    async def on_guild_remove(self, guild: discord.Guild):
        await self._pause_and_notify(guild_id=guild.id, reason="guild_kicked")

    async def _sweep_orphaned_notifications(self):
        # Catches guilds the bot was kicked from while offline.
        await self.bot.wait_until_ready()
        try:
            self.cursor.execute(
                "SELECT DISTINCT guild_id FROM bear_notifications WHERE is_enabled = 1"
            )
            guild_ids = [row[0] for row in self.cursor.fetchall()]
        except Exception as e:
            logger.error(f"Stale-notification check failed: {e}")
            print(f"[NOTIFICATIONS] Could not check for stale notifications: {e}")
            return
        for gid in guild_ids:
            if self.bot.get_guild(gid) is None:
                await self._pause_and_notify(guild_id=gid, reason="startup_sweep")

    def _register_quarantine_views(self):
        # Re-attach the DM buttons after a bot restart so they keep working.
        try:
            self.cursor.execute(
                "SELECT DISTINCT auto_disabled_at, guild_id FROM bear_notifications "
                "WHERE is_enabled = 0 AND auto_disabled_at IS NOT NULL"
            )
            for ts, gid in self.cursor.fetchall():
                self.bot.add_view(PausedNotificationsNotice(self, ts, gid))
        except Exception as e:
            logger.error(f"Reload paused-notification buttons failed: {e}")
            print(f"[NOTIFICATIONS] Could not reload paused-notification buttons: {e}")

    async def save_notification(self, guild_id: int, channel_id: int, start_date: datetime,
                                hour: int, minute: int, timezone: str, description: str,
                                created_by: int, notification_type: int, mention_type: str,
                                repeat_enabled: bool, repeat_minutes: int = 0,
                                selected_weekdays: list[int] = None, event_type: str = None, wizard_batch_id: str = None, instance_identifier: str = None, skip_board_update: bool = False) -> int:
        try:
            embed_data = None
            notification_description = description

            if description.startswith("CUSTOM_TIMES:"):
                parts = description.split("|", 1)
                notification_description = description

                if len(parts) > 1 and "EMBED_MESSAGE:" in parts[1]:
                    if hasattr(self, 'current_embed_data'):
                        embed_data = self.current_embed_data
            elif "EMBED_MESSAGE:" in description:
                if hasattr(self, 'current_embed_data'):
                    embed_data = self.current_embed_data
                    title = embed_data.get("title", "true")
                    notification_description = f"EMBED_MESSAGE:{title}"

            tz = get_timezone(timezone)
            naive_dt = start_date.replace(
                hour=hour,
                minute=minute,
                second=0,
                microsecond=0,
                tzinfo=None
            )
            next_notification = tz.localize(naive_dt)

            channel_name = getattr(self.bot.get_channel(channel_id), "name", None)
            self.cursor.execute("""
                INSERT INTO bear_notifications
                (guild_id, channel_id, hour, minute, timezone, description, notification_type,
                mention_type, repeat_enabled, repeat_minutes, created_by, next_notification, event_type, wizard_batch_id, instance_identifier, channel_name)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (guild_id, channel_id, hour, minute, timezone, notification_description, notification_type,
                  mention_type, 1 if repeat_enabled else 0, repeat_minutes, created_by,
                  next_notification.isoformat(), event_type, wizard_batch_id, instance_identifier, channel_name))

            notification_id = self.cursor.lastrowid

            if embed_data:
                await self.save_notification_embed(notification_id, embed_data)
            if repeat_minutes == -1:
                await self.save_notification_fixed(notification_id, selected_weekdays)

            self.conn.commit()

            # Notify schedule boards of new notification (skip if bulk creating)
            if not skip_board_update:
                schedule_cog = self.bot.get_cog("NotificationSchedule")
                if schedule_cog:
                    await schedule_cog.on_notification_created(guild_id, channel_id)

            return notification_id
        except Exception as e:
            logger.error(f"Error saving notification: {e}")
            print(f"Error saving notification: {e}")
            raise

    async def update_notification(self, notification_id: int, hour: int, minute: int, timezone: str,
                                  description: str, notification_type: int, mention_type: str,
                                  repeat_minutes: int = 0, selected_weekdays: list[int] = None,
                                  event_type: str = None, embed_data: dict = None,
                                  instance_identifier: str = None, skip_board_update: bool = False,
                                  start_date: datetime = None) -> bool:
        """Update an existing notification"""
        try:
            notification_description = description
            if description.startswith("CUSTOM_TIMES:"):
                notification_description = description
            elif "EMBED_MESSAGE:" in description:
                title = embed_data.get("title", "true") if embed_data else "true"
                notification_description = f"EMBED_MESSAGE:{title}"
            tz = get_timezone(timezone)

            # If start_date is provided, use it as the base date (for wizard updates)
            if start_date:
                next_notification = tz.localize(start_date.replace(hour=hour, minute=minute, second=0, microsecond=0, tzinfo=None))
            else:
                # Fall back to existing behavior: keep current date, update time only
                self.cursor.execute("SELECT next_notification FROM bear_notifications WHERE id = ?", (notification_id,))
                row = self.cursor.fetchone()
                if row:
                    current_next = datetime.fromisoformat(row[0])
                    next_notification = current_next.replace(hour=hour, minute=minute, second=0, microsecond=0)
                else:
                    next_notification = datetime.now(tz).replace(hour=hour, minute=minute, second=0, microsecond=0)
            self.cursor.execute("""
                UPDATE bear_notifications
                SET hour = ?, minute = ?, timezone = ?, description = ?, notification_type = ?,
                    mention_type = ?, repeat_enabled = ?, repeat_minutes = ?, event_type = ?,
                    next_notification = ?, instance_identifier = ?
                WHERE id = ?
            """, (hour, minute, timezone, notification_description, notification_type,
                  mention_type, 1 if repeat_minutes != 0 else 0, repeat_minutes, event_type,
                  next_notification.isoformat(), instance_identifier, notification_id))
            if embed_data:
                self.cursor.execute("DELETE FROM bear_notification_embeds WHERE notification_id = ?", (notification_id,))
                await self.save_notification_embed(notification_id, embed_data)
            if repeat_minutes == -1 and selected_weekdays:
                self.cursor.execute("DELETE FROM notification_days WHERE notification_id = ?", (notification_id,))
                await self.save_notification_fixed(notification_id, selected_weekdays)
            elif repeat_minutes != -1:
                # Leaving weekday mode drops the day rows, or the startup repair migration re-enables them.
                self.cursor.execute("DELETE FROM notification_days WHERE notification_id = ?", (notification_id,))
            self.conn.commit()
            if not skip_board_update:
                schedule_cog = self.bot.get_cog("NotificationSchedule")
                if schedule_cog:
                    self.cursor.execute("SELECT guild_id, channel_id FROM bear_notifications WHERE id = ?", (notification_id,))
                    row = self.cursor.fetchone()
                    if row:
                        await schedule_cog.on_notification_created(row[0], row[1])
            return True
        except Exception as e:
            logger.error(f"Error updating notification: {e}")
            print(f"Error updating notification: {e}")
            return False

    async def save_notification_embed(self, notification_id: int, embed_data: dict) -> bool:
        try:
            self.cursor.execute("""
                INSERT INTO bear_notification_embeds 
                (notification_id, title, description, color, image_url, thumbnail_url, footer, author, mention_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                notification_id,
                embed_data.get('title'),
                embed_data.get('description'),
                int(embed_data.get('color', discord.Color.blue().value)),
                embed_data.get('image_url'),
                embed_data.get('thumbnail_url'),
                embed_data.get('footer'),
                embed_data.get('author'),
                embed_data.get('mention_message')
            ))
            self.conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error saving embed: {e}")
            print(f"Error saving embed: {e}")
            return False

    async def save_notification_fixed(self, notification_id: int, weekdays: list[int]):
        try:
            if not weekdays:
                raise ValueError("Weekdays list is empty")

            sorted_days = sorted(weekdays)
            weekday = "|".join(str(d) for d in sorted_days)

            self.cursor.execute("""
                INSERT INTO notification_days (notification_id, weekday)
                VALUES (?, ?)
            """, (notification_id, weekday))

            self.conn.commit()
        except Exception as e:
            logger.error(f"Error saving fixed weekdays: {e}")
            print(f"Error saving fixed weekdays: {e}")
            raise

    async def get_notification_embed(self, notification_id: int) -> dict:
        try:
            self.cursor.execute("""
                SELECT title, description, color, image_url, thumbnail_url, footer, author, mention_message
                FROM bear_notification_embeds 
                WHERE notification_id = ?
            """, (notification_id,))

            result = self.cursor.fetchone()
            if result:
                return {
                    'title': result[0],
                    'description': result[1],
                    'color': result[2],
                    'image_url': result[3],
                    'thumbnail_url': result[4],
                    'footer': result[5],
                    'author': result[6],
                    'mention_message': result[7]
                }
            return None
        except Exception as e:
            logger.error(f"Error getting embed: {e}")
            print(f"Error getting embed: {e}")
            return None

    async def check_message_deletions(self):
        """Background task to delete messages when their scheduled time arrives"""
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            try:
                now = datetime.now(pytz.UTC)

                # Find messages ready to delete
                self.cursor.execute("""
                    SELECT id, message_id, channel_id
                    FROM notification_history
                    WHERE scheduled_delete_at IS NOT NULL
                      AND scheduled_delete_at <= ?
                      AND deleted_at IS NULL
                      AND message_id IS NOT NULL
                """, (now.isoformat(),))

                rows = self.cursor.fetchall()

                for history_id, message_id, channel_id in rows:
                    try:
                        channel = self.bot.get_channel(channel_id)
                        if channel:
                            try:
                                msg = await channel.fetch_message(message_id)
                                await msg.delete()
                            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                                # Message already deleted, no permission, or other error
                                pass
                    except Exception as e:
                        logger.error(f"Error deleting message {message_id}: {e}")
                        print(f"Error deleting message {message_id}: {e}")
                    finally:
                        # Mark as deleted regardless
                        self.cursor.execute("""
                            UPDATE notification_history
                            SET deleted_at = ?
                            WHERE id = ?
                        """, (now.isoformat(), history_id))

                self.conn.commit()

            except Exception as e:
                logger.error(f"Error in message deletion checker: {e}")
                print(f"Error in message deletion checker: {e}")

            await asyncio.sleep(10)  # Check every 10 seconds

    async def check_notifications(self):
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            try:

                self.cursor.execute("""
                    SELECT id, guild_id, channel_id, hour, minute, timezone, description,
                           notification_type, mention_type, repeat_enabled, repeat_minutes,
                           is_enabled, created_at, created_by, last_notification, next_notification,
                           event_type, instance_identifier, custom_delete_delay_minutes
                    FROM bear_notifications
                    WHERE is_enabled = 1 AND next_notification IS NOT NULL
                """)
                notifications = self.cursor.fetchall()

                now = datetime.now(pytz.UTC)
                for notification in notifications:
                    try:
                        with use_guild_theme(notification[1]):
                            await self.process_notification(notification)
                    except Exception as e:
                        logger.error(f"Error processing notification {notification[0]}: {e}")
                        print(f"Error processing notification {notification[0]}: {e}")
                        continue

            except Exception as e:
                logger.error(f"Error in notification checker: {e}")
                print(f"Error in notification checker: {e}")

            await asyncio.sleep(0.1)

    def get_guild_deletion_settings(self, guild_id: int) -> tuple[bool, int]:
        """Get deletion settings for a guild. Returns (enabled, default_delay_minutes)"""
        self.cursor.execute("""
            SELECT delete_messages_enabled, default_delete_delay_minutes
            FROM bear_trap_settings
            WHERE guild_id = ?
        """, (guild_id,))
        row = self.cursor.fetchone()
        if row:
            return (bool(row[0]), row[1])
        # Default if not found
        return (True, 60)

    def set_guild_deletion_settings(self, guild_id: int, enabled: bool, delay_minutes: int):
        self.cursor.execute("""
            INSERT INTO bear_trap_settings (guild_id, delete_messages_enabled, default_delete_delay_minutes)
            VALUES (?, ?, ?)
            ON CONFLICT(guild_id) DO UPDATE SET delete_messages_enabled = excluded.delete_messages_enabled,
                default_delete_delay_minutes = excluded.default_delete_delay_minutes
        """, (guild_id, int(enabled), delay_minutes))
        self.conn.commit()

    def calculate_delete_time(self, guild_id: int, event_type: str,
                              custom_delete_delay: int, notification_times: list, current_time: int,
                              sent_at: datetime) -> datetime | None:
        """Calculate when to delete a message. Returns None for non-last notifications."""
        is_last = (current_time == min(notification_times))

        if not is_last:
            # Non-last notifications will be deleted when next one is sent
            return None

        # This is the last notification - calculate delete time
        deletion_enabled, default_delay = self.get_guild_deletion_settings(guild_id)

        if not deletion_enabled:
            return None  # Deletion disabled

        # Determine delay in minutes
        delay_minutes = None

        # 1. Check for per-notification custom delay
        if custom_delete_delay is not None:
            delay_minutes = custom_delete_delay
        # 2. Check for event type duration
        elif event_type:
            from .notification_event_types import get_event_config
            event_config = get_event_config(event_type)
            if event_config:
                event_duration = event_config.get("duration_minutes", default_delay)
                # If event has 0 duration (like Daily Reset), use default delay instead
                delay_minutes = event_duration if event_duration > 0 else default_delay
            else:
                delay_minutes = default_delay
        # 3. Fall back to guild default
        else:
            delay_minutes = default_delay

        return sent_at + timedelta(minutes=delay_minutes)

    async def store_message_for_deletion(self, notification_id: int, notification_time: int,
                                          channel_id: int, message_id: int,
                                          scheduled_delete_at: datetime | None):
        """Store a sent message ID for later deletion"""
        current_time_str = datetime.now(pytz.UTC).strftime('%Y-%m-%d %H:%M:%S')
        delete_at_str = scheduled_delete_at.astimezone(pytz.UTC).isoformat() if scheduled_delete_at else None

        self.cursor.execute("""
            INSERT INTO notification_history
            (notification_id, notification_time, message_id, channel_id, scheduled_delete_at, sent_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (notification_id, notification_time, message_id, channel_id, delete_at_str, current_time_str))

    async def delete_previous_notifications(self, notification_id: int, channel_id: int,
                                            event_type: str = None, instance_identifier: str = None):
        """Delete messages from previous notifications (for non-last notifications).

        For multi-instance events (SvS, Castle Battle), also deletes messages from
        sibling instances of the same event type in the same channel.
        """
        try:
            channel = self.bot.get_channel(channel_id)
            if not channel:
                return

            # Find messages that should be deleted on next notification (scheduled_delete_at IS NULL)
            if event_type and instance_identifier:
                # Get sibling notification IDs (same event_type, same channel, different instance)
                self.cursor.execute("""
                    SELECT id FROM bear_notifications
                    WHERE channel_id = ?
                      AND event_type = ?
                      AND instance_identifier != ?
                      AND is_enabled = 1
                """, (channel_id, event_type, instance_identifier))
                sibling_ids = [row[0] for row in self.cursor.fetchall()]

                # Include current notification + siblings
                all_notification_ids = [notification_id] + sibling_ids
                placeholders = ','.join('?' * len(all_notification_ids))

                self.cursor.execute(f"""
                    SELECT id, message_id FROM notification_history
                    WHERE notification_id IN ({placeholders})
                      AND scheduled_delete_at IS NULL
                      AND deleted_at IS NULL
                      AND message_id IS NOT NULL
                """, all_notification_ids)
            else:
                # For non-multi-instance events
                self.cursor.execute("""
                    SELECT id, message_id FROM notification_history
                    WHERE notification_id = ?
                      AND scheduled_delete_at IS NULL
                      AND deleted_at IS NULL
                      AND message_id IS NOT NULL
                """, (notification_id,))

            rows = self.cursor.fetchall()
            for history_id, message_id in rows:
                try:
                    msg = await channel.fetch_message(message_id)
                    await msg.delete()
                except (discord.NotFound, discord.Forbidden, discord.HTTPException) as e:
                    # Message already deleted, no permission, or other error
                    pass
                finally:
                    # Mark as deleted regardless
                    self.cursor.execute("""
                        UPDATE notification_history
                        SET deleted_at = ?
                        WHERE id = ?
                    """, (datetime.now(pytz.UTC).isoformat(), history_id))

            self.conn.commit()
        except Exception as e:
            logger.error(f"Error deleting previous notifications: {e}")
            print(f"Error deleting previous notifications: {e}")

    def _notification_weekdays(self, notification_id):
        self.cursor.execute("SELECT weekday FROM notification_days WHERE notification_id = ?", (notification_id,))
        weekdays = set()
        for row in self.cursor.fetchall():
            weekdays.update(int(p) for p in row[0].split('|') if p)
        return weekdays

    async def process_notification(self, notification):
        id = None  # Initialize to avoid UnboundLocalError in exception handler
        try:
            (id, guild_id, channel_id, hour, minute, timezone, description,
             notification_type, mention_type, repeat_enabled, repeat_minutes,
             is_enabled, created_at, created_by, last_notification,
             next_notification, event_type, instance_identifier, custom_delete_delay_minutes) = notification

            if not is_enabled:
                return

            tz = get_timezone(timezone)
            now = datetime.now(tz)
            next_time = datetime.fromisoformat(next_notification)

            if next_time < now:
                if repeat_enabled:
                    if isinstance(repeat_minutes, int) and repeat_minutes > 0:
                        # Handle repeated notifications: Move next_time forward by missed intervals
                        time_diff = (now - next_time).total_seconds() / 60
                        periods_passed = int(time_diff / repeat_minutes) + 1
                        next_time = next_time + timedelta(minutes=repeat_minutes * periods_passed)

                    elif repeat_minutes == -1:
                        weekdays = self._notification_weekdays(id)
                        next_time = next_weekday_time(now, weekdays, hour, minute, tz) or next_time

                elif repeat_minutes == 0:
                    # Handle non-repeating notifications: Keep time, but set date to today
                    next_time = next_time.replace(year=now.year, month=now.month, day=now.day)

                    # If the updated time is still in the past, move it to tomorrow
                    if next_time < now:
                        next_time = next_time + timedelta(days=1)

                self.cursor.execute("""
                    UPDATE bear_notifications 
                    SET next_notification = ? 
                    WHERE id = ?
                """, (next_time.isoformat(), id))
                self.conn.commit()
                return

            time_until = next_time - now
            minutes_until = time_until.total_seconds() / 60

            if time_until.total_seconds() < -0.1:
                return

            notification_times = []

            if notification_type == 1:
                notification_times = [30, 10, 5, 0]
            elif notification_type == 2:
                notification_times = [10, 5, 0]
            elif notification_type == 3:
                notification_times = [5, 0]
            elif notification_type == 4:
                notification_times = [5]
            elif notification_type == 5:
                notification_times = [0]
            elif notification_type == 6:
                if description.startswith("CUSTOM_TIMES:"):
                    times_str = description.split("CUSTOM_TIMES:")[1].split("|")[0]
                    if ',' in times_str:
                        notification_times = [int(t.strip()) for t in times_str.split(',')]
                    else:
                        notification_times = [int(t.strip()) for t in times_str.split('-')]
                    description = description.split("|")[1]

            should_notify = False
            current_time = None

            for notify_time in notification_times:
                time_diff = abs(minutes_until - notify_time)
                if time_diff < 0.1:
                    # sent_at is stored as UTC wall time - compare in UTC, not the notification's timezone.
                    thirty_seconds_ago = (datetime.now(pytz.UTC) - timedelta(seconds=30)).strftime('%Y-%m-%d %H:%M:%S')

                    self.cursor.execute("""
                        SELECT COUNT(*) FROM notification_history 
                        WHERE notification_id = ? 
                        AND notification_time = ? 
                        AND sent_at >= ?
                    """, (id, notify_time, thirty_seconds_ago))

                    count = self.cursor.fetchone()[0]
                    if count == 0:
                        should_notify = True
                        current_time = notify_time
                    break

            if should_notify:
                # Resolve the channel only now, when we are actually about to send.
                channel = await self._resolve_send_channel(channel_id)
                if channel is None:
                    return

                # Recent Forbidden send: skip re-sends until the next confirmation window.
                fb_state = self.send_forbidden_state.get(channel_id)
                if fb_state and time.time() - fb_state['last'] < self.CHANNEL_CONFIRM_INTERVAL:
                    return

                # Delete previous notifications before sending new ones
                await self.delete_previous_notifications(id, channel_id, event_type, instance_identifier)

                # Track message IDs for deletion
                sent_message_ids = []

                mention_text = ""
                if mention_type == "everyone":
                    mention_text = "@everyone"
                elif mention_type.startswith("role_"):
                    role_id = int(mention_type.split("_")[1])
                    role = channel.guild.get_role(role_id)
                    if role:
                        mention_text = role.mention
                    else:
                        mention_text = f"Role {role_id}"
                elif mention_type.startswith("member_"):
                    member_id = int(mention_type.split("_")[1])
                    member = channel.guild.get_member(member_id)
                    if member is None:
                        try:
                            member = await channel.guild.fetch_member(member_id)
                        except (discord.NotFound, discord.HTTPException):
                            member = None
                    if member:
                        mention_text = member.mention
                    else:
                        mention_text = f"Member {member_id}"

                rounded_time = round(minutes_until)

                if rounded_time == 1:
                    time_unit = "minute"
                elif rounded_time < 60:
                    time_unit = "minutes"
                elif rounded_time == 60:
                    rounded_time = 1
                    time_unit = "hour"
                elif rounded_time < 1440:
                    rounded_time = round(rounded_time / 60)
                    time_unit = "hours"
                elif rounded_time == 1440:
                    rounded_time = 1
                    time_unit = "day"
                else:
                    rounded_time = round(rounded_time / 1440)
                    time_unit = "days"

                time_text = f"{rounded_time} {time_unit}"

                # Calculate event name, date, and time placeholders
                event_name = event_type if event_type else "Event"

                # Get event emoji from event_types config
                event_emoji = ""
                if event_type:
                    from .notification_event_types import get_event_icon
                    event_emoji = get_event_icon(event_type)

                # Format event time in user's timezone
                event_datetime = next_time.astimezone(tz)
                event_time = event_datetime.strftime("%H:%M")

                # Format event date as "MMM DD" (e.g., "Nov 15")
                event_date = event_datetime.strftime("%b %d")

                if "EMBED_MESSAGE:" in description:
                    try:
                        embed_data = await self.get_notification_embed(id)

                        if embed_data:
                            try:
                                embed = discord.Embed()

                                try:
                                    color_value = embed_data.get("color")
                                    if color_value is not None and str(color_value).strip() != '':
                                        embed.color = int(color_value)
                                    else:
                                        embed.color = discord.Color.blue()
                                except (ValueError, TypeError):
                                    embed.color = discord.Color.blue()

                                title = embed_data.get("title", "")
                                if title and isinstance(title, str):
                                    title = title.replace("%t", time_text)
                                    title = title.replace("{time}", time_text)
                                    title = title.replace("%n", event_name)
                                    title = title.replace("%e", event_time)
                                    title = title.replace("%d", event_date)
                                    title = title.replace("%i", event_emoji)
                                    if "@tag" in title or "{tag}" in title:
                                        title = title.replace("@tag", mention_text)
                                        title = title.replace("{tag}", mention_text)
                                    embed.title = title

                                embed_description = embed_data.get("description", "")

                                # Fall back to the instance default only when nothing is stored
                                if not embed_description and event_type and instance_identifier:
                                    from .notification_event_types import get_instance_defaults
                                    embed_description = get_instance_defaults(event_type).get(instance_identifier)

                                if embed_description and isinstance(embed_description, str):
                                    embed_description = embed_description.replace("%t", time_text)
                                    embed_description = embed_description.replace("{time}", time_text)
                                    embed_description = embed_description.replace("%n", event_name)
                                    embed_description = embed_description.replace("%e", event_time)
                                    embed_description = embed_description.replace("%d", event_date)
                                    embed_description = embed_description.replace("%i", event_emoji)
                                    if "@tag" in embed_description or "{tag}" in embed_description:
                                        embed_description = embed_description.replace("@tag", mention_text)
                                        embed_description = embed_description.replace("{tag}", mention_text)
                                    embed.description = embed_description

                                image_url = embed_data.get("image_url", "")
                                if image_url and isinstance(image_url,
                                                            str) and image_url.strip() and image_url.startswith(
                                        ('http://', 'https://')):
                                    embed.set_image(url=image_url)

                                thumbnail_url = embed_data.get("thumbnail_url", "")
                                if thumbnail_url and isinstance(thumbnail_url,
                                                                str) and thumbnail_url.strip() and thumbnail_url.startswith(
                                        ('http://', 'https://')):
                                    embed.set_thumbnail(url=thumbnail_url)

                                footer_text = embed_data.get("footer", "")
                                if footer_text and isinstance(footer_text, str):
                                    footer_text = footer_text.replace("%t", time_text)
                                    footer_text = footer_text.replace("{time}", time_text)
                                    footer_text = footer_text.replace("%n", event_name)
                                    footer_text = footer_text.replace("%e", event_time)
                                    footer_text = footer_text.replace("%d", event_date)
                                    footer_text = footer_text.replace("%i", event_emoji)
                                    if "@tag" in footer_text or "{tag}" in footer_text:
                                        footer_text = footer_text.replace("@tag", mention_text)
                                        footer_text = footer_text.replace("{tag}", mention_text)
                                    embed.set_footer(text=footer_text)

                                author_text = embed_data.get("author", "")
                                if author_text and isinstance(author_text, str):
                                    author_text = author_text.replace("%t", time_text)
                                    author_text = author_text.replace("{time}", time_text)
                                    author_text = author_text.replace("%n", event_name)
                                    author_text = author_text.replace("%e", event_time)
                                    author_text = author_text.replace("%d", event_date)
                                    author_text = author_text.replace("%i", event_emoji)
                                    if "@tag" in author_text or "{tag}" in author_text:
                                        author_text = author_text.replace("@tag", mention_text)
                                        author_text = author_text.replace("{tag}", mention_text)
                                    embed.set_author(name=author_text)

                                if embed.to_dict():
                                    if mention_text:
                                        mention_message = embed_data.get("mention_message", "")
                                        if mention_message:
                                            if "@tag" in mention_message or "{tag}" in mention_message:
                                                mention_message = mention_message.replace("@tag", mention_text)
                                                mention_message = mention_message.replace("{tag}", mention_text)
                                            else:
                                                mention_message = f"{mention_text} {mention_message}"
                                            mention_message = mention_message.replace("%t", time_text)
                                            mention_message = mention_message.replace("{time}", time_text)
                                            mention_message = mention_message.replace("%n", event_name)
                                            mention_message = mention_message.replace("%e", event_time)
                                            mention_message = mention_message.replace("%d", event_date)
                                            mention_message = mention_message.replace("%i", event_emoji)
                                            msg = await channel.send(mention_message)
                                            sent_message_ids.append(msg.id)
                                        else:  # Fallback: auto-generate from embed title
                                            if embed.title:
                                                mention_message = f"{mention_text} {embed.title}"
                                            else:  # Fallback to bare mention if no title for some reason
                                                mention_message = mention_text
                                            msg = await channel.send(mention_message)
                                            sent_message_ids.append(msg.id)
                                    msg = await channel.send(embed=embed)
                                    sent_message_ids.append(msg.id)
                                else:
                                    if rounded_time > 0:
                                        msg = await channel.send(
                                            f"{mention_text} ⏰ **Notification** will start in **{time_text}**!")
                                    else:
                                        msg = await channel.send(f"{mention_text} ⏰ **Notification**")
                                    sent_message_ids.append(msg.id)
                            except Exception as e:
                                logger.error(f"Error creating embed: {e}")
                                print(f"Error creating embed: {e}")
                                if rounded_time > 0:
                                    msg = await channel.send(
                                        f"{mention_text} ⏰ **Error sending embed notification** will start in **{time_text}**!")
                                else:
                                    msg = await channel.send(f"{mention_text} ⏰ **Error sending embed notification**")
                                sent_message_ids.append(msg.id)
                    except Exception as e:
                        logger.error(f"Error creating embed: {e}")
                        print(f"Error creating embed: {e}")
                        if rounded_time > 0:
                            msg = await channel.send(
                                f"{mention_text} ⏰ **Error sending embed notification** will start in **{time_text}**!")
                        else:
                            msg = await channel.send(f"{mention_text} ⏰ **Error sending embed notification**")
                        sent_message_ids.append(msg.id)
                else:
                    actual_description = description
                    if description.startswith("CUSTOM_TIMES:"):
                        parts = description.split("|", 1)
                        if len(parts) > 1:
                            actual_description = parts[1]

                    if actual_description.startswith("PLAIN_MESSAGE:"):
                        actual_description = actual_description.replace("PLAIN_MESSAGE:", "", 1)

                    if "@tag" in actual_description or "{tag}" in actual_description or "%t" in actual_description or "{time}" in actual_description or "%n" in actual_description or "%e" in actual_description or "%d" in actual_description or "%i" in actual_description:
                        message = actual_description
                        if "@tag" in message or "{tag}" in message:
                            message = message.replace("@tag", mention_text)
                            message = message.replace("{tag}", mention_text)
                        if "%t" in message:
                            message = message.replace("%t", time_text)
                        if "{time}" in message:
                            message = message.replace("{time}", time_text)
                        if "%n" in message:
                            message = message.replace("%n", event_name)
                        if "%e" in message:
                            message = message.replace("%e", event_time)
                        if "%d" in message:
                            message = message.replace("%d", event_date)
                        if "%i" in message:
                            message = message.replace("%i", event_emoji)
                        msg = await channel.send(message)
                        sent_message_ids.append(msg.id)
                    else:
                        if rounded_time > 0:
                            msg = await channel.send(
                                f"{mention_text} ⏰ **{actual_description}** will start in **{time_text}**!")
                        else:
                            msg = await channel.send(f"{mention_text} ⏰ **{actual_description}**")
                        sent_message_ids.append(msg.id)

                # Sends succeeded: clear Forbidden confirmations and refresh the last-known channel name.
                self.send_forbidden_state.pop(channel_id, None)
                channel_name = getattr(channel, "name", None)
                if channel_name:
                    self.cursor.execute(
                        "UPDATE bear_notifications SET channel_name = ? "
                        "WHERE id = ? AND (channel_name IS NULL OR channel_name != ?)",
                        (channel_name, id, channel_name),
                    )

                # Calculate when to delete messages
                scheduled_delete_at = self.calculate_delete_time(
                    guild_id, event_type, custom_delete_delay_minutes,
                    notification_times, current_time, now
                )

                # Store each sent message for deletion
                for message_id in sent_message_ids:
                    await self.store_message_for_deletion(
                        id, current_time, channel_id, message_id, scheduled_delete_at
                    )

                self.cursor.execute("""
                    UPDATE bear_notifications 
                    SET last_notification = ? 
                    WHERE id = ?
                """, (now.isoformat(), id))

                # Handle notification disabling for non-repeating notifications
                should_disable = False
                if not repeat_enabled and current_time == min(notification_times):
                    should_disable = True
                elif rounded_time == 0 and not repeat_enabled:
                    should_disable = True

                if should_disable:
                    # Build informative message
                    event_display = event_type if event_type else "Custom"
                    time_str = f"{hour:02d}:{minute:02d}"
                    desc_preview = description[:50] + "..." if len(description) > 50 else description
                    if "EMBED_MESSAGE:" in desc_preview:
                        desc_preview = "Embed notification"
                    elif desc_preview.startswith("CUSTOM_TIMES:"):
                        parts = desc_preview.split("|", 1)
                        if len(parts) > 1:
                            desc_preview = parts[1][:50]

                    logger.info(f"Notification {id} - {event_display} {time_str} ({desc_preview}) was disabled since it is not set to repeat")

                    self.cursor.execute("""
                        UPDATE bear_notifications
                        SET is_enabled = 0
                        WHERE id = ?
                    """, (id,))

                elif rounded_time == 0 and repeat_enabled:
                    if isinstance(repeat_minutes, int) and repeat_minutes > 0:
                        current_next = datetime.fromisoformat(next_notification)
                        next_time = current_next + timedelta(minutes=repeat_minutes)

                    elif repeat_minutes == -1:
                        weekdays = self._notification_weekdays(id)
                        next_time = next_weekday_time(max(now, next_time), weekdays, hour, minute, tz) or next_time

                    self.cursor.execute("""
                        UPDATE bear_notifications
                        SET next_notification = ?
                        WHERE id = ?
                    """, (next_time.isoformat(), id))

                self.conn.commit()

                # Notify schedule boards after sending notification
                schedule_cog = self.bot.get_cog("NotificationSchedule")
                if schedule_cog:
                    await schedule_cog.on_notification_sent(guild_id, channel_id)

        except discord.Forbidden:
            # Send permission lost on a cached channel: quarantine instead of retrying forever.
            await self._handle_send_forbidden(channel_id)
        except Exception as e:
            notif_id = id if id is not None else "unknown"
            error_msg = f"[ERROR] Error processing notification {notif_id}: {str(e)}\nType: {type(e)}\nTrace: {traceback.format_exc()}"
            logger.error(error_msg)
            print(error_msg)

    async def delete_notification(self, notification_id):
        try:
            # Ensure we're using the same connection as toggle_notification
            self.cursor.execute("""SELECT id, guild_id, channel_id FROM bear_notifications WHERE id = ?""", (notification_id,))
            result = self.cursor.fetchone()
            if not result:
                return False  # If the notification doesn't exist, return False

            notif_id, guild_id, channel_id = result

            # If the notification exists, proceed to delete
            self.cursor.execute("""DELETE FROM bear_notifications WHERE id = ?""", (notification_id,))
            self.conn.commit()  # Commit the changes using the same connection as toggle_notification

            # Notify schedule boards of deletion
            schedule_cog = self.bot.get_cog("NotificationSchedule")
            if schedule_cog:
                await schedule_cog.on_notification_deleted(guild_id, channel_id)

            return True
        except Exception as e:
            logger.error(f"Error deleting notification {notification_id}: {e}")
            print(f"[ERROR] Error deleting notification {notification_id}: {e}")
            return False

    async def delete_notifications(self, guild_id: int, notification_ids: list) -> "int | None":
        """Deletes the given notifications of one server. Returns how many, or None on a database error."""
        placeholders = ",".join("?" * len(notification_ids))
        try:
            self.cursor.execute(
                f"SELECT id, channel_id FROM bear_notifications WHERE guild_id = ? AND id IN ({placeholders})",
                (guild_id, *notification_ids))
            rows = self.cursor.fetchall()
            self.cursor.executemany("DELETE FROM bear_notifications WHERE id = ?", [(row[0],) for row in rows])
            self.conn.commit()
        except sqlite3.Error as e:
            self.conn.rollback()
            logger.error(f"Error deleting notifications {notification_ids}: {e}")
            return None

        schedule_cog = self.bot.get_cog("NotificationSchedule")
        if rows and schedule_cog:
            await schedule_cog.on_notifications_deleted(guild_id, sorted({row[1] for row in rows}))
        return len(rows)

    async def toggle_notification(self, notification_id: int, enabled: bool, skip_board_update: bool = False) -> bool:
        try:

            self.cursor.execute("""
                SELECT is_enabled, guild_id, channel_id FROM bear_notifications WHERE id = ?
            """, (notification_id,))
            result = self.cursor.fetchone()
            if not result:
                return False

            old_enabled, guild_id, channel_id = result

            self.cursor.execute("""
                UPDATE bear_notifications
                SET is_enabled = ?, auto_disabled_at = NULL
                WHERE id = ?
            """, (1 if enabled else 0, notification_id))
            self.conn.commit()

            # Notify schedule boards of toggle
            if not skip_board_update:
                schedule_cog = self.bot.get_cog("NotificationSchedule")
                if schedule_cog:
                    await schedule_cog.on_notification_toggled(guild_id, channel_id)

            return True
        except Exception as e:
            logger.error(f"Error toggling notification: {e}")
            print(f"Error toggling notification: {e}")
            return False

    async def show_notification_menu(self, interaction: discord.Interaction):
        if await self.check_admin(interaction):
            await NotificationMenu(self, interaction).display(interaction)

    async def check_admin(self, interaction: discord.Interaction) -> bool:
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have permission to use this command!",
                ephemeral=True
            )
            return False
        return True


async def setup(bot):
    await bot.add_cog(NotificationSystem(bot))