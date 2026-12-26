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
from .db_helpers import add_missing_columns
from .notification_editor import EMBED_FIELDS
from .notification_event_types import (
    EVENT_CONFIG, cycle_repeat_minutes, get_event_config, get_instance_defaults, get_timezone)
from .notification_fields import CUSTOM_TIMES, SEND_TIMES, check_admin, fill_marks, web_link
from .notification_menu import NotificationMenu, PausedNotificationsNotice
from .pimp_my_bot import count_text, use_guild_theme

logger = logging.getLogger('notification')


def _format_paused_line(event_type, hour, minute, timezone, description, channel_label=None):
    """One human-readable line per paused notification for the quarantine DM."""
    description = description or ""
    if description.startswith("CUSTOM_TIMES:"):
        description = description.partition("|")[2]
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


def _send_times(notification_type: int, description: str) -> list[int]:
    """The minutes before the event at which this notification is sent."""
    if notification_type != CUSTOM_TIMES:
        return list(SEND_TIMES.get(notification_type, ()))
    if not description.startswith("CUSTOM_TIMES:"):
        return []
    times = description.removeprefix("CUSTOM_TIMES:").split("|")[0]
    return [int(part) for part in times.split("," if "," in times else "-")]


def _time_left_text(minutes: int) -> str:
    """The two largest units, like "1 day 2 hours" or "1 hour 15 minutes"."""
    days, rest = divmod(minutes, 1440)
    amounts = ((days, "day"), (rest // 60, "hour"), (rest % 60, "minute"))
    parts = [count_text(amount, unit) for amount, unit in amounts if amount]
    return " ".join(parts[:2]) or "0 minutes"


async def _mention_text(guild: discord.Guild, mention_type: str) -> str:
    if mention_type == "everyone":
        return "@everyone"
    kind, _, target = mention_type.partition("_")
    if kind == "role":
        role = guild.get_role(int(target))
        return role.mention if role else f"Role {target}"
    if kind == "member":
        member = guild.get_member(int(target))
        if member is None:
            try:
                member = await guild.fetch_member(int(target))
            except discord.HTTPException:
                pass
        return member.mention if member else f"Member {target}"
    return ""


def _build_embed(parts: dict, description: str | None, fill) -> discord.Embed:
    embed = discord.Embed(title=fill(parts["title"]) if parts["title"] else None,
                          description=fill(description) if description else None)
    try:
        embed.color = int(parts["color"])
    except (ValueError, TypeError):
        embed.color = discord.Color.blue()
    embed.set_image(url=web_link(parts["image_url"])).set_thumbnail(url=web_link(parts["thumbnail_url"]))
    if parts["footer"]:
        embed.set_footer(text=fill(parts["footer"]))
    if parts["author"]:
        embed.set_author(name=fill(parts["author"]))
    return embed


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

        # Message deletion settings
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_trap_settings (
                guild_id INTEGER PRIMARY KEY,
                delete_messages_enabled INTEGER DEFAULT 1,
                default_delete_delay_minutes INTEGER DEFAULT 60,
                show_daily_reset_on_schedule INTEGER DEFAULT 0
            )
        """)

        # Columns that tables of older versions lack
        add_missing_columns(self.cursor, "bear_notification_embeds", {"mention_message": "TEXT"})
        add_missing_columns(self.cursor, "bear_notifications", {
            "event_type": "TEXT",
            "wizard_batch_id": "TEXT",
            "instance_identifier": "TEXT",
            "auto_disabled_at": "TEXT",
            "custom_delete_delay_minutes": "INTEGER DEFAULT NULL",
            "channel_name": "TEXT DEFAULT NULL",  # last known, so pause messages can name a deleted channel
        })
        add_missing_columns(self.cursor, "notification_history", {
            "message_id": "BIGINT DEFAULT NULL",
            "channel_id": "BIGINT DEFAULT NULL",
            "scheduled_delete_at": "TIMESTAMP DEFAULT NULL",
            "deleted_at": "TIMESTAMP DEFAULT NULL",
        })
        add_missing_columns(self.cursor, "bear_trap_settings", {"show_daily_reset_on_schedule": "INTEGER DEFAULT 0"})

        # Initialize default settings for all guilds with notifications
        self.cursor.execute("""
            INSERT OR IGNORE INTO bear_trap_settings (guild_id, delete_messages_enabled, default_delete_delay_minutes, show_daily_reset_on_schedule)
            SELECT DISTINCT guild_id, 1, 60, 0 FROM bear_notifications
        """)

        self.conn.commit()
        self._apply_instance_descriptions()
        self._realign_biweekly_cycle()

    def _run_once(self, name: str, repair) -> int:
        """Runs a one-time repair of saved notifications. Returns how many rows it changed, 0 when it ran before."""
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS notification_repairs (
                name TEXT PRIMARY KEY,
                applied_at TEXT
            )
        """)
        if self.cursor.execute("SELECT 1 FROM notification_repairs WHERE name = ?", (name,)).fetchone():
            return 0
        updated = repair()
        self.cursor.execute("INSERT INTO notification_repairs (name, applied_at) VALUES (?, ?)",
                            (name, datetime.now().isoformat(timespec="seconds")))
        self.conn.commit()
        return updated

    def _realign_biweekly_cycle(self):
        """One-time repair for 2-weekly events that shipped configured as 4-weekly."""
        def repair() -> int:
            two_weekly = [event_type for event_type, config in EVENT_CONFIG.items() if config.get("cycle_weeks") == 2]
            return sum(self.cursor.execute("""
                UPDATE bear_notifications
                SET repeat_minutes = ?
                WHERE event_type = ? AND repeat_minutes = ?
            """, (cycle_repeat_minutes(event_type), event_type, 28 * 24 * 60)).rowcount for event_type in two_weekly)

        updated = self._run_once("biweekly_cycle", repair)
        if updated:
            logger.info(f"Corrected {updated} notifications from a 4-week to a 2-week repeat")
            print(f"[NOTIFICATIONS] Corrected {updated} notification(s) from a 4-week to a 2-week "
                  f"repeat - the mine event runs every 2 weeks")

    def _apply_instance_descriptions(self):
        """One-time repair giving phase and legion embeds their own default text."""
        def repair() -> int:
            return sum(self.cursor.execute("""
                UPDATE bear_notification_embeds
                SET description = ?
                WHERE description = ?
                AND notification_id IN (
                    SELECT id FROM bear_notifications
                    WHERE event_type = ? AND instance_identifier = ?
                )
            """, (description, config["description"], event_type, instance)).rowcount
                for event_type, config in EVENT_CONFIG.items()
                for instance, description in get_instance_defaults(event_type).items())

        updated = self._run_once("instance_descriptions", repair)
        if updated:
            logger.info(f"Applied per-instance default descriptions to {updated} notification embeds")
            print(f"[NOTIFICATIONS] Applied per-instance default descriptions to {updated} notification embeds")

    async def cog_load(self):
        self.notification_task = asyncio.create_task(self.check_notifications())
        self.deletion_task = asyncio.create_task(self.check_message_deletions())
        self._register_quarantine_views()
        asyncio.create_task(self._sweep_orphaned_notifications())

    async def cog_unload(self):
        self.notification_task.cancel()
        self.deletion_task.cancel()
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
        """Pauses every active notification of a channel or of a whole server. Returns how many."""
        column, value = ("channel_id", channel_id) if channel_id is not None else ("guild_id", guild_id)
        try:
            self.cursor.execute(
                f"SELECT id, description, guild_id, event_type, hour, minute, timezone, "
                f"channel_id, channel_name FROM bear_notifications "
                f"WHERE {column} = ? AND is_enabled = 1",
                (value,),
            )
            affected = self.cursor.fetchall()
            if not affected:
                return 0
            gid = affected[0][2]
            channel_label = self._channel_label(channel_id, affected[0][8]) if channel_id else None
            ts_iso = datetime.now(pytz.UTC).isoformat()
            self.cursor.execute(
                f"UPDATE bear_notifications SET is_enabled = 0, auto_disabled_at = ? "
                f"WHERE {column} = ? AND is_enabled = 1",
                (ts_iso, value),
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
            for _, desc, _, event_type, hour, minute, tz_name, row_channel_id, row_channel_name in affected[:10]:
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

    async def _update_boards(self, event: str, guild_id: int, channel_ids: list[int]):
        """Tells the schedule boards that notifications in these channels were sent or changed."""
        schedule_cog = self.bot.get_cog("NotificationSchedule")
        if schedule_cog:
            await schedule_cog.on_notifications_changed(event, guild_id, channel_ids)

    async def save_notification(self, guild_id: int, channel_id: int, start_date: datetime,
                                hour: int, minute: int, timezone: str, description: str,
                                created_by: int, notification_type: int, mention_type: str,
                                repeat_enabled: bool, repeat_minutes: int = 0,
                                selected_weekdays: list[int] = None, event_type: str = None, wizard_batch_id: str = None,
                                instance_identifier: str = None, embed_data: dict = None,
                                skip_board_update: bool = False) -> int:
        try:
            next_notification = get_timezone(timezone).localize(
                start_date.replace(hour=hour, minute=minute, second=0, microsecond=0, tzinfo=None))
            channel_name = getattr(self.bot.get_channel(channel_id), "name", None)
            self.cursor.execute("""
                INSERT INTO bear_notifications
                (guild_id, channel_id, hour, minute, timezone, description, notification_type,
                mention_type, repeat_enabled, repeat_minutes, created_by, next_notification, event_type, wizard_batch_id, instance_identifier, channel_name)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (guild_id, channel_id, hour, minute, timezone, description, notification_type,
                  mention_type, 1 if repeat_enabled else 0, repeat_minutes, created_by,
                  next_notification.isoformat(), event_type, wizard_batch_id, instance_identifier, channel_name))

            notification_id = self.cursor.lastrowid

            if embed_data:
                self._save_embed(notification_id, embed_data)
            if repeat_minutes == -1:
                self._save_weekdays(notification_id, selected_weekdays)

            self.conn.commit()

            if not skip_board_update:
                await self._update_boards("created", guild_id, [channel_id])

            return notification_id
        except Exception as e:
            logger.error(f"Error saving notification: {e}")
            print(f"Error saving notification: {e}")
            raise

    async def update_notification(self, notification_id: int, start_date: datetime, hour: int, minute: int,
                                  timezone: str, description: str, notification_type: int, mention_type: str,
                                  repeat_minutes: int = 0, selected_weekdays: list[int] = None,
                                  event_type: str = None, embed_data: dict = None,
                                  instance_identifier: str = None) -> bool:
        """Update an existing notification. The caller updates the schedule boards."""
        try:
            next_notification = get_timezone(timezone).localize(
                start_date.replace(hour=hour, minute=minute, second=0, microsecond=0, tzinfo=None))
            self.cursor.execute("""
                UPDATE bear_notifications
                SET hour = ?, minute = ?, timezone = ?, description = ?, notification_type = ?,
                    mention_type = ?, repeat_enabled = ?, repeat_minutes = ?, event_type = ?,
                    next_notification = ?, instance_identifier = ?
                WHERE id = ?
            """, (hour, minute, timezone, description, notification_type,
                  mention_type, 1 if repeat_minutes != 0 else 0, repeat_minutes, event_type,
                  next_notification.isoformat(), instance_identifier, notification_id))
            if embed_data:
                self.cursor.execute("DELETE FROM bear_notification_embeds WHERE notification_id = ?", (notification_id,))
                self._save_embed(notification_id, embed_data)
            if repeat_minutes != -1 or selected_weekdays:
                # Leaving weekday mode drops the day rows, or the startup repair migration re-enables them.
                self.cursor.execute("DELETE FROM notification_days WHERE notification_id = ?", (notification_id,))
            if repeat_minutes == -1 and selected_weekdays:
                self._save_weekdays(notification_id, selected_weekdays)
            self.conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error updating notification: {e}")
            print(f"Error updating notification: {e}")
            return False

    def _save_embed(self, notification_id: int, embed_data: dict):
        try:
            values = {name: embed_data.get(name) for name in EMBED_FIELDS}
            values["color"] = int(embed_data.get("color", discord.Color.blue().value))
            self.cursor.execute(
                f"INSERT INTO bear_notification_embeds (notification_id, {', '.join(values)}) "
                f"VALUES ({', '.join('?' * (len(values) + 1))})", (notification_id, *values.values()))
            self.conn.commit()
        except Exception as e:
            logger.error(f"Error saving embed: {e}")
            print(f"Error saving embed: {e}")

    def _save_weekdays(self, notification_id: int, weekdays: list[int]):
        if not weekdays:
            raise ValueError("Weekdays list is empty")
        self.cursor.execute("INSERT INTO notification_days (notification_id, weekday) VALUES (?, ?)",
                            (notification_id, "|".join(map(str, sorted(weekdays)))))

    def _load_embed(self, notification_id: int) -> dict | None:
        try:
            self.cursor.execute(f"SELECT {', '.join(EMBED_FIELDS)} FROM bear_notification_embeds "
                                "WHERE notification_id = ?", (notification_id,))
            row = self.cursor.fetchone()
            return dict(zip(EMBED_FIELDS, row)) if row else None
        except Exception as e:
            logger.error(f"Error getting embed: {e}")
            print(f"Error getting embed: {e}")
            return None

    async def _delete_sent_message(self, channel, history_id: int, message_id: int):
        """Deletes a sent message. It counts as deleted even when Discord refuses."""
        try:
            if channel:
                message = await channel.fetch_message(message_id)
                await message.delete()
        except discord.HTTPException:
            pass
        finally:
            self.cursor.execute("UPDATE notification_history SET deleted_at = ? WHERE id = ?",
                                (datetime.now(pytz.UTC).isoformat(), history_id))
            self.conn.commit()  # before the next message: an open write locks the database for the whole bot

    async def check_message_deletions(self):
        """Background task to delete messages when their scheduled time arrives"""
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            try:
                # Find messages ready to delete
                self.cursor.execute("""
                    SELECT id, message_id, channel_id
                    FROM notification_history
                    WHERE scheduled_delete_at IS NOT NULL
                      AND scheduled_delete_at <= ?
                      AND deleted_at IS NULL
                      AND message_id IS NOT NULL
                """, (datetime.now(pytz.UTC).isoformat(),))

                for history_id, message_id, channel_id in self.cursor.fetchall():
                    try:
                        await self._delete_sent_message(self.bot.get_channel(channel_id), history_id, message_id)
                    except Exception as e:
                        logger.error(f"Error deleting message {message_id}: {e}")
                        print(f"Error deleting message {message_id}: {e}")

                self.conn.commit()

            except Exception as e:
                logger.error(f"Error in message deletion checker: {e}")
                print(f"Error in message deletion checker: {e}")

            await asyncio.sleep(10)  # Check every 10 seconds

    async def check_notifications(self):
        await self.bot.wait_until_ready()
        previous = None
        while not self.bot.is_closed():
            # One time for the whole round: sending takes a while, and everything due now has to go out.
            now = datetime.now(pytz.UTC)
            try:
                self.cursor.execute("""
                    SELECT id, guild_id, channel_id, hour, minute, timezone, description,
                           notification_type, mention_type, repeat_enabled, repeat_minutes,
                           is_enabled, created_at, created_by, last_notification, next_notification,
                           event_type, instance_identifier, custom_delete_delay_minutes
                    FROM bear_notifications
                    WHERE is_enabled = 1 AND next_notification IS NOT NULL
                """)
                for notification in self.cursor.fetchall():
                    try:
                        with use_guild_theme(notification[1]):
                            await self.process_notification(notification, now, previous)
                    except Exception as e:
                        logger.error(f"Error processing notification {notification[0]}: {e}")
                        print(f"Error processing notification {notification[0]}: {e}")

            except Exception as e:
                logger.error(f"Error in notification checker: {e}")
                print(f"Error in notification checker: {e}")

            previous = now
            await asyncio.sleep(0.1)

    def get_guild_deletion_settings(self, guild_id: int) -> tuple[bool, int]:
        """Get deletion settings for a guild. Returns (enabled, default_delay_minutes)"""
        self.cursor.execute("""
            SELECT delete_messages_enabled, default_delete_delay_minutes
            FROM bear_trap_settings
            WHERE guild_id = ?
        """, (guild_id,))
        row = self.cursor.fetchone()
        return (bool(row[0]), row[1]) if row else (True, 60)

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
        if current_time != min(notification_times):
            return None  # deleted when the next one is sent

        deletion_enabled, default_delay = self.get_guild_deletion_settings(guild_id)
        if not deletion_enabled:
            return None

        delay_minutes = custom_delete_delay
        if delay_minutes is None:
            # Events without a duration (custom ones and Daily Reset) use the default delay
            delay_minutes = (get_event_config(event_type) or {}).get("duration_minutes") or default_delay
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

            notification_ids = [notification_id]
            if event_type and instance_identifier:
                self.cursor.execute("""
                    SELECT id FROM bear_notifications
                    WHERE channel_id = ?
                      AND event_type = ?
                      AND instance_identifier != ?
                      AND is_enabled = 1
                """, (channel_id, event_type, instance_identifier))
                notification_ids += [row[0] for row in self.cursor.fetchall()]

            # Messages without a delete time stay until the next notification
            placeholders = ','.join('?' * len(notification_ids))
            self.cursor.execute(f"""
                SELECT id, message_id FROM notification_history
                WHERE notification_id IN ({placeholders})
                  AND scheduled_delete_at IS NULL
                  AND deleted_at IS NULL
                  AND message_id IS NOT NULL
            """, notification_ids)
            for history_id, message_id in self.cursor.fetchall():
                await self._delete_sent_message(channel, history_id, message_id)

            self.conn.commit()
        except Exception as e:
            logger.error(f"Error deleting previous notifications: {e}")
            print(f"Error deleting previous notifications: {e}")

    def _notification_weekdays(self, notification_id):
        self.cursor.execute("SELECT weekday FROM notification_days WHERE notification_id = ?", (notification_id,))
        return {int(day) for (days,) in self.cursor.fetchall() for day in days.split('|') if day}

    def _next_after_missed(self, notification_id, next_time: datetime, now: datetime, hour: int, minute: int, tz,
                           repeat_enabled, repeat_minutes) -> datetime:
        """The next event time of a notification whose event time is in the past."""
        if repeat_enabled:
            if repeat_minutes == -1:
                weekdays = self._notification_weekdays(notification_id)
                return next_weekday_time(now, weekdays, hour, minute, tz) or next_time
            if isinstance(repeat_minutes, int) and repeat_minutes > 0:
                minutes_late = (now - next_time).total_seconds() / 60
                return next_time + timedelta(minutes=repeat_minutes * (int(minutes_late / repeat_minutes) + 1))
        elif repeat_minutes == 0:
            next_time = next_time.replace(year=now.year, month=now.month, day=now.day)
            if next_time < now:
                next_time += timedelta(days=1)
        return next_time

    def _sent_recently(self, notification_id, notify_time: int) -> bool:
        # sent_at is stored as UTC wall time - compare in UTC, not the notification's timezone.
        thirty_seconds_ago = (datetime.now(pytz.UTC) - timedelta(seconds=30)).strftime('%Y-%m-%d %H:%M:%S')
        self.cursor.execute("""
            SELECT 1 FROM notification_history
            WHERE notification_id = ?
            AND notification_time = ?
            AND sent_at >= ?
        """, (notification_id, notify_time, thirty_seconds_ago))
        return self.cursor.fetchone() is not None

    async def _send_messages(self, channel, notification_id, description: str, event_type: str | None,
                             instance_identifier: str | None, mention: str, fill, starts_in: str) -> list[int]:
        """Sends a notification. Returns the IDs of its messages."""
        sent_message_ids = []

        async def send(*args, **kwargs):
            sent_message_ids.append((await channel.send(*args, **kwargs)).id)

        if "EMBED_MESSAGE:" not in description:
            if description.startswith("CUSTOM_TIMES:") and "|" in description:
                description = description.partition("|")[2]
            text = description.removeprefix("PLAIN_MESSAGE:")
            message = fill(text)
            await send(message if message != text else f"{mention} ⏰ **{text}**{starts_in}")
            return sent_message_ids

        parts = self._load_embed(notification_id)
        if not parts:
            return sent_message_ids

        def report(e):
            logger.error(f"Error creating embed: {e}")
            print(f"Error creating embed: {e}")
        plain_text = f"{mention} ⏰ **Error sending embed notification**{starts_in}"
        try:
            embed = _build_embed(
                parts, parts["description"] or get_instance_defaults(event_type).get(instance_identifier), fill)
            above = parts["mention_message"]
            if above:
                text = fill(above) if "@tag" in above or "{tag}" in above else f"{mention} {fill(above)}"
            else:
                text = f"{mention} {embed.title or ''}" if mention else ""
            if text.strip():
                await send(text.strip())
            await send(embed=embed)
        except Exception as e:
            report(e)
            try:
                await send(plain_text)
            except Exception as e:  # one more try, so the reminder isn't lost
                report(e)
                await send(plain_text)
        return sent_message_ids

    async def process_notification(self, notification, now: datetime | None = None, previous: datetime | None = None):
        """Sends a notification when it's due. `previous` is when the round before `now` started."""
        (id, guild_id, channel_id, hour, minute, timezone, description,
         notification_type, mention_type, repeat_enabled, repeat_minutes,
         _, _, _, _, next_notification, event_type, instance_identifier, custom_delete_delay_minutes) = notification
        try:
            tz = get_timezone(timezone)
            now = now.astimezone(tz) if now else datetime.now(tz)
            next_time = datetime.fromisoformat(next_notification)
            notification_times = _send_times(notification_type, description)
            minutes_until = (next_time - now).total_seconds() / 60
            # Minutes the round before this one took. What became due meanwhile is sent now, unless the PC slept.
            round_took = min(10, (now - previous).total_seconds() / 60) if previous else 0
            missed = next((minutes for minutes in notification_times
                           if minutes_until - minutes <= -0.1 <= minutes_until - minutes + round_took - 0.2), None)

            if next_time < now and missed is None:
                next_time = self._next_after_missed(id, next_time, now, hour, minute, tz, repeat_enabled, repeat_minutes)
                self.cursor.execute("UPDATE bear_notifications SET next_notification = ? WHERE id = ?",
                                    (next_time.isoformat(), id))
                self.conn.commit()
                return

            current_time = next((minutes for minutes in notification_times if abs(minutes_until - minutes) < 0.1), missed)
            if current_time is None or self._sent_recently(id, current_time):
                return
            if notification_type == CUSTOM_TIMES:
                description = description.partition("|")[2]

            # Resolve the channel only now, when we are actually about to send.
            channel = await self._resolve_send_channel(channel_id)
            if channel is None:
                return

            # Recent Forbidden send: skip re-sends until the next confirmation window.
            fb_state = self.send_forbidden_state.get(channel_id)
            if fb_state and time.time() - fb_state['last'] < self.CHANNEL_CONFIRM_INTERVAL:
                return

            await self.delete_previous_notifications(id, channel_id, event_type, instance_identifier)

            mention = await _mention_text(channel.guild, mention_type)
            rounded_time = max(0, round(minutes_until))
            time_text = _time_left_text(rounded_time)
            start = next_time.astimezone(tz)

            def fill(text: str) -> str:
                return fill_marks(text, event_type, start, time_text, mention)
            sent_message_ids = await self._send_messages(
                channel, id, description, event_type, instance_identifier, mention, fill,
                f" will start in **{time_text}**!" if rounded_time > 0 else "")

            # Sends succeeded: clear Forbidden confirmations and refresh the last-known channel name.
            self.send_forbidden_state.pop(channel_id, None)
            channel_name = getattr(channel, "name", None)
            if channel_name:
                self.cursor.execute(
                    "UPDATE bear_notifications SET channel_name = ? "
                    "WHERE id = ? AND (channel_name IS NULL OR channel_name != ?)",
                    (channel_name, id, channel_name),
                )

            scheduled_delete_at = self.calculate_delete_time(
                guild_id, event_type, custom_delete_delay_minutes,
                notification_times, current_time, now
            )
            for message_id in sent_message_ids:
                await self.store_message_for_deletion(
                    id, current_time, channel_id, message_id, scheduled_delete_at
                )

            self.cursor.execute("UPDATE bear_notifications SET last_notification = ? WHERE id = ?", (now.isoformat(), id))

            if repeat_enabled:
                if rounded_time == 0:
                    if repeat_minutes == -1:
                        weekdays = self._notification_weekdays(id)
                        next_time = next_weekday_time(max(now, next_time), weekdays, hour, minute, tz) or next_time
                    elif isinstance(repeat_minutes, int) and repeat_minutes > 0:
                        next_time += timedelta(minutes=repeat_minutes)
                    self.cursor.execute("UPDATE bear_notifications SET next_notification = ? WHERE id = ?",
                                        (next_time.isoformat(), id))
            elif rounded_time == 0 or current_time == min(notification_times):
                desc_preview = "Embed notification" if "EMBED_MESSAGE:" in description else \
                    description[:50] + ("..." if len(description) > 50 else "")
                logger.info(f"Notification {id} - {event_type or 'Custom'} {hour:02d}:{minute:02d} ({desc_preview}) "
                            "was disabled since it is not set to repeat")
                self.cursor.execute("UPDATE bear_notifications SET is_enabled = 0 WHERE id = ?", (id,))

            self.conn.commit()
            await self._update_boards("sent", guild_id, [channel_id])

        except discord.Forbidden:
            # Send permission lost on a cached channel: quarantine instead of retrying forever.
            await self._handle_send_forbidden(channel_id)
        except Exception as e:
            error_msg = f"[ERROR] Error processing notification {id}: {str(e)}\nType: {type(e)}\nTrace: {traceback.format_exc()}"
            logger.error(error_msg)
            print(error_msg)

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

        if rows:
            await self._update_boards("deleted", guild_id, sorted({row[1] for row in rows}))
        return len(rows)

    async def toggle_notification(self, notification_id: int, enabled: bool, skip_board_update: bool = False) -> bool:
        try:
            self.cursor.execute("SELECT guild_id, channel_id FROM bear_notifications WHERE id = ?", (notification_id,))
            result = self.cursor.fetchone()
            if not result:
                return False
            guild_id, channel_id = result

            self.cursor.execute("""
                UPDATE bear_notifications
                SET is_enabled = ?, auto_disabled_at = NULL
                WHERE id = ?
            """, (1 if enabled else 0, notification_id))
            self.conn.commit()

            if not skip_board_update:
                await self._update_boards("toggled", guild_id, [channel_id])

            return True
        except Exception as e:
            logger.error(f"Error toggling notification: {e}")
            print(f"Error toggling notification: {e}")
            return False

    async def show_notification_menu(self, interaction: discord.Interaction):
        if await check_admin(interaction):
            await NotificationMenu(self, interaction).display(interaction)


async def setup(bot):
    await bot.add_cog(NotificationSystem(bot))