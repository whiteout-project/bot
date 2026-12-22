"""
ID channel management. Configures channels where member IDs are displayed.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from contextlib import closing
from datetime import datetime, timedelta, timezone
import os
import asyncio
import time
from discord.ext import tasks
from . import ui_v2
from .pimp_my_bot import theme
from .bot_level_mapping import format_furnace_level, parse_state
from . import alliance_api_sync
from .alliance_api_sync import LookupBatch, look_up_new_member, store_new_member
from .alliance_member_edit import api_state_refusal, parse_edit_line
from .alliance import check_alliance_state
from .alliance_registration import move_prompt, moves_allowed
from .gift_state_resolver import is_multistate

logger = logging.getLogger('alliance')


def parse_id_post(content):
    """`fid` or `fid state`, or the comma form `fid, name, level, state`.
    Commas keep a numeric name from being read as a state. Returns
    (fid, name, level, state) with None for anything omitted, or None if unusable."""
    text = (content or "").strip()
    if "," in text:
        parsed = parse_edit_line(text)
        if isinstance(parsed, str):
            return None
        fid, name, level, state = parsed[:4]  # members can't self-report power
        return int(fid), name, level, state

    parts = text.split()
    if not (1 <= len(parts) <= 2) or not all(p.isdigit() for p in parts):
        return None
    state = None
    if len(parts) == 2:
        state = parse_state(parts[1])
        if state is None:
            return None
    return int(parts[0]), None, None, state


HANDLED_MEMORY = 1000

# Changing this orphans info messages already pinned by older versions.
INFO_MSG_HEADING = "Post your in-game ID here"


def id_format_examples(multistate):
    """(plain, detailed) post examples - one source so every hint stays in step."""
    if multistate:
        return "`12345678 245`", "`12345678, Name, FC 10, 245`"
    return "`12345678`", "`12345678, Name, FC 10`"


def asks_for_state(alliance_id, api_on=None):
    """True when members must post their state: a multistate alliance without Player Sync to look it up."""
    if api_on is None:
        api_on = alliance_api_sync.api_available()
    return is_multistate(alliance_id) and not api_on


def render_info_message(alliance_id, alliance_name):
    """The standing message posted in an alliance's ID channel."""
    api_on = alliance_api_sync.api_available()
    multistate = asks_for_state(alliance_id, api_on)
    plain, detailed = id_format_examples(multistate)
    lines = [
        f"{theme.fidIcon} **{INFO_MSG_HEADING}**",
        f"Post your ID in this channel to join **{alliance_name}**. "
        f"The bot checks it and adds you.",
    ]
    if multistate:
        lines.append(
            f"{theme.globeIcon} This alliance has members in several states, so post your ID "
            f"**and** your state together: {plain}"
        )
    else:
        lines.append(f"{theme.fidIcon} Just your ID on its own: {plain}")
    if api_on:
        lines.append(f"{theme.userIcon} Your name and level are filled in for you. To set them yourself: {detailed}")
    else:
        lines.append(f"{theme.userIcon} To fill in your name and level too: {detailed}")
    return "\n".join(lines)


def info_settings(alliance_id):
    """(post, pin) for an alliance's ID channel info message."""
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
        row = conn.execute(
            "SELECT COALESCE(id_post_info_message, 0), COALESCE(id_pin_info_message, 1) "
            "FROM alliancesettings WHERE alliance_id = ?", (alliance_id,)).fetchone()
    return (bool(row[0]), bool(row[1])) if row else (False, True)


def set_info_settings(alliance_id, *, post=None, pin=None):
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
        conn.execute(
            "INSERT OR IGNORE INTO alliancesettings (alliance_id, channel_id, interval) "
            "VALUES (?, NULL, 0)", (alliance_id,))
        if post is not None:
            conn.execute("UPDATE alliancesettings SET id_post_info_message = ? WHERE alliance_id = ?",
                         (int(post), alliance_id))
        if pin is not None:
            conn.execute("UPDATE alliancesettings SET id_pin_info_message = ? WHERE alliance_id = ?",
                         (int(pin), alliance_id))
        conn.commit()


def channel_row_for_alliance(guild_id, alliance_id):
    """(channel_id, info_message_id) for an alliance's ID channel, or None."""
    with closing(sqlite3.connect('db/id_channel.sqlite', timeout=30.0)) as conn, conn:
        return conn.execute(
            "SELECT channel_id, info_message_id FROM id_channels "
            "WHERE guild_id = ? AND alliance_id = ?", (guild_id, alliance_id)).fetchone()


def all_channel_rows():
    """[(channel_id, alliance_id, info_message_id), ...] across every guild."""
    with closing(sqlite3.connect('db/id_channel.sqlite', timeout=30.0)) as conn, conn:
        return conn.execute(
            "SELECT channel_id, alliance_id, info_message_id FROM id_channels").fetchall()


def set_info_message_id(channel_id, message_id):
    with closing(sqlite3.connect('db/id_channel.sqlite', timeout=30.0)) as conn, conn:
        conn.execute("UPDATE id_channels SET info_message_id = ? WHERE channel_id = ?",
                     (message_id, channel_id))
        conn.commit()


class AllianceIDChannel(commands.Cog):
    BACKOFF_DURATION = 300  # 5 minutes between invalid format warnings per channel

    def __init__(self, bot):
        self.bot = bot
        self.setup_database()
        self.log_directory = 'log'
        if not os.path.exists(self.log_directory):
            os.makedirs(self.log_directory)

        self.invalid_format_warnings = {}  # {channel_id: last_warning_timestamp}
        self._seen = set()
        self._backlog_task = None

    def cog_unload(self):
        if self.check_channels_loop.is_running():
            self.check_channels_loop.cancel()
        if self._backlog_task and not self._backlog_task.done():
            self._backlog_task.cancel()

    def setup_database(self):
        if not os.path.exists('db'):
            os.makedirs('db')

        with closing(sqlite3.connect('db/id_channel.sqlite')) as conn:
            c = conn.cursor()
            c.execute('''CREATE TABLE IF NOT EXISTS id_channels
                         (guild_id INTEGER,
                          alliance_id INTEGER,
                          channel_id INTEGER,
                          created_at TEXT,
                          created_by INTEGER,
                          UNIQUE(guild_id, channel_id))''')

            c.execute('''CREATE TABLE IF NOT EXISTS id_channel_settings (
                         guild_id INTEGER PRIMARY KEY,
                         scan_enabled INTEGER DEFAULT 1,
                         scan_limit INTEGER DEFAULT 50,
                         delete_after INTEGER DEFAULT 10,
                         respond_to_invalid INTEGER DEFAULT 0
                     )''')

            # Migrate older installs: add columns introduced after the table existed.
            c.execute("PRAGMA table_info(id_channel_settings)")
            existing_cols = {row[1] for row in c.fetchall()}
            if "delete_after" not in existing_cols:
                c.execute("ALTER TABLE id_channel_settings ADD COLUMN delete_after INTEGER DEFAULT 10")
            if "scan_limit" not in existing_cols:
                c.execute("ALTER TABLE id_channel_settings ADD COLUMN scan_limit INTEGER DEFAULT 50")
            if "scan_enabled" not in existing_cols:
                c.execute("ALTER TABLE id_channel_settings ADD COLUMN scan_enabled INTEGER DEFAULT 1")
            if "respond_to_invalid" not in existing_cols:
                c.execute("ALTER TABLE id_channel_settings ADD COLUMN respond_to_invalid INTEGER DEFAULT 0")

            conn.commit()

    def get_guild_settings(self, guild_id):
        defaults = {
            'guild_id': guild_id,
            'scan_enabled': 1,
            'scan_limit': 50,
            'delete_after': 10,
            'respond_to_invalid': 0,
        }
        with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
            db.row_factory = sqlite3.Row
            cursor = db.cursor()
            cursor.execute("SELECT * FROM id_channel_settings WHERE guild_id = ?", (guild_id,))
            row = cursor.fetchone()
        if row is None:
            return defaults
        # Merge with defaults so callers never KeyError if the schema is stale
        # (e.g. an admin's running install didn't yet pick up the ALTER TABLE
        # migration in setup_database).
        result = dict(defaults)
        result.update(dict(row))
        return result

    def save_guild_setting(self, guild_id, setting, value):
        """Setting is a column of id_channel_settings. A delete_after of 0 is stored as NULL, which keeps replies."""
        self.ensure_guild_settings(guild_id)
        if setting == "delete_after":
            value = value or None
        with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
            db.execute(f"UPDATE id_channel_settings SET {setting} = ? WHERE guild_id = ?", (value, guild_id))

    def ensure_guild_settings(self, guild_id):
        with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
            cursor = db.cursor()
            cursor.execute("INSERT OR IGNORE INTO id_channel_settings (guild_id) VALUES (?)", (guild_id,))
            db.commit()

    async def _show_processing(self, message, on):
        """Best-effort hourglass on a post while its player is looked up."""
        try:
            if on:
                await message.add_reaction(theme.hourglassIcon)
            else:
                await message.remove_reaction(theme.hourglassIcon, self.bot.user)
        except discord.HTTPException:
            pass

    async def _safe_react_reply(self, message, emoji=None, content=None, *, delete_after=None):
        """Best-effort reaction/reply that won't raise if the bot lacks channel perms."""
        if emoji is not None:
            try:
                await message.add_reaction(emoji)
            except discord.HTTPException:
                pass
        if content is not None:
            try:
                await message.reply(content, delete_after=delete_after)
            except discord.HTTPException:
                pass

    def _looks_like_info_message(self, msg):
        """True if this is a bot-authored ID channel info message."""
        if self.bot.user is None or msg.author.id != self.bot.user.id:
            return False
        return INFO_MSG_HEADING in (msg.content or "")

    async def _find_info_messages(self, channel, tracked_id=None):
        """Bot-authored info messages in the channel - pins are bounded to <=50."""
        try:
            pins = await channel.pins()
        except (discord.Forbidden, discord.HTTPException):
            pins = []
        found = [m for m in pins if self._looks_like_info_message(m)]
        if tracked_id and not any(m.id == tracked_id for m in found):
            # Stored message may exist but be unpinned.
            try:
                msg = await channel.fetch_message(tracked_id)
                if self._looks_like_info_message(msg):
                    found.append(msg)
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                pass
        return found

    async def refresh_info_message(self, channel_id, alliance_id, tracked_id=None):
        """Post, edit, pin or remove an alliance's standing info message to match its settings."""
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            return
        post, pin = await asyncio.to_thread(info_settings, alliance_id)
        found = await self._find_info_messages(channel, tracked_id)

        if not post:
            for m in found:
                try:
                    await m.delete()
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    pass
            if tracked_id:
                await asyncio.to_thread(set_info_message_id, channel_id, None)
            return

        alliance_name = await asyncio.to_thread(self._alliance_name, alliance_id)
        content = await asyncio.to_thread(render_info_message, alliance_id, alliance_name)

        keep = next((m for m in found if m.id == tracked_id), None)
        if keep is None and found:
            keep = max(found, key=lambda m: m.created_at)
        for m in found:
            if keep is None or m.id != keep.id:
                try:
                    await m.delete()
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    pass

        if keep is None:
            try:
                keep = await channel.send(content)
            except (discord.Forbidden, discord.HTTPException):
                logger.warning(f"ID channel: cannot post info message in channel {channel_id}")
                return
            await asyncio.to_thread(set_info_message_id, channel_id, keep.id)
        else:
            if (keep.content or "") != content:
                try:
                    await keep.edit(content=content)
                except (discord.Forbidden, discord.HTTPException):
                    return
            if keep.id != tracked_id:
                await asyncio.to_thread(set_info_message_id, channel_id, keep.id)

        try:
            if pin and not keep.pinned:
                await keep.pin(reason="ID channel info message")
            elif not pin and keep.pinned:
                await keep.unpin(reason="ID channel info message pin turned off")
        except (discord.Forbidden, discord.HTTPException):
            pass

    async def remove_info_message(self, channel_id, tracked_id=None):
        """Delete the info message - call before dropping an id_channels row."""
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            return
        for m in await self._find_info_messages(channel, tracked_id):
            try:
                await m.delete()
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                pass

    async def refresh_alliance_info_message(self, guild_id, alliance_id):
        """Refresh one alliance's info message, if it has an ID channel here."""
        row = await asyncio.to_thread(channel_row_for_alliance, guild_id, alliance_id)
        if row:
            await self.refresh_info_message(row[0], alliance_id, row[1])

    async def reconcile_info_messages(self):
        """Bring every ID channel's info message in line with its alliance settings."""
        for channel_id, alliance_id, tracked_id in await asyncio.to_thread(all_channel_rows):
            try:
                await self.refresh_info_message(channel_id, alliance_id, tracked_id)
            except Exception as e:
                logger.error(f"ID channel info refresh failed for {channel_id}: {e}")

    def _alliance_name(self, alliance_id):
        with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
            row = conn.execute("SELECT name FROM alliance_list WHERE alliance_id = ?",
                               (alliance_id,)).fetchone()
        return row[0] if row else "this alliance"

    async def warn_invalid_format(self, message, alliance_id=None):
        # Default off: silently ignore non-numeric posts in ID channels unless
        # the admin has opted in. Avoids embarrassing X-emoji spam if a busy
        # general channel was accidentally configured as an ID channel.
        settings = self.get_guild_settings(message.guild.id)
        if not settings.get('respond_to_invalid', 0):
            return

        channel_id = message.channel.id
        now = time.time()
        last_warning = self.invalid_format_warnings.get(channel_id, 0)

        if now - last_warning < self.BACKOFF_DURATION:
            return

        self.invalid_format_warnings[channel_id] = now
        multistate = (alliance_id is not None
                      and await asyncio.to_thread(asks_for_state, alliance_id))
        plain, detailed = id_format_examples(multistate)
        if multistate:
            hint = f"Please post your ID and state like {plain}, or {detailed} to include details."
        else:
            hint = f"Please post an ID like {plain}, or {detailed} to include details."
        await self._safe_react_reply(
            message, theme.deniedIcon, hint,
            delete_after=settings['delete_after'],
        )

    async def log_action(self, action_type: str, user_id: int, guild_id: int, details: dict):
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_file_path = os.path.join(self.log_directory, 'id_channel_log.txt')
        
        guild = self.bot.get_guild(guild_id)
        guild_name = guild.name if guild else "Unknown Server"
        
        user_name = "Unknown User"
        if guild:
            member = guild.get_member(user_id)
            if member:
                user_name = f"{member.name}#{member.discriminator}" if member.discriminator != '0' else member.name
        
        if user_name == "Unknown User":
            try:
                user = await self.bot.fetch_user(user_id)
                if user:
                    user_name = f"{user.name}#{user.discriminator}" if user.discriminator != '0' else user.name
            except Exception:
                pass
        
        with open(log_file_path, 'a', encoding='utf-8') as log_file:
            log_file.write(f"\n{'='*50}\n")
            log_file.write(f"Timestamp: {timestamp}\n")
            log_file.write(f"Action: {action_type}\n")
            log_file.write(f"User: {user_name} (ID: {user_id})\n")
            log_file.write(f"Server: {guild_name} (ID: {guild_id})\n")
            log_file.write("Details:\n")
            for key, value in details.items():
                log_file.write(f"  {key}: {value}\n")
            log_file.write(f"{'='*50}\n")

    async def _channel_confirmed_deleted(self, guild_id, channel_id) -> bool:
        # An unavailable guild (outage) or a failed lookup must not wipe the config.
        guild = self.bot.get_guild(guild_id)
        if guild is None or guild.unavailable or guild.get_channel(channel_id) is not None:
            logger.warning(f"ID channel {channel_id} in guild {guild_id} not reachable; keeping its config.")
            return False
        try:
            await self.bot.fetch_channel(channel_id)
        except discord.NotFound:
            return True
        except discord.HTTPException as e:
            logger.warning(f"ID channel {channel_id} lookup failed ({e}); keeping its config.")
        return False

    @commands.Cog.listener()
    async def on_ready(self):
        try:
            with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                cursor = db.cursor()
                cursor.execute("SELECT channel_id, alliance_id, guild_id FROM id_channels")
                channels = cursor.fetchall()

            invalid_channels, live_channels = [], []
            for channel_id, alliance_id, guild_id in channels:
                channel = self.bot.get_channel(channel_id)
                if channel:
                    live_channels.append((channel, alliance_id, guild_id))
                elif await self._channel_confirmed_deleted(guild_id, channel_id):
                    invalid_channels.append(channel_id)

            await self.reconcile_info_messages()

            if invalid_channels:
                with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                    cursor = db.cursor()
                    placeholders = ','.join('?' * len(invalid_channels))
                    cursor.execute(f"""
                        DELETE FROM id_channels
                        WHERE channel_id IN ({placeholders})
                    """, invalid_channels)
                    db.commit()

            if not self.check_channels_loop.is_running():
                self.check_channels_loop.start()
            if self._backlog_task is None or self._backlog_task.done():
                self._backlog_task = asyncio.create_task(self.process_backlog(live_channels))

        except Exception as e:
            logger.error(f"Error in on_ready: {e}")
            print(f"Error in on_ready: {e}")

    async def process_backlog(self, channels):
        """Handles the last day's unhandled ID posts; stops asking Player Sync after its first failure."""
        batch = LookupBatch("ID channel: Player Sync lookup failed, so the rest of the startup "
                            "backlog uses the usual state check")
        try:
            await self._scan_history(channels, datetime.now(timezone.utc) - timedelta(days=1),
                                     warn_invalid=False, batch=batch)
        except Exception as e:
            logger.error(f"ID channel: startup backlog failed: {e}")

    async def _scan_history(self, channels, after, warn_invalid, batch=None):
        """Handles the unreacted ID posts since `after` in each (channel, alliance_id, guild_id)."""
        for channel, alliance_id, guild_id in channels:
            settings = self.get_guild_settings(guild_id)
            if not settings['scan_enabled']:
                continue
            async for message in channel.history(limit=settings['scan_limit'], after=after):
                if message.author.bot or any(reaction.me for reaction in message.reactions):
                    continue
                parsed = parse_id_post(message.content)
                if parsed is None:
                    if warn_invalid:
                        await self.warn_invalid_format(message, alliance_id)
                    continue
                fid, given_name, given_level, given_state = parsed
                await self.process_fid(message, fid, alliance_id, given_state, given_name=given_name,
                                       given_level=given_level, batch=batch)

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if message.author.bot or not message.guild:
            return

        try:
            with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                cursor = db.cursor()
                cursor.execute("SELECT alliance_id FROM id_channels WHERE channel_id = ?", (message.channel.id,))
                channel_info = cursor.fetchone()

            if not channel_info:
                return

            alliance_id = channel_info[0]
            parsed = parse_id_post(message.content)
            if parsed is None:
                await self.warn_invalid_format(message, alliance_id)
                return

            fid, given_name, given_level, given_state = parsed
            await self.process_fid(message, fid, alliance_id, given_state,
                                   given_name=given_name, given_level=given_level)

        except Exception as e:
            logger.error(f"Error in on_message: {e}")
            print(f"Error in on_message: {e}")

    async def process_fid(self, message, fid, alliance_id, given_state=None,
                          given_name=None, given_level=None, batch=None):
        """Handles each ID post once, though on_message, the backlog and the loop can all see it."""
        if message.id in self._seen:
            return
        if len(self._seen) >= HANDLED_MEMORY:
            self._seen.clear()
        self._seen.add(message.id)
        await self._process_fid(message, fid, alliance_id, given_state, given_name, given_level, batch)

    async def _offer_move(self, message, fid, alliance_id, delete_after):
        text, view = move_prompt(self.bot, fid, message.author.id, alliance_id, delete_after)
        text = f"ID `{fid}` is already registered. {text}"
        if view is None:
            await message.reply(text, delete_after=delete_after)
        else:
            view.message = await message.reply(text, view=view)

    async def _process_fid(self, message, fid, alliance_id, given_state, given_name, given_level, batch):
        settings = self.get_guild_settings(message.guild.id)
        delete_after = settings['delete_after']

        try:
            with closing(sqlite3.connect('db/users.sqlite')) as users_db, users_db:
                cursor = users_db.cursor()
                cursor.execute("SELECT alliance FROM users WHERE fid = ?", (fid,))
                existing_alliance = cursor.fetchone()

                if existing_alliance:
                    existing_alliance_id = int(existing_alliance[0]) if existing_alliance[0] else None
                    if existing_alliance_id == alliance_id:
                        await message.add_reaction(theme.warnIcon)
                        await message.reply(f"This ID ({fid}) is already registered in this alliance!", delete_after=delete_after)
                        return

                    with closing(sqlite3.connect('db/alliance.sqlite')) as alliance_db, alliance_db:
                        alliance_cursor = alliance_db.cursor()
                        alliance_cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (existing_alliance[0],))
                        alliance_name = alliance_cursor.fetchone()

                    if alliance_name:
                        await message.add_reaction(theme.warnIcon)
                        if moves_allowed():
                            await self._offer_move(message, fid, alliance_id, delete_after)
                            return
                        await message.reply(
                            f"This ID ({fid}) is already registered in another alliance: `{alliance_name[0]}`",
                            delete_after=delete_after
                        )
                        return

                    # Orphan: alliance was deleted from alliance_list. Drop stale row and let registration proceed.
                    cursor.execute(
                        "DELETE FROM users WHERE fid = ? AND alliance = ?",
                        (fid, existing_alliance[0]),
                    )
                    users_db.commit()
                    logger.info(
                        f"Self-healed orphan ID {fid} from deleted alliance "
                        f"{existing_alliance[0]}; allowing registration into alliance {alliance_id}"
                    )

            await self._show_processing(message, True)
            try:
                multistate = await asyncio.to_thread(is_multistate, alliance_id)
                # No state from the API or the post: one probe confirms the alliance's home state.
                member = await look_up_new_member(self.bot, fid, alliance_id, given_name, given_level,
                                                   probe=given_state is None and not multistate, batch=batch)
                kid = member.kid if member.kid is not None else given_state

                # Multistate alliance with no state known: once added they can't repost to fix
                # it, so ask up front - post `<id> <state>` together in one message.
                if kid is None and multistate:
                    await message.add_reaction(theme.warnIcon)
                    await message.reply(
                        f"{theme.infoIcon} This alliance has members in multiple states. "
                        f"Post your ID **and** state together, e.g. `{fid} 245`.",
                        delete_after=delete_after)
                    return
            finally:
                await self._show_processing(message, False)

            state_error = api_state_refusal(check_alliance_state(alliance_id, kid), member.kid, given_state)
            if state_error:
                await message.add_reaction(theme.deniedIcon)
                await message.reply(f"{theme.deniedIcon} {state_error}", delete_after=delete_after)
                return

            nickname = member.nickname
            furnace_lv = member.furnace_lv
            try:
                with closing(sqlite3.connect('db/users.sqlite')) as users_db, users_db:
                    cursor = users_db.cursor()
                    cursor.execute("SELECT alliance FROM users WHERE fid = ?", (fid,))
                    if cursor.fetchone():
                        await message.add_reaction(theme.warnIcon)
                        await message.reply(f"This ID ({fid}) was added by another process!", delete_after=delete_after)
                        return

                    cursor.execute("""
                        INSERT INTO users (fid, nickname, furnace_lv, kid, stove_lv_content, alliance)
                        VALUES (?, ?, ?, ?, NULL, ?)
                    """, (fid, nickname, furnace_lv, kid, alliance_id))
                    users_db.commit()
            except sqlite3.IntegrityError:
                await message.add_reaction(theme.warnIcon)
                await message.reply(f"This ID ({fid}) was added by another process!", delete_after=delete_after)
                return
            await store_new_member(member, fid)

            await message.add_reaction(theme.verifiedIcon)
            level = f"{theme.levelIcon} Level: {format_furnace_level(furnace_lv)}\n" if furnace_lv else ""
            await message.reply(view=ui_v2.post(
                f"{theme.verifiedIcon} {nickname} was added",
                f"{theme.fidIcon} ID: `{fid}`\n{level}"
                f"{theme.globeIcon} State: {kid if kid is not None else 'not known yet'}",
                color=theme.emColor3), allowed_mentions=ui_v2.NO_PINGS)

            await self.log_action(
                "ADD_MEMBER",
                message.author.id,
                message.guild.id,
                {"fid": fid, "nickname": nickname, "alliance_id": alliance_id}
            )
            return

        except Exception as e:
            logger.error(f"Error in process_fid: {e}")
            print(f"Error in process_fid: {e}")
            await self._safe_react_reply(
                message, theme.deniedIcon, "An error occurred during the process!",
                delete_after=delete_after,
            )

    @tasks.loop(seconds=300)
    async def check_channels_loop(self):
        try:
            with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                cursor = db.cursor()
                cursor.execute("SELECT channel_id, alliance_id, guild_id FROM id_channels")
                channels = cursor.fetchall()

            live = [(channel, alliance_id, guild_id) for channel_id, alliance_id, guild_id in channels
                    if (channel := self.bot.get_channel(channel_id))]
            await self._scan_history(live, datetime.now(timezone.utc) - timedelta(minutes=5), warn_invalid=True)

        except Exception as e:
            if '503' in str(e) or '502' in str(e) or 'connect error' in str(e).lower():
                logger.info(f"ID Channel check skipped — Discord temporarily unavailable: {e}")
            else:
                logger.error(f"Error in check_channels_loop: {e}")
                print(f"Error in check_channels_loop: {e}")

    @check_channels_loop.before_loop
    async def before_check_channels_loop(self):
        await self.bot.wait_until_ready()


class _NumberModal(discord.ui.Modal):
    """Asks for one whole number and saves it as an ID channel setting of this server."""

    def __init__(self, view, title: str, setting: str, label: str, value: int, lowest: int, highest: int):
        super().__init__(title=title)
        self.view = view
        self.setting = setting
        self.lowest, self.highest = lowest, highest
        self.number = discord.ui.TextInput(label=f"{label} ({lowest}-{highest})", default=str(value), max_length=3)
        self.add_item(self.number)

    async def on_submit(self, interaction: discord.Interaction):
        text = self.number.value.strip()
        if not text.isdecimal() or not self.lowest <= int(text) <= self.highest:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Enter a whole number between {self.lowest} "
                                          f"and {self.highest}.")
            return
        self.view.save(self.setting, int(text))
        await self.view.refresh(interaction)


def scan_limit_modal(view, value: int) -> discord.ui.Modal:
    return _NumberModal(view, "Scan Limit", "scan_limit", "Messages per channel", value, 1, 200)


def delete_after_modal(view, value: int | None) -> discord.ui.Modal:
    return _NumberModal(view, "Delete Replies", "delete_after", "Seconds, 0 = never", value or 0, 0, 300)


async def setup(bot):
    await bot.add_cog(AllianceIDChannel(bot)) 