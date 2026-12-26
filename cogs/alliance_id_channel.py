"""
ID channel management. Configures channels where member IDs are displayed.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from contextlib import closing, suppress
from datetime import datetime, timedelta, timezone
import os
import asyncio
import time
from discord.ext import tasks
from . import info_message, ui_v2
from .pimp_my_bot import theme
from .bot_level_mapping import format_furnace_level, parse_state
from . import alliance_api_sync
from .alliance_api_sync import LookupBatch, look_up_new_member, store_new_member
from .alliance_member_edit import api_state_refusal, parse_edit_line
from .alliance import check_alliance_state
from .db_helpers import add_missing_columns, alliance_name_of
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
    if not (1 <= len(parts) <= 2) or not all(p.isdecimal() for p in parts):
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


def _all_channels():
    """[(channel_id, alliance_id, guild_id), ...] across every guild."""
    with closing(sqlite3.connect('db/id_channel.sqlite')) as db:
        return db.execute("SELECT channel_id, alliance_id, guild_id FROM id_channels").fetchall()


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
        os.makedirs(self.log_directory, exist_ok=True)
        self.invalid_format_warnings = {}  # {channel_id: last_warning_timestamp}
        self._seen = set()
        self._backlog_task = None

    def cog_unload(self):
        if self.check_channels_loop.is_running():
            self.check_channels_loop.cancel()
        if self._backlog_task and not self._backlog_task.done():
            self._backlog_task.cancel()

    def setup_database(self):
        os.makedirs('db', exist_ok=True)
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
            add_missing_columns(c, "id_channel_settings", {
                "delete_after": "INTEGER DEFAULT 10", "scan_limit": "INTEGER DEFAULT 50",
                "scan_enabled": "INTEGER DEFAULT 1", "respond_to_invalid": "INTEGER DEFAULT 0"})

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
            row = db.execute("SELECT * FROM id_channel_settings WHERE guild_id = ?", (guild_id,)).fetchone()
        # Merge with defaults so callers never KeyError if the schema is stale
        # (e.g. an admin's running install didn't yet pick up the ALTER TABLE
        # migration in setup_database).
        return defaults | dict(row or {})

    def save_guild_setting(self, guild_id, setting, value):
        """Setting is a column of id_channel_settings. A delete_after of 0 is stored as NULL, which keeps replies."""
        if setting == "delete_after":
            value = value or None
        with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
            db.execute("INSERT OR IGNORE INTO id_channel_settings (guild_id) VALUES (?)", (guild_id,))
            db.execute(f"UPDATE id_channel_settings SET {setting} = ? WHERE guild_id = ?", (value, guild_id))

    async def _show_processing(self, message, on):
        """Best-effort hourglass on a post while its player is looked up."""
        with suppress(discord.HTTPException):
            if on:
                await message.add_reaction(theme.hourglassIcon)
            else:
                await message.remove_reaction(theme.hourglassIcon, self.bot.user)

    async def _answer(self, message, emoji, text, delete_after):
        await message.add_reaction(emoji)
        await message.reply(text, delete_after=delete_after)

    async def _safe_answer(self, message, emoji, text, delete_after):
        """Best-effort `_answer` that won't raise if the bot lacks channel perms."""
        with suppress(discord.HTTPException):
            await message.add_reaction(emoji)
        with suppress(discord.HTTPException):
            await message.reply(text, delete_after=delete_after)

    async def refresh_info_message(self, channel_id, alliance_id, tracked_id=None):
        """Post, edit, pin or remove an alliance's standing info message to match its settings."""
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            return
        post, pin = await asyncio.to_thread(info_settings, alliance_id)
        content = None
        if post:
            alliance_name = await asyncio.to_thread(alliance_name_of, alliance_id) or "this alliance"
            content = await asyncio.to_thread(render_info_message, alliance_id, alliance_name)
        message_id = await info_message.refresh_info_message(
            self.bot, channel, (INFO_MSG_HEADING,), tracked_id, content, pin, "ID channel info message")
        if message_id != tracked_id:
            await asyncio.to_thread(set_info_message_id, channel_id, message_id)

    async def remove_info_message(self, channel_id, tracked_id=None):
        """Delete the info message - call before dropping an id_channels row."""
        channel = self.bot.get_channel(channel_id)
        if channel:
            await info_message.delete_messages(await info_message.find_info_messages(
                self.bot, channel, (INFO_MSG_HEADING,), tracked_id))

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

    async def warn_invalid_format(self, message, alliance_id):
        # Default off: silently ignore non-numeric posts in ID channels unless
        # the admin has opted in. Avoids embarrassing X-emoji spam if a busy
        # general channel was accidentally configured as an ID channel.
        settings = self.get_guild_settings(message.guild.id)
        if not settings['respond_to_invalid']:
            return

        channel_id = message.channel.id
        now = time.time()
        if now - self.invalid_format_warnings.get(channel_id, 0) < self.BACKOFF_DURATION:
            return

        self.invalid_format_warnings[channel_id] = now
        multistate = await asyncio.to_thread(asks_for_state, alliance_id)
        plain, detailed = id_format_examples(multistate)
        if multistate:
            hint = f"Please post your ID and state like {plain}, or {detailed} to include details."
        else:
            hint = f"Please post an ID like {plain}, or {detailed} to include details."
        await self._safe_answer(message, theme.deniedIcon, hint, settings['delete_after'])

    async def log_action(self, action_type: str, user_id: int, guild_id: int, details: dict):
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_file_path = os.path.join(self.log_directory, 'id_channel_log.txt')

        guild = self.bot.get_guild(guild_id)
        guild_name = guild.name if guild else "Unknown Server"

        user = guild.get_member(user_id) if guild else None
        if user is None:
            with suppress(Exception):
                user = await self.bot.fetch_user(user_id)
        if user is None:
            user_name = "Unknown User"
        else:
            user_name = f"{user.name}#{user.discriminator}" if user.discriminator != '0' else user.name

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
            invalid_channels, live_channels = [], []
            for channel_id, alliance_id, guild_id in _all_channels():
                channel = self.bot.get_channel(channel_id)
                if channel:
                    live_channels.append((channel, alliance_id, guild_id))
                elif await self._channel_confirmed_deleted(guild_id, channel_id):
                    invalid_channels.append(channel_id)

            await self.reconcile_info_messages()

            if invalid_channels:
                with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                    db.executemany("DELETE FROM id_channels WHERE channel_id = ?", [(cid,) for cid in invalid_channels])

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
            try:
                async for message in channel.history(limit=settings['scan_limit'], after=after):
                    if message.author.bot or any(reaction.me for reaction in message.reactions):
                        continue
                    await self._handle_post(message, alliance_id, warn_invalid, batch)
            except Exception as e:
                logger.error(f"ID channel: could not check channel {channel.id}: {e}")

    async def _handle_post(self, message, alliance_id, warn_invalid=True, batch=None):
        parsed = parse_id_post(message.content)
        if parsed:
            fid, given_name, given_level, given_state = parsed
            await self.process_fid(message, fid, alliance_id, given_state, given_name=given_name,
                                   given_level=given_level, batch=batch)
        elif warn_invalid:
            await self.warn_invalid_format(message, alliance_id)

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if message.author.bot or not message.guild:
            return

        try:
            with closing(sqlite3.connect('db/id_channel.sqlite')) as db, db:
                row = db.execute("SELECT alliance_id FROM id_channels WHERE channel_id = ?",
                                 (message.channel.id,)).fetchone()
            if row:
                await self._handle_post(message, row[0])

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

    async def _already_registered(self, message, fid, alliance_id, delete_after) -> bool:
        """Answers a post of an ID that already has an alliance, with an offer to move it when that's allowed."""
        with closing(sqlite3.connect('db/users.sqlite')) as db:
            existing = db.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()
        if existing is None:
            return False
        home = existing[0]
        if (int(home) if home else None) == alliance_id:
            await self._answer(message, theme.warnIcon, f"This ID ({fid}) is already registered in this alliance!",
                               delete_after)
            return True
        home_name = alliance_name_of(home)
        if home_name:
            if moves_allowed():
                await message.add_reaction(theme.warnIcon)
                await self._offer_move(message, fid, alliance_id, delete_after)
            else:
                await self._answer(message, theme.warnIcon,
                                   f"This ID ({fid}) is already registered in another alliance: `{home_name}`",
                                   delete_after)
            return True

        # Orphan: no alliance, or one that was deleted. Drop stale row and let registration proceed.
        with closing(sqlite3.connect('db/users.sqlite')) as db, db:
            db.execute("DELETE FROM users WHERE fid = ? AND alliance IS ?", (fid, home))
        logger.info(f"Self-healed orphan ID {fid} from missing alliance "
                    f"{home}; allowing registration into alliance {alliance_id}")
        return False

    async def _process_fid(self, message, fid, alliance_id, given_state, given_name, given_level, batch):
        delete_after = self.get_guild_settings(message.guild.id)['delete_after']

        try:
            if await self._already_registered(message, fid, alliance_id, delete_after):
                return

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
                    await self._answer(
                        message, theme.warnIcon,
                        f"{theme.infoIcon} This alliance has members in multiple states. "
                        f"Post your ID **and** state together, e.g. `{fid} 245`.", delete_after)
                    return
            finally:
                await self._show_processing(message, False)

            state_error = api_state_refusal(check_alliance_state(alliance_id, kid), member.kid, given_state)
            if state_error:
                await self._answer(message, theme.deniedIcon, f"{theme.deniedIcon} {state_error}", delete_after)
                return

            nickname = member.nickname
            furnace_lv = member.furnace_lv
            try:
                with closing(sqlite3.connect('db/users.sqlite')) as db, db:
                    db.execute("""
                        INSERT INTO users (fid, nickname, furnace_lv, kid, stove_lv_content, alliance)
                        VALUES (?, ?, ?, ?, NULL, ?)
                    """, (fid, nickname, furnace_lv, kid, alliance_id))
            except sqlite3.IntegrityError:
                await self._answer(message, theme.warnIcon, f"This ID ({fid}) was added by another process!",
                                   delete_after)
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

        except Exception as e:
            logger.error(f"Error in process_fid: {e}")
            print(f"Error in process_fid: {e}")
            await self._safe_answer(message, theme.deniedIcon, "An error occurred during the process!", delete_after)

    @tasks.loop(seconds=300)
    async def check_channels_loop(self):
        try:
            live = [(channel, alliance_id, guild_id) for channel_id, alliance_id, guild_id in _all_channels()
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