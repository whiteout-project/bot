"""
Core bot operations. Admin management, alliance control messages, and bot settings.
"""
import discord
from discord.ext import commands
import os
import re
import sys
import sqlite3
import asyncio
import requests
import logging
from .permission_handler import PermissionManager
from . import ui_v2
from .bot_restart import is_container
from .pimp_my_bot import theme, menu_timeout, use_guild_theme

logger = logging.getLogger('bot')


async def _global_only(interaction: discord.Interaction, what: str) -> bool:
    if PermissionManager.is_admin(interaction.user.id)[1]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can {what}.")
    return False


class BotOperations(commands.Cog):
    def __init__(self, bot, conn):
        self.bot = bot
        self.conn = conn
        self.settings_db = sqlite3.connect('db/settings.sqlite', timeout=30.0, check_same_thread=False)
        self.settings_cursor = self.settings_db.cursor()
        self.alliance_db = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.c_alliance = self.alliance_db.cursor()
        self.setup_database()

    def get_current_version(self):
        """Get current version from version file"""
        try:
            if os.path.exists("version"):
                with open("version", "r") as f:
                    return f.read().strip()
            return "v0.0.0"
        except Exception:
            return "v0.0.0"
        
    def setup_database(self):
        try:
            self.settings_cursor.execute("""
                CREATE TABLE IF NOT EXISTS admin (
                    id INTEGER PRIMARY KEY,
                    is_initial INTEGER DEFAULT 0
                )
            """)

            self.settings_cursor.execute("""
                CREATE TABLE IF NOT EXISTS adminserver (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    admin INTEGER NOT NULL,
                    alliances_id INTEGER NOT NULL,
                    FOREIGN KEY (admin) REFERENCES admin(id),
                    UNIQUE(admin, alliances_id)
                )
            """)

            # Migration: add is_owner column for the explicit Bot Owner anchor.
            # is_owner=1 means THE bot owner (recovery anchor, can't be removed
            # except via explicit Transfer Owner). is_initial=1 means Global
            # tier (multiple allowed). is_owner always implies is_initial.
            self.settings_cursor.execute("PRAGMA table_info(admin)")
            admin_cols = [row[1] for row in self.settings_cursor.fetchall()]
            if 'is_owner' not in admin_cols:
                self.settings_cursor.execute(
                    "ALTER TABLE admin ADD COLUMN is_owner INTEGER DEFAULT 0"
                )

            # Single-row table storing the bot's Discord activity status.
            self.settings_cursor.execute("""
                CREATE TABLE IF NOT EXISTS bot_presence (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    activity_type TEXT NOT NULL DEFAULT 'playing',
                    activity_text TEXT NOT NULL DEFAULT 'Whiteout Survival',
                    activity_url TEXT
                )
            """)
            self.settings_cursor.execute(
                "INSERT OR IGNORE INTO bot_presence (id) VALUES (1)"
            )

            self.settings_db.commit()
            self._backfill_owner_if_needed()

        except Exception as e:
            logger.error(f"Error setting up database: {e}")
            print(f"Error setting up database: {e}")

    def _backfill_owner_if_needed(self):
        """One-shot owner backfill on startup.

        - If any admin already has is_owner=1: no-op (idempotent).
        - If exactly one admin has is_initial=1: promote that admin to owner.
        - Otherwise (0 or >=2 globals, no owner yet): leave unset, log a
          console banner so the actual host knows to claim ownership the
          first time they open Settings → Permissions.
        """
        self.settings_cursor.execute("SELECT 1 FROM admin WHERE is_owner = 1 LIMIT 1")
        if self.settings_cursor.fetchone():
            return

        self.settings_cursor.execute("SELECT id FROM admin WHERE is_initial = 1")
        globals_ = [row[0] for row in self.settings_cursor.fetchall()]

        if len(globals_) == 1:
            self.settings_cursor.execute(
                "UPDATE admin SET is_owner = 1 WHERE id = ?", (globals_[0],)
            )
            self.settings_db.commit()
            logger.info(f"[OWNER-CLAIM] Auto-promoted single Global admin {globals_[0]} to Bot Owner.")
        elif len(globals_) >= 2:
            msg = (
                f"[OWNER-CLAIM] {len(globals_)} Global admins detected, no Bot Owner is set. "
                f"The first Global admin to open Settings -> Permissions and click 'Claim Bot Owner' "
                f"becomes the permanent owner."
            )
            logger.warning(msg)
        # len(globals_) == 0: brand-new install. The first admin created via
        # the new Add Admin flow gets is_initial=1, is_owner=1 atomically.

    async def cog_load(self):
        # Gateway parser hooks run before views, commands and listeners, so their context is in place for every check.
        parsers = self.bot._connection.parsers
        self._original_parsers = {
            "INTERACTION_CREATE": parsers["INTERACTION_CREATE"],
            "MESSAGE_CREATE": parsers["MESSAGE_CREATE"],
        }

        def parse_interaction(data):
            guild_id = int(data["guild_id"]) if data.get("guild_id") else None
            member = data.get("member") or {}
            role_ids = [int(r) for r in member.get("roles", [])]
            user_id = (member.get("user") or {}).get("id")
            if role_ids and user_id:
                PermissionManager.cache_member_role_grant(int(user_id), role_ids, guild_id)
            with use_guild_theme(guild_id):
                self._original_parsers["INTERACTION_CREATE"](data)

        def parse_message(data):
            guild_id = int(data["guild_id"]) if data.get("guild_id") else None
            with use_guild_theme(guild_id):
                self._original_parsers["MESSAGE_CREATE"](data)

        parsers["INTERACTION_CREATE"] = parse_interaction
        parsers["MESSAGE_CREATE"] = parse_message

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        self.bot._connection.parsers.update(getattr(self, "_original_parsers", {}))
        try:
            self.settings_db.close()
            self.alliance_db.close()
            if hasattr(self, 'conn'):
                self.conn.close()
        except Exception:
            pass

    # ── Bot Presence (activity status) ──────────────────────────────────

    def get_bot_presence(self) -> dict:
        """Read the persisted bot presence settings."""
        self.settings_cursor.execute(
            "SELECT activity_type, activity_text, activity_url FROM bot_presence WHERE id = 1"
        )
        row = self.settings_cursor.fetchone()
        if not row:
            return {'activity_type': 'playing', 'activity_text': 'Whiteout Survival', 'activity_url': None}
        return {'activity_type': row[0], 'activity_text': row[1], 'activity_url': row[2]}

    async def set_bot_presence(self, *, activity_type: str = None,
                                activity_text: str = None,
                                activity_url: str = None) -> None:
        """Persist + apply a presence change. Pass only the fields you want to
        update; the rest stay at their current values."""
        current = self.get_bot_presence()
        new_type = activity_type if activity_type is not None else current['activity_type']
        new_text = activity_text if activity_text is not None else current['activity_text']
        new_url = activity_url if activity_url is not None else current['activity_url']

        self.settings_cursor.execute(
            "UPDATE bot_presence SET activity_type = ?, activity_text = ?, activity_url = ? WHERE id = 1",
            (new_type, new_text, new_url),
        )
        self.settings_db.commit()
        await self._apply_presence(new_type, new_text, new_url)

    async def _apply_presence(self, activity_type: str, activity_text: str,
                              activity_url: str | None) -> None:
        """Push the given presence to Discord via change_presence."""
        try:
            if activity_type == 'custom':
                # Custom status shows the text alone, with no "Playing/Watching" verb.
                activity = discord.CustomActivity(name=activity_text)
            elif activity_type == 'streaming' and activity_url:
                activity = discord.Streaming(name=activity_text, url=activity_url)
            else:
                # Streaming-without-URL silently falls back to Playing
                # (Discord would drop it anyway without a valid URL).
                lookup = 'playing' if activity_type == 'streaming' else activity_type
                api_type = getattr(discord.ActivityType, lookup, discord.ActivityType.playing)
                activity = discord.Activity(type=api_type, name=activity_text)
            await self.bot.change_presence(activity=activity)
        except Exception as e:
            logger.warning(f"Failed to apply bot presence: {e}")

    @commands.Cog.listener()
    async def on_ready(self):
        """Apply the persisted presence after the bot connects."""
        p = self.get_bot_presence()
        await self._apply_presence(p['activity_type'], p['activity_text'], p['activity_url'])

    def presence_text(self) -> str:
        """The bot's status the way Discord shows it, like "Playing Whiteout Survival"."""
        p = self.get_bot_presence()
        if p['activity_type'] == 'custom':
            return p['activity_text']
        return f"{_PRESENCE_VERB.get(p['activity_type'], 'Playing')} {p['activity_text']}"

    async def show_bot_presence(self, interaction: discord.Interaction):
        """Open the Bot Presence settings. Global Admin only."""
        if await _global_only(interaction, "change the bot's presence"):
            await BotPresenceView(self).display(interaction)

    async def show_update_check(self, interaction: discord.Interaction):
        """Compare this version with the latest release. Global Admin only."""
        if not await _global_only(interaction, "update the bot"):
            return
        await interaction.response.defer()
        await UpdateView(self, *await self.check_for_updates()).display(interaction)

    @staticmethod
    def _is_stable_upgrade(current_version: str, latest_tag: str) -> bool:
        """True if latest_tag is a strictly newer vX.Y.Z. Unparseable current
        (e.g. v0.0.0 fresh install) => any differing tag upgrades (pull-forward)."""
        def parse(tag):
            try:
                parts = [int(n) for n in tag.strip().lstrip("vV").split(".")[:3]]
            except (ValueError, AttributeError):
                return None
            if not parts:
                return None
            while len(parts) < 3:
                parts.append(0)
            return tuple(parts)

        cur, latest = parse(current_version), parse(latest_tag)
        if cur is None or latest is None:
            return current_version != latest_tag
        return latest > cur

    async def check_for_updates(self):
        """Check for updates using GitHub releases API"""
        try:
            current_version = self.get_current_version()

            # Beta builds (version "beta-<sha>") track main and are ahead of the
            # latest stable tag, so don't offer the stable release as an update.
            if current_version.startswith("beta-"):
                return current_version, current_version, [], False

            latest_release_url = "https://api.github.com/repos/whiteout-project/bot/releases/latest"

            response = await asyncio.to_thread(requests.get, latest_release_url, timeout=10)
            if response.status_code != 200:
                return None, None, [], False

            latest_release_data = response.json()
            latest_tag = latest_release_data.get("tag_name", "")

            if not latest_tag:
                return current_version, None, [], False

            updates_needed = self._is_stable_upgrade(current_version, latest_tag)
            
            # Parse release notes
            update_notes = []
            release_body = latest_release_data.get("body", "")
            if release_body:
                for line in release_body.split('\n'):
                    line = line.strip()
                    if line and (line.startswith('-') or line.startswith('*') or line.startswith('•')):
                        update_notes.append(line)

            return current_version, latest_tag, update_notes, updates_needed

        except Exception as e:
            logger.error(f"Error checking for updates: {e}")
            print(f"Error checking for updates: {e}")
            return None, None, [], False

# ────────────────────────────────────────────────────────────────────────
# Bot Presence (activity status) views
# ────────────────────────────────────────────────────────────────────────

# (code, label-shown-in-embed, dropdown-emoji). Discord rejects Custom
# activity type for bots; Streaming needs a valid Twitch/YouTube URL.
_PRESENCE_TYPES: list[tuple[str, str, str]] = [
    ('playing',   'Playing',      '🎮'),
    ('streaming', 'Streaming',    '🔴'),
    ('listening', 'Listening to', '🎧'),
    ('watching',  'Watching',     '👁️'),
    ('competing', 'Competing in', '🏆'),
    ('custom',    'Custom',       '💬'),
]
_PRESENCE_VERB = {code: label for code, label, _ in _PRESENCE_TYPES}

_STREAM_URL_RE = re.compile(
    r'^https?://(?:www\.)?(?:twitch\.tv|youtube\.com)/.+',
    re.IGNORECASE,
)


class UpdateView(ui_v2.MenuLayout):
    """Maintenance -> Check for Updates: the installed and the latest version, with a button to install it."""

    def __init__(self, cog: 'BotOperations', current: str | None, latest: str | None, notes: list[str], is_newer: bool):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        blocks = [ui_v2.header(theme.refreshIcon, "Bot Update")]
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if not current or not latest:
            blocks.append(ui_v2.text(f"{theme.deniedIcon} The latest version couldn't be looked up. Try again later."))
        elif not is_newer:
            blocks.append(ui_v2.text(f"{theme.verifiedIcon} **Up to date**\n**Installed:** `{current}`"))
        else:
            blocks.append(ui_v2.text(f"**Installed:** `{current}`\n**Latest:** `{latest}`"))
            if notes:
                blocks += [ui_v2.separator(), ui_v2.subheader("What's New"),
                           ui_v2.listing([f"• {note.lstrip('- *•').strip()}" for note in notes], "changes", 2500)]
            blocks += [ui_v2.separator(), ui_v2.text(
                f"{theme.warnIcon} The bot runs on Windows, so it stops after downloading the update. Someone has to "
                f"start it again with `python main.py`." if sys.platform == 'win32' and not is_container() else
                "The bot restarts to install the update and reconnects by itself.")]
            buttons.append(ui_v2.button("Update and Restart", self._update, emoji=theme.refreshIcon,
                                        style=discord.ButtonStyle.danger))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(*buttons))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_only(interaction, "update the bot")

    async def _update(self, interaction: discord.Interaction):
        health_cog = self.cog.bot.get_cog("BotHealth")
        if not health_cog:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Bot Health module not found. The bot can't restart.")
            return
        await interaction.response.defer()
        await health_cog.perform_restart(interaction, allow_update=True)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class BotPresenceView(ui_v2.MenuLayout):
    """Lets a Global admin pick the bot's activity type + edit its text/URL."""

    def __init__(self, cog: 'BotOperations'):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_only(interaction, "change the bot's presence")

    def _build(self):
        p = self.cog.get_bot_presence()
        is_streaming = p['activity_type'] == 'streaming'
        lines = [f"**Shown now:** {self.cog.presence_text()}"]
        if is_streaming:
            lines.append(f"**Stream:** {p['activity_url'] or 'No link yet, so Discord shows Playing'}")
        self.show(
            ui_v2.header(theme.robotIcon, "Bot Presence"),
            ui_v2.note("The status next to the bot's name in Discord."),
            ui_v2.text("\n".join(lines)),
            ui_v2.separator(),
            ui_v2.select("Pick a type", [
                discord.SelectOption(label=label, value=code, emoji=emoji, default=code == p['activity_type'])
                for code, label, emoji in _PRESENCE_TYPES], self._on_type),
            ui_v2.setting_row(theme.editListIcon, "Text and Link" if is_streaming else "Text", p['activity_text'],
                              ui_v2.button("Edit", self._edit, style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _on_type(self, interaction: discord.Interaction):
        await self.cog.set_bot_presence(activity_type=interaction.data['values'][0])
        await self.refresh(interaction)

    async def _edit(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BotPresenceTextModal(self))

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class BotPresenceTextModal(discord.ui.Modal, title="Edit Bot Presence"):
    """Text (and link when streaming) of the bot's activity status."""

    def __init__(self, menu: BotPresenceView):
        super().__init__()
        self.menu = menu
        p = menu.cog.get_bot_presence()
        self.text_input = discord.ui.TextInput(label="Activity text", placeholder="e.g. Whiteout Survival",
                                               default=p['activity_text'], max_length=128)
        self.add_item(self.text_input)
        self.url_input = None
        if p['activity_type'] == 'streaming':
            self.url_input = discord.ui.TextInput(
                label="Stream URL (Twitch or YouTube)", placeholder="https://twitch.tv/yourchannel",
                default=p['activity_url'] or '', max_length=512)
            self.add_item(self.url_input)

    async def on_submit(self, interaction: discord.Interaction):
        url = self.url_input.value.strip() if self.url_input else None
        if self.url_input and not _STREAM_URL_RE.match(url):
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The link has to be from Twitch or YouTube, "
                                          f"like `https://twitch.tv/yourchannel`.")
            return
        await self.menu.cog.set_bot_presence(activity_text=self.text_input.value.strip(), activity_url=url)
        await self.menu.refresh(interaction)


async def setup(bot):
    await bot.add_cog(BotOperations(bot, sqlite3.connect('db/settings.sqlite')))