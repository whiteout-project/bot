"""
Theme system singleton. Provides icons, colors, and dividers for bot-wide customization.
"""
import discord
from discord.ext import commands
import sqlite3
import os
import re
import io
import json
import secrets
import time
import base64
import unicodedata
import aiohttp
import logging
from contextlib import closing, contextmanager
from contextvars import ContextVar
from datetime import datetime

logger = logging.getLogger('bot')
from .db_helpers import add_missing_columns
from .permission_handler import PermissionManager

THEME_DB_PATH = 'db/pimpmybot.sqlite'

# Theme Gallery API configuration (temporarily disabled)
THEME_GALLERY_URL = ""
THEME_GALLERY_API_KEY = ""

DEFAULT_EMOJI = "👻"

# Icon categories for theme editor - organized to easily find the right ones
# General: Universal elements used across the bot
# Feature categories: Match main menu structure for intuitive navigation (with some consolidation)
ICON_CATEGORIES = {
    # === GENERAL (Universal elements) ===
    "Status": [
        "verifiedIcon", "deniedIcon", "warnIcon", "infoIcon", "questionIcon", "checkIcon",
        "processingIcon", "blankListIcon", "circleIcon"
    ],
    "Navigation": [
        "homeIcon", "backIcon", "prevIcon", "nextIcon", "forwardIcon",
        "upIcon", "downIcon", "num1Icon", "num2Icon", "num3Icon",
        "num4Icon", "num5Icon", "num10Icon"
    ],
    "Actions": [
        "addIcon", "minusIcon", "trashIcon", "editListIcon", "settingsIcon",
        "saveIcon", "refreshIcon", "eyeIcon", "eyesIcon", "searchIcon", "listIcon",
        "lockIcon", "linkIcon", "copyIcon", "retryIcon", "deleteIcon", "redeemIcon",
        "multiplyIcon", "divideIcon", "magnifyingIcon"
    ],
    "Display": [
        "userIcon", "fidIcon", "timeIcon", "calendarIcon", "levelIcon",
        "globeIcon", "membersIcon", "crownIcon", "totalIcon", "pinIcon",
        "averageIcon", "chartIcon", "documentIcon", "newIcon", "locationIcon",
        "fireIcon", "messageNoIcon"
    ],
    # === FEATURE CATEGORIES ===
    "Operations": [
        "shieldIcon", "crossIcon",
        "importIcon", "exportIcon", "transferIcon",
        "giftIcon", "giftsIcon", "ticketIcon", "packageIcon", "targetIcon",
        "giftAddIcon", "giftAlarmIcon", "gifAlertIcon", "giftCheckIcon",
        "giftTotalIcon", "giftDeleteIcon", "giftHashtagIcon", "giftSettingsIcon"
    ],
    "Alliance History": [
        "allianceOldIcon", "allianceIcon", "avatarOldIcon", "avatarIcon",
        "stoveOldIcon", "stoveIcon", "stateOldIcon", "stateIcon"
    ],
    "Notifications": [
        "announceIcon", "wizardIcon", "alarmClockIcon", "hourglassIcon", "bellIcon", "muteIcon"
    ],
    "Events": [
        "bearTrapIcon", "crazyJoeIcon", "foundryIcon", "canyonClashIcon",
        "fortressBattleIcon", "frostfireMineIcon", "castleBattleIcon",
        "svsIcon", "mercenaryIcon", "dailyResetIcon", "frostdragonIcon"
    ],
    "Minister": [
        "ministerIcon", "constructionIcon", "researchIcon", "trainingIcon",
        "archiveIcon", "medalIcon"
    ],
    "Bot Management": [
        "robotIcon", "supportIcon", "chatIcon", "boltIcon", "testIcon",
        "cleanIcon", "paletteIcon", "starIcon", "heartIcon", "messageIcon",
        "shutdownZzzIcon", "shutdownDoorIcon", "shutdownHandIcon", "shutdownMoonIcon",
        "shutdownPlugIcon", "shutdownStopIcon", "shutdownClapperIcon", "shutdownSparkleIcon",
        "startupGiftIcon", "startupBoxingIcon", "startupRocketIcon", "startupLockIcon",
        "startupFireIcon", "startupSwordsIcon", "startupIceIcon", "startupCashIcon"
    ]
}

# Flat list of all icon names derived from categories
ICON_NAMES = [icon for icons in ICON_CATEGORIES.values() for icon in icons]

# Default icon values for reset functionality (matches INSERT statement defaults)
DEFAULT_ICON_VALUES = {
    # Old icons for change tracking
    'allianceOldIcon': '⚔️', 'avatarOldIcon': '👤', 'stoveOldIcon': '🔥', 'stateOldIcon': '🌏',
    # Current icons
    'allianceIcon': '⚔️', 'avatarIcon': '👤', 'stoveIcon': '🔥', 'stateIcon': '🌏',
    'listIcon': '📜', 'fidIcon': '🆔', 'timeIcon': '🕰️', 'homeIcon': '🏠',
    'num1Icon': '1️⃣', 'num2Icon': '2️⃣', 'num3Icon': '3️⃣', 'num4Icon': '4️⃣',
    'num5Icon': '5️⃣', 'num10Icon': '🔟', 'newIcon': '🆕', 'pinIcon': '📍',
    'saveIcon': '💾', 'robotIcon': '🤖', 'crossIcon': '⚔️', 'heartIcon': '💗',
    'shieldIcon': '🛡️', 'targetIcon': '🎯', 'redeemIcon': '🔄', 'membersIcon': '👥',
    'averageIcon': '📈', 'messageIcon': '🔊', 'supportIcon': '🆘', 'foundryIcon': '🏭',
    'announceIcon': '📢', 'ministerIcon': '🏛️', 'researchIcon': '🔬', 'trainingIcon': '⚔️',
    'crazyJoeIcon': '🤪', 'bearTrapIcon': '🐻', 'calendarIcon': '📅', 'editListIcon': '📝',
    'settingsIcon': '⚙️', 'hourglassIcon': '⏳', 'messageNoIcon': '🔇', 'blankListIcon': '⚪',
    'alarmClockIcon': '⏰', 'magnifyingIcon': '🔍', 'frostdragonIcon': '🐉', 'canyonClashIcon': '⚔️',
    'constructionIcon': '🔨', 'castleBattleIcon': '☀️',
    # Gift icons
    'giftIcon': '🎁', 'giftsIcon': '🛍️', 'giftAddIcon': '➕', 'giftAlarmIcon': '⏰',
    'gifAlertIcon': '⚠️', 'giftCheckIcon': '✅', 'giftTotalIcon': '🟰', 'giftDeleteIcon': '🗑️',
    'giftHashtagIcon': '🔢', 'giftSettingsIcon': '⚙️',
    # Status icons
    'processingIcon': '🔄', 'verifiedIcon': '✅', 'questionIcon': '❓', 'transferIcon': '↔️',
    'multiplyIcon': '✖️', 'divideIcon': '➗', 'deniedIcon': '❌', 'deleteIcon': '➖',
    'exportIcon': '📤', 'importIcon': '📥', 'retryIcon': '🔁', 'totalIcon': '🟰',
    'infoIcon': 'ℹ️', 'warnIcon': '⚠️', 'addIcon': '➕',
    # Navigation icons
    'prevIcon': '◀️', 'nextIcon': '▶️', 'backIcon': '⬅️', 'forwardIcon': '➡️',
    'minusIcon': '➖', 'chartIcon': '📊', 'documentIcon': '📄', 'eyeIcon': '👁️',
    'globeIcon': '🌍', 'wizardIcon': '🧙', 'muteIcon': '🔕',
    # Shutdown icons
    'shutdownZzzIcon': '💤', 'shutdownDoorIcon': '🚪', 'shutdownHandIcon': '👋',
    'shutdownMoonIcon': '🌙', 'shutdownPlugIcon': '🔌', 'shutdownStopIcon': '🛑',
    'shutdownClapperIcon': '🎬', 'shutdownSparkleIcon': '✨',
    # Startup icons
    'startupGiftIcon': '🎁', 'startupBoxingIcon': '🥊', 'startupRocketIcon': '🚀',
    'startupLockIcon': '🔒', 'startupFireIcon': '🔥', 'startupSwordsIcon': '⚔️',
    'startupIceIcon': '🧊', 'startupCashIcon': '💸',
    # Misc icons
    'medalIcon': '🎖️', 'checkIcon': '☑️', 'circleIcon': '⚪',
    'userIcon': '👤', 'trashIcon': '🗑️', 'refreshIcon': '🔄', 'levelIcon': '🔢',
    'lockIcon': '🔐', 'cleanIcon': '🧹', 'archiveIcon': '🗃️', 'upIcon': '⬆️', 'downIcon': '⬇️',
    'crownIcon': '👑', 'linkIcon': '🔗', 'chatIcon': '💬', 'bellIcon': '🔔', 'boltIcon': '⚡',
    'locationIcon': '📍', 'testIcon': '🧪', 'packageIcon': '📦', 'ticketIcon': '🎫',
    'fireIcon': '🔥', 'searchIcon': '🔍', 'paletteIcon': '🎨',
    'eyesIcon': '👀', 'copyIcon': '📋', 'starIcon': '⭐',
    # Event icons
    'fortressBattleIcon': '🏰', 'frostfireMineIcon': '⛏️', 'svsIcon': '⚡',
    'mercenaryIcon': '🗡️', 'dailyResetIcon': '🔄',
}

async def check_interaction_user(interaction: discord.Interaction, expected_user_id: int) -> bool:
    """
    Check if the interaction user matches expected user. Sends denial message if not.
    Returns True if user matches, False otherwise.
    """
    if interaction.user.id != expected_user_id:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only the user who initiated this command can use this.",
            ephemeral=True
        )
        return False
    return True


def plural(count, word) -> str:
    return word if count == 1 else f"{word}s"


def count_text(count, word) -> str:
    return f"{count} {plural(count, word)}"


def expired_embed(what: str = "menu") -> discord.Embed:
    """Standard 'this menu timed out' notice. Keep wording consistent bot-wide."""
    return discord.Embed(
        title=f"{theme.hourglassIcon} Menu Expired",
        description=(
            f"{theme.upperDivider}\n"
            f"This {what} timed out after a period of inactivity.\n"
            f"Run the command again to pick up where you left off.\n"
            f"{theme.lowerDivider}"
        ),
        color=theme.emColor2,
    )


async def notify_view_expired(view: discord.ui.View, what: str = "menu"):
    """Call from a confirmation dialog's on_timeout so a stale Confirm can't be clicked.
    Menus don't use this: they stay clickable and a late click reopens the main menu."""
    msg = getattr(view, "message", None)
    if msg is None:
        return
    try:
        await msg.edit(content=None, embed=expired_embed(what), view=None)
    except discord.HTTPException:
        pass


MENU_TIMEOUT_DEFAULT_MINUTES = 120
MENU_TIMEOUT_MAX_MINUTES = 1440
CONFIRM_TIMEOUT_DEFAULT_SECONDS = 60
CONFIRM_TIMEOUT_MAX_SECONDS = 3600
_timeout_cache = {}  # setting key -> value; the setters keep it current


def _timeout_setting(key: str, default: int) -> int:
    if key not in _timeout_cache:
        try:
            with closing(sqlite3.connect('db/settings.sqlite', timeout=30.0)) as conn:
                row = conn.execute("SELECT setting_value FROM bot_global_settings WHERE setting_key = ?",
                                   (key,)).fetchone()
            _timeout_cache[key] = int(row[0]) if row else default
        except (sqlite3.Error, ValueError):
            return default  # not cached, so a later read can still succeed
    return _timeout_cache[key]


def _save_timeout_setting(key: str, value: int, maximum: int, unit: str) -> None:
    if not 0 <= value <= maximum:
        raise ValueError(f"must be 0-{maximum} {unit}")
    with closing(sqlite3.connect('db/settings.sqlite', timeout=30.0)) as conn:
        conn.execute("INSERT OR REPLACE INTO bot_global_settings (setting_key, setting_value) "
                     "VALUES (?, ?)", (key, str(value)))
        conn.commit()
    _timeout_cache[key] = value


def get_menu_timeout_minutes() -> int:
    """Bot-wide menu timeout in minutes (0 = never), from Bot Health -> Settings."""
    return _timeout_setting('menu_timeout_minutes', MENU_TIMEOUT_DEFAULT_MINUTES)


def set_menu_timeout_minutes(minutes: int) -> None:
    _save_timeout_setting('menu_timeout_minutes', minutes, MENU_TIMEOUT_MAX_MINUTES, "minutes")


def get_confirm_timeout_seconds() -> int:
    """Bot-wide timeout for confirmation dialogs in seconds (0 = never), from Bot Health -> Settings."""
    return _timeout_setting('confirm_timeout_seconds', CONFIRM_TIMEOUT_DEFAULT_SECONDS)


def set_confirm_timeout_seconds(seconds: int) -> None:
    _save_timeout_setting('confirm_timeout_seconds', seconds, CONFIRM_TIMEOUT_MAX_SECONDS, "seconds")


def menu_timeout():
    """View timeout for menus: seconds, or None when menus never time out. Menus opened
    after a change pick it up; open ones keep theirs."""
    minutes = get_menu_timeout_minutes()
    return None if minutes == 0 else minutes * 60.0


def confirm_timeout():
    """View timeout for confirmation dialogs: seconds, or None when they never time out."""
    seconds = get_confirm_timeout_seconds()
    return None if seconds == 0 else float(seconds)


IMAGE_EXTENSIONS = ('.png', '.jpg', '.jpeg', '.gif', '.webp')


def resolve_emoji_input(content: str) -> str | None:
    # Image URL or unicode emoji to store for an icon, None when unusable
    content = content.strip()
    emoji_match = re.search(r'<(a)?:\w+:(\d+)>', content)
    if emoji_match:
        emoji_ext = "gif" if emoji_match.group(1) else "png"
        return f"https://cdn.discordapp.com/emojis/{emoji_match.group(2)}.{emoji_ext}"
    if content.startswith('http') and any(ext in content.lower() for ext in IMAGE_EXTENSIONS):
        return content
    if content and len(content) <= 10:
        if any(unicodedata.category(char) in ('So', 'Sm') or ord(char) > 0x1F000 for char in content):
            return content
    return None


async def report_failed_click(interaction: discord.Interaction, where: str, error: Exception,
                              text: str = "That didn't work. The error was written to the bot log."):
    """Log a click that failed and tell the clicker privately, so it never goes unanswered."""
    logger.error(f"Error in {where}: {error}")
    print(f"Error in {where}: {error}")
    try:
        if interaction.response.is_done():
            await interaction.followup.send(f"{theme.deniedIcon} {text}", ephemeral=True)
        else:
            await interaction.response.send_message(f"{theme.deniedIcon} {text}", ephemeral=True)
    except discord.HTTPException:
        pass


async def require_global_admin(interaction: discord.Interaction, denial_text: str) -> bool:
    """True for a Global admin; anyone else gets `denial_text` privately."""
    _, is_global = PermissionManager.is_admin(interaction.user.id)
    if not is_global:
        await interaction.response.send_message(f"{theme.deniedIcon} {denial_text}", ephemeral=True)
    return is_global


class ConfirmView(discord.ui.View):
    """Base for confirmation dialogs: the confirm timeout setting, then the expired notice.
    Set `self.message` when sending, and call `self.stop()` once it's answered."""

    def __init__(self, what: str = "confirmation"):
        super().__init__(timeout=confirm_timeout())
        self.message = None
        self._what = what

    async def on_timeout(self):
        await notify_view_expired(self, self._what)

    async def on_error(self, interaction: discord.Interaction, error: Exception, item) -> None:
        await report_failed_click(interaction, type(self).__name__, error)


def has_live_handler(view_store, interaction) -> bool:
    """True when a live view or dynamic item answers this component click (mirrors
    discord.py's ViewStore.dispatch_view). Unknown internals count as live, so a
    discord.py change can never make us hijack a working menu."""
    try:
        views, dynamic = view_store._views, view_store._dynamic_items
        key = (interaction.data["component_type"], interaction.data["custom_id"])
        message = interaction.message
        entities = [None]
        if message is not None:
            entities.append(message.id)
            if getattr(message, "interaction_metadata", None) is not None:
                entities.append(message.interaction_metadata.id)
        if any(key in views.get(entity, {}) for entity in entities):
            return True
        return any(pattern.fullmatch(key[1]) for pattern in dynamic)
    except Exception:
        return True


def build_divider(start: str, pattern: str, end: str, length: int) -> str:
    """A divider of exactly `length` characters (99 at most): the pattern repeated between start and end."""
    length = min(length, 99)
    room = length - len(start) - len(end)
    if room <= 0:
        return (start + end)[:length]
    return start + (pattern * (room // len(pattern) + 1))[:room] + end


def parse_color(color: str, default: int) -> int:
    try:
        return int(color.lstrip('#'), 16)
    except ValueError:
        return default


def load_theme(theme_name: str) -> dict:
    """Every column of a theme, empty when it doesn't exist."""
    with sqlite3.connect(THEME_DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM pimpsettings WHERE themeName=?", (theme_name,)).fetchone()
    return dict(row) if row else {}


def insert_theme(conn: sqlite3.Connection, values: dict):
    conn.execute(f"INSERT INTO pimpsettings ({', '.join(values)}) VALUES ({', '.join('?' * len(values))})",
                 list(values.values()))


class ThemeValues:
    """Resolved icons, colors and dividers of one theme."""

    def __init__(self, theme_dict: dict | None = None, accessible_emoji_ids: set | None = None):
        data = theme_dict or dict.fromkeys(ICON_NAMES, DEFAULT_EMOJI)
        for icon_name in ICON_NAMES:
            setattr(self, icon_name, data.get(icon_name) or DEFAULT_ICON_VALUES.get(icon_name, DEFAULT_EMOJI))
        # 20 characters fit on mobile next to a thumbnail
        for name, i in (("upperDivider", 1), ("lowerDivider", 2)):
            divider = build_divider(data.get(f'dividerStart{i}') or "━", data.get(f'dividerPattern{i}') or "━",
                                    data.get(f'dividerEnd{i}') or "━", int(data.get(f'dividerLength{i}') or 20))
            setattr(self, name, f"`{divider}`" if data.get(f'dividerCodeBlock{i}') else divider)
        # blue, red, green, yellow
        for i, default in enumerate((0x0000FF, 0xFF0000, 0x00FF00, 0xFFFF00), start=1):
            setattr(self, f"emColor{i}", parse_color(data.get(f'emColorString{i}') or "", default))
        if accessible_emoji_ids is not None:
            self._hide_inaccessible_emojis(accessible_emoji_ids)

    def _hide_inaccessible_emojis(self, accessible_emoji_ids: set):
        for icon_name in ICON_NAMES:
            match = re.match(r'<a?:(\w+):(\d+)>', getattr(self, icon_name))
            if match and int(match.group(2)) not in accessible_emoji_ids:
                logger.warning(f"Theme emoji '{icon_name}' (:{match.group(1)}:{match.group(2)}) is inaccessible - hiding it")
                setattr(self, icon_name, "")


# Server whose theme `theme.*` resolves to; set per interaction/message by the gateway hook.
_theme_guild: ContextVar[int | None] = ContextVar("theme_guild", default=None)


class ThemeManager:
    """
    Singleton that serves theme values. Attribute reads resolve to the current
    server's applied theme, or the bot-wide active theme.
    """
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self._initialized = True
        self._bot = None
        self._app_emoji_ids = set()
        self._global = ThemeValues()
        self._guild_values = {}  # {guild_id: ThemeValues | None}
        self.load()

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self._current_values(), name)

    def _current_values(self) -> ThemeValues:
        guild_id = _theme_guild.get()
        if guild_id is None:
            return self._global
        if guild_id not in self._guild_values:
            self._guild_values[guild_id] = self._load_guild_values(guild_id)
        return self._guild_values[guild_id] or self._global

    async def set_bot(self, bot):
        """Set bot reference for emoji validation. Call this after bot is ready."""
        self._bot = bot
        self._app_emoji_ids = await self._fetch_application_emojis()
        self.load()

    async def _fetch_application_emojis(self):
        """Fetch list of application emoji IDs the bot has access to."""
        try:
            app_emojis = await self._bot.fetch_application_emojis()
            return {e.id for e in app_emojis}
        except Exception as e:
            logger.warning(f"Could not fetch application emojis: {e}")
            return set()

    def _accessible_emoji_ids(self) -> set | None:
        if not self._bot:
            return None
        return self._app_emoji_ids | {emoji.id for emoji in self._bot.emojis}

    def _ensure_db(self):
        """Create database and default theme if they don't exist."""
        os.makedirs(os.path.dirname(THEME_DB_PATH), exist_ok=True)

        with sqlite3.connect(THEME_DB_PATH) as conn:
            icons = "".join(f"{icon_name} TEXT, " for icon_name in DEFAULT_ICON_VALUES)
            dividers = "".join(
                f"dividerStart{i} TEXT, dividerPattern{i} TEXT, dividerEnd{i} TEXT, dividerLength{i} INTEGER, "
                f"dividerCodeBlock{i} INTEGER DEFAULT 0, " for i in (1, 2, 3))
            furnace_levels = "".join(f"furnaceLevel{level} TEXT, " for level in range(31))
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS pimpsettings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    themeName TEXT UNIQUE NOT NULL,
                    themeCreator INTEGER,
                    {icons}
                    {dividers}
                    emColorString1 TEXT, emColorString2 TEXT, emColorString3 TEXT, emColorString4 TEXT,
                    headerColor1 TEXT, headerColor2 TEXT,
                    {furnace_levels}
                    is_active INTEGER DEFAULT 0,
                    themeDescription TEXT DEFAULT '',
                    createdAt TEXT DEFAULT '',
                    created_guild_id INTEGER
                )
            """)

            # Per-server theme selection
            conn.execute("""
                CREATE TABLE IF NOT EXISTS server_themes (
                    guild_id INTEGER PRIMARY KEY,
                    theme_name TEXT NOT NULL
                )
            """)

            # Migration: columns that older installs don't have
            columns = {col[1] for col in conn.execute("PRAGMA table_info(pimpsettings)")}
            added = {f'dividerCodeBlock{i}': "INTEGER DEFAULT 0" for i in (1, 2, 3)}
            added |= {icon_name: "TEXT" for icon_name in DEFAULT_ICON_VALUES if icon_name.startswith("startup")}
            add_missing_columns(conn, "pimpsettings", added)
            columns |= set(added)

            # Backfill NULL icon columns with defaults for all existing themes
            for icon_name, default_value in DEFAULT_ICON_VALUES.items():
                if icon_name in columns:
                    conn.execute(f"UPDATE pimpsettings SET {icon_name} = ? WHERE {icon_name} IS NULL",
                                 (default_value,))
            conn.commit()

            if not conn.execute("SELECT 1 FROM pimpsettings WHERE themeName='default'").fetchone():
                dividers = {f"divider{part}{i}": value for i in (1, 2, 3)
                            for part, value in (("Start", "━"), ("Pattern", "━"), ("End", "━"), ("Length", 20))}
                insert_theme(conn, {
                    "themeName": "default", "themeCreator": "@WOSLand", "is_active": 1,
                    **DEFAULT_ICON_VALUES, "constructionIcon": "🏗️", **dividers,
                    "emColorString1": "#3498DB", "emColorString2": "#E74C3C", "emColorString3": "#2ECC71",
                    "emColorString4": "#F1C40F", "headerColor1": "#1F77B4", "headerColor2": "#28A745"})
                conn.commit()
                logger.info("Theme database created with default theme.")

    def load(self):
        """Reload the bot-wide active theme and drop cached server themes. Safe to call multiple times."""
        self._ensure_db()
        self._guild_values = {}
        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute("SELECT * FROM pimpsettings WHERE is_active=1 LIMIT 1").fetchone()
            active = dict(row) if row else load_theme("default")
            if active:
                self._global = ThemeValues(active, self._accessible_emoji_ids())
        except Exception as e:
            logger.warning(f"Could not load theme settings: {e}")

    def _load_guild_values(self, guild_id: int) -> ThemeValues | None:
        """The server's applied theme, or None when it uses the bot-wide theme."""
        try:
            with closing(sqlite3.connect(THEME_DB_PATH)) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute(
                    "SELECT p.* FROM server_themes s JOIN pimpsettings p ON p.themeName = s.theme_name "
                    "WHERE s.guild_id = ? AND COALESCE(p.is_active, 0) = 0",
                    (guild_id,)
                ).fetchone()
        except sqlite3.Error as e:
            logger.warning(f"Could not load theme for guild {guild_id}: {e}")
            return None
        return ThemeValues(dict(row), self._accessible_emoji_ids()) if row else None


# Singleton instance - this is what other modules import
theme = ThemeManager()


@contextmanager
def use_guild_theme(guild_id: int | None):
    """Resolve `theme.*` to this server's theme inside the block (and tasks it creates)."""
    token = _theme_guild.set(guild_id)
    try:
        yield
    finally:
        _theme_guild.reset(token)


class Theme(commands.Cog):
    """Cog for managing bot themes via Discord commands."""

    # Command group for theme management - defined at class level
    pimp_group = discord.app_commands.Group(name='pimp', description='Manage bot themes')

    def __init__(self, bot):
        self.bot = bot
        self.emoji_edit_sessions = {}  # icons waiting for an emoji or picture in chat

    @commands.Cog.listener()
    async def on_ready(self):
        """Set bot reference for emoji validation once bot is fully ready."""
        await theme.set_bot(self.bot)

    def can_delete_theme(self, theme_name: str, user_id: int, guild_id: int) -> tuple[bool, str]:
        """
        Check if theme can be deleted. Returns (can_delete, error_message).

        Rules:
        - The default theme always stays
        - Cannot delete if ANY server is using this theme
        - Cannot delete if it's the global active theme
        - Non-global admins can only delete themes created on their server
        """
        if theme_name == "default":
            return False, "The default theme can't be deleted."
        data = load_theme(theme_name)
        if data.get("is_active") == 1:
            return False, "This theme is the global default. Set another default first."
        with sqlite3.connect(THEME_DB_PATH) as conn:
            servers = conn.execute("SELECT COUNT(*) FROM server_themes WHERE theme_name = ?",
                                   (theme_name,)).fetchone()[0]
        if servers:
            return False, f"{count_text(servers, 'server')} still {'uses' if servers == 1 else 'use'} this theme."
        if data.get("created_guild_id") not in (None, 0, guild_id) and not PermissionManager.is_admin(user_id)[1]:
            return False, "You can only delete themes made on your server."
        return True, ""

    def list_themes(self) -> list[tuple]:
        """(name, is the global default, server it was made on) of every theme."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            return conn.execute(
                "SELECT themeName, is_active, created_guild_id FROM pimpsettings ORDER BY themeName").fetchall()

    def server_theme(self, guild_id: int) -> str | None:
        """The theme this server picked, None when it uses the global default."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            row = conn.execute("SELECT theme_name FROM server_themes WHERE guild_id = ?", (guild_id,)).fetchone()
        return row[0] if row else None

    def can_edit_theme(self, theme_name: str, user_id: int, guild_id: int) -> bool:
        """Global admins edit every theme, other admins those made on their server."""
        if PermissionManager.is_admin(user_id)[1]:
            return True
        return any(name == theme_name and guild_id and made_on == guild_id
                   for name, _, made_on in self.list_themes())

    def set_global_theme(self, theme_name: str):
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.execute("UPDATE pimpsettings SET is_active = (themeName = ?)", (theme_name,))
        theme.load()

    def delete_theme(self, theme_name: str):
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.execute("DELETE FROM pimpsettings WHERE themeName = ?", (theme_name,))

    def activate_theme_for_server(self, guild_id: int, theme_name: str):
        """Set theme override for a specific server."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.execute("INSERT OR REPLACE INTO server_themes (guild_id, theme_name) VALUES (?, ?)",
                         (guild_id, theme_name))

    def clear_server_theme(self, guild_id: int):
        """Remove server-specific theme override (use global theme instead)."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.execute("DELETE FROM server_themes WHERE guild_id = ?", (guild_id,))

    async def share_theme_to_gallery(self, theme_name: str, author_discord_id: int, author_username: str) -> dict:
        """Share a theme to the online gallery. Returns dict with success/error/url."""
        if not THEME_GALLERY_URL or not THEME_GALLERY_API_KEY:
            return {"success": False, "error": "Theme gallery not configured."}

        try:
            theme_data = self.export_data(theme_name)
            if theme_data is None:
                return {"success": False, "error": f"Theme '{theme_name}' not found."}

            gallery_url = THEME_GALLERY_URL.rstrip('/')
            async with (aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session,
                        session.post(f"{gallery_url}/api/bot/themes",
                                     json=theme_data | {"author_discord_id": author_discord_id,
                                                        "author_username": author_username},
                                     headers={"X-API-Key": THEME_GALLERY_API_KEY}) as resp):
                if resp.status != 200:
                    return {"success": False, "error": f"Gallery API error: {await resp.text()}"}
                data = await resp.json()
                return {"success": True, "url": f"{gallery_url}/theme/{data.get('uuid', '')}"}

        except aiohttp.ClientError as e:
            return {"success": False, "error": f"Connection error: {e}"}
        except Exception as e:
            logger.error(f"Error fetching emoji from URL: {e}")
            print(f"Error fetching emoji from URL: {e}")
            return {"success": False, "error": str(e)}

    def _shrink_image(self, image_data: bytes, image_format: str) -> bytes | None:
        """The picture at 256 pixels or less, None when it can't be read."""
        from PIL import Image
        try:
            img = Image.open(io.BytesIO(image_data))
            ratio = min(256 / img.width, 256 / img.height)
            img = img.resize((int(img.width * ratio), int(img.height * ratio)), Image.Resampling.LANCZOS)
            resized = io.BytesIO()
            img.save(resized, format=image_format, optimize=True)
            return resized.getvalue()
        except Exception as e:
            logger.error(f"Image resizing failed: {e}")
            print(f"[ERROR] Image resizing failed: {e}")
            return None

    def _emoji_api(self) -> tuple[str, dict]:
        """The address and headers to add and delete emojis of the bot."""
        return (f"https://discord.com/api/v10/applications/{self.bot.application_id}/emojis",
                {"Authorization": f"Bot {self.bot.http.token}"})

    async def _delete_emoji(self, icon: str | None):
        """Deletes the emoji of the bot that an icon used, if it was one."""
        found = re.search(r'<a?:\w+:(\d+)>', icon or "")
        if not found:
            return
        emojis_url, headers = self._emoji_api()
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
                async with session.delete(f"{emojis_url}/{found[1]}", headers=headers):
                    pass
        except Exception as e:
            logger.warning(f"Could not delete the old emoji {found[1]}: {e}")

    async def _upload_emoji(self, icon_name: str, url: str, theme_name: str) -> str | None:
        """Makes the picture an emoji of the bot. None when that failed."""
        emojis_url, headers = self._emoji_api()
        extension = url.lower()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                image_data = await resp.read()
            if len(image_data) > 2048 * 1024:
                image_data = self._shrink_image(image_data, 'GIF' if extension.endswith('.gif') else 'PNG')
                if image_data is None:
                    return None

            # Discord emoji names: 2-32 chars, lowercase alphanumeric + underscores only, and used once per bot.
            # The icon's old emoji still exists now, so the end makes the name a new one.
            name = re.sub(r'[^a-z0-9]+', '_', f"{theme_name}_{icon_name}".lower()).strip('_')[:27]
            name = f"{name}_{secrets.token_hex(2)}"
            if extension.endswith('.gif'):
                mime_type = "image/gif"
            elif extension.endswith(('.jpg', '.jpeg')):
                mime_type = "image/jpeg"
            else:
                mime_type = "image/png"
            image = f"data:{mime_type};base64,{base64.b64encode(image_data).decode()}"
            async with session.post(emojis_url, headers=headers, json={"name": name, "image": image}) as resp:
                if resp.status != 201:
                    error_text = await resp.text()
                    logger.error(f"Emoji upload failed ({resp.status}): {error_text}")
                    print(f"Emoji upload failed ({resp.status}): {error_text}")
                    return None
                result = await resp.json()
                return f"<{'a' if result.get('animated') else ''}:{name}:{result['id']}>"

    async def _process_emoji_update(self, icon_name: str, value: str, theme_name: str, on_change=None) -> bool:
        """Saves a new icon: a unicode emoji, or the link to a picture that becomes an emoji of the bot.
        `on_change` is called after that. False when the icon couldn't be changed."""
        from .pimp_my_bot_editor import save_values
        try:
            old_icon = None
            if value.startswith('http'):
                value = await self._upload_emoji(icon_name, value, theme_name)
                if value is None:
                    return False
                old_icon = load_theme(theme_name)[icon_name]
            save_values(theme_name, {icon_name: value})
            await self._delete_emoji(old_icon)
        except Exception as e:
            logger.error(f"Edit emoji error: {e}")
            print(f"Edit emoji error: {e}")
            return False

        if on_change:
            try:
                await on_change()
            except Exception:
                pass
        return True

    async def _check_admin(self, interaction: discord.Interaction) -> bool:
        """Check if user is admin. Returns True if allowed, False if not."""
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only administrators can use this command.",
                ephemeral=True
            )
        return is_admin

    async def _server_only(self, interaction: discord.Interaction) -> int | None:
        """The server's ID. Outside a server it replies that the command needs one and returns None."""
        if interaction.guild and interaction.guild_id:
            return interaction.guild_id
        await interaction.response.send_message(
            f"{theme.deniedIcon} This command can only be used in a server.", ephemeral=True)
        return None

    async def _reply(self, interaction: discord.Interaction, view):
        """Answers a command with a menu."""
        from .ui_v2 import NO_PINGS
        await interaction.response.send_message(view=view, allowed_mentions=NO_PINGS)

    async def open_editor(self, interaction: discord.Interaction, theme_name: str, *, read_only: bool = False,
                          created: bool = False):
        """Answers a command with one theme, to change it or only to look at it."""
        from .pimp_my_bot_editor import ThemeEditorView
        if not load_theme(theme_name):
            await interaction.response.send_message(f"{theme.deniedIcon} There is no theme called **{theme_name}**.",
                                                    ephemeral=True)
            return
        if not read_only and not self.can_edit_theme(theme_name, interaction.user.id, interaction.guild_id):
            await interaction.response.send_message(
                f"{theme.deniedIcon} You can only edit themes made on your server.", ephemeral=True)
            return
        notice = f"{theme.verifiedIcon} Theme created. It starts with the default icons and colors." if created else ""
        await self._reply(interaction, ThemeEditorView(self, interaction.user.id, interaction.guild_id, theme_name,
                                                       read_only=read_only, notice=notice))

    async def open_delete(self, interaction: discord.Interaction, theme_name: str):
        from .pimp_my_bot_menu import delete_page
        allowed, reason = self.can_delete_theme(theme_name, interaction.user.id, interaction.guild_id)
        if not load_theme(theme_name):
            allowed, reason = False, f"There is no theme called **{theme_name}**."
        if allowed:
            await self._reply(interaction, delete_page(self, interaction.user.id, interaction.guild_id, theme_name))
        else:
            await interaction.response.send_message(f"{theme.deniedIcon} {reason}", ephemeral=True)

    @pimp_group.command(name='menu', description='Open the interactive theme menu')
    async def pimp_menu(self, interaction: discord.Interaction):
        """Open the interactive theme management menu."""
        if not await self._check_admin(interaction):
            return
        from .pimp_my_bot_menu import ThemeMenuView
        await self._reply(interaction, ThemeMenuView(self, interaction.user.id, interaction.guild_id))

    @pimp_group.command(name='view', description='View a theme\'s icons and settings')
    @discord.app_commands.describe(theme='The theme to view')
    async def pimp_view(self, interaction: discord.Interaction, theme: str):
        """View detailed theme information."""
        if not await self._check_admin(interaction):
            return
        await self.open_editor(interaction, theme, read_only=True)

    @pimp_group.command(name='create', description='Create a new theme from default template')
    @discord.app_commands.describe(name='Name for the new theme')
    async def pimp_create(self, interaction: discord.Interaction, name: str):
        """Create a new theme with the given name."""
        if not await self._check_admin(interaction):
            return
        result = await self.create_theme_with_metadata(name, interaction.user.id, "", interaction.guild_id)
        if result["success"]:
            await self.open_editor(interaction, name.strip(), created=True)
        else:
            await interaction.response.send_message(result["error"], ephemeral=True)

    @pimp_group.command(name='edit', description='Open the theme editor')
    @discord.app_commands.describe(theme='The theme to edit')
    async def pimp_edit(self, interaction: discord.Interaction, theme: str):
        """Open the theme editor for a specific theme."""
        if not await self._check_admin(interaction):
            return
        await self.open_editor(interaction, theme)

    @pimp_group.command(name='set', description='Set a theme for this server only')
    @discord.app_commands.describe(theme_name='The theme to use for this server')
    async def pimp_set(self, interaction: discord.Interaction, theme_name: str):
        """Set a theme override for this server."""
        if not await self._check_admin(interaction):
            return
        guild_id = await self._server_only(interaction)
        if guild_id is None:
            return

        if not load_theme(theme_name):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Theme '{theme_name}' not found.",
                ephemeral=True
            )
            return

        self.activate_theme_for_server(guild_id, theme_name)
        await interaction.response.send_message(
            f"{theme.verifiedIcon} Theme **{theme_name}** is now active for this server.",
            ephemeral=True
        )

    @pimp_group.command(name='global', description='Set the global active theme (Global Admin only)')
    @discord.app_commands.describe(theme_name='The theme to activate globally')
    async def pimp_global(self, interaction: discord.Interaction, theme_name: str):
        """Set the global active theme. Requires Global Admin."""
        if not await require_global_admin(interaction, "Only global administrators can set the global theme."):
            return
        if not load_theme(theme_name):
            await interaction.response.send_message(f"{theme.deniedIcon} There is no theme called **{theme_name}**.",
                                                    ephemeral=True)
            return
        self.set_global_theme(theme_name)
        await interaction.response.send_message(f"{theme.verifiedIcon} **{theme_name}** is now the global default.")

    @pimp_group.command(name='export', description='Export a theme as JSON file')
    @discord.app_commands.describe(theme='The theme to export')
    async def pimp_export(self, interaction: discord.Interaction, theme: str):
        """Export a theme to a JSON file."""
        if not await self._check_admin(interaction):
            return
        await self.export_theme(interaction, theme)

    @pimp_group.command(name='import', description='Import a theme from JSON file')
    @discord.app_commands.describe(file='JSON file containing the theme data')
    async def pimp_import(self, interaction: discord.Interaction, file: discord.Attachment):
        """Import a theme from a JSON file."""
        if not await self._check_admin(interaction):
            return
        await self.import_theme(interaction, file)

    @pimp_group.command(name='delete', description='Delete a theme')
    @discord.app_commands.describe(theme='The theme to delete')
    async def pimp_delete(self, interaction: discord.Interaction, theme: str):
        """Delete a theme (with restrictions)."""
        if not await self._check_admin(interaction):
            return
        await self.open_delete(interaction, theme)

    @pimp_group.command(name='clear', description='Clear server theme override and use global theme')
    async def pimp_clear(self, interaction: discord.Interaction):
        """Clear server-specific theme and use global theme instead."""
        if not await self._check_admin(interaction):
            return
        guild_id = await self._server_only(interaction)
        if guild_id is None:
            return

        self.clear_server_theme(guild_id)
        await interaction.response.send_message(
            f"{theme.verifiedIcon} Server theme cleared. Now using global theme.",
            ephemeral=True
        )

    @pimp_group.command(name='share', description='Share a theme to the online gallery')
    @discord.app_commands.describe(theme_name='The theme to share')
    async def pimp_share(self, interaction: discord.Interaction, theme_name: str):
        """Share a theme to the community gallery website."""
        if not await self._check_admin(interaction):
            return

        if not PermissionManager.is_admin(interaction.user.id)[1]:
            data = load_theme(theme_name)
            problem = None
            if not data:
                problem = f"Theme '{theme_name}' not found."
            elif data["created_guild_id"] != (interaction.guild_id if interaction.guild else None):
                problem = "You can only share themes created on your server."
            if problem:
                await interaction.response.send_message(f"{theme.deniedIcon} {problem}", ephemeral=True)
                return

        await interaction.response.defer(ephemeral=True)

        result = await self.share_theme_to_gallery(
            theme_name, interaction.user.id, interaction.user.display_name)
        if result["success"]:
            answer = f"{theme.verifiedIcon} **{theme_name}** is in the [theme gallery]({result['url']})."
        else:
            answer = f"{theme.deniedIcon} {result['error']}"
        await interaction.followup.send(answer, ephemeral=True)

    @pimp_view.autocomplete('theme')
    @pimp_edit.autocomplete('theme')
    @pimp_set.autocomplete('theme_name')
    @pimp_global.autocomplete('theme_name')
    @pimp_export.autocomplete('theme')
    @pimp_delete.autocomplete('theme')
    @pimp_share.autocomplete('theme_name')
    async def theme_autocomplete(self, interaction: discord.Interaction, current: str):
        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                names = [row[0] for row in conn.execute("SELECT themeName FROM pimpsettings")]
            return [discord.app_commands.Choice(name=name, value=name)
                    for name in names if current.lower() in name.lower()][:25]
        except Exception:
            return []

    async def create_theme_with_metadata(self, new_theme_name: str, creator_id: int, description: str = "", guild_id: int = None) -> dict:
        """Create a new theme with description and timestamp. Returns dict with success/error."""
        new_theme_name = new_theme_name.strip()
        if not 1 <= len(new_theme_name) <= 50:
            return {"success": False, "error": f"{theme.deniedIcon} A theme name has 1 to 50 characters."}

        try:
            if load_theme(new_theme_name):
                return {"success": False, "error": f"{theme.deniedIcon} A theme with the name **{new_theme_name}** already exists!"}
            values = load_theme("default")
            if not values:
                return {"success": False, "error": f"{theme.deniedIcon} Default theme not found!"}
            del values["id"]
            values |= {"themeName": new_theme_name, "themeCreator": creator_id, "is_active": 0,
                       "themeDescription": description, "createdAt": datetime.now().strftime("%Y-%m-%d %H:%M"),
                       "created_guild_id": guild_id}
            with sqlite3.connect(THEME_DB_PATH) as conn:
                insert_theme(conn, values)
            return {"success": True}
        except Exception as e:
            logger.error(f"Create theme with metadata error: {e}")
            print(f"Create theme with metadata error: {e}")
            return {"success": False, "error": f"{theme.deniedIcon} Error creating theme: {e}"}

    def export_data(self, theme_name: str) -> dict | None:
        """The theme in the format of exported files, None when it doesn't exist."""
        data = load_theme(theme_name)
        if not data:
            return None
        return {
            "themeName": theme_name,
            "themeDescription": data.get('themeDescription', ''),
            "icons": {icon_name: data.get(icon_name) for icon_name in ICON_NAMES},
            "dividers": {f"divider{i}": {part.lower(): data.get(f'divider{part}{i}')
                                         for part in ("Start", "Pattern", "End", "Length")} for i in (1, 2, 3)},
            "colors": {key: data.get(key) for key in (
                "emColorString1", "emColorString2", "emColorString3", "emColorString4", "headerColor1", "headerColor2")},
        }

    def export_file(self, theme_name: str) -> discord.File | None:
        """The theme as a JSON file, None when it doesn't exist."""
        data = self.export_data(theme_name)
        if data is None:
            return None
        content = json.dumps(data, indent=2, ensure_ascii=False).encode('utf-8')
        return discord.File(io.BytesIO(content), filename=f"{theme_name}_theme.json")

    async def export_theme(self, interaction: discord.Interaction, themename: str):
        file = self.export_file(themename)
        if file is None:
            await interaction.response.send_message(f"{theme.deniedIcon} There is no theme called **{themename}**.",
                                                    ephemeral=True)
            return
        await interaction.response.send_message(f"{theme.exportIcon} Theme **{themename}**", file=file)

    def save_import(self, content: bytes, user_id: int, guild_id: int | None) -> str:
        """Adds the theme from an exported file and returns its name. Raises ValueError when it isn't one."""
        theme_data = json.loads(content.decode('utf-8'))
        parts = [theme_data.get(key, {}) for key in ("icons", "dividers", "colors")] if isinstance(theme_data, dict) else []
        if not any(parts) or not all(isinstance(part, dict) for part in parts):
            raise ValueError("not a theme")
        theme_name = str(theme_data.get("themeName") or "imported_theme")[:50]

        # Don't allow overwriting default
        if theme_name.lower() == "default":
            theme_name = "imported_default"

        base_name, counter = theme_name, 0
        while load_theme(theme_name):
            counter += 1
            theme_name = f"{base_name}_{counter}"

        icons, dividers, colors = parts
        values = {
            'themeName': theme_name,
            'themeCreator': user_id,
            'created_guild_id': guild_id,
            'is_active': 0,
            'themeDescription': theme_data.get('themeDescription', '')
        }
        for icon_name, icon in icons.items():
            # An icon is a string, or in a nested format: {"emoji": "<:...>", "name": "...", "id": "..."}
            values[icon_name] = (icon.get('emoji') or icon.get('value') or icon.get('url')
                                 if isinstance(icon, dict) else icon)
        for key, divider in dividers.items():
            if isinstance(divider, dict):
                # {"start": "━", "pattern": "━", "end": "━", "length": 20, "codeBlock": false}, or {"raw": "━"}
                # in old exports
                num, raw = key[-1], divider.get('raw', '━')
                is_old = 'raw' in divider
                for part in ("Start", "Pattern", "End"):
                    values[f'divider{part}{num}'] = raw if is_old else divider.get(part.lower(), '━')
                values[f'dividerLength{num}'] = 20 if is_old else divider.get('length', 20)
                values[f'dividerCodeBlock{num}'] = 1 if not is_old and divider.get('codeBlock') else 0
            elif key.startswith('divider'):
                values[key] = divider  # flat format of old exports: dividerLength1, dividerStart1, etc.
        values |= colors

        with sqlite3.connect(THEME_DB_PATH) as conn:
            columns = {col[1] for col in conn.execute("PRAGMA table_info(pimpsettings)")} - {'id'}
            insert_theme(conn, {column: value for column, value in values.items() if column in columns})
        return theme_name

    async def import_theme(self, interaction: discord.Interaction, import_file: discord.Attachment):
        """Adds a theme from a file and answers with the result."""
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            theme_name = self.save_import(await import_file.read(), interaction.user.id, interaction.guild_id)
        except ValueError:
            await interaction.followup.send(f"{theme.deniedIcon} That isn't an exported theme file.", ephemeral=True)
            return
        except (sqlite3.Error, discord.HTTPException) as e:
            logger.error(f"Theme import error: {e}")
            print(f"Theme import error: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} The theme couldn't be imported.", ephemeral=True)
            return
        await interaction.followup.send(f"{theme.verifiedIcon} Theme **{theme_name}** imported.", ephemeral=True)

    async def show_theme_menu(self, interaction: discord.Interaction, selected: str = None, notice: str = ""):
        from .pimp_my_bot_menu import ThemeMenuView
        await ThemeMenuView(self, interaction.user.id, interaction.guild_id, selected, notice).display(interaction)

    def claim_emoji_session(self, session_key):
        """Return the session if it exists and hasn't expired; expired ones are dropped."""
        session = self.emoji_edit_sessions.get(session_key)
        if session is None:
            return None
        if time.time() - session['created_at'] > session['timeout']:
            del self.emoji_edit_sessions[session_key]
            return None
        return session

    @commands.Cog.listener()
    async def on_message(self, message):
        """Takes the emoji or picture someone sends for the icon they are changing."""
        if message.author.bot:
            return

        session_key = f"{message.author.id}_{message.channel.id}"
        session = self.claim_emoji_session(session_key)
        if session is None:
            return

        image_url = next(
            (attachment.url for attachment in message.attachments
             if (attachment.content_type or "").startswith('image/')
             or attachment.filename.lower().endswith(IMAGE_EXTENSIONS)), None)
        value = image_url or resolve_emoji_input(message.content)
        if value is None:
            return

        del self.emoji_edit_sessions[session_key]
        changed = await self._process_emoji_update(
            session['icon_name'], value, session['theme_name'], session['on_change'])
        try:
            if changed:
                await message.delete()
            else:
                await message.add_reaction(theme.deniedIcon)
        except discord.HTTPException:
            pass  # Message may already be deleted or we lack permissions


async def setup(bot):
    await bot.add_cog(Theme(bot))