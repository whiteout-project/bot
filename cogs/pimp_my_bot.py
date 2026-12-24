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
import time
import base64
import unicodedata
import aiohttp
import logging
from typing import Tuple
from contextlib import closing, contextmanager
from contextvars import ContextVar

logger = logging.getLogger('bot')
from .permission_handler import PermissionManager

# Database path constant
THEME_DB_PATH = 'db/pimpmybot.sqlite'

# Theme Gallery API configuration (temporarily disabled)
THEME_GALLERY_URL = ""
THEME_GALLERY_API_KEY = ""

# Default values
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
        # Import theme here to avoid circular import at module level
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


def resolve_emoji_input(content: str) -> str | None:
    # Image URL or unicode emoji to store for an icon, None when unusable
    content = content.strip()
    emoji_match = re.search(r'<(a)?:\w+:(\d+)>', content)
    if emoji_match:
        emoji_ext = "gif" if emoji_match.group(1) else "png"
        return f"https://cdn.discordapp.com/emojis/{emoji_match.group(2)}.{emoji_ext}"
    if content.startswith('http') and any(ext in content.lower() for ext in ['.png', '.jpg', '.jpeg', '.gif', '.webp']):
        return content
    if content and len(content) <= 10:
        for char in content:
            try:
                if unicodedata.category(char) in ['So', 'Sm'] or ord(char) > 0x1F000:
                    return content
            except (ValueError, TypeError):
                pass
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


def build_divider(start, pattern, end, length, max_length=99):
    """Build a divider string with exact character length.

    Args:
        start: Start character(s)
        pattern: Repeating pattern string (repeats as-is)
        end: End character(s)
        length: Total character count of the output
        max_length: Maximum allowed length (default 99)

    Returns:
        A divider string of exactly `length` characters
    """
    if length > max_length:
        length = max_length

    start_str = str(start) if start else ""
    end_str = str(end) if end else ""
    pattern_str = str(pattern) if pattern else "━"

    # Calculate space available for pattern (reserve room for end)
    pattern_space = length - len(start_str) - len(end_str)

    if pattern_space <= 0:
        return (start_str + end_str)[:length]

    # Repeat pattern to fill the middle space
    if pattern_str:
        repeats_needed = (pattern_space // len(pattern_str)) + 1
        middle = (pattern_str * repeats_needed)[:pattern_space]
    else:
        middle = ""

    return start_str + middle + end_str

class ThemeValues:
    """Resolved icons, colors and dividers of one theme."""

    def __init__(self, theme_dict: dict | None = None, accessible_emoji_ids: set | None = None):
        self._set_defaults()
        if theme_dict:
            self._apply_theme(theme_dict)
        if accessible_emoji_ids is not None:
            self._hide_inaccessible_emojis(accessible_emoji_ids)


    def _set_defaults(self):
        """Set all theme values to defaults."""
        # Set all icon defaults using ICON_NAMES constant
        for icon_name in ICON_NAMES:
            setattr(self, icon_name, DEFAULT_EMOJI)

        # Color defaults (as integers for discord.Color)
        self.emColor1 = 0x0000FF  # blue
        self.emColor2 = 0xFF0000  # red
        self.emColor3 = 0x00FF00  # green
        self.emColor4 = 0xFFFF00  # yellow

        # Color strings (for display/editing)
        self.emColorString1 = "#0000FF"
        self.emColorString2 = "#FF0000"
        self.emColorString3 = "#00FF00"
        self.emColorString4 = "#FFFF00"

        # Divider defaults (20 chars to fit mobile with thumbnails)
        self.upperDivider = "━━━━━━━━━━━━━━━━━━━━"
        self.lowerDivider = "━━━━━━━━━━━━━━━━━━━━"
        self.middleDivider = "━━━━━━━━━━━━━━━━━━━━"

    def _apply_theme(self, theme_dict):
        """Apply theme data from database row dictionary."""
        # Apply icons using the ICON_NAMES constant
        for icon_name in ICON_NAMES:
            value = theme_dict.get(icon_name) or DEFAULT_ICON_VALUES.get(icon_name) or DEFAULT_EMOJI
            setattr(self, icon_name, value)

        # Apply divider settings using the shared build_divider function
        # Code block wrapping is configurable per divider (default: no code block)
        divider1 = build_divider(
            theme_dict.get('dividerStart1') or "━",
            theme_dict.get('dividerPattern1') or "━",
            theme_dict.get('dividerEnd1') or "━",
            int(theme_dict.get('dividerLength1') or 20)
        )
        divider2 = build_divider(
            theme_dict.get('dividerStart2') or "━",
            theme_dict.get('dividerPattern2') or "━",
            theme_dict.get('dividerEnd2') or "━",
            int(theme_dict.get('dividerLength2') or 20)
        )
        divider3 = build_divider(
            theme_dict.get('dividerStart3') or "━",
            theme_dict.get('dividerPattern3') or "━",
            theme_dict.get('dividerEnd3') or "━",
            int(theme_dict.get('dividerLength3') or 20)
        )

        # Apply code block wrapping if enabled
        self.upperDivider = f"`{divider1}`" if theme_dict.get('dividerCodeBlock1') else divider1
        self.lowerDivider = f"`{divider2}`" if theme_dict.get('dividerCodeBlock2') else divider2
        self.middleDivider = f"`{divider3}`" if theme_dict.get('dividerCodeBlock3') else divider3

        # Apply colors by name
        self.emColorString1 = theme_dict.get('emColorString1') or "#0000FF"
        self.emColorString2 = theme_dict.get('emColorString2') or "#FF0000"
        self.emColorString3 = theme_dict.get('emColorString3') or "#00FF00"
        self.emColorString4 = theme_dict.get('emColorString4') or "#FFFF00"

        # Convert color strings to integers (with fallback for malformed values)
        def parse_color(color_str: str, default: int) -> int:
            try:
                return int(color_str.lstrip('#'), 16)
            except ValueError:
                return default

        self.emColor1 = parse_color(self.emColorString1, 0x0000FF)
        self.emColor2 = parse_color(self.emColorString2, 0xFF0000)
        self.emColor3 = parse_color(self.emColorString3, 0x00FF00)
        self.emColor4 = parse_color(self.emColorString4, 0xFFFF00)

    def _hide_inaccessible_emojis(self, accessible_emoji_ids: set):
        for icon_name in ICON_NAMES:
            match = re.match(r'<a?:(\w+):(\d+)>', str(getattr(self, icon_name, "") or ""))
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
        if not self._bot:
            return set()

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
        # Ensure db directory exists
        os.makedirs(os.path.dirname(THEME_DB_PATH), exist_ok=True)

        with sqlite3.connect(THEME_DB_PATH) as conn:
            cursor = conn.cursor()

            # Create table if not exists
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS pimpsettings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    themeName TEXT UNIQUE NOT NULL,
                    themeCreator INTEGER,
                    allianceOldIcon TEXT, avatarOldIcon TEXT, stoveOldIcon TEXT, stateOldIcon TEXT,
                    allianceIcon TEXT, avatarIcon TEXT, stoveIcon TEXT, stateIcon TEXT,
                    listIcon TEXT, fidIcon TEXT, timeIcon TEXT, homeIcon TEXT,
                    num1Icon TEXT, num2Icon TEXT, num3Icon TEXT, num4Icon TEXT,
                    num5Icon TEXT, num10Icon TEXT, newIcon TEXT, pinIcon TEXT,
                    saveIcon TEXT, robotIcon TEXT, crossIcon TEXT, heartIcon TEXT,
                    shieldIcon TEXT, targetIcon TEXT, redeemIcon TEXT, membersIcon TEXT,
                    averageIcon TEXT, messageIcon TEXT, supportIcon TEXT, foundryIcon TEXT,
                    announceIcon TEXT, ministerIcon TEXT, researchIcon TEXT, trainingIcon TEXT,
                    crazyJoeIcon TEXT, bearTrapIcon TEXT, calendarIcon TEXT, editListIcon TEXT,
                    settingsIcon TEXT, hourglassIcon TEXT, messageNoIcon TEXT, blankListIcon TEXT,
                    alarmClockIcon TEXT, magnifyingIcon TEXT, frostdragonIcon TEXT, canyonClashIcon TEXT,
                    constructionIcon TEXT, castleBattleIcon TEXT,
                    giftIcon TEXT, giftsIcon TEXT, giftAddIcon TEXT, giftAlarmIcon TEXT,
                    gifAlertIcon TEXT, giftCheckIcon TEXT, giftTotalIcon TEXT, giftDeleteIcon TEXT,
                    giftHashtagIcon TEXT, giftSettingsIcon TEXT,
                    processingIcon TEXT, verifiedIcon TEXT, questionIcon TEXT, transferIcon TEXT,
                    multiplyIcon TEXT, divideIcon TEXT, deniedIcon TEXT, deleteIcon TEXT,
                    exportIcon TEXT, importIcon TEXT, retryIcon TEXT, totalIcon TEXT,
                    infoIcon TEXT, warnIcon TEXT, addIcon TEXT,
                    prevIcon TEXT, nextIcon TEXT, backIcon TEXT, forwardIcon TEXT,
                    minusIcon TEXT, chartIcon TEXT, documentIcon TEXT, eyeIcon TEXT,
                    globeIcon TEXT, wizardIcon TEXT, muteIcon TEXT,
                    shutdownZzzIcon TEXT, shutdownDoorIcon TEXT, shutdownHandIcon TEXT,
                    shutdownMoonIcon TEXT, shutdownPlugIcon TEXT, shutdownStopIcon TEXT,
                    shutdownClapperIcon TEXT, shutdownSparkleIcon TEXT,
                    startupGiftIcon TEXT, startupBoxingIcon TEXT, startupRocketIcon TEXT,
                    startupLockIcon TEXT, startupFireIcon TEXT, startupSwordsIcon TEXT,
                    startupIceIcon TEXT, startupCashIcon TEXT,
                    medalIcon TEXT, checkIcon TEXT, circleIcon TEXT,
                    userIcon TEXT, trashIcon TEXT, refreshIcon TEXT, levelIcon TEXT,
                    lockIcon TEXT, cleanIcon TEXT, archiveIcon TEXT, upIcon TEXT, downIcon TEXT,
                    crownIcon TEXT, linkIcon TEXT, chatIcon TEXT, bellIcon TEXT, boltIcon TEXT,
                    locationIcon TEXT, testIcon TEXT, packageIcon TEXT, ticketIcon TEXT, fireIcon TEXT, searchIcon TEXT, paletteIcon TEXT,
                    eyesIcon TEXT, copyIcon TEXT, starIcon TEXT,
                    fortressBattleIcon TEXT, frostfireMineIcon TEXT, svsIcon TEXT, mercenaryIcon TEXT, dailyResetIcon TEXT,
                    dividerStart1 TEXT, dividerPattern1 TEXT, dividerEnd1 TEXT, dividerLength1 INTEGER, dividerCodeBlock1 INTEGER DEFAULT 0,
                    dividerStart2 TEXT, dividerPattern2 TEXT, dividerEnd2 TEXT, dividerLength2 INTEGER, dividerCodeBlock2 INTEGER DEFAULT 0,
                    dividerStart3 TEXT, dividerPattern3 TEXT, dividerEnd3 TEXT, dividerLength3 INTEGER, dividerCodeBlock3 INTEGER DEFAULT 0,
                    emColorString1 TEXT, emColorString2 TEXT, emColorString3 TEXT, emColorString4 TEXT,
                    headerColor1 TEXT, headerColor2 TEXT,
                    furnaceLevel0 TEXT, furnaceLevel1 TEXT, furnaceLevel2 TEXT, furnaceLevel3 TEXT,
                    furnaceLevel4 TEXT, furnaceLevel5 TEXT, furnaceLevel6 TEXT, furnaceLevel7 TEXT,
                    furnaceLevel8 TEXT, furnaceLevel9 TEXT, furnaceLevel10 TEXT, furnaceLevel11 TEXT,
                    furnaceLevel12 TEXT, furnaceLevel13 TEXT, furnaceLevel14 TEXT, furnaceLevel15 TEXT,
                    furnaceLevel16 TEXT, furnaceLevel17 TEXT, furnaceLevel18 TEXT, furnaceLevel19 TEXT,
                    furnaceLevel20 TEXT, furnaceLevel21 TEXT, furnaceLevel22 TEXT, furnaceLevel23 TEXT,
                    furnaceLevel24 TEXT, furnaceLevel25 TEXT, furnaceLevel26 TEXT, furnaceLevel27 TEXT,
                    furnaceLevel28 TEXT, furnaceLevel29 TEXT, furnaceLevel30 TEXT,
                    is_active INTEGER DEFAULT 0,
                    themeDescription TEXT DEFAULT '',
                    createdAt TEXT DEFAULT '',
                    created_guild_id INTEGER
                )
            """)

            # Create server_themes table for per-server theme selection
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS server_themes (
                    guild_id INTEGER PRIMARY KEY,
                    theme_name TEXT NOT NULL
                )
            """)

            # Migration: Add dividerCodeBlock columns if they don't exist
            cursor.execute("PRAGMA table_info(pimpsettings)")
            existing_columns = {col[1] for col in cursor.fetchall()}
            for col_name in ['dividerCodeBlock1', 'dividerCodeBlock2', 'dividerCodeBlock3']:
                if col_name not in existing_columns:
                    cursor.execute(f"ALTER TABLE pimpsettings ADD COLUMN {col_name} INTEGER DEFAULT 0")

            # Migration: Add startup icon columns if they don't exist
            startup_icons = [
                'startupGiftIcon', 'startupBoxingIcon', 'startupRocketIcon',
                'startupLockIcon', 'startupFireIcon', 'startupSwordsIcon',
                'startupIceIcon', 'startupCashIcon'
            ]
            for col_name in startup_icons:
                if col_name not in existing_columns:
                    cursor.execute(f"ALTER TABLE pimpsettings ADD COLUMN {col_name} TEXT")

            # Backfill NULL icon columns with defaults for all existing themes
            for icon_name, default_value in DEFAULT_ICON_VALUES.items():
                if icon_name in existing_columns or icon_name in startup_icons:
                    cursor.execute(
                        f"UPDATE pimpsettings SET {icon_name} = ? WHERE {icon_name} IS NULL",
                        (default_value,)
                    )
            conn.commit()

            # Check if default theme exists
            cursor.execute("SELECT COUNT(*) FROM pimpsettings WHERE themeName='default'")
            if cursor.fetchone()[0] == 0:
                # Insert default theme with proper emojis
                cursor.execute("""
                    INSERT OR IGNORE INTO pimpsettings (
                        themeName, themeCreator, is_active,
                        allianceOldIcon, avatarOldIcon, stoveOldIcon, stateOldIcon,
                        allianceIcon, avatarIcon, stoveIcon, stateIcon,
                        listIcon, fidIcon, timeIcon, homeIcon,
                        num1Icon, num2Icon, num3Icon, num4Icon,
                        num5Icon, num10Icon, newIcon, pinIcon,
                        saveIcon, robotIcon, crossIcon, heartIcon,
                        shieldIcon, targetIcon, redeemIcon, membersIcon,
                        averageIcon, messageIcon, supportIcon, foundryIcon,
                        announceIcon, ministerIcon, researchIcon, trainingIcon,
                        crazyJoeIcon, bearTrapIcon, calendarIcon, editListIcon,
                        settingsIcon, hourglassIcon, messageNoIcon, blankListIcon,
                        alarmClockIcon, magnifyingIcon, frostdragonIcon, canyonClashIcon,
                        constructionIcon, castleBattleIcon,
                        giftIcon, giftsIcon, giftAddIcon, giftAlarmIcon,
                        gifAlertIcon, giftCheckIcon, giftTotalIcon, giftDeleteIcon,
                        giftHashtagIcon, giftSettingsIcon,
                        processingIcon, verifiedIcon, questionIcon, transferIcon,
                        multiplyIcon, divideIcon, deniedIcon, deleteIcon,
                        exportIcon, importIcon, retryIcon, totalIcon,
                        infoIcon, warnIcon, addIcon,
                        prevIcon, nextIcon, backIcon, forwardIcon,
                        minusIcon, chartIcon, documentIcon, eyeIcon,
                        globeIcon, wizardIcon, muteIcon,
                        shutdownZzzIcon, shutdownDoorIcon, shutdownHandIcon,
                        shutdownMoonIcon, shutdownPlugIcon, shutdownStopIcon,
                        shutdownClapperIcon, shutdownSparkleIcon,
                        startupGiftIcon, startupBoxingIcon, startupRocketIcon,
                        startupLockIcon, startupFireIcon, startupSwordsIcon,
                        startupIceIcon, startupCashIcon,
                        medalIcon, checkIcon, circleIcon,
                        userIcon, trashIcon, refreshIcon, levelIcon,
                        lockIcon, cleanIcon, archiveIcon, upIcon, downIcon,
                        crownIcon, linkIcon, chatIcon, bellIcon, boltIcon,
                        locationIcon, testIcon, packageIcon, ticketIcon, fireIcon, searchIcon, paletteIcon,
                        eyesIcon, copyIcon, starIcon,
                        fortressBattleIcon, frostfireMineIcon, svsIcon, mercenaryIcon, dailyResetIcon,
                        dividerStart1, dividerPattern1, dividerEnd1, dividerLength1,
                        dividerStart2, dividerPattern2, dividerEnd2, dividerLength2,
                        dividerStart3, dividerPattern3, dividerEnd3, dividerLength3,
                        emColorString1, emColorString2, emColorString3, emColorString4,
                        headerColor1, headerColor2
                    ) VALUES (
                        'default', '@WOSLand', 1,
                        '⚔️', '👤', '🔥', '🌏',
                        '⚔️', '👤', '🔥', '🌏',
                        '📜', '🆔', '🕰️', '🏠',
                        '1️⃣', '2️⃣', '3️⃣', '4️⃣',
                        '5️⃣', '🔟', '🆕', '📍',
                        '💾', '🤖', '⚔️', '💗',
                        '🛡️', '🎯', '🔄', '👥',
                        '📈', '🔊', '🆘', '🏭',
                        '📢', '🏛️', '🔬', '⚔️',
                        '🤪', '🐻', '📅', '📝',
                        '⚙️', '⏳', '🔇', '⚪',
                        '⏰', '🔍', '🐉', '⚔️',
                        '🏗️', '☀️',
                        '🎁', '🛍️', '➕', '⏰',
                        '⚠️', '✅', '🟰', '🗑️',
                        '🔢', '⚙️',
                        '🔄', '✅', '❓', '↔️',
                        '✖️', '➗', '❌', '➖',
                        '📤', '📥', '🔁', '🟰',
                        'ℹ️', '⚠️', '➕',
                        '◀️', '▶️', '⬅️', '➡️',
                        '➖', '📊', '📄', '👁️',
                        '🌍', '🧙', '🔕',
                        '💤', '🚪', '👋',
                        '🌙', '🔌', '🛑',
                        '🎬', '✨',
                        '🎁', '🥊', '🚀',
                        '🔒', '🔥', '⚔️',
                        '🧊', '💸',
                        '🎖️', '☑️', '⚪',
                        '👤', '🗑️', '🔄', '🔢',
                        '🔐', '🧹', '🗃️', '⬆️', '⬇️',
                        '👑', '🔗', '💬', '🔔', '⚡',
                        '📍', '🧪', '📦', '🎫', '🔥', '🔍', '🎨',
                        '👀', '📋', '⭐',
                        '🏰', '⛏️', '⚡', '🗡️', '🔄',
                        '━', '━', '━', 20,
                        '━', '━', '━', 20,
                        '━', '━', '━', 20,
                        '#3498DB', '#E74C3C', '#2ECC71', '#F1C40F',
                        '#1F77B4', '#28A745'
                    )
                """)
                conn.commit()
                logger.info("Theme database created with default theme.")

    def load(self):
        """Reload the bot-wide active theme and drop cached server themes. Safe to call multiple times."""
        self._ensure_db()
        self._guild_values = {}

        if not os.path.exists(THEME_DB_PATH):
            return

        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()

                cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='pimpsettings'")
                if not cursor.fetchone():
                    return

                cursor.execute("SELECT * FROM pimpsettings WHERE is_active=1 LIMIT 1")
                theme_row = cursor.fetchone()

                if not theme_row:
                    cursor.execute("SELECT * FROM pimpsettings WHERE themeName=?", ("default",))
                    theme_row = cursor.fetchone()

                if theme_row:
                    self._global = ThemeValues(dict(theme_row), self._accessible_emoji_ids())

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


    def get_server_theme_name(self, guild_id: int) -> str:
        """Get the theme name for a specific server (or global if no override)."""
        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                cursor = conn.cursor()

                # Check for server-specific override
                if guild_id:
                    cursor.execute(
                        "SELECT theme_name FROM server_themes WHERE guild_id = ?",
                        (guild_id,)
                    )
                    result = cursor.fetchone()
                    if result:
                        return result[0]

                # Fall back to global active theme
                cursor.execute("SELECT themeName FROM pimpsettings WHERE is_active = 1")
                result = cursor.fetchone()
                return result[0] if result else 'default'

        except Exception:
            return 'default'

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

    def can_delete_theme(self, theme_name: str, user_id: int, guild_id: int) -> Tuple[bool, str]:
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

        is_admin, is_global = PermissionManager.is_admin(user_id)

        with sqlite3.connect(THEME_DB_PATH) as conn:
            cursor = conn.cursor()

            # Check if theme is the global active theme
            cursor.execute(
                "SELECT is_active FROM pimpsettings WHERE themeName = ?",
                (theme_name,)
            )
            result = cursor.fetchone()
            if result and result[0] == 1:
                return False, "This theme is the global default. Set another default first."

            # Check if ANY server is using this theme
            cursor.execute(
                "SELECT guild_id FROM server_themes WHERE theme_name = ?",
                (theme_name,)
            )
            servers_using = cursor.fetchall()
            if servers_using:
                server_count = len(servers_using)
                return False, f"{count_text(server_count, 'server')} still {'uses' if server_count == 1 else 'use'} this theme."

            # Check ownership (skip for global admins)
            if not is_global:
                cursor.execute(
                    "SELECT created_guild_id FROM pimpsettings WHERE themeName = ?",
                    (theme_name,)
                )
                result = cursor.fetchone()
                if result and result[0] and result[0] != guild_id:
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
            cursor = conn.cursor()
            cursor.execute("""
                INSERT OR REPLACE INTO server_themes (guild_id, theme_name)
                VALUES (?, ?)
            """, (guild_id, theme_name))
            conn.commit()

    def clear_server_theme(self, guild_id: int):
        """Remove server-specific theme override (use global theme instead)."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM server_themes WHERE guild_id = ?", (guild_id,))
            conn.commit()

    async def share_theme_to_gallery(self, theme_name: str, author_discord_id: int, author_username: str) -> dict:
        """Share a theme to the online gallery. Returns dict with success/error/url."""
        if not THEME_GALLERY_URL or not THEME_GALLERY_API_KEY:
            return {"success": False, "error": "Theme gallery not configured."}

        try:
            # Get theme data
            with sqlite3.connect(THEME_DB_PATH) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM pimpsettings WHERE themeName=?", (theme_name,))
                row = cursor.fetchone()

                if not row:
                    return {"success": False, "error": f"Theme '{theme_name}' not found."}

                theme_dict = dict(row)

            # Build theme data for upload
            icons = {}
            for icon_name in ICON_NAMES:
                icons[icon_name] = theme_dict.get(icon_name)

            dividers = {}
            for i in [1, 2, 3]:
                dividers[f"divider{i}"] = {
                    "start": theme_dict.get(f'dividerStart{i}', ''),
                    "pattern": theme_dict.get(f'dividerPattern{i}', ''),
                    "end": theme_dict.get(f'dividerEnd{i}', ''),
                    "length": theme_dict.get(f'dividerLength{i}', 20)
                }

            colors = {
                "emColorString1": theme_dict.get('emColorString1', '#0000FF'),
                "emColorString2": theme_dict.get('emColorString2', '#FF0000'),
                "emColorString3": theme_dict.get('emColorString3', '#00FF00'),
                "emColorString4": theme_dict.get('emColorString4', '#FFFF00'),
                "headerColor1": theme_dict.get('headerColor1', '#1F77B4'),
                "headerColor2": theme_dict.get('headerColor2', '#28A745')
            }

            upload_data = {
                "themeName": theme_name,
                "themeDescription": theme_dict.get('themeDescription', ''),
                "icons": icons,
                "dividers": dividers,
                "colors": colors,
                "author_discord_id": author_discord_id,
                "author_username": author_username
            }

            # Upload to gallery
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
                async with session.post(
                    f"{THEME_GALLERY_URL.rstrip('/')}/api/bot/themes",
                    json=upload_data,
                    headers={
                        "X-API-Key": THEME_GALLERY_API_KEY,
                        "Content-Type": "application/json"
                    }
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        theme_uuid = data.get("uuid", "")
                        return {
                            "success": True,
                            "url": f"{THEME_GALLERY_URL.rstrip('/')}/theme/{theme_uuid}"
                        }
                    else:
                        error_text = await resp.text()
                        return {"success": False, "error": f"Gallery API error: {error_text}"}

        except aiohttp.ClientError as e:
            return {"success": False, "error": f"Connection error: {e}"}
        except Exception as e:
            logger.error(f"Error fetching emoji from URL: {e}")
            print(f"Error fetching emoji from URL: {e}")
            return {"success": False, "error": str(e)}

    async def _process_emoji_update(self, emoji_name, new_url, themename, view_update_callback=None):
        """
        Process emoji update from URL, uploaded image, or unicode emoji.

        Args:
            emoji_name: Name of the icon to update
            new_url: URL of new image, or emoji string for unicode emoji
            themename: Name of theme to update
            view_update_callback: Optional async callback to update the view after save
        """
        try:
            from PIL import Image
            PIL_AVAILABLE = True
        except ImportError:
            PIL_AVAILABLE = False

        try:
            is_unicode_emoji = new_url and not new_url.startswith('http')

            if is_unicode_emoji:
                new_emoji_str = new_url
            else:
                app_id = self.bot.application_id
                bot_token = self.bot.http.token

                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15), trust_env=True) as session:
                    async with session.get(new_url) as resp:
                        if resp.status != 200:
                            return False
                        image_data = await resp.read()

                        max_size = 2048 * 1024
                        if len(image_data) > max_size:
                            if not PIL_AVAILABLE:
                                logger.error(f"Image too large ({len(image_data)} bytes) and PIL not available for resizing")
                                print(f"[ERROR] Image too large ({len(image_data)} bytes) and PIL not available for resizing")
                                return False

                            try:
                                img = Image.open(io.BytesIO(image_data))
                                max_dimension = 256
                                ratio = min(max_dimension / img.width, max_dimension / img.height)
                                new_size = (int(img.width * ratio), int(img.height * ratio))
                                img = img.resize(new_size, Image.Resampling.LANCZOS)

                                img_byte_arr = io.BytesIO()
                                img_format = 'PNG' if not new_url.lower().endswith('.gif') else 'GIF'
                                img.save(img_byte_arr, format=img_format, optimize=True)
                                image_data = img_byte_arr.getvalue()
                            except Exception as e:
                                logger.error(f"Image resizing failed: {e}")
                                print(f"[ERROR] Image resizing failed: {e}")
                                return False

                    icons = self._get_theme_data(themename)
                    old_value = icons.get(emoji_name, "")

                    emoji_pattern = r'<a?:(\w+):(\d+)>'
                    old_emoji_match = re.search(emoji_pattern, str(old_value))

                    # Discord emoji names: 2-32 chars, lowercase alphanumeric + underscores only
                    base_name = re.sub(r'[^a-z0-9]', '_', emoji_name.lower())
                    safe_theme = re.sub(r'[^a-z0-9]', '_', themename.lower())
                    # Remove consecutive underscores and trim
                    new_emoji_name = re.sub(r'_+', '_', f"{safe_theme}_{base_name}").strip('_')[:32]
                    # Ensure at least 2 chars
                    if len(new_emoji_name) < 2:
                        new_emoji_name = f"em_{new_emoji_name}"[:32]

                    if old_emoji_match:
                        old_emoji_id = old_emoji_match.group(2)
                        delete_url = f"https://discord.com/api/v10/applications/{app_id}/emojis/{old_emoji_id}"
                        headers = {"Authorization": f"Bot {bot_token}"}
                        try:
                            async with session.delete(delete_url, headers=headers):
                                pass
                        except Exception:
                            pass

                    if new_url.lower().endswith('.gif'):
                        mime_type = "image/gif"
                    elif new_url.lower().endswith(('.jpg', '.jpeg')):
                        mime_type = "image/jpeg"
                    else:
                        mime_type = "image/png"

                    image_base64 = base64.b64encode(image_data).decode('utf-8')
                    data_uri = f"data:{mime_type};base64,{image_base64}"

                    upload_url = f"https://discord.com/api/v10/applications/{app_id}/emojis"
                    headers = {"Authorization": f"Bot {bot_token}", "Content-Type": "application/json"}
                    payload = {"name": new_emoji_name, "image": data_uri}

                    async with session.post(upload_url, headers=headers, json=payload) as resp:
                        if resp.status == 201:
                            result = await resp.json()
                            new_emoji_id = result['id']
                            is_animated = result.get('animated', False)
                            emoji_prefix = "a" if is_animated else ""
                            new_emoji_str = f"<{emoji_prefix}:{new_emoji_name}:{new_emoji_id}>"
                        else:
                            error_text = await resp.text()
                            logger.error(f"Emoji upload failed ({resp.status}): {error_text}")
                            print(f"Emoji upload failed ({resp.status}): {error_text}")
                            return False

            with sqlite3.connect(THEME_DB_PATH) as conn:
                cursor = conn.cursor()
                if emoji_name in ICON_NAMES:
                    cursor.execute(f"UPDATE pimpsettings SET {emoji_name}=? WHERE themeName=?", (new_emoji_str, themename))
                    conn.commit()
            theme.load()

            # Call view update callback if provided
            if view_update_callback:
                try:
                    await view_update_callback()
                except Exception:
                    pass

            return True

        except Exception as e:
            logger.error(f"Edit emoji error: {e}")
            print(f"Edit emoji error: {e}")
            return False

    async def _check_admin(self, interaction: discord.Interaction) -> bool:
        """Check if user is admin. Returns True if allowed, False if not."""
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only administrators can use this command.",
                ephemeral=True
            )
            return False
        return True

    async def _reply(self, interaction: discord.Interaction, view):
        """Answers a command with a menu."""
        from .ui_v2 import NO_PINGS
        await interaction.response.send_message(view=view, allowed_mentions=NO_PINGS)

    async def open_editor(self, interaction: discord.Interaction, theme_name: str, *, read_only: bool = False,
                          created: bool = False):
        """Answers a command with one theme, to change it or only to look at it."""
        from .pimp_my_bot_editor import ThemeEditorView
        if not self._get_theme_data(theme_name):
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
        if not self._get_theme_data(theme_name):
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

    @pimp_view.autocomplete('theme')
    async def pimp_view_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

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

    @pimp_edit.autocomplete('theme')
    async def pimp_edit_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

    @pimp_group.command(name='set', description='Set a theme for this server only')
    @discord.app_commands.describe(theme_name='The theme to use for this server')
    async def pimp_set(self, interaction: discord.Interaction, theme_name: str):
        """Set a theme override for this server."""
        if not await self._check_admin(interaction):
            return
        guild_id = interaction.guild_id if interaction.guild else None
        if not guild_id:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command can only be used in a server.",
                ephemeral=True
            )
            return

        # Verify theme exists
        icons = self._get_theme_data(theme_name)
        if not icons:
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

    @pimp_set.autocomplete('theme_name')
    async def pimp_set_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

    @pimp_group.command(name='global', description='Set the global active theme (Global Admin only)')
    @discord.app_commands.describe(theme_name='The theme to activate globally')
    async def pimp_global(self, interaction: discord.Interaction, theme_name: str):
        """Set the global active theme. Requires Global Admin."""
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if not is_admin or not is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only global administrators can set the global theme.",
                ephemeral=True
            )
            return
        await self.activate_theme(interaction, theme_name)

    @pimp_global.autocomplete('theme_name')
    async def pimp_global_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

    @pimp_group.command(name='export', description='Export a theme as JSON file')
    @discord.app_commands.describe(theme='The theme to export')
    async def pimp_export(self, interaction: discord.Interaction, theme: str):
        """Export a theme to a JSON file."""
        if not await self._check_admin(interaction):
            return
        await self.export_theme(interaction, theme)

    @pimp_export.autocomplete('theme')
    async def pimp_export_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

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

    @pimp_delete.autocomplete('theme')
    async def pimp_delete_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

    @pimp_group.command(name='clear', description='Clear server theme override and use global theme')
    async def pimp_clear(self, interaction: discord.Interaction):
        """Clear server-specific theme and use global theme instead."""
        if not await self._check_admin(interaction):
            return
        guild_id = interaction.guild_id if interaction.guild else None
        if not guild_id:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command can only be used in a server.",
                ephemeral=True
            )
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

        guild_id = interaction.guild_id if interaction.guild else None
        _, is_global = PermissionManager.is_admin(interaction.user.id)

        # Check if user owns this theme (or is global admin)
        if not is_global:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT created_guild_id FROM pimpsettings WHERE themeName=?", (theme_name,))
                result = cursor.fetchone()

                if not result:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} Theme '{theme_name}' not found.",
                        ephemeral=True
                    )
                    return

                if result[0] != guild_id:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} You can only share themes created on your server.",
                        ephemeral=True
                    )
                    return

        await interaction.response.defer(ephemeral=True)

        result = await self.share_theme_to_gallery(
            theme_name,
            interaction.user.id,
            interaction.user.display_name
        )

        if result.get("success"):
            await interaction.followup.send(
                f"{theme.verifiedIcon} **{theme_name}** is in the [theme gallery]({result.get('url', '')}).",
                ephemeral=True)
        else:
            await interaction.followup.send(
                f"{theme.deniedIcon} {result.get('error', 'Failed to share theme.')}",
                ephemeral=True
            )

    @pimp_share.autocomplete('theme_name')
    async def pimp_share_autocomplete(self, interaction: discord.Interaction, current: str):
        return await self._theme_autocomplete(current)

    async def _theme_autocomplete(self, current: str):
        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT themename FROM pimpsettings")
                themes = [row[0] for row in cursor.fetchall()]

            choices = [discord.app_commands.Choice(name=t, value=t) for t in themes]
            if current:
                choices = [c for c in choices if current.lower() in c.name.lower()][:25]
            else:
                choices = choices[:25]
            return choices
        except Exception:
            return []

    def _get_theme_data(self, themename: str):
        """Fetch theme data from database."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM pimpsettings WHERE themeName=?", (themename,))
            theme_row = cursor.fetchone()

            if not theme_row:
                return None

            theme_dict = dict(theme_row)

            # Get all icons by name
            icons = {name: theme_dict.get(name) or DEFAULT_EMOJI for name in ICON_NAMES}

            # Add divider settings
            icons.update({
                'dividerEmojiStart1': theme_dict.get('dividerStart1') or "━",
                'dividerEmojiPattern1': theme_dict.get('dividerPattern1') or "━",
                'dividerEmojiEnd1': theme_dict.get('dividerEnd1') or "━",
                'dividerLength1': theme_dict.get('dividerLength1') or 20,
                'dividerEmojiStart2': theme_dict.get('dividerStart2') or "━",
                'dividerEmojiPattern2': theme_dict.get('dividerPattern2') or "━",
                'dividerEmojiEnd2': theme_dict.get('dividerEnd2') or "━",
                'dividerLength2': theme_dict.get('dividerLength2') or 20,
                'emColorString1': theme_dict.get('emColorString1') or "#0000FF",
                'emColorString2': theme_dict.get('emColorString2') or "#FF0000",
                'emColorString3': theme_dict.get('emColorString3') or "#00FF00",
                'emColorString4': theme_dict.get('emColorString4') or "#FFFF00",
                'headerColor1': theme_dict.get('headerColor1') or "#1F77B4",
                'headerColor2': theme_dict.get('headerColor2') or "#28A745",
            })

            return icons

    async def create_theme_with_metadata(self, new_theme_name: str, creator_id: int, description: str = "", guild_id: int = None) -> dict:
        """Create a new theme with description and timestamp. Returns dict with success/error."""
        from datetime import datetime

        new_theme_name = new_theme_name.strip()
        if not 1 <= len(new_theme_name) <= 50:
            return {"success": False, "error": f"{theme.deniedIcon} A theme name has 1 to 50 characters."}

        try:
            with sqlite3.connect(THEME_DB_PATH) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM pimpsettings WHERE themeName=?", (new_theme_name,))
                exists = cursor.fetchone()[0] > 0

                if exists:
                    return {"success": False, "error": f"{theme.deniedIcon} A theme with the name **{new_theme_name}** already exists!"}

                # Get column structure - exclude metadata columns we handle separately
                cursor.execute("PRAGMA table_info(pimpsettings)")
                columns_info = cursor.fetchall()
                exclude_cols = ['id', 'themeName', 'themeCreator', 'is_active', 'themeDescription', 'createdAt', 'created_guild_id']
                data_columns = [col[1] for col in columns_info if col[1] not in exclude_cols]

                # Copy values from default theme to ensure all columns are covered
                cursor.execute("SELECT * FROM pimpsettings WHERE themeName='default'")
                default_row = cursor.fetchone()
                if not default_row:
                    return {"success": False, "error": f"{theme.deniedIcon} Default theme not found!"}

                # Get column names to map values
                cursor.execute("PRAGMA table_info(pimpsettings)")
                all_columns = [col[1] for col in cursor.fetchall()]
                default_dict = dict(zip(all_columns, default_row))

                # Extract values for data columns from default theme
                all_values = [default_dict.get(col) for col in data_columns]
                created_at = datetime.now().strftime("%Y-%m-%d %H:%M")

                placeholders = ', '.join(['?' for _ in range(len(data_columns))])
                columns_str = ', '.join(data_columns)
                query = f"""INSERT INTO pimpsettings
                    (themeName, themeCreator, {columns_str}, is_active, themeDescription, createdAt, created_guild_id)
                    VALUES (?, ?, {placeholders}, 0, ?, ?, ?)"""
                cursor.execute(query, [new_theme_name, creator_id] + all_values + [description, created_at, guild_id])
                conn.commit()

            return {"success": True}
        except Exception as e:
            logger.error(f"Create theme with metadata error: {e}")
            print(f"Create theme with metadata error: {e}")
            return {"success": False, "error": f"{theme.deniedIcon} Error creating theme: {e}"}

    async def activate_theme(self, interaction: discord.Interaction, themename: str):
        if not self._get_theme_data(themename):
            await interaction.response.send_message(f"{theme.deniedIcon} There is no theme called **{themename}**.",
                                                    ephemeral=True)
            return
        self.set_global_theme(themename)
        await interaction.response.send_message(f"{theme.verifiedIcon} **{themename}** is now the global default.")

    def export_file(self, theme_name: str) -> discord.File | None:
        """The theme as a JSON file, None when it doesn't exist."""
        with sqlite3.connect(THEME_DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM pimpsettings WHERE themeName=?", (theme_name,)).fetchone()
        if not row:
            return None
        data = dict(row)
        export = {
            "themeName": theme_name,
            "themeDescription": data.get('themeDescription', ''),
            "icons": {icon_name: data.get(icon_name) for icon_name in ICON_NAMES},
            "dividers": {f"divider{i}": {
                "start": data.get(f'dividerStart{i}', '━'),
                "pattern": data.get(f'dividerPattern{i}', '━'),
                "end": data.get(f'dividerEnd{i}', '━'),
                "length": data.get(f'dividerLength{i}', 20),
            } for i in (1, 2, 3)},
            "colors": {key: data.get(key, default) for key, default in (
                ("emColorString1", "#0000FF"), ("emColorString2", "#FF0000"), ("emColorString3", "#00FF00"),
                ("emColorString4", "#FFFF00"), ("headerColor1", "#1F77B4"), ("headerColor2", "#28A745"))},
        }
        content = json.dumps(export, indent=2, ensure_ascii=False).encode('utf-8')
        return discord.File(io.BytesIO(content), filename=f"{theme_name}_theme.json")

    async def export_theme(self, interaction: discord.Interaction, themename: str):
        file = self.export_file(themename)
        if file is None:
            await interaction.response.send_message(f"{theme.deniedIcon} There is no theme called **{themename}**.",
                                                    ephemeral=True)
            return
        await interaction.response.send_message(f"{theme.exportIcon} Theme **{themename}**", file=file)

    def save_import(self, content: bytes, user_id: int) -> str:
        """Adds the theme from an exported file and returns its name. Raises ValueError when it isn't one."""
        theme_data = json.loads(content.decode('utf-8'))
        parts = [theme_data.get(key, {}) for key in ("icons", "dividers", "colors")] if isinstance(theme_data, dict) else []
        if not any(parts) or not all(isinstance(part, dict) for part in parts):
            raise ValueError("not a theme")
        theme_name = str(theme_data.get("themeName") or "imported_theme")[:50]

        # Don't allow overwriting default
        if theme_name.lower() == "default":
            theme_name = "imported_default"

        # Save to database
        with sqlite3.connect(THEME_DB_PATH) as conn:
            cursor = conn.cursor()

            # Check if theme exists and make unique name if needed
            cursor.execute("SELECT COUNT(*) FROM pimpsettings WHERE themeName=?", (theme_name,))
            exists = cursor.fetchone()[0] > 0

            if exists:
                base_name = theme_name
                counter = 1
                while exists:
                    theme_name = f"{base_name}_{counter}"
                    cursor.execute("SELECT COUNT(*) FROM pimpsettings WHERE themeName=?", (theme_name,))
                    exists = cursor.fetchone()[0] > 0
                    counter += 1

            # Build insert values from import data
            icons, dividers, colors = parts

            # Get all column names
            cursor.execute("PRAGMA table_info(pimpsettings)")
            columns_info = cursor.fetchall()
            column_names = [col[1] for col in columns_info]

            # Build values dict
            values_dict = {
                'themeName': theme_name,
                'themeCreator': user_id,
                'is_active': 0,
                'themeDescription': theme_data.get('themeDescription', '')
            }

            # Add icons (handle both flat strings and nested dict formats)
            for icon_name, icon_value in icons.items():
                if icon_name in column_names:
                    # Handle nested format: {"emoji": "<:...>", "name": "...", "id": "..."}
                    if isinstance(icon_value, dict):
                        icon_value = icon_value.get('emoji') or icon_value.get('value') or icon_value.get('url')
                    values_dict[icon_name] = icon_value

            # Add dividers (handle both nested and flat formats)
            for div_key, div_data in dividers.items():
                if isinstance(div_data, dict):
                    # Nested format: {"start": "━", "pattern": "━", "end": "━", "length": 20, "codeBlock": false}
                    # or old format: {"raw": "━"}
                    num = div_key[-1]  # divider1 -> 1
                    if f'dividerStart{num}' in column_names:
                        if 'raw' in div_data:
                            # Old export format - just has raw value
                            values_dict[f'dividerStart{num}'] = div_data.get('raw', '━')
                            values_dict[f'dividerPattern{num}'] = div_data.get('raw', '━')
                            values_dict[f'dividerEnd{num}'] = div_data.get('raw', '━')
                            values_dict[f'dividerLength{num}'] = 20
                            values_dict[f'dividerCodeBlock{num}'] = 0
                        else:
                            # New export format (from gallery)
                            values_dict[f'dividerStart{num}'] = div_data.get('start', '━')
                            values_dict[f'dividerPattern{num}'] = div_data.get('pattern', '━')
                            values_dict[f'dividerEnd{num}'] = div_data.get('end', '━')
                            values_dict[f'dividerLength{num}'] = div_data.get('length', 20)
                            # Handle codeBlock (bool from gallery -> int for db)
                            values_dict[f'dividerCodeBlock{num}'] = 1 if div_data.get('codeBlock') else 0
                elif div_key.startswith('divider') and div_key in column_names:
                    # Flat format from old export: dividerLength1, dividerStart1, etc.
                    values_dict[div_key] = div_data

            # Add colors
            for color_key, color_value in colors.items():
                if color_key in column_names:
                    values_dict[color_key] = color_value

            # Insert new theme
            insert_columns = [c for c in column_names if c != 'id' and c in values_dict]
            insert_values = [values_dict.get(c) for c in insert_columns]

            placeholders = ', '.join(['?' for _ in insert_columns])
            columns_str = ', '.join(insert_columns)

            cursor.execute(
                f"INSERT INTO pimpsettings ({columns_str}) VALUES ({placeholders})",
                insert_values
            )
            conn.commit()
        return theme_name

    async def import_theme(self, interaction: discord.Interaction, import_file: discord.Attachment):
        """Adds a theme from a file and answers with the result. Returns its name, None when it failed."""
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            theme_name = self.save_import(await import_file.read(), interaction.user.id)
        except ValueError:
            await interaction.followup.send(f"{theme.deniedIcon} That isn't an exported theme file.", ephemeral=True)
            return None
        except (sqlite3.Error, discord.HTTPException) as e:
            logger.error(f"Theme import error: {e}")
            print(f"Theme import error: {e}")
            await interaction.followup.send(f"{theme.deniedIcon} The theme couldn't be imported.", ephemeral=True)
            return None
        await interaction.followup.send(f"{theme.verifiedIcon} Theme **{theme_name}** imported.", ephemeral=True)
        return theme_name

    async def show_theme_menu(self, interaction: discord.Interaction, selected: str = None, notice: str = ""):
        from .pimp_my_bot_menu import ThemeMenuView
        await ThemeMenuView(self, interaction.user.id, interaction.guild_id, selected, notice).display(interaction)

    def claim_emoji_session(self, session_key):
        """Return the session if it exists and hasn't expired; expired ones are dropped."""
        session = self.emoji_edit_sessions.get(session_key)
        if session is None:
            return None
        if time.time() - session.get('created_at', 0) > session.get('timeout', 300):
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

        emoji_url = None
        is_valid = False

        if message.attachments:
            for attachment in message.attachments:
                if attachment.content_type and attachment.content_type.startswith('image/'):
                    emoji_url = attachment.url
                    is_valid = True
                    break
                elif any(attachment.filename.lower().endswith(ext) for ext in ['.png', '.jpg', '.jpeg', '.gif', '.webp']):
                    emoji_url = attachment.url
                    is_valid = True
                    break

        if not is_valid:
            emoji_url = resolve_emoji_input(message.content)
            is_valid = emoji_url is not None

        if not is_valid:
            return

        del self.emoji_edit_sessions[session_key]

        try:
            success = await self._process_emoji_update(
                session['icon_name'], emoji_url or message.content.strip(), session['theme_name'], session['on_change'])

            # On success, delete the message immediately. On failure, react with X.
            if success:
                try:
                    await message.delete()
                except discord.HTTPException:
                    pass  # Message may already be deleted or we lack permissions
            else:
                await message.add_reaction(theme.deniedIcon)

        except Exception as e:
            logger.error(f"Error processing emoji from message: {e}")
            print(f"Error processing emoji from message: {e}")
            try:
                await message.add_reaction(theme.deniedIcon)
            except discord.HTTPException:
                pass

async def setup(bot):
    await bot.add_cog(Theme(bot))