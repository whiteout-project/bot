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
from .bot_restart import is_container
from .bot_version import MAJOR, OTHER_MAJOR, is_newer_version, newest_release
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, safe_edit_message, menu_timeout, use_guild_theme

logger = logging.getLogger('bot')


class _UpdateAndRestartView(discord.ui.View):
    """Buttons on the Check-for-Updates ephemeral: install the newest release, or switch to bot v3.
    Both restart without --no-update so the startup updater can do the work."""

    def __init__(self, bot, updates_needed: bool, other: str | None):
        super().__init__(timeout=menu_timeout())
        self.bot = bot
        if not updates_needed:
            self.remove_item(self.update_and_restart)
        if not other:
            self.remove_item(self.switch_version)

    @discord.ui.button(
        label="Update & Restart",
        emoji=f"{theme.refreshIcon}",
        style=discord.ButtonStyle.danger,
    )
    async def update_and_restart(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._restart(interaction)

    @discord.ui.button(
        label=f"Switch to v{OTHER_MAJOR}",
        emoji=f"{theme.retryIcon}",
        style=discord.ButtonStyle.secondary,
    )
    async def switch_version(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self._restart(interaction, OTHER_MAJOR)

    async def _restart(self, interaction: discord.Interaction, major: int | None = None):
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if not is_admin or not is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only Global Admins can update the bot.",
                ephemeral=True,
            )
            return
        health_cog = self.bot.get_cog("BotHealth")
        if not health_cog:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Bot Health module not found. The bot can't restart.",
                ephemeral=True,
            )
            return
        await interaction.response.defer()
        await health_cog.perform_restart(interaction, allow_update=True, major=major)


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

    async def show_bot_presence(self, interaction: discord.Interaction):
        """Open the Bot Presence settings view. Global Admin only."""
        try:
            _, is_global = PermissionManager.is_admin(interaction.user.id)
            if not is_global:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Only Global Admins can change the bot's presence.",
                    ephemeral=True,
                )
                return
            view = BotPresenceView(self)
            await safe_edit_message(interaction, embed=view.build_embed(), view=view, content=None)
        except Exception as e:
            logger.error(f"Error showing bot presence: {e}")
            print(f"Error showing bot presence: {e}")
            if not interaction.response.is_done():
                await interaction.response.send_message(
                    f"{theme.warnIcon} Couldn't open Bot Presence settings. Please try again.",
                    ephemeral=True,
                )

    @commands.Cog.listener()
    async def on_interaction(self, interaction: discord.Interaction):
        if not interaction.type == discord.InteractionType.component:
            return

        custom_id = interaction.data.get("custom_id", "")
        
        if custom_id == "bot_operations":
            return
        
        if custom_id == "alliance_control_messages":
            if not interaction.response.is_done():
                await interaction.response.send_message(
                    f"{theme.warnIcon} The bot-wide toggle was replaced by a per-alliance "
                    f"\"Show Sync Messages\" setting under the alliance's Settings.",
                    ephemeral=True,
                )
            return

        if custom_id in (
            "assign_alliance", "add_admin", "remove_admin",
            "view_admin_permissions", "view_administrators",
        ):
            # The old Permissions UI was rebuilt as a single admin-list flow
            # (see show_permissions in bot_main_menu.py). These custom_ids
            # only fire from stale persisted messages — point users at the
            # new flow instead of erroring.
            if not interaction.response.is_done():
                await interaction.response.send_message(
                    f"{theme.warnIcon} The Permissions menu was redesigned. "
                    f"Please reopen Settings → Permissions to use the new flow.",
                    ephemeral=True,
                )
            return

        elif custom_id in ["main_menu", "bot_status", "bot_settings"]:
            try:
                if custom_id == "main_menu":
                    try:
                        main_menu_cog = self.bot.get_cog("MainMenu")
                        if main_menu_cog:
                            await main_menu_cog.show_main_menu(interaction)
                        else:
                            await interaction.response.send_message(
                                f"{theme.deniedIcon} An error occurred while returning to main menu.",
                                ephemeral=True
                            )
                    except Exception as e:
                        logger.error(f"Main Menu error in bot operations: {e}")
                        print(f"[ERROR] Main Menu error in bot operations: {e}")
                        if not interaction.response.is_done():
                            await interaction.response.send_message(
                                "An error occurred while returning to main menu.",
                                ephemeral=True
                            )
                        else:
                            await interaction.followup.send(
                                "An error occurred while returning to main menu.",
                                ephemeral=True
                            )

            except Exception as e:
                if not interaction.response.is_done():
                    logger.error(f"Error processing {custom_id}: {e}")
                    print(f"Error processing {custom_id}: {e}")
                    await interaction.response.send_message(
                        "An error occurred while processing your request.",
                        ephemeral=True
                    )
        elif custom_id == "check_updates":
            try:
                is_admin, is_global = PermissionManager.is_admin(interaction.user.id)

                if not is_admin or not is_global:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} Only global administrators can use this command.",
                        ephemeral=True
                    )
                    return

                await interaction.response.defer(ephemeral=True)
                current_version, new_version, update_notes, updates_needed, other = await self.check_for_updates()

                if not current_version or not new_version:
                    await interaction.followup.send(
                        f"{theme.deniedIcon} Failed to check for updates. Please try again later.", 
                        ephemeral=True
                    )
                    return

                main_embed = discord.Embed(
                    title=f"{theme.refreshIcon} Bot Update Status",
                    color=theme.emColor1 if not updates_needed else discord.Color.yellow()
                )

                main_embed.add_field(
                    name="Current Version",
                    value=f"`{current_version}`",
                    inline=True
                )

                main_embed.add_field(
                    name="Latest Version",
                    value=f"`{new_version}`",
                    inline=True
                )

                if updates_needed:
                    main_embed.add_field(
                        name="Status",
                        value=f"{theme.refreshIcon} **Update Available**",
                        inline=True
                    )

                    if update_notes:
                        notes_text = "\n".join([f"• {note.lstrip('- *•').strip()}" for note in update_notes[:10]])
                        if len(update_notes) > 10:
                            notes_text += f"\n• ... and more!"
                        
                        main_embed.add_field(
                            name="Release Notes",
                            value=notes_text[:1024],  # Discord field limit
                            inline=False
                        )

                    # Windows hosts don't auto-restart — flag it so the admin
                    # knows manual intervention will be needed after the update.
                    update_help = (
                        f"Click **Update & Restart** below to install the "
                        f"update now. The bot will reconnect automatically."
                    )
                    if sys.platform == 'win32' and not os.path.exists('/.dockerenv'):
                        update_help = (
                            f"Click **Update & Restart** below to install the "
                            f"update now.\n\n{theme.warnIcon} **Windows host "
                            f"detected.** The bot will stop after downloading "
                            f"the update. Someone with host access needs to "
                            f"start it again with `python main.py` for the "
                            f"update to finish installing."
                        )
                    main_embed.add_field(
                        name="How to Update",
                        value=update_help,
                        inline=False
                    )
                else:
                    main_embed.add_field(
                        name="Status",
                        value=f"{theme.verifiedIcon} **Up to Date**",
                        inline=True
                    )
                    main_embed.description = "Your bot is running the latest version!"

                if other:
                    switch_help = (f"All menus in Discord's new look, version `{other}`. All data stays, and you can "
                                   f"come back to v{MAJOR} in the same menu.")
                    if sys.platform == 'win32' and not is_container():
                        switch_help += (f"\n{theme.warnIcon} On Windows the bot stops first. Start it with "
                                        f"`python main.py --v{OTHER_MAJOR}`.")
                    main_embed.add_field(name=f"{theme.retryIcon} Bot v{OTHER_MAJOR}", value=switch_help, inline=False)

                view = _UpdateAndRestartView(self.bot, updates_needed, other) if updates_needed or other else discord.utils.MISSING
                await interaction.followup.send(
                    embed=main_embed,
                    view=view,
                    ephemeral=True,
                )

            except Exception as e:
                logger.error(f"Check updates error: {e}")
                print(f"Check updates error: {e}")
                error_text = f"{theme.deniedIcon} An error occurred while checking for updates."
                if not interaction.response.is_done():
                    await interaction.response.send_message(error_text, ephemeral=True)
                else:
                    await interaction.followup.send(error_text, ephemeral=True)

    async def check_for_updates(self):
        """The installed version, the newest release of this bot version with its notes and whether it's newer, and
        the newest release of the other one (v2 or v3). Empty when GitHub doesn't answer."""
        current_version = self.get_current_version()

        # Beta builds (version "beta-<sha>") track main and are ahead of the
        # latest stable tag, so don't offer the stable release as an update.
        if current_version.startswith("beta-"):
            return current_version, current_version, [], False, None

        try:
            response = await asyncio.to_thread(
                requests.get, "https://api.github.com/repos/whiteout-project/bot/releases?per_page=100", timeout=10)
            response.raise_for_status()
            releases = response.json()
        except Exception as e:
            logger.error(f"Error checking for updates: {e}")
            print(f"Error checking for updates: {e}")
            return None, None, [], False, None

        latest = newest_release(releases, MAJOR) or {"tag_name": current_version}
        other = newest_release(releases, OTHER_MAJOR) or {}
        lines = [line.strip() for line in (latest.get("body") or "").split('\n')]
        update_notes = [line for line in lines if line.startswith(('-', '*', '•'))]
        return (current_version, latest["tag_name"], update_notes,
                current_version != latest["tag_name"] and is_newer_version(latest["tag_name"], current_version),
                other.get("tag_name"))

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


class BotPresenceView(discord.ui.View):
    """Lets a Global admin pick the bot's activity type + edit its text/URL."""

    def __init__(self, cog: 'BotOperations'):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self._build_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        _, is_global = PermissionManager.is_admin(interaction.user.id)
        if not is_global:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only global admins can change bot presence.",
                ephemeral=True,
            )
            return False
        return True

    def build_embed(self) -> discord.Embed:
        p = self.cog.get_bot_presence()
        if p['activity_type'] == 'custom':
            current = f"**{p['activity_text']}**"
        else:
            verb = _PRESENCE_VERB.get(p['activity_type'], 'Playing')
            current = f"{verb} **{p['activity_text']}**"
            if p['activity_type'] == 'streaming' and p['activity_url']:
                current += f"\n└ {p['activity_url']}"
        return discord.Embed(
            title=f"{theme.robotIcon} Bot Presence",
            description=(
                f"Set the activity status shown next to the bot's name in "
                f"Discord.\n\n"
                f"{theme.upperDivider}\n"
                f"**Currently:** {current}\n"
                f"{theme.lowerDivider}\n"
                f"_Streaming requires a valid Twitch or YouTube URL. Without "
                f"it, Discord shows the activity as Playing._"
            ),
            color=theme.emColor1,
        )

    def _build_components(self):
        self.clear_items()
        current_type = self.cog.get_bot_presence()['activity_type']

        select = discord.ui.Select(
            placeholder="Activity type",
            options=[
                discord.SelectOption(
                    label=label, value=code, emoji=emoji,
                    default=(code == current_type),
                )
                for code, label, emoji in _PRESENCE_TYPES
            ],
            row=0,
        )
        select.callback = self._on_type_change
        self.add_item(select)

        edit_btn = discord.ui.Button(
            label="Edit Text" + (" / URL" if current_type == 'streaming' else ''),
            emoji=theme.editListIcon,
            style=discord.ButtonStyle.primary, row=1,
        )
        edit_btn.callback = self._open_text_modal
        self.add_item(edit_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=1,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    async def _refresh(self, interaction: discord.Interaction):
        self._build_components()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_type_change(self, interaction: discord.Interaction):
        new_type = interaction.data['values'][0]
        await self.cog.set_bot_presence(activity_type=new_type)
        await self._refresh(interaction)

    async def _open_text_modal(self, interaction: discord.Interaction):
        p = self.cog.get_bot_presence()
        modal = BotPresenceTextModal(
            self, current_text=p['activity_text'],
            current_url=p['activity_url'] or '',
            is_streaming=(p['activity_type'] == 'streaming'),
        )
        await interaction.response.send_modal(modal)

    async def _on_back(self, interaction: discord.Interaction):
        main_menu = self.cog.bot.get_cog("MainMenu")
        if main_menu:
            await main_menu.show_maintenance(interaction)


class BotPresenceTextModal(discord.ui.Modal):
    """Text (and URL when streaming) editor for the bot's activity status."""

    def __init__(self, parent_view: BotPresenceView, *,
                 current_text: str, current_url: str, is_streaming: bool):
        super().__init__(title="Edit Bot Presence")
        self.parent_view = parent_view
        self.is_streaming = is_streaming

        self.text_input = discord.ui.TextInput(
            label="Activity text",
            placeholder="e.g. Whiteout Survival",
            default=current_text, required=True,
            min_length=1, max_length=128,
        )
        self.add_item(self.text_input)

        if is_streaming:
            self.url_input = discord.ui.TextInput(
                label="Stream URL (Twitch or YouTube)",
                placeholder="https://twitch.tv/yourchannel",
                default=current_url, required=True,
                max_length=512,
            )
            self.add_item(self.url_input)
        else:
            self.url_input = None

    async def on_submit(self, interaction: discord.Interaction):
        text = self.text_input.value.strip()
        url = self.url_input.value.strip() if self.url_input else None

        if self.is_streaming:
            if not _STREAM_URL_RE.match(url or ''):
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Stream URL must be a Twitch or YouTube link "
                    f"(e.g. `https://twitch.tv/yourchannel`).",
                    ephemeral=True,
                )
                return

        await self.parent_view.cog.set_bot_presence(activity_text=text, activity_url=url)
        self.parent_view._build_components()
        await interaction.response.edit_message(
            embed=self.parent_view.build_embed(), view=self.parent_view
        )


async def setup(bot):
    await bot.add_cog(BotOperations(bot, sqlite3.connect('db/settings.sqlite')))