"""
The Maintenance menu: updates, backups, bot health, presence, support and the OCR service.
"""
import logging
import sqlite3
from contextlib import closing

import discord

from . import ui_v2
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('bot')


class MaintenanceView(ui_v2.MenuLayout):
    """Shows what the person who opened it may use. Each screen checks the person who clicks."""

    def __init__(self, cog, user_id: int, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        operations = cog.bot.get_cog("BotOperations")
        rows = []
        if PermissionManager.is_admin(user_id)[1]:
            rows += [
                ui_v2.open_row(theme.refreshIcon, "Check for Updates",
                               f"Installed: {operations.get_current_version()}" if operations else "Install new versions",
                               self._open("BotOperations", "show_update_check")),
                ui_v2.open_row(theme.archiveIcon, "Backup System", "Save the bot's data, or import it from the JS bot",
                               self._open("BackupOperations", "show_backup_menu")),
                ui_v2.open_row(theme.heartIcon, "Bot Health", "Status, cleanup, running jobs and restart",
                               self._open("BotHealth", "show_health_menu")),
                ui_v2.open_row(theme.robotIcon, "Bot Presence",
                               operations.presence_text() if operations else "The status next to the bot's name",
                               self._open("BotOperations", "show_bot_presence")),
                ui_v2.setting_row(theme.globeIcon, "External OCR Service", "Reads screenshots on another server",
                                  ui_v2.toggle_button(self._ocr_is_on(), self._edit_ocr)),
            ]
        if PermissionManager.is_owner(user_id):
            rows.append(ui_v2.open_row(theme.shutdownDoorIcon, "Leave a Server",
                                       f"The bot is in {count_text(len(cog.bot.guilds), 'server')}", self._open("BotHealth", "show_servers")))
        rows += [
            ui_v2.open_row(theme.supportIcon, "Request Support", "Get help, and collect the logs for it",
                           self._open("SupportOperations", "show_support_info")),
            ui_v2.open_row(theme.infoIcon, "About Project", "Links and credits",
                           self._open("SupportOperations", "show_about_menu")),
        ]
        self.show(ui_v2.header(theme.robotIcon, "Maintenance"), *([ui_v2.text(notice)] if notice else []),
                  ui_v2.separator(), *rows, ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Main Menu", self._main_menu, emoji=theme.homeIcon)))

    @staticmethod
    def _ocr_is_on() -> bool:
        from .bear_track import remote_ocr_url
        return remote_ocr_url() is not None

    def _open(self, cog_name: str, method: str):
        async def open_screen(interaction: discord.Interaction):
            from .bot_main_menu import _route_to_cog
            await _route_to_cog(interaction, self.cog.bot, cog_name, method)
        return open_screen

    async def _edit_ocr(self, interaction: discord.Interaction):
        if not PermissionManager.is_admin(interaction.user.id)[1]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can change this.")
            return
        await interaction.response.send_modal(ExternalOcrModal(self.cog))

    async def _main_menu(self, interaction: discord.Interaction):
        await self.cog.show_main_menu(interaction)


class ExternalOcrModal(discord.ui.Modal, title="External OCR Service"):
    """The address of the external OCR service. Empty = the bot reads screenshots itself."""

    def __init__(self, cog):
        super().__init__()
        self.cog = cog
        from .bear_track import remote_ocr_setting, OCR_REMOTE_URL_DEFAULT, OCR_REMOTE_URL_ENV
        stored = remote_ocr_setting()
        self.url_input = discord.ui.TextInput(
            label="OCR service URL",
            placeholder="Empty = the bot reads screenshots itself",
            default=stored if stored is not None else (OCR_REMOTE_URL_ENV or OCR_REMOTE_URL_DEFAULT),
            required=False,
            max_length=300,
        )
        self.add_item(self.url_input)

    async def on_submit(self, interaction: discord.Interaction):
        if not PermissionManager.is_admin(interaction.user.id)[1]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can change this.")
            return
        from .bear_track import invalidate_remote_ocr_cache
        url = self.url_input.value.strip().rstrip("/")
        try:
            with closing(sqlite3.connect("db/settings.sqlite", timeout=30.0)) as conn, conn:
                conn.execute(
                    "INSERT INTO bot_global_settings (setting_key, setting_value) VALUES ('remote_ocr_url', ?) "
                    "ON CONFLICT(setting_key) DO UPDATE SET setting_value = excluded.setting_value", (url,))
        except sqlite3.Error as e:
            logger.error(f"Failed to save External OCR URL: {e}")
            print(f"Failed to save External OCR URL: {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The setting couldn't be saved.")
            return
        invalidate_remote_ocr_cache()
        await self.cog.show_maintenance(interaction)
