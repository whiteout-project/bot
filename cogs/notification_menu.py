"""The Notifications menu, the list of notifications and the message about paused ones."""
import logging
import sqlite3
from datetime import datetime, timedelta

import discord
import pytz

from . import ui_v2
from .alliance_menu import opens
from .notification_editor import Notification, NotificationPage, load_notifications, template_embed
from .notification_event_types import get_event_icon
from .notification_fields import FieldForm, field
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('notification')


class NotificationMenu(ui_v2.MenuLayout):
    def __init__(self, system, interaction: discord.Interaction, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.system = system
        self.original_user_id = interaction.user.id
        self.guild_id = interaction.guild_id
        self._build(notice)

    def _facts(self) -> str:
        saved = load_notifications(self.guild_id)
        if not saved:
            return "Reminders for the events of your alliance. The Setup Wizard is the quickest way to start."
        active = [one for one in saved if one.enabled]
        lines = [f"{count_text(len(active), 'active notification')}"
                 + (f", {len(saved) - len(active)} paused" if len(active) < len(saved) else "")]
        now = datetime.now(pytz.UTC)
        upcoming = next((one for one in active if one.start > now), None)
        if upcoming:
            lines.append(f"Next: {upcoming.icon} **{upcoming.name}** <t:{int(upcoming.start.timestamp())}:R>")
        return "\n".join(lines)

    def _build(self, notice: str = ""):
        bot = self.system.bot
        clean_up, delay = self.system.get_guild_deletion_settings(self.guild_id)
        self.show(
            ui_v2.header(theme.bellIcon, "Notifications"), ui_v2.text(self._facts()),
            *([ui_v2.text(notice)] if notice else []), ui_v2.separator(),
            ui_v2.open_row(theme.wizardIcon, "Setup Wizard", "Set up the reminders of all common events",
                           opens(bot, "NotificationWizard", "show_wizard")),
            ui_v2.open_row(theme.alarmClockIcon, "Custom Notification", "One reminder with your own time and message",
                           self._new),
            ui_v2.open_row(theme.listIcon, "Manage Notifications", "Change, pause or delete notifications", self._manage),
            ui_v2.open_row(theme.calendarIcon, "Schedule Boards", "Posts that always show the upcoming events",
                           opens(bot, "NotificationSchedule", "show_main_menu")),
            ui_v2.open_row(theme.documentIcon, "Event Templates", "The default message of every event",
                           opens(bot, "NotificationTemplates", "show_templates")),
            ui_v2.separator(),
            ui_v2.setting_row(theme.trashIcon, "Clean-Up", "Deletes sent notifications once the event is over",
                              ui_v2.toggle_button(clean_up, self._toggle_clean_up)),
            ui_v2.setting_row(theme.timeIcon, "Clean-Up Delay", "For events without a known length",
                              ui_v2.button(count_text(delay, "minute"), self._delay,
                                           style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Main Menu", opens(bot, "MainMenu", "show_main_menu"), emoji=theme.homeIcon)))

    async def _back_here(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _new(self, interaction: discord.Interaction):
        start = datetime.now(pytz.UTC).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        new = Notification(self.guild_id, start, embed=template_embed(self.system.bot, None))
        await NotificationPage(self.system, new, self.original_user_id, self._back_here).display(interaction)

    async def _manage(self, interaction: discord.Interaction):
        await ManageNotifications(self).display(interaction)

    async def _toggle_clean_up(self, interaction: discord.Interaction):
        clean_up, delay = self.system.get_guild_deletion_settings(self.guild_id)
        self.system.set_guild_deletion_settings(self.guild_id, not clean_up, delay)
        await self._back_here(interaction)

    async def _delay(self, interaction: discord.Interaction):
        clean_up, delay = self.system.get_guild_deletion_settings(self.guild_id)

        async def save(interaction, minutes):
            if not minutes.strip().isdigit() or not int(minutes):
                raise ValueError("Enter a number of minutes, 1 or more.")
            self.system.set_guild_deletion_settings(self.guild_id, clean_up, int(minutes))
            await self._back_here(interaction)
        await interaction.response.send_modal(FieldForm("Clean-Up Delay", save, minutes=field(
            "Minutes after the event", delay, limit=5)))


class ManageNotifications(ui_v2.MenuLayout):
    """The server's notifications. Pick some to open, pause or delete them."""

    def __init__(self, menu: NotificationMenu):
        super().__init__(timeout=menu_timeout())
        self.menu = menu
        self.original_user_id = menu.original_user_id
        self.page = 0
        self.search = ""
        self.picked: list[str] = []
        self._build()

    def _shown(self) -> list[Notification]:
        saved = load_notifications(self.menu.guild_id)
        self.all_count = len(saved)
        words = self.search.lower().split()
        return [one for one in saved if all(word in self._searchable(one) for word in words)]

    def _channel(self, one: Notification) -> str:
        channel = self.menu.system.bot.get_channel(one.channel_id)
        return f"#{channel.name}" if channel else "deleted channel"

    def _searchable(self, one: Notification) -> str:
        return " ".join([one.name, one.message, *(str(text) for text in (one.embed or {}).values()),
                         self._channel(one)]).lower()

    def _line(self, one: Notification) -> str:
        channel = self.menu.system.bot.get_channel(one.channel_id)
        where = channel.mention if channel else f"{theme.warnIcon} deleted channel"
        when = f"<t:{int(one.start.timestamp())}:f>" if one.enabled else "paused"
        return f"{one.icon} **{one.name}** · {when} · {where}"

    def _build(self, notice: str = ""):
        shown = self._shown()
        self.options = [discord.SelectOption(
            label=one.name[:100], value=str(one.id), emoji=get_event_icon(one.event_type) if one.event_type else None,
            description=f"{one.start.strftime('%d %b %H:%M') if one.enabled else 'Paused'} · {self._channel(one)}"[:100],
            default=str(one.id) in self.picked) for one in shown]
        self.picked = [value for value in self.picked if value in {option.value for option in self.options}]
        self.page = min(self.page, max(0, (len(shown) - 1) // 25))
        on_page = shown[self.page * 25:(self.page + 1) * 25]
        count = f"{len(shown)} of {count_text(self.all_count, 'notification')} match `{self.search}`" if self.search \
            else count_text(len(shown), "notification")
        some_active = any(one.enabled for one in shown if str(one.id) in self.picked)
        actions = [ui_v2.button("Edit", self._edit, emoji=theme.editListIcon, style=discord.ButtonStyle.primary,
                                disabled=len(self.picked) != 1),
                   ui_v2.button("Pause" if some_active else "Turn On", self._pause if some_active else self._turn_on,
                                emoji=theme.muteIcon if some_active else theme.bellIcon,
                                style=discord.ButtonStyle.primary),
                   ui_v2.button(f"Delete ({len(self.picked)})", self._delete, emoji=theme.trashIcon,
                                style=discord.ButtonStyle.danger)]
        self.show(
            ui_v2.header(theme.listIcon, "Manage Notifications"),
            ui_v2.text(count if self.all_count else "No notifications yet. Create some with the Setup Wizard."),
            *([ui_v2.text(notice)] if notice else []),
            *([ui_v2.separator(), ui_v2.listing([self._line(one) for one in on_page]), ui_v2.separator()] if on_page
              else []),
            *(ui_v2.paged_select("Pick notifications", self.options, self._pick, self.page, self._turn, multi=True)
              if on_page else []),
            *([ui_v2.row(*actions)] if self.picked else []),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Search", self._search, emoji=theme.searchIcon, disabled=not self.all_count),
                      *([ui_v2.button("Show All", self._show_all, emoji=theme.retryIcon)] if self.search else [])))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        self.picked = ui_v2.repick(self.options, self.page, interaction.data["values"], self.picked)
        await self.refresh(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _search(self, interaction: discord.Interaction):
        async def save(interaction, words):
            before, self.search, self.page = self.search, words.strip().replace("`", ""), 0
            if not self._shown():
                self.search = before
                raise ValueError("No notification contains that.")
            await self.refresh(interaction)
        await interaction.response.send_modal(FieldForm("Search Notifications", save, words=field(
            "Search for", self.search, hint="Bear Trap", description="An event, a channel or a word from the message")))

    async def _show_all(self, interaction: discord.Interaction):
        self.search = ""
        await self.refresh(interaction)

    async def _edit(self, interaction: discord.Interaction):
        found = load_notifications(self.menu.guild_id, int(self.picked[0]))
        if not found:
            await self.refresh(interaction, f"{theme.warnIcon} That notification was deleted in the meantime.")
            return
        await NotificationPage(self.menu.system, found[0], self.original_user_id, self.refresh).display(interaction)

    async def _set_active(self, interaction: discord.Interaction, active: bool):
        await interaction.response.defer()
        system, channels = self.menu.system, set()
        for one in load_notifications(self.menu.guild_id):
            if str(one.id) in self.picked and await system.toggle_notification(one.id, active, skip_board_update=True):
                channels.add(one.channel_id)
        boards = system.bot.get_cog("NotificationSchedule")
        if boards:
            await boards.update_boards_for_notification_channels(self.menu.guild_id, sorted(channels))
        done = "Turned on" if active else "Paused"
        await self.refresh(interaction, f"{theme.verifiedIcon} {done} {count_text(len(self.picked), 'notification')}.")

    async def _pause(self, interaction: discord.Interaction):
        await self._set_active(interaction, False)

    async def _turn_on(self, interaction: discord.Interaction):
        await self._set_active(interaction, True)

    async def _delete(self, interaction: discord.Interaction):
        picked = [one for one in load_notifications(self.menu.guild_id) if str(one.id) in self.picked]
        amount = count_text(len(picked), "Notification")
        await ui_v2.ConfirmPage(
            f"Delete {amount}?", "\n".join(["This can't be undone.", *map(self._line, picked[:25]),
                                            *([f"-# …and {len(picked) - 25} more"] if len(picked) > 25 else [])]),
            "Delete", self._confirmed, self.refresh, user_id=self.original_user_id).display(interaction)

    async def _confirmed(self, interaction: discord.Interaction):
        await interaction.response.defer()  # updating schedule boards can take a while
        deleted = await self.menu.system.delete_notifications(self.menu.guild_id, list(map(int, self.picked)))
        if deleted is None:
            await self.refresh(interaction, f"{theme.deniedIcon} Nothing was deleted. The error was written to the bot log.")
            return
        self.picked = []
        if self.search and not self._shown():
            self.search = ""
        await self.refresh(interaction, f"{theme.verifiedIcon} Deleted {count_text(deleted, 'notification')}.")

    async def _back(self, interaction: discord.Interaction):
        await self.menu._back_here(interaction)


class PausedNotificationsNotice(ui_v2.MenuLayout):
    """The DM about notifications the bot paused. Its buttons keep working after a restart."""

    def __init__(self, system, paused_at: str, guild_id: int, content: str = ""):
        super().__init__(timeout=None)
        self.system = system
        self.batch = (paused_at, guild_id)
        turn_on = ui_v2.button("Turn On Again", self._turn_on, emoji=theme.verifiedIcon,
                               style=discord.ButtonStyle.success)
        delete = ui_v2.button("Delete Them", self._delete, emoji=theme.trashIcon, style=discord.ButtonStyle.danger)
        turn_on.custom_id = f"notif_q|re|{paused_at}|{guild_id}"  # | because the time contains :
        delete.custom_id = f"notif_q|del|{paused_at}|{guild_id}"
        self.show(ui_v2.header(theme.warnIcon, "Notifications Paused"), ui_v2.text(content or "…"), ui_v2.separator(),
                  ui_v2.row(turn_on, delete), color=theme.emColor2)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if PermissionManager.is_admin(interaction.user.id)[0]:
            return True
        await ui_v2.tell(interaction, f"{theme.deniedIcon} Only bot admins can do this.")
        return False

    async def _finish(self, interaction: discord.Interaction, sql: str, done: str):
        try:
            self.system.cursor.execute(f"{sql} WHERE auto_disabled_at = ? AND guild_id = ? AND is_enabled = 0", self.batch)
            changed = self.system.cursor.rowcount
            self.system.conn.commit()
        except sqlite3.Error as e:
            logger.error(f"Paused notifications: {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} That didn't work. The error was written to the bot log.")
            return
        await ui_v2.notice(f"{theme.verifiedIcon} {done} {count_text(changed, 'notification')}." if changed
                           else f"{theme.infoIcon} This was already taken care of.").display(interaction)

    async def _turn_on(self, interaction: discord.Interaction):
        await self._finish(interaction, "UPDATE bear_notifications SET is_enabled = 1, auto_disabled_at = NULL",
                           "Turned on")

    async def _delete(self, interaction: discord.Interaction):
        await self._finish(interaction, "DELETE FROM bear_notifications", "Deleted")
