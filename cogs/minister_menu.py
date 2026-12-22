"""
Minister scheduling menu: booking slots for members, the channels, and the settings.
"""
import asyncio
import json
import discord
from discord.ext import commands
from discord.utils import escape_markdown
import sqlite3
import logging
from datetime import datetime, timezone
from .alliance_menu import opens
from .notification_fields import FieldForm, field, titled
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme
from .alliance_api_sync import syncs_names
from .alliance_member_edit import apply_member_edit
from .minister_post import DAY_ICONS, time_rows
from .minister_schedule import DAY_CHANNEL_TYPES, LOG_CHANNEL, LOG_CHANNEL_TYPES, clear_page, day_slots
from . import minister_reminders, ui_v2
from .minister_signup import (
    DAYS, EVENT_NAME, LIST_CODE_ALLIANCE, LIST_CODE_NAME, LIST_SHOW_ALLIANCE, SIGNUP_MODE_LABELS,
    SLOT_MODE_NAMES, book_slot, booking_label, day_list_text, free_slot, get_reference, get_setting,
    list_style, member_alliance, player_name, set_draft_time, set_reference, set_setting, upsert_player,
)
from .minister_timestamps import CHOICES, OFF_VALUE, choice_name, read_style, save_style, slot_clock

logger = logging.getLogger('bot')
UNKNOWN_ID_LIMIT = 10
CLOSE_TIME_MAX_HOURS = 72
ADMINS_ONLY = "Only bot admins can manage minister appointments."
SETTINGS_DENIED = "Only Global Admins can change these minister settings."
MODE_DESCRIPTIONS = {
    "off": "Leaders book every slot. The day posts have no sign-up button.",
    "fcfs": "Players pick a free time and it is theirs.",
    "apply": "Players apply with the times they are online. Leaders hand out the slots.",
}
SLOT_MODE_TIMES = {0: "00:00, 00:30, 01:00 and so on", 1: "00:00, 00:15, 00:45 and so on. The first and last slot are 15 minutes"}
PANEL_REMOVED = f"{theme.verifiedIcon} The leaders' panel is removed. Pick a channel again to post it."
PANEL_NOT_POSTED = f"{theme.warnIcon} The bot can't post in <#{{channel}}>. Give it Send Messages there."


async def update_names_guide() -> str:
    try:
        auto = await asyncio.to_thread(syncs_names)
    except Exception as e:
        logger.warning(f"Minister menu: could not read the Player Sync settings: {e}")
        auto = False
    if auto:
        return "Set booked ministers' names by hand. Player Sync fills them in on each sync"
    return "Manually set booked ministers' names"


def day_icon(day: str) -> str:
    return getattr(theme, DAY_ICONS[day])


def channel_select(channel: discord.abc.GuildChannel | None, placeholder: str, on_pick, *, types=DAY_CHANNEL_TYPES,
                   can_clear: bool = True) -> discord.ui.ActionRow:
    """Calls `on_pick(interaction, channel_id)`, with None when the choice was cleared."""
    picker = discord.ui.ChannelSelect(placeholder=placeholder, channel_types=types, min_values=0 if can_clear else 1,
                                      default_values=[channel] if channel else [])

    async def picked(interaction: discord.Interaction):
        values = interaction.data["values"]
        await on_pick(interaction, int(values[0]) if values else None)
    picker.callback = picked
    return ui_v2.row(picker)


class MinisterPage(ui_v2.MenuLayout):
    """A Minister Scheduling screen for bot admins, checked on every click."""

    def __init__(self, cog, guild_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.guild_id = cog, guild_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if PermissionManager.is_admin(interaction.user.id)[0]:
            return True
        await ui_v2.tell(interaction, f"{theme.deniedIcon} {ADMINS_ONLY}")
        return False


class GlobalMinisterPage(ui_v2.GlobalAdminLayout):
    """A Minister Scheduling screen for Global Admins."""
    denial_text = SETTINGS_DENIED

    def __init__(self, cog, guild_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.guild_id = cog, guild_id


class MinisterHub(MinisterPage):
    def __init__(self, cog, guild: discord.Guild, is_global: bool):
        super().__init__(cog, guild.id)
        self.channels = {context: cog.channel(guild, context) for context in cog.contexts()}
        found = [channel for channel in self.channels.values() if channel]
        all_set = len(found) == len(self.channels)
        archive = [ui_v2.open_row(theme.archiveIcon, "Event Archive", f"Schedules of past {EVENT_NAME} weeks",
                                  opens(cog.bot, "MinisterArchive", "show_archive_menu"))] if is_global else []
        self.show(
            ui_v2.header(theme.ministerIcon, "Minister Scheduling"),
            ui_v2.text("Give players their minister slots for each day."),
            ui_v2.separator(),
            *(ui_v2.open_row(day_icon(day), day, self.day_facts(day), self.opens_day(day)) for day in DAYS),
            ui_v2.separator(),
            ui_v2.open_row(theme.shieldIcon, "Leaders' Panel", "Applications, sign-ups and starting a new cycle",
                           self.leaders_clicked),
            ui_v2.open_row(theme.announceIcon, "Channel Setup", "All channels are set" if all_set else
                           f"{theme.warnIcon} {len(found)} of {len(self.channels)} channels are set", self.channels_clicked),
            *archive,
            ui_v2.open_row(theme.settingsIcon, "Settings", "Sign-ups, reminders, names and how the lists look"
                           if is_global else "Fix the names of booked players", cog.show_settings_menu),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Main Menu", opens(cog.bot, "MainMenu", "show_main_menu"), emoji=theme.homeIcon)))

    def day_facts(self, day: str) -> str:
        booked = f"{self.cog.booked_count(self.guild_id, day)} of {len(day_slots(self.cog.svs_conn, self.guild_id))} booked"
        channel = self.channels[f"{day} channel"]
        return f"{booked} · {channel.mention if channel else 'no channel yet'}"

    def opens_day(self, day: str):
        async def clicked(interaction: discord.Interaction):
            missing = [name for name, context in ((f"channel for {day}", f"{day} channel"), ("log channel", LOG_CHANNEL))
                       if self.cog.channel(interaction.guild, context) is None]
            if missing:
                await self.cog.show_channel_setup_menu(interaction, f"Pick a {' and a '.join(missing)} first.")
            else:
                await self.cog.show_day(interaction, day)
        return clicked

    async def leaders_clicked(self, interaction: discord.Interaction):
        leaders = self.cog.bot.get_cog("MinisterLeaders")
        if await leaders.check_leader(interaction):
            await leaders.show_days(interaction, self.cog.show_minister_channel_menu)

    async def channels_clicked(self, interaction: discord.Interaction):
        await self.cog.show_channel_setup_menu(interaction)


class ChannelSetup(MinisterPage):
    """Where each day is posted, and where changes are logged. Only Global Admins can clear a channel."""

    def __init__(self, cog, guild: discord.Guild, can_clear: bool, notice: str = ""):
        super().__init__(cog, guild.id)
        hint = " Clear a choice to remove its post. Bookings stay." if can_clear else ""
        blocks = []
        for context, icon, name in cog.contexts_shown():
            types = LOG_CHANNEL_TYPES if context == LOG_CHANNEL else DAY_CHANNEL_TYPES
            blocks += titled(icon, name, channel_select(cog.channel(guild, context), "Pick a channel",
                                                        self.saves(context), types=types, can_clear=can_clear))
        self.show(
            ui_v2.header(theme.announceIcon, "Channel Setup"),
            ui_v2.text(notice or f"Each day has its own post with all slots.{hint}"),
            ui_v2.separator(),
            *blocks,
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", cog.show_minister_channel_menu, emoji=theme.backIcon)))

    def saves(self, context: str):
        async def picked(interaction: discord.Interaction, channel_id: int | None):
            channel = interaction.guild.get_channel_or_thread(channel_id) if channel_id else None
            if channel_id and (channel is None or not channel.permissions_for(interaction.guild.me).send_messages):
                await self.cog.show_channel_setup_menu(
                    interaction, f"{theme.deniedIcon} I'm not allowed to send messages in <#{channel_id}>.")
                return
            await interaction.response.defer()
            await self.cog.bot.get_cog("MinisterSchedule").save_channel(interaction.guild, context, channel_id)
            await self.cog.show_channel_setup_menu(interaction, f"{theme.verifiedIcon} Saved.")
        return picked


class MinisterDay(MinisterPage):
    """The bookings of one day. Pick a member to book, move or remove their slot."""

    def __init__(self, cog, guild_id: int, user_id: int, day: str, notice: str = "", *, search: str = "", page: int = 0,
                 picked: int | None = None, time: str | None = None):
        super().__init__(cog, guild_id)
        self.original_user_id = user_id
        self.day, self.search, self.page, self.picked, self.time = day, search, page, picked, time
        bookings = cog.bookings(guild_id, day)
        times = {fid: slot for slot, fid, _, _ in bookings}
        self.current = times.get(picked)
        members = [(fid, name or "Unknown") for fid, name, _ in PermissionManager.get_admin_users(user_id, guild_id)
                   if search.lower() in f"{fid} {name}".lower()]
        options = [discord.SelectOption(
            label=name[:100], value=str(fid), default=fid == picked,
            emoji=(theme.calendarIcon or None) if fid in times else None,
            description=f"ID {fid}" + (f" · booked at {times[fid]}" if fid in times else "")) for fid, name in members]
        slots = day_slots(cog.svs_conn, guild_id)
        found = f"\nMembers matching **{search}**: {len(members)}" if search else ""
        self.show(
            ui_v2.header(day_icon(day), day),
            ui_v2.text((notice or f"{len(bookings)} of {len(slots)} slots booked. Times are in UTC.") + found),
            ui_v2.listing([cog.booking_line(*booking) for booking in bookings] or ["Nobody is booked yet."]),
            ui_v2.separator(),
            *ui_v2.paged_select("Pick a member", options, self.member_picked, page, self.show_page,
                                empty="No members found"),
            *self.time_blocks([slot for slot in slots if slot not in times.values() or slot == self.current]),
            ui_v2.row(*self.buttons()))

    def time_blocks(self, free: list[str]) -> list[discord.ui.ActionRow]:
        return time_rows(free, self.time or self.current, self.time_picked) if self.picked else []

    def buttons(self) -> list[discord.ui.Button]:
        buttons = [ui_v2.button("Back", self.cog.show_minister_channel_menu, emoji=theme.backIcon)]
        if self.picked is None:
            buttons.append(ui_v2.button("Search", self.search_clicked, emoji=theme.searchIcon,
                                        style=discord.ButtonStyle.primary))
            if self.search:
                buttons.append(ui_v2.button("Clear Search", self.clear_search_clicked, emoji=theme.deniedIcon))
            return buttons
        ready = self.time is not None and self.time != self.current
        label = ("Move" if self.current else "Book") + (f" to {self.time}" if ready and self.current else
                                                       f" {self.time}" if ready else "")
        buttons.append(ui_v2.button(label, self.book_clicked, emoji=theme.verifiedIcon,
                                    style=discord.ButtonStyle.success, disabled=not ready))
        if self.current:
            buttons.append(ui_v2.button("Remove Booking", self.remove_clicked, emoji=theme.trashIcon,
                                        style=discord.ButtonStyle.danger))
        return buttons

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await ui_v2.MenuLayout.interaction_check(self, interaction)

    async def reopen(self, interaction: discord.Interaction, notice: str = "", **changes):
        options = {"search": self.search, "page": self.page, "picked": self.picked, "time": self.time, **changes}
        await MinisterDay(self.cog, self.guild_id, interaction.user.id, self.day, notice, **options).display(interaction)

    async def show_page(self, interaction: discord.Interaction, page: int):
        await self.reopen(interaction, page=page, picked=None, time=None)

    async def member_picked(self, interaction: discord.Interaction):
        await self.reopen(interaction, picked=int(interaction.data["values"][0]), time=None)

    async def time_picked(self, interaction: discord.Interaction, time: str):
        await self.reopen(interaction, time=time)

    async def search_clicked(self, interaction: discord.Interaction):
        async def save(interaction, text):
            await self.reopen(interaction, search=text.strip(), page=0)
        await interaction.response.send_modal(FieldForm("Search Members", save, text=field(
            "Name or ID", self.search, hint="Part of it is enough", required=False)))

    async def clear_search_clicked(self, interaction: discord.Interaction):
        await self.reopen(interaction, search="", page=0)

    async def book_clicked(self, interaction: discord.Interaction):
        await interaction.response.defer()
        notice = await self.cog.book(interaction.user, self.guild_id, self.day, self.picked, self.time)
        await self.reopen(interaction, notice, picked=None, time=None)

    async def remove_clicked(self, interaction: discord.Interaction):
        await interaction.response.defer()
        notice = await self.cog.remove_booking(interaction.user, self.guild_id, self.day, self.picked, self.current)
        await self.reopen(interaction, notice, picked=None, time=None)


class MinisterSettings(MinisterPage):
    """Shows only what the person who opened it may use."""

    def __init__(self, cog, guild_id: int, is_global: bool, names_guide: str, notice: str = ""):
        super().__init__(cog, guild_id)
        days = [discord.SelectOption(label=day, value=day, emoji=day_icon(day) or None,
                                     description=f"{cog.booked_count(guild_id, day)} booked") for day in DAYS]
        blocks = []
        if is_global:
            leads = minister_reminders.list_leads(cog.svs_conn, guild_id)
            mode, slot_mode = get_setting(cog.svs_conn, guild_id, "mode", "off"), cog.slot_mode(guild_id)
            blocks += [
                ui_v2.open_row(theme.calendarIcon, "Sign-ups", SIGNUP_MODE_LABELS[mode], self.opens(SignupSettings)),
                ui_v2.open_row(theme.bellIcon, minister_reminders.BUTTON_LABEL,
                               f"{count_text(len(leads), 'message')} before each slot" if leads else "Off",
                               self.reminders_clicked),
                ui_v2.open_row(theme.listIcon, "List Display", "How booked slots look on the day posts",
                               self.opens(ListSettings)),
                ui_v2.open_row(theme.timeIcon, "Time Slot Mode", SLOT_MODE_NAMES[slot_mode], self.opens(SlotModePage)),
                ui_v2.separator()]
        blocks += titled(theme.editListIcon, "Update Names", ui_v2.select("Pick a day to edit its names", days,
                                                                          self.names_day_picked))
        blocks.append(ui_v2.note(names_guide))
        if is_global:
            blocks += titled(theme.trashIcon, "Clear a Day", ui_v2.select("Pick a day to remove all its bookings", days,
                                                                          self.clear_day_picked))
        self.show(ui_v2.header(theme.settingsIcon, "Minister Settings"), *([ui_v2.text(notice)] if notice else []),
                  ui_v2.separator(), *blocks, ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Back", cog.show_minister_channel_menu, emoji=theme.backIcon)))

    def opens(self, page):
        async def clicked(interaction: discord.Interaction):
            layout = page(self.cog, self.guild_id)
            if await layout.interaction_check(interaction):
                await layout.display(interaction)
        return clicked

    async def reminders_clicked(self, interaction: discord.Interaction):
        await minister_reminders.open_leads(self.cog, interaction)

    async def names_day_picked(self, interaction: discord.Interaction):
        day = interaction.data["values"][0]
        lines = [f"{fid}, {self.cog.name_of(fid) or ''}" for _, fid, _, _ in self.cog.bookings(self.guild_id, day)]
        if not lines:
            await self.cog.show_settings_menu(interaction, f"{theme.warnIcon} Nobody is booked on {day}.")
            return

        async def save(interaction, text):
            await self.cog.show_settings_menu(interaction, self.cog.save_names(self.guild_id, day, text))
        await interaction.response.send_modal(FieldForm("Update Names", save, lines=field(
            "Per line: id, name", "\n".join(lines), hint="12345678, PlayerName", long=True, limit=4000)))

    async def clear_day_picked(self, interaction: discord.Interaction):
        if not PermissionManager.is_admin(interaction.user.id)[1]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {SETTINGS_DENIED}")
            return
        if self.cog.channel(interaction.guild, LOG_CHANNEL) is None:
            await self.cog.show_channel_setup_menu(interaction, "Pick a log channel first. It keeps a copy of the schedule.")
            return
        day = interaction.data["values"][0]

        async def clear(interaction):
            await interaction.response.defer()
            cleared = await self.cog.bot.get_cog("MinisterSchedule").clear_day(self.guild_id, day, interaction.user)
            await self.cog.show_settings_menu(
                interaction, f"{theme.verifiedIcon} Removed {count_text(cleared, 'booking')} from {day}.")
        await clear_page(self.cog.svs_conn, interaction, day, clear, self.cog.show_settings_menu).display(interaction)


class SignupSettings(GlobalMinisterPage):
    """Lets players book their own slots from the day posts."""

    def __init__(self, cog, guild_id: int, notice: str = ""):
        super().__init__(cog, guild_id)

        def saved(key: str, default: str | None = None) -> str | None:
            return get_setting(cog.svs_conn, guild_id, key, default)
        mode, hours = saved("mode", "off"), int(saved("close_offset_hours", "0"))
        guild = cog.bot.get_guild(guild_id)
        channel = guild.get_channel(int(saved("leaders_channel") or 0)) if guild else None
        role = guild.get_role(int(saved("leader_role") or 0)) if guild else None
        role_picker = discord.ui.RoleSelect(placeholder="Pick a role", min_values=0, default_values=[role] if role else [])
        role_picker.callback = self.role_picked
        self.show(
            ui_v2.header(theme.calendarIcon, "Sign-ups"),
            ui_v2.text(notice or "Let players book their own minister slots from the day posts."),
            ui_v2.separator(),
            *titled(theme.calendarIcon, "Mode", ui_v2.select("Pick a mode", [
                discord.SelectOption(label=label, value=value, description=MODE_DESCRIPTIONS[value][:100],
                                     default=value == mode) for value, label in SIGNUP_MODE_LABELS.items()],
                self.mode_picked)),
            *titled(theme.announceIcon, "Channel for the leaders' panel",
                    channel_select(channel, "Pick a channel", self.channel_picked)),
            *titled(theme.shieldIcon, "Role that can use the leaders' panel, besides bot admins", ui_v2.row(role_picker)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.userIcon, "Open Registration",
                              "Any player ID can sign up, not only IDs in the member list",
                              ui_v2.toggle_button(saved("open_registration") == "1", self.registration_clicked)),
            ui_v2.setting_row(theme.archiveIcon, "Auto-Cycle",
                              f"Archive and clear the schedule the Sunday after each {EVENT_NAME}, at 00:00 UTC",
                              ui_v2.toggle_button(saved("archive_mode") == "automatic", self.cycle_clicked)),
            ui_v2.setting_row(theme.timeIcon, "Close Time", "When sign-ups for a day close", ui_v2.button(
                f"{count_text(hours, 'hour')} before" if hours else "Day start", self.close_time_clicked,
                style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", cog.show_settings_menu, emoji=theme.backIcon)))

    async def save(self, interaction: discord.Interaction, key: str, value: str | None, notice: str = ""):
        set_setting(self.cog.svs_conn, self.guild_id, key, value)
        await self.reopen(interaction, notice)

    async def reopen(self, interaction: discord.Interaction, notice: str = ""):
        await SignupSettings(self.cog, self.guild_id, notice).display(interaction)

    async def mode_picked(self, interaction: discord.Interaction):
        mode = interaction.data["values"][0]
        if mode == get_setting(self.cog.svs_conn, self.guild_id, "mode", "off"):
            await self.reopen(interaction)
            return

        async def switch(interaction):
            await self.save(interaction, "mode", mode)
            await self.cog.refresh_days(self.guild_id)

        async def back(interaction):
            await self.reopen(interaction)
        await ui_v2.ConfirmPage(f"Switch to {SIGNUP_MODE_LABELS[mode]}?",
                                f"{MODE_DESCRIPTIONS[mode]}\n\nAll bookings and applications are kept.", "Switch",
                                switch, back, user_id=interaction.user.id, icon=theme.verifiedIcon).display(interaction)

    async def channel_picked(self, interaction: discord.Interaction, channel_id: int | None):
        await interaction.response.defer()
        leaders = self.cog.bot.get_cog("MinisterLeaders")
        if channel_id is None:
            await leaders.remove_panel_setup(self.guild_id)
            await self.reopen(interaction, PANEL_REMOVED)
            return
        set_setting(self.cog.svs_conn, self.guild_id, "leaders_channel", str(channel_id))
        posted = await leaders.refresh_panel(self.guild_id)
        await self.reopen(interaction, "" if posted else PANEL_NOT_POSTED.format(channel=channel_id))

    async def role_picked(self, interaction: discord.Interaction):
        values = interaction.data["values"]
        await self.save(interaction, "leader_role", str(values[0]) if values else None)

    async def registration_clicked(self, interaction: discord.Interaction):
        is_on = get_setting(self.cog.svs_conn, self.guild_id, "open_registration") == "1"
        await self.save(interaction, "open_registration", "0" if is_on else "1")

    async def cycle_clicked(self, interaction: discord.Interaction):
        is_on = get_setting(self.cog.svs_conn, self.guild_id, "archive_mode") == "automatic"
        await self.save(interaction, "archive_mode", "manual" if is_on else "automatic")

    async def close_time_clicked(self, interaction: discord.Interaction):
        async def save(interaction, text):
            text = text.strip()
            if not (text.isascii() and text.isdigit() and int(text) <= CLOSE_TIME_MAX_HOURS):
                raise ValueError(f"Please enter a whole number of hours from 0 to {CLOSE_TIME_MAX_HOURS}.")
            if await self.interaction_check(interaction):
                await self.save(interaction, "close_offset_hours", str(int(text)))
                await self.cog.refresh_days(self.guild_id)
        await interaction.response.send_modal(FieldForm("Close Time", save, hours=field(
            "Hours before the day starts", get_setting(self.cog.svs_conn, self.guild_id, "close_offset_hours", "0"),
            hint=f"0 to {CLOSE_TIME_MAX_HOURS}", limit=3)))


class ListSettings(GlobalMinisterPage):
    """How booked slots look on the day posts and in /minister_list."""

    def __init__(self, cog, guild_id: int):
        super().__init__(cog, guild_id)
        style, letter = list_style(cog.svs_conn, guild_id), read_style(cog.svs_conn, guild_id)
        clock = slot_clock("12:00", letter, datetime.now(timezone.utc).date())
        self.show(
            ui_v2.header(theme.listIcon, "List Display"),
            ui_v2.text("How booked slots look on the day posts and in /minister_list."),
            ui_v2.text(f"**Preview**\n{clock} {day_list_text('ABC', 'Player', style)}"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.allianceIcon, "Alliance", "Show the alliance before the name",
                              ui_v2.toggle_button(style.show_alliance, self.flips(LIST_SHOW_ALLIANCE, style.show_alliance))),
            ui_v2.setting_row(theme.allianceIcon, "Alliance in a Grey Box", "Easier to tell apart from the name",
                              ui_v2.toggle_button(style.code_alliance, self.flips(LIST_CODE_ALLIANCE, style.code_alliance))),
            ui_v2.setting_row(theme.userIcon, "Name in a Grey Box", "Easier to copy",
                              ui_v2.toggle_button(style.code_name, self.flips(LIST_CODE_NAME, style.code_name))),
            *titled(theme.timeIcon, "Each reader's local time, on days that have a date", ui_v2.select(
                "Pick a style", [discord.SelectOption(label=label, value=value, description=description,
                                                      default=label == choice_name(letter))
                                 for label, value, description in CHOICES], self.time_picked)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", cog.show_settings_menu, emoji=theme.backIcon)))

    def flips(self, key: str, is_on: bool):
        async def clicked(interaction: discord.Interaction):
            set_setting(self.cog.svs_conn, self.guild_id, key, "0" if is_on else "1")
            await self.changed(interaction)
        return clicked

    async def time_picked(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        if value == (read_style(self.cog.svs_conn, self.guild_id) or OFF_VALUE):
            await interaction.response.defer()
            return
        save_style(self.cog.svs_conn, self.guild_id, value)
        await self.changed(interaction)

    async def changed(self, interaction: discord.Interaction):
        await ListSettings(self.cog, self.guild_id).display(interaction)
        await self.cog.refresh_days(self.guild_id)


class SlotModePage(GlobalMinisterPage):
    """When the slots of a day start."""

    def __init__(self, cog, guild_id: int, notice: str = ""):
        super().__init__(cog, guild_id)
        current = cog.slot_mode(guild_id)
        self.show(
            ui_v2.header(theme.timeIcon, "Time Slot Mode"),
            ui_v2.text(notice or "When the 48 slots of a day start. Existing bookings move to the new times."),
            ui_v2.separator(),
            ui_v2.text("\n".join(f"**{name}:** {SLOT_MODE_TIMES[mode]}" for mode, name in SLOT_MODE_NAMES.items())),
            ui_v2.select("Pick a mode", [discord.SelectOption(label=name, value=str(mode), default=mode == current)
                                         for mode, name in SLOT_MODE_NAMES.items()], self.mode_picked),
            ui_v2.row(ui_v2.button("Back", cog.show_settings_menu, emoji=theme.backIcon)))

    async def mode_picked(self, interaction: discord.Interaction):
        await interaction.response.defer()
        notice = await self.cog.switch_slot_mode(self.guild_id, interaction.user, int(interaction.data["values"][0]))
        await SlotModePage(self.cog, self.guild_id, notice).display(interaction)


class MinisterMenu(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.users_conn = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.alliance_conn = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.svs_conn = sqlite3.connect("db/svs.sqlite", timeout=30.0, check_same_thread=False)

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        for conn in (self.users_conn, self.alliance_conn, self.svs_conn):
            conn.close()

    # --- What is saved ---

    def contexts_shown(self) -> list[tuple[str, str, str]]:
        """Every channel that can be set: how it is saved, its icon and its name."""
        return [*((f"{day} channel", day_icon(day), day) for day in DAYS), (LOG_CHANNEL, theme.documentIcon, "Log of all changes")]

    def contexts(self) -> list[str]:
        return [context for context, _, _ in self.contexts_shown()]

    def channel(self, guild: discord.Guild, context: str):
        channel_id = get_reference(self.svs_conn, guild.id, context)
        return guild.get_channel_or_thread(channel_id) if channel_id else None

    def slot_mode(self, guild_id: int) -> int:
        return int(get_reference(self.svs_conn, guild_id, "slot_mode") or 0)

    def bookings(self, guild_id: int, day: str) -> list[tuple]:
        """Time, player ID, alliance and tag of every booking."""
        return self.svs_conn.execute(
            """SELECT time, fid, alliance, alliance_tag FROM appointments
               WHERE guild_id = ? AND appointment_type = ? ORDER BY time""", (guild_id, day)).fetchall()

    def booked_count(self, guild_id: int, day: str) -> int:
        return len(self.bookings(guild_id, day))

    def name_of(self, fid: int) -> str | None:
        return player_name(self.svs_conn, self.users_conn, fid)

    def booking_line(self, time: str, fid: int, alliance_id: int, tag: str | None) -> str:
        label = booking_label(self.svs_conn, self.alliance_conn, fid, alliance_id, tag)
        name = escape_markdown(self.name_of(fid) or "Unknown")
        return " ".join(part for part in (f"`{time}`", label, name, f"({fid})") if part)

    async def refresh_days(self, guild_id: int, days=DAYS):
        await self.bot.get_cog("MinisterPost").refresh_days(guild_id, days)

    # --- Screens ---

    async def show_minister_channel_menu(self, interaction: discord.Interaction):
        if interaction.guild is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} This command must be used in a server, not in DMs.")
            return
        self.bot.get_cog("MinisterSchedule").scope_onto(interaction.guild.id)
        is_global = PermissionManager.is_admin(interaction.user.id)[1]
        await MinisterHub(self, interaction.guild, is_global).display(interaction)

    async def show_channel_setup_menu(self, interaction: discord.Interaction, notice: str = ""):
        can_clear = PermissionManager.is_admin(interaction.user.id)[1]
        await ChannelSetup(self, interaction.guild, can_clear, notice).display(interaction)

    async def show_day(self, interaction: discord.Interaction, day: str):
        await MinisterDay(self, interaction.guild.id, interaction.user.id, day).display(interaction)

    async def show_settings_menu(self, interaction: discord.Interaction, notice: str = ""):
        is_global = PermissionManager.is_admin(interaction.user.id)[1]
        await MinisterSettings(self, interaction.guild.id, is_global, await update_names_guide(), notice).display(interaction)

    # --- Changes ---

    async def book(self, user, guild_id: int, day: str, fid: int, time: str) -> str:
        """Books or moves a member. Returns what happened."""
        name = self.name_of(fid) or "Unknown"
        booking = self.svs_conn.execute(
            "SELECT time, alliance_tag, source FROM appointments WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
            (guild_id, fid, day)).fetchone()
        old_time, tag, source = booking or (None, None, None)
        alliance_id = member_alliance(self.users_conn, fid)
        if not book_slot(self.svs_conn, guild_id, fid, day, time, tag, alliance_id, source):
            return f"{theme.warnIcon} {time} was just taken by someone else, so nothing was changed."
        await self.bot.get_cog("MinisterPost").record_change(guild_id, user, day, fid, alliance_id, old_time, time,
                                                             alliance_tag=tag)
        return f"{theme.verifiedIcon} " + (f"Moved {name} from {old_time} to {time}." if old_time else
                                           f"Booked {name} at {time}.")

    async def remove_booking(self, user, guild_id: int, day: str, fid: int, time: str) -> str:
        name = self.name_of(fid) or "Unknown"
        booking = self.svs_conn.execute(
            "SELECT alliance_tag FROM appointments WHERE guild_id = ? AND fid = ? AND appointment_type = ? AND time = ?",
            (guild_id, fid, day, time)).fetchone()
        if booking is None:
            return (f"{theme.warnIcon} {name} is no longer at {time}. Someone changed it in the meantime, "
                    "so nothing was removed.")
        free_slot(self.svs_conn, guild_id, fid, day)
        await self.bot.get_cog("MinisterPost").record_change(
            guild_id, user, day, fid, member_alliance(self.users_conn, fid), time, None, alliance_tag=booking[0])
        return f"{theme.verifiedIcon} Removed {name} from {time}."

    def is_member(self, fid: int) -> bool:
        return self.users_conn.execute("SELECT 1 FROM users WHERE fid = ?", (fid,)).fetchone() is not None

    def is_signed_up(self, guild_id: int, fid: int) -> bool:
        return self.svs_conn.execute(
            """SELECT 1 FROM appointments WHERE guild_id = ? AND fid = ?
               UNION SELECT 1 FROM minister_applications WHERE guild_id = ? AND fid = ?
               UNION SELECT 1 FROM minister_players WHERE fid = ?""",
            (guild_id, fid, guild_id, fid, fid)).fetchone() is not None

    def save_name(self, fid: int, name: str) -> bool:
        if self.is_member(fid):
            return bool(apply_member_edit(fid, nickname=name))
        upsert_player(self.svs_conn, fid, nickname=name)
        return True

    def save_names(self, guild_id: int, day: str, text: str) -> str:
        """Saves one `id, name` per line. Returns what happened."""
        updated, skipped, unknown = 0, 0, []
        for line in filter(None, map(str.strip, text.splitlines())):
            fid, _, name = (part.strip() for part in line.partition(","))
            if not (fid.isascii() and fid.isdigit()) or not name:
                skipped += 1
            elif not self.is_member(int(fid)) and not self.is_signed_up(guild_id, int(fid)):
                unknown.append(fid)
            elif self.save_name(int(fid), name):
                updated += 1
        result = f"{theme.verifiedIcon} Updated {count_text(updated, 'name')} for {day}."
        if skipped:
            result += f" Skipped {count_text(skipped, 'line')} without an ID and a name."
        if unknown:
            shown = ", ".join(unknown[:UNKNOWN_ID_LIMIT]) + (" and more" if len(unknown) > UNKNOWN_ID_LIMIT else "")
            result += f"\n{theme.warnIcon} These IDs aren't booked or signed up, so their names weren't saved: {shown}"
        return result

    async def switch_slot_mode(self, guild_id: int, user, new_mode: int) -> str:
        """Moves every booking and draft slot to the times of the other mode. Returns what happened."""
        old_mode = self.slot_mode(guild_id)
        if new_mode == old_mode:
            return ""
        migrations = [(fid, day, time, self.convert_time_slot(time, old_mode, new_mode), alliance)
                      for fid, day, time, alliance in self.svs_conn.execute(
                          "SELECT fid, appointment_type, time, alliance FROM appointments WHERE guild_id = ?",
                          (guild_id,)).fetchall()]
        draft_moves = [(fid, day, time, self.convert_time_slot(time, old_mode, new_mode), None)
                       for fid, day, time in self.svs_conn.execute(
                           """SELECT fid, appointment_type, draft_time FROM minister_applications
                              WHERE guild_id = ? AND draft_time IS NOT NULL AND draft_time != ''""", (guild_id,)).fetchall()]
        flag_moves = [(self.convert_time_slot(time, old_mode, new_mode), guild_id, fid, day)
                      for fid, day, time in self.svs_conn.execute(
                          """SELECT fid, appointment_type, flagged_time FROM minister_applications
                             WHERE guild_id = ? AND flagged_time IS NOT NULL""", (guild_id,)).fetchall()]
        collisions = self.find_slot_collisions(migrations + draft_moves)
        if collisions:
            return (f"{theme.deniedIcon} The mode stays as it is. These bookings would end up in the same new slot:\n"
                    + "\n".join(collisions[:20]) + "\n\nMove or remove one of each pair, then switch modes again.")

        self.svs_conn.executemany(
            "UPDATE appointments SET time = ? WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
            [(new_time, guild_id, fid, day) for fid, day, _, new_time, _ in migrations])
        for fid, day, _, new_time, _ in draft_moves:
            set_draft_time(self.svs_conn, guild_id, fid, day, new_time)
        self.svs_conn.executemany(
            "UPDATE minister_applications SET flagged_time = ? WHERE guild_id = ? AND fid = ? AND appointment_type = ?",
            flag_moves)
        set_reference(self.svs_conn, guild_id, "slot_mode", new_mode)

        if migrations:
            await self.log_slot_migration(guild_id, user, old_mode, new_mode, migrations)
        await self.refresh_days(guild_id)
        moved = f"{count_text(len(migrations), 'booking')} moved." if migrations else "There were no bookings to move."
        return f"{theme.verifiedIcon} Switched to **{SLOT_MODE_NAMES[new_mode]}**. {moved}"

    async def log_slot_migration(self, guild_id: int, user, old_mode: int, new_mode: int, migrations):
        lines = [f"`{old}` to `{new}` on {day}" for _, day, old, new, _ in migrations[:20]]
        if len(migrations) > 20:
            lines.append(f"…and {len(migrations) - 20} more")
        await self.bot.get_cog("MinisterPost").send_log(
            guild_id, f"Time slot mode changed from {SLOT_MODE_NAMES[old_mode]} to {SLOT_MODE_NAMES[new_mode]}",
            f"{count_text(len(migrations), 'booking')} moved:\n" + "\n".join(lines), user, "Changed by", "emColor4")
        await self.bot.get_cog("MinisterSchedule").log_change(
            guild_id, action_type="time_slot_mode_change", user=user,
            additional_data=json.dumps({"old_mode": old_mode, "new_mode": new_mode, "migrations_count": len(migrations)}))

    def find_slot_collisions(self, migrations) -> list[str]:
        sources = {}
        for fid, appointment_type, old_time, new_time, _ in migrations:
            sources.setdefault((appointment_type, new_time), {})[fid] = old_time
        return [
            f"{appointment_type}: {', '.join(f'`{t}`' for t in sorted(set(owners.values())))} to `{new_time}`"
            for (appointment_type, new_time), owners in sources.items()
            if len(owners) > 1
        ]

    def convert_time_slot(self, time_str: str, old_mode: int, new_mode: int) -> str:
        """Convert a time slot from old mode to new mode"""
        hour, minute = map(int, time_str.split(":"))
        total_minutes = hour * 60 + minute

        if old_mode == 0 and new_mode == 1:
            # Standard → Offset
            if total_minutes == 0:
                return "00:00"
            new_minutes = total_minutes - 15
            new_hour = new_minutes // 60
            new_min = new_minutes % 60
            return f"{new_hour:02}:{new_min:02}"
        elif old_mode == 1 and new_mode == 0:
            # Offset → Standard
            # Special case: 23:45 → 23:30 (no 00:00 available as it's first slot)
            if total_minutes == 0:
                return "00:00"
            if time_str == "23:45":
                return "23:30"
            new_minutes = total_minutes + 15
            new_hour = new_minutes // 60
            new_min = new_minutes % 60
            return f"{new_hour:02}:{new_min:02}"

        return time_str

async def setup(bot):
    await bot.add_cog(MinisterMenu(bot))
