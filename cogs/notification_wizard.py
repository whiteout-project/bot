"""
Notification setup wizard: the notifications of all common events for one channel, set up in one go.
Settings page, events page with a page per event, then everything is saved together.
"""
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta

import discord
import pytz
from discord.ext import commands

from . import ui_v2
from .alliance_menu import opens
from .notification_editor import Notification, load_notifications, template_embed
from .notification_event_types import (
    EVENT_CONFIG, calculate_crazy_joe_dates, calculate_next_occurrence, cycle_repeat_minutes, first_future_occurrence,
    get_event_icon, get_instance_defaults, get_instance_display_name, get_reference_override, get_timezone,
    set_reference_override)
from .notification_fields import (
    FieldForm, channel_picker, field, mention_picker, read_clock, read_start, read_zone, repeat_picker,
    send_times_picker, titled, zone_label)
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

BEAR_TRAP, CRAZY_JOE = LOCAL_TIME_EVENTS = ("Bear Trap", "Crazy Joe")  # entered in the wizard's timezone, others in UTC
PHASE_HOURS = {"borders_open": 10, "teleport_window": 11, "battle_start": 12}  # UTC
EVENTS = ("Bear Trap", "Crazy Joe", "Mercenary Prestige", "Foundry Battle", "Canyon Clash", "Fortress Battle",
          "Frostfire Mine", "Castle Battle", "SvS", "Daily Reset")


def phase_embed(bot, event: str, phase: str | None) -> dict:
    """The event's template, with the phase's own text when it has one."""
    embed = template_embed(bot, event)
    if phase not in get_instance_defaults(event):
        return embed
    templates = bot.get_cog("NotificationTemplates")
    template = templates.get_event_template(event, phase) if templates else None
    return embed | {"description": (template or {}).get("embed_description") or get_instance_defaults(event)[phase]}


class Plan:
    """What the wizard is going to save for one channel."""

    def __init__(self, system, guild_id: int):
        self.system = system
        self.guild_id = guild_id
        self.channel_id: int | None = None
        self.mention, self.send_type, self.custom_times, self.timezone = "none", 2, "", "UTC"
        self.repeat, self.weekdays = 2880, set()        # Bear Trap only, the other events have fixed dates
        self.events: dict[str, list[Notification]] = {}
        self.saved: list[Notification] = []             # what the wizard saved for this channel before

    @property
    def batch(self) -> str:
        return f"wizard_{self.guild_id}_{self.channel_id}"

    def load(self, channel_id: int):
        """Moves to a channel and continues with what the wizard saved there before."""
        if self.saved:
            self.events = {}
        self.channel_id = channel_id
        with closing(sqlite3.connect("db/beartime.sqlite", timeout=30.0)) as db:
            ids = {row[0] for row in db.execute(
                "SELECT id FROM bear_notifications WHERE guild_id = ? AND channel_id = ? AND wizard_batch_id = ?",
                (self.guild_id, channel_id, self.batch))}
        self.saved = [one for one in load_notifications(self.guild_id) if one.id in ids and one.event_type in EVENTS]
        if not self.saved:
            return
        self.events = {}
        for one in self.saved:
            if not one.instance:  # saved before instances existed
                names = EVENT_CONFIG[one.event_type].get("instance_names", {})
                taken = {other.instance for other in self.saved if other.event_type == one.event_type}
                one.instance = next((name for name in names if name not in taken), "default")
            if one.enabled:
                self.events.setdefault(one.event_type, []).append(one)
        first = self.saved[0]
        self.mention, self.send_type, self.custom_times = first.mention, first.send_type, first.custom_times
        self.timezone = next((one.timezone for one in self.saved if one.event_type in LOCAL_TIME_EVENTS), "UTC")
        trap = next((one for one in self.saved if one.event_type == BEAR_TRAP), None)
        if trap:
            self.repeat, self.weekdays = trap.repeat_minutes, trap.weekdays

    def new(self, event: str, instance: str, start: datetime) -> Notification:
        """A notification of this event, continuing the saved one with the same instance."""
        old = next((one for one in self.saved if (one.event_type, one.instance) == (event, instance)), None)
        return replace(old, start=start) if old else Notification(self.guild_id, start, event_type=event,
                                                                  instance=instance)

    def free_instance(self, event: str, prefix: str) -> str:
        taken = {one.instance for one in self.events.get(event, [])}
        return next(f"{prefix}_{n}" for n in range(100) if f"{prefix}_{n}" not in taken)

    def put(self, event: str, notifications: list[Notification]):
        if notifications:
            self.events[event] = notifications
        else:
            self.events.pop(event, None)

    def trap_start(self, start: datetime) -> datetime:
        """The first Bear Trap from `start` on that is still ahead."""
        tz = get_timezone(self.timezone)
        return tz.localize(first_future_occurrence(
            start.replace(tzinfo=None), datetime.now(tz).replace(tzinfo=None),
            self.repeat / 1440 if self.repeat > 0 else None, sorted(self.weekdays) if self.repeat == -1 else None))

    def day_of(self, one: Notification) -> datetime:
        """The next day this notification's event runs."""
        if one.event_type == BEAR_TRAP:
            return self.trap_start(one.start)
        if one.event_type == CRAZY_JOE:
            tuesday, thursday = calculate_crazy_joe_dates(datetime.now(get_timezone(self.timezone)),
                                                          guild_id=self.guild_id)
            return thursday if one.instance == "thursday" else tuesday
        first = calculate_next_occurrence(one.event_type, guild_id=self.guild_id)
        if EVENT_CONFIG[one.event_type].get("max_instances"):  # one of several days
            first += timedelta(days=(one.start.weekday() - first.weekday()) % 7)
        return first

    def repeat_of(self, event: str) -> int:
        if event == BEAR_TRAP:
            return self.repeat
        return cycle_repeat_minutes(event) or (1440 if EVENT_CONFIG[event]["schedule_type"] == "daily" else 10080)

    async def save(self, user_id: int) -> dict[str, Counter]:
        """Adds, updates and pauses notifications. Returns how many of each per event."""
        done = {event: Counter() for event in EVENTS}
        kept = {one.id for ones in self.events.values() for one in ones}
        for one in self.saved:
            if one.enabled and one.id not in kept:
                await self.system.toggle_notification(one.id, enabled=False, skip_board_update=True)
                done[one.event_type]["paused"] += 1
        for event, ones in self.events.items():
            for one in ones:
                done[event][await self._save_one(one, user_id)] += 1
        schedule = self.system.bot.get_cog("NotificationSchedule")
        if schedule:
            await schedule.on_notification_created(self.guild_id, self.channel_id)
        self.load(self.channel_id)
        return {event: counts for event, counts in done.items() if counts}

    async def _save_one(self, one: Notification, user_id: int) -> str:
        event = one.event_type
        repeat = self.repeat_of(event)
        embed = phase_embed(self.system.bot, event, one.instance)
        ready = replace(one, embed=embed, send_type=self.send_type, custom_times=self.custom_times)
        fields = dict(
            start_date=self.day_of(one), hour=one.start.hour, minute=one.start.minute,
            timezone=self.timezone if event in LOCAL_TIME_EVENTS else "UTC", description=ready.description,
            notification_type=self.send_type, mention_type=self.mention, repeat_minutes=repeat,
            selected_weekdays=sorted(self.weekdays) if repeat == -1 else None, event_type=event,
            instance_identifier=one.instance, skip_board_update=True)
        if one.id is None:
            self.system.current_embed_data = embed
            await self.system.save_notification(
                guild_id=self.guild_id, channel_id=self.channel_id, created_by=user_id, repeat_enabled=repeat != 0,
                wizard_batch_id=self.batch, **fields)
            return "added"
        updated = await self.system.update_notification(notification_id=one.id, embed_data=embed, **fields)
        if updated and not one.enabled:
            await self.system.toggle_notification(one.id, enabled=True, skip_board_update=True)
            return "turned on again"
        return "updated" if updated else "failed"

    def short(self, one: Notification) -> str:
        """'Bear 1: Fri 25 Dec 14:00', 'Legion 1: 12:00' or just '09:00'."""
        clock = one.start.strftime("%H:%M")
        if one.event_type == BEAR_TRAP:
            clock = one.start.strftime("%a %d %b %H:%M")
        elif EVENT_CONFIG[one.event_type].get("max_instances"):
            clock = one.start.strftime("%a %H:%M")
        name = get_instance_display_name(one.event_type, one.instance)
        return f"{name}: {clock}" if name else clock


class WizardPage(ui_v2.MenuLayout):
    def __init__(self, plan: Plan, user_id: int):
        super().__init__(timeout=menu_timeout())
        self.plan = plan
        self.bot = plan.system.bot
        self.original_user_id = user_id


class SettingsPage(WizardPage):
    """Step 1: the settings that all events share."""

    def __init__(self, plan: Plan, user_id: int):
        super().__init__(plan, user_id)
        self._build()

    def _build(self):
        plan = self.plan
        guild = self.bot.get_guild(plan.guild_id)
        channel = guild.get_channel(plan.channel_id or 0)
        self.show(
            ui_v2.header(theme.wizardIcon, "Setup Wizard"),
            ui_v2.text("Sets up the reminders of all common events in one channel. These settings count for all of them."),
            ui_v2.separator(),
            *titled(theme.announceIcon, "Channel", channel_picker(channel, self._channel)),
            *([ui_v2.note(f"The wizard already set up {count_text(len(plan.saved), 'notification')} here. "
                          "You can change them.")] if plan.saved else []),
            *titled(theme.membersIcon, "Mention", mention_picker(plan.mention, guild, self._mention)),
            *titled(theme.bellIcon, "When to Send",
                    send_times_picker(plan.send_type, plan.custom_times, self._send_times)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.globeIcon, "Timezone", f"For the times of {BEAR_TRAP} and {CRAZY_JOE}. "
                              "The other events always use UTC",
                              ui_v2.button(zone_label(plan.timezone), self._timezone,
                                           style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", opens(self.bot, "NotificationSystem", "show_notification_menu"),
                                   emoji=theme.backIcon),
                      ui_v2.button("Pick Events", self._next, emoji=theme.forwardIcon, disabled=channel is None,
                                   style=discord.ButtonStyle.success)))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _channel(self, interaction: discord.Interaction, channel_id: int):
        self.plan.load(channel_id)
        await self.refresh(interaction)

    async def _mention(self, interaction: discord.Interaction, mention: str):
        self.plan.mention = mention
        await self.refresh(interaction)

    async def _send_times(self, interaction: discord.Interaction, send_type: int, custom_times: str):
        self.plan.send_type, self.plan.custom_times = send_type, custom_times
        await self.refresh(interaction)

    async def _timezone(self, interaction: discord.Interaction):
        async def save(interaction, zone):
            self.plan.timezone = read_zone(zone)
            await self.refresh(interaction)
        await interaction.response.send_modal(FieldForm("Timezone", save, zone=field(
            "Timezone", zone_label(self.plan.timezone), hint="UTC, UTC+3 or Europe/Istanbul", limit=50)))

    async def _next(self, interaction: discord.Interaction):
        await EventsPage(self).display(interaction)


class EventsPage(WizardPage):
    """Step 2: every event with its times. Saves everything."""

    def __init__(self, settings: SettingsPage):
        super().__init__(settings.plan, settings.original_user_id)
        self.settings = settings
        self.saving = False
        self._build()

    def _build(self):
        plan = self.plan
        lines, options = [], []
        for event in EVENTS:
            times = ", ".join(plan.short(one) for one in plan.events.get(event, []))
            lines.append(f"{get_event_icon(event)} **{event}**\n-# {times or 'Not set up'}")
            options.append(discord.SelectOption(label=event, emoji=get_event_icon(event),
                                                description=(times or "Not set up")[:100]))
        zone = zone_label(plan.timezone)
        self.show(
            ui_v2.header(theme.wizardIcon, "Pick Events"),
            ui_v2.text(f"The notifications go to <#{plan.channel_id}>. All times are UTC."
                       if zone == "UTC" else f"The notifications go to <#{plan.channel_id}>. {BEAR_TRAP} and "
                       f"{CRAZY_JOE} times are {zone}, all others UTC."),
            ui_v2.separator(), ui_v2.listing(lines), ui_v2.separator(),
            ui_v2.select("Pick an event to set up", options, self._pick),
            ui_v2.setting_row(theme.calendarIcon, "Event Dates", "For servers with a different event schedule",
                              ui_v2.button("Open", self._dates, style=discord.ButtonStyle.primary)),
            *([ui_v2.note("Saving gives notifications you set up here before the texts of the Event Templates again.")]
              if plan.saved else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Save", self._save, emoji=theme.saveIcon, style=discord.ButtonStyle.success,
                                   disabled=not plan.events and not any(one.enabled for one in plan.saved))))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        await EventPage(self, interaction.data["values"][0]).display(interaction)

    async def _dates(self, interaction: discord.Interaction):
        await EventDatesPage(self).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.settings.refresh(interaction)

    async def _save(self, interaction: discord.Interaction):
        await interaction.response.defer()
        if self.saving:  # a double click must not add everything twice
            return
        self.saving = True
        try:
            done = await self.plan.save(interaction.user.id)
        finally:
            self.saving = False
        await DonePage(self, done).display(interaction)


class EventPage(WizardPage):
    """The times of one event. What can be picked follows from its entry in EVENT_CONFIG."""

    def __init__(self, parent: EventsPage, event: str):
        super().__init__(parent.plan, parent.original_user_id)
        self.parent = parent
        self.event = event
        self.config = EVENT_CONFIG[event]
        self._build()

    @property
    def ones(self) -> list[Notification]:
        return self.plan.events.get(self.event, [])

    def _build(self):
        config = self.config
        if self.event == BEAR_TRAP:
            blocks = self._traps()
        elif self.event == CRAZY_JOE:
            blocks = self._two_days()
        elif config.get("max_instances"):
            blocks = self._bosses()
        elif config["schedule_type"] == "daily":
            blocks = [ui_v2.setting_row(theme.bellIcon, "Reminder", f"Every day at {config['fixed_time']} UTC",
                                        ui_v2.toggle_button(bool(self.ones), self._toggle_daily))]
        elif config.get("available_times") and config.get("instance_names"):
            blocks = [block for legion, name in config["instance_names"].items() for block in self._legion(legion, name)]
        else:
            blocks = self._times()
        self.show(
            ui_v2.header(get_event_icon(self.event), self.event), ui_v2.text(self._when()), ui_v2.separator(),
            *blocks, ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Clear", self._clear, emoji=theme.trashIcon, style=discord.ButtonStyle.danger,
                                   disabled=not self.ones)))

    def _when(self) -> str:
        if self.event == BEAR_TRAP:
            return "Runs on the days your alliance picks."
        if self.config["schedule_type"] == "daily":
            return "The start of a new day in the game."
        first = calculate_next_occurrence(self.event, guild_id=self.plan.guild_id)
        return f"{self.config['fixed_days']}\nNext: **{first.strftime('%A, %d %B %Y')}**"

    async def _put(self, interaction: discord.Interaction, notifications: list[Notification]):
        self.plan.put(self.event, notifications)
        self._build()
        await self.display(interaction)

    async def _clear(self, interaction: discord.Interaction):
        await self._put(interaction, [])

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)

    def _at(self, hour: int, minute: int = 0) -> datetime:
        return calculate_next_occurrence(self.event, guild_id=self.plan.guild_id).replace(hour=hour, minute=minute)

    async def _toggle_daily(self, interaction: discord.Interaction):
        await self._put(interaction, [] if self.ones else [self.plan.new(self.event, "daily", self._at(0))])

    # Bear Trap
    def _traps(self) -> list:
        plan = self.plan
        return [ui_v2.text("\n".join(f"**{get_instance_display_name(self.event, one.instance)}:** "
                                     f"{one.start.strftime('%A, %d %B %Y, %H:%M')}" for one in self.ones)
                           or "No times yet."),
                ui_v2.row(ui_v2.button("Set Times", self._trap_form, emoji=theme.timeIcon,
                                       style=discord.ButtonStyle.primary)),
                *titled(theme.refreshIcon, "Repeat", repeat_picker(plan.repeat, plan.weekdays, self._trap_repeat))]

    async def _trap_form(self, interaction: discord.Interaction):
        plan, zone = self.plan, zone_label(self.plan.timezone)
        names = self.config["instance_names"]
        old = {one.instance: one.start for one in self.ones}
        today = datetime.now(get_timezone(plan.timezone))

        async def save(interaction, *values):
            traps = []
            for instance, date, clock in zip(names, values[::2], values[1::2]):
                if not clock.strip():
                    continue
                start = read_start(date or values[0], clock, plan.timezone, past_ok=plan.repeat != 0)
                if not plan.repeat and start < datetime.now(pytz.UTC):
                    raise ValueError("That time has already passed today.")
                traps.append(plan.new(self.event, instance, plan.trap_start(start)))
            if len(traps) == 2 and abs(traps[0].start - traps[1].start) < timedelta(minutes=30):
                raise ValueError("The two traps need at least 30 minutes between them.")
            await self._put(interaction, traps)

        fields = {}
        for number, (instance, name) in enumerate(names.items()):
            start = old.get(instance)
            fields[f"date{number}"] = field(
                f"{name} date (DD/MM/YYYY)", (start or today).strftime("%d/%m/%Y") if start or not number else "",
                hint="Same day as the first one" if number else None, required=not number, limit=10)
            fields[f"time{number}"] = field(
                f"{name} time (HH:MM, {zone})"[:45], start.strftime("%H:%M") if start else "",
                hint="Leave empty if you run only one trap" if number else "14:00", required=not number, limit=5)
        await interaction.response.send_modal(FieldForm("Bear Trap Times", save, **fields))

    async def _trap_repeat(self, interaction: discord.Interaction, repeat_minutes: int, weekdays: set):
        self.plan.repeat, self.plan.weekdays = repeat_minutes, set(weekdays)
        await self._put(interaction, [replace(one, start=self.plan.trap_start(one.start)) for one in self.ones])

    # One time on each of two weekdays
    def _two_days(self) -> list:
        return [ui_v2.text("\n".join(f"**{get_instance_display_name(self.event, one.instance)}:** "
                                     f"{one.start.strftime('%H:%M')} {zone_label(self.plan.timezone)}"
                                     for one in self.ones) or "No times yet."),
                ui_v2.row(ui_v2.button("Set Times", self._two_days_form, emoji=theme.timeIcon,
                                       style=discord.ButtonStyle.primary))]

    async def _two_days_form(self, interaction: discord.Interaction):
        old = {one.instance: one.start.strftime("%H:%M") for one in self.ones}
        names = self.config["instance_names"]

        async def save(interaction, *clocks):
            await self._put(interaction, [
                self.plan.new(self.event, instance, self._at(*read_clock(clock.strip() or clocks[0])))
                for instance, clock in zip(names, clocks)])

        await interaction.response.send_modal(FieldForm(f"{self.event} Times", save, **{
            instance: field(f"{name} (HH:MM, {zone_label(self.plan.timezone)})"[:45], old.get(instance),
                            hint="Same time as the first day" if number else "19:00", required=not number, limit=5)
            for number, (instance, name) in enumerate(names.items())}))

    # Two legions that each pick one of the event's times
    def _legion(self, legion: str, name: str) -> list:
        mine = next((one for one in self.ones if one.instance == legion), None)
        current = mine.start.strftime("%H:%M") if mine else ""

        async def picked(interaction: discord.Interaction):
            value = interaction.data["values"][0]
            others = [one for one in self.ones if one.instance != legion]
            new = [] if value == "none" else [self.plan.new(self.event, legion, self._at(*read_clock(value)))]
            await self._put(interaction, sorted(others + new, key=lambda one: one.instance))

        times = sorted({*self.config["available_times"], *([current] if current else [])})
        return titled(theme.crossIcon, name, ui_v2.select(f"{name} time", [
            discord.SelectOption(label="Not playing", value="none", default=not current),
            *(discord.SelectOption(label=f"{time} UTC", value=time, default=time == current) for time in times)],
            picked))

    # Any number of the event's times, or of its phases
    def _times(self) -> list:
        phases = {} if self.config.get("available_times") else self.config["instance_names"]
        if phases:
            mine = {one.instance for one in self.ones}
            options = [discord.SelectOption(label=name, value=phase, default=phase in mine,
                                            description=f"{PHASE_HOURS[phase]:02d}:00 UTC") for phase, name in
                       phases.items()]
        else:
            mine = {one.start.strftime("%H:%M") for one in self.ones}
            options = [discord.SelectOption(label=f"{time} UTC", value=time, default=time in mine)
                       for time in sorted(mine | set(self.config["available_times"]))]

        async def picked(interaction: discord.Interaction):
            chosen = interaction.data["values"]
            if phases:
                await self._put(interaction, [self.plan.new(self.event, phase, self._at(PHASE_HOURS[phase]))
                                              for phase in phases if phase in chosen])
                return
            self.plan.put(self.event, [one for one in self.ones if one.start.strftime("%H:%M") in chosen])
            for time in chosen:
                if time not in {one.start.strftime("%H:%M") for one in self.ones}:
                    new = self.plan.new(self.event, self.plan.free_instance(self.event, "time"),
                                        self._at(*read_clock(time)))
                    self.plan.put(self.event, [*self.ones, new])
            await self._put(interaction, sorted(self.ones, key=lambda one: one.start.strftime("%H:%M")))

        return titled(theme.bellIcon, "Remind Us Of", ui_v2.select(
            "Pick one or more", options, picked, min_values=0, max_values=len(options)))

    # Up to 5 bosses at any time of the event's days
    def _bosses(self) -> list:
        limit = self.config["max_instances"]
        options = [discord.SelectOption(label=f"{one.start.strftime('%A, %H:%M')} UTC", value=one.instance)
                   for one in self.ones]
        return [ui_v2.text("\n".join(f"{number}. {one.start.strftime('%A, %H:%M')} UTC"
                                     for number, one in enumerate(self.ones, 1)) or "No bosses yet."),
                ui_v2.note(f"Up to {limit}. Bosses you call one after another need only one reminder."),
                *([ui_v2.select("Pick a boss to remove", options, self._remove_boss)] if options else []),
                ui_v2.row(ui_v2.button("Add Boss", self._boss_form, emoji=theme.addIcon, disabled=len(options) >= limit,
                                       style=discord.ButtonStyle.primary))]

    async def _remove_boss(self, interaction: discord.Interaction):
        gone = interaction.data["values"][0]
        await self._put(interaction, [one for one in self.ones if one.instance != gone])

    async def _boss_form(self, interaction: discord.Interaction):
        days = [self._at(0) + timedelta(days=day) for day in range(self.config["event_duration_days"])]

        async def save(interaction, day, clock):
            hour, minute = read_clock(clock)
            boss = self.plan.new(self.event, self.plan.free_instance(self.event, "boss"),
                                 days[int(day[0])].replace(hour=hour, minute=minute))
            await self._put(interaction, sorted([*self.ones, boss], key=lambda one: one.start))

        await interaction.response.send_modal(FieldForm("Add Boss", save, day=discord.ui.Label(
            text="Day", component=discord.ui.Select(options=[
                discord.SelectOption(label=day.strftime("%A"), value=str(number), default=not number)
                for number, day in enumerate(days)])), clock=field("Time (HH:MM, UTC)", hint="14:30", limit=5)))


class EventDatesPage(WizardPage):
    """Moves the fixed dates of an event for servers that run on another cycle."""

    def __init__(self, parent: EventsPage):
        super().__init__(parent.plan, parent.original_user_id)
        self.parent = parent
        self._build()

    def _build(self):
        lines, options = [], []
        for event in (event for event in EVENTS if EVENT_CONFIG[event].get("reference_date")):
            moved = get_reference_override(self.plan.guild_id, event)
            first = calculate_next_occurrence(event, guild_id=self.plan.guild_id).strftime("%a, %d %b %Y")
            lines.append(f"{get_event_icon(event)} **{event}** · {first}{' · changed' if moved else ''}")
            options.append(discord.SelectOption(label=event, emoji=get_event_icon(event), description=f"Next: {first}"))
        self.show(
            ui_v2.header(theme.calendarIcon, "Event Dates"),
            ui_v2.text("Does an event run on other dates on your server? Pick it and enter a date it ran on."),
            ui_v2.separator(), ui_v2.listing(lines), ui_v2.separator(),
            ui_v2.select("Pick an event to change", options, self._pick),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _pick(self, interaction: discord.Interaction):
        event = interaction.data["values"][0]
        weekday = datetime.strptime(EVENT_CONFIG[event]["reference_date"], "%Y-%m-%d").strftime("%A")
        current = get_reference_override(self.plan.guild_id, event)

        async def save(interaction, date):
            day = read_start(date, "00:00", "UTC", past_ok=True) if date.strip() else None
            if day and day.strftime("%A") != weekday:
                raise ValueError(f"{event} starts on a {weekday}. Enter the date of a {weekday}.")
            set_reference_override(self.plan.guild_id, event, day.strftime("%Y-%m-%d") if day else None)
            self._build()
            await self.display(interaction)

        await interaction.response.send_modal(FieldForm(event, save, date=field(
            f"A {weekday} it ran on (DD/MM/YYYY)",
            datetime.strptime(current, "%Y-%m-%d").strftime("%d/%m/%Y") if current else "",
            hint="Leave empty for the usual dates", required=False, limit=10)))

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class DonePage(WizardPage):
    """What was saved, with the offer to post a schedule board."""

    def __init__(self, parent: EventsPage, done: dict[str, Counter]):
        super().__init__(parent.plan, parent.original_user_id)
        self.parent = parent
        self.done = done
        self._build()

    def _has_board(self) -> bool:
        with closing(sqlite3.connect("db/beartime.sqlite", timeout=30.0)) as db:
            return bool(db.execute("SELECT 1 FROM notification_schedule_boards WHERE guild_id = ? AND channel_id = ?",
                                   (self.plan.guild_id, self.plan.channel_id)).fetchone())

    def _build(self, notice: str = ""):
        lines = [f"{get_event_icon(event)} **{event}** · {', '.join(f'{n} {what}' for what, n in counts.items())}"
                 for event, counts in self.done.items()]
        offer = not self._has_board()
        self.show(
            ui_v2.header(theme.verifiedIcon, "Notifications Saved"),
            ui_v2.text(f"They go to <#{self.plan.channel_id}>."), ui_v2.separator(), ui_v2.listing(lines),
            ui_v2.separator(),
            *([ui_v2.text(notice)] if notice else []),
            *([ui_v2.setting_row(theme.calendarIcon, "Schedule Board", "A pinned post with the upcoming events",
                                 ui_v2.button("Create", self._board, style=discord.ButtonStyle.primary))]
              if offer else []),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Notifications", opens(self.bot, "NotificationSystem", "show_notification_menu"),
                                   emoji=theme.bellIcon)),
            color=theme.emColor3)

    async def _board(self, interaction: discord.Interaction):
        await interaction.response.defer()
        board_id, error = await self.bot.get_cog("NotificationSchedule").create_schedule_board(
            self.plan.guild_id, self.plan.channel_id, "channel", self.plan.channel_id, interaction.user.id, {})
        self._build(f"{theme.verifiedIcon} Schedule board posted in <#{self.plan.channel_id}>." if board_id
                    else f"{theme.deniedIcon} {error}")
        await self.display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class NotificationWizard(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    async def show_wizard(self, interaction: discord.Interaction):
        if not PermissionManager.is_admin(interaction.user.id)[0]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} You don't have permission to use the wizard.")
            return
        plan = Plan(self.bot.get_cog("NotificationSystem"), interaction.guild_id)
        await SettingsPage(plan, interaction.user.id).display(interaction)


async def setup(bot):
    await bot.add_cog(NotificationWizard(bot))
