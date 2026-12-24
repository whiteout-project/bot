"""The parts of a notification that several menus share: texts, dropdowns and small forms."""
import re
import sqlite3
from contextlib import closing
from datetime import datetime

import discord
import pytz

from . import ui_v2
from .notification_event_types import get_event_icon, get_instance_display_name, get_timezone, utc_offset_zone_name
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
CUSTOM_TIMES = 6
# notification_type -> minutes before the event
SEND_TIMES = {1: (30, 10, 5, 0), 2: (10, 5, 0), 3: (5, 0), 4: (5,), 5: (0,)}
REPEATS = {0: "No repeat", 1440: "Every day", 2880: "Every 2 days", 10080: "Every week", 20160: "Every 2 weeks",
           40320: "Every 4 weeks"}
UNITS = {"month": 43200, "week": 10080, "day": 1440, "hour": 60, "minute": 1}
PLACEHOLDERS = ("`%t` time left · `%n` event name · `%e` event time · `%d` date · `%i` event emoji · "
                "`{tag}` the mention")


def join_words(words) -> str:
    words = list(words)
    return " and ".join([", ".join(words[:-1]), words[-1]] if len(words) > 1 else words)


def zone_label(name: str) -> str:
    """'Etc/GMT-3' -> 'UTC+3', 'UTC+05:30' -> 'UTC+5:30'. Other names stay as they are."""
    if name.startswith("Etc/GMT"):
        offset = int(name[7:] or 0)
        return f"UTC{-offset:+d}" if offset else "UTC"
    if name.startswith(("UTC+", "UTC-")):
        return f"{name[:4]}{int(name[4:].split(':')[0])}:{name.split(':')[1]}"
    return name


def read_zone(text: str) -> str:
    """The name to store for a typed timezone. Raises ValueError with a message for the user."""
    name = text.strip()
    try:
        if name.upper().startswith("UTC"):
            return utc_offset_zone_name(name)
        return get_timezone(name).zone
    except (pytz.exceptions.UnknownTimeZoneError, ValueError):
        raise ValueError(f"I don't know the timezone `{name[:50]}`. Use UTC, UTC+3 or a name like Europe/Istanbul.")


def read_clock(text: str) -> tuple[int, int]:
    match = re.fullmatch(r"\s*(\d{1,2})[:.](\d{2})\s*", text)
    if not match or int(match[1]) > 23 or int(match[2]) > 59:
        raise ValueError(f"`{text[:20]}` isn't a time. Use HH:MM, like 14:30.")
    return int(match[1]), int(match[2])


def read_start(date: str, clock: str, zone: str, past_ok: bool = False) -> datetime:
    """The moment typed in a form, in its timezone. Raises ValueError with a message for the user."""
    hour, minute = read_clock(clock)
    tz = get_timezone(zone)
    try:
        day = datetime.strptime(date.strip(), "%d/%m/%Y")
    except ValueError:
        raise ValueError(f"`{date[:20]}` isn't a date. Use DD/MM/YYYY.")
    if not past_ok and day.date() < datetime.now(tz).date():
        raise ValueError("That date is in the past.")
    return tz.localize(day.replace(hour=hour, minute=minute))


def read_send_times(text: str) -> str:
    """'60, 20, 0' -> '60-20-0', the way custom times are stored."""
    try:
        times = [int(part) for part in re.split(r"[\s,-]+", text.strip())]
    except ValueError:
        raise ValueError("Enter minutes, like 60, 20, 5, 0.")
    if len(set(times)) != len(times):
        raise ValueError("Each time can be used once.")
    return "-".join(str(minutes) for minutes in sorted(times, reverse=True))


def read_interval(text: str) -> int:
    """'1 week 2 days' -> minutes."""
    parts = re.findall(r"(\d+)\s*(months?|weeks?|w|days?|d|hours?|h|minutes?|mins?|m)\b", text.lower())
    left = re.sub(r"(\d+)\s*(months?|weeks?|w|days?|d|hours?|h|minutes?|mins?|m)\b|and|,|\s", "", text.lower())
    total = sum(int(count) * next(size for unit, size in UNITS.items() if unit.startswith(name[0])
                                  and (unit == "month") == name.startswith("mo")) for count, name in parts)
    if left or not total:
        raise ValueError("Use a number and a unit, like 3 days or 1 week 2 days.")
    return total


def send_times_text(notification_type: int, custom_times: str = "") -> str:
    """'10 and 5 minutes before, and at the start'"""
    times = [int(t) for t in custom_times.split("-") if t] if notification_type == CUSTOM_TIMES \
        else list(SEND_TIMES.get(notification_type, ()))
    before = [str(t) for t in times if t]
    text = f"{join_words(before)} minutes before" if before else ""
    if 0 in times:
        text = f"{text}{', and' if text else ''} at the start".strip()
    return text[:1].upper() + text[1:] or "Unknown times"


def repeat_text(repeat_minutes: int, weekdays=()) -> str:
    if repeat_minutes == -1:
        return f"Every {join_words(WEEKDAYS[day] for day in sorted(weekdays))}" if weekdays else "No days picked"
    if repeat_minutes in REPEATS:
        return REPEATS[repeat_minutes]
    left, parts = repeat_minutes, []
    for unit, size in UNITS.items():
        if unit != "month" and left >= size:
            parts.append(count_text(left // size, unit))
            left %= size
    return f"Every {join_words(parts)}"


def mention_text(mention: str) -> str:
    kind, _, target = mention.partition("_")
    return {"everyone": "@everyone", "role": f"<@&{target}>", "member": f"<@{target}>"}.get(kind, "No mention")


def event_label(event_type: str | None, instance: str | None = None) -> str:
    phase = get_instance_display_name(event_type, instance)
    return f"{event_type}: {phase}" if phase else event_type or "Custom"


def fill_marks(text: str, event_type: str | None, start: datetime, time_left: str, mention: str) -> str:
    """Puts the details of the event in place of the PLACEHOLDERS and their older spellings."""
    for mark, value in (("%t", time_left), ("{time}", time_left), ("%n", event_type or "Event"),
                        ("%e", start.strftime("%H:%M")), ("%d", start.strftime("%b %d")),
                        ("%i", get_event_icon(event_type) if event_type else ""), ("@tag", mention), ("{tag}", mention)):
        text = text.replace(mark, value)
    return text


def fill_placeholders(text: str | None, event_type: str | None, start: datetime, mention: str = "none") -> str:
    """The text as it looks 30 minutes before the event."""
    who = mention_text(mention) if mention != "none" else ""
    return fill_marks(text or "", event_type, start, "30 minutes", who)


def mention_warning(text: str, is_embed: bool = False) -> str:
    """A hint when someone typed @name, which pings nobody. Embeds can't even ping @everyone."""
    if "{tag}" in text or "@tag" in text:
        return ""
    typed = re.findall(r"@\w+" if is_embed else r"@(?!everyone|here)\w+", text)
    if not typed:
        return ""
    names = ", ".join(f"`{name}`" for name in typed[:3])
    return f"{theme.warnIcon} {names} won't ping anyone. Write `{{tag}}` where the mention should be."


def weekdays_of(notification_id: int) -> set[int]:
    with closing(sqlite3.connect("db/beartime.sqlite", timeout=30.0)) as db:
        rows = db.execute("SELECT weekday FROM notification_days WHERE notification_id = ?", (notification_id,))
        return {int(day) for (days,) in rows for day in days.split("|") if day.strip().isdigit()}


async def check_admin(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_admin(interaction.user.id)[0]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} You don't have permission to use this command!")
    return False


class FieldForm(discord.ui.Modal):
    """A form whose `save(interaction, *values)` may raise ValueError with a message for the user."""

    def __init__(self, title: str, save, /, **fields: discord.ui.Label):
        super().__init__(title=title, timeout=menu_timeout())
        self.save = save
        self.labels = list(fields.values())
        for label in self.labels:
            self.add_item(label)

    async def on_submit(self, interaction: discord.Interaction):
        values = [part.value if isinstance(part, discord.ui.TextInput) else part.values
                  for part in (label.component for label in self.labels)]
        try:
            await self.save(interaction, *values)
        except ValueError as e:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {e}")


def field(label: str, value="", *, hint: str | None = None, description: str | None = None, required: bool = True,
          limit: int = 100, long: bool = False) -> discord.ui.Label:
    return discord.ui.Label(text=label, description=description, component=discord.ui.TextInput(
        default=str(value or "") or None, placeholder=hint, required=required, max_length=max(limit, len(str(value or ""))),
        style=discord.TextStyle.paragraph if long else discord.TextStyle.short))


def _options(choices: dict, current, current_text: str, other: dict) -> list[discord.SelectOption]:
    """The usual choices, the current value when it isn't one of them, and the choices that open a form."""
    if current not in choices:
        choices = {**choices, current: current_text}
    return [discord.SelectOption(label=text[:100], value=str(value), default=value == current)
            for value, text in choices.items()] + [
            discord.SelectOption(label=text, value=value) for value, text in other.items()]


def send_times_picker(notification_type: int, custom_times: str, on_pick) -> discord.ui.ActionRow:
    """When to send. Calls `on_pick(interaction, notification_type, custom_times)`."""
    async def picked(interaction: discord.Interaction):
        value = interaction.data["values"][0]
        if value != "other":
            await on_pick(interaction, int(value), custom_times if int(value) == CUSTOM_TIMES else "")
            return

        async def save(interaction, times):
            await on_pick(interaction, CUSTOM_TIMES, read_send_times(times))
        await interaction.response.send_modal(FieldForm("When to Send", save, times=field(
            "Minutes before the event", custom_times.replace("-", ", "), hint="60, 20, 5, 0",
            description="0 is the start of the event", limit=50)))

    choices = {kind: send_times_text(kind) for kind in SEND_TIMES}
    return ui_v2.select("When to send", _options(
        choices, notification_type, send_times_text(notification_type, custom_times), {"other": "Other times…"}), picked)


def repeat_picker(repeat_minutes: int, weekdays, on_pick) -> discord.ui.ActionRow:
    """How often it repeats. Calls `on_pick(interaction, repeat_minutes, weekdays)`."""
    async def picked(interaction: discord.Interaction):
        value = interaction.data["values"][0]
        if value == "days":
            async def save(interaction, days):
                await on_pick(interaction, -1, {int(day) for day in days})
            menu = discord.ui.Select(min_values=1, max_values=7, options=[
                discord.SelectOption(label=name, value=str(day), default=day in weekdays)
                for day, name in enumerate(WEEKDAYS)])
            await interaction.response.send_modal(
                FieldForm("Repeat on Weekdays", save, days=discord.ui.Label(text="Weekdays", component=menu)))
        elif value == "other":
            async def save(interaction, interval):
                await on_pick(interaction, read_interval(interval), set())
            await interaction.response.send_modal(FieldForm("Repeat Every", save, interval=field(
                "Repeat every", hint="3 days, or 1 week 2 days",
                description="Months, weeks, days, hours and minutes. A month counts as 30 days", limit=60)))
        else:
            await on_pick(interaction, int(value), set(weekdays) if int(value) == -1 else set())

    return ui_v2.select("Repeat", _options(
        REPEATS, repeat_minutes, repeat_text(repeat_minutes, weekdays),
        {"days": "On certain weekdays…", "other": "Another interval…"}), picked)


_member_names: dict[int, str] = {}  # picked members, because the bot can't look them up by ID


def mention_picker(mention: str, guild: discord.Guild, on_pick) -> discord.ui.ActionRow:
    """Who gets pinged. Calls `on_pick(interaction, mention)`."""
    kind, _, target = mention.partition("_")
    who = (guild.get_role if kind == "role" else guild.get_member)(int(target)) if target else None
    name = f"@{who.name if kind == 'role' else who.display_name}" if who else (
        f"@{_member_names[int(target)]}" if target and int(target) in _member_names else f"A {kind}")

    async def picked(interaction: discord.Interaction):
        value = interaction.data["values"][0]
        if value != "other":
            await on_pick(interaction, value)
            return

        async def save(interaction, chosen):
            if not isinstance(chosen[0], discord.Role):
                _member_names[chosen[0].id] = chosen[0].display_name
            await on_pick(interaction, f"{'role' if isinstance(chosen[0], discord.Role) else 'member'}_{chosen[0].id}")
        await interaction.response.send_modal(FieldForm("Mention", save, who=discord.ui.Label(
            text="Role or member", component=discord.ui.MentionableSelect(placeholder="Pick a role or a member"))))

    return ui_v2.select("Mention", _options(
        {"none": "No mention", "everyone": "@everyone"}, mention, name, {"other": "A role or member…"}), picked)


def channel_picker(channel, on_pick, placeholder: str = "Pick a channel") -> discord.ui.ActionRow:
    """Calls `on_pick(interaction, channel_id)` once the bot may post in the picked channel."""
    picker = discord.ui.ChannelSelect(placeholder=placeholder, default_values=[channel] if channel else [],
                                      channel_types=[discord.ChannelType.text, discord.ChannelType.news])

    async def picked(interaction: discord.Interaction):
        target = interaction.guild.get_channel(int(interaction.data["values"][0]))
        if target is None or not target.permissions_for(interaction.guild.me).send_messages:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} I'm not allowed to send messages in that channel.")
            return
        await on_pick(interaction, target.id)

    picker.callback = picked
    return ui_v2.row(picker)


def web_link(link: str | None) -> str | None:
    """The link when Discord accepts it as a picture."""
    return link if link and link.startswith(("http://", "https://")) else None


def titled(icon: str, name: str, row: discord.ui.ActionRow) -> list:
    """A dropdown with its name above it."""
    return [ui_v2.text(f"{icon} **{name}**"), row]
