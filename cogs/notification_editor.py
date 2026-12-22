"""The page of one notification. New ones are made on it, saved ones are changed on it."""
import logging
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field as data_field
from datetime import datetime, timedelta

import discord

from . import ui_v2
from .notification_event_types import get_event_icon, get_event_types, get_timezone
from .notification_fields import (
    CUSTOM_TIMES, PLACEHOLDERS, FieldForm, channel_picker, event_label, field, fill_placeholders, mention_picker,
    mention_warning, read_start, read_zone, repeat_picker, send_times_picker, titled, web_link, weekdays_of, zone_label)
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('notification')

EMBED_FIELDS = ("title", "description", "color", "image_url", "thumbnail_url", "footer", "author", "mention_message")
CUSTOM_EMBED = {"title": "Event Reminder", "description": "Get ready! Only %t remaining.",
                "color": discord.Color.blue().value, "footer": "Notification System"}


def template_embed(bot, event_type: str | None) -> dict:
    """The embed a new notification of this event starts with."""
    templates = bot.get_cog("NotificationTemplates")
    template = templates.get_event_template(event_type) if templates and event_type else None
    if not template:
        return dict.fromkeys(EMBED_FIELDS) | CUSTOM_EMBED
    return {
        "title": template.get("embed_title") or f"{event_type} Notification",
        "description": template.get("embed_description") or f"Get ready for {event_type}! Only %t remaining.",
        "color": int(template.get("embed_color") or 0x3498db),
        "image_url": template.get("embed_image_url"), "thumbnail_url": template.get("embed_thumbnail_url"),
        "footer": template.get("footer") or "Notification System", "author": template.get("author"),
        "mention_message": template.get("mention_message")}


@dataclass
class Notification:
    """One reminder, as the menus show and change it."""
    guild_id: int
    start: datetime
    timezone: str = "UTC"
    id: int | None = None
    channel_id: int | None = None
    event_type: str | None = None
    instance: str | None = None
    message: str = ""           # the text of a plain message
    embed: dict | None = None   # EMBED_FIELDS, or None for a plain message
    send_type: int = 2
    custom_times: str = ""
    mention: str = "none"
    repeat_minutes: int = 0
    weekdays: set = data_field(default_factory=set)
    enabled: bool = True
    delete_after: int | None = None

    @property
    def icon(self) -> str:
        return get_event_icon(self.event_type) if self.event_type else theme.bellIcon

    @property
    def name(self) -> str:
        if self.event_type:
            return event_label(self.event_type, self.instance)
        text = (self.embed or {}).get("title") if self.embed is not None else self.message
        return " ".join((text or "").split())[:60] or "Custom notification"

    @property
    def description(self) -> str:
        """The message the way bear_notifications stores it."""
        text = f"PLAIN_MESSAGE:{self.message}" if self.embed is None \
            else f"EMBED_MESSAGE:{self.embed.get('title') or 'true'}"
        return f"CUSTOM_TIMES:{self.custom_times}|{text}" if self.send_type == CUSTOM_TIMES else text


COLUMNS = ("id, channel_id, timezone, description, notification_type, mention_type, repeat_minutes, is_enabled, "
           "next_notification, event_type, instance_identifier, custom_delete_delay_minutes")


def _read(row, guild_id: int, embeds: dict) -> Notification:
    (notification_id, channel_id, zone, text, send_type, mention, repeat, enabled, start, event_type, instance,
     delete_after) = row
    custom_times = ""
    if text.startswith("CUSTOM_TIMES:"):
        custom_times, _, text = text[len("CUSTOM_TIMES:"):].partition("|")
    is_embed = "EMBED_MESSAGE:" in text
    return Notification(
        guild_id, datetime.fromisoformat(start).astimezone(get_timezone(zone)), zone, notification_id, channel_id,
        event_type, instance, "" if is_embed else text.removeprefix("PLAIN_MESSAGE:"),
        embeds.get(notification_id, dict.fromkeys(EMBED_FIELDS)) if is_embed else None,
        send_type, custom_times, mention, repeat or 0, weekdays_of(notification_id) if repeat == -1 else set(),
        bool(enabled), delete_after)


def load_notifications(guild_id: int, notification_id: int | None = None) -> list[Notification]:
    """The server's notifications, the next one first and the ones that are off last."""
    only, args = ("AND id = ?", (guild_id, notification_id)) if notification_id else ("", (guild_id,))
    with closing(sqlite3.connect("db/beartime.sqlite", timeout=30.0)) as db:
        rows = db.execute(f"SELECT {COLUMNS} FROM bear_notifications WHERE guild_id = ? {only}", args).fetchall()
        embeds = {row[0]: dict(zip(EMBED_FIELDS, row[1:])) for row in db.execute(
            f"SELECT notification_id, {', '.join(EMBED_FIELDS)} FROM bear_notification_embeds WHERE notification_id "
            f"IN (SELECT id FROM bear_notifications WHERE guild_id = ? {only})", args)}
    found = []
    for row in rows:
        try:
            found.append(_read(row, guild_id, embeds))
        except Exception as e:  # one broken row must not hide the others
            logger.error(f"Notification {row[0]} can't be read: {e}")
    return sorted(found, key=lambda one: (not one.enabled, one.start))


async def save_notification(system, one: Notification, user_id: int):
    """Adds a new notification or updates a saved one, and the schedule boards that show it."""
    if one.repeat_minutes == -1 and one.weekdays:
        while one.start.weekday() not in one.weekdays:
            one.start = get_timezone(one.timezone).localize(one.start.replace(tzinfo=None) + timedelta(days=1))
    if one.id is None:
        system.current_embed_data = one.embed
        one.id = await system.save_notification(
            one.guild_id, one.channel_id, one.start, one.start.hour, one.start.minute, one.timezone, one.description,
            user_id, one.send_type, one.mention, one.repeat_minutes != 0, one.repeat_minutes, sorted(one.weekdays),
            one.event_type)
        return
    channel_name = getattr(system.bot.get_channel(one.channel_id), "name", None)
    with closing(sqlite3.connect("db/beartime.sqlite", timeout=30.0)) as db, db:
        old_channel = db.execute("SELECT channel_id FROM bear_notifications WHERE id = ?", (one.id,)).fetchone()
        db.execute(
            "UPDATE bear_notifications SET channel_id = ?, channel_name = ?, hour = ?, minute = ?, timezone = ?, "
            "description = ?, mention_type = ?, repeat_enabled = ?, repeat_minutes = ?, next_notification = ?, "
            "notification_type = ?, custom_delete_delay_minutes = ? WHERE id = ?",
            (one.channel_id, channel_name, one.start.hour, one.start.minute, one.timezone, one.description, one.mention,
             int(one.repeat_minutes != 0), one.repeat_minutes, one.start.isoformat(), one.send_type, one.delete_after,
             one.id))
        db.execute("DELETE FROM notification_days WHERE notification_id = ?", (one.id,))
        if one.repeat_minutes == -1:
            db.execute("INSERT INTO notification_days (notification_id, weekday) VALUES (?, ?)",
                       (one.id, "|".join(map(str, sorted(one.weekdays)))))
        db.execute("DELETE FROM bear_notification_embeds WHERE notification_id = ?", (one.id,))
        if one.embed is not None:
            db.execute(f"INSERT INTO bear_notification_embeds (notification_id, {', '.join(EMBED_FIELDS)}) "
                       f"VALUES ({', '.join('?' * (len(EMBED_FIELDS) + 1))})",
                       (one.id, *(one.embed.get(name) for name in EMBED_FIELDS)))
    boards = system.bot.get_cog("NotificationSchedule")
    if boards:
        await boards.update_boards_for_notification_channels(
            one.guild_id, sorted({one.channel_id, *(old_channel or ())}))


def preview_of(one: Notification) -> dict:
    """What gets posted, 30 minutes before the event: keyword arguments for a message."""
    def fill(text):
        return fill_placeholders(text, one.event_type, one.start, one.mention)
    if one.embed is None:
        return {"content": fill(one.message)[:2000]}
    parts = one.embed
    embed = discord.Embed(title=fill(parts["title"])[:256], description=fill(parts["description"])[:4000],
                          color=int(parts["color"] or discord.Color.blue().value))
    if parts["footer"]:
        embed.set_footer(text=fill(parts["footer"]))
    if parts["author"]:
        embed.set_author(name=fill(parts["author"])[:256])
    embed.set_image(url=web_link(parts["image_url"])).set_thumbnail(url=web_link(parts["thumbnail_url"]))
    return {"content": fill(parts["mention_message"])[:2000] or None, "embed": embed}


class NotificationPage(ui_v2.MenuLayout):
    """Everything about one notification. `on_back(interaction, notice)` returns to where it was opened."""

    def __init__(self, system, one: Notification, user_id: int, on_back):
        super().__init__(timeout=menu_timeout())
        self.system = system
        self.one = one
        self.original_user_id = user_id
        self.on_back = on_back
        self._build()

    def _build(self, notice: str = ""):
        one, primary = self.one, discord.ButtonStyle.primary
        guild = self.system.bot.get_guild(one.guild_id)
        channel = guild.get_channel(one.channel_id) if one.channel_id else None
        moment = int(one.start.timestamp())
        icon = one.icon if one.id else theme.addIcon
        if one.id:
            top = [ui_v2.setting_row(theme.bellIcon, "Active", f"Next event: <t:{moment}:F> (<t:{moment}:R>)" if one.enabled
                                     else "This notification is paused", ui_v2.toggle_button(one.enabled, self._toggle))]
        else:
            events = [discord.SelectOption(label="Custom", value="custom", default=not one.event_type)] + [
                discord.SelectOption(label=name, value=name, emoji=get_event_icon(name),
                                     default=name == one.event_type) for name in get_event_types()]
            top = titled(theme.targetIcon, "Event", ui_v2.select("Event", events, self._event))
        if one.id and channel is None:
            top.append(ui_v2.text(f"{theme.warnIcon} Its channel is gone. Pick a new one."))
        message = "Embed" if one.embed is not None else "Plain text"
        clean_up = f"{count_text(one.delete_after, 'minute')} after the event" if one.delete_after else \
            "After the event, as set for the whole server"
        self.show(
            ui_v2.header(icon, one.name if one.id else "New Notification"),
            *([ui_v2.text(notice)] if notice else []),
            *top, ui_v2.separator(),
            ui_v2.setting_row(theme.alarmClockIcon, "Event Time",
                              f"{one.start.strftime('%A, %d %B %Y, %H:%M')} ({zone_label(one.timezone)})",
                              ui_v2.button("Change", self._time, style=primary)),
            ui_v2.setting_row(theme.editListIcon, "Message", f"{message}: {self._message_title()}",
                              ui_v2.button("Edit", self._message, style=primary)),
            *([ui_v2.setting_row(theme.trashIcon, "Clean-Up", clean_up,
                                 ui_v2.button("Change", self._clean_up, style=primary))] if one.id else []),
            ui_v2.separator(),
            *titled(theme.announceIcon, "Channel", channel_picker(channel, self._channel)),
            *titled(theme.timeIcon, "When to Send", send_times_picker(one.send_type, one.custom_times, self._send_times)),
            *titled(theme.refreshIcon, "Repeat", repeat_picker(one.repeat_minutes, one.weekdays, self._repeat)),
            *titled(theme.userIcon, "Mention", mention_picker(one.mention, guild, self._mention)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Preview", self.preview, emoji=theme.eyesIcon, style=primary),
                      ui_v2.button("Delete", self._delete, emoji=theme.trashIcon, style=discord.ButtonStyle.danger)
                      if one.id else
                      ui_v2.button("Create", self._create, emoji=theme.addIcon, style=discord.ButtonStyle.success,
                                   disabled=channel is None)))

    def _message_title(self) -> str:
        text = self.one.message if self.one.embed is None else self.one.embed["title"]
        text = " ".join(fill_placeholders(text, self.one.event_type, self.one.start).split())
        return f"{text[:80]}…" if len(text) > 80 else text or "no text"

    async def changed(self, interaction: discord.Interaction, notice: str = ""):
        """Saves a change to a saved notification and shows the page again."""
        if self.one.id:
            if not load_notifications(self.one.guild_id, self.one.id):
                await self.on_back(interaction, f"{theme.warnIcon} That notification was deleted in the meantime.")
                return
            await interaction.response.defer()  # updating schedule boards can take a while
            await save_notification(self.system, self.one, interaction.user.id)
        self._build(notice)
        await self.display(interaction)

    async def _toggle(self, interaction: discord.Interaction):
        await interaction.response.defer()
        if await self.system.toggle_notification(self.one.id, not self.one.enabled):
            self.one.enabled = not self.one.enabled
        self._build()
        await self.display(interaction)

    async def _event(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        self.one.event_type = None if value == "custom" else value
        if self.one.embed is not None:
            self.one.embed = template_embed(self.system.bot, self.one.event_type)
        await self.changed(interaction)

    async def _time(self, interaction: discord.Interaction):
        async def save(interaction, date, clock, zone):
            zone = read_zone(zone)
            self.one.start, self.one.timezone = read_start(date, clock, zone), zone
            await self.changed(interaction)

        start = self.one.start
        await interaction.response.send_modal(FieldForm(
            "Event Time", save, date=field("Date (DD/MM/YYYY)", start.strftime("%d/%m/%Y"), limit=10),
            clock=field("Time (HH:MM)", start.strftime("%H:%M"), limit=5),
            zone=field("Timezone", zone_label(self.one.timezone), hint="UTC, UTC+3 or Europe/Istanbul", limit=50)))

    async def _channel(self, interaction: discord.Interaction, channel_id: int):
        self.one.channel_id = channel_id
        await self.changed(interaction)

    async def _send_times(self, interaction: discord.Interaction, send_type: int, custom_times: str):
        self.one.send_type, self.one.custom_times = send_type, custom_times
        await self.changed(interaction)

    async def _repeat(self, interaction: discord.Interaction, repeat_minutes: int, weekdays: set):
        self.one.repeat_minutes, self.one.weekdays = repeat_minutes, weekdays
        await self.changed(interaction)

    async def _mention(self, interaction: discord.Interaction, mention: str):
        self.one.mention = mention
        await self.changed(interaction)

    async def _clean_up(self, interaction: discord.Interaction):
        async def save(interaction, minutes):
            minutes = minutes.strip()
            if minutes and not (minutes.isdigit() and int(minutes)):
                raise ValueError("Enter a number of minutes, 1 or more.")
            self.one.delete_after = int(minutes) if minutes else None
            await self.changed(interaction)
        await interaction.response.send_modal(FieldForm("Clean-Up", save, minutes=field(
            "Delete after (minutes)", self.one.delete_after, required=False, limit=5,
            description="Leave it empty to use the setting of the whole server")))

    async def _message(self, interaction: discord.Interaction):
        await MessagePage(self).display(interaction)

    async def preview(self, interaction: discord.Interaction):
        message = preview_of(self.one)
        if not any(message.values()):
            await ui_v2.tell(interaction, f"{theme.warnIcon} The message has no text yet.")
            return
        await interaction.response.send_message(**message, ephemeral=True, allowed_mentions=ui_v2.NO_PINGS)

    async def _create(self, interaction: discord.Interaction):
        if self.one.embed is None and not self.one.message.strip():
            await ui_v2.tell(interaction, f"{theme.warnIcon} Write the message first.")
            return
        await interaction.response.defer()
        await save_notification(self.system, self.one, interaction.user.id)
        self._build(f"{theme.verifiedIcon} Notification created.")
        await self.display(interaction)

    async def _delete(self, interaction: discord.Interaction):
        async def confirmed(interaction):
            await interaction.response.defer()
            deleted = await self.system.delete_notification(self.one.id)
            await self.on_back(interaction, f"{theme.verifiedIcon} Deleted **{self.one.name}**." if deleted
                               else f"{theme.deniedIcon} That notification was already deleted.")

        async def cancelled(interaction):
            await self.display(interaction)
        await ui_v2.ConfirmPage("Delete Notification?", f"**{self.one.name}** won't be sent any more.", "Delete",
                                confirmed, cancelled, user_id=self.original_user_id).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.on_back(interaction, "")


class MessagePage(ui_v2.MenuLayout):
    """What the notification says."""

    def __init__(self, parent: NotificationPage):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.original_user_id = parent.original_user_id
        self._build()

    def _build(self):
        one, primary = self.parent.one, discord.ButtonStyle.primary
        kinds = [discord.SelectOption(label="Embed", value="embed", description="With a title, a color and pictures",
                                      default=one.embed is not None),
                 discord.SelectOption(label="Plain text", value="text", description="A normal message",
                                      default=one.embed is None)]
        buttons = [ui_v2.button("Text", self._text, emoji=theme.editListIcon, style=primary)]
        if one.embed is not None:
            buttons.append(ui_v2.button("Color and Pictures", self._look, emoji=theme.paletteIcon, style=primary))
        self.show(ui_v2.header(theme.editListIcon, "Message"), ui_v2.select("Kind of message", kinds, self._kind),
                  ui_v2.separator(), *self._shown(), ui_v2.separator(),
                  ui_v2.note(f"The bot fills these in: {PLACEHOLDERS}"),
                  ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon), *buttons,
                            ui_v2.button("Preview", self.parent.preview, emoji=theme.eyesIcon, style=primary)),
                  color=one.embed["color"] if one.embed else None)

    def _shown(self) -> list:
        one = self.parent.one
        if one.embed is None:
            return [ui_v2.text(one.message or "*No text yet*")]
        return embed_blocks(one.embed)

    async def _changed(self, interaction: discord.Interaction, warning: str = ""):
        one = self.parent.one
        if one.id:
            await interaction.response.defer()
            await save_notification(self.parent.system, one, interaction.user.id)
        self._build()
        await self.display(interaction)
        if warning:
            await ui_v2.tell(interaction, warning)

    async def _kind(self, interaction: discord.Interaction):
        one = self.parent.one
        if interaction.data["values"][0] == "text":
            one.message = one.message or (one.embed or {}).get("description") or ""
            one.embed = None
        elif one.embed is None:
            one.embed = template_embed(self.parent.system.bot, one.event_type)
        await self._changed(interaction)

    async def _text(self, interaction: discord.Interaction):
        one = self.parent.one
        if one.embed is None:
            async def save(interaction, text):
                one.message = text
                await self._changed(interaction, mention_warning(text))
            await interaction.response.send_modal(FieldForm(
                "Message Text", save, text=field("Message", one.message, limit=2000, long=True)))
            return

        await interaction.response.send_modal(embed_text_form(one.embed, self._embed_changed))

    async def _look(self, interaction: discord.Interaction):
        await interaction.response.send_modal(look_form(self.parent.one.embed, self._embed_changed))

    async def _embed_changed(self, interaction: discord.Interaction, changes: dict, warning: str = ""):
        self.parent.one.embed.update(changes)
        await self._changed(interaction, warning)

    async def _back(self, interaction: discord.Interaction):
        self.parent._build()
        await self.parent.display(interaction)


def embed_blocks(parts: dict) -> list:
    """An embed's EMBED_FIELDS as blocks of a menu."""
    lines = [f"-# {parts['author']}" if parts["author"] else "", f"### {parts['title']}" if parts["title"] else "",
             (parts["description"] or "")[:3000], f"-# {parts['footer']}" if parts["footer"] else ""]
    text = "\n".join(line for line in lines if line) or "*No text yet*"
    image, thumbnail = web_link(parts["image_url"]), web_link(parts["thumbnail_url"])
    return [*([ui_v2.text(f"Above the embed: {parts['mention_message'][:300]}")] if parts["mention_message"] else []),
            discord.ui.Section(text, accessory=discord.ui.Thumbnail(thumbnail)) if thumbnail else ui_v2.text(text),
            *([discord.ui.MediaGallery(discord.MediaGalleryItem(image))] if image else [])]


def embed_text_form(parts: dict, on_save) -> FieldForm:
    """Calls `on_save(interaction, changes, warning)`."""
    async def save(interaction, *texts):
        names = ("title", "description", "mention_message", "author", "footer")
        await on_save(interaction, {name: text.strip() or None for name, text in zip(names, texts)},
                      mention_warning(" ".join(texts), is_embed=True))
    return FieldForm(
        "Embed Text", save,
        title=field("Title", parts["title"], limit=256),
        description=field("Text", parts["description"], limit=4000, long=True),
        mention=field("Message above the embed", parts["mention_message"], required=False, limit=1024,
                      hint="{tag} %n starts in %t"),
        author=field("Small text on top", parts["author"], required=False, limit=256),
        footer=field("Small text at the bottom", parts["footer"], required=False, limit=2048))


def look_form(parts: dict, on_save) -> FieldForm:
    """Calls `on_save(interaction, changes)`."""
    async def save(interaction, color, image, thumbnail):
        try:
            color = discord.Color.from_str(f"#{color.strip().lstrip('#')}").value
        except ValueError:
            raise ValueError("That isn't a color code. Use one like #3498DB.")
        links = [link.strip() or None for link in (image, thumbnail)]
        if any(link and not web_link(link) for link in links):
            raise ValueError("A picture link has to start with https://")
        await on_save(interaction, {"color": color, "image_url": links[0], "thumbnail_url": links[1]})
    return FieldForm(
        "Color and Pictures", save, color=field("Color", f"#{int(parts['color'] or 0):06X}", hint="#3498DB", limit=7),
        image=field("Picture link", parts["image_url"], required=False, limit=1024, hint="https://…"),
        thumbnail=field("Small picture link", parts["thumbnail_url"], required=False, limit=1024, hint="https://…"))
