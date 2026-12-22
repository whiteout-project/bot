"""Admin UI + DB helpers for per-channel OCR config: alliance owner, accepted event types, info-message toggles."""
from __future__ import annotations
import sqlite3
from contextlib import closing
from typing import Optional

import discord

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, count_text
from .permission_handler import EDITOR_MODES, editor_mode_label, next_editor_mode
from .attendance_ocr_parsers import EVENT_TYPES

_SETTINGS_DB = "db/settings.sqlite"


# ── channel-config DB helpers ─────────────────────────────────────────────

def get_channel_settings(channel_id: int) -> Optional[dict]:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        row = conn.execute(
            "SELECT channel_id, alliance_id, post_info_message, pin_info_message, "
            "info_message_id, auto_delete_screenshots "
            "FROM ocr_channel_settings WHERE channel_id = ?",
            (channel_id,),
        ).fetchone()
    if row is None:
        return None
    return {
        "channel_id": row[0],
        "alliance_id": row[1],
        "post_info_message": bool(row[2]),
        "pin_info_message": bool(row[3]),
        "info_message_id": row[4],
        "auto_delete_screenshots": bool(row[5]) if row[5] is not None else True,
    }


def set_auto_delete_screenshots(channel_id: int, value: bool) -> None:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "UPDATE ocr_channel_settings SET auto_delete_screenshots = ? WHERE channel_id = ?",
            (int(value), channel_id),
        )
        conn.commit()


def upsert_channel_settings(channel_id: int, alliance_id: int,
                            post_info_message: bool = False,
                            pin_info_message: bool = False) -> None:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "INSERT INTO ocr_channel_settings "
            "(channel_id, alliance_id, post_info_message, pin_info_message) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(channel_id) DO UPDATE SET "
            "alliance_id=excluded.alliance_id, "
            "post_info_message=excluded.post_info_message, "
            "pin_info_message=excluded.pin_info_message",
            (channel_id, alliance_id, int(post_info_message), int(pin_info_message)),
        )
        conn.commit()


def set_info_message_id(channel_id: int, message_id: Optional[int]) -> None:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "UPDATE ocr_channel_settings SET info_message_id = ? WHERE channel_id = ?",
            (message_id, channel_id),
        )
        conn.commit()


def delete_channel_settings(channel_id: int) -> None:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute("DELETE FROM ocr_channel_settings WHERE channel_id = ?", (channel_id,))
        conn.execute("DELETE FROM ocr_channel_event_keywords WHERE channel_id = ?", (channel_id,))
        conn.commit()


def get_channel_keywords(channel_id: int) -> dict[str, list[str]]:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        rows = conn.execute(
            "SELECT event_type, keyword FROM ocr_channel_event_keywords "
            "WHERE channel_id = ? ORDER BY event_type, keyword",
            (channel_id,),
        ).fetchall()
    out: dict[str, list[str]] = {}
    for event_type, kw in rows:
        out.setdefault(event_type, []).append(kw)
    return out


def set_event_keywords(channel_id: int, event_type: str, keywords: list[str]) -> None:
    keywords = [k.strip() for k in keywords if k.strip()]
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "DELETE FROM ocr_channel_event_keywords WHERE channel_id = ? AND event_type = ?",
            (channel_id, event_type),
        )
        conn.executemany(
            "INSERT INTO ocr_channel_event_keywords (channel_id, event_type, keyword) "
            "VALUES (?, ?, ?)",
            [(channel_id, event_type, kw) for kw in keywords],
        )
        conn.commit()


def get_enabled_events(channel_id: int) -> list[str]:
    """Return event_types enabled on this channel, in EVENT_TYPES order."""
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        rows = conn.execute(
            "SELECT event_type FROM ocr_channel_enabled_events WHERE channel_id = ?",
            (channel_id,),
        ).fetchall()
    enabled = {r[0] for r in rows}
    return [et for et in EVENT_TYPES if et in enabled]


def enable_event_for_channel(channel_id: int, event_type: str) -> None:
    """Mark event_type as enabled on this channel. Idempotent. Does not add keywords."""
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "INSERT OR IGNORE INTO ocr_channel_enabled_events "
            "(channel_id, event_type) VALUES (?, ?)",
            (channel_id, event_type),
        )
        conn.commit()


def disable_event_for_channel(channel_id: int, event_type: str) -> None:
    """Disable event_type on this channel and clear any keywords stored for it."""
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        conn.execute(
            "DELETE FROM ocr_channel_enabled_events WHERE channel_id = ? AND event_type = ?",
            (channel_id, event_type),
        )
        conn.execute(
            "DELETE FROM ocr_channel_event_keywords WHERE channel_id = ? AND event_type = ?",
            (channel_id, event_type),
        )
        conn.commit()


def get_ocr_upload_admin_only(alliance_id: int) -> bool:
    """Read the per-alliance "admins only can upload" gate."""
    with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
        row = conn.execute(
            "SELECT ocr_upload_admin_only FROM alliancesettings WHERE alliance_id = ?",
            (alliance_id,),
        ).fetchone()
    return bool(row[0]) if row and row[0] is not None else False


def set_ocr_upload_admin_only(alliance_id: int, value: bool) -> None:
    """Write the per-alliance "admins only" gate. INSERTs the row if missing."""
    with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
        conn.execute(
            "INSERT INTO alliancesettings (alliance_id, ocr_upload_admin_only) "
            "VALUES (?, ?) "
            "ON CONFLICT(alliance_id) DO UPDATE SET ocr_upload_admin_only = excluded.ocr_upload_admin_only",
            (alliance_id, int(bool(value))),
        )
        conn.commit()


def get_ocr_review_editors(alliance_id: int) -> str:
    """Who may edit an open screenshot review for this alliance: uploader, admins or anyone."""
    with closing(sqlite3.connect("db/alliance.sqlite", timeout=30.0)) as conn:
        row = conn.execute(
            "SELECT ocr_review_editors FROM alliancesettings WHERE alliance_id = ?", (alliance_id,),
        ).fetchone()
    return row[0] if row and row[0] in EDITOR_MODES else "uploader"


def set_ocr_review_editors(alliance_id: int, mode: str) -> None:
    if mode not in EDITOR_MODES:
        raise ValueError(f"unknown review editor mode: {mode}")
    with closing(sqlite3.connect("db/alliance.sqlite", timeout=30.0)) as conn:
        conn.execute(
            "INSERT INTO alliancesettings (alliance_id, ocr_review_editors) VALUES (?, ?) "
            "ON CONFLICT(alliance_id) DO UPDATE SET ocr_review_editors = excluded.ocr_review_editors",
            (alliance_id, mode),
        )
        conn.commit()


def find_conflicting_channel_owner(channel_id: int, requesting_alliance_id: int) -> Optional[tuple[str, int, str]]:
    """Return (feature, alliance_id, alliance_name) of the alliance that
    already claims this channel for OCR (Bear or Screenshot Upload), or
    None if it's free. Re-picking by the same alliance is not a conflict.
    """
    with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
        row = conn.execute(
            "SELECT a.alliance_id, l.name FROM alliancesettings a "
            "LEFT JOIN alliance_list l ON l.alliance_id = a.alliance_id "
            "WHERE a.bear_score_channel = ? AND a.alliance_id != ? LIMIT 1",
            (channel_id, requesting_alliance_id),
        ).fetchone()
        if row:
            return ("Bear Tracking", int(row[0]), row[1] or f"#{row[0]}")
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        row = conn.execute(
            "SELECT alliance_id FROM ocr_channel_settings "
            "WHERE channel_id = ? AND alliance_id != ? LIMIT 1",
            (channel_id, requesting_alliance_id),
        ).fetchone()
    if row:
        return ("Screenshot Upload", int(row[0]), _alliance_name(int(row[0])))
    return None


def format_channel_conflict(conflict: tuple[str, int, str], channel_mention: str) -> str:
    feature, _aid, alliance_name = conflict
    return (
        f"{channel_mention} is already used as a **{feature}** channel by "
        f"alliance **{alliance_name}**. Pick a different channel, or remove "
        f"it from {alliance_name} first."
    )


# User-facing "where to find this screenshot in-game" descriptions, keyed by
# the event_type used in EVENT_TYPES. Foundry / Canyon entries cover BOTH
# the pre-event registration mail AND the post-event result mail — the bot
# auto-detects which kind a screenshot is and merges them into one session.
_EVENT_LOCATIONS: dict[str, str] = {
    "foundry_battle":    "Mail → Alliance → [Foundry Battle] Registration Ends *and* Results",
    "canyon_clash":      "Mail → Alliance → [Canyon Clash] Solo Participation *and* Legion X Battle Result",
    "power_rankings":    "Alliance → Power Rankings",
    "alliance_showdown": "Mail → Alliance → Alliance Showdown Ranking",
}


def render_info_message(channel_id: int) -> str:
    enabled = get_enabled_events(channel_id)
    if not enabled:
        return (
            f"{theme.importIcon} **Screenshot Upload — no event types configured yet.**\n"
            "An admin needs to set up which event screenshots this channel accepts."
        )

    settings = get_channel_settings(channel_id) or {}
    admin_only = get_ocr_upload_admin_only(settings.get("alliance_id", 0))

    lines = [
        f"{theme.importIcon} **Upload event screenshots here**",
        "",
        f"{theme.listIcon} **Supported screenshots**",
        f"{theme.upperDivider}",
    ]
    for et in enabled:
        cfg = EVENT_TYPES.get(et)
        label = cfg.label if cfg else et
        location = _EVENT_LOCATIONS.get(et, "")
        if location:
            lines.append(f"• **{label}**  ·  {location}")
        else:
            lines.append(f"• **{label}**")
    lines.append(f"{theme.lowerDivider}")
    lines.append("")
    lines.append(f"{theme.warnIcon} **Before you upload**")
    lines.append(f"{theme.upperDivider}")
    lines.append(
        "• One event at a time. Upload all screenshots for a single event together. "
        "For Foundry/Canyon, include BOTH the registration mail AND the result mail "
        "in the same drop so the bot can match registered combatants to their scores."
    )
    lines.append("• Don't mix screenshots from different events in the same upload.")
    lines.append(
        "• Include the header (with timestamp) of each screenshot. "
        "this is how the bot identifies the event and tells registration apart from results."
    )
    lines.append("• OCR isn't perfect; review and edit the parsed data before submitting.")
    lines.append("• Save your current event before starting the next upload.")
    lines.append(
        f"• Set your in-game interface language to **English** before "
        f"taking screenshots. Other languages aren't supported yet."
    )
    lines.append(f"{theme.lowerDivider}")
    lines.append("")
    lines.append(
        f"{theme.lockIcon} **Upload permission:** "
        f"{'Admins only' if admin_only else 'Anyone in this channel'}"
    )
    if settings.get("auto_delete_screenshots", True):
        lines.append(
            f"{theme.trashIcon} **Auto-delete:** your screenshot messages are "
            "removed after the bot finishes reading them, keeping this channel clean."
        )
    return "\n".join(lines)


# ── admin UI helpers ──────────────────────────────────────────────────────

def _alliance_name(alliance_id: int) -> str:
    with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
        row = conn.execute(
            "SELECT name FROM alliance_list WHERE alliance_id = ?",
            (alliance_id,),
        ).fetchone()
    return row[0] if row else f"#{alliance_id}"


def _configured_channels(alliance_id: int) -> list[int]:
    with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
        rows = conn.execute("SELECT channel_id FROM ocr_channel_settings WHERE alliance_id = ? ORDER BY channel_id",
                            (alliance_id,)).fetchall()
    return [row[0] for row in rows]


def _summarize_events(channel_id: int) -> str:
    enabled = get_enabled_events(channel_id)
    if len(enabled) == len(EVENT_TYPES):
        return "All events"
    return ", ".join(EVENT_TYPES[et].label for et in enabled) or "No events"


# ── admin views ───────────────────────────────────────────────────────────

class OCRChannelListView(ui_v2.MenuLayout):
    """An alliance's upload channels: pick one to set it up, or add another."""

    def __init__(self, cog, user_id: int, alliance_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.page = 0
        self._build()

    def _build(self, notice: str = ""):
        channels = _configured_channels(self.alliance_id)
        options = []
        for channel_id in channels:
            channel = self.cog.bot.get_channel(channel_id)
            options.append(discord.SelectOption(label=f"#{channel.name if channel else channel_id}"[:100],
                                                value=str(channel_id), description=_summarize_events(channel_id)[:100]))
        adder = discord.ui.ChannelSelect(channel_types=[discord.ChannelType.text], placeholder="Pick a channel to add")
        adder.callback = self._on_add
        blocks = [
            ui_v2.header(theme.importIcon, f"Screenshot Upload · {_alliance_name(self.alliance_id)}"),
            ui_v2.text("Post event screenshots in a channel and the bot reads them. "
                       "The uploader checks the result before it's saved."),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.separator()]
        if channels:
            blocks += [
                ui_v2.listing([f"{theme.importIcon} <#{c}> · {_summarize_events(c)}" for c in channels], "channels"),
                *ui_v2.paged_select("Pick a channel to set up", options, self._on_channel, self.page, self._on_page,
                                    name="Channels")]
        else:
            blocks.append(ui_v2.text("No upload channel yet."))
        self.show(*blocks, ui_v2.row(adder), ui_v2.separator(),
                  ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _on_channel(self, interaction: discord.Interaction):
        await OCRChannelEditView(self, int(interaction.data["values"][0])).display(interaction)

    async def _on_add(self, interaction: discord.Interaction):
        """Adds the channel with every event switched on, and opens its settings."""
        channel_id = int(interaction.data["values"][0])
        conflict = find_conflicting_channel_owner(channel_id, self.alliance_id)
        if conflict is not None:
            await self.refresh(interaction, f"{theme.deniedIcon} "
                                            f"{format_channel_conflict(conflict, f'<#{channel_id}>')}")
            return
        if get_channel_settings(channel_id) is None:
            upsert_channel_settings(channel_id, self.alliance_id, post_info_message=False, pin_info_message=False)
            for event_type in EVENT_TYPES:
                enable_event_for_channel(channel_id, event_type)
            await self.cog.refresh_info_message(channel_id)
        await OCRChannelEditView(self, channel_id).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("Attendance").show_attendance_hub(interaction, self.alliance_id)


class OCRChannelEditView(ui_v2.MenuLayout):
    def __init__(self, parent: OCRChannelListView, channel_id: int):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.cog = parent.cog
        self.original_user_id = parent.original_user_id
        self.alliance_id = parent.alliance_id
        self.channel_id = channel_id
        self._build()

    def _build(self):
        settings = get_channel_settings(self.channel_id) or {}
        post_on, pin_on = bool(settings.get("post_info_message")), bool(settings.get("pin_info_message"))
        enabled = get_enabled_events(self.channel_id)
        events = [discord.SelectOption(label=cfg.label[:100], value=key, default=key in enabled)
                  for key, cfg in EVENT_TYPES.items()]
        words = {word for keywords in get_channel_keywords(self.channel_id).values() for word in keywords}
        admin_only = get_ocr_upload_admin_only(self.alliance_id)
        editors = get_ocr_review_editors(self.alliance_id)
        on, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary
        pin = ui_v2.toggle_button(pin_on, self._toggle_pin)
        pin.disabled = not post_on
        self.show(
            ui_v2.header(theme.importIcon, "Upload Channel"),
            ui_v2.text(f"<#{self.channel_id}> · {_alliance_name(self.alliance_id)}"),
            ui_v2.separator(),
            ui_v2.text(f"{theme.listIcon} **Events**\n-# "
                       + ("The bot reads screenshots of these" if enabled else "Nothing is read until you pick one")),
            ui_v2.select("Pick the events", events, self._on_events, min_values=0, max_values=len(events)),
            ui_v2.open_row(theme.searchIcon, "Keywords",
                           f"Only uploads with one of {count_text(len(words), 'keyword')} are read" if words
                           else "Every image is read", self._open_keywords),
            ui_v2.setting_row(theme.documentIcon, "Info Message", "Explains how to upload",
                              ui_v2.toggle_button(post_on, self._toggle_post)),
            ui_v2.setting_row(theme.pinIcon, "Pin Info", "Keep that message pinned", pin),
            ui_v2.setting_row(theme.trashIcon, "Auto-Delete", "Removes the screenshots once they're read",
                              ui_v2.toggle_button(bool(settings.get("auto_delete_screenshots", True)),
                                                  self._toggle_auto_delete)),
            ui_v2.separator(),
            ui_v2.subheader("All channels of this alliance"),
            ui_v2.setting_row(theme.lockIcon, "Uploaders", "Who can upload screenshots",
                              ui_v2.button("Admins only" if admin_only else "Anyone", self._toggle_uploaders,
                                           style=on if admin_only else off)),
            ui_v2.setting_row(theme.editListIcon, "Editors", "Who can fix a review before it's saved",
                              ui_v2.button(editor_mode_label(editors), self._cycle_editors,
                                           style=off if editors == "uploader" else on)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Remove Channel", self._remove, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger)))

    async def refresh(self, interaction: discord.Interaction, *, info_changed: bool = False):
        self._build()
        await self.display(interaction)
        if info_changed:
            await self.cog.refresh_info_message(self.channel_id)

    async def _on_events(self, interaction: discord.Interaction):
        picked, current = set(interaction.data["values"]), set(get_enabled_events(self.channel_id))
        for event_type in picked - current:
            enable_event_for_channel(self.channel_id, event_type)
        for event_type in current - picked:
            disable_event_for_channel(self.channel_id, event_type)
        await self.refresh(interaction, info_changed=True)

    async def _toggle_message(self, interaction: discord.Interaction, name: str):
        settings = get_channel_settings(self.channel_id) or {}
        values = {key: bool(settings.get(key)) for key in ("post_info_message", "pin_info_message")}
        values[name] = not values[name]
        upsert_channel_settings(self.channel_id, self.alliance_id, **values)
        await self.refresh(interaction, info_changed=True)

    async def _toggle_post(self, interaction: discord.Interaction):
        await self._toggle_message(interaction, "post_info_message")

    async def _toggle_pin(self, interaction: discord.Interaction):
        await self._toggle_message(interaction, "pin_info_message")

    async def _toggle_auto_delete(self, interaction: discord.Interaction):
        settings = get_channel_settings(self.channel_id) or {}
        set_auto_delete_screenshots(self.channel_id, not settings.get("auto_delete_screenshots", True))
        await self.refresh(interaction, info_changed=True)

    async def _toggle_uploaders(self, interaction: discord.Interaction):
        set_ocr_upload_admin_only(self.alliance_id, not get_ocr_upload_admin_only(self.alliance_id))
        await self.refresh(interaction, info_changed=True)

    async def _cycle_editors(self, interaction: discord.Interaction):
        set_ocr_review_editors(self.alliance_id, next_editor_mode(get_ocr_review_editors(self.alliance_id)))
        await self.refresh(interaction)

    async def _open_keywords(self, interaction: discord.Interaction):
        await _KeywordsView(self).display(interaction)

    async def _remove(self, interaction: discord.Interaction):
        """Stops reading the channel and deletes the bot's info message there."""
        settings = get_channel_settings(self.channel_id)
        delete_channel_settings(self.channel_id)
        await self.parent.refresh(interaction, f"{theme.verifiedIcon} <#{self.channel_id}> removed.")
        channel = self.cog.bot.get_channel(self.channel_id)
        if channel and settings and settings.get("info_message_id"):
            try:
                await channel.get_partial_message(settings["info_message_id"]).delete()
            except (discord.NotFound, discord.Forbidden):
                pass

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class _KeywordsView(ui_v2.MenuLayout):
    """The words an upload's message needs before the bot reads it."""

    def __init__(self, parent: OCRChannelEditView):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.original_user_id = parent.original_user_id
        self.channel_id = parent.channel_id
        self._build()

    def _build(self):
        keywords = get_channel_keywords(self.channel_id)
        enabled = get_enabled_events(self.channel_id)
        lines = [f"**{cfg.label}:** " + (", ".join(keywords.get(key, [])) or "none")
                 + ("" if key in enabled else " (not read here)")
                 for key, cfg in EVENT_TYPES.items()]
        options = [discord.SelectOption(label=cfg.label[:100], value=key) for key, cfg in EVENT_TYPES.items()]
        self.show(
            ui_v2.header(theme.searchIcon, "Keywords"),
            ui_v2.text(f"With keywords, the bot reads an upload in <#{self.channel_id}> only when its message has one "
                       "of them. Without any, it reads every image."),
            ui_v2.separator(),
            ui_v2.listing(lines),
            ui_v2.select("Pick an event to change", options, self._on_event),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Clear All", self._clear, emoji=theme.trashIcon,
                                   disabled=not any(keywords.values()))))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _on_event(self, interaction: discord.Interaction):
        await interaction.response.send_modal(_KeywordsModal(self, interaction.data["values"][0]))

    async def _clear(self, interaction: discord.Interaction):
        with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
            conn.execute("DELETE FROM ocr_channel_event_keywords WHERE channel_id = ?", (self.channel_id,))
        await self.refresh(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class _KeywordsModal(discord.ui.Modal):
    """One keyword per line. Left empty, the event has none."""

    def __init__(self, parent: _KeywordsView, event_type: str):
        cfg = EVENT_TYPES[event_type]
        super().__init__(title=f"Keywords: {cfg.label}"[:45])
        self.parent = parent
        self.event_type = event_type
        self.input = discord.ui.TextInput(
            label="Keywords (one per line)", style=discord.TextStyle.paragraph, required=False, max_length=500,
            default="\n".join(get_channel_keywords(parent.channel_id).get(event_type, [])),
            placeholder="\n".join(cfg.default_keywords)[:100])
        self.add_item(self.input)

    async def on_submit(self, interaction: discord.Interaction):
        words = [word.strip() for word in self.input.value.splitlines() if word.strip()]
        set_event_keywords(self.parent.channel_id, self.event_type, words)
        await self.parent.refresh(interaction)
