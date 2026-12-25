import asyncio
import json
import logging
import sqlite3
from datetime import date, datetime

import discord
from discord.ext import commands, tasks
from discord.utils import escape_markdown

from .bot_level_mapping import format_furnace_level
from .minister_archive import Actor
from .minister_post import (
    DAY_CODES, DAY_ICONS, TAG_INVALID, UNKNOWN_NAME, WarnOnce, block_select, utc_now, window_text,
)
from .minister_points import POINTS_LABEL
from .minister_schedule import booking_tag
from .minister_signup import (
    ADVANCED_DAY,
    CYCLE_LOCK,
    DAYS,
    EVENT_NAME,
    FIELD_PRESETS,
    MAX_FIELDS,
    PREP_DAY_NUMBERS,
    RESOURCE_PRESETS,
    SIGNUP_MODE_LABELS,
    _table_columns,
    advanced_scoring,
    amount_text,
    application_count,
    archive_due,
    battle_started,
    block_of,
    booked_time,
    closed_days,
    configured_guilds,
    cut_name,
    date_text,
    day_date,
    day_number,
    field_text,
    following_cycle,
    guild_for_reference,
    reference_ids,
    get_application,
    get_fields,
    get_setting,
    in_window,
    known_players,
    member_alliance,
    new_cycle,
    parse_player_id,
    player_for_discord,
    player_label,
    player_name,
    prep_date,
    preset_hint,
    set_advanced_scoring,
    set_day_number,
    set_fields,
    set_setting,
    slot_blocks,
    upsert_player,
)
from .discord_link import ALREADY, set_discord_user
from .minister_slots import (
    SlotEntry, SlotTaken, application_rows, apply_fill, apply_publish, board, leader_book, move_entry,
    plan_fill, publish_plan, remove_entry, suggest_draft, swap_entries, toggle_lock,
)
from .permission_handler import TIER_SERVER, PermissionManager
from .pimp_my_bot import confirm_timeout, count_text, menu_timeout, theme

logger = logging.getLogger('bot')

LEADERS_ONLY = "Only leaders can use this"
BOT_ADMINS_ONLY = "Only bot admins (Global Admins and Server Admins) can start a new cycle."
AUTOMATIC_ACTOR = Actor(0, "Automatic archive")
CYCLE_CHECK_MINUTES = 5
PANEL_CONTEXT = "leaders panel"
PANEL_CHANNEL_CONTEXT = "leaders panel channel"
PANEL_PREFIX = "minister:leaders:"
PAGE_SIZE = 10
ALL_TAGS = "__all__"
MAX_TAG_OPTIONS = 24
MAX_FLAG_LINES = 10
EMBED_LIMIT = 4096
LOCK_MARK = "locked"
STAT_COLUMNS = ("furnace_lv", "power")
LABEL_LIMIT = 45
HINT_LIMIT = 40
FIELDS_HELP = (
    f"{theme.addIcon} **Add Preset** adds a common field such as {RESOURCE_PRESETS[0]} from a list.\n"
    f"{theme.editListIcon} **Add Custom** adds a field with your own name.\n"
    f"{theme.deleteIcon} **Remove** takes a field away.\n"
    f"{theme.starIcon} **Rank By** picks the field that ranks players, biggest first.\n"
)
ADVANCED_HELP = f"{theme.chartIcon} **Advanced Scoring** ranks players by the {EVENT_NAME} points they will earn.\n"
BACK_HELP = f"{theme.backIcon} **Back** returns to the day screen."
ADVANCED_ON = f"Advanced Scoring ranks them by the {EVENT_NAME} points they will earn."
PANEL_INTRO = "Run minister sign-ups from here. Every button opens a screen only you can see."
DAY_LAYOUTS = {
    "apply": ("applications", "suggest", "edit", "fill", "publish", "fields", "toggle", "back"),
    "fcfs": ("edit", "fill", "toggle", "fields", "back"),
    "off": ("edit", "fill", "fields", "back"),
}
PUBLISH_NEEDS_APPLY = "Sign-ups aren't in Apply mode any more, so there is no draft to publish."
DAY_BUTTONS_PER_ROW = 4
EDIT_BUTTONS_PER_ROW = 3
DISCORD_ID_LENGTHS = range(17, 21)
FILL_LIMIT = 4000
DAY_BUTTONS = {
    "applications": ("Applications", "listIcon", "See everyone who applied, highest first. You can show one alliance tag at a time."),
    "suggest": ("Suggest Schedule", "wizardIcon", "Fill the draft from the applications, highest first. Replaces every draft slot that isn't locked."),
    "edit": ("Edit Slots", "editListIcon", "Move, swap, remove or lock players, add a player by ID, or move a Discord link."),
    "fill": ("Fill Day", "calendarIcon", "Paste player IDs in slot order to replace the whole day in one go."),
    "publish": ("Publish", "announceIcon", "Put the players from the draft into their slots on the public day post."),
    "fields": ("Fields", "settingsIcon", "Choose the numbers players fill in when they apply. Only used in Apply mode."),
    "close": ("Close Sign-ups", "lockIcon", "Stop players from signing up or changing their slot for this day."),
    "reopen": ("Reopen Sign-ups", "lockIcon", "Let players sign up and change their slot again, until the close time."),
    "back": ("Back", "backIcon", "Returns to the list of days."),
}


def hours_warnings(conn: sqlite3.Connection, guild_id: int, appointment_type: str,
                   placed: list[tuple[int, str, str]]) -> list[str]:
    warnings = []
    for fid, name, time in placed:
        application = get_application(conn, guild_id, fid, appointment_type)
        if application and not in_window(time, application["window_from"], application["window_until"]):
            hours = window_text(application["window_from"], application["window_until"])
            warnings.append(f"{theme.warnIcon} {name} is online {hours}, so {time} is outside their hours.")
    return warnings


def is_leader(member, conn: sqlite3.Connection, guild_id: int) -> bool:
    if PermissionManager.is_admin(member.id)[0]:
        return True
    role = get_setting(conn, guild_id, "leader_role")
    return bool(role) and any(str(held.id) == role for held in getattr(member, "roles", []))


def is_bot_admin(member) -> bool:
    if PermissionManager.is_admin(member.id)[1] or PermissionManager.get_tier(member.id) == TIER_SERVER:
        return True
    role_ids = [role.id for role in getattr(member, "roles", [])]
    return PermissionManager.resolve_member_roles(role_ids)["server"]


def set_day_closed(conn: sqlite3.Connection, guild_id: int, appointment_type: str, closing: bool) -> None:
    days = [day for day in closed_days(conn, guild_id) if day != appointment_type]
    set_setting(conn, guild_id, "closed_days", json.dumps([*days, appointment_type] if closing else days))


def day_options(chosen: int | None, battle_saturday: date | None) -> list[discord.SelectOption]:
    options = [discord.SelectOption(label="Not set", value="0", default=chosen is None)]
    for number in PREP_DAY_NUMBERS:
        label = f"Day {number}"
        if battle_saturday:
            label += f" · {date_text(prep_date(battle_saturday, number))}"
        options.append(discord.SelectOption(label=label, value=str(number), default=number == chosen))
    return options


def flagged_players(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> list[tuple[int, str]]:
    return conn.execute(
        """SELECT fid, flagged_time FROM minister_applications
           WHERE guild_id = ? AND appointment_type = ? AND flagged_time IS NOT NULL ORDER BY fid""",
        (guild_id, appointment_type)).fetchall()


def day_counts(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> tuple[int, int, int]:
    assigned = conn.execute(
        "SELECT COUNT(*) FROM appointments WHERE guild_id = ? AND appointment_type = ?",
        (guild_id, appointment_type)).fetchone()
    drafts = conn.execute(
        """SELECT COUNT(*) FROM minister_applications a WHERE a.guild_id = ? AND a.appointment_type = ?
           AND a.draft_time IS NOT NULL AND a.draft_time != ''
           AND NOT EXISTS (SELECT 1 FROM appointments b
                           WHERE b.guild_id = a.guild_id AND b.fid = a.fid
                           AND b.appointment_type = a.appointment_type)""",
        (guild_id, appointment_type)).fetchone()
    return application_count(conn, guild_id, appointment_type), assigned[0], drafts[0]


def unlocked_drafts(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> int:
    row = conn.execute(
        """SELECT COUNT(*) FROM minister_applications WHERE guild_id = ? AND appointment_type = ?
           AND draft_time IS NOT NULL AND draft_time != '' AND NOT COALESCE(locked, 0)""",
        (guild_id, appointment_type)).fetchone()
    return row[0]


def distinct_tags(conn: sqlite3.Connection, guild_id: int, appointment_type: str | None = None) -> list[str]:
    rows = conn.execute(
        """SELECT DISTINCT p.alliance_tag FROM minister_players p
           JOIN minister_applications a ON a.fid = p.fid AND a.guild_id = ?
           WHERE p.alliance_tag IS NOT NULL AND (? IS NULL OR a.appointment_type = ?)
           ORDER BY p.alliance_tag""",
        (guild_id, appointment_type, appointment_type),
    )
    return [row[0] for row in rows]


def _user_stats(users_conn: sqlite3.Connection, fid: int, columns: list[str]) -> dict:
    if not columns:
        return {}
    row = users_conn.execute(f"SELECT {', '.join(columns)} FROM users WHERE fid = ?", (fid,)).fetchone()
    return dict(zip(columns, row)) if row else {}


def ranked_applications(conn: sqlite3.Connection, guild_id: int, users_conn: sqlite3.Connection,
                        appointment_type: str, tag: str | None = None) -> list[dict]:
    columns = [column for column in STAT_COLUMNS if column in _table_columns(users_conn, "users")]
    rows = application_rows(conn, guild_id, appointment_type)
    players = known_players(conn, users_conn, [row["fid"] for row in rows])
    applications = [{**row, "submitted_at": row["submitted_at"] or "", "tag": players[row["fid"]][1],
                     "slot": booked_time(conn, guild_id, row["fid"], appointment_type),
                     "name": players[row["fid"]][0] or UNKNOWN_NAME,
                     **_user_stats(users_conn, row["fid"], columns)}
                    for row in rows]
    return [app for app in applications if tag is None or app["tag"] == tag]


def application_line(rank: int, app: dict, fields: list[dict]) -> str:
    details = [f"{app['window_from']:02d}:00-{app['window_until']:02d}:00"]
    details += [f"{escape_markdown(field['label'])} {field_text(field['label'], app['values'][field['label']])}"
                for field in fields if field["label"] in app["values"]]
    if POINTS_LABEL in app["values"]:
        details.append(f"{POINTS_LABEL} {amount_text(app['values'][POINTS_LABEL])}")
    if app.get("furnace_lv"):
        details.append(format_furnace_level(app["furnace_lv"]))
    if app.get("power"):
        details.append(f"Power {int(app['power']):,}")
    if app["slot"]:
        details.append(f"Slot {app['slot']}")
    if app["draft_time"] and app["draft_time"] != app["slot"]:
        details.append(f"Draft {app['draft_time']}")
    return f"**{rank}.** {player_label(app['tag'], app['name'])}\n└ " + " · ".join(details)


def balanced_rows(keys: list[str], per_row: int = DAY_BUTTONS_PER_ROW) -> list[list[str]]:
    count = -(-len(keys) // per_row)
    rows, start = [], 0
    for index in range(count):
        size = len(keys) // count + (index < len(keys) % count)
        rows.append(keys[start:start + size])
        start += size
    return rows


def fit_lines(lines: list[str], limit: int = EMBED_LIMIT) -> str:
    kept, size = [], 0
    for line in lines:
        size += len(line) + (1 if kept else 0)
        if size > limit:
            break
        kept.append(line)
    return "\n".join(kept)


def plain_label(tag: str | None, name: str) -> str:
    return f"[{tag}] {cut_name(name)}" if tag else cut_name(name)


def _help_line(key: str) -> str:
    label, icon, text = DAY_BUTTONS[key]
    return f"{getattr(theme, icon)} **{label}**\n└ {text}"


def panel_embed(sheet: bool, with_back: bool = False, notice: str | None = None,
                notice_icon: str | None = None) -> discord.Embed:
    days = ", ".join(f"{getattr(theme, DAY_ICONS[day])} **{day}**" for day in DAYS)
    lines = [f"{notice_icon or theme.verifiedIcon} {notice}", ""] if notice else []
    lines += [
        PANEL_INTRO, "",
        days,
        "└ Open that day: see who applied, publish the slots, close or reopen sign-ups and set the form fields.",
        f"{theme.refreshIcon} **Start New Cycle**",
        f"└ Archives this {EVENT_NAME} and clears every day. Global Admins and Server Admins only.",
    ]
    lines += [f"{theme.settingsIcon} **Sheet Settings**",
              "└ Import sign-ups from a Google Form's response sheet every 5 minutes."]
    if sheet:
        lines += [f"{theme.importIcon} **Import Now**",
                  "└ Reads the sheet without waiting for the next automatic import.",
                  f"{theme.documentIcon} **Sheet Problems**",
                  "└ Rows from the Google Sheet the bot couldn't import, with the reason."]
    if with_back:
        lines += [f"{theme.backIcon} **Back**", "└ Returns to Minister Scheduling."]
    return discord.Embed(title=f"{theme.ministerIcon} Leaders' Panel", description="\n".join(lines), color=theme.emColor1)


class LeaderView(discord.ui.View):
    def __init__(self, cog, timeout):
        super().__init__(timeout=timeout)
        self.cog = cog

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.cog.check_leader(interaction)

    def add_button(self, label, emoji, callback, row, disabled=False, style=discord.ButtonStyle.secondary,
                   custom_id=None):
        button = discord.ui.Button(label=label, emoji=emoji, style=style, row=row, disabled=disabled,
                                   custom_id=custom_id)
        button.callback = callback
        self.add_item(button)

    async def back_clicked(self, interaction: discord.Interaction):
        await self.back(interaction)


async def show_view(interaction: discord.Interaction, view) -> None:
    await interaction.response.edit_message(content=None, embed=view.build_embed(), view=view)


class LeaderConfirmView(LeaderView):
    def __init__(self, cog, parent: discord.Interaction | None, back, label: str, style: discord.ButtonStyle):
        super().__init__(cog, timeout=confirm_timeout())
        self.parent, self.back = parent, back
        self.add_button(label, theme.verifiedIcon, self.confirm, 0, style=style)
        self.add_button("Cancel", theme.deniedIcon, self.cancel, 0)

    async def confirm(self, interaction: discord.Interaction):
        raise NotImplementedError

    async def dismiss(self, interaction: discord.Interaction):
        await interaction.response.defer()
        await interaction.delete_original_response()

    async def cancel(self, interaction: discord.Interaction):
        await self.dismiss(interaction)

    async def update_parent(self, view, failure: str):
        try:
            await self.parent.edit_original_response(content=None, embed=view.build_embed(), view=view)
        except discord.HTTPException as e:
            logger.warning(f"{failure}: {e}")


def add_panel_buttons(view: LeaderView, sheet: bool, persistent: bool) -> None:
    def custom_id(name: str) -> str | None:
        return f"{PANEL_PREFIX}{name}" if persistent else None

    for day, code in DAY_CODES.items():
        async def clicked(interaction: discord.Interaction, day=day):
            await view.day_clicked(interaction, day)
        view.add_button(day, getattr(theme, DAY_ICONS[day]), clicked, 0, style=discord.ButtonStyle.primary,
                        custom_id=custom_id(code))
    buttons = [("Start New Cycle", theme.refreshIcon, view.new_cycle_clicked, "newcycle"),
               ("Sheet Settings", theme.settingsIcon, view.sheet_settings_clicked, "sheetsettings")]
    if sheet:
        buttons += [("Import Now", theme.importIcon, view.import_clicked, "sheetimport"),
                    ("Sheet Problems", theme.documentIcon, view.sheet_problems_clicked, "sheet")]
    if not persistent:
        buttons.append(("Back", theme.backIcon, view.back_clicked, None))
    for row, row_buttons in enumerate(balanced_rows(buttons), start=1):
        for label, emoji, callback, name in row_buttons:
            style = discord.ButtonStyle.primary if name is None else discord.ButtonStyle.secondary
            view.add_button(label, emoji, callback, row, style=style, custom_id=custom_id(name) if name else None)


class LeadersPanelView(LeaderView):
    def __init__(self, cog, sheet: bool):
        super().__init__(cog, timeout=None)
        add_panel_buttons(self, sheet, persistent=True)

    async def day_clicked(self, interaction: discord.Interaction, appointment_type: str):
        await self.cog.open_day_privately(interaction, appointment_type)

    async def new_cycle_clicked(self, interaction: discord.Interaction):
        if not await self.cog.check_bot_admin(interaction):
            return
        view = NewCycleConfirmView(self.cog, interaction.guild.id, interaction, None)
        await interaction.response.send_message(embed=view.build_embed(), view=view, ephemeral=True)

    async def sheet_settings_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().open_settings(interaction, None)

    async def import_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().import_from_panel(interaction, None)

    async def sheet_problems_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().show_problems(interaction, None)


class LeaderDaysView(LeaderView):
    def __init__(self, cog, guild_id: int, back, notice: str | None = None, notice_icon: str | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.back, self.notice, self.notice_icon = back, notice, notice_icon
        self.sheet = bool(get_setting(cog.svs_conn, guild_id, "sheet_url"))
        add_panel_buttons(self, self.sheet, persistent=False)

    def build_embed(self) -> discord.Embed:
        return panel_embed(self.sheet, with_back=True, notice=self.notice, notice_icon=self.notice_icon)

    async def day_clicked(self, interaction: discord.Interaction, appointment_type: str):
        await self.cog.show_day(interaction, appointment_type, self.reopen)

    async def reopen(self, interaction: discord.Interaction):
        await self.cog.show_days(interaction, self.back)

    async def new_cycle_clicked(self, interaction: discord.Interaction):
        if not await self.cog.check_bot_admin(interaction):
            return
        await interaction.response.defer()
        view = NewCycleConfirmView(self.cog, self.guild_id, interaction, self.back)
        await interaction.followup.send(embed=view.build_embed(), view=view, ephemeral=True)

    async def sheet_settings_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().open_settings(interaction, self.reopen)

    async def import_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().import_from_panel(interaction, self.back)

    async def sheet_problems_clicked(self, interaction: discord.Interaction):
        await self.cog.sheet().show_problems(interaction, self.reopen)


class LeaderDayView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, notice: str | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back, self.notice = appointment_type, back, notice
        self.state = cog.day_state(guild_id, appointment_type)
        self.closed_by_leader = appointment_type in closed_days(cog.svs_conn, guild_id)
        self.closed_by_time = cog.post().closed_by_time(guild_id, appointment_type, self.state)
        self.keys = balanced_rows([key for key in DAY_LAYOUTS[self.state.mode] if key != "back" or back is not None])
        self.add_day_select()
        for row, keys in enumerate(self.keys, start=1):
            for key in keys:
                self.add_day_button(self.button_key(key), row)

    def add_day_select(self):
        chosen = day_number(self.cog.svs_conn, self.guild_id, self.appointment_type)
        self.day_select = discord.ui.Select(options=day_options(chosen, self.state.battle_saturday), row=0)
        self.day_select.callback = self.day_picked
        self.add_item(self.day_select)

    async def day_picked(self, interaction: discord.Interaction):
        set_day_number(self.cog.svs_conn, self.guild_id, self.appointment_type, int(self.day_select.values[0]))
        await self.reopen(interaction)
        await self.cog.post().refresh_days(self.guild_id, [self.appointment_type])

    def button_key(self, key: str) -> str:
        if key == "toggle":
            return "reopen" if self.closed_by_leader else "close"
        return key

    def add_day_button(self, key: str, row: int):
        label, icon, _ = DAY_BUTTONS[key]
        style = discord.ButtonStyle.primary if key == "back" else discord.ButtonStyle.secondary
        disabled = (key == "close" and self.state.closed) or (key == "reopen" and self.closed_by_time)
        self.add_button(label, getattr(theme, icon), getattr(self, f"{key}_clicked"), row, disabled=disabled, style=style)

    def status_text(self) -> str:
        if self.closed_by_time:
            return "closed, the close time has passed, so sign-ups can't be reopened"
        if self.closed_by_leader:
            return "closed by a leader"
        return "open"

    def date_status(self) -> str:
        day = day_date(self.cog.svs_conn, self.guild_id, self.appointment_type, self.state.battle_saturday)
        number = day_number(self.cog.svs_conn, self.guild_id, self.appointment_type)
        if day:
            return date_text(day)
        return f"Day {number}" if number else "not set, pick it from the list below"

    def header(self) -> str:
        applied, assigned, drafts = day_counts(self.cog.svs_conn, self.guild_id, self.appointment_type)
        lines = [f"**Date:** {self.date_status()}",
                 f"**Mode:** {SIGNUP_MODE_LABELS[self.state.mode]} · **Sign-ups:** {self.status_text()}"]
        if self.state.mode == "apply":
            lines.append(f"**Applied:** {applied} · **Assigned:** {assigned} · **In the draft:** {drafts}")
        else:
            lines.append(f"**Assigned:** {assigned}")
        return "\n".join(lines)

    def flagged_text(self) -> str | None:
        flagged = flagged_players(self.cog.svs_conn, self.guild_id, self.appointment_type)
        if not flagged:
            return None
        lines = [f"{theme.warnIcon} **Needs a new slot**", "These players lost their slot:"]
        shown = flagged[:MAX_FLAG_LINES]
        players = known_players(self.cog.svs_conn, self.cog.users_conn, [fid for fid, _ in shown])
        for fid, time in shown:
            name, tag = players[fid]
            lines.append(f"• {player_label(tag, name or UNKNOWN_NAME)}, was {time}")
        if len(flagged) > MAX_FLAG_LINES:
            lines.append(f"…and {len(flagged) - MAX_FLAG_LINES} more")
        return "\n".join(lines)

    def build_embed(self) -> discord.Embed:
        sections = [f"{theme.verifiedIcon} {self.notice}"] if self.notice else []
        sections.append(self.header())
        flagged = self.flagged_text()
        if flagged:
            sections.append(flagged)
        sections.append("\n".join(_help_line(self.button_key(key)) for row in self.keys for key in row))
        icon = getattr(theme, DAY_ICONS[self.appointment_type])
        return discord.Embed(title=f"{icon} {self.appointment_type} · Leaders", description="\n\n".join(sections),
                             color=theme.emColor1)

    async def reopen(self, interaction: discord.Interaction, notice: str | None = None):
        await self.cog.show_day(interaction, self.appointment_type, self.back, notice)

    async def applications_clicked(self, interaction: discord.Interaction):
        await self.cog.show_applications(interaction, self.appointment_type, self.reopen)

    async def suggest_clicked(self, interaction: discord.Interaction):
        replaced = unlocked_drafts(self.cog.svs_conn, self.guild_id, self.appointment_type)
        if not replaced:
            await self.cog.run_suggest(interaction, self.appointment_type, self.reopen)
            return
        await interaction.response.defer()
        view = SuggestConfirmView(self.cog, self.guild_id, self.appointment_type, interaction, self.reopen, replaced)
        await interaction.followup.send(embed=view.build_embed(), view=view, ephemeral=True)

    async def edit_clicked(self, interaction: discord.Interaction):
        await self.cog.show_edit_slots(interaction, self.appointment_type, self.reopen)

    async def fill_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(FillDayModal(self.cog, self.guild_id, self.appointment_type, self.back))

    async def publish_clicked(self, interaction: discord.Interaction):
        if self.cog.day_state(self.guild_id, self.appointment_type).mode != "apply":
            await self.reopen(interaction, PUBLISH_NEEDS_APPLY)
            return
        await interaction.response.defer()
        view = PublishConfirmView(self.cog, self.guild_id, self.appointment_type, interaction, self.back)
        await interaction.followup.send(embed=view.build_embed(), view=view, ephemeral=True)

    async def fields_clicked(self, interaction: discord.Interaction):
        await show_view(interaction, FieldsView(self.cog, self.guild_id, self.appointment_type, self.reopen))

    async def close_clicked(self, interaction: discord.Interaction):
        await self.set_closed(interaction, True)

    async def reopen_clicked(self, interaction: discord.Interaction):
        if self.cog.post().closed_by_time(self.guild_id, self.appointment_type):
            await self.reopen(interaction, f"The close time for {self.appointment_type} has passed, so sign-ups stay closed.")
            return
        await self.set_closed(interaction, False)

    async def set_closed(self, interaction: discord.Interaction, closing: bool):
        set_day_closed(self.cog.svs_conn, self.guild_id, self.appointment_type, closing)
        await self.reopen(interaction, f"Sign-ups for {self.appointment_type} are {'closed' if closing else 'open again'}.")
        await self.cog.post().refresh_days(self.guild_id, [self.appointment_type])


class FillDayModal(discord.ui.Modal):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, text: str = ""):
        super().__init__(title=f"Fill {appointment_type}", timeout=menu_timeout())
        self.cog, self.guild_id, self.appointment_type, self.back = cog, guild_id, appointment_type, back
        first = cog.post().day_slots(guild_id)[0]
        self.ids = discord.ui.TextInput(label=f"Player IDs, the first one at {first} UTC",
                                        style=discord.TextStyle.paragraph, max_length=FILL_LIMIT,
                                        default=text or None,
                                        placeholder="One per line, in slot order. Type - to leave a slot free.")
        self.add_item(self.ids)

    async def on_submit(self, interaction: discord.Interaction):
        text = self.ids.value
        placements, problems = plan_fill(self.cog.svs_conn, self.cog.users_conn, text, self.cog.post().day_slots(self.guild_id))
        if problems:
            await show_view(interaction, FillProblemsView(
                self.cog, self.guild_id, self.appointment_type, self.back, text, problems))
            return
        mode = self.cog.day_state(self.guild_id, self.appointment_type).mode
        current = board(self.cog.svs_conn, self.guild_id, self.appointment_type, mode)
        if not current:
            notice = await self.cog.fill_day(self.guild_id, interaction.user, self.appointment_type, placements)
            await self.cog.show_day(interaction, self.appointment_type, self.back, notice)
            return
        await interaction.response.defer()
        view = FillConfirmView(self.cog, self.guild_id, self.appointment_type, interaction, self.back, placements, current)
        await interaction.followup.send(embed=view.build_embed(), view=view, ephemeral=True)


class FillProblemsView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, text: str, problems: list[str]):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back, self.text, self.problems = appointment_type, back, text, problems
        self.add_button("Try Again", theme.retryIcon, self.try_again_clicked, 0)
        self.add_button("Back", theme.backIcon, self.back_clicked, 0, style=discord.ButtonStyle.primary)

    def build_embed(self) -> discord.Embed:
        lines = ["Nothing was changed. Please fix these entries and try again. "
                 "**Try Again** keeps the list you pasted.", "", *self.problems]
        return discord.Embed(title=f"{theme.warnIcon} Fill {self.appointment_type}", description=fit_lines(lines),
                             color=theme.emColor4)

    async def try_again_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(
            FillDayModal(self.cog, self.guild_id, self.appointment_type, self.back, self.text))

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.show_day(interaction, self.appointment_type, self.back)


class FillConfirmView(LeaderConfirmView):
    def __init__(self, cog, guild_id: int, appointment_type: str, parent: discord.Interaction, back,
                 placements: list[tuple[int, str]], current: dict[str, SlotEntry]):
        super().__init__(cog, parent, back, "Fill Day", discord.ButtonStyle.danger)
        self.guild_id = guild_id
        self.appointment_type, self.placements = appointment_type, placements
        new = dict(placements)
        self.removed = sum(1 for entry in current.values() if entry.fid not in new)
        self.moved = sum(1 for entry in current.values() if entry.fid in new and new[entry.fid] != entry.time)

    def build_embed(self) -> discord.Embed:
        lines = [f"This replaces the {self.appointment_type} schedule with the "
                 f"**{count_text(len(self.placements), 'player')}** from your list."]
        if self.removed:
            verb = "loses their" if self.removed == 1 else "lose their"
            lines.append(f"{count_text(self.removed, 'player')} on the day now {verb} slot.")
        if self.moved:
            lines.append(f"{count_text(self.moved, 'player')} {'moves' if self.moved == 1 else 'move'} to a new time.")
        lines.append("The public day post changes too, and the draft changes to match.")
        return discord.Embed(title=f"{theme.warnIcon} Fill {self.appointment_type}?", description="\n\n".join(lines),
                             color=theme.emColor1)

    async def confirm(self, interaction: discord.Interaction):
        await self.dismiss(interaction)
        notice = await self.cog.fill_day(self.guild_id, interaction.user, self.appointment_type, self.placements)
        await self.update_parent(LeaderDayView(self.cog, self.guild_id, self.appointment_type, self.back, notice),
                                 "Minister leaders: could not update the day screen after filling the day")


class PublishConfirmView(LeaderConfirmView):
    def __init__(self, cog, guild_id: int, appointment_type: str, parent: discord.Interaction, back):
        super().__init__(cog, parent, back, "Publish", discord.ButtonStyle.success)
        self.guild_id = guild_id
        self.appointment_type = appointment_type
        self.plan = publish_plan(cog.svs_conn, guild_id, appointment_type)

    def build_embed(self) -> discord.Embed:
        lines = [f"This puts **{count_text(len(self.plan.placements), 'player')}** from the draft into their slots "
                 f"on the public {self.appointment_type} post."]
        cleared, clashed = len(self.plan.cleared), len(self.plan.kept) + len(self.plan.flagged)
        if cleared:
            verb = "loses their" if cleared == 1 else "lose their"
            lines.append(f"{count_text(cleared, 'applicant')} without a draft slot {verb} published slot.")
        if clashed:
            has = "has a draft slot" if clashed == 1 else "have draft slots"
            lines.append(f"{count_text(clashed, 'player')} {has} that a leader already gave to someone else. "
                         "They keep their old slot when it is still free. Otherwise they are listed under "
                         "Needs a new slot.")
        return discord.Embed(title=f"{theme.warnIcon} Publish {self.appointment_type}?", description="\n\n".join(lines),
                             color=theme.emColor1)

    async def confirm(self, interaction: discord.Interaction):
        await self.dismiss(interaction)
        if self.cog.day_state(self.guild_id, self.appointment_type).mode != "apply":
            await self.show_parent(PUBLISH_NEEDS_APPLY)
            return
        plan = apply_publish(self.cog.svs_conn, self.guild_id, self.appointment_type, self.cog.users_conn)
        placed = len(plan.placements)
        await self.show_parent(f"Published. The day post now shows {count_text(placed, 'player')} from the draft.")
        await self.cog.after_publish(self.guild_id, interaction.user, self.appointment_type, plan)

    async def show_parent(self, notice: str):
        await self.update_parent(LeaderDayView(self.cog, self.guild_id, self.appointment_type, self.back, notice),
                                 "Minister leaders: could not update the day screen after publishing")


class SuggestConfirmView(LeaderConfirmView):
    def __init__(self, cog, guild_id: int, appointment_type: str, parent: discord.Interaction, back, replaced: int):
        super().__init__(cog, parent, back, "Suggest", discord.ButtonStyle.success)
        self.guild_id = guild_id
        self.appointment_type, self.replaced = appointment_type, replaced

    def build_embed(self) -> discord.Embed:
        slots = "draft slot that isn't" if self.replaced == 1 else "draft slots that aren't"
        text = (f"This replaces {self.replaced} {slots} locked. Locked slots stay as they are. "
                "Nothing changes on the public day post until you tap **Publish**.")
        return discord.Embed(title=f"{theme.warnIcon} Suggest a new schedule for {self.appointment_type}?",
                             description=text, color=theme.emColor1)

    async def confirm(self, interaction: discord.Interaction):
        await self.dismiss(interaction)
        didnt_fit = suggest_draft(self.cog.svs_conn, self.guild_id, self.appointment_type, self.cog.post().day_slots(self.guild_id))[1]
        await self.update_parent(SuggestView(self.cog, self.guild_id, self.appointment_type, self.back, didnt_fit),
                                 "Minister leaders: could not update the day screen after suggesting")


def cycle_notice(name: str, archive_id: int | None) -> str:
    if archive_id is None:
        return "New cycle started. There were no bookings to save, so the day posts were only cleared."
    return f"New cycle started. The schedule is saved in the Event Archive as **{name}** (archive {archive_id})."


class NewCycleConfirmView(LeaderConfirmView):
    def __init__(self, cog, guild_id: int, parent: discord.Interaction | None, back):
        super().__init__(cog, parent, back, "Start New Cycle", discord.ButtonStyle.danger)
        self.guild_id = guild_id
        now = utc_now()
        self.name = cog.archive().default_archive_name(guild_id, now)
        self.running = None if cog.finished_cycle(guild_id, now) else cog.post().battle_saturday(guild_id, now)

    def build_embed(self) -> discord.Embed:
        saved = (f"Saves the schedule to the Event Archive as **{self.name}**, then removes every booking and "
                 "application")
        if self.running is None:
            text = f"{saved} so sign-ups start fresh for the next {EVENT_NAME}."
        else:
            day = f"{self.running:%a} {self.running.day} {self.running:%b}"
            text = (f"The {EVENT_NAME} on {day} hasn't started yet.\n\n{saved}, so sign-ups for that "
                    f"{EVENT_NAME} start over.")
        return discord.Embed(title=f"{theme.warnIcon} Start a new cycle?", description=text, color=theme.emColor1)

    async def confirm(self, interaction: discord.Interaction):
        if not await self.cog.check_bot_admin(interaction):
            return
        await interaction.response.defer()
        archive_id, name = await self.cog.start_new_cycle(self.guild_id, interaction.user)
        if self.back is None:
            embed = discord.Embed(title=f"{theme.refreshIcon} Start New Cycle",
                                  description=f"{theme.verifiedIcon} {cycle_notice(name, archive_id)}",
                                  color=theme.emColor1)
            await interaction.edit_original_response(content=None, embed=embed, view=None)
            return
        await interaction.delete_original_response()
        await self.update_parent(LeaderDaysView(self.cog, self.guild_id, self.back, cycle_notice(name, archive_id)),
                                 "Minister leaders: could not update the panel screen after a new cycle")


class ApplicationsView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, page: int = 0, tag: str | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back, self.tag = appointment_type, back, tag
        self.applications = ranked_applications(cog.svs_conn, guild_id, cog.users_conn, appointment_type, tag)
        self.pages = max(1, -(-len(self.applications) // PAGE_SIZE))
        self.page = min(max(page, 0), self.pages - 1)
        self.tags = distinct_tags(cog.svs_conn, guild_id, appointment_type)
        self.tag_select = self.build_tag_select(self.tags)
        self.add_item(self.tag_select)
        self.add_button("Previous", theme.prevIcon, self.previous_clicked, 1, disabled=self.page == 0)
        self.add_button("Next", theme.nextIcon, self.next_clicked, 1, disabled=self.page >= self.pages - 1)
        self.add_button("Back", theme.backIcon, self.back_clicked, 1, style=discord.ButtonStyle.primary)

    def build_tag_select(self, tags: list[str]) -> discord.ui.Select:
        options = [discord.SelectOption(label="All", value=ALL_TAGS, default=self.tag is None)]
        options += [discord.SelectOption(label=tag, value=tag, default=tag == self.tag) for tag in tags[:MAX_TAG_OPTIONS]]
        select = discord.ui.Select(placeholder="Filter by alliance tag…", options=options, row=0)
        select.callback = self.tag_chosen
        return select

    def build_embed(self) -> discord.Embed:
        fields = get_fields(self.cog.svs_conn, self.guild_id, self.appointment_type)
        start = self.page * PAGE_SIZE
        lines = [application_line(start + index + 1, app, fields)
                 for index, app in enumerate(self.applications[start:start + PAGE_SIZE])]
        shown = f"tag {escape_markdown(self.tag)}" if self.tag else "all tags"
        header = [f"{count_text(len(self.applications), 'application')} · {shown} · page {self.page + 1} of {self.pages}"]
        if len(self.tags) > MAX_TAG_OPTIONS:
            header.append(f"The filter lists only the first {MAX_TAG_OPTIONS} tags in A to Z order.")
        if lines:
            body = lines
        elif self.tag:
            body = [f"No applications match the tag {escape_markdown(self.tag)}."]
        else:
            body = ["Nobody has applied yet."]
        return discord.Embed(title=f"{theme.listIcon} Applications · {self.appointment_type}",
                             description=fit_lines([*header, "", *body]), color=theme.emColor1)

    async def show(self, interaction: discord.Interaction, page: int, tag: str | None):
        await self.cog.show_applications(interaction, self.appointment_type, self.back, page, tag)

    async def tag_chosen(self, interaction: discord.Interaction):
        value = self.tag_select.values[0]
        await self.show(interaction, 0, None if value == ALL_TAGS else value)

    async def previous_clicked(self, interaction: discord.Interaction):
        await self.show(interaction, self.page - 1, self.tag)

    async def next_clicked(self, interaction: discord.Interaction):
        await self.show(interaction, self.page + 1, self.tag)


class SuggestView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, didnt_fit: list[int]):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back, self.didnt_fit = appointment_type, back, didnt_fit
        self.add_button("Back", theme.backIcon, self.back_clicked, 0, style=discord.ButtonStyle.primary)

    def draft_rows(self) -> list[tuple[str, int, int]]:
        rows = self.cog.svs_conn.execute(
            """SELECT draft_time, fid, locked FROM minister_applications
               WHERE guild_id = ? AND appointment_type = ? AND draft_time IS NOT NULL AND draft_time != ''
               ORDER BY draft_time""",
            (self.guild_id, self.appointment_type)).fetchall()
        return [row for row in rows if row[1] not in self.didnt_fit]

    def build_embed(self) -> discord.Embed:
        rows = self.draft_rows()
        players = known_players(self.cog.svs_conn, self.cog.users_conn, [*(fid for _, fid, _ in rows), *self.didnt_fit])

        def player(fid: int) -> str:
            name, tag = players[fid]
            return player_label(tag, name or UNKNOWN_NAME)
        drafts = [f"`{time}` {player(fid)}{' ' + theme.lockIcon if locked else ''}" for time, fid, locked in rows]
        lines = ["The draft is ready. Only leaders can see it until you tap **Publish** on the day screen.", "",
                 f"**Draft** ({len(drafts)})", *(drafts or ["Nobody could be placed."])]
        if self.didnt_fit:
            lines += ["", f"**Didn't fit** ({len(self.didnt_fit)})",
                      *(f"• {player(fid)}" for fid in self.didnt_fit)]
        return discord.Embed(title=f"{theme.wizardIcon} Suggested Schedule · {self.appointment_type}",
                             description=fit_lines(lines), color=theme.emColor1)


class TargetPickView(LeaderView):
    def __init__(self, cog, title: str, prompt: str, placeholder: str, targets: list[str], describe, picked, back,
                 block: int | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.title, self.prompt, self.placeholder, self.targets = title, prompt, placeholder, targets
        self.describe, self.picked, self.back = describe, picked, back
        blocks = slot_blocks(targets)
        self.block_select = block_select(blocks, block, lambda times: f"{len(times)} to pick",
                                         self.block_chosen, only_used=True)
        self.add_item(self.block_select)
        if block is not None:
            self.target_select = discord.ui.Select(
                placeholder=placeholder, row=1,
                options=[discord.SelectOption(label=describe(time)[:100], value=time) for time in blocks[block]])
            self.target_select.callback = self.target_chosen
            self.add_item(self.target_select)
        self.add_button("Back", theme.backIcon, self.back_clicked, 2, style=discord.ButtonStyle.primary)

    def build_embed(self) -> discord.Embed:
        return discord.Embed(title=self.title, description=self.prompt, color=theme.emColor1)

    async def block_chosen(self, interaction: discord.Interaction):
        await show_view(interaction, TargetPickView(
            self.cog, self.title, self.prompt, self.placeholder, self.targets, self.describe, self.picked, self.back,
            block=int(self.block_select.values[0])))

    async def target_chosen(self, interaction: discord.Interaction):
        await self.picked(interaction, self.target_select.values[0])


EDIT_HELP = {
    "Move": "Give the picked player a free time.",
    "Swap": "Swap the picked player with another booked player.",
    "Remove": "Take the picked player off this day.",
    "Lock": "Keep this player's slot when you run Suggest Schedule again.",
    "Unlock": "Let Suggest Schedule change this player's slot again.",
    "Add Player": "Book the picked free time for a player by ID, also for players who aren't on Discord.",
    "Move Discord Link": "Link a player ID to a different Discord account.",
    "Back": "Returns to the day screen.",
}
EDIT_ICONS = {"Move": "timeIcon", "Swap": "transferIcon", "Remove": "trashIcon", "Lock": "lockIcon",
              "Unlock": "lockIcon", "Add Player": "addIcon", "Move Discord Link": "linkIcon", "Back": "backIcon"}
APPLY_EDIT_NOTE = "Published slots change on the day post right away. Draft slots stay hidden until **Publish**."
DIRECT_EDIT_NOTE = "Changes go straight onto the public day post."


class EditSlotsView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back, block: int | None = None, time: str | None = None,
                 notice: str | None = None):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back, self.block, self.time, self.notice = appointment_type, back, block, time, notice
        self.mode = cog.day_state(guild_id, appointment_type).mode
        self.entries = board(cog.svs_conn, guild_id, appointment_type, self.mode)
        self.players = known_players(cog.svs_conn, cog.users_conn, [entry.fid for entry in self.entries.values()])
        self.booked_tags = dict(cog.svs_conn.execute(
            "SELECT fid, alliance_tag FROM appointments WHERE guild_id = ? AND appointment_type = ?",
            (guild_id, appointment_type)).fetchall())
        self.slots = cog.post().day_slots(guild_id)
        blocks = slot_blocks(self.slots)
        self.block_select = block_select(blocks, block, self.booked_count, self.block_chosen, only_used=False)
        self.add_item(self.block_select)
        if block is not None:
            self.slot_select = discord.ui.Select(placeholder="Pick a slot…", row=1, options=[
                discord.SelectOption(label=self.slot_text(slot)[:100], value=slot, default=slot == time)
                for slot in blocks[block]])
            self.slot_select.callback = self.slot_chosen
            self.add_item(self.slot_select)
        self.entry = self.entries.get(time) if time else None
        self.labels = [*self.action_labels(), "Move Discord Link", "Back"]
        for row, labels in enumerate(balanced_rows(self.labels, EDIT_BUTTONS_PER_ROW), start=2):
            for label in labels:
                self.add_edit_button(label, row)

    def booked_count(self, block: list[str]) -> str:
        return f"{sum(1 for slot in block if slot in self.entries)} booked"

    def action_labels(self) -> list[str]:
        if self.entry is not None:
            lock = ["Unlock" if self.entry.locked else "Lock"] if self.entry.applicant else []
            return ["Move", "Swap", "Remove", *lock]
        return ["Add Player"] if self.time else []

    def add_edit_button(self, label: str, row: int):
        callback = getattr(self, label.lower().replace(" ", "_") + "_clicked")
        style = discord.ButtonStyle.primary if label == "Back" else discord.ButtonStyle.secondary
        nothing_to_pick = (label == "Move" and all(slot in self.entries for slot in self.slots)) or (
            label == "Swap" and len(self.entries) < 2)
        self.add_button(label, getattr(theme, EDIT_ICONS[label]), callback, row, style=style, disabled=nothing_to_pick)

    def known(self, fid: int) -> tuple[str | None, str | None]:
        if fid not in self.players:
            self.players.update(known_players(self.cog.svs_conn, self.cog.users_conn, [fid]))
        return self.players[fid]

    def entry_name(self, entry: SlotEntry) -> str:
        return plain_label(self.entry_tag(entry), self.known(entry.fid)[0] or UNKNOWN_NAME)

    def entry_tag(self, entry: SlotEntry) -> str | None:
        if not entry.draft and self.booked_tags.get(entry.fid):
            return self.booked_tags[entry.fid]
        return self.known(entry.fid)[1]

    def slot_text(self, slot: str) -> str:
        entry = self.entries.get(slot)
        if entry is None:
            return f"{slot} · free"
        marks = (" · draft" if entry.draft else "") + (f" · {LOCK_MARK}" if entry.locked else "")
        return f"{slot} · {self.entry_name(entry)}{marks}"

    def build_embed(self) -> discord.Embed:
        lines = [self.notice, ""] if self.notice else []
        lines.append(APPLY_EDIT_NOTE if self.mode == "apply" else DIRECT_EDIT_NOTE)
        lines.append("")
        if self.block is None:
            lines.append(f"{count_text(len(self.entries), 'slot')} booked. Pick a six-hour block to see its slots.")
        else:
            lines += [f"`{self.slot_text(slot)}`" for slot in slot_blocks(self.slots)[self.block]]
        lines.append("")
        lines += [f"{getattr(theme, EDIT_ICONS[label])} **{label}**\n└ {EDIT_HELP[label]}" for label in self.labels]
        return discord.Embed(title=f"{theme.editListIcon} Edit Slots · {self.appointment_type}",
                             description=fit_lines(lines), color=theme.emColor1)

    async def show(self, interaction: discord.Interaction, block: int | None, time: str | None,
                   notice: str | None = None):
        await self.cog.show_edit_slots(interaction, self.appointment_type, self.back, block, time, notice)

    async def block_chosen(self, interaction: discord.Interaction):
        await self.show(interaction, int(self.block_select.values[0]), None)

    async def slot_chosen(self, interaction: discord.Interaction):
        await self.show(interaction, self.block, self.slot_select.values[0])

    async def reopen(self, interaction: discord.Interaction):
        await self.show(interaction, self.block, self.time)

    def still_there(self) -> SlotEntry | None:
        current = board(self.cog.svs_conn, self.guild_id, self.appointment_type, self.mode).get(self.time)
        return current if current == self.entry else None

    async def stale(self, interaction: discord.Interaction):
        await self.show(interaction, self.block, None,
                        f"{theme.warnIcon} That slot changed in the meantime. Please pick it again.")

    async def change_done(self, interaction: discord.Interaction, changes, time: str | None, notice: str,
                          placed: list[tuple[int, str, str]] = ()):
        block = block_of(time) if time else self.block
        lines = [f"{theme.verifiedIcon} {notice}", *hours_warnings(self.cog.svs_conn, self.guild_id, self.appointment_type, list(placed))]
        await self.show(interaction, block, time, "\n".join(lines))
        await self.cog.apply_changes(self.guild_id, interaction.user, self.appointment_type, changes)

    async def move_clicked(self, interaction: discord.Interaction):
        free = [slot for slot in self.slots if slot not in self.entries]
        view = TargetPickView(self.cog, f"{theme.timeIcon} Move {self.entry_name(self.entry)}",
                              "Pick a six-hour block, then the new time. All times are in UTC.",
                              "Pick a new time…", free, lambda time: f"{time} UTC", self.move_to, self.reopen)
        await show_view(interaction, view)

    async def move_to(self, interaction: discord.Interaction, time: str):
        entry = self.still_there()
        if entry is None or time in board(self.cog.svs_conn, self.guild_id, self.appointment_type, self.mode):
            await self.stale(interaction)
            return
        try:
            changes = move_entry(self.cog.svs_conn, self.guild_id, self.appointment_type, entry, time)
        except SlotTaken:
            await self.stale(interaction)
            return
        name = self.entry_name(entry)
        await self.change_done(interaction, changes, time, f"Moved {name} to {time}.", [(entry.fid, name, time)])

    async def swap_clicked(self, interaction: discord.Interaction):
        others = [slot for slot in sorted(self.entries) if slot != self.time]
        view = TargetPickView(self.cog, f"{theme.transferIcon} Swap {self.entry_name(self.entry)}",
                              "Pick a six-hour block, then the player to swap with.", "Pick a player to swap with…",
                              others, self.slot_text, self.swap_with, self.reopen)
        await show_view(interaction, view)

    async def swap_with(self, interaction: discord.Interaction, time: str):
        entry = self.still_there()
        other = board(self.cog.svs_conn, self.guild_id, self.appointment_type, self.mode).get(time)
        if entry is None or other is None or other != self.entries.get(time):
            await self.stale(interaction)
            return
        try:
            changes = swap_entries(self.cog.svs_conn, self.guild_id, self.appointment_type, entry, other)
        except SlotTaken:
            await self.stale(interaction)
            return
        name, other_name = self.entry_name(entry), self.entry_name(other)
        placed = [(entry.fid, name, other.time), (other.fid, other_name, entry.time)]
        await self.change_done(interaction, changes, entry.time, f"Swapped {name} and {other_name}.", placed)

    async def remove_clicked(self, interaction: discord.Interaction):
        entry = self.still_there()
        if entry is None:
            await self.stale(interaction)
            return
        changes = remove_entry(self.cog.svs_conn, self.guild_id, self.appointment_type, entry)
        self.booked_tags.pop(entry.fid, None)  # the booking is gone, so its tag no longer names the player
        await self.change_done(interaction, changes, None, f"Removed {self.entry_name(entry)} from {entry.time}.")

    async def lock_clicked(self, interaction: discord.Interaction):
        entry = self.still_there()
        if entry is None:
            await self.stale(interaction)
            return
        locked = toggle_lock(self.cog.svs_conn, self.guild_id, self.appointment_type, entry.fid)
        state = "locked, so Suggest Schedule keeps it" if locked else "unlocked"
        await self.show(interaction, self.block, self.time, f"{theme.verifiedIcon} The slot at {self.time} is {state}.")

    unlock_clicked = lock_clicked

    async def add_player_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(AddPlayerModal(self))

    async def move_discord_link_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(MoveLinkModal(self))


def parse_discord_id(text: str) -> int | None:
    text = text.strip()
    return int(text) if text.isascii() and text.isdigit() and len(text) in DISCORD_ID_LENGTHS else None


async def discord_account_exists(interaction: discord.Interaction, discord_id: int) -> bool:
    if interaction.guild is not None and interaction.guild.get_member(discord_id) is not None:
        return True
    try:
        await interaction.client.fetch_user(discord_id)
    except discord.NotFound:
        return False
    return True


def added_notice(name: str, time: str, changes: list) -> str:
    if not changes:
        return f"{name} is in the draft at {time}."
    old_time = changes[0].old_time
    if old_time and old_time != time:
        return f"{name} moved from {old_time} to {time}."
    return f"{name} is booked at {time}."


class AddPlayerModal(discord.ui.Modal):
    def __init__(self, parent: EditSlotsView):
        super().__init__(title=f"Add Player at {parent.time}", timeout=menu_timeout())
        self.parent = parent
        self.player_id = discord.ui.TextInput(label="Player ID", placeholder="The player's in-game ID", max_length=20)
        self.name_input = discord.ui.TextInput(label="In-game name", required=False, max_length=32,
                                               placeholder="Needed when the bot doesn't know this ID yet")
        self.tag_input = discord.ui.TextInput(label="Alliance tag", required=False, max_length=12,
                                              placeholder="3 letters or digits. Leave empty to keep their last tag")
        for text_input in (self.player_id, self.name_input, self.tag_input):
            self.add_item(text_input)

    def check(self, fid: int | None) -> tuple[str | None, str | None, str | None]:
        conn, users_conn = self.parent.cog.svs_conn, self.parent.cog.users_conn
        if fid is None:
            return None, None, "Please enter the player ID as a number."
        typed_name = self.name_input.value.strip() or None
        if not (typed_name or player_name(conn, users_conn, fid)):
            return None, None, "The bot doesn't know this ID yet. Please type the in-game name too."
        try:
            tag = booking_tag(conn, fid, self.tag_input.value)
        except ValueError:
            return None, None, TAG_INVALID
        if tag is None:
            return None, None, "The bot has no alliance tag for this player yet. Please type it too."
        return typed_name, tag, None

    async def on_submit(self, interaction: discord.Interaction):
        parent, fid = self.parent, parse_player_id(self.player_id.value)
        typed_name, tag, problem = self.check(fid)
        if problem is None and parent.time in board(parent.cog.svs_conn, parent.guild_id, parent.appointment_type, parent.mode):
            problem = f"{parent.time} was just taken. Please pick another time."
        if problem is not None:
            await parent.show(interaction, parent.block, parent.time, f"{theme.warnIcon} {problem}")
            return
        conn = parent.cog.svs_conn
        upsert_player(conn, fid, nickname=typed_name, alliance_tag=tag, added_by_leader=True)
        changes = leader_book(conn, parent.guild_id, parent.cog.users_conn, parent.appointment_type, fid, parent.time,
                              parent.mode, tag)
        if changes is None:
            await parent.show(interaction, parent.block, parent.time,
                              f"{theme.warnIcon} {parent.time} is already taken on the day post.")
            return
        name = player_label(tag, player_name(conn, parent.cog.users_conn, fid) or UNKNOWN_NAME)
        await parent.change_done(interaction, changes, parent.time, added_notice(name, parent.time, changes),
                                 [(fid, name, parent.time)])


class MoveLinkModal(discord.ui.Modal):
    def __init__(self, parent: EditSlotsView):
        super().__init__(title="Move Discord Link", timeout=menu_timeout())
        self.parent = parent
        picked = str(parent.entry.fid) if parent.entry is not None else None
        self.player_id = discord.ui.TextInput(label="Player ID", placeholder="The player's in-game ID", max_length=20,
                                              default=picked)
        self.discord_id = discord.ui.TextInput(label="New Discord user ID", max_length=20,
                                               placeholder="A long number, not the username")
        self.add_item(self.player_id)
        self.add_item(self.discord_id)

    async def on_submit(self, interaction: discord.Interaction):
        parent = self.parent
        fid, discord_id = parse_player_id(self.player_id.value), parse_discord_id(self.discord_id.value)
        if fid is None or discord_id is None:
            notice = (f"{theme.warnIcon} Please enter the player ID as a number and the Discord user ID "
                      "as the 17 to 20 digit number Discord shows.")
            await parent.show(interaction, parent.block, parent.time, notice)
            return
        if not await discord_account_exists(interaction, discord_id):
            notice = f"{theme.warnIcon} No Discord account has the ID {discord_id}. Please check the number."
            await parent.show(interaction, parent.block, parent.time, notice)
            return
        previous = player_for_discord(parent.cog.svs_conn, discord_id)
        guild = getattr(interaction, "guild", None)
        server_id = getattr(guild, "id", None) if guild is not None else getattr(interaction, "guild_id", None)
        result = set_discord_user(
            parent.cog.users_conn, fid, discord_id, server_id,
            replace=True, svs_conn=parent.cog.svs_conn, create_signup=True,
        )
        if result == ALREADY:
            notice = f"{theme.verifiedIcon} Player {fid} is already linked to <@{discord_id}>."
            await parent.show(interaction, parent.block, parent.time, notice)
            return
        notice = f"{theme.verifiedIcon} Player {fid} is now linked to <@{discord_id}>."
        if previous is not None and previous != fid:
            notice += f" That account was linked to player {previous} before, and that link is removed."
        await parent.show(interaction, parent.block, parent.time, notice)
        await parent.cog.log_link_move(parent.guild_id, interaction.user, fid, discord_id, previous)


def clean_label(text: str) -> str:
    label = text.strip()
    if not label:
        raise ValueError("Please type a name for the field.")
    if len(label) > LABEL_LIMIT:
        raise ValueError(f"Field names can be at most {LABEL_LIMIT} characters.")
    return label


def _has_label(fields: list[dict], label: str) -> bool:
    return any(field["label"].lower() == label.lower() for field in fields)


def add_field(fields: list[dict], label: str, hint: str) -> list[dict]:
    if len(fields) >= MAX_FIELDS:
        raise ValueError(f"A day can have at most {MAX_FIELDS} fields.")
    if _has_label(fields, label):
        raise ValueError(f"{label} is already on this day.")
    return [*fields, {"label": label, "hint": hint, "rank_by": 0}]


def set_rank_by(fields: list[dict], label: str) -> list[dict]:
    return [{**field, "rank_by": int(field["label"] == label)} for field in fields]


def remove_field(fields: list[dict], label: str) -> list[dict]:
    left = [field for field in fields if field["label"] != label]
    if left and not any(field["rank_by"] for field in left):
        left = set_rank_by(left, left[0]["label"])
    return left


def _field_line(field: dict) -> str:
    hint = f" ({field['hint']})" if field["hint"] else ""
    rank = f" {theme.starIcon} ranks players" if field["rank_by"] else ""
    return f"• **{field['label']}**{hint}{rank}"


class CustomFieldModal(discord.ui.Modal):
    def __init__(self, parent: "FieldsView"):
        super().__init__(title="Add Custom Field", timeout=menu_timeout())
        self.parent = parent
        self.label_input = discord.ui.TextInput(label="Field name", placeholder="For example Gems", max_length=LABEL_LIMIT)
        self.hint_input = discord.ui.TextInput(
            label="Hint (optional)", placeholder="For example days or count", required=False, max_length=HINT_LIMIT)
        self.add_item(self.label_input)
        self.add_item(self.hint_input)

    async def on_submit(self, interaction: discord.Interaction):
        await self.parent.apply(interaction, lambda fields: add_field(
            fields, clean_label(self.label_input.value), self.hint_input.value.strip()))


class FieldPickView(LeaderView):
    def __init__(self, parent: "FieldsView", placeholder: str, labels: list[str], picked):
        super().__init__(parent.cog, timeout=menu_timeout())
        self.parent, self.picked = parent, picked
        select = discord.ui.Select(placeholder=placeholder, options=[discord.SelectOption(label=l) for l in labels], row=0)
        select.callback = self.choose
        self.add_item(select)

    async def choose(self, interaction: discord.Interaction):
        label = interaction.data["values"][0]
        await self.parent.apply(interaction, lambda fields: self.picked(fields, label))

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=1)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.parent.show(interaction)


class FieldsView(LeaderView):
    def __init__(self, cog, guild_id: int, appointment_type: str, back):
        super().__init__(cog, timeout=menu_timeout())
        self.guild_id = guild_id
        self.appointment_type, self.back = appointment_type, back
        self.notice = ""
        self.fields = get_fields(cog.svs_conn, guild_id, appointment_type)
        self.advanced = advanced_scoring(cog.svs_conn, guild_id, appointment_type)
        full = len(self.fields) >= MAX_FIELDS or self.advanced
        self.add_button("Add Preset", theme.addIcon, self.add_preset, 0, disabled=full or not self.unused_presets())
        self.add_button("Add Custom", theme.editListIcon, self.add_custom, 0, disabled=full)
        self.add_button("Remove", theme.deleteIcon, self.remove, 0, disabled=self.advanced)
        self.add_button("Rank By", theme.starIcon, self.rank_by, 1, disabled=self.advanced)
        if appointment_type == ADVANCED_DAY:
            self.add_button(f"Advanced Scoring: {'On' if self.advanced else 'Off'}", theme.chartIcon,
                            self.toggle_advanced, 1,
                            style=discord.ButtonStyle.success if self.advanced else discord.ButtonStyle.secondary)
        self.add_button("Back", theme.backIcon, self.back_clicked, 1, style=discord.ButtonStyle.primary)

    def unused_presets(self) -> list[str]:
        return [preset for preset in FIELD_PRESETS if not _has_label(self.fields, preset)]

    def build_embed(self) -> discord.Embed:
        lines = "\n".join(_field_line(field) for field in self.fields)
        notice = f"{theme.warnIcon} {self.notice}\n\n" if self.notice else ""
        shows_toggle = self.appointment_type == ADVANCED_DAY and not self.advanced
        help_text = FIELDS_HELP + (ADVANCED_HELP if shows_toggle else "") + BACK_HELP
        if self.advanced:
            help_text = BACK_HELP
        intro = f"Players fill in the numbers below when they apply for **{self.appointment_type}**."
        if self.advanced:
            intro += f" {ADVANCED_ON}"
        else:
            intro += f" You can have up to {MAX_FIELDS}."
        description = f"{notice}{intro}\n\n{lines}\n\n{help_text}"

        return discord.Embed(title=f"{theme.editListIcon} Fields for {self.appointment_type}",
                             description=description, color=theme.emColor1)

    async def show(self, interaction: discord.Interaction):
        view = FieldsView(self.cog, self.guild_id, self.appointment_type, self.back)
        view.notice = self.notice
        await show_view(interaction, view)

    async def apply(self, interaction: discord.Interaction, change):
        self.notice = ""
        try:
            set_fields(self.cog.svs_conn, self.guild_id, self.appointment_type, change(self.fields))
        except ValueError as error:
            self.notice = str(error)
        await self.show(interaction)

    async def pick(self, interaction: discord.Interaction, placeholder: str, labels: list[str], picked):
        view = FieldPickView(self, placeholder, labels, picked)
        await interaction.response.edit_message(content=None, embed=self.build_embed(), view=view)

    async def add_preset(self, interaction: discord.Interaction):
        await self.pick(interaction, "Pick a field to add…", self.unused_presets(),
                        lambda fields, label: add_field(fields, label, preset_hint(label)))

    async def add_custom(self, interaction: discord.Interaction):
        await interaction.response.send_modal(CustomFieldModal(self))

    async def remove(self, interaction: discord.Interaction):
        await self.pick(interaction, "Pick a field to remove…", [f["label"] for f in self.fields], remove_field)

    async def rank_by(self, interaction: discord.Interaction):
        await self.pick(interaction, "Pick the field that ranks players…", [f["label"] for f in self.fields], set_rank_by)

    async def toggle_advanced(self, interaction: discord.Interaction):
        set_advanced_scoring(self.cog.svs_conn, self.guild_id, not self.advanced)
        self.notice = ""
        await self.show(interaction)


class MinisterLeaders(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.panel_lock = asyncio.Lock()
        self.startup_refresh = None
        self.closed_seen: dict[tuple[int, str], bool] = {}
        self.panel_problem = WarnOnce("Minister leaders: {detail}",
                                      "Minister leaders: the leaders' panel can be posted again")

    @property
    def svs_conn(self) -> sqlite3.Connection:
        return self.post().svs_conn

    @property
    def users_conn(self) -> sqlite3.Connection:
        return self.post().users_conn

    async def cog_load(self):
        self.bot.add_view(LeadersPanelView(self, sheet=True))
        for message_id in reference_ids(self.svs_conn, PANEL_CONTEXT):
            self.bot.add_view(LeadersPanelView(self, sheet=True), message_id=message_id)
        self.startup_refresh = asyncio.create_task(self.refresh_when_ready())
        self.cycle_loop.start()

    async def cog_unload(self):
        if self.startup_refresh is not None:
            self.startup_refresh.cancel()
        self.cycle_loop.cancel()

    def post(self):
        return self.bot.get_cog("MinisterPost")

    def archive(self):
        return self.bot.get_cog("MinisterArchive")

    def sheet(self):
        return self.bot.get_cog("MinisterSheet")

    def day_state(self, guild_id: int, appointment_type: str, now: datetime | None = None):
        return self.post().day_state(guild_id, appointment_type, now)

    def finished_cycle(self, guild_id: int, now: datetime | None = None) -> date | None:
        now = now or utc_now()
        anchor = self.post().battle_saturday(guild_id, now)
        return anchor if anchor is not None and battle_started(anchor, now) else None

    async def start_new_cycle(self, guild_id: int, actor, now: datetime | None = None,
                              saved: tuple[int, str] | None = None) -> tuple[int | None, str]:
        async with CYCLE_LOCK:
            return await self.run_new_cycle(guild_id, actor, now or utc_now(), saved)

    async def run_new_cycle(self, guild_id: int, actor, now: datetime, saved: tuple[int, str] | None
                            ) -> tuple[int | None, str]:
        post, archive = self.post(), self.archive()
        anchor = post.battle_saturday(guild_id, now)
        finished = self.finished_cycle(guild_id, now)
        upcoming = following_cycle(finished, now, lambda when: post.upcoming_saturday(guild_id, when)) if finished else anchor
        archive_id, name = saved or (None, archive.default_archive_name(guild_id, now))
        fresh = saved is None and archive.appointment_count(guild_id) > 0
        archive_as = (name, actor.id, actor.display_name) if fresh else None
        created, cleared = new_cycle(self.svs_conn, self.users_conn, guild_id, finished, upcoming, now, archive_as)
        archive_id = created if fresh else archive_id
        if fresh:
            await archive.log_archive(guild_id, actor, archive_id, name)
        if archive_id is not None or cleared:
            await archive.announce_clear(guild_id, actor, archive_id, cleared)
        await self.refresh_cycle_posts(guild_id, now)
        return archive_id, name

    @tasks.loop(minutes=CYCLE_CHECK_MINUTES)
    async def cycle_loop(self):
        await self.cycle_tick(utc_now())

    @cycle_loop.before_loop
    async def before_cycle_loop(self):
        await self.bot.wait_until_ready()

    async def cycle_tick(self, now: datetime):
        for guild_id in configured_guilds(self.svs_conn):
            try:
                await self.archive_when_due(guild_id, now)
                await self.refresh_flipped_posts(guild_id, now)
                if self.panel_missing(guild_id):
                    await self.refresh_panel(guild_id)
            except (discord.HTTPException, asyncio.TimeoutError) as e:
                logger.warning(f"Minister leaders: the cycle check hit a Discord problem, it runs again in "
                               f"{CYCLE_CHECK_MINUTES} minutes: {e}")
            except Exception as e:
                logger.error(f"Minister leaders: the cycle check failed: {type(e).__name__}: {e}")

    async def archive_when_due(self, guild_id: int, now: datetime):
        if get_setting(self.svs_conn, guild_id, "archive_mode") != "automatic":
            return
        async with CYCLE_LOCK:
            if archive_due(self.svs_conn, guild_id, now) is not None:
                await self.run_new_cycle(guild_id, AUTOMATIC_ACTOR, now, None)

    def closed_states(self, guild_id: int, now: datetime) -> dict[str, bool]:
        return {day: self.day_state(guild_id, day, now).closed for day in DAYS}

    async def refresh_flipped_posts(self, guild_id: int, now: datetime):
        states = self.closed_states(guild_id, now)
        flipped = [day for day, closed in states.items() if self.closed_seen.get((guild_id, day), closed) != closed]
        for day, closed in states.items():
            self.closed_seen[(guild_id, day)] = closed
        await self.post().refresh_days(guild_id, flipped)

    async def refresh_cycle_posts(self, guild_id: int, now: datetime):
        await self.post().refresh_days(guild_id, DAYS)
        for day, closed in self.closed_states(guild_id, now).items():
            self.closed_seen[(guild_id, day)] = closed
        await self.refresh_panel(guild_id)

    async def check_leader(self, interaction: discord.Interaction) -> bool:
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return False
        if is_leader(interaction.user, self.svs_conn, interaction.guild.id):
            return True
        embed = discord.Embed(title=f"{theme.deniedIcon} Leaders only", description=f"{LEADERS_ONLY}.",
                              color=theme.emColor2)
        await interaction.response.send_message(embed=embed, ephemeral=True)
        return False

    async def check_bot_admin(self, interaction: discord.Interaction) -> bool:
        if is_bot_admin(interaction.user):
            return True
        embed = discord.Embed(title=f"{theme.deniedIcon} Bot admins only", description=BOT_ADMINS_ONLY,
                              color=theme.emColor2)
        await interaction.response.send_message(embed=embed, ephemeral=True)
        return False

    async def open_day_privately(self, interaction: discord.Interaction, appointment_type: str):
        view = LeaderDayView(self, interaction.guild.id, appointment_type, None)
        await interaction.response.send_message(embed=view.build_embed(), view=view, ephemeral=True)

    async def show_day(self, interaction: discord.Interaction, appointment_type: str, back, notice: str | None = None):
        await show_view(interaction, LeaderDayView(self, interaction.guild.id, appointment_type, back, notice))

    async def show_days(self, interaction: discord.Interaction, back):
        await show_view(interaction, LeaderDaysView(self, interaction.guild.id, back))

    async def show_applications(self, interaction: discord.Interaction, appointment_type: str, back, page: int = 0,
                                tag: str | None = None):
        await show_view(interaction, ApplicationsView(self, interaction.guild.id, appointment_type, back, page, tag))

    async def run_suggest(self, interaction: discord.Interaction, appointment_type: str, back):
        guild_id = interaction.guild.id
        didnt_fit = suggest_draft(self.svs_conn, guild_id, appointment_type, self.post().day_slots(guild_id))[1]
        await show_view(interaction, SuggestView(self, guild_id, appointment_type, back, didnt_fit))

    async def show_edit_slots(self, interaction: discord.Interaction, appointment_type: str, back,
                              block: int | None = None, time: str | None = None, notice: str | None = None):
        await show_view(interaction, EditSlotsView(
            self, interaction.guild.id, appointment_type, back, block, time, notice))

    async def apply_changes(self, guild_id: int, user, appointment_type: str, changes) -> None:
        post = self.post()
        for change in changes:
            await post.record_change(guild_id, user, appointment_type, change.fid,
                                     member_alliance(self.users_conn, change.fid),
                                     change.old_time, change.new_time, refresh=False)
        if changes:
            await post.refresh_days(guild_id, [appointment_type])

    async def log_link_move(self, guild_id: int, user, fid: int, discord_id: int, previous: int | None):
        schedule = self.bot.get_cog("MinisterSchedule")
        if schedule is not None:
            await schedule.log_change(guild_id, "discord_link", user, fid=fid,
                                      nickname=player_name(self.svs_conn, self.users_conn, fid),
                                      additional_data=json.dumps({"discord_id": discord_id, "previous_fid": previous}))
        post = self.post()
        lines = [post.log_line(fid), f"Now linked to <@{discord_id}>"]
        if previous is not None and previous != fid:
            lines.append(f"Removed from {post.log_line(previous)}")
        await post.send_log(guild_id, "Discord link moved", "\n".join(lines), user, "Changed by", "emColor1", fid)

    async def fill_day(self, guild_id: int, user, appointment_type: str, placements: list[tuple[int, str]]) -> str:
        changes = apply_fill(self.svs_conn, guild_id, self.users_conn, appointment_type, placements)
        post = self.post()
        for change in changes:
            await post.record_history(guild_id, user, appointment_type, change.fid,
                                      member_alliance(self.users_conn, change.fid),
                                      change.old_time, change.new_time)
        removed = [change.fid for change in changes if change.new_time is None]
        lines = [f"`{time}` {post.log_line(fid)}" for fid, time in placements]
        if removed:
            lines += ["", "**Lost their slot:**"] + [post.log_line(fid) for fid in removed]
        await post.send_log(guild_id, f"{appointment_type} filled from a list", fit_lines(lines), user, "Filled by",
                            "emColor3")
        await post.refresh_days(guild_id, [appointment_type])
        return self.fill_notice(guild_id, appointment_type, placements, len(removed))

    def fill_notice(self, guild_id: int, appointment_type: str, placements: list[tuple[int, str]], removed: int) -> str:
        notice = f"Filled {appointment_type} with {count_text(len(placements), 'player')}."
        if removed:
            notice += f" {count_text(removed, 'player')} lost their slot."
        players = known_players(self.svs_conn, self.users_conn, [fid for fid, _ in placements])
        placed = [(fid, player_label(players[fid][1], players[fid][0] or UNKNOWN_NAME), time) for fid, time in placements]
        warnings = hours_warnings(self.svs_conn, guild_id, appointment_type, placed)
        if len(warnings) > MAX_FLAG_LINES:
            warnings = warnings[:MAX_FLAG_LINES] + [f"…and {len(warnings) - MAX_FLAG_LINES} more outside their hours"]
        return "\n".join([notice, *warnings])

    async def after_publish(self, guild_id: int, user, appointment_type: str, plan):
        schedule = self.bot.get_cog("MinisterSchedule")
        if schedule is not None:
            await schedule.log_change(guild_id, "publish", user, appointment_type=appointment_type,
                                      additional_data=json.dumps({"placed": len(plan.placements),
                                                                  "clashes": len(plan.flagged)}))
        post = self.post()
        await post.send_log(guild_id, f"Schedule published for {appointment_type}",
                            fit_lines(self.publish_log_lines(plan)), user, "Published by", "emColor3")
        await post.refresh_days(guild_id, [appointment_type])

    def publish_log_lines(self, plan) -> list[str]:
        post = self.post()
        lines = [f"`{time}` {post.log_line(fid)}" for fid, time in sorted(plan.placements, key=lambda item: item[1])]
        lost = [fid for fid, _ in plan.flagged] + list(plan.cleared)
        if lost:
            lines += ["", "**Lost their slot:**"] + [post.log_line(fid) for fid in lost]
        return lines or ["Nobody was placed."]

    async def refresh_when_ready(self):
        await self.bot.wait_until_ready()
        for guild_id in configured_guilds(self.svs_conn):
            await self.refresh_panel(guild_id)

    def panel_missing(self, guild_id: int) -> bool:
        channel_id = get_setting(self.svs_conn, guild_id, "leaders_channel")
        post = self.post()
        return bool(channel_id) and (post.reference(guild_id, PANEL_CONTEXT) is None
                                     or str(post.reference(guild_id, PANEL_CHANNEL_CONTEXT)) != channel_id)

    @commands.Cog.listener()
    async def on_raw_message_delete(self, payload):
        guild_id = guild_for_reference(self.svs_conn, PANEL_CONTEXT, payload.message_id)
        if guild_id is not None:
            self.post().store_reference(guild_id, PANEL_CONTEXT, None)

    async def refresh_panel(self, guild_id: int) -> bool:
        channel_id = None
        try:
            channel_id = get_setting(self.svs_conn, guild_id, "leaders_channel")
            if not channel_id:
                return False
            channel = await self.post().find_channel(int(channel_id))
            if channel is None:
                self.panel_problem.note(f"leaders channel {channel_id} not found, panel not posted")
                return False
            async with self.panel_lock:
                await self.publish_panel(guild_id, channel)
            self.panel_problem.note(None)
            return True
        except discord.HTTPException as e:
            self.panel_problem.note(f"could not update the leaders' panel in channel {channel_id}: {e.status}")
        except Exception as e:
            logger.error(f"Minister leaders: leaders' panel update failed: {e}")
        return False

    async def remove_panel_setup(self, guild_id: int):
        post = self.post()
        async with self.panel_lock:
            message_id, channel_id = post.reference(guild_id, PANEL_CONTEXT), post.reference(guild_id, PANEL_CHANNEL_CONTEXT)
            if message_id is not None and channel_id is not None:
                await self.remove_panel(channel_id, message_id)
            set_setting(self.svs_conn, guild_id, "leaders_channel", None)
            post.store_reference(guild_id, PANEL_CONTEXT, None)
            post.store_reference(guild_id, PANEL_CHANNEL_CONTEXT, None)
        self.panel_problem.note(None)

    async def remove_panel(self, channel_id: int, message_id: int):
        channel = await self.post().find_channel(channel_id)
        if channel is None:
            return
        try:
            await channel.get_partial_message(message_id).delete()
        except discord.NotFound:
            pass
        except discord.HTTPException as e:
            logger.warning(f"Minister leaders: could not delete the old leaders' panel: {e}")

    async def publish_panel(self, guild_id: int, channel):
        post = self.post()
        sheet = bool(get_setting(self.svs_conn, guild_id, "sheet_url"))
        embed, view = panel_embed(sheet), LeadersPanelView(self, sheet)
        message_id, old_channel = post.reference(guild_id, PANEL_CONTEXT), post.reference(guild_id, PANEL_CHANNEL_CONTEXT)
        if message_id is not None and old_channel in (None, channel.id):
            try:
                await channel.get_partial_message(message_id).edit(content=None, embed=embed, view=view)
                post.store_reference(guild_id, PANEL_CHANNEL_CONTEXT, channel.id)
                return
            except discord.NotFound:
                logger.info("Minister leaders: the leaders' panel was deleted, posting it again")
            except discord.HTTPException as e:
                if e.status != 400:
                    raise
                logger.info("Minister leaders: the leaders' panel is from bot v3, posting it again")
                await self.remove_panel(channel.id, message_id)
        message = await channel.send(embed=embed, view=view)
        post.store_reference(guild_id, PANEL_CONTEXT, message.id)
        post.store_reference(guild_id, PANEL_CHANNEL_CONTEXT, channel.id)
        if message_id is not None and old_channel not in (None, channel.id):
            await self.remove_panel(old_channel, message_id)


async def setup(bot):
    await bot.add_cog(MinisterLeaders(bot))
