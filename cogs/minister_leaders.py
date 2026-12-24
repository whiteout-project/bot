import asyncio
import json
import logging
import sqlite3
from datetime import date, datetime

import discord
from discord.ext import commands, tasks
from discord.utils import escape_markdown

from . import ui_v2
from .bot_level_mapping import format_furnace_level
from .minister_archive import Actor
from .minister_post import (
    DAY_CODES, DAY_ICONS, UNKNOWN_NAME, WarnOnce, block_select, utc_now, window_text,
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
    SIGNUP_MODE_LABELS,
    _table_columns,
    advanced_scoring,
    amount_text,
    answer_text,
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
from .notification_fields import FieldForm, field
from .permission_handler import TIER_SERVER, PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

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
CUSTOM_FIELD = "__custom__"
MAX_FLAG_LINES = 10
TEXT_LIMIT = 3700  # a message holds 4000 characters
LOCK_MARK = "locked"
STAT_COLUMNS = ("furnace_lv", "power")
LABEL_LIMIT = 45
HINT_LIMIT = 40
ADVANCED_ON = f"Advanced Scoring ranks them by the {EVENT_NAME} points they will earn."
PANEL_INTRO = "Run minister sign-ups from here. Every button opens a screen only you can see."
APPLY_EDIT_NOTE = "Published slots change on the day post too. Draft slots stay hidden until you publish. "\
                  "Suggest Schedule never changes a locked slot."
DIRECT_EDIT_NOTE = "Changes go straight onto the public day post."
PUBLISH_NEEDS_APPLY = "Sign-ups aren't in Apply mode any more, so there is no draft to publish."
FILL_LIMIT = 4000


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
    details += [f"{escape_markdown(field['label'])} {answer_text(field['label'], app['values'][field['label']])}"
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


def fit_lines(lines: list[str], limit: int = TEXT_LIMIT) -> str:
    kept, size = [], 0
    for line in lines:
        size += len(line) + (1 if kept else 0)
        if size > limit:
            break
        kept.append(line)
    return "\n".join(kept)


def plain_label(tag: str | None, name: str) -> str:
    return f"[{tag}] {cut_name(name)}" if tag else cut_name(name)


class LeaderPage(ui_v2.MenuLayout):
    """A screen of the Leaders' Panel. Every click checks that the person is a leader."""

    def __init__(self, cog, guild_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.guild_id = cog, guild_id

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.cog.check_leader(interaction)


class LeaderConfirmPage(ui_v2.ConfirmPage):
    def __init__(self, cog, title: str, content: str, label: str, on_confirm, on_back, icon=None):
        super().__init__(title, content, label, on_confirm, on_back, icon=icon or theme.verifiedIcon)
        self.cog = cog

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.cog.check_leader(interaction)


def panel_entry(icon: str, name: str, description: str, callback, *, label: str = "Open",
                custom_id: str | None = None) -> discord.ui.Section:
    button = ui_v2.button(label, callback, style=discord.ButtonStyle.primary)
    if custom_id:
        button.custom_id = f"{PANEL_PREFIX}{custom_id}"
    return ui_v2.setting_row(icon, name, description, button)


class LeadersPanel(ui_v2.MenuLayout):
    """The panel in the leaders' channel. Everything it opens is a private message."""

    def __init__(self, cog, sheet: bool):
        super().__init__(timeout=None)
        self.cog = cog

        def opens_day(day: str):
            async def clicked(interaction: discord.Interaction):
                await cog.open_day_privately(interaction, day)
            return clicked
        self.show(
            ui_v2.header(theme.ministerIcon, "Leaders' Panel"),
            ui_v2.text(PANEL_INTRO),
            ui_v2.separator(),
            *(panel_entry(getattr(theme, DAY_ICONS[day]), day, "Applications, slots and sign-ups", opens_day(day),
                          custom_id=code) for day, code in DAY_CODES.items()),
            ui_v2.separator(),
            *cycle_entries(cog, None, sheet))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.cog.check_leader(interaction)


def cycle_entries(cog, back, sheet: bool) -> list[discord.ui.Section]:
    """Starting over and the Google Sheet. `back` is None on the panel in the leaders' channel."""
    def entry(icon, name, description, method, custom_id, label="Open"):
        async def clicked(interaction: discord.Interaction):
            await method(interaction, back)
        return panel_entry(icon, name, description, clicked, label=label, custom_id=None if back else custom_id)

    entries = [entry(theme.refreshIcon, "Start New Cycle", f"Archive this {EVENT_NAME} and clear every day. "
                     "For Global Admins and Server Admins", cog.show_new_cycle, "newcycle", "Start"),
               entry(theme.settingsIcon, "Sheet Settings", "Import sign-ups from a Google Form's response sheet",
                     cog.sheet_settings, "sheetsettings")]
    if sheet:
        entries += [entry(theme.importIcon, "Import Now", "Read the sheet before the next automatic import",
                          cog.sheet_import, "sheetimport", "Import"),
                    entry(theme.documentIcon, "Sheet Problems", "Rows that couldn't be imported, with the reason",
                          cog.sheet_problems, "sheet")]
    return entries


class LeaderDays(LeaderPage):
    """The Leaders' Panel inside the Minister Scheduling menu."""

    def __init__(self, cog, guild_id: int, back, notice: str = ""):
        super().__init__(cog, guild_id)
        self.back = back
        self.show(
            ui_v2.header(theme.ministerIcon, "Leaders' Panel"),
            ui_v2.text(notice or "Hand out the minister slots and run sign-ups."),
            ui_v2.separator(),
            *(panel_entry(getattr(theme, DAY_ICONS[day]), day, self.day_facts(day), self.opens_day(day)) for day in DAYS),
            ui_v2.separator(),
            *cycle_entries(cog, back, bool(get_setting(cog.svs_conn, guild_id, "sheet_url"))),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon)))

    def day_facts(self, day: str) -> str:
        state = self.cog.day_state(self.guild_id, day)
        applied, assigned, _ = day_counts(self.cog.svs_conn, self.guild_id, day)
        date = day_date(self.cog.svs_conn, self.guild_id, day, state.battle_saturday)
        facts = [date_text(date) if date else "No date yet", f"{assigned} booked"]
        if state.mode == "apply":
            facts.append(f"{applied} applied")
        if state.mode != "off":
            facts.append("sign-ups closed" if state.closed else "sign-ups open")
        return " · ".join(facts)

    def opens_day(self, day: str):
        async def reopen(interaction: discord.Interaction):
            await self.cog.show_days(interaction, self.back)

        async def clicked(interaction: discord.Interaction):
            await self.cog.show_day(interaction, day, reopen)
        return clicked


class LeaderDay(LeaderPage):
    """One minister day for the leaders. `back` is None when the panel in the leaders' channel opened it."""

    def __init__(self, cog, guild_id: int, day: str, back, notice: str = ""):
        super().__init__(cog, guild_id)
        self.day, self.back = day, back
        self.state = cog.day_state(guild_id, day)
        self.closed_by_leader = day in closed_days(cog.svs_conn, guild_id)
        self.closed_by_time = cog.post().closed_by_time(guild_id, day, self.state)
        blocks = [ui_v2.header(getattr(theme, DAY_ICONS[day]), f"{day} · Leaders")]
        if notice:
            blocks.append(ui_v2.text(f"{theme.verifiedIcon} {notice}"))
        blocks.append(ui_v2.text(self.facts()))
        flagged = self.flagged_text()
        if flagged:
            blocks.append(ui_v2.text(flagged))
        chosen = day_number(cog.svs_conn, guild_id, day)
        blocks += [ui_v2.separator(),
                   ui_v2.select("When is this day?", day_options(chosen, self.state.battle_saturday), self.date_picked),
                   *self.entries()]
        if back is not None:
            blocks += [ui_v2.separator(), ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon))]
        self.show(*blocks)

    def entries(self) -> list[discord.ui.Section]:
        apply, primary = self.state.mode == "apply", discord.ButtonStyle.primary
        rows = [ui_v2.open_row(theme.editListIcon, "Edit Slots", "Move, swap, add or remove players", self.edit_clicked),
                ui_v2.setting_row(theme.calendarIcon, "Fill Day", "Replace the whole day with a list of player IDs",
                                  ui_v2.button("Fill", self.fill_clicked, style=primary))]
        if apply:
            rows = [ui_v2.open_row(theme.listIcon, "Applications", "Everyone who applied, highest first",
                                   self.applications_clicked),
                    ui_v2.setting_row(theme.wizardIcon, "Suggest Schedule", "Fill the draft from the applications",
                                      ui_v2.button("Suggest", self.suggest_clicked, style=primary)),
                    *rows,
                    ui_v2.setting_row(theme.announceIcon, "Publish", "Put the draft on the public day post",
                                      ui_v2.button("Publish", self.publish_clicked, style=discord.ButtonStyle.success))]
        rows.append(ui_v2.open_row(theme.settingsIcon, "Fields", "What players fill in when they apply",
                                   self.fields_clicked))
        if self.state.mode != "off":
            rows.append(self.signups_row())
        return rows

    def signups_row(self) -> discord.ui.Section:
        if self.closed_by_time:
            text = "Closed, the close time has passed"
        elif self.closed_by_leader:
            text = "Closed by a leader"
        else:
            text = "Open until the close time"
        toggle = ui_v2.button("Reopen" if self.closed_by_leader else "Close", self.signups_clicked,
                              style=discord.ButtonStyle.primary, disabled=self.closed_by_time)
        return ui_v2.setting_row(theme.lockIcon, "Sign-ups", text, toggle)

    def facts(self) -> str:
        applied, assigned, drafts = day_counts(self.cog.svs_conn, self.guild_id, self.day)
        date = day_date(self.cog.svs_conn, self.guild_id, self.day, self.state.battle_saturday)
        number = day_number(self.cog.svs_conn, self.guild_id, self.day)
        when = date_text(date) if date else f"Day {number}" if number else "not set, pick it below"
        lines = [f"**Date:** {when}", f"**Mode:** {SIGNUP_MODE_LABELS[self.state.mode]}"]
        if self.state.mode == "apply":
            lines.append(f"**Applied:** {applied} · **Assigned:** {assigned} · **In the draft:** {drafts}")
        else:
            lines.append(f"**Assigned:** {assigned}")
        return "\n".join(lines)

    def flagged_text(self) -> str | None:
        flagged = flagged_players(self.cog.svs_conn, self.guild_id, self.day)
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

    async def date_picked(self, interaction: discord.Interaction):
        set_day_number(self.cog.svs_conn, self.guild_id, self.day, int(interaction.data["values"][0]))
        await self.reopen(interaction)
        await self.cog.post().refresh_days(self.guild_id, [self.day])

    async def reopen(self, interaction: discord.Interaction, notice: str = ""):
        await self.cog.show_day(interaction, self.day, self.back, notice)

    async def back_here(self, interaction: discord.Interaction):
        await self.reopen(interaction)

    async def applications_clicked(self, interaction: discord.Interaction):
        await ApplicationsPage(self.cog, self.guild_id, self.day, self.back_here).display(interaction)

    async def suggest_clicked(self, interaction: discord.Interaction):
        async def suggest(interaction):
            didnt_fit = suggest_draft(self.cog.svs_conn, self.guild_id, self.day,
                                      self.cog.post().day_slots(self.guild_id))[1]
            await DraftPage(self.cog, self.guild_id, self.day, self.back_here, didnt_fit).display(interaction)
        replaced = unlocked_drafts(self.cog.svs_conn, self.guild_id, self.day)
        if not replaced:
            await suggest(interaction)
            return
        slots = "draft slot that isn't" if replaced == 1 else "draft slots that aren't"
        await LeaderConfirmPage(
            self.cog, "Suggest a new schedule?",
            f"This replaces {replaced} {slots} locked. The public {self.day} post stays as it is until you publish.",
            "Suggest", suggest, self.back_here).display(interaction)

    async def edit_clicked(self, interaction: discord.Interaction):
        await self.cog.show_edit_slots(interaction, self.day, self.back_here)

    async def fields_clicked(self, interaction: discord.Interaction):
        await FieldsPage(self.cog, self.guild_id, self.day, self.back_here).display(interaction)

    async def publish_clicked(self, interaction: discord.Interaction):
        plan = publish_plan(self.cog.svs_conn, self.guild_id, self.day)

        async def publish(interaction):
            if self.cog.day_state(self.guild_id, self.day).mode != "apply":
                await self.reopen(interaction, PUBLISH_NEEDS_APPLY)
                return
            plan = apply_publish(self.cog.svs_conn, self.guild_id, self.day, self.cog.users_conn)
            placed = count_text(len(plan.placements), "player")
            await self.reopen(interaction, f"Published. The day post now shows {placed} from the draft.")
            await self.cog.after_publish(self.guild_id, interaction.user, self.day, plan)
        await LeaderConfirmPage(self.cog, f"Publish {self.day}?", publish_text(plan, self.day), "Publish", publish,
                                self.back_here, theme.announceIcon).display(interaction)

    async def signups_clicked(self, interaction: discord.Interaction):
        if self.cog.post().closed_by_time(self.guild_id, self.day):
            await self.reopen(interaction, "The close time has passed, so sign-ups stay closed.")
            return
        closing = self.day not in closed_days(self.cog.svs_conn, self.guild_id)
        set_day_closed(self.cog.svs_conn, self.guild_id, self.day, closing)
        await self.reopen(interaction, f"Sign-ups are {'closed' if closing else 'open again'}.")
        await self.cog.post().refresh_days(self.guild_id, [self.day])

    async def fill_clicked(self, interaction: discord.Interaction):
        await self.open_fill_form(interaction)

    async def open_fill_form(self, interaction: discord.Interaction, text: str = ""):
        slots = self.cog.post().day_slots(self.guild_id)
        await interaction.response.send_modal(FieldForm(f"Fill {self.day}", self.list_entered, ids=field(
            f"Player IDs, the first one at {slots[0]} UTC", text, long=True, limit=FILL_LIMIT,
            hint="One per line, in slot order. Type - to leave a slot free.")))

    async def list_entered(self, interaction: discord.Interaction, text: str):
        placements, problems = plan_fill(self.cog.svs_conn, self.cog.users_conn, text,
                                         self.cog.post().day_slots(self.guild_id))
        if problems:
            async def try_again(interaction):
                await self.open_fill_form(interaction, text)
            page = LeaderPage(self.cog, self.guild_id)
            page.show(ui_v2.header(theme.warnIcon, f"Fill {self.day}"),
                      ui_v2.text("Nothing was changed. **Try Again** opens your list to fix these entries."),
                      ui_v2.separator(), ui_v2.listing(problems), ui_v2.separator(),
                      ui_v2.row(ui_v2.button("Back", self.back_here, emoji=theme.backIcon),
                                ui_v2.button("Try Again", try_again, emoji=theme.retryIcon,
                                             style=discord.ButtonStyle.primary)))
            await page.display(interaction)
            return

        async def fill(interaction):
            if not interaction.response.is_done():
                await interaction.response.defer()
            notice = await self.cog.fill_day(self.guild_id, interaction.user, self.day, placements)
            await self.reopen(interaction, notice)
        current = board(self.cog.svs_conn, self.guild_id, self.day, self.state.mode)
        if not current:
            await fill(interaction)
            return
        await LeaderConfirmPage(self.cog, f"Fill {self.day}?", fill_text(self.day, placements, current), "Fill Day",
                                fill, self.back_here).display(interaction)


def fill_text(day: str, placements: list[tuple[int, str]], current: dict[str, SlotEntry]) -> str:
    new = dict(placements)
    removed = sum(1 for entry in current.values() if entry.fid not in new)
    moved = sum(1 for entry in current.values() if entry.fid in new and new[entry.fid] != entry.time)
    lines = [f"This replaces the {day} schedule with the **{count_text(len(placements), 'player')}** from your list."]
    if removed:
        lines.append(f"{count_text(removed, 'player')} on the day now {'loses their' if removed == 1 else 'lose their'} slot.")
    if moved:
        lines.append(f"{count_text(moved, 'player')} {'moves' if moved == 1 else 'move'} to a new time.")
    lines.append("The public day post changes too, and the draft changes to match.")
    return "\n\n".join(lines)


def publish_text(plan, day: str) -> str:
    lines = [f"This puts **{count_text(len(plan.placements), 'player')}** from the draft into their slots "
             f"on the public {day} post."]
    cleared, clashed = len(plan.cleared), len(plan.kept) + len(plan.flagged)
    if cleared:
        verb = "loses their" if cleared == 1 else "lose their"
        lines.append(f"{count_text(cleared, 'applicant')} without a draft slot {verb} published slot.")
    if clashed:
        has = "has a draft slot" if clashed == 1 else "have draft slots"
        lines.append(f"{count_text(clashed, 'player')} {has} that a leader already gave to someone else. They keep "
                     "their old slot when it is still free. Otherwise they are listed under Needs a new slot.")
    return "\n\n".join(lines)


def cycle_notice(name: str, archive_id: int | None) -> str:
    if archive_id is None:
        return "New cycle started. There were no bookings to save, so the day posts were only cleared."
    return f"New cycle started. The schedule is saved in the Event Archive as **{name}**."


class ApplicationsPage(LeaderPage):
    """Everyone who applied for a day, highest first."""

    def __init__(self, cog, guild_id: int, day: str, back, page: int = 0, tag: str | None = None,
                 tag_page: int = 0):
        super().__init__(cog, guild_id)
        self.day, self.back, self.tag = day, back, tag
        applications = ranked_applications(cog.svs_conn, guild_id, cog.users_conn, day, tag)
        fields = get_fields(cog.svs_conn, guild_id, day)
        lines = [application_line(rank, app, fields) for rank, app in enumerate(applications, start=1)]
        pages = max(1, -(-len(lines) // PAGE_SIZE))
        tags = distinct_tags(cog.svs_conn, guild_id, day)
        options = [discord.SelectOption(label=name, value=name, default=name == tag) for name in tags]
        shown = f" with the tag {escape_markdown(tag)}" if tag else ""
        self.show(
            ui_v2.header(theme.listIcon, f"Applications · {day}"),
            ui_v2.text(f"{count_text(len(lines), 'application')}{shown}"),
            ui_v2.separator(),
            ui_v2.listing(lines[page * PAGE_SIZE:(page + 1) * PAGE_SIZE] or ["Nobody has applied yet."]),
            *ui_v2.pager(page, pages, lambda i: self.reopen(i, page - 1, tag), lambda i: self.reopen(i, page + 1, tag)),
            ui_v2.separator(),
            *ui_v2.paged_select("Show one alliance tag", options, self.tag_picked, tag_page, self.show_tags, extra=[
                discord.SelectOption(label="All tags", value=ALL_TAGS, default=tag is None)], empty="No alliance tags yet"),
            ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon)))

    async def reopen(self, interaction: discord.Interaction, page: int, tag: str | None):
        await ApplicationsPage(self.cog, self.guild_id, self.day, self.back, page, tag).display(interaction)

    async def show_tags(self, interaction: discord.Interaction, page: int):
        await ApplicationsPage(self.cog, self.guild_id, self.day, self.back, tag=self.tag, tag_page=page).display(interaction)

    async def tag_picked(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        await self.reopen(interaction, 0, None if value == ALL_TAGS else value)


class DraftPage(LeaderPage):
    """The suggested schedule, which only leaders can see."""

    def __init__(self, cog, guild_id: int, day: str, back, didnt_fit: list[int]):
        super().__init__(cog, guild_id)
        rows = [row for row in cog.svs_conn.execute(
            """SELECT draft_time, fid, locked FROM minister_applications
               WHERE guild_id = ? AND appointment_type = ? AND draft_time IS NOT NULL AND draft_time != ''
               ORDER BY draft_time""", (guild_id, day)).fetchall() if row[1] not in didnt_fit]
        players = known_players(cog.svs_conn, cog.users_conn, [*(fid for _, fid, _ in rows), *didnt_fit])

        def player(fid: int) -> str:
            name, tag = players[fid]
            return player_label(tag, name or UNKNOWN_NAME)
        blocks = [ui_v2.header(theme.wizardIcon, f"Suggested Schedule · {day}"),
                  ui_v2.text("Only leaders can see this draft until you tap **Publish** on the day screen."),
                  ui_v2.separator(),
                  ui_v2.listing([f"**Draft** ({len(rows)})",
                                 *([f"`{time}` {player(fid)}{' ' + theme.lockIcon if locked else ''}"
                                    for time, fid, locked in rows] or ["Nobody could be placed."])], limit=2600)]
        if didnt_fit:
            blocks.append(ui_v2.listing([f"**Didn't fit** ({len(didnt_fit)})", *(f"• {player(fid)}" for fid in didnt_fit)],
                                        limit=900))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon)))


class SlotPickPage(LeaderPage):
    """Picks one of the slots in `targets`: first six hours of the day, then the slot."""

    def __init__(self, cog, guild_id: int, title: str, prompt: str, targets: list[str], describe, picked, back,
                 block: int | None = None):
        super().__init__(cog, guild_id)
        blocks = slot_blocks(targets)

        async def block_picked(interaction, index):
            await SlotPickPage(cog, guild_id, title, prompt, targets, describe, picked, back, index).display(interaction)

        async def slot_picked(interaction):
            await picked(interaction, interaction.data["values"][0])
        rows = [block_select(blocks, block, lambda times: f"{len(times)} to pick", block_picked)]
        if block is not None:
            rows.append(ui_v2.select("Pick a slot", [discord.SelectOption(label=describe(time)[:100], value=time)
                                                     for time in blocks[block]], slot_picked))
        self.show(ui_v2.text(f"## {title}"), ui_v2.text(prompt), ui_v2.separator(), *rows,
                  ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon)))


class EditSlots(LeaderPage):
    """Changes single slots of a day: pick a slot, then what to do with it."""

    def __init__(self, cog, guild_id: int, day: str, back, block: int | None = None, time: str | None = None,
                 notice: str = ""):
        super().__init__(cog, guild_id)
        self.day, self.back, self.block, self.time = day, back, block, time
        self.mode = cog.day_state(guild_id, day).mode
        self.entries = board(cog.svs_conn, guild_id, day, self.mode)
        self.players = known_players(cog.svs_conn, cog.users_conn, [entry.fid for entry in self.entries.values()])
        self.booked_tags = dict(cog.svs_conn.execute(
            "SELECT fid, alliance_tag FROM appointments WHERE guild_id = ? AND appointment_type = ?",
            (guild_id, day)).fetchall())
        self.slots = cog.post().day_slots(guild_id)
        self.entry = self.entries.get(time) if time else None
        blocks = slot_blocks(self.slots)
        apply = self.mode == "apply"
        parts = [ui_v2.header(theme.editListIcon, f"Edit Slots · {day}"),
                 ui_v2.text(notice or f"{count_text(len(self.entries), 'slot')} booked."),
                 ui_v2.note(APPLY_EDIT_NOTE if apply else DIRECT_EDIT_NOTE),
                 ui_v2.separator(),
                 block_select(blocks, block, self.booked_count, self.block_picked, only_used=False)]
        if block is not None:
            parts += [ui_v2.listing([f"`{self.slot_text(slot)}`" for slot in blocks[block]]),
                      ui_v2.select("Pick a slot to change", [
                          discord.SelectOption(label=self.slot_text(slot)[:100], value=slot, default=slot == time)
                          for slot in blocks[block]], self.slot_picked)]
        self.show(*parts, *self.button_rows())

    def button_rows(self) -> list[discord.ui.ActionRow]:
        primary = discord.ButtonStyle.primary
        last = [ui_v2.button("Back", self.back, emoji=theme.backIcon)]
        rows = []
        if self.entry is not None:
            actions = [ui_v2.button("Move", self.move_clicked, emoji=theme.timeIcon, style=primary,
                                    disabled=len(self.entries) == len(self.slots)),
                       ui_v2.button("Swap", self.swap_clicked, emoji=theme.transferIcon, style=primary,
                                    disabled=len(self.entries) < 2)]
            if self.entry.applicant:
                actions.append(ui_v2.button("Unlock" if self.entry.locked else "Lock", self.lock_clicked,
                                            emoji=theme.lockIcon, style=primary))
            rows.append(ui_v2.row(*actions, ui_v2.button("Remove", self.remove_clicked, emoji=theme.trashIcon,
                                                         style=discord.ButtonStyle.danger)))
        elif self.time:
            last.append(ui_v2.button("Add Player", self.add_player_clicked, emoji=theme.addIcon, style=primary))
        last.append(ui_v2.button("Move Discord Link", self.move_link_clicked, emoji=theme.linkIcon))
        return [*rows, ui_v2.row(*last)]

    def booked_count(self, block: list[str]) -> str:
        return f"{sum(1 for slot in block if slot in self.entries)} booked"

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

    async def reopen(self, interaction: discord.Interaction, block: int | None, time: str | None, notice: str = ""):
        await self.cog.show_edit_slots(interaction, self.day, self.back, block, time, notice)

    async def back_here(self, interaction: discord.Interaction):
        await self.reopen(interaction, self.block, self.time)

    async def block_picked(self, interaction: discord.Interaction, block: int):
        await self.reopen(interaction, block, None)

    async def slot_picked(self, interaction: discord.Interaction):
        await self.reopen(interaction, self.block, interaction.data["values"][0])

    def current(self, time: str) -> SlotEntry | None:
        return board(self.cog.svs_conn, self.guild_id, self.day, self.mode).get(time)

    async def stale(self, interaction: discord.Interaction):
        await self.reopen(interaction, self.block, None,
                          f"{theme.warnIcon} That slot changed in the meantime. Please pick it again.")

    async def change_done(self, interaction: discord.Interaction, changes, time: str | None, notice: str,
                          placed: list[tuple[int, str, str]] = ()):
        block = block_of(time) if time else self.block
        lines = [f"{theme.verifiedIcon} {notice}",
                 *hours_warnings(self.cog.svs_conn, self.guild_id, self.day, list(placed))]
        await self.reopen(interaction, block, time, "\n".join(lines))
        await self.cog.apply_changes(self.guild_id, interaction.user, self.day, changes)

    async def move_clicked(self, interaction: discord.Interaction):
        free = [slot for slot in self.slots if slot not in self.entries]
        await SlotPickPage(self.cog, self.guild_id, f"{theme.timeIcon} Move {self.entry_name(self.entry)}",
                           "Pick the new time. All times are in UTC.", free, lambda time: f"{time} UTC", self.move_to,
                           self.back_here).display(interaction)

    async def move_to(self, interaction: discord.Interaction, time: str):
        entry = self.entry
        if self.current(self.time) != entry or self.current(time) is not None:
            await self.stale(interaction)
            return
        try:
            changes = move_entry(self.cog.svs_conn, self.guild_id, self.day, entry, time)
        except SlotTaken:
            await self.stale(interaction)
            return
        name = self.entry_name(entry)
        await self.change_done(interaction, changes, time, f"Moved {name} to {time}.", [(entry.fid, name, time)])

    async def swap_clicked(self, interaction: discord.Interaction):
        others = [slot for slot in sorted(self.entries) if slot != self.time]
        await SlotPickPage(self.cog, self.guild_id, f"{theme.transferIcon} Swap {self.entry_name(self.entry)}",
                           "Pick the player to swap with.", others, self.slot_text, self.swap_with,
                           self.back_here).display(interaction)

    async def swap_with(self, interaction: discord.Interaction, time: str):
        entry, other = self.entry, self.current(time)
        if self.current(self.time) != entry or other is None or other != self.entries.get(time):
            await self.stale(interaction)
            return
        try:
            changes = swap_entries(self.cog.svs_conn, self.guild_id, self.day, entry, other)
        except SlotTaken:
            await self.stale(interaction)
            return
        name, other_name = self.entry_name(entry), self.entry_name(other)
        placed = [(entry.fid, name, other.time), (other.fid, other_name, entry.time)]
        await self.change_done(interaction, changes, entry.time, f"Swapped {name} and {other_name}.", placed)

    async def remove_clicked(self, interaction: discord.Interaction):
        entry = self.entry
        if self.current(self.time) != entry:
            await self.stale(interaction)
            return
        name = self.entry_name(entry)
        changes = remove_entry(self.cog.svs_conn, self.guild_id, self.day, entry)
        await self.change_done(interaction, changes, None, f"Removed {name} from {entry.time}.")

    async def lock_clicked(self, interaction: discord.Interaction):
        if self.current(self.time) != self.entry:
            await self.stale(interaction)
            return
        locked = toggle_lock(self.cog.svs_conn, self.guild_id, self.day, self.entry.fid)
        state = "locked, so Suggest Schedule keeps it" if locked else "unlocked"
        await self.reopen(interaction, self.block, self.time, f"{theme.verifiedIcon} The slot at {self.time} is {state}.")

    async def add_player_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(FieldForm(
            f"Add Player at {self.time}", self.player_entered,
            player_id=field("Player ID", hint="The player's in-game ID", limit=20),
            name=field("In-game name", hint="Needed when the bot doesn't know this ID yet", required=False, limit=32),
            tag=field("Alliance tag", hint="3 letters or digits. Leave empty to keep their last tag", required=False,
                      limit=12)))

    async def player_entered(self, interaction: discord.Interaction, id_text: str, name: str, tag_text: str):
        conn, users_conn, fid = self.cog.svs_conn, self.cog.users_conn, parse_player_id(id_text)
        if fid is None:
            raise ValueError("Please enter the player ID as a number.")
        if not (name.strip() or player_name(conn, users_conn, fid)):
            raise ValueError("The bot doesn't know this ID yet. Please type the in-game name too.")
        tag = booking_tag(conn, fid, tag_text)
        if tag is None:
            raise ValueError("The bot has no alliance tag for this player yet. Please type it too.")
        if self.current(self.time) is not None:
            raise ValueError(f"{self.time} was just taken. Please pick another time.")
        upsert_player(conn, fid, nickname=name.strip() or None, alliance_tag=tag, added_by_leader=True)
        changes = leader_book(conn, self.guild_id, users_conn, self.day, fid, self.time, self.mode, tag)
        if changes is None:
            raise ValueError(f"{self.time} is already taken on the day post.")
        shown = player_label(tag, player_name(conn, users_conn, fid) or UNKNOWN_NAME)
        await self.change_done(interaction, changes, self.time, added_notice(shown, self.time, changes),
                               [(fid, shown, self.time)])

    async def move_link_clicked(self, interaction: discord.Interaction):
        await interaction.response.send_modal(FieldForm(
            "Move Discord Link", self.link_entered,
            player_id=field("Player ID", self.entry.fid if self.entry else "", hint="The player's in-game ID", limit=20),
            account=discord.ui.Label(text="New Discord account", component=discord.ui.UserSelect(
                placeholder="Pick a member of this server"))))

    async def link_entered(self, interaction: discord.Interaction, id_text: str, accounts: list):
        fid, discord_id = parse_player_id(id_text), accounts[0].id
        if fid is None:
            raise ValueError("Please enter the player ID as a number.")
        previous = player_for_discord(self.cog.svs_conn, discord_id)
        result = set_discord_user(self.cog.users_conn, fid, discord_id, self.guild_id, replace=True,
                                  svs_conn=self.cog.svs_conn, create_signup=True)
        if result == ALREADY:
            await self.reopen(interaction, self.block, self.time,
                              f"{theme.verifiedIcon} Player {fid} is already linked to <@{discord_id}>.")
            return
        notice = f"{theme.verifiedIcon} Player {fid} is now linked to <@{discord_id}>."
        if previous is not None and previous != fid:
            notice += f" That account was linked to player {previous} before, and that link is removed."
        await self.reopen(interaction, self.block, self.time, notice)
        await self.cog.log_link_move(self.guild_id, interaction.user, fid, discord_id, previous)


def added_notice(name: str, time: str, changes: list) -> str:
    if not changes:
        return f"{name} is in the draft at {time}."
    old_time = changes[0].old_time
    if old_time and old_time != time:
        return f"{name} moved from {old_time} to {time}."
    return f"{name} is booked at {time}."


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
    return [*fields, {"label": label, "hint": hint, "rank_by": int(not fields)}]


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


class FieldsPage(LeaderPage):
    """The numbers players fill in when they apply for a day."""

    def __init__(self, cog, guild_id: int, day: str, back, notice: str = "", picked: str | None = None):
        super().__init__(cog, guild_id)
        self.day, self.back, self.picked = day, back, picked
        self.fields = get_fields(cog.svs_conn, guild_id, day)
        self.advanced = advanced_scoring(cog.svs_conn, guild_id, day)
        intro = f"Players fill in these numbers when they apply for **{day}**."
        blocks = [ui_v2.header(theme.editListIcon, f"Fields · {day}"),
                  ui_v2.text(notice or intro + (f" {ADVANCED_ON}" if self.advanced else f" Up to {MAX_FIELDS}.")),
                  ui_v2.text("\n".join(_field_line(entry) for entry in self.fields) or "No fields yet."),
                  ui_v2.separator()]
        if not self.advanced:
            blocks += self.field_rows() + [ui_v2.separator()]
        if day == ADVANCED_DAY:
            blocks += [ui_v2.setting_row(theme.chartIcon, "Advanced Scoring",
                                         f"Rank players by the {EVENT_NAME} points they will earn",
                                         ui_v2.toggle_button(self.advanced, self.advanced_clicked)), ui_v2.separator()]
        self.show(*blocks, ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon)))

    def field_rows(self) -> list[discord.ui.ActionRow]:
        full = len(self.fields) >= MAX_FIELDS
        presets = [] if full else [discord.SelectOption(label=preset, value=preset) for preset in FIELD_PRESETS
                                   if not _has_label(self.fields, preset)]
        custom = [] if full else [discord.SelectOption(label="Your own field…", value=CUSTOM_FIELD)]
        labels = [entry["label"] for entry in self.fields]
        return [
            ui_v2.select("Add a field", presets + custom, self.field_added, empty=f"All {MAX_FIELDS} fields are used"),
            ui_v2.select("Pick a field to change", [
                discord.SelectOption(label=label, value=label, default=label == self.picked) for label in labels],
                self.field_picked, empty="No fields yet"),
            ui_v2.row(ui_v2.button("Rank Players by It", self.rank_clicked, emoji=theme.starIcon,
                                   style=discord.ButtonStyle.primary, disabled=self.picked is None),
                      ui_v2.button("Remove", self.remove_clicked, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger, disabled=self.picked is None))]

    async def reopen(self, interaction: discord.Interaction, notice: str = "", picked: str | None = None):
        await FieldsPage(self.cog, self.guild_id, self.day, self.back, notice, picked).display(interaction)

    async def save(self, interaction: discord.Interaction, fields: list[dict]):
        set_fields(self.cog.svs_conn, self.guild_id, self.day, fields)
        await self.reopen(interaction)

    async def field_added(self, interaction: discord.Interaction):
        label = interaction.data["values"][0]
        if label != CUSTOM_FIELD:
            await self.save(interaction, add_field(self.fields, label, preset_hint(label)))
            return

        async def add(interaction, name, hint):
            await self.save(interaction, add_field(self.fields, clean_label(name), hint.strip()))
        await interaction.response.send_modal(FieldForm(
            "Add Your Own Field", add,
            name=field("Field name", hint="For example Gems", limit=LABEL_LIMIT),
            hint=field("Hint", hint="For example days or count", required=False, limit=HINT_LIMIT)))

    async def field_picked(self, interaction: discord.Interaction):
        await self.reopen(interaction, picked=interaction.data["values"][0])

    async def rank_clicked(self, interaction: discord.Interaction):
        await self.save(interaction, set_rank_by(self.fields, self.picked))

    async def remove_clicked(self, interaction: discord.Interaction):
        await self.save(interaction, remove_field(self.fields, self.picked))

    async def advanced_clicked(self, interaction: discord.Interaction):
        set_advanced_scoring(self.cog.svs_conn, self.guild_id, not self.advanced)
        await self.reopen(interaction)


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
        self.bot.add_view(LeadersPanel(self, sheet=True))
        for message_id in reference_ids(self.svs_conn, PANEL_CONTEXT):
            self.bot.add_view(LeadersPanel(self, sheet=True), message_id=message_id)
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
            await ui_v2.tell(interaction, f"{theme.deniedIcon} This command must be used in a server, not in DMs.")
            return False
        if is_leader(interaction.user, self.svs_conn, interaction.guild.id):
            return True
        await ui_v2.tell(interaction, f"{theme.deniedIcon} {LEADERS_ONLY}.")
        return False

    async def check_bot_admin(self, interaction: discord.Interaction) -> bool:
        if is_bot_admin(interaction.user):
            return True
        await ui_v2.tell(interaction, f"{theme.deniedIcon} {BOT_ADMINS_ONLY}")
        return False

    async def open_day_privately(self, interaction: discord.Interaction, day: str):
        await interaction.response.send_message(view=LeaderDay(self, interaction.guild.id, day, None), ephemeral=True)

    async def show_day(self, interaction: discord.Interaction, day: str, back, notice: str = ""):
        await LeaderDay(self, interaction.guild.id, day, back, notice).display(interaction)

    async def show_days(self, interaction: discord.Interaction, back, notice: str = ""):
        await LeaderDays(self, interaction.guild.id, back, notice).display(interaction)

    async def show_edit_slots(self, interaction: discord.Interaction, day: str, back, block: int | None = None,
                              time: str | None = None, notice: str = ""):
        await EditSlots(self, interaction.guild.id, day, back, block, time, notice).display(interaction)

    async def show_new_cycle(self, interaction: discord.Interaction, back):
        """Asks before starting over. `back` is None on the panel in the leaders' channel."""
        if not await self.check_bot_admin(interaction):
            return
        guild_id, now = interaction.guild.id, utc_now()
        running = None if self.finished_cycle(guild_id, now) else self.post().battle_saturday(guild_id, now)
        text = (f"This saves the schedule to the Event Archive as **{self.archive().default_archive_name(guild_id, now)}**, "
                f"then removes every booking and application. Sign-ups start over for the next {EVENT_NAME}.")
        if running is not None:
            text = f"{theme.warnIcon} The {EVENT_NAME} on {date_text(running)} hasn't started yet.\n\n{text}"

        async def finish(interaction, notice):
            if back is None:
                await ui_v2.page(ui_v2.text(notice)).display(interaction)
            else:
                await self.show_days(interaction, back, notice)

        async def start(interaction):
            if not await self.check_bot_admin(interaction):
                return
            await interaction.response.defer()
            archive_id, name = await self.start_new_cycle(guild_id, interaction.user)
            await finish(interaction, f"{theme.verifiedIcon} {cycle_notice(name, archive_id)}")

        async def cancel(interaction):
            await finish(interaction, "" if back else "Nothing was changed.")
        page = LeaderConfirmPage(self, "Start a new cycle?", text, "Start New Cycle", start, cancel, theme.refreshIcon)
        if back is None:
            await interaction.response.send_message(view=page, ephemeral=True)
        else:
            await page.display(interaction)

    def reopens_days(self, back):
        """The Back button of a screen opened from the panel. None when the leaders' channel opened it."""
        async def reopen(interaction: discord.Interaction):
            await self.show_days(interaction, back)
        return reopen if back else None

    async def sheet_settings(self, interaction: discord.Interaction, back):
        await self.sheet().open_settings(interaction, self.reopens_days(back))

    async def sheet_import(self, interaction: discord.Interaction, back):
        await self.sheet().import_from_panel(interaction, back)

    async def sheet_problems(self, interaction: discord.Interaction, back):
        await self.sheet().show_problems(interaction, self.reopens_days(back))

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
        panel = LeadersPanel(self, sheet)
        message_id, old_channel = post.reference(guild_id, PANEL_CONTEXT), post.reference(guild_id, PANEL_CHANNEL_CONTEXT)
        if message_id is not None and old_channel in (None, channel.id):
            try:
                await channel.get_partial_message(message_id).edit(content=None, embed=None, view=panel)
                post.store_reference(guild_id, PANEL_CHANNEL_CONTEXT, channel.id)
                return
            except discord.NotFound:
                logger.info("Minister leaders: the leaders' panel was deleted, posting it again")
        message = await channel.send(view=panel)
        post.store_reference(guild_id, PANEL_CONTEXT, message.id)
        post.store_reference(guild_id, PANEL_CHANNEL_CONTEXT, channel.id)
        if message_id is not None and old_channel not in (None, channel.id):
            await self.remove_panel(old_channel, message_id)


async def setup(bot):
    await bot.add_cog(MinisterLeaders(bot))
