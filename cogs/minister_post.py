import asyncio
import contextlib
import logging
import sqlite3
from datetime import date, datetime, timezone
from typing import NamedTuple

import discord
from discord.ext import commands
from discord.utils import escape_markdown

from .alliance_api_sync import lookup_via_bot
from .alliance_member_edit import log_avatar_url, placeholder_name
from . import minister_reminders
from .minister_points import POINTS_LABEL
from .minister_schedule import day_slots
from .minister_signup import (
    DAYS,
    alliance_name,
    alliance_names,
    amount_text,
    application_count,
    block_lines,
    block_of,
    book_slot,
    booked_time,
    closed_by_time,
    configured_guilds,
    current_cycle,
    cut_name,
    date_text,
    day_closes_at,
    day_date,
    field_text,
    free_slot,
    get_application,
    get_fields,
    get_player,
    get_reference,
    get_setting,
    reference_ids,
    is_day_closed,
    known_players,
    list_style,
    log_player,
    may_sign_up,
    member_alliance,
    next_battle_saturday,
    normalise_tag,
    parse_field,
    parse_player_id,
    player_for_discord,
    player_name,
    player_tag,
    save_application,
    set_player_tag,
    set_reference,
    slot_blocks,
    upsert_player,
    usual_slot,
    with_points,
    withdraw_application,
)
from .minister_timestamps import fit_slot_field, read_style, slot_clock
from .pimp_my_bot import menu_timeout, theme

logger = logging.getLogger('bot')

DAY_CODES = {"Construction Day": "construction", "Research Day": "research", "Troops Training Day": "training"}
DAY_ICONS = {"Construction Day": "constructionIcon", "Research Day": "researchIcon", "Troops Training Day": "trainingIcon"}
BLOCK_TITLES = ("🌙 00:00–05:45", "🌅 06:00–11:45", "☀️ 12:00–17:45", "🌆 18:00–23:45")
SPACER = "\u200b"
SIGNUP_MODES = ("fcfs", "apply")
ROUTING_MODE = "fcfs"  # registered views carry every button so clicks route in any mode
SIGNUP_LABELS = {"fcfs": "Sign up", "apply": "Apply"}
CLOSED_LABEL = "Sign-ups closed"
LOG_CONTEXT = "minister log channel"
SLOT_LOGS = {
    "add": ("Player added to {day}", "{player} at {new}", "Added by", "emColor3"),
    "reschedule": ("Player rescheduled in {day}", "{player} moved from {old} to {new}", "Changed by", "emColor1"),
    "remove": ("Player removed from {day}", "{player} was at {old}", "Removed by", "emColor2"),
}
APPLICATION_LOGS = {
    "sent": ("Application sent for {day}", "Sent by", "emColor3"),
    "changed": ("Application changed for {day}", "Changed by", "emColor1"),
    "withdrawn": ("Application withdrawn from {day}", "Withdrawn by", "emColor2"),
}
HOW_TO = {
    "fcfs": "Tap **Sign up** below and pick a free time. Tap **My Slot** to change or cancel it.",
    "apply": "Tap **Apply** below and tell us when you're online. Leaders will give you a slot. "
             "Tap **My Slot** to change or withdraw.",
}
UNKNOWN_NAME = "Unknown"
FIELD_LIMIT = 1024
QUIET_MENTIONS = discord.AllowedMentions.none()
PRESIDENT_TITLE = "President"
LOOKUP_WAIT_SECONDS = 1.5
EXPIRED_INTERACTION = 10062
ID_PROMPT = "From your in-game profile"
ID_REMEMBERED = "The bot remembers it for next time."
ID_NOT_A_NUMBER = "Please enter your player ID as a number."
ID_TOO_LONG = "That ID has too many digits. Please copy it from your in-game profile."
ID_TAKEN = "This ID is linked to another Discord account. Ask a leader if it is yours."
ID_UNKNOWN = "This ID is not in the bot's member list yet. Ask a leader to add you."
NO_LONGER_MEMBER = "Your ID is no longer in the bot's member list, so you can't sign up. Ask a leader if you still need a slot."
NAME_MISSING = "Please type your in-game name."
TAG_INVALID = "Please enter your alliance tag as shown in the game: exactly 3 letters or digits."
NAME_HINT = "Exactly as in the game"
NAME_USE = f"The {PRESIDENT_TITLE} uses it to find you in the game."
NAME_OPTIONAL = f"Only needed if the bot doesn't know you yet. {NAME_USE}"
TAG_HINT = "3 letters or digits, as in the game"
TAG_SAVED = "Your alliance tag is now **{tag}**."
SOURCE_BUTTON = "button"
REGISTERED = "You're registered for {day} at {time} UTC"
MOVE_HINT = "Pick a new time to move it."
PICK_TIME_TEXT = "Pick a six-hour block, then a free time. All times are in UTC."
SLOT_TAKEN = "That time was just taken. Please pick another one."
NO_FREE_SLOTS = "Every time on {day} is taken. Ask a leader if you still need a slot."
SIGNUPS_CLOSED = "Sign-ups for {day} are closed, so slots can't be changed any more. Ask a leader if you need help."
MODE_SWITCHED = {
    "fcfs": "Sign-ups for {day} are now first come, first served. Tap **Sign up** on the day post instead.",
    "apply": "Sign-ups for {day} now work by application. Tap **Apply** on the day post instead.",
}
NOT_LINKED = "The bot doesn't know your player ID yet. Tap **{button}** first."
NO_BOOKING = "You don't have a slot on {day}."
SLOT_CANCELLED = "Your slot on {day} is canceled."
APPLY_CONTINUE = "Tap **Continue** to fill in your application for {day}."
WINDOW_SAME = "**Online from** and **Online until** need to be different hours."
FIELD_INVALID = "Please enter **{label}** as a number, for example 120, 1.5k or 2m."
APPLICATION_IN = "Your application for {day} is in."
NO_SLOT_YET = "**Your slot:** not given yet. Leaders hand out the slots before the day starts."
SLOT_FREED = "Your slot at {time} UTC is outside your new hours, so it was freed. Leaders will find you a new one."
NO_APPLICATION = "You haven't applied for {day} yet. Tap **Apply** on the day post."
APPLICATION_WITHDRAWN = "Your application for {day} is withdrawn."
MODAL_LABEL_LIMIT = 45


class DayState(NamedTuple):
    mode: str
    battle_saturday: date | None
    closed: bool


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def slot_action(old_time: str | None, new_time: str | None) -> str:
    return "remove" if new_time is None else "reschedule" if old_time else "add"


def same_click(interaction, first_click, state: DayState) -> DayState | None:
    # A modal submit is a later click, so it reads the day state again.
    return state if interaction is first_click else None


def _connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.commit()
    return conn


def users_discord_id(users_conn: sqlite3.Connection, fid: int) -> int | None:
    row = users_conn.execute("SELECT discord_id FROM users WHERE fid = ?", (fid,)).fetchone()
    return int(row[0]) if row and row[0] else None


def link_owner(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int) -> int | None:
    linked = (get_player(conn, fid) or {}).get("discord_id")
    return int(linked) if linked else users_discord_id(users_conn, fid)


def resolve_identity(conn: sqlite3.Connection, users_conn: sqlite3.Connection, discord_id: int) -> int | None:
    fid = player_for_discord(conn, discord_id)
    if fid is not None:
        return fid
    rows = users_conn.execute("SELECT fid FROM users WHERE discord_id = ?", (discord_id,)).fetchall()
    return next((int(row[0]) for row in rows if link_owner(conn, users_conn, int(row[0])) == discord_id), None)


def claim_id(conn: sqlite3.Connection, users_conn: sqlite3.Connection, discord_id: int, fid: int,
             open_registration: bool) -> str:
    owner = link_owner(conn, users_conn, fid)
    if owner is not None and owner != discord_id:
        return "taken"
    return "ok" if open_registration or may_sign_up(conn, users_conn, fid) else "unknown"


async def name_for(bot, conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int) -> str | None:
    name = player_name(conn, users_conn, fid)
    if name:
        return name
    name = ((await lookup_via_bot(bot, fid)).values or {}).get("nickname")
    if name:
        upsert_player(conn, fid, nickname=name)
    return name or None


def taken_times(conn: sqlite3.Connection, guild_id: int, appointment_type: str) -> set[str]:
    rows = conn.execute(
        "SELECT time FROM appointments WHERE guild_id = ? AND appointment_type = ?",
        (guild_id, appointment_type),
    )
    return {row[0] for row in rows}


def preset_window(conn: sqlite3.Connection, guild_id: int, fid: int, appointment_type: str
                  ) -> tuple[int | None, int | None, dict[str, str]]:
    application = get_application(conn, guild_id, fid, appointment_type)
    if application is not None:
        answers = {label: field_text(label, value) for label, value in application["values"].items()}
        return application["window_from"], application["window_until"], answers
    usual = usual_slot(conn, guild_id, fid, appointment_type)
    if usual is None:
        return None, None, {}
    hour = int(usual[:2])
    return (hour - 1) % 24, (hour + 2) % 24, {}


def parse_answers(answers: dict[str, str]) -> tuple[dict[str, float], str | None]:
    values = {}
    for label, text in answers.items():
        amount = parse_field(label, text)
        if amount is None:
            return values, label
        values[label] = amount
    return with_points(values), None


def with_old_value(line: str, value: str, old_value: str | None) -> str:
    return line if old_value is None or old_value == value else f"{line} (was {old_value})"


def window_text(window_from: int, window_until: int) -> str:
    return f"{window_from:02d}:00 to {window_until:02d}:00 UTC"


def save_typed_name(conn: sqlite3.Connection, users_conn: sqlite3.Connection, fid: int, name: str) -> None:
    upsert_player(conn, fid, nickname=name)
    users_conn.execute("UPDATE users SET nickname = ? WHERE fid = ? AND nickname = ?", (name, fid, placeholder_name(fid)))
    users_conn.commit()


class DayPostView(discord.ui.View):
    def __init__(self, cog, appointment_type: str, mode: str, closed: bool):
        super().__init__(timeout=None)
        self.cog = cog
        self.appointment_type = appointment_type
        if mode not in SIGNUP_MODES:
            return
        code = DAY_CODES[appointment_type]
        signup = discord.ui.Button(
            label=CLOSED_LABEL if closed else SIGNUP_LABELS[mode], style=discord.ButtonStyle.success,
            emoji=theme.calendarIcon, custom_id=f"minister:signup:{code}", disabled=closed, row=0,
        )
        signup.callback = self.signup_clicked
        my_slot = discord.ui.Button(
            label="My Slot", style=discord.ButtonStyle.secondary,
            emoji=theme.userIcon, custom_id=f"minister:myslot:{code}", row=0,
        )
        my_slot.callback = self.myslot_clicked
        self.add_item(signup)
        self.add_item(my_slot)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.guild is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This command must be used in a server, not in DMs.", ephemeral=True)
            return False
        return True

    async def signup_clicked(self, interaction: discord.Interaction):
        if self.cog.current_mode(interaction.guild.id) == "apply":
            await self.cog.start_application(interaction, self.appointment_type)
        else:
            await self.cog.start_signup(interaction, self.appointment_type)

    async def myslot_clicked(self, interaction: discord.Interaction):
        await self.cog.show_my_slot(interaction, self.appointment_type)


def is_private(interaction: discord.Interaction) -> bool:
    return interaction.message is not None and interaction.message.flags.ephemeral


async def show_privately(interaction: discord.Interaction, embed: discord.Embed, view: discord.ui.View | None,
                         in_place: bool):
    try:
        if in_place:
            await interaction.response.edit_message(content=None, embed=embed, view=view)
        elif view is None:
            await interaction.response.send_message(embed=embed, ephemeral=True)
        else:
            await interaction.response.send_message(embed=embed, view=view, ephemeral=True)
    except discord.NotFound as e:
        # A late reply must not stop the caller from refreshing the day post and logging the change.
        if e.code != EXPIRED_INTERACTION:
            raise
        logger.warning(f"Minister post: Discord dropped the reply to {interaction.user} after 3 seconds")


async def reply_privately(interaction: discord.Interaction, title: str, text: str, view: discord.ui.View | None = None):
    embed = discord.Embed(title=title, description=text, color=theme.emColor1)
    await show_privately(interaction, embed, view, is_private(interaction))


class WarnOnce:
    def __init__(self, warning: str, recovered: str):
        self.warning, self.recovered, self.detail = warning, recovered, None

    def note(self, detail: str | None) -> None:
        if detail == self.detail:
            return
        if detail is not None:
            logger.warning(self.warning.format(detail=detail))
        else:
            logger.info(self.recovered)
        self.detail = detail


class RetryView(discord.ui.View):
    def __init__(self, label: str, action):
        super().__init__(timeout=menu_timeout())
        self.action = action
        button = discord.ui.Button(label=label, style=discord.ButtonStyle.primary)
        button.callback = self.clicked
        self.add_item(button)

    async def clicked(self, interaction: discord.Interaction):
        await self.action(interaction)


def tag_button(cog, fid: int, after_tag, row: int) -> discord.ui.Button:
    button = discord.ui.Button(label="Change Tag", style=discord.ButtonStyle.secondary, emoji=theme.allianceIcon,
                               row=row)

    async def clicked(interaction: discord.Interaction):
        await cog.ask_tag(interaction, fid, after_tag)
    button.callback = clicked
    return button


def block_select(blocks: list[list[str]], chosen: int | None, count_label, callback,
                 only_used: bool) -> discord.ui.Select:
    options = []
    for index, (heading, block) in enumerate(zip(BLOCK_TITLES, blocks)):
        if block or not only_used:
            emoji, span = heading.split(" ", 1)
            options.append(discord.SelectOption(label=f"{span} · {count_label(block)}", value=str(index),
                                                emoji=emoji, default=index == chosen))
    select = discord.ui.Select(placeholder="Pick a six-hour block…", options=options, row=0)
    select.callback = callback
    return select


def hour_select(chosen: int | None) -> discord.ui.Select:
    options = [discord.SelectOption(label=f"{hour:02d}:00 UTC", value=str(hour), default=hour == chosen)
               for hour in range(24)]
    return discord.ui.Select(placeholder="Pick an hour…", options=options)


def is_modal_submit(interaction: discord.Interaction) -> bool:
    return getattr(interaction, "type", None) == discord.InteractionType.modal_submit


class PickTimeView(discord.ui.View):
    def __init__(self, cog, appointment_type: str, fid: int, free: list[str], usual: str | None,
                 block: int | None, time: str | None, with_back: bool = False):
        super().__init__(timeout=menu_timeout())
        self.cog, self.appointment_type, self.fid = cog, appointment_type, fid
        self.free, self.usual, self.block, self.time, self.with_back = free, usual, block, time, with_back
        blocks = slot_blocks(free)
        self.add_item(block_select(blocks, block, lambda times: f"{len(times)} free", self.block_chosen,
                                   only_used=True))
        if block is not None:
            self.add_item(self.time_select(blocks[block]))
        take = discord.ui.Button(label=f"Book {time}" if time else "Book", style=discord.ButtonStyle.success,
                                 emoji=theme.verifiedIcon, disabled=time is None, row=2)
        take.callback = self.take_clicked
        self.add_item(take)
        self.add_item(tag_button(cog, fid, self.after_tag, 2))
        if with_back:
            back = discord.ui.Button(label="Back", style=discord.ButtonStyle.primary, emoji=theme.backIcon, row=2)
            back.callback = self.back_clicked
            self.add_item(back)

    def time_select(self, block: list[str]) -> discord.ui.Select:
        options = [discord.SelectOption(label=f"{time} UTC", value=time, default=time == self.time) for time in block]
        select = discord.ui.Select(placeholder="Pick a free time…", options=options, row=1)
        select.callback = self.time_chosen
        return select

    def first_choice(self, block: int) -> str:
        times = slot_blocks(self.free)[block]
        return self.usual if self.usual in times else times[0]

    async def show(self, interaction: discord.Interaction, block: int, time: str):
        view = PickTimeView(self.cog, self.appointment_type, self.fid, self.free, self.usual, block, time,
                            self.with_back)
        await interaction.response.edit_message(view=view)

    async def block_chosen(self, interaction: discord.Interaction):
        block = int(interaction.data["values"][0])
        await self.show(interaction, block, self.first_choice(block))

    async def time_chosen(self, interaction: discord.Interaction):
        await self.show(interaction, self.block, interaction.data["values"][0])

    async def take_clicked(self, interaction: discord.Interaction):
        await self.cog.take_slot(interaction, self.appointment_type, self.fid, self.time)

    async def after_tag(self, interaction: discord.Interaction, notice: str):
        await self.cog.show_pick_time(interaction, self.appointment_type, self.fid, notice=notice,
                                      with_back=self.with_back)

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.show_slot_of(interaction, self.appointment_type, self.fid)


class MySlotView(discord.ui.View):
    def __init__(self, cog, appointment_type: str, fid: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.appointment_type, self.fid = cog, appointment_type, fid
        change = discord.ui.Button(label="Change Time", style=discord.ButtonStyle.primary, emoji=theme.timeIcon, row=0)
        change.callback = self.change_clicked
        cancel = discord.ui.Button(label="Cancel My Slot", style=discord.ButtonStyle.danger,
                                   emoji=theme.trashIcon, row=0)
        cancel.callback = self.cancel_clicked
        self.add_item(change)
        self.add_item(cancel)
        self.add_item(tag_button(cog, fid, self.after_tag, 0))

    async def change_clicked(self, interaction: discord.Interaction):
        await self.cog.show_pick_time(interaction, self.appointment_type, self.fid, with_back=True)

    async def cancel_clicked(self, interaction: discord.Interaction):
        await self.cog.cancel_booking(interaction, self.appointment_type, self.fid)

    async def after_tag(self, interaction: discord.Interaction, notice: str):
        await self.cog.show_slot_of(interaction, self.appointment_type, self.fid, notice)


class ApplyModal(discord.ui.Modal):
    def __init__(self, cog, fid: int, appointment_type: str, fields: list[dict], window_from: int | None,
                 window_until: int | None, answers: dict[str, str]):
        super().__init__(title=f"Apply for {appointment_type}", timeout=menu_timeout())
        self.cog, self.fid, self.appointment_type = cog, fid, appointment_type
        self.from_select, self.until_select = hour_select(window_from), hour_select(window_until)
        self.add_item(discord.ui.Label(text="Online from", description="All times are in UTC",
                                       component=self.from_select))
        self.add_item(discord.ui.Label(text="Online until", component=self.until_select))
        self.labels = [field["label"] for field in fields]
        self.inputs = [discord.ui.TextInput(placeholder=field["hint"] or None, default=answers.get(field["label"]),
                                            max_length=20)
                       for field in fields]
        for label, text_input in zip(self.labels, self.inputs):
            self.add_item(discord.ui.Label(text=label[:MODAL_LABEL_LIMIT], component=text_input))

    async def on_submit(self, interaction: discord.Interaction):
        window = int(self.from_select.values[0]), int(self.until_select.values[0])
        answers = {label: text_input.value for label, text_input in zip(self.labels, self.inputs)}
        await self.cog.submit_application(interaction, self.appointment_type, self.fid, *window, answers)


class ApplicationView(discord.ui.View):
    def __init__(self, cog, appointment_type: str, fid: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.appointment_type, self.fid = cog, appointment_type, fid
        edit = discord.ui.Button(label="Edit Application", style=discord.ButtonStyle.primary,
                                 emoji=theme.editListIcon, row=0)
        edit.callback = self.edit_clicked
        withdraw = discord.ui.Button(label="Withdraw", style=discord.ButtonStyle.danger, emoji=theme.trashIcon, row=0)
        withdraw.callback = self.withdraw_clicked
        self.add_item(edit)
        self.add_item(withdraw)
        self.add_item(tag_button(cog, fid, self.after_tag, 0))

    async def edit_clicked(self, interaction: discord.Interaction):
        await self.cog.open_apply_form(interaction, self.appointment_type, self.fid)

    async def withdraw_clicked(self, interaction: discord.Interaction):
        await self.cog.withdraw(interaction, self.appointment_type, self.fid)

    async def after_tag(self, interaction: discord.Interaction, notice: str):
        await self.cog.show_application(interaction, self.appointment_type, self.fid, editable=True, notice=notice)


def text_field(placeholder: str, default: str | None, max_length: int, required: bool = True) -> discord.ui.TextInput:
    return discord.ui.TextInput(placeholder=placeholder, default=default or None, max_length=max_length,
                                required=required)


class SignupModal(discord.ui.Modal):
    def __init__(self, flow: "IdentityFlow", player_id: str | None = None, tag: str | None = None,
                 name: str | None = None):
        super().__init__(title="Your details", timeout=menu_timeout())
        self.flow = flow
        self.player_id = text_field(ID_PROMPT, player_id, 20)
        self.tag_input = text_field(TAG_HINT, tag, 12)
        self.name_input = text_field(NAME_HINT, name, 32, required=False)
        self.add_item(discord.ui.Label(text="Player ID", description=ID_REMEMBERED, component=self.player_id))
        self.add_item(discord.ui.Label(text="Alliance tag", component=self.tag_input))
        self.add_item(discord.ui.Label(text="In-game name", description=NAME_OPTIONAL, component=self.name_input))

    async def on_submit(self, interaction: discord.Interaction):
        await self.flow.signup_entered(interaction, self.player_id.value, self.tag_input.value,
                                       self.name_input.value.strip())


class TagModal(discord.ui.Modal):
    def __init__(self, submitted, ask_name: bool, tag: str | None, name: str | None = None):
        super().__init__(title="Your details" if ask_name else "Alliance tag", timeout=menu_timeout())
        self.submitted, self.name_input = submitted, None
        if ask_name:
            self.name_input = text_field(NAME_HINT, name, 32)
            self.add_item(discord.ui.Label(text="In-game name", description=NAME_USE, component=self.name_input))
        self.tag_input = text_field(TAG_HINT, tag, 12)
        self.add_item(discord.ui.Label(text="Alliance tag", component=self.tag_input))

    async def on_submit(self, interaction: discord.Interaction):
        name = self.name_input.value.strip() if self.name_input else None
        await self.submitted(interaction, self.tag_input.value, name)


class IdentityFlow:
    def __init__(self, bot, conn: sqlite3.Connection, users_conn: sqlite3.Connection, guild_id: int, next_step,
                 refresh=None):
        self.bot, self.conn, self.users_conn = bot, conn, users_conn
        self.guild_id, self.next_step, self.refresh = guild_id, next_step, refresh

    async def start(self, interaction: discord.Interaction):
        fid = resolve_identity(self.conn, self.users_conn, interaction.user.id)
        if fid is None:
            await interaction.response.send_modal(SignupModal(self))
            return
        if get_setting(self.conn, self.guild_id, "open_registration") != "1" and not may_sign_up(self.conn, self.users_conn, fid):
            await reply_privately(interaction, "Player ID", NO_LONGER_MEMBER)
            return
        name, tag = await self.known_name(fid), player_tag(self.conn, fid)
        if name and tag:
            await self.next_step(interaction, fid)
        else:
            await self.ask_details(interaction, fid, tag, None, ask_name=name is None)

    async def known_name(self, fid: int) -> str | None:
        try:
            return await asyncio.wait_for(name_for(self.bot, self.conn, self.users_conn, fid), LOOKUP_WAIT_SECONDS)
        except asyncio.TimeoutError:
            return player_name(self.conn, self.users_conn, fid)

    async def ask_details(self, interaction: discord.Interaction, fid: int, tag: str | None, name: str | None,
                          ask_name: bool):
        async def submitted(inter, tag_text, typed_name):
            await self.details_entered(inter, fid, tag_text, typed_name)
        await interaction.response.send_modal(TagModal(submitted, ask_name, tag, name))

    async def signup_entered(self, interaction: discord.Interaction, id_text: str, tag_text: str, name: str):
        id_text = id_text.strip()
        fid = parse_player_id(id_text)
        if fid is None:
            problem = ID_TOO_LONG if id_text.isascii() and id_text.isdigit() else ID_NOT_A_NUMBER
            await self.retry_signup(interaction, problem, id_text, tag_text, name)
            return
        open_registration = get_setting(self.conn, self.guild_id, "open_registration") == "1"
        outcome = claim_id(self.conn, self.users_conn, interaction.user.id, fid, open_registration)
        if outcome != "ok":
            problem = ID_TAKEN if outcome == "taken" else ID_UNKNOWN
            await self.retry_signup(interaction, problem, id_text, tag_text, name)
            return
        tag = normalise_tag(tag_text)
        known = await self.known_name(fid)
        if tag is None or not (known or name):
            await self.retry_signup(interaction, TAG_INVALID if tag is None else NAME_MISSING, id_text, tag_text, name)
            return
        upsert_player(self.conn, fid, discord_id=interaction.user.id)
        await self.save_details(interaction, fid, tag, None if known else name)

    async def retry_signup(self, interaction: discord.Interaction, message: str, id_text: str, tag_text: str,
                           name: str):
        async def again(inter):
            await inter.response.send_modal(SignupModal(self, id_text[:20], tag_text.strip()[:12], name))
        await reply_privately(interaction, "Your details", message, RetryView("Try again", again))

    async def details_entered(self, interaction: discord.Interaction, fid: int, tag_text: str, name: str | None):
        tag = normalise_tag(tag_text)
        if name is not None and not name:
            await self.retry_details(interaction, fid, NAME_MISSING, tag_text, name)
        elif tag is None:
            await self.retry_details(interaction, fid, TAG_INVALID, tag_text, name)
        else:
            await self.save_details(interaction, fid, tag, name)

    async def retry_details(self, interaction: discord.Interaction, fid: int, message: str, tag_text: str,
                            name: str | None):
        async def again(inter):
            await self.ask_details(inter, fid, tag_text.strip()[:12], name, ask_name=name is not None)
        await reply_privately(interaction, "Your details", message, RetryView("Try again", again))

    async def save_details(self, interaction: discord.Interaction, fid: int, tag: str, name: str | None):
        if name:
            save_typed_name(self.conn, self.users_conn, fid, name)
        days = set_player_tag(self.conn, self.guild_id, fid, tag)
        await self.next_step(interaction, fid)
        if self.refresh is not None:
            await self.refresh(days)


def pack_block_fields(title: str, text: str) -> list[tuple[str, str]]:
    if not text:
        return [(title, SPACER)]
    groups, current, size = [], [], 0
    for line in text.split("\n"):
        extra = len(line) if not current else len(line) + 1
        if current and size + extra > FIELD_LIMIT:
            groups.append(current)
            current, size = [line], len(line)
        else:
            current.append(line)
            size += extra
    groups.append(current)
    return [(title if index == 0 else f"{title} (continued)", "\n".join(group))
            for index, group in enumerate(groups)]


class MinisterPost(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.svs_conn = _connect("db/svs.sqlite")
        self.users_conn = _connect("db/users.sqlite")
        self.alliance_conn = _connect("db/alliance.sqlite")
        self.post_locks: dict[tuple[int, str], asyncio.Lock] = {}
        self.waiting_refreshes: set[tuple[int, str]] = set()
        self.startup_refresh = None

    async def cog_load(self):
        for day in DAYS:
            self.bot.add_view(DayPostView(self, day, ROUTING_MODE, False))
            for message_id in reference_ids(self.svs_conn, day):
                self.bot.add_view(DayPostView(self, day, ROUTING_MODE, False), message_id=message_id)
        self.startup_refresh = asyncio.create_task(self.refresh_when_ready())

    async def cog_unload(self):
        if self.startup_refresh is not None:
            self.startup_refresh.cancel()
        self.close_connections()

    def close_connections(self):
        for conn in (self.svs_conn, self.users_conn, self.alliance_conn):
            conn.close()

    async def refresh_when_ready(self):
        await self.bot.wait_until_ready()
        for guild_id in configured_guilds(self.svs_conn):
            await self.refresh_days(guild_id, DAYS)

    def reference(self, guild_id: int, context: str) -> int | None:
        return get_reference(self.svs_conn, guild_id, context)

    def store_reference(self, guild_id: int, context: str, value: int | None) -> None:
        set_reference(self.svs_conn, guild_id, context, value)

    def current_mode(self, guild_id: int) -> str:
        mode = get_setting(self.svs_conn, guild_id, "mode")
        return mode if mode in SIGNUP_MODES else "off"

    def upcoming_saturday(self, guild_id: int, now: datetime) -> date | None:
        return next_battle_saturday(guild_id, now)

    def battle_saturday(self, guild_id: int, now: datetime) -> date | None:
        return current_cycle(
            self.svs_conn, guild_id, now, lambda when: self.upcoming_saturday(guild_id, when)
        )

    def nickname(self, fid: int) -> str:
        return player_name(self.svs_conn, self.users_conn, fid) or UNKNOWN_NAME

    def booked_slots(self, guild_id: int, appointment_type: str) -> dict[str, tuple[str | None, str]]:
        rows = [(time, fid, int(alliance or 0), tag) for time, fid, alliance, tag in self.svs_conn.execute(
            """SELECT time, fid, alliance, alliance_tag FROM appointments
               WHERE guild_id = ? AND appointment_type = ?""",
            (guild_id, appointment_type),
        ).fetchall()]
        players = known_players(self.svs_conn, self.users_conn, [row[1] for row in rows])
        tags = {fid: tag or players[fid][1] for _, fid, _, tag in rows}
        alliances = alliance_names(self.alliance_conn, [alliance for _, fid, alliance, _ in rows if not tags[fid]])
        return {time: (tags[fid] or (cut_name(alliances[alliance]) if alliance in alliances else None),
                       players[fid][0] or UNKNOWN_NAME)
                for time, fid, alliance, _ in rows}

    def day_title(self, guild_id: int, appointment_type: str, battle_saturday: date | None) -> str:
        title = f"{getattr(theme, DAY_ICONS[appointment_type])} {appointment_type}"
        day = day_date(self.svs_conn, guild_id, appointment_type, battle_saturday)
        return f"{title} · {date_text(day)}" if day else title

    def closing_text(self, guild_id: int, appointment_type: str, state: DayState) -> str | None:
        if state.closed:
            return CLOSED_LABEL
        closes_at = day_closes_at(self.svs_conn, guild_id, appointment_type, state.battle_saturday)
        return f"Sign-ups close <t:{int(closes_at.timestamp())}:f>" if closes_at else None

    def day_description(self, guild_id: int, appointment_type: str, state: DayState, taken: int, total: int) -> str:
        if state.mode == "apply":
            count = f"{application_count(self.svs_conn, guild_id, appointment_type)} applied"
        else:
            count = f"{taken} of {total} taken"
        if state.mode == "off":
            return count
        closing = self.closing_text(guild_id, appointment_type, state)
        header = f"{closing} · {count}" if closing else count
        return header if state.closed else f"{header}\n\n{HOW_TO[state.mode]}"

    def day_state(self, guild_id: int, appointment_type: str, now: datetime | None = None) -> DayState:
        now = now or utc_now()
        saturday = self.battle_saturday(guild_id, now)
        closed = is_day_closed(self.svs_conn, guild_id, appointment_type, now, saturday)
        return DayState(self.current_mode(guild_id), saturday, closed)

    def closed_by_time(self, guild_id: int, appointment_type: str, state: DayState | None = None) -> bool:
        now = utc_now()
        saturday = state.battle_saturday if state else self.battle_saturday(guild_id, now)
        return closed_by_time(self.svs_conn, guild_id, appointment_type, now, saturday)

    def day_slots(self, guild_id: int) -> list[str]:
        return day_slots(self.svs_conn, guild_id)

    def build_day_embed(self, guild_id: int, appointment_type: str, state: DayState | None = None) -> discord.Embed:
        state = state or self.day_state(guild_id, appointment_type)
        slots = self.day_slots(guild_id)
        booked = self.booked_slots(guild_id, appointment_type)
        taken = sum(1 for slot in slots if slot in booked)
        style = list_style(self.svs_conn, guild_id)
        embed = discord.Embed(
            title=self.day_title(guild_id, appointment_type, state.battle_saturday),
            description=self.day_description(guild_id, appointment_type, state, taken, len(slots)),
            color=theme.emColor1,
        )
        day = day_date(self.svs_conn, guild_id, appointment_type, state.battle_saturday)
        letter = read_style(self.svs_conn, guild_id)

        def clock_for(slot: str) -> str:
            return slot_clock(slot, letter, day)

        off = minister_reminders.off_times(self.svs_conn, self.users_conn, guild_id, appointment_type)
        for title, block in zip(BLOCK_TITLES, slot_blocks(slots)):
            text = fit_slot_field(
                block_lines(block, booked, style, clock_for=clock_for, off_slots=off), FIELD_LIMIT)
            for name, value in pack_block_fields(title, text):
                embed.add_field(name=name, value=value, inline=False)
        return embed

    def day_view(self, guild_id: int, appointment_type: str, state: DayState | None = None) -> DayPostView:
        state = state or self.day_state(guild_id, appointment_type)
        return DayPostView(self, appointment_type, state.mode, state.closed)

    async def find_channel(self, channel_id: int):
        channel = self.bot.get_channel(channel_id)
        if channel is not None:
            return channel
        try:
            return await self.bot.fetch_channel(channel_id)
        except (discord.NotFound, discord.Forbidden):
            return None

    async def day_channel(self, guild_id: int, appointment_type: str):
        channel_id = self.reference(guild_id, f"{appointment_type} channel")
        if channel_id is None:
            return None
        channel = await self.find_channel(channel_id)
        if channel is None:
            logger.warning(f"Minister post: channel {channel_id} for {appointment_type} not found, post not updated")
        return channel

    async def publish_day_post(self, guild_id: int, appointment_type: str, channel) -> None:
        state = self.day_state(guild_id, appointment_type)
        embed, view = self.build_day_embed(guild_id, appointment_type, state), self.day_view(guild_id, appointment_type, state)
        message_id = self.reference(guild_id, appointment_type)
        if message_id is not None:
            try:
                await channel.get_partial_message(message_id).edit(
                    content=None, embed=embed, view=view, allowed_mentions=QUIET_MENTIONS)
                return
            except discord.NotFound:
                logger.info(f"Minister post: the {appointment_type} post was deleted, posting it again")
                message_id = None
            except discord.HTTPException as e:
                if e.status != 400:
                    raise
                logger.info(f"Minister post: the {appointment_type} post is from bot v3, posting it again")
        message = await channel.send(embed=embed, view=view, allowed_mentions=QUIET_MENTIONS)
        self.store_reference(guild_id, appointment_type, message.id)
        if message_id is not None:
            with contextlib.suppress(discord.HTTPException):
                await channel.get_partial_message(message_id).delete()

    async def refresh_day_post(self, guild_id: int, appointment_type: str) -> bool:
        try:
            channel = await self.day_channel(guild_id, appointment_type)
            if channel is None:
                return False
            # A refresh already waiting for the lock reads the latest state when it runs, so this one can stop.
            if (guild_id, appointment_type) in self.waiting_refreshes:
                return True
            await self.publish_when_free(guild_id, appointment_type, channel)
            return True
        except discord.HTTPException as e:
            logger.warning(f"Minister post: could not update the {appointment_type} post: {e}")
        except Exception as e:
            logger.error(f"Minister post: {appointment_type} post update failed: {e}")
        return False

    async def publish_when_free(self, guild_id: int, appointment_type: str, channel) -> None:
        lock = self.post_locks.setdefault((guild_id, appointment_type), asyncio.Lock())
        self.waiting_refreshes.add((guild_id, appointment_type))
        try:
            await lock.acquire()
        finally:
            self.waiting_refreshes.discard((guild_id, appointment_type))
        try:
            await self.publish_day_post(guild_id, appointment_type, channel)
        finally:
            lock.release()

    async def refresh_days(self, guild_id: int, days) -> bool:
        results = await asyncio.gather(*(self.refresh_day_post(guild_id, day) for day in days))
        return all(results)

    def can_change(self, guild_id: int, appointment_type: str, mode: str = "fcfs", state: DayState | None = None) -> bool:
        state = state or self.day_state(guild_id, appointment_type)
        return state.mode == mode and not state.closed

    def refusal_text(self, appointment_type: str, state: DayState) -> str:
        text = SIGNUPS_CLOSED if state.closed else MODE_SWITCHED.get(state.mode, SIGNUPS_CLOSED)
        return text.format(day=appointment_type)

    async def reply_refused(self, interaction: discord.Interaction, appointment_type: str,
                            state: DayState | None = None):
        await reply_privately(interaction, self.day_title(interaction.guild.id, appointment_type, None),
                              self.refusal_text(appointment_type, state))

    async def start_signup(self, interaction: discord.Interaction, appointment_type: str):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, state=state):
            await self.reply_refused(interaction, appointment_type, state)
            return

        async def next_step(inter, fid):
            await self.show_pick_time(inter, appointment_type, fid, state=same_click(inter, interaction, state))
        flow = IdentityFlow(self.bot, self.svs_conn, self.users_conn, guild_id, next_step,
                            lambda days: self.refresh_days(guild_id, days))
        await flow.start(interaction)

    async def ask_tag(self, interaction: discord.Interaction, fid: int, back, typed: str | None = None):
        guild_id = interaction.guild.id

        async def submitted(inter, tag_text, _name):
            tag = normalise_tag(tag_text)
            if tag is None:
                async def again(retry):
                    await self.ask_tag(retry, fid, back, tag_text.strip()[:12])
                await reply_privately(inter, "Alliance tag", TAG_INVALID, RetryView("Try again", again))
                return
            days = set_player_tag(self.svs_conn, guild_id, fid, tag)
            await back(inter, TAG_SAVED.format(tag=tag))
            await self.refresh_days(guild_id, days)
        await interaction.response.send_modal(TagModal(submitted, False, typed or player_tag(self.svs_conn, fid)))

    def booking_notice(self, guild_id: int, appointment_type: str, fid: int) -> str | None:
        time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        return None if time is None else f"{REGISTERED.format(day=appointment_type, time=time)}. {MOVE_HINT}"

    async def show_pick_time(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                             notice: str | None = None, with_back: bool = False, state: DayState | None = None):
        guild_id = interaction.guild.id
        state = state or self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, state=state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        notice = notice or self.booking_notice(guild_id, appointment_type, fid)
        title = self.day_title(interaction.guild.id, appointment_type, None)
        taken = taken_times(self.svs_conn, guild_id, appointment_type)
        free = [slot for slot in self.day_slots(guild_id) if slot not in taken]
        if not free:
            no_free = NO_FREE_SLOTS.format(day=appointment_type)
            await reply_privately(interaction, title, no_free if notice is None else f"{notice}\n\n{no_free}")
            return
        usual = usual_slot(self.svs_conn, guild_id, fid, appointment_type)
        time = usual if usual in free else None
        view = PickTimeView(self, appointment_type, fid, free, usual, block_of(time) if time else None, time,
                            with_back)
        text = PICK_TIME_TEXT if notice is None else f"{notice}\n\n{PICK_TIME_TEXT}"
        await reply_privately(interaction, title, text, view)

    async def show_booking(self, interaction: discord.Interaction, appointment_type: str, fid: int, time: str,
                           editable: bool, notice: str | None = None):
        view = MySlotView(self, appointment_type, fid) if editable else None
        text = REGISTERED.format(day=appointment_type, time=time)
        await reply_privately(interaction, self.day_title(interaction.guild.id, appointment_type, None),
                              text if notice is None else f"{notice}\n\n{text}", view)

    async def take_slot(self, interaction: discord.Interaction, appointment_type: str, fid: int, time: str):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, state=state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        old_time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        tag = player_tag(self.svs_conn, fid)
        alliance = member_alliance(self.users_conn, fid)
        if not book_slot(self.svs_conn, guild_id, fid, appointment_type, time, tag, alliance, SOURCE_BUTTON):
            await self.show_pick_time(interaction, appointment_type, fid, notice=SLOT_TAKEN, state=state)
            return
        await self.show_booking(interaction, appointment_type, fid, time, editable=True)
        await self.record_change(guild_id, interaction.user, appointment_type, fid, alliance, old_time, time)

    async def cancel_booking(self, interaction: discord.Interaction, appointment_type: str, fid: int):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, state=state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        title = self.day_title(interaction.guild.id, appointment_type, None)
        old_time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        if old_time is None or not free_slot(self.svs_conn, guild_id, fid, appointment_type):
            await reply_privately(interaction, title, NO_BOOKING.format(day=appointment_type))
            return
        await reply_privately(interaction, title, SLOT_CANCELLED.format(day=appointment_type))
        await self.record_change(guild_id, interaction.user, appointment_type, fid, member_alliance(self.users_conn, fid),
                                 old_time, None)

    async def show_my_slot(self, interaction: discord.Interaction, appointment_type: str):
        title = self.day_title(interaction.guild.id, appointment_type, None)
        fid = resolve_identity(self.svs_conn, self.users_conn, interaction.user.id)
        if fid is None:
            button = SIGNUP_LABELS.get(self.current_mode(interaction.guild.id), SIGNUP_LABELS["fcfs"])
            await reply_privately(interaction, title, NOT_LINKED.format(button=button))
            return
        await self.show_slot_of(interaction, appointment_type, fid)

    async def show_slot_of(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                           notice: str | None = None):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if state.mode == "apply" and get_application(self.svs_conn, guild_id, fid, appointment_type) is not None:
            await self.show_application(interaction, appointment_type, fid, editable=not state.closed, notice=notice)
            return
        time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        if time is None:
            missing = NO_APPLICATION if state.mode == "apply" else NO_BOOKING
            await reply_privately(interaction, self.day_title(interaction.guild.id, appointment_type, None),
                                  missing.format(day=appointment_type))
            return
        await self.show_booking(interaction, appointment_type, fid, time,
                                editable=state.mode == "fcfs" and not state.closed, notice=notice)

    async def start_application(self, interaction: discord.Interaction, appointment_type: str):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, "apply", state):
            await self.reply_refused(interaction, appointment_type, state)
            return

        async def next_step(inter, fid):
            await self.open_apply_form(inter, appointment_type, fid, state=same_click(inter, interaction, state))
        flow = IdentityFlow(self.bot, self.svs_conn, self.users_conn, guild_id, next_step,
                            lambda days: self.refresh_days(guild_id, days))
        await flow.start(interaction)

    async def open_apply_form(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                              window: tuple[int | None, int | None] | None = None,
                              answers: dict[str, str] | None = None, notice: str | None = None,
                              state: DayState | None = None):
        guild_id = interaction.guild.id
        state = state or self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, "apply", state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        if is_modal_submit(interaction):
            await self.offer_apply_form(interaction, appointment_type, fid, window, answers, notice)
            return
        if window is None:
            window_from, window_until, answers = preset_window(self.svs_conn, guild_id, fid, appointment_type)
        else:
            window_from, window_until = window
        fields = get_fields(self.svs_conn, guild_id, appointment_type)
        await interaction.response.send_modal(
            ApplyModal(self, fid, appointment_type, fields, window_from, window_until, answers or {}))

    async def offer_apply_form(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                               window: tuple[int | None, int | None] | None, answers: dict[str, str] | None,
                               notice: str | None):
        async def reopen(inter):
            await self.open_apply_form(inter, appointment_type, fid, window, answers)
        text = notice or APPLY_CONTINUE.format(day=appointment_type)
        view = RetryView("Try again" if notice else "Continue", reopen)
        await reply_privately(interaction, self.day_title(interaction.guild.id, appointment_type, None), text, view)

    def application_text(self, guild_id: int, appointment_type: str, fid: int) -> str:
        application = get_application(self.svs_conn, guild_id, fid, appointment_type)
        lines = [APPLICATION_IN.format(day=appointment_type), "",
                 f"**Online:** {window_text(application['window_from'], application['window_until'])}"]
        for field in get_fields(self.svs_conn, guild_id, appointment_type):
            value = application["values"].get(field["label"])
            if value is not None:
                lines.append(f"**{escape_markdown(field['label'])}:** {field_text(field['label'], value)}")
        if POINTS_LABEL in application["values"]:
            lines.append(f"**{POINTS_LABEL}:** {amount_text(application['values'][POINTS_LABEL])}")
        time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        lines.append(f"**Your slot:** {time} UTC" if time else NO_SLOT_YET)
        return "\n".join(lines)

    async def show_application(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                               editable: bool, notice: str | None = None):
        text = self.application_text(interaction.guild.id, appointment_type, fid)
        view = ApplicationView(self, appointment_type, fid) if editable else None
        await reply_privately(interaction, self.day_title(interaction.guild.id, appointment_type, None),
                              text if notice is None else f"{notice}\n\n{text}", view)

    async def submit_application(self, interaction: discord.Interaction, appointment_type: str, fid: int,
                                 window_from: int, window_until: int, answers: dict[str, str]):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, "apply", state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        values, invalid = parse_answers(answers)
        problem = WINDOW_SAME if window_from == window_until else (
            None if invalid is None else FIELD_INVALID.format(label=escape_markdown(invalid)))
        if problem is not None:
            await self.open_apply_form(interaction, appointment_type, fid, (window_from, window_until), answers,
                                       problem, state)
            return
        old_time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        before = get_application(self.svs_conn, guild_id, fid, appointment_type)
        save_application(self.svs_conn, guild_id, fid, appointment_type, window_from, window_until, values, SOURCE_BUTTON,
                         utc_now().isoformat())
        freed = old_time if old_time and booked_time(self.svs_conn, guild_id, fid, appointment_type) is None else None
        notice = SLOT_FREED.format(time=freed) if freed else None
        await self.show_application(interaction, appointment_type, fid, editable=True, notice=notice)
        await self.log_application(guild_id, interaction.user, appointment_type, fid, "sent" if before is None else "changed",
                                   before)
        await self.after_application_change(guild_id, interaction.user, appointment_type, fid, freed)

    async def withdraw(self, interaction: discord.Interaction, appointment_type: str, fid: int):
        guild_id = interaction.guild.id
        state = self.day_state(guild_id, appointment_type)
        if not self.can_change(guild_id, appointment_type, "apply", state):
            await self.reply_refused(interaction, appointment_type, state)
            return
        title = self.day_title(interaction.guild.id, appointment_type, None)
        if get_application(self.svs_conn, guild_id, fid, appointment_type) is None:
            await reply_privately(interaction, title, NO_APPLICATION.format(day=appointment_type))
            return
        old_time = booked_time(self.svs_conn, guild_id, fid, appointment_type)
        withdraw_application(self.svs_conn, guild_id, fid, appointment_type)
        await reply_privately(interaction, title, APPLICATION_WITHDRAWN.format(day=appointment_type))
        await self.log_application(guild_id, interaction.user, appointment_type, fid, "withdrawn")
        await self.after_application_change(guild_id, interaction.user, appointment_type, fid, old_time)

    async def after_application_change(self, guild_id: int, user, appointment_type: str, fid: int,
                                       freed_time: str | None):
        if freed_time is None:
            await self.refresh_days(guild_id, [appointment_type])
        else:
            await self.record_change(guild_id, user, appointment_type, fid, member_alliance(self.users_conn, fid),
                                     freed_time, None)

    async def record_change(self, guild_id: int, user, appointment_type: str, fid: int, alliance: int,
                            old_time: str | None, new_time: str | None, alliance_tag: str | None = None,
                            refresh: bool = True):
        await self.record_history(guild_id, user, appointment_type, fid, alliance, old_time, new_time)
        title, text, verb, color = SLOT_LOGS[slot_action(old_time, new_time)]
        description = text.format(player=self.log_line(fid, alliance_tag), old=old_time, new=new_time)
        await self.send_log(guild_id, title.format(day=appointment_type), description, user, verb, color, fid)
        if refresh:
            await self.refresh_days(guild_id, [appointment_type])

    async def record_history(self, guild_id: int, user, appointment_type: str, fid: int, alliance: int,
                             old_time: str | None, new_time: str | None):
        schedule = self.bot.get_cog("MinisterSchedule")
        if schedule is not None:
            await schedule.log_change(
                guild_id, slot_action(old_time, new_time), user, appointment_type=appointment_type, fid=fid,
                nickname=self.nickname(fid), old_time=old_time, new_time=new_time,
                alliance_name=alliance_name(self.alliance_conn, alliance),
            )

    def log_line(self, fid: int, alliance_tag: str | None = None) -> str:
        return log_player(self.svs_conn, self.users_conn, self.alliance_conn, fid, alliance_tag)

    def application_log_text(self, guild_id: int, appointment_type: str, fid: int, before: dict | None) -> str:
        application = get_application(self.svs_conn, guild_id, fid, appointment_type)
        window = window_text(application["window_from"], application["window_until"])
        old_window = before and window_text(before["window_from"], before["window_until"])
        lines = [self.log_line(fid), with_old_value(f"Online {window}", window, old_window)]
        for label, value in application["values"].items():
            old_value = before and before["values"].get(label)
            amount = field_text(label, value)
            lines.append(with_old_value(f"{escape_markdown(label)}: {amount}", amount,
                                        None if old_value is None else field_text(label, old_value)))
        return "\n".join(lines)

    async def log_application(self, guild_id: int, user, appointment_type: str, fid: int, action: str,
                              before: dict | None = None):
        title, verb, color = APPLICATION_LOGS[action]
        text = self.log_line(fid) if action == "withdrawn" else self.application_log_text(
            guild_id, appointment_type, fid, before)
        await self.send_log(guild_id, title.format(day=appointment_type), text, user, verb, color, fid)

    async def send_log(self, guild_id: int, title: str, description: str, user, verb: str, color: str,
                       fid: int | None = None):
        embed = discord.Embed(title=title, description=description, color=getattr(theme, color))
        if fid is not None:
            embed.set_thumbnail(url=await log_avatar_url(fid))
        await self.post_log(guild_id, embed, user, verb)

    async def post_log(self, guild_id: int, embed: discord.Embed, user=None, verb: str | None = None):
        if user is not None:
            set_actor(embed, user, verb)
        channel_id = self.reference(guild_id, LOG_CONTEXT)
        if channel_id is None:
            return
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            logger.warning(f"Minister post: the minister log channel {channel_id} can't be found, nothing was logged")
            return
        try:
            await channel.send(embed=embed)
        except discord.HTTPException as e:
            logger.warning(f"Minister post: could not post to the minister log channel: {e}")


def set_actor(embed: discord.Embed, user, verb: str) -> None:
    avatar = getattr(user, "display_avatar", None) or getattr(user, "avatar", None)
    embed.set_author(name=f"{verb} {user.display_name}", icon_url=getattr(avatar, "url", None))


async def setup(bot):
    await bot.add_cog(MinisterPost(bot))
