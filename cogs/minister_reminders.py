"""Direct messages before a minister slot.

Leads are whole minutes in ``minister_reminder_leads``, kept per server. The
table starts empty, so reminders are off until an admin adds a lead. Each lead sends one
DM. The instant is the UTC date of the prep day leaders chose for that
minister day in this cycle, plus the slot clock. A day with no prep day sends
nothing. One opt-out covers every player linked
to that Discord user. Each closed lead is recorded so it is not retried. The
minister log hears about that Discord user once for that day and slot. A
marker whose slot instant is before today's UTC midnight is dropped and not
reconsidered.
"""
import logging
import os
import sqlite3
from calendar import timegm
from contextlib import closing
from datetime import datetime, timezone

import discord
from discord.ext import tasks

from . import ui_v2
from .notification_fields import FieldForm, field
from .pimp_my_bot import count_text, menu_timeout, require_global_admin, theme

logger = logging.getLogger("bot")

SVS_PATH = "db/svs.sqlite"
USERS_PATH = "db/users.sqlite"

MIN_LEAD = 1
MAX_LEAD = 10080

BUTTON_LABEL = "Slot Reminders"
ADD_LABEL = "Add Time"
MINUTES_LABEL = "Minutes before the slot"
STOP_LABEL = "Stop reminders"
RESUME_LABEL = "Resume reminders"
STOP_ID = "minister_reminder_stop"
RESUME_ID = "minister_reminder_resume"
ACTIVE_FOOTER = "Press Stop reminders to stop these messages for all your slots."
STOPPED_FOOTER = "Reminders are off. Press Resume reminders to get them again."
MEMBER_OFF = "Slot reminders off"
LINE_OFF = "(reminders off)"
SET_DENIED = "Only Global Admins can change slot reminders."
DUPLICATE = "That time is already on the list."
MISSING = "That time isn't on the list."
SKIP = "skip"
SENT = "sent"
CLOSED = "closed"

_bot = None

LEADS_TABLE = """CREATE TABLE IF NOT EXISTS {name} (
    guild_id INTEGER NOT NULL,
    minutes INTEGER NOT NULL,
    PRIMARY KEY (guild_id, minutes)
)"""

SENT_TABLE = """CREATE TABLE IF NOT EXISTS {name} (
    guild_id INTEGER NOT NULL,
    appointment_type TEXT NOT NULL,
    fid INTEGER NOT NULL,
    slot_unix INTEGER NOT NULL,
    lead_minutes INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    PRIMARY KEY (guild_id, appointment_type, fid, slot_unix, lead_minutes)
)"""

_DUE_SQL = """
SELECT a.guild_id, a.fid, a.appointment_type, a.time, l.minutes
FROM appointments AS a
JOIN minister_reminder_leads AS l
  ON l.guild_id = a.guild_id
ORDER BY a.guild_id, a.appointment_type, a.fid, l.minutes
"""


def read_day_unix(conn, guild_id: int, appointment_type: str):
    """Unix midnight of the prep day chosen for this minister day, or None."""
    from .minister_signup import _stored_date, day_date

    saturday = _stored_date(conn, guild_id, "cycle_saturday")
    day = day_date(conn, guild_id, appointment_type, saturday)
    return None if day is None else timegm(day.timetuple())


def slot_unix(day_unix: int, time_slot: str) -> int:
    """UTC instant: that day's stored 00:00:00 plus the slot HH:MM."""
    hour_text, minute_text = str(time_slot).split(":")
    hour = int(hour_text)
    minute = int(minute_text)
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(time_slot)
    return int(day_unix) + hour * 3600 + minute * 60


def range_message() -> str:
    return f"Enter a whole number of minutes from {MIN_LEAD} to {MAX_LEAD}. {MAX_LEAD} minutes is 7 days."


def dm_text(day: str, time_slot: str, slot_unix_value: int, server: str | None = None) -> str:
    unix = int(slot_unix_value)
    where = f" in **{server}**" if server else ""
    return f"Your **{day}** slot{where} starts <t:{unix}:R>, at `{time_slot}` UTC (<t:{unix}:t> your time)."


def closed_message(nickname, fid, day: str, time_slot: str) -> str:
    name = nickname if nickname else str(fid)
    return (f"**{name}** ({fid}) has private messages closed, so the reminder for "
            f"**{day}** at `{time_slot}` UTC wasn't delivered.")


def ensure_schema(conn) -> None:
    conn.execute(LEADS_TABLE.format(name="minister_reminder_leads"))
    conn.execute(
        """CREATE TABLE IF NOT EXISTS minister_reminder_opt_out (
            discord_id INTEGER PRIMARY KEY
        )"""
    )
    conn.execute(SENT_TABLE.format(name="minister_reminder_sent"))
    conn.commit()


def list_leads(conn, guild_id: int) -> list[int]:
    ensure_schema(conn)
    return [
        int(row[0])
        for row in conn.execute(
            "SELECT minutes FROM minister_reminder_leads WHERE guild_id=? ORDER BY minutes",
            (guild_id,),
        )
    ]


def _valid_lead(minutes) -> bool:
    if isinstance(minutes, bool) or not isinstance(minutes, int):
        return False
    return MIN_LEAD <= minutes <= MAX_LEAD


def add_lead(conn, guild_id: int, minutes: int):
    """Add one lead. Return an error sentence, or None when it was added."""
    if not _valid_lead(minutes):
        return range_message()
    ensure_schema(conn)
    row = conn.execute(
        "SELECT 1 FROM minister_reminder_leads WHERE guild_id=? AND minutes=?",
        (guild_id, minutes),
    ).fetchone()
    if row is not None:
        return DUPLICATE
    conn.execute(
        "INSERT INTO minister_reminder_leads (guild_id, minutes) VALUES (?, ?)",
        (guild_id, minutes),
    )
    conn.commit()
    return None


def remove_lead(conn, guild_id: int, minutes: int):
    """Remove one lead. Return an error sentence, or None when it was removed."""
    if not _valid_lead(minutes):
        return range_message()
    ensure_schema(conn)
    cur = conn.execute(
        "DELETE FROM minister_reminder_leads WHERE guild_id=? AND minutes=?",
        (guild_id, minutes),
    )
    if cur.rowcount == 0:
        conn.rollback()
        return MISSING
    conn.commit()
    return None


def parse_minutes(text: str) -> int:
    raw = (text or "").strip()
    if not raw.isascii() or not raw.isdigit():
        raise ValueError(range_message())
    value = int(raw)
    if not _valid_lead(value):
        raise ValueError(range_message())
    return value


def set_stopped(conn, discord_id, stopped: bool) -> None:
    ensure_schema(conn)
    if stopped:
        conn.execute(
            "INSERT OR IGNORE INTO minister_reminder_opt_out (discord_id) VALUES (?)",
            (int(discord_id),),
        )
    else:
        conn.execute(
            "DELETE FROM minister_reminder_opt_out WHERE discord_id=?",
            (int(discord_id),),
        )
    conn.commit()


def _is_opted_out(conn, discord_id: int) -> bool:
    try:
        row = conn.execute(
            "SELECT 1 FROM minister_reminder_opt_out WHERE discord_id=?",
            (int(discord_id),),
        ).fetchone()
    except sqlite3.Error:
        return False
    return row is not None


def _users_discord_id(users, fid: int):
    try:
        row = users.execute(
            "SELECT discord_id FROM users WHERE fid=?",
            (int(fid),),
        ).fetchone()
    except sqlite3.Error:
        return None
    if row is None or not row[0]:
        return None
    return int(row[0])


def discord_user(svs, users, fid: int):
    """The Discord user ``link_owner`` already resolves for this player."""
    from .minister_post import link_owner

    try:
        return link_owner(svs, users, int(fid))
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower() and "minister_players" in str(exc).lower():
            return _users_discord_id(users, fid)
        raise


def _nickname(svs, users, fid: int):
    try:
        row = users.execute(
            "SELECT nickname FROM users WHERE fid=?",
            (int(fid),),
        ).fetchone()
    except sqlite3.Error:
        row = None
    if row is not None and row[0]:
        return row[0]
    try:
        row = svs.execute(
            "SELECT nickname FROM minister_players WHERE fid=?",
            (int(fid),),
        ).fetchone()
    except sqlite3.Error:
        return None
    if row is None or not row[0]:
        return None
    return row[0]


def stopped_member_fids(fids) -> set[int]:
    """Players on this page whose Discord user has stopped reminders."""
    ids = []
    for value in fids:
        try:
            ids.append(int(value))
        except (TypeError, ValueError):
            continue
    if not ids or not os.path.isfile(SVS_PATH) or not os.path.isfile(USERS_PATH):
        return set()
    try:
        svs = sqlite3.connect(SVS_PATH, timeout=30.0)
        users = sqlite3.connect(USERS_PATH, timeout=30.0)
    except sqlite3.Error:
        return set()
    try:
        stopped = set()
        for fid in ids:
            try:
                owner = discord_user(svs, users, fid)
            except sqlite3.Error:
                continue
            if owner is not None and _is_opted_out(svs, owner):
                stopped.add(fid)
        return stopped
    finally:
        svs.close()
        users.close()


def off_times(svs, users, guild_id: int, appointment_type: str) -> set[str]:
    """Slot clocks on this day whose player has stopped reminders."""
    try:
        rows = svs.execute(
            "SELECT time, fid FROM appointments WHERE guild_id=? AND appointment_type=?",
            (guild_id, appointment_type),
        ).fetchall()
    except sqlite3.Error:
        return set()
    stopped = set()
    for time_slot, fid in rows:
        try:
            owner = discord_user(svs, users, fid)
        except sqlite3.Error:
            continue
        if owner is not None and _is_opted_out(svs, owner):
            stopped.add(str(time_slot))
    return stopped


def _utc_midnight(now: int) -> int:
    """00:00 UTC of the day that contains the loop's clock."""
    moment = int(now)
    return moment - moment % 86400


def drop_stale(conn) -> None:
    """Drop reminder rows whose slot instant is no longer this player's slot."""
    try:
        names = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
    except sqlite3.Error:
        return
    if "minister_reminder_sent" not in names or "appointments" not in names:
        return
    cursor = conn.cursor()
    sent = cursor.execute(
        """SELECT guild_id, appointment_type, fid, slot_unix, lead_minutes
           FROM minister_reminder_sent"""
    ).fetchall()
    if not sent:
        return
    try:
        booked = cursor.execute(
            "SELECT guild_id, fid, appointment_type, time FROM appointments"
        ).fetchall()
        starts = _day_starts(conn, booked)
    except sqlite3.Error:
        return
    live = {}
    for guild_id, fid, day, time_slot in booked:
        day_unix = starts[(guild_id, day)]
        if day_unix is None:
            continue
        try:
            live[(guild_id, day, int(fid))] = slot_unix(day_unix, time_slot)
        except (TypeError, ValueError):
            continue
    stale = [
        (guild_id, day, int(fid), int(slot_unix_value), int(lead))
        for guild_id, day, fid, slot_unix_value, lead in sent
        if live.get((guild_id, day, int(fid))) != int(slot_unix_value)
    ]
    if not stale:
        return
    cursor.executemany(
        """DELETE FROM minister_reminder_sent
           WHERE guild_id=? AND appointment_type=? AND fid=? AND slot_unix=? AND lead_minutes=?""",
        stale,
    )
    conn.commit()


def drop_before_today(conn, now: int) -> None:
    """Drop markers whose slot instant is before today's UTC midnight.

    A slot at that midnight stays. The delete runs in the database. The due
    query uses this same midnight, so a removed row is not written back.
    """
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            ("minister_reminder_sent",),
        ).fetchone()
    except sqlite3.Error:
        return
    if row is None:
        return
    cur = conn.execute(
        "DELETE FROM minister_reminder_sent WHERE slot_unix < ?",
        (_utc_midnight(now),),
    )
    if cur.rowcount:
        conn.commit()


def _day_starts(conn, rows) -> dict:
    """Unix midnight per (server, minister day) in rows that start with guild_id, fid, day."""
    return {(row[0], row[2]): read_day_unix(conn, row[0], row[2]) for row in rows}


def _due(conn, now: int) -> list[dict]:
    midnight = _utc_midnight(now)
    try:
        rows = conn.execute(_DUE_SQL).fetchall()
        starts = _day_starts(conn, rows)
        marked = set(conn.execute(
            "SELECT guild_id, appointment_type, fid, slot_unix, lead_minutes FROM minister_reminder_sent"
        ).fetchall())
    except sqlite3.Error:
        return []
    due = []
    for guild_id, fid, day, time_slot, lead in rows:
        day_unix = starts[(guild_id, day)]
        if day_unix is None:
            continue
        try:
            instant = slot_unix(day_unix, time_slot)
        except (TypeError, ValueError):
            continue
        if instant < midnight or instant - int(lead) * 60 > int(now):
            continue
        if (guild_id, day, int(fid), instant, int(lead)) in marked:
            continue
        due.append({
            "guild": guild_id,
            "fid": int(fid),
            "day": day,
            "time": str(time_slot),
            "instant": instant,
            "lead": int(lead),
            "started": int(now) >= instant,
        })
    return due


def _record(conn, item: dict, outcome: str) -> bool:
    cur = conn.execute(
        """INSERT OR IGNORE INTO minister_reminder_sent
           (guild_id, appointment_type, fid, slot_unix, lead_minutes, outcome)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (item["guild"], item["day"], item["fid"], item["instant"], item["lead"], outcome),
    )
    conn.commit()
    return cur.rowcount == 1


def _owned_fids(svs, users, discord_id: int) -> list[int]:
    candidates = set()
    try:
        rows = svs.execute(
            "SELECT fid FROM minister_players WHERE discord_id=?",
            (int(discord_id),),
        ).fetchall()
        candidates.update(int(row[0]) for row in rows)
    except sqlite3.Error:
        pass
    try:
        rows = users.execute(
            "SELECT fid FROM users WHERE discord_id=?",
            (int(discord_id),),
        ).fetchall()
        candidates.update(int(row[0]) for row in rows)
    except sqlite3.Error:
        pass
    return [
        fid for fid in candidates
        if discord_user(svs, users, fid) == int(discord_id)
    ]


def _already_closed(svs, users, discord_id, item: dict) -> bool:
    """True when this Discord user already has a closed row for this server, day and slot."""
    fids = _owned_fids(svs, users, discord_id)
    current = int(item["fid"])
    if current not in fids:
        fids.append(current)
    marks = ",".join("?" for _ in fids)
    row = svs.execute(
        f"""SELECT 1 FROM minister_reminder_sent
            WHERE outcome=?
              AND guild_id=?
              AND appointment_type=?
              AND slot_unix=?
              AND fid IN ({marks})
              AND NOT (fid=? AND lead_minutes=?)
            LIMIT 1""",
        (
            CLOSED,
            item["guild"],
            item["day"],
            item["instant"],
            *fids,
            current,
            int(item["lead"]),
        ),
    ).fetchone()
    return row is not None


async def _log_closed(bot, person, item: dict) -> None:
    post = bot.get_cog("MinisterPost")
    if post is None:
        return
    nickname = None if person is None else person[1]
    await post.send_log(item["guild"], f"{theme.muteIcon} Reminder not delivered",
                        closed_message(nickname, item["fid"], item["day"], item["time"]), color="emColor4")


async def _deliver(bot, svs, users, item: dict, person, opted: set[int]) -> None:
    if item["started"]:
        _record(svs, item, SKIP)
        return
    discord_id = None if person is None else person[0]
    if discord_id is None:
        _record(svs, item, SKIP)
        return
    if discord_id in opted:
        _record(svs, item, SKIP)
        return
    try:
        user = await bot.fetch_user(discord_id)
        guild = bot.get_guild(item["guild"])
        text = dm_text(item["day"], item["time"], item["instant"], getattr(guild, "name", None))
        await user.send(view=ReminderDm(False, text))
    except discord.Forbidden:
        if _record(svs, item, CLOSED) and not _already_closed(svs, users, discord_id, item):
            await _log_closed(bot, person, item)
        return
    except discord.NotFound:
        _record(svs, item, SKIP)
        return
    except discord.HTTPException as e:
        logger.warning(f"Minister reminder: could not message {discord_id}, trying again next minute: {e}")
        return
    _record(svs, item, SENT)


def _opted(conn, discord_ids) -> set[int]:
    ids = [int(value) for value in discord_ids if value is not None]
    if not ids:
        return set()
    marks = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"SELECT discord_id FROM minister_reminder_opt_out WHERE discord_id IN ({marks})",
        ids,
    ).fetchall()
    return {int(row[0]) for row in rows}


async def run_once(bot, *, now=None, svs=None, users=None) -> None:
    """One pass of the minute loop. Nothing is kept on the bot.

    Markers before today's UTC midnight are deleted here, and the due query
    uses that same midnight. ``--no-dm`` does not skip these messages.
    """
    moment = int(datetime.now(timezone.utc).timestamp()) if now is None else int(now)
    own_svs = svs is None
    own_users = users is None
    if own_svs:
        svs = sqlite3.connect(SVS_PATH, timeout=30.0)
    if own_users:
        users = sqlite3.connect(USERS_PATH, timeout=30.0)
    try:
        ensure_schema(svs)
        drop_before_today(svs, moment)
        drop_stale(svs)
        due = _due(svs, moment)
        roster = {}
        for fid in {item["fid"] for item in due}:
            roster[fid] = (discord_user(svs, users, fid), _nickname(svs, users, fid))
        opted = _opted(svs, [person[0] for person in roster.values()])
        for item in due:
            await _deliver(bot, svs, users, item, roster.get(item["fid"]), opted)
    finally:
        if own_svs:
            svs.close()
        if own_users:
            users.close()


def _sent_text(message) -> str:
    """The text of a reminder that was sent before, also by an older version of the bot."""
    if message.embeds:
        return message.embeds[0].description or ""
    texts = [part.content for part in discord.ui.LayoutView.from_message(message).walk_children()
             if isinstance(part, discord.ui.TextDisplay)]
    return texts[1] if len(texts) > 1 else ""


async def _toggle(interaction, stopped: bool) -> None:
    with closing(sqlite3.connect(SVS_PATH, timeout=30.0)) as conn:
        set_stopped(conn, interaction.user.id, stopped)
    await ReminderDm(stopped, _sent_text(interaction.message)).display(interaction)


class ReminderDm(ui_v2.MenuLayout):
    """The private message before a slot, with Stop reminders, or Resume once this player has stopped."""

    def __init__(self, stopped: bool, text: str = "Reminder"):
        super().__init__(timeout=None)
        if stopped:
            button = ui_v2.button(RESUME_LABEL, self.resume_clicked, emoji=theme.bellIcon)
            button.custom_id = RESUME_ID
        else:
            button = ui_v2.button(STOP_LABEL, self.stop_clicked, emoji=theme.muteIcon)
            button.custom_id = STOP_ID
        self.show(ui_v2.header(theme.bellIcon, "Minister Slot Reminder"), ui_v2.text(text),
                  ui_v2.note(STOPPED_FOOTER if stopped else ACTIVE_FOOTER), ui_v2.separator(), ui_v2.row(button))

    async def stop_clicked(self, interaction: discord.Interaction):
        await _toggle(interaction, True)

    async def resume_clicked(self, interaction: discord.Interaction):
        await _toggle(interaction, False)


class LeadsPage(ui_v2.GlobalAdminLayout):
    """How long before a slot the players get their private message. No times means reminders are off."""
    denial_text = SET_DENIED

    def __init__(self, cog, guild_id: int, notice: str = "", picked: int | None = None, page: int = 0):
        super().__init__(timeout=menu_timeout())
        self.cog, self.guild_id, self.picked, self.page = cog, guild_id, picked, page
        leads = list_leads(cog.svs_conn, guild_id)
        times = ", ".join(map(str, leads[:50])) + ("…" if len(leads) > 50 else "")
        status = (f"{theme.bellIcon} **On:** {times} minutes before the slot" if leads else
                  f"{theme.muteIcon} **Off.** Add a time to turn them on.")
        options = [discord.SelectOption(label=f"{count_text(minutes, 'minute')} before", value=str(minutes),
                                        default=minutes == picked) for minutes in leads]
        self.show(
            ui_v2.header(theme.bellIcon, BUTTON_LABEL),
            ui_v2.text("Players with a linked Discord account get a private message before their slot, and can stop "
                       "them with a button."),
            ui_v2.text(f"{status}\n{notice}" if notice else status),
            ui_v2.separator(),
            *ui_v2.paged_select("Pick a time to remove", options, self.time_picked, page, self.show_page,
                                empty="No reminder times"),
            ui_v2.row(ui_v2.button("Back", self.back_clicked, emoji=theme.backIcon),
                      ui_v2.button(ADD_LABEL, self.add_clicked, emoji=theme.addIcon, style=discord.ButtonStyle.primary),
                      ui_v2.button("Remove", self.remove_clicked, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger, disabled=picked is None)))

    async def reopen(self, interaction: discord.Interaction, notice: str):
        await LeadsPage(self.cog, self.guild_id, notice).display(interaction)

    async def show_page(self, interaction: discord.Interaction, page: int):
        await LeadsPage(self.cog, self.guild_id, page=page).display(interaction)

    async def time_picked(self, interaction: discord.Interaction):
        await LeadsPage(self.cog, self.guild_id, picked=int(interaction.data["values"][0]), page=self.page).display(interaction)

    async def add_clicked(self, interaction: discord.Interaction):
        async def save(interaction, text):
            if not await self.interaction_check(interaction):
                return
            minutes = parse_minutes(text)
            error = add_lead(self.cog.svs_conn, self.guild_id, minutes)
            if error is not None:
                raise ValueError(error)
            await self.reopen(interaction, f"{theme.verifiedIcon} Added {count_text(minutes, 'minute')} before the slot.")
        await interaction.response.send_modal(FieldForm("Add Reminder Time", save, minutes=field(
            MINUTES_LABEL, hint=f"A whole number from {MIN_LEAD} to {MAX_LEAD}", limit=5)))

    async def remove_clicked(self, interaction: discord.Interaction):
        remove_lead(self.cog.svs_conn, self.guild_id, self.picked)
        await self.reopen(interaction, f"{theme.verifiedIcon} Removed {count_text(self.picked, 'minute')} before the slot.")

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.show_settings_menu(interaction)


async def open_leads(cog, interaction) -> None:
    if await require_global_admin(interaction, SET_DENIED):
        await LeadsPage(cog, interaction.guild.id).display(interaction)


@tasks.loop(minutes=1)
async def reminder_loop():
    if _bot is None:
        return
    try:
        await run_once(_bot)
    except Exception:
        logger.exception("Minister reminder tick failed")


@reminder_loop.before_loop
async def _wait_until_ready():
    if _bot is not None:
        await _bot.wait_until_ready()


def start(bot) -> None:
    """The schedule cog calls this once. Slot reminders ignore ``--no-dm``."""
    global _bot
    _bot = bot
    for stopped in (False, True):
        bot.add_view(ReminderDm(stopped))
    if not reminder_loop.is_running():
        reminder_loop.start()


def stop() -> None:
    if reminder_loop.is_running():
        reminder_loop.cancel()
