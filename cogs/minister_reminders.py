"""Direct messages before a minister slot.

Leads are whole minutes in ``minister_reminder_leads``, kept per server. The
table starts empty, so reminders are off until an admin adds a lead. Each lead sends one
DM. The instant is the UTC date assigned on
that minister day, stored as ``{day} date`` in ``reference``, plus the slot
clock. It is not a prep-day offset. One opt-out covers every player linked
to that Discord user. Each closed lead is recorded so it is not retried. The
minister log hears about that Discord user once for that day and slot. A
marker whose slot instant is before today's UTC midnight is dropped and not
reconsidered.
"""
import logging
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone

import discord
from discord.ext import tasks

from .pimp_my_bot import menu_timeout, safe_edit_message, theme

logger = logging.getLogger("bot")

SVS_PATH = "db/svs.sqlite"
USERS_PATH = "db/users.sqlite"

MIN_LEAD = 1
MAX_LEAD = 10080

BUTTON_LABEL = "Slot Reminders"
MENU_SENTENCE = "Send players a private message before their slot"
ADD_LABEL = "Add Time"
REMOVE_LABEL = "Remove Time"
MINUTES_LABEL = "Minutes before the slot"
ADD_PLACEHOLDER = f"A whole number from {MIN_LEAD} to {MAX_LEAD}"
REMOVE_PLACEHOLDER = "One of the times on the list"
STOP_LABEL = "Stop reminders"
RESUME_LABEL = "Resume reminders"
STOP_ID = "minister_reminder_stop"
RESUME_ID = "minister_reminder_resume"
ACTIVE_FOOTER = "Press Stop reminders to stop these messages for all your slots."
STOPPED_FOOTER = "Reminders are off. Press Resume reminders to get them again."
MEMBER_OFF = "Slot reminders off"
LINE_OFF = "(reminders off)"
SET_DENIED = "Only global administrators can change slot reminders."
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
SELECT a.guild_id, a.fid, a.appointment_type, a.time, r.context_id, l.minutes
FROM appointments AS a
JOIN minister_reminder_leads AS l
  ON l.guild_id = a.guild_id
JOIN reference AS r
  ON r.guild_id = a.guild_id
 AND r.context = a.appointment_type || ' date'
LEFT JOIN minister_reminder_sent AS s
  ON s.guild_id = a.guild_id
 AND s.appointment_type = a.appointment_type
 AND s.fid = a.fid
 AND s.lead_minutes = l.minutes
 AND s.slot_unix = r.context_id
      + CAST(substr(a.time, 1, 2) AS INTEGER) * 3600
      + CAST(substr(a.time, 4, 2) AS INTEGER) * 60
WHERE r.context_id IS NOT NULL
  AND s.outcome IS NULL
  AND (
        r.context_id
        + CAST(substr(a.time, 1, 2) AS INTEGER) * 3600
        + CAST(substr(a.time, 4, 2) AS INTEGER) * 60
      ) >= ?
  AND (
        r.context_id
        + CAST(substr(a.time, 1, 2) AS INTEGER) * 3600
        + CAST(substr(a.time, 4, 2) AS INTEGER) * 60
        - l.minutes * 60
      ) <= ?
ORDER BY a.guild_id, a.appointment_type, a.fid, l.minutes
"""


def date_key(activity_name: str) -> str:
    return f"{activity_name} date"


def read_day_unix(cursor, guild_id: int, activity_name: str):
    """Unix midnight assigned on this minister day, or None.

    A miss does not insert a row. This is the stored ``{day} date`` value,
    not a date derived from battle Saturday.
    """
    cursor.execute(
        "SELECT context_id FROM reference WHERE guild_id=? AND context=?",
        (guild_id, date_key(activity_name)),
    )
    row = cursor.fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0])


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


def dm_footer(embed: discord.Embed, stopped: bool) -> discord.Embed:
    return embed.set_footer(text=STOPPED_FOOTER if stopped else ACTIVE_FOOTER)


def dm_embed(day: str, time_slot: str, slot_unix_value: int, server: str | None = None) -> discord.Embed:
    embed = discord.Embed(title=f"{theme.bellIcon} Minister Slot Reminder",
                          description=dm_text(day, time_slot, slot_unix_value, server), color=theme.emColor1)
    return dm_footer(embed, False)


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
    except sqlite3.Error:
        return
    live = {}
    for guild_id, fid, day, time_slot in booked:
        day_unix = read_day_unix(cursor, guild_id, day)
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


def _due(conn, now: int) -> list[dict]:
    midnight = _utc_midnight(now)
    try:
        rows = conn.execute(_DUE_SQL, (midnight, int(now))).fetchall()
    except sqlite3.Error:
        return []
    due = []
    for guild_id, fid, day, time_slot, day_unix, lead in rows:
        try:
            instant = slot_unix(int(day_unix), time_slot)
        except (TypeError, ValueError):
            continue
        if instant < midnight:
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
    embed = discord.Embed(title=f"{theme.muteIcon} Reminder Not Delivered",
                          description=closed_message(nickname, item["fid"], item["day"], item["time"]),
                          color=theme.emColor4)
    await post.post_log(item["guild"], embed)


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
        embed = dm_embed(item["day"], item["time"], item["instant"], getattr(guild, "name", None))
        await user.send(embed=embed, view=dm_view(False))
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


async def _toggle(interaction, stopped: bool) -> None:
    with closing(sqlite3.connect(SVS_PATH, timeout=30.0)) as conn:
        set_stopped(conn, interaction.user.id, stopped)
    embeds = getattr(interaction.message, "embeds", None) or []
    changes = {"embed": dm_footer(embeds[0], stopped)} if embeds else {}
    await interaction.response.edit_message(view=dm_view(stopped), **changes)


class ReminderDmView(discord.ui.View):
    """Stop reminders, or Resume after this user has stopped."""

    def __init__(self, stopped: bool):
        super().__init__(timeout=None)
        if stopped:
            label, custom_id, turn_on, emoji = RESUME_LABEL, RESUME_ID, False, theme.bellIcon
        else:
            label, custom_id, turn_on, emoji = STOP_LABEL, STOP_ID, True, theme.muteIcon
        button = discord.ui.Button(
            label=label,
            style=discord.ButtonStyle.secondary,
            emoji=emoji,
            custom_id=custom_id,
        )

        async def callback(interaction, _turn=turn_on):
            await _toggle(interaction, _turn)

        button.callback = callback
        self.add_item(button)


def dm_view(stopped: bool) -> ReminderDmView:
    return ReminderDmView(stopped)


def leads_status(minutes: list[int]) -> str:
    if not minutes:
        return f"{theme.muteIcon} **Off.** Add a time to turn reminders on."
    shown = ", ".join(f"`{value}`" for value in minutes)
    return f"{theme.bellIcon} **On.** Minutes before each slot: {shown}"


def leads_embed(conn, guild_id: int, notice=None) -> discord.Embed:
    lead = f"{theme.verifiedIcon} **{notice}**\n\n" if notice else ""
    return discord.Embed(
        title=f"{theme.bellIcon} Slot Reminders",
        description=(
            f"{lead}Players with a linked Discord account get a private message before their minister slot. "
            "Each time on the list sends one message, and players can stop them with a button.\n\n"
            f"{leads_status(list_leads(conn, guild_id))}\n\n"
            f"{theme.addIcon} **{ADD_LABEL}**\n"
            f"└ Add a reminder, in minutes before the slot ({MIN_LEAD} to {MAX_LEAD})\n"
            f"{theme.minusIcon} **{REMOVE_LABEL}**\n"
            "└ Remove one of the times on the list"
        ),
        color=theme.emColor1 if notice is None else theme.emColor3,
    )


async def _allow_leads(cog, interaction) -> bool:
    guild = getattr(interaction, "guild", None)
    guild_id = guild.id if guild is not None else None
    _, is_global, _ = await cog.get_admin_permissions(interaction.user.id, guild_id)
    if is_global:
        return True
    await interaction.response.send_message(
        f"{theme.deniedIcon} {SET_DENIED}",
        ephemeral=True,
    )
    return False


class LeadModal(discord.ui.Modal):
    def __init__(self, cog, adding: bool):
        super().__init__(title="Add Reminder Time" if adding else "Remove Reminder Time")
        self.cog = cog
        self.adding = adding
        self.minutes = discord.ui.TextInput(
            label=MINUTES_LABEL,
            placeholder=ADD_PLACEHOLDER if adding else REMOVE_PLACEHOLDER,
            required=True,
            max_length=5,
            style=discord.TextStyle.short,
        )
        self.add_item(self.minutes)

    async def on_submit(self, interaction: discord.Interaction):
        if not await _allow_leads(self.cog, interaction):
            return
        try:
            minutes = parse_minutes(self.minutes.value)
        except ValueError as exc:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {exc}",
                ephemeral=True,
            )
            return
        if self.adding:
            error = add_lead(self.cog.svs_conn, interaction.guild.id, minutes)
            notice = f"Added a reminder {minutes} minutes before the slot"
        else:
            error = remove_lead(self.cog.svs_conn, interaction.guild.id, minutes)
            notice = f"Removed the {minutes}-minute reminder"
        if error is not None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {error}",
                ephemeral=True,
            )
            return
        await interaction.response.edit_message(
            embed=leads_embed(self.cog.svs_conn, interaction.guild.id, notice),
            view=LeadsView(self.cog),
        )


class LeadsView(discord.ui.View):
    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog

    @discord.ui.button(label=ADD_LABEL, style=discord.ButtonStyle.secondary, emoji=f"{theme.addIcon}", row=0)
    async def add_lead_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _allow_leads(self.cog, interaction):
            return
        await interaction.response.send_modal(LeadModal(self.cog, True))

    @discord.ui.button(label=REMOVE_LABEL, style=discord.ButtonStyle.secondary, emoji=f"{theme.minusIcon}", row=0)
    async def remove_lead_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await _allow_leads(self.cog, interaction):
            return
        await interaction.response.send_modal(LeadModal(self.cog, False))

    @discord.ui.button(label="Back", style=discord.ButtonStyle.primary, emoji=f"{theme.backIcon}", row=0)
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.show_settings_menu(interaction)


async def open_leads(cog, interaction) -> None:
    if not await _allow_leads(cog, interaction):
        return
    await safe_edit_message(
        interaction,
        embed=leads_embed(cog.svs_conn, interaction.guild.id),
        view=LeadsView(cog),
        content=None,
    )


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
        bot.add_view(ReminderDmView(stopped))
    if not reminder_loop.is_running():
        reminder_loop.start()


def stop() -> None:
    if reminder_loop.is_running():
        reminder_loop.cancel()
