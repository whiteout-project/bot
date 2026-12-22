"""
Minister archive. Stores and displays historical minister appointment data.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from datetime import datetime, timezone
from typing import NamedTuple
import json
from . import ui_v2
from .notification_fields import FieldForm, channel_picker, field, titled
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme
from .minister_signup import (
    CYCLE_LOCK, DAYS, EVENT_NAME, LTR_CLOSE, LTR_OPEN, SLOT_MODE_NAMES, alliance_name, appointments_are_scoped,
    cycle_archive_name, ensure_signup_schema, slot_label, write_archive, _put_setting,
)

logger = logging.getLogger('bot')
LINES_PER_PAGE = 25
ONLY_GLOBAL = "Only Global Admins can use the Event Archive."
ARCHIVE_COLUMNS = "archive_id, archive_name, created_at, created_by_name"


class Actor(NamedTuple):
    id: int
    display_name: str
    avatar: object = None


def archive_line(alliance_conn: sqlite3.Connection, row: tuple) -> str:
    time, fid, nickname, alliance_id, tag = row
    label = slot_label(alliance_name(alliance_conn, alliance_id), tag)
    prefix = f"{label} " if label else ""
    return f"`{time}` - {prefix}{LTR_OPEN}{nickname}{LTR_CLOSE} - {fid}"


def shown_date(timestamp: str) -> str:
    return datetime.fromisoformat(timestamp).strftime("%Y-%m-%d %H:%M")


def change_text(record: tuple) -> str:
    """One line of the change history."""
    timestamp, username, action, day, fid, nickname, old_time, new_time, _, additional_data = record
    details = json.loads(additional_data or "{}")
    if action == "time_slot_mode_change":
        old_mode, new_mode = (SLOT_MODE_NAMES.get(details.get(key), "?") for key in ("old_mode", "new_mode"))
        what = f"changed the time slot mode from {old_mode} to {new_mode}"
    else:
        what = {
            "add": f"added **{nickname}** to {day} at `{new_time}`",
            "remove": f"removed **{nickname}** from {day}",
            "reschedule": f"moved **{nickname}** from `{old_time}` to `{new_time}` ({day})",
            "clear_all": "cleared every day" if day == "All Types" else f"cleared {day}",
            "archive_created": f"saved the archive **{details.get('archive_name', 'Unknown')}**",
            "publish": f"published {day} ({count_text(details.get('placed', 0), 'player')} placed)",
            "discord_link": f"linked **{nickname or fid}** to <@{details.get('discord_id')}>",
        }.get(action, action)
    icon = {
        "add": theme.addIcon, "remove": theme.trashIcon, "reschedule": theme.refreshIcon, "clear_all": theme.trashIcon,
        "time_slot_mode_change": theme.timeIcon, "archive_created": theme.saveIcon, "publish": theme.announceIcon,
        "discord_link": theme.linkIcon,
    }.get(action, theme.listIcon)
    when = datetime.fromisoformat(timestamp).strftime("%m/%d %H:%M")
    return f"{icon} `{when}` **{username}** {what}"


class ArchivePage(ui_v2.GlobalAdminLayout):
    """A screen of the Event Archive, for Global Admins."""
    denial_text = ONLY_GLOBAL

    def __init__(self, cog, guild_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog, self.guild_id = cog, guild_id


class ArchiveMenu(ArchivePage):
    """Every saved schedule, saving the current one, and what changed since the last save."""

    def __init__(self, cog, guild_id: int, notice: str = "", page: int = 0):
        super().__init__(cog, guild_id)
        archives = cog.svs_conn.execute(
            f"""SELECT {ARCHIVE_COLUMNS}, (SELECT COUNT(*) FROM minister_archive_appointments a
                WHERE a.archive_id = m.archive_id) FROM minister_archives m
                WHERE guild_id = ? ORDER BY created_at DESC""", (guild_id,)).fetchall()
        options = [discord.SelectOption(label=name[:100], value=str(archive_id), emoji=theme.archiveIcon or None,
                                        description=f"{shown_date(created)} by {author} · {count_text(count, 'booking')}"[:100])
                   for archive_id, name, created, author, count in archives]
        self.show(
            ui_v2.header(theme.archiveIcon, "Event Archive"),
            ui_v2.text(notice or f"The minister schedules of past {EVENT_NAME} weeks."),
            ui_v2.separator(),
            *ui_v2.paged_select(f"Pick one of {count_text(len(archives), 'archive')}", options, self.archive_picked,
                                page, self.show_page, empty="No archives yet"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.saveIcon, "Save Current Schedule", "Keep a copy of all booked slots", ui_v2.button(
                "Save", self.save_clicked, style=discord.ButtonStyle.primary)),
            ui_v2.open_row(theme.documentIcon, "Change History", "Changes since the last archive", self.history_clicked),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.back_clicked, emoji=theme.backIcon)))

    async def show_page(self, interaction: discord.Interaction, page: int):
        await ArchiveMenu(self.cog, self.guild_id, page=page).display(interaction)

    async def archive_picked(self, interaction: discord.Interaction):
        await self.cog.show_archive_details(interaction, int(interaction.data["values"][0]))

    async def save_clicked(self, interaction: discord.Interaction):
        default = self.cog.default_archive_name(self.guild_id)

        async def save(interaction, name):
            await interaction.response.defer()
            await self.cog.save_current_schedule(interaction, name.strip() or default)
        await interaction.response.send_modal(FieldForm("Save Current Schedule", save, name=field("Name", default)))

    async def history_clicked(self, interaction: discord.Interaction):
        await self.cog.show_change_history(interaction)

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MinisterMenu").show_minister_channel_menu(interaction)


class ArchiveDetails(ArchivePage):
    """One saved schedule. Pick a day to see its slots."""

    def __init__(self, cog, guild_id: int, archive: tuple):
        super().__init__(cog, guild_id)
        self.archive_id, self.name, created, author = archive
        counts = dict(cog.svs_conn.execute(
            """SELECT appointment_type, COUNT(*) FROM minister_archive_appointments
               WHERE archive_id = ? GROUP BY appointment_type""", (self.archive_id,)).fetchall())
        self.booked = sum(counts.values())
        options = [discord.SelectOption(label=day, value=day, description=count_text(counts[day], "booking"))
                   for day in dict.fromkeys([*DAYS, *counts]) if day in counts]
        self.show(
            ui_v2.header(theme.archiveIcon, self.name),
            ui_v2.text(f"Archive {self.archive_id}, saved {shown_date(created)} by {author}.\n"
                       f"{count_text(self.booked, 'booking')} in total."),
            ui_v2.separator(),
            ui_v2.select("Pick a day to see its slots", options, self.day_picked, empty="No bookings in this archive"),
            ui_v2.row(ui_v2.button("Back", self.back_clicked, emoji=theme.backIcon),
                      ui_v2.button("Change History", self.history_clicked, emoji=theme.documentIcon,
                                   style=discord.ButtonStyle.primary),
                      ui_v2.button("Delete", self.delete_clicked, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger)))

    async def day_picked(self, interaction: discord.Interaction):
        await ArchiveDay(self.cog, self.guild_id, self.archive_id, interaction.data["values"][0]).display(interaction)

    async def history_clicked(self, interaction: discord.Interaction):
        await self.cog.show_change_history(interaction, self.archive_id)

    async def delete_clicked(self, interaction: discord.Interaction):
        async def confirm(interaction):
            await self.cog.delete_archive(interaction, self.archive_id)

        async def back(interaction):
            await self.cog.show_archive_details(interaction, self.archive_id)
        await ui_v2.ConfirmPage(
            f"Delete {self.name}?", f"This removes {count_text(self.booked, 'saved booking')} and the change history "
            "of this archive. It can't be undone.", "Delete", confirm, back, user_id=interaction.user.id).display(interaction)

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.show_archive_menu(interaction)


class ArchiveDay(ArchivePage):
    """The slots of one day of an archive, which can be posted in a channel."""

    def __init__(self, cog, guild_id: int, archive_id: int, day: str, page: int = 0, channel=None, notice: str = ""):
        super().__init__(cog, guild_id)
        self.archive_id, self.day, self.page, self.channel = archive_id, day, page, channel
        rows = cog.archive_rows(archive_id, day)
        self.lines = cog.archive_lines(rows)
        pages = max(1, -(-len(rows) // LINES_PER_PAGE))
        self.show(
            ui_v2.header(theme.listIcon, day),
            ui_v2.text(notice or f"{count_text(len(rows), 'booking')}. Times are in UTC."),
            ui_v2.separator(),
            ui_v2.listing(self.lines[page * LINES_PER_PAGE:(page + 1) * LINES_PER_PAGE] or ["No bookings."]),
            *ui_v2.pager(page, pages, lambda i: self.reopen(i, page=page - 1), lambda i: self.reopen(i, page=page + 1)),
            ui_v2.separator(),
            *titled(theme.announceIcon, "Post it in a channel", channel_picker(channel, self.channel_picked)),
            ui_v2.row(ui_v2.button("Back", self.back_clicked, emoji=theme.backIcon),
                      ui_v2.button("Post", self.post_clicked, emoji=theme.announceIcon,
                                   style=discord.ButtonStyle.primary, disabled=channel is None)))

    async def reopen(self, interaction: discord.Interaction, **changes):
        options = {"page": self.page, "channel": self.channel, **changes}
        await ArchiveDay(self.cog, self.guild_id, self.archive_id, self.day, **options).display(interaction)

    async def channel_picked(self, interaction: discord.Interaction, channel_id: int):
        await self.reopen(interaction, channel=interaction.guild.get_channel(channel_id))

    async def post_clicked(self, interaction: discord.Interaction):
        await interaction.response.defer()
        name = self.cog.archive_row(self.guild_id, self.archive_id)[1]
        for index in range(0, len(self.lines), LINES_PER_PAGE):
            title = f"{self.day} · {name}" + (" (continued)" if index else "")
            await ui_v2.send(self.channel, ui_v2.post(title, ui_v2.listing(self.lines[index:index + LINES_PER_PAGE])))
        await self.reopen(interaction, notice=f"{theme.verifiedIcon} Posted in {self.channel.mention}.")

    async def back_clicked(self, interaction: discord.Interaction):
        await self.cog.show_archive_details(interaction, self.archive_id)


class ChangeHistory(ArchivePage):
    """Who changed what in the schedule, newest first."""

    def __init__(self, cog, guild_id: int, records: list[tuple], archive_id: int | None, page: int = 0):
        super().__init__(cog, guild_id)
        self.records, self.archive_id = records, archive_id
        pages = max(1, -(-len(records) // LINES_PER_PAGE))
        where = f"in archive {archive_id}" if archive_id else "since the last archive"
        self.show(
            ui_v2.header(theme.documentIcon, "Change History"),
            ui_v2.text(f"{count_text(len(records), 'change')} {where}."),
            ui_v2.separator(),
            ui_v2.listing([change_text(record) for record in
                           records[page * LINES_PER_PAGE:(page + 1) * LINES_PER_PAGE]] or ["No changes yet."]),
            *ui_v2.pager(page, pages, lambda i: self.show_page(i, page - 1), lambda i: self.show_page(i, page + 1)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.back_clicked, emoji=theme.backIcon)))

    async def show_page(self, interaction: discord.Interaction, page: int):
        await ChangeHistory(self.cog, self.guild_id, self.records, self.archive_id, page).display(interaction)

    async def back_clicked(self, interaction: discord.Interaction):
        if self.archive_id:
            await self.cog.show_archive_details(interaction, self.archive_id)
        else:
            await self.cog.show_archive_menu(interaction)


class MinisterArchive(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.svs_conn = sqlite3.connect("db/svs.sqlite", timeout=30.0, check_same_thread=False)
        self.svs_cursor = self.svs_conn.cursor()
        self.users_conn = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.users_cursor = self.users_conn.cursor()

        # A refused rebuild leaves the file unchanged, including these tables.
        if not appointments_are_scoped(self.svs_conn):
            return

        # Create archive tables. guild_id is a column, not part of the primary key.
        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_archives (
                archive_id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                archive_name TEXT NOT NULL,
                created_at TIMESTAMP NOT NULL,
                created_by_id INTEGER NOT NULL,
                created_by_name TEXT NOT NULL
            );
        """)

        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_archive_appointments (
                archive_id INTEGER NOT NULL,
                fid INTEGER NOT NULL,
                appointment_type TEXT NOT NULL,
                time TEXT NOT NULL,
                alliance INTEGER NOT NULL,
                nickname TEXT NOT NULL,
                FOREIGN KEY (archive_id) REFERENCES minister_archives(archive_id)
            );
        """)
        self.svs_cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_minister_archive_fid "
            "ON minister_archive_appointments(fid, appointment_type, archive_id)"
        )

        self.svs_cursor.execute("""
            CREATE TABLE IF NOT EXISTS minister_change_history (
                history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                archive_id INTEGER,
                timestamp TIMESTAMP NOT NULL,
                discord_user_id INTEGER NOT NULL,
                discord_username TEXT NOT NULL,
                action_type TEXT NOT NULL,
                appointment_type TEXT,
                fid INTEGER,
                nickname TEXT,
                old_time TEXT,
                new_time TEXT,
                alliance_name TEXT,
                additional_data TEXT,
                guild_id INTEGER,
                FOREIGN KEY (archive_id) REFERENCES minister_archives(archive_id)
            );
        """)

        ensure_signup_schema(self.svs_conn)
        self.svs_conn.commit()

    async def cog_unload(self):
        """Close database connections when cog is unloaded."""
        try:
            self.svs_conn.close()
            self.users_conn.close()
        except Exception:
            pass

    async def show_archive_menu(self, interaction: discord.Interaction, notice: str = ""):
        if interaction.guild is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} This command must be used in a server, not in DMs.")
        elif not PermissionManager.is_admin(interaction.user.id)[1]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {ONLY_GLOBAL}")
        else:
            await ArchiveMenu(self, interaction.guild.id, notice).display(interaction)

    def default_archive_name(self, guild_id: int, now: datetime | None = None) -> str:
        post = self.bot.get_cog("MinisterPost")
        now = now or datetime.now(timezone.utc)
        saturday = post.battle_saturday(guild_id, now) if post else None
        return cycle_archive_name(saturday or now.date())

    def appointment_count(self, guild_id: int) -> int:
        return self.svs_conn.execute(
            "SELECT COUNT(*) FROM appointments WHERE guild_id = ?", (guild_id,)
        ).fetchone()[0]

    def archive_now(self, guild_id: int, name: str, actor_id: int, actor_name: str, finished_saturday=None) -> int:
        with self.svs_conn:
            archive_id = write_archive(self.svs_conn, self.users_conn, guild_id, name, actor_id, actor_name)
            if finished_saturday is not None:
                _put_setting(self.svs_conn, guild_id, "last_archived_saturday", finished_saturday.isoformat())
        return archive_id

    async def log_archive(self, guild_id: int, actor, archive_id: int, name: str) -> None:
        schedule = self.bot.get_cog("MinisterSchedule")
        if not schedule:
            return
        saved = self.svs_conn.execute("SELECT COUNT(*) FROM minister_archive_appointments WHERE archive_id = ?",
                                      (archive_id,)).fetchone()[0]
        details = {"archive_id": archive_id, "archive_name": name, "appointment_count": saved}
        await schedule.log_change(guild_id, action_type="archive_created", user=actor,
                                  additional_data=json.dumps(details), archive_id=archive_id)

    async def announce_clear(self, guild_id: int, actor, archive_id: int | None, cleared: int) -> None:
        schedule = self.bot.get_cog("MinisterSchedule")
        if not schedule:
            return
        details = {"archive_id": archive_id, "cleared_count": cleared, "post_archive_clear": True}
        await schedule.log_change(guild_id, action_type="clear_all", user=actor, appointment_type="All Types",
                                  additional_data=json.dumps(details))
        post = self.bot.get_cog("MinisterPost")
        if post:
            await post.send_log(guild_id, "Every day cleared",
                                f"{count_text(cleared, 'booking')} removed after archiving. Sign-ups start over for the "
                                f"next {EVENT_NAME}.", actor, "Cleared by", "emColor4")

    async def save_for_menu(self, guild_id: int, name: str, actor) -> tuple[int | None, int]:
        leaders = self.bot.get_cog("MinisterLeaders")
        async with CYCLE_LOCK:
            saved = self.appointment_count(guild_id)
            if not saved:
                return None, 0
            finished = leaders.finished_cycle(guild_id) if leaders else None
            return self.archive_now(guild_id, name, actor.id, actor.display_name, finished), saved

    async def save_current_schedule(self, interaction: discord.Interaction, name: str):
        """Saves the schedule, then offers to clear it for the next event."""
        archive_id, saved = await self.save_for_menu(interaction.guild.id, name, interaction.user)
        if archive_id is None:
            await self.show_archive_menu(interaction, f"{theme.warnIcon} Nobody is booked, so there is nothing to save.")
            return
        await self.log_archive(interaction.guild.id, interaction.user, archive_id, name)

        async def clear(interaction):
            await self.clear_all_after_archive(interaction, archive_id, name)

        async def keep(interaction):
            await self.show_archive_menu(interaction)
        page = ui_v2.ConfirmPage(
            f"Clear the schedule for the next {EVENT_NAME}?",
            f"{theme.verifiedIcon} Saved {count_text(saved, 'booking')} as **{name}**.\n\nClearing removes every booking "
            f"and application of all days, and sign-ups start over for the next {EVENT_NAME}.",
            "Clear All Days", clear, keep, user_id=interaction.user.id)
        await page.display(interaction)

    async def clear_all_after_archive(self, interaction: discord.Interaction, archive_id: int, name: str):
        await interaction.response.defer()
        await self.bot.get_cog("MinisterLeaders").start_new_cycle(
            interaction.guild.id, interaction.user, saved=(archive_id, name))
        await self.show_archive_menu(interaction, f"{theme.verifiedIcon} Every day is cleared and sign-ups are open for "
                                                  f"the next {EVENT_NAME}. The old schedule is saved as **{name}**.")

    def archive_row(self, guild_id: int, archive_id: int) -> tuple | None:
        return self.svs_conn.execute(
            f"SELECT {ARCHIVE_COLUMNS} FROM minister_archives WHERE archive_id = ? AND guild_id = ?",
            (archive_id, guild_id)).fetchone()

    async def show_archive_details(self, interaction: discord.Interaction, archive_id: int):
        archive = self.archive_row(interaction.guild.id, archive_id)
        if archive is None:
            await self.show_archive_menu(interaction, f"{theme.warnIcon} That archive was deleted.")
            return
        await ArchiveDetails(self, interaction.guild.id, archive).display(interaction)

    def archive_rows(self, archive_id: int, appointment_type: str) -> list[tuple]:
        return self.svs_conn.execute(
            """SELECT time, fid, nickname, alliance, alliance_tag FROM minister_archive_appointments
               WHERE archive_id = ? AND appointment_type = ? ORDER BY time""",
            (archive_id, appointment_type)).fetchall()

    def archive_lines(self, appointments) -> list[str]:
        alliance_conn = sqlite3.connect('db/alliance.sqlite')
        try:
            return [archive_line(alliance_conn, row) for row in appointments]
        finally:
            alliance_conn.close()

    async def delete_archive(self, interaction: discord.Interaction, archive_id: int):
        await interaction.response.defer()
        guild_id = interaction.guild.id
        archive = self.archive_row(guild_id, archive_id)
        if archive is None:
            await self.show_archive_menu(interaction, f"{theme.warnIcon} That archive was deleted already.")
            return
        _, name, created, author = archive
        with self.svs_conn:
            count = self.svs_conn.execute("DELETE FROM minister_archive_appointments WHERE archive_id = ?",
                                          (archive_id,)).rowcount
            self.svs_conn.execute("DELETE FROM minister_change_history WHERE archive_id = ?", (archive_id,))
            self.svs_conn.execute("DELETE FROM minister_archives WHERE archive_id = ?", (archive_id,))
        post = self.bot.get_cog("MinisterPost")
        if post:
            await post.send_log(guild_id, "Archive deleted",
                                f"**{name}** with {count_text(count, 'booking')}, saved {shown_date(created)} by {author}",
                                interaction.user, "Deleted by", "emColor2")
        await self.show_archive_menu(interaction, f"{theme.verifiedIcon} Deleted **{name}**.")

    async def show_change_history(self, interaction: discord.Interaction, archive_id: int | None = None,
                                  day: str | None = None, discord_id: int | None = None):
        """The changes since the last archive, or the ones saved with an archive."""
        records = self.svs_conn.execute(
            """SELECT timestamp, discord_username, action_type, appointment_type, fid, nickname, old_time, new_time,
                      alliance_name, additional_data FROM minister_change_history
               WHERE guild_id = ? AND archive_id IS ? AND (? IS NULL OR appointment_type = ?)
               AND (? IS NULL OR discord_user_id = ?) ORDER BY timestamp DESC""",
            (interaction.guild.id, archive_id, day, day, discord_id, discord_id)).fetchall()
        await ChangeHistory(self, interaction.guild.id, records, archive_id).display(interaction)


async def setup(bot):
    await bot.add_cog(MinisterArchive(bot))