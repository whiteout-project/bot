"""
Alliance management cog. Handles alliance CRUD, settings, and member listing.
"""
import discord
from discord import app_commands
from discord.ext import commands
import sqlite3
import asyncio
import logging
import os
from contextlib import closing
from . import ui_v2
from .alliance_menu import may_manage
from .db_helpers import add_missing_columns
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, theme

logger = logging.getLogger('alliance')


# Fail-closed denial when the gate can't read the lock (DB busy).
STATE_CHECK_UNAVAILABLE = (
    "Could not verify the alliance's state lock right now (database busy). "
    "Please try again in a moment."
)


def resolve_alliance_kid(alliance_id: int):
    """Read the alliance's LOCK state -> (ok, locked_kid). `locked_kid` is None unless the
    alliance is explicitly state-locked, so `kid` alone (an auto-bound home state) never
    rejects adds - only a deliberate lock does. ok=False means fail closed (read error)."""
    try:
        with sqlite3.connect("db/alliance.sqlite", timeout=30.0) as conn:
            row = conn.execute(
                "SELECT kid, COALESCE(state_locked, 0) FROM alliance_list WHERE alliance_id = ?",
                (alliance_id,),
            ).fetchone()
    except sqlite3.OperationalError as e:
        msg = str(e).lower()
        if "no such table" in msg or "no such column" in msg:
            return True, None  # pre-migration DB: lock feature absent -> unrestricted
        logger.warning(f"State gate read failed for alliance {alliance_id}: {e}")
        print(f"State gate read failed for alliance {alliance_id}: {e}")
        return False, None
    if not row:
        return True, None
    kid, locked = row
    return True, (kid if locked else None)


def state_lock_reason(alliance_kid, player_kid) -> "str | None":
    """Denial reason for this player kid against a resolved alliance kid, else None.

    The kid may be self-reported and unverified, so the wording never claims to know
    where the player actually is - it only states what the alliance accepts."""
    if alliance_kid is None:
        return None
    try:
        if player_kid is not None and int(player_kid) == int(alliance_kid):
            return None
    except (TypeError, ValueError):
        pass
    return f"This alliance only accepts members from State #{alliance_kid}."


def check_alliance_state(alliance_id: int, player_kid) -> "str | None":
    """Single-add gate: denial reason for one player kid, else None. Bulk adds
    should call resolve_alliance_kid once + state_lock_reason per player."""
    ok, alliance_kid = resolve_alliance_kid(alliance_id)
    if not ok:
        return STATE_CHECK_UNAVAILABLE
    return state_lock_reason(alliance_kid, player_kid)


# Tables that keep an alliance's ID after the alliance is deleted
KEPT_ALLIANCE_IDS = {
    "users": [("users", "alliance")],
    "settings": [("adminserver", "alliances_id"), ("adminserver_role", "alliances_id"),
                 ("redemption_summary_settings", "alliance_id")],
    "attendance": [("attendance_records", "alliance_id"), ("attendance_sessions", "alliance_id"),
                   ("ocr_name_alias", "alliance_id"), ("ocr_channel_settings", "alliance_id")],
    "discipline": [("discipline_records", "alliance_id")],
    "bear_data": [("bear_hunts", "alliance_id"), ("bear_name_alias", "alliance_id"),
                  ("bear_ocr_lang_stats", "alliance_id"), ("bear_farm_link", "main_alliance_id"),
                  ("bear_farm_link", "farm_alliance_id")],
    "svs": [("minister_archive_appointments", "alliance")],
}


def next_alliance_id(db_dir: str = "db") -> int:
    """An ID no alliance had before, so a new alliance never takes over what a deleted one left behind."""
    used = [0]
    for database, tables in {"alliance": [("alliance_list", "alliance_id")], **KEPT_ALLIANCE_IDS}.items():
        path = os.path.join(db_dir, f"{database}.sqlite")
        if not os.path.exists(path):
            continue
        with closing(sqlite3.connect(path, timeout=30.0)) as conn:
            for table, column in tables:
                try:
                    used.append(conn.execute(f"SELECT MAX(CAST({column} AS INTEGER)) FROM {table}").fetchone()[0] or 0)
                except sqlite3.OperationalError as e:
                    if "no such" not in str(e):
                        raise
    return max(used) + 1


def check_name_free(conn: sqlite3.Connection, name: str, alliance_id: int | None = None) -> None:
    """Raises IntegrityError when another alliance has this name. Not every database enforces it."""
    if conn.execute("SELECT 1 FROM alliance_list WHERE name = ? AND alliance_id IS NOT ?",
                    (name, alliance_id)).fetchone():
        raise sqlite3.IntegrityError(f"There already is an alliance named {name}")


def rename_alliance(alliance_id: int, name: str) -> None:
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn:
        check_name_free(conn, name, alliance_id)
        conn.execute("UPDATE alliance_list SET name = ? WHERE alliance_id = ?", (name, alliance_id))
        conn.commit()


def create_alliance(name: str, server_id: int, kid: int | None) -> int:
    alliance_id = next_alliance_id()
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
        check_name_free(conn, name)
        conn.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id, kid, state_locked) "
                     "VALUES (?, ?, ?, ?, 0)", (alliance_id, name, server_id, kid))
        conn.execute("INSERT INTO alliancesettings (alliance_id, channel_id, interval) VALUES (?, NULL, 0)",
                     (alliance_id,))
    with closing(sqlite3.connect('db/giftcode.sqlite', timeout=30.0)) as conn, conn:
        conn.execute("INSERT INTO giftcodecontrol (alliance_id, status) VALUES (?, 1)", (alliance_id,))
    return alliance_id


def set_home_state(alliance_id: int, kid: int | None) -> None:
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
        if kid is None:  # a lock can't point at nothing
            conn.execute("UPDATE alliance_list SET kid = NULL, state_locked = 0 WHERE alliance_id = ?", (alliance_id,))
        else:
            conn.execute("UPDATE alliance_list SET kid = ?, multistate = 0 WHERE alliance_id = ?", (kid, alliance_id))


def delete_alliance_data(alliance_id: int) -> tuple[int, list]:
    """(members deleted, its ID channels with their info messages). The alliance goes last: when a step fails,
    it still exists and its members aren't left without one."""
    def delete(database: str, *tables) -> int:
        with closing(sqlite3.connect(f'db/{database}.sqlite', timeout=30.0)) as conn, conn:
            return [conn.execute(f"DELETE FROM {table} WHERE {column} = ?", (alliance_id,)).rowcount
                    for table, column in tables][0]

    members = delete("users", ("users", "alliance"))
    PermissionManager.forget_alliance(alliance_id)
    delete("settings", ("alliance_logs", "alliance_id"))
    delete("giftcode", ("giftcode_channel", "alliance_id"), ("giftcodecontrol", "alliance_id"))
    with closing(sqlite3.connect('db/id_channel.sqlite', timeout=30.0)) as conn:
        id_channels = conn.execute("SELECT channel_id, info_message_id FROM id_channels WHERE alliance_id = ?",
                                   (alliance_id,)).fetchall()
    delete("id_channel", ("id_channels", "alliance_id"))
    delete("alliance", ("alliancesettings", "alliance_id"), ("alliance_list", "alliance_id"))
    return members, id_channels


def make_first_admin(user_id: int) -> bool:
    """Makes this person the Global Admin when the bot has no admins yet."""
    with closing(sqlite3.connect('db/settings.sqlite', timeout=30.0)) as conn, conn:
        if conn.execute("SELECT 1 FROM admin LIMIT 1").fetchone():
            return False
        conn.execute("INSERT INTO admin (id, is_initial) VALUES (?, 1)", (user_id,))
    PermissionManager._admin_cache = None
    return True


class Alliance(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self._create_table()

    def _create_table(self):
        with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alliance_list (
                    alliance_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    discord_server_id INTEGER,
                    kid INTEGER
                )
            """)
            # kid is the home state, NULL when it isn't set.
            add_missing_columns(conn, "alliance_list", {"discord_server_id": "INTEGER", "kid": "INTEGER"})

    @app_commands.command(name="settings", description="Open settings menu.")
    async def settings(self, interaction: discord.Interaction):
        try:
            me = interaction.guild.me if interaction.guild else None
            if interaction.guild and not (me and me.guild_permissions.administrator):
                await interaction.response.send_message(
                    f"Beeb boop {theme.robotIcon} I need **Administrator** permissions to function. "
                    "Go to server settings --> Roles --> find my role --> scroll down and turn on Administrator",
                    ephemeral=True)
                return

            first_time = make_first_admin(interaction.user.id)
            if first_time:
                await interaction.response.send_message(view=ui_v2.post(
                    f"{theme.newIcon} First Time Setup",
                    f"The bot had no admins yet, so **{interaction.user.name}** is now its Global Admin.\n"
                    "The Settings Menu opens in a moment."), ephemeral=True)
                await asyncio.sleep(3)

            if not PermissionManager.is_admin(interaction.user.id)[0]:
                await interaction.response.send_message(
                    "You do not have permission to access this menu.", ephemeral=True)
                return

            main_menu = self.bot.get_cog("MainMenu")
            if main_menu is None:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Main Menu module not found.", ephemeral=True)
            elif first_time:
                await main_menu.show_main_menu(interaction)
            else:
                menu = await main_menu.main_menu(interaction.user.id, interaction.guild_id)
                await interaction.response.send_message(view=menu, allowed_mentions=ui_v2.NO_PINGS)

        except Exception as e:
            if not any(error_code in str(e) for error_code in ["10062", "40060"]):
                logger.error(f"Settings command error: {e}")
                print(f"Settings command error: {e}")
            await ui_v2.tell(interaction, "An error occurred while processing your request.")

    def _alliance(self, alliance_id: int):
        """(name, kid) of an alliance, or None."""
        with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn:
            return conn.execute("SELECT name, kid FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()

    async def show_alliance(self, interaction: discord.Interaction, alliance_id: int, notice: str = ""):
        await self.bot.get_cog("MainMenu").show_alliance_hub(interaction, alliance_id, notice)

    async def show_alliances(self, interaction: discord.Interaction, notice: str = ""):
        await self.bot.get_cog("MainMenu").show_alliance_management(interaction, notice)

    async def show_add_alliance_for(self, interaction: discord.Interaction):
        if interaction.guild is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Alliances can only be added in a server.")
            return
        await interaction.response.send_modal(AddAllianceModal(self))

    async def show_edit_name_for(self, interaction: discord.Interaction, alliance_id: int):
        name, _ = self._alliance(alliance_id)
        await interaction.response.send_modal(EditNameModal(self, alliance_id, name))

    async def show_edit_state_for(self, interaction: discord.Interaction, alliance_id: int):
        _, kid = self._alliance(alliance_id)
        await interaction.response.send_modal(EditStateModal(self, alliance_id, kid))

    async def show_delete_alliance_for(self, interaction: discord.Interaction, alliance_id: int):
        name, _ = self._alliance(alliance_id)
        with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as conn:
            members = conn.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (alliance_id,)).fetchone()[0]

        async def confirm(click: discord.Interaction):
            if not await may_manage(click, alliance_id):
                return
            await click.response.defer()
            try:
                deleted = await self.delete_alliance(alliance_id)
            except Exception as e:
                logger.error(f"Error deleting alliance {alliance_id}: {e}")
                print(f"Error deleting alliance {alliance_id}: {e}")
                await self.show_alliance(click, alliance_id, f"{theme.deniedIcon} The alliance couldn't be deleted. "
                                                             "The error was written to the bot log.")
                return
            await self.show_alliances(
                click, f"{theme.verifiedIcon} Deleted **{name}** and its {count_text(deleted, 'member')}.")

        async def back(click: discord.Interaction):
            await self.show_alliance(click, alliance_id)

        await ui_v2.ConfirmPage(
            f"Delete {name}?",
            f"This deletes the alliance, its {count_text(members, 'member')}, its channel settings, its gift code settings "
            "and its admin assignments. Admins who only manage this alliance lose their access.\nIt can't be undone.",
            "Delete", confirm, back, user_id=interaction.user.id).display(interaction)

    async def delete_alliance(self, alliance_id: int) -> int:
        """Deletes an alliance with everything saved about it. Returns how many members went with it."""
        members, id_channels = await asyncio.to_thread(delete_alliance_data, alliance_id)
        id_channel_cog = self.bot.get_cog("AllianceIDChannel")
        for channel_id, info_message_id in id_channels if id_channel_cog else ():
            try:
                await id_channel_cog.remove_info_message(channel_id, info_message_id)
            except Exception as e:
                logger.warning(f"Could not remove ID channel info message in {channel_id}: {e}")
        return members


def parse_state_number(text: str) -> int | None:
    """The state from an optional field, None when it's empty. Raises ValueError for anything else."""
    text = text.strip()
    if not text:
        return None
    if not text.isdigit() or int(text) < 1:
        raise ValueError(text)
    return int(text)


class AddAllianceModal(discord.ui.Modal, title="Add Alliance"):
    """The optional state is the alliance's home state. Locking it is a separate setting on the alliance's page."""

    def __init__(self, cog):
        super().__init__()
        self.cog = cog
        self.name_input = discord.ui.TextInput(
            label="Alliance Name", placeholder="Enter the new alliance name", max_length=50)
        self.kid_input = discord.ui.TextInput(
            label="State # (optional)", placeholder="The alliance's home state number", required=False, max_length=10)
        self.add_item(self.name_input)
        self.add_item(self.kid_input)

    async def on_submit(self, interaction: discord.Interaction):
        name = self.name_input.value.strip()
        if not name:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The alliance needs a name.")
            return
        try:
            kid = parse_state_number(self.kid_input.value or "")
        except ValueError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The state must be a whole number, or empty.")
            return
        try:
            alliance_id = await asyncio.to_thread(create_alliance, name, interaction.guild_id, kid)
        except sqlite3.IntegrityError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} An alliance named **{name}** already exists.")
            return
        except sqlite3.Error as e:
            logger.error(f"Error creating alliance '{name}': {e}")
            print(f"Error creating alliance '{name}': {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The alliance couldn't be created.")
            return
        await self.cog.show_alliance(
            interaction, alliance_id,
            f"{theme.verifiedIcon} Alliance created. Open **Channel Setup** next: a Redemption Log is recommended, "
            "it shows your gift code results.")


class EditNameModal(discord.ui.Modal, title="Rename Alliance"):
    def __init__(self, cog, alliance_id: int, current_name: str):
        super().__init__()
        self.cog = cog
        self.alliance_id = alliance_id
        self.name_input = discord.ui.TextInput(
            label="Alliance Name", placeholder="Enter the new alliance name", default=current_name, max_length=50)
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        name = self.name_input.value.strip()
        if not name:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The alliance needs a name.")
            return
        try:
            await asyncio.to_thread(rename_alliance, self.alliance_id, name)
        except sqlite3.IntegrityError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} An alliance named **{name}** already exists.")
            return
        await self.cog.show_alliance(interaction, self.alliance_id, f"{theme.verifiedIcon} Alliance renamed.")
        id_channel_cog = interaction.client.get_cog("AllianceIDChannel")
        if id_channel_cog:
            await id_channel_cog.refresh_alliance_info_message(interaction.guild_id, self.alliance_id)


class EditStateModal(discord.ui.Modal, title="Home State"):
    """The home state is used for gift codes and new members. It doesn't lock the alliance by itself."""

    def __init__(self, cog, alliance_id: int, current_kid):
        super().__init__()
        self.cog = cog
        self.alliance_id = alliance_id
        self.kid_input = discord.ui.TextInput(
            label="State # (empty = not set)", placeholder="The alliance's state number",
            default=str(current_kid) if current_kid is not None else None, required=False, max_length=10)
        self.add_item(self.kid_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            kid = parse_state_number(self.kid_input.value or "")
        except ValueError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The state must be a whole number, or empty.")
            return
        await asyncio.to_thread(set_home_state, self.alliance_id, kid)
        await self.cog.show_alliance(
            interaction, self.alliance_id,
            f"{theme.verifiedIcon} " + ("Home state cleared." if kid is None else f"Home state set to #{kid}."))


async def setup(bot):
    await bot.add_cog(Alliance(bot))