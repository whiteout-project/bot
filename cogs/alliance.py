"""
Alliance management cog. Handles alliance CRUD, settings, and member listing.
"""
import discord
from discord import app_commands
from discord.ext import commands
import sqlite3
import asyncio
import logging
from contextlib import closing
from . import ui_v2
from .alliance_menu import may_manage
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


def rename_alliance(alliance_id: int, name: str) -> None:
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn:
        conn.execute("UPDATE alliance_list SET name = ? WHERE alliance_id = ?", (name, alliance_id))
        conn.commit()


def create_alliance(name: str, server_id: int, kid: int | None) -> int:
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as conn, conn:
        alliance_id = conn.execute(
            "INSERT INTO alliance_list (name, discord_server_id, kid, state_locked) VALUES (?, ?, ?, 0)",
            (name, server_id, kid)).lastrowid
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
    delete("settings", ("adminserver", "alliances_id"), ("alliance_logs", "alliance_id"))
    delete("giftcode", ("giftcode_channel", "alliance_id"), ("giftcodecontrol", "alliance_id"))
    with closing(sqlite3.connect('db/id_channel.sqlite', timeout=30.0)) as conn:
        id_channels = conn.execute("SELECT channel_id, info_message_id FROM id_channels WHERE alliance_id = ?",
                                   (alliance_id,)).fetchall()
    delete("id_channel", ("id_channels", "alliance_id"))
    delete("alliance", ("alliancesettings", "alliance_id"), ("alliance_list", "alliance_id"))
    return members, id_channels


class Alliance(commands.Cog):
    def __init__(self, bot, conn):
        self.bot = bot
        self.conn = conn

        self._create_table()
        self._check_and_add_column()

    def _create_table(self):
        with sqlite3.connect('db/alliance.sqlite', timeout=30.0) as conn:
            cursor = conn.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS alliance_list (
                    alliance_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE NOT NULL,
                    discord_server_id INTEGER,
                    kid INTEGER
                )
            """)
            conn.commit()

    def _check_and_add_column(self):
        with sqlite3.connect('db/alliance.sqlite', timeout=30.0) as conn:
            cursor = conn.cursor()
            cursor.execute("PRAGMA table_info(alliance_list)")
            columns = [info[1] for info in cursor.fetchall()]
            if "discord_server_id" not in columns:
                cursor.execute("ALTER TABLE alliance_list ADD COLUMN discord_server_id INTEGER")
                conn.commit()
            # Per-alliance state lock. NULL = no restriction (legacy behaviour).
            if "kid" not in columns:
                cursor.execute("ALTER TABLE alliance_list ADD COLUMN kid INTEGER")
                conn.commit()

    async def cog_unload(self):
        """Close the database connection when the cog is unloaded."""
        if getattr(self, 'conn', None) is not None:
            try:
                self.conn.close()
            except Exception:
                pass

    @app_commands.command(name="settings", description="Open settings menu.")
    async def settings(self, interaction: discord.Interaction):
        try:
            if interaction.guild is not None: # Check bot permissions only if in a guild
                perm_check = interaction.guild.me
                if perm_check is None or not perm_check.guild_permissions.administrator:
                    await interaction.response.send_message(
                        f"Beeb boop {theme.robotIcon} I need **Administrator** permissions to function. "
                        "Go to server settings --> Roles --> find my role --> scroll down and turn on Administrator", 
                        ephemeral=True
                    )
                    return
                
            with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM admin")
                admin_count = cursor.fetchone()[0]

            user_id = interaction.user.id

            if admin_count == 0:
                with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
                    cursor = conn.cursor()
                    cursor.execute("""
                        INSERT INTO admin (id, is_initial)
                        VALUES (?, 1)
                    """, (user_id,))
                    conn.commit()

                await interaction.response.send_message(view=ui_v2.post(
                    f"{theme.newIcon} First Time Setup",
                    f"The bot had no admins yet, so **{interaction.user.name}** is now its Global Admin.\n"
                    "The Settings Menu opens in a moment."), ephemeral=True)
                
                await asyncio.sleep(3)
                
            with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT id, is_initial FROM admin WHERE id = ?", (user_id,))
                admin = cursor.fetchone()

            if admin is None:
                await interaction.response.send_message(
                    "You do not have permission to access this menu.",
                    ephemeral=True
                )
                return

            # Delegate to MainMenu cog for the actual menu display
            main_menu_cog = self.bot.get_cog("MainMenu")
            if main_menu_cog:
                if admin_count == 0:
                    # First time setup - need to send initial response then show menu
                    await main_menu_cog.show_main_menu(interaction)
                else:
                    # Normal flow - send menu as initial response
                    await self._send_initial_main_menu(interaction, main_menu_cog)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Main Menu module not found.",
                    ephemeral=True
                )

        except Exception as e:
            if not any(error_code in str(e) for error_code in ["10062", "40060"]):
                logger.error(f"Settings command error: {e}")
                print(f"Settings command error: {e}")
            error_message = "An error occurred while processing your request."
            if not interaction.response.is_done():
                await interaction.response.send_message(error_message, ephemeral=True)
            else:
                await interaction.followup.send(error_message, ephemeral=True)

    async def _send_initial_main_menu(self, interaction: discord.Interaction, main_menu_cog):
        """Send the main menu as the initial response (for /settings command)."""
        menu = await main_menu_cog.main_menu(interaction.user.id, interaction.guild_id)
        await interaction.response.send_message(view=menu, allowed_mentions=ui_v2.NO_PINGS)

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
            "and its admin assignments.\nIt can't be undone.",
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
    conn = sqlite3.connect('db/alliance.sqlite')
    await bot.add_cog(Alliance(bot, conn))