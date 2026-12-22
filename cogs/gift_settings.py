"""Gift code settings: the settings menu, the test ID and the redemption priority."""

import discord
import sqlite3
import logging

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, confirm_timeout, plural
from .permission_handler import PermissionManager

logger = logging.getLogger('gift')

DEFAULT_TEST_FID = "45379845"


# ---------------------------------------------------------------------------
# Standalone functions (converted from cog methods: self -> cog)
# ---------------------------------------------------------------------------

async def update_test_fid(cog, new_fid, kid=None):
    """Set the test ID and its state (needed for redemption/validation)."""
    try:
        cog.settings_cursor.execute(
            "INSERT INTO test_fid_settings (test_fid, kid) VALUES (?, ?)", (new_fid, kid))
        cog.settings_conn.commit()
        cog.logger.info(f"Test ID updated to {new_fid} (state {kid})")
        return True

    except sqlite3.Error as db_err:
        cog.logger.exception(f"Database error updating test ID: {db_err}")
        return False
    except Exception as e:
        cog.logger.exception(f"Unexpected error updating test ID: {e}")
        return False


def get_test_fid(cog):
    """
    Get the current test ID from the database.

    Returns:
        str: The current test ID, or DEFAULT_TEST_FID if not found
    """
    try:
        cog.settings_cursor.execute("SELECT test_fid FROM test_fid_settings ORDER BY id DESC LIMIT 1")
        result = cog.settings_cursor.fetchone()
        return result[0] if result else DEFAULT_TEST_FID
    except Exception as e:
        cog.logger.exception(f"Error getting test ID: {e}")
        return DEFAULT_TEST_FID


async def get_validation_fid(cog):
    """Get the best available ID for gift code validation.

    Hierarchy:
    1. Configured test ID (if valid)
    2. Random alliance member ID (if no test ID)
    3. DEFAULT_TEST_FID as fallback

    Returns:
        tuple: (fid, source) where source is 'test_fid', 'alliance_member', or 'default'
    """
    try:
        # First try: Use configured test ID if it's valid
        test_fid = get_test_fid(cog)

        # Check if test ID is actually configured (not default)
        cog.settings_cursor.execute("SELECT test_fid FROM test_fid_settings ORDER BY id DESC LIMIT 1")
        result = cog.settings_cursor.fetchone()

        if result and result[0] != DEFAULT_TEST_FID:
            # A configured test ID is used as-is; a bad/kid-less one just yields NO_STATE
            # during validation, which rotates to member FIDs.
            cog.logger.info(f"Using configured test ID for validation: {test_fid}")
            return test_fid, 'test_fid'

        # Second try: Use a random alliance member
        with sqlite3.connect('db/users.sqlite') as users_conn:
            users_cursor = users_conn.cursor()
            users_cursor.execute("""
                SELECT fid, nickname FROM users
                WHERE alliance IS NOT NULL AND alliance != ''
                ORDER BY RANDOM()
                LIMIT 1
            """)
            member = users_cursor.fetchone()

            if member:
                fid, nickname = member
                cog.logger.info(f"Using alliance member ID for validation: {fid} ({nickname})")
                return fid, 'alliance_member'

        # Third try: Fall back to default ID
        cog.logger.info(f"No alliance members found, using default ID for validation: {DEFAULT_TEST_FID}")
        return DEFAULT_TEST_FID, 'default'

    except Exception as e:
        cog.logger.exception(f"Error in get_validation_fid: {e}")
        return DEFAULT_TEST_FID, 'default'


def redemption_stats(cog) -> str:
    """What the redemption requests came to since the bot started."""
    stats = cog.processing_stats
    ok, failed = stats["server_validation_success"], stats["server_validation_failure"]
    rate = f" · `{ok / (ok + failed) * 100:.1f}%` passed" if ok + failed else ""
    return (f"{theme.chartIcon} **Redemptions since the bot started**\n"
            f"`{stats.get('redemption_submissions', 0)}` sent · {theme.verifiedIcon} `{ok}` · "
            f"{theme.deniedIcon} `{failed}`{rate}")


def clear_test_fid(cog):
    """Remove any configured test FID so validation rotates through random alliance members."""
    try:
        cog.settings_cursor.execute("DELETE FROM test_fid_settings")
        cog.settings_conn.commit()
        return True
    except Exception as e:
        cog.logger.exception(f"Error clearing test ID: {e}")
        return False


async def show_settings_menu(cog, interaction: discord.Interaction):
    is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
    if not is_admin:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only bot admins can change these settings.", ephemeral=True)
        return
    await SettingsMenuView(cog, interaction.user.id, is_global).display(interaction)


async def show_redemption_priority(cog, interaction: discord.Interaction):
    """The order alliances redeem in (global admins only)."""
    if not PermissionManager.is_admin(interaction.user.id)[1]:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only global admins can change the redemption priority.", ephemeral=True)
        return
    cog.alliance_cursor.execute("SELECT alliance_id, name FROM alliance_list")
    alliances = cog.alliance_cursor.fetchall()
    cog.cursor.execute("SELECT alliance_id, priority FROM giftcodecontrol")
    priorities = dict(cog.cursor.fetchall())
    alliances.sort(key=lambda alliance: (priorities.get(alliance[0], 0), alliance[0]))
    await RedemptionPriorityView(cog, interaction.user.id, alliances).display(interaction)


# ---------------------------------------------------------------------------
# View and Modal classes (kept as-is, they use self.cog internally)
# ---------------------------------------------------------------------------

class TestIDModal(discord.ui.Modal, title="Set Test ID"):
    def __init__(self, cog):
        super().__init__()
        self.cog = cog

        try:
            self.cog.settings_cursor.execute("SELECT test_fid, kid FROM test_fid_settings ORDER BY id DESC LIMIT 1")
            result = self.cog.settings_cursor.fetchone()
            current_fid = result[0] if result and result[0] != DEFAULT_TEST_FID else ""
            current_kid = str(result[1]) if result and result[0] != DEFAULT_TEST_FID and result[1] is not None else ""
        except Exception:
            current_fid = current_kid = ""

        self.test_fid = discord.ui.TextInput(
            label="Player ID (blank = rotate members)",
            placeholder="Leave blank to validate with random alliance members",
            default=current_fid,
            required=False,
            max_length=20
        )
        self.add_item(self.test_fid)
        self.test_kid = discord.ui.TextInput(
            label="State # (required when an ID is set)",
            placeholder="The state this player ID is in",
            default=current_kid,
            required=False,
            max_length=10
        )
        self.add_item(self.test_kid)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            raw = self.test_fid.value.strip()
            kid_raw = self.test_kid.value.strip()
            if not raw:
                self.cog.clear_test_fid()
                self.cog.logger.info(f"Test FID cleared by {interaction.user.id}; validation will rotate alliance members.")
            elif not raw.isdigit():
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Invalid ID. Enter a numeric player ID, or leave it blank to rotate alliance members.",
                    ephemeral=True)
                return
            elif not kid_raw.isdigit():
                await interaction.response.send_message(
                    f"{theme.deniedIcon} A test ID needs its State number so it can redeem. Enter the state, or clear the ID to rotate members.",
                    ephemeral=True)
                return
            else:
                await self.cog.update_test_fid(raw, int(kid_raw))
                self.cog.logger.info(f"Test FID set to {raw} (state {kid_raw}) by {interaction.user.id}.")

            # Refresh the settings menu in place so its solver status shows the new mode.
            await self.cog.show_settings_menu(interaction)
        except Exception as e:
            self.cog.logger.exception(f"Error setting test ID: {e}")
            if not interaction.response.is_done():
                await interaction.response.send_message(f"{theme.deniedIcon} An error occurred: {str(e)}", ephemeral=True)


class SettingsMenuView(ui_v2.MenuLayout):
    def __init__(self, cog, original_user_id, is_global: bool = False, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.is_global = is_global
        self._build(notice)

    def _build(self, notice: str = ""):
        test_id = get_test_fid(self.cog)
        fixed = test_id and test_id != DEFAULT_TEST_FID
        primary, danger = discord.ButtonStyle.primary, discord.ButtonStyle.danger
        locked = not self.is_global
        self.show(
            ui_v2.header(theme.settingsIcon, "Gift Code Settings"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.open_row(theme.allianceIcon, "Alliance Settings",
                           "Automatic redemption, gift code channel and results", self._alliances),
            ui_v2.separator(),
            ui_v2.setting_row(theme.chartIcon, "Redemption Priority", "Which alliances redeem first",
                              ui_v2.button("Open", self._priority, style=primary, disabled=locked)),
            ui_v2.setting_row(theme.fidIcon, "Test ID",
                              f"New codes are tried on player {test_id}" if fixed
                              else "New codes are tried on a random member",
                              ui_v2.button("Change", self._test_id, style=primary, disabled=locked)),
            ui_v2.setting_row(theme.trashIcon, "Redemption Records", "Clear them to redeem every code again",
                              ui_v2.button("Clear", self._clear, style=danger, disabled=locked)),
            ui_v2.separator(),
            ui_v2.text(redemption_stats(self.cog)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _alliances(self, interaction: discord.Interaction):
        await self.cog.show_alliance_settings(interaction)

    async def _priority(self, interaction: discord.Interaction):
        await self.cog.show_redemption_priority(interaction)

    async def _test_id(self, interaction: discord.Interaction):
        await interaction.response.send_modal(TestIDModal(self.cog))

    async def _clear(self, interaction: discord.Interaction):
        await ClearCacheConfirmView(self.cog, self.original_user_id).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_gift_menu(interaction)


class RedemptionPriorityView(ui_v2.MenuLayout):
    PAGE_SIZE = 25

    def __init__(self, cog, original_user_id, alliances):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliances = alliances  # [(alliance_id, name)] in redemption order
        self.picked = None
        self.page = 0
        self._build()

    def _position(self) -> int:
        return next((n for n, (aid, _) in enumerate(self.alliances) if aid == self.picked), -1)

    def _build(self):
        position, last = self._position(), len(self.alliances) - 1
        first = self.page * self.PAGE_SIZE
        lines = [f"`{n}.` **{name}**" + (" ◀" if aid == self.picked else "")
                 for n, (aid, name) in enumerate(self.alliances[first:first + self.PAGE_SIZE], first + 1)]
        options = [discord.SelectOption(label=f"{n}. {name}"[:100], value=str(aid), default=aid == self.picked)
                   for n, (aid, name) in enumerate(self.alliances, 1)]
        primary = discord.ButtonStyle.primary
        self.show(
            ui_v2.header(theme.chartIcon, "Redemption Priority"),
            ui_v2.text("Alliances at the top redeem new gift codes first."),
            ui_v2.separator(),
            ui_v2.listing(lines or ["No alliances yet."]),
            *ui_v2.paged_select("Pick an alliance to move…", options, self._pick, self.page, self._turn,
                                name="Alliances", empty="No alliances"),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Move Up", self._up, emoji=theme.upIcon, style=primary, disabled=position <= 0),
                      ui_v2.button("Move Down", self._down, emoji=theme.downIcon, style=primary,
                                   disabled=position in (-1, last))))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _pick(self, interaction: discord.Interaction):
        self.picked = int(interaction.data["values"][0])
        await self.refresh(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _up(self, interaction: discord.Interaction):
        await self._move(interaction, -1)

    async def _down(self, interaction: discord.Interaction):
        await self._move(interaction, 1)

    async def _move(self, interaction: discord.Interaction, step: int):
        old = self._position()
        self.alliances.insert(old + step, self.alliances.pop(old))
        self.page = (old + step) // self.PAGE_SIZE

        # Renumber every alliance so stored priorities always match the displayed order
        self.cog.cursor.executemany("""
            INSERT INTO giftcodecontrol (alliance_id, status, priority)
            VALUES (?, 0, ?)
            ON CONFLICT(alliance_id) DO UPDATE SET priority = excluded.priority
        """, [(aid, position) for position, (aid, _) in enumerate(self.alliances, 1)])
        self.cog.conn.commit()
        await self.refresh(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_settings_menu(interaction)


class ClearCacheConfirmView(ui_v2.MenuLayout):
    def __init__(self, cog, original_user_id):
        super().__init__(timeout=confirm_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.show(
            ui_v2.header(theme.warnIcon, "Clear Redemption Records"),
            ui_v2.text("This deletes the record of who redeemed which gift code, for **every alliance**. "
                       "Members can then redeem every code again. This can't be undone."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._cancel, emoji=theme.backIcon),
                      ui_v2.button("Clear Records", self._clear, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger)),
            color=theme.emColor2)

    async def _cancel(self, interaction: discord.Interaction):
        await self.cog.show_settings_menu(interaction)

    async def _clear(self, interaction: discord.Interaction):
        try:
            self.cog.cursor.execute("DELETE FROM user_giftcodes")
            deleted = self.cog.cursor.rowcount
            self.cog.conn.commit()
            self.cog.logger.info(f"Redemption cache cleared by user {interaction.user.id}: {deleted} records deleted")
            notice = f"{theme.verifiedIcon} {deleted:,} {plural(deleted, 'record')} cleared."
        except sqlite3.Error as e:
            self.cog.logger.exception(f"Error clearing redemption cache: {e}")
            notice = f"{theme.deniedIcon} The records couldn't be cleared. Please try again."
        await SettingsMenuView(self.cog, self.original_user_id, True, notice).display(interaction)
