"""Gift code UI views, modals, and CRUD operations."""

import discord
import sqlite3
import asyncio
import logging
from contextlib import closing
from datetime import datetime

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, count_text
from .permission_handler import PermissionManager

logger = logging.getLogger('gift')


# ---------------------------------------------------------------------------
# Standalone helper / CRUD functions  (cog = GiftOperations instance)
# ---------------------------------------------------------------------------

async def handle_success(cog, message, giftcode):
    test_fid = cog.get_test_fid()
    status = await cog.claim_giftcode_rewards_wos(test_fid, giftcode)

    if status in ["SUCCESS", "RECEIVED", "SAME TYPE EXCHANGE"]:
        cog.cursor.execute("SELECT 1 FROM gift_codes WHERE giftcode = ?", (giftcode,))
        if not cog.cursor.fetchone():
            cog.cursor.execute("INSERT INTO gift_codes (giftcode, date) VALUES (?, ?)", (giftcode, datetime.now()))
            cog.conn.commit()

            try:
                asyncio.create_task(cog.api.add_giftcode(giftcode))
            except Exception:
                pass

            await message.add_reaction(f"{theme.verifiedIcon}")
            await message.reply("Gift code successfully added.", mention_author=False)
    elif status == "TIME_ERROR":
        await message.add_reaction(f"{theme.deniedIcon}")
        await message.reply("Gift code expired.", mention_author=False)
    elif status == "CDK_NOT_FOUND":
        await message.add_reaction(f"{theme.deniedIcon}")
        await message.reply("The gift code is incorrect.", mention_author=False)
    elif status == "USAGE_LIMIT":
        await message.add_reaction(f"{theme.deniedIcon}")
        await message.reply("Usage limit has been reached for this code.", mention_author=False)


handle_already_received = handle_success


async def get_admin_info(cog, user_id):
    """Get admin info - delegates to centralized PermissionManager"""
    is_admin, is_global = PermissionManager.is_admin(user_id)
    if not is_admin:
        return None
    return (user_id, 1 if is_global else 0)


async def get_available_alliances(cog, interaction: discord.Interaction):
    """Get available alliances - delegates to centralized PermissionManager"""
    user_id = interaction.user.id
    guild_id = interaction.guild_id if interaction.guild else None

    alliances, _ = PermissionManager.get_admin_alliances(user_id, guild_id or 0)
    return alliances


def gift_code_rows(cog):
    """[(code, date, status, members who have it)], working codes first, then newest first."""
    cog.cursor.execute("""
        SELECT gc.giftcode, gc.date, gc.validation_status, COUNT(DISTINCT ugc.fid)
        FROM gift_codes gc
        LEFT JOIN user_giftcodes ugc ON gc.giftcode = ugc.giftcode
            AND ugc.status IN ('SUCCESS', 'RECEIVED', 'SAME TYPE EXCHANGE')
        GROUP BY gc.giftcode
        ORDER BY CASE gc.validation_status WHEN 'validated' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, gc.date DESC
    """)
    return cog.cursor.fetchall()


async def list_gift_codes(cog, interaction: discord.Interaction):
    await GiftCodeListView(cog, interaction.user.id).display(interaction)


async def create_gift_code(cog, interaction: discord.Interaction):
    if not PermissionManager.is_admin(interaction.user.id)[0]:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only bot admins can add gift codes.", ephemeral=True)
        return
    await interaction.response.send_modal(CreateGiftCodeModal(cog))


# ---------------------------------------------------------------------------
# Modals
# ---------------------------------------------------------------------------

class CreateGiftCodeModal(discord.ui.Modal):
    def __init__(self, cog):
        super().__init__(title="Create Gift Code")
        self.cog = cog

        self.giftcode = discord.ui.TextInput(
            label="Gift Code",
            placeholder="Enter the gift code",
            required=True,
            min_length=4,
            max_length=20
        )
        self.add_item(self.giftcode)

    async def on_submit(self, interaction: discord.Interaction):
        logger = self.cog.logger
        # thinking=True makes this a NEW ephemeral message; without it a modal submit
        # just edits the menu the modal was opened from (ephemeral flag is ignored).
        await interaction.response.defer(ephemeral=True, thinking=True)

        code = self.cog.clean_gift_code(self.giftcode.value)
        logger.info(f"[CreateGiftCodeModal] Code entered: {code}")

        # A code we hold as 'invalid' that an admin re-adds is a reactivation candidate:
        # re-validate it rather than bailing. Other stored statuses stay "already exists".
        self.cog.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = ?", (code,))
        row = self.cog.cursor.fetchone()
        if row and row[0] != 'invalid':
            logger.info(f"[CreateGiftCodeModal] Code {code} already exists in DB.")
            result = ui_v2.post(f"{theme.infoIcon} Gift Code Already Known",
                                f"The bot already has `{code}`.")
        else: # Validate the code immediately (force a live re-probe for a reactivation candidate)
            was_invalid = row is not None and row[0] == 'invalid'
            logger.info(f"[CreateGiftCodeModal] Validating code {code} before adding to DB.")

            await interaction.edit_original_response(
                view=ui_v2.post(f"{theme.refreshIcon} Checking Gift Code", f"Trying `{code}`…"))

            is_valid, validation_msg = await self.cog.validate_gift_code_immediately(code, "button", force=was_invalid)

            if is_valid: # Valid code - send to API and add to DB
                logger.info(f"[CreateGiftCodeModal] Code '{code}' validated successfully.")

                if hasattr(self.cog, 'api') and self.cog.api:
                    asyncio.create_task(self.cog.api.add_giftcode(code))

                if was_invalid:
                    # Genuine reactivation: clear old redemptions so members can claim again.
                    try:
                        self.cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ?", (code,))
                        self.cog.conn.commit()
                        logger.info(f"[CreateGiftCodeModal] 🔄 REACTIVATION: '{code}' re-validated valid; cleared old redemption records")
                    except Exception as e:
                        logger.error(f"[CreateGiftCodeModal] Error clearing reactivation history for '{code}': {e}")

                await self.cog._process_auto_use(code)

                self.cog.cursor.execute("SELECT COUNT(*) FROM giftcodecontrol WHERE status = 1")
                auto_count = self.cog.cursor.fetchone()[0]

                result = ui_v2.post(
                    f"{theme.verifiedIcon} Gift Code {'Reactivated' if was_invalid else 'Added'}",
                    f"{theme.giftIcon} **Gift code:** `{code}`\n"
                    f"{theme.verifiedIcon} **Status:** {validation_msg}\n"
                    f"{theme.refreshIcon} **Automatic redemption:** "
                    + (f"Queued for {count_text(auto_count, 'alliance')}" if auto_count else "Off"),
                    color=theme.emColor3)

            elif is_valid is False: # Invalid code - do not add
                logger.warning(f"[CreateGiftCodeModal] Code '{code}' is invalid: {validation_msg}")

                result = ui_v2.post(
                    f"{theme.deniedIcon} Invalid Gift Code",
                    f"{theme.giftIcon} **Gift code:** `{code}`\n"
                    f"{theme.deniedIcon} **Status:** {validation_msg}",
                    color=theme.emColor2)

            else: # Validation inconclusive - add as pending
                logger.warning(f"[CreateGiftCodeModal] Code '{code}' validation inconclusive: {validation_msg}")

                try:
                    date = datetime.now().strftime("%Y-%m-%d")
                    self.cog.cursor.execute(
                        "INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status) VALUES (?, ?, ?)",
                        (code, date, "pending")
                    )
                    self.cog.conn.commit()

                    # Re-check ASAP instead of waiting for the periodic loop.
                    self.cog.schedule_revalidation(code, "button")

                    from . import gift_redemption
                    result = ui_v2.post(
                        f"{theme.warnIcon} Gift Code Saved",
                        f"{theme.giftIcon} **Gift code:** `{code}`\n"
                        f"{theme.warnIcon} **Status:** {validation_msg}\n\n"
                        f"{gift_redemption.PENDING_REVALIDATION_NOTICE}",
                        color=theme.emColor4)

                except sqlite3.Error as db_err:
                    logger.exception(f"[CreateGiftCodeModal] DB Error inserting code '{code}': {db_err}")
                    result = ui_v2.post(f"{theme.deniedIcon} Gift Code Not Saved",
                                        f"`{code}` couldn't be saved. The bot's log has the details.",
                                        color=theme.emColor2)

        try:
            await interaction.edit_original_response(view=result)
            logger.info(f"[CreateGiftCodeModal] Final result sent for code {code}.")
        except Exception as final_edit_err:
            logger.exception(f"[CreateGiftCodeModal] Failed to edit interaction with final result for {code}: {final_edit_err}")


# ---------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------


class GiftView(ui_v2.MenuLayout):
    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        working = sum(status == 'validated' for _, _, status, _ in gift_code_rows(cog))
        self.show(
            ui_v2.header(theme.giftIcon, "Gift Codes"),
            ui_v2.text("New codes are added automatically and removed when they expire."),
            ui_v2.separator(),
            ui_v2.open_row(theme.targetIcon, "Redeem Gift Codes", "Redeem for one or all of your alliances",
                           self._redeem),
            ui_v2.open_row(theme.listIcon, "Gift Code List",
                           count_text(working, 'working code') if working else "No working codes yet",
                           self._list),
            ui_v2.open_row(theme.archiveIcon, "Redemption History", "Who redeemed, already had or failed a code",
                           self._history),
            ui_v2.open_row(theme.settingsIcon, "Settings", "Automatic redemption, channels and results",
                           self._settings),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Main Menu", self._main_menu, emoji=theme.homeIcon),
                      ui_v2.button("Add Gift Code", self._add, emoji=theme.addIcon,
                                   style=discord.ButtonStyle.success)))

    async def _redeem(self, interaction: discord.Interaction):
        alliances = await self.cog.get_available_alliances(interaction)
        await RedeemView(self.cog, self.original_user_id, alliances).display(interaction)

    async def _list(self, interaction: discord.Interaction):
        await self.cog.list_gift_codes(interaction)

    async def _history(self, interaction: discord.Interaction):
        await self.cog.show_redeem_results(interaction)

    async def _settings(self, interaction: discord.Interaction):
        await self.cog.show_settings_menu(interaction)

    async def _add(self, interaction: discord.Interaction):
        await self.cog.create_gift_code(interaction)

    async def _main_menu(self, interaction: discord.Interaction):
        main_menu_cog = self.cog.bot.get_cog("MainMenu")
        if main_menu_cog:
            await main_menu_cog.show_main_menu(interaction)


class GiftCodeListView(ui_v2.MenuLayout):
    """Every stored gift code. Global admins can also delete them."""

    PAGE_SIZE = 20

    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.page = 0
        self.picked = None
        self._build()

    def _build(self, notice: str = ""):
        codes = gift_code_rows(self.cog)
        pages = max(1, -(-len(codes) // self.PAGE_SIZE))
        self.page = min(self.page, pages - 1)
        shown = codes[self.page * self.PAGE_SIZE:(self.page + 1) * self.PAGE_SIZE]
        icons = {'validated': theme.verifiedIcon, 'pending': theme.warnIcon}
        lines = [f"{icons.get(status, theme.deniedIcon)} `{code}` · added {str(date)[:10]} · "
                 f"{used} redeemed" for code, date, status, used in shown]

        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        blocks = [
            ui_v2.header(theme.listIcon, "Gift Code List"),
            ui_v2.note(f"{theme.verifiedIcon} Working · {theme.warnIcon} Being checked · {theme.deniedIcon} Expired"),
            ui_v2.separator(),
            ui_v2.listing(lines or ["No gift codes yet."]),
            *ui_v2.pager(self.page, pages, self._prev, self._next),
        ]
        if notice:
            blocks.append(ui_v2.text(notice))
        blocks.append(ui_v2.separator())
        if shown and PermissionManager.is_admin(self.original_user_id)[1]:
            blocks.append(ui_v2.select(
                "Pick a code to delete…",
                [discord.SelectOption(label=code, value=code, default=code == self.picked) for code, *_ in shown],
                self._pick))
            buttons.append(ui_v2.button("Delete Gift Code", self._confirm, emoji=theme.trashIcon,
                                        style=discord.ButtonStyle.danger, disabled=self.picked is None))
        self.show(*blocks, ui_v2.row(*buttons))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _turn(self, interaction: discord.Interaction, step: int):
        self.page += step
        self.picked = None
        await self.refresh(interaction)

    async def _prev(self, interaction: discord.Interaction):
        await self._turn(interaction, -1)

    async def _next(self, interaction: discord.Interaction):
        await self._turn(interaction, 1)

    async def _pick(self, interaction: discord.Interaction):
        self.picked = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _confirm(self, interaction: discord.Interaction):
        self.show(
            ui_v2.header(theme.warnIcon, "Delete Gift Code"),
            ui_v2.text(f"Delete `{self.picked}` and its redemption history? This can't be undone."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._cancel, emoji=theme.backIcon),
                      ui_v2.button("Delete", self._delete, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger)),
            color=theme.emColor2)
        await self.display(interaction)

    async def _cancel(self, interaction: discord.Interaction):
        await self.refresh(interaction)

    async def _delete(self, interaction: discord.Interaction):
        code, self.picked = self.picked, None
        try:
            self.cog.cursor.execute("DELETE FROM gift_codes WHERE giftcode = ?", (code,))
            self.cog.cursor.execute("DELETE FROM user_giftcodes WHERE giftcode = ?", (code,))
            self.cog.conn.commit()
            notice = f"{theme.verifiedIcon} `{code}` was deleted."
        except sqlite3.Error as e:
            self.cog.logger.exception(f"Error deleting gift code {code}: {e}")
            notice = f"{theme.deniedIcon} `{code}` couldn't be deleted. Please try again."
        await self.refresh(interaction, notice)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_gift_menu(interaction)


class RedeemView(ui_v2.MenuLayout):
    """Pick an alliance and a gift code, then redeem. Both can also be 'all'."""

    ALL = "all"

    def __init__(self, cog, original_user_id, alliances):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliances = dict(alliances)
        cog.cursor.execute("SELECT giftcode, date FROM gift_codes WHERE validation_status != 'invalid' "
                           "ORDER BY date DESC")
        self.codes = dict(cog.cursor.fetchall())
        self.alliance_page = self.code_page = 0
        self.alliance = None  # an alliance ID as text, or ALL
        self.code = None      # a gift code, or ALL
        self._build()

    def _build(self):
        members = member_counts()
        every = [discord.SelectOption(label="All alliances", value=self.ALL, emoji=theme.globeIcon,
                                      description=count_text(len(self.alliances), "alliance"),
                                      default=self.alliance == self.ALL)]
        every_code = [discord.SelectOption(label="All gift codes", value=self.ALL, emoji=theme.packageIcon,
                                           description=count_text(len(self.codes), "code"),
                                           default=self.code == self.ALL)]
        ready = self.alliance is not None and self.code is not None
        if ready:
            status = f"Redeem {self._code_text()} for {self._alliance_text()}."
        elif not self.codes:
            status = "There are no gift codes to redeem yet."
        else:
            status = "Pick an alliance and a gift code."
        self.show(
            ui_v2.header(theme.targetIcon, "Redeem Gift Codes"),
            *ui_v2.paged_select(
                "Select an alliance",
                [discord.SelectOption(label=name[:100], value=str(aid), emoji=theme.allianceIcon,
                                      description=count_text(members.get(str(aid), 0), "member"),
                                      default=str(aid) == self.alliance) for aid, name in self.alliances.items()],
                self._pick_alliance, self.alliance_page, self._turn_alliances, name="Alliances", extra=every, empty="No alliances"),
            *ui_v2.paged_select(
                "Select a gift code",
                [discord.SelectOption(label=code, value=code, emoji=theme.giftIcon, default=code == self.code,
                                      description=f"Added {str(date)[:10]}") for code, date in self.codes.items()],
                self._pick_code, self.code_page, self._turn_codes, name="Codes", extra=every_code, empty="No gift codes"),
            ui_v2.text(status),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Redeem", self._redeem, emoji=theme.giftIcon,
                                   style=discord.ButtonStyle.success, disabled=not ready)))

    def _code_text(self) -> str:
        return f"**{count_text(len(self.codes), 'gift code')}**" if self.code == self.ALL else f"`{self.code}`"

    def _alliance_text(self) -> str:
        return (f"**{count_text(len(self.alliances), 'alliance')}**" if self.alliance == self.ALL
                else f"**{self.alliances[int(self.alliance)]}**")

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _pick_alliance(self, interaction: discord.Interaction):
        self.alliance = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _pick_code(self, interaction: discord.Interaction):
        self.code = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _turn_alliances(self, interaction: discord.Interaction, page: int):
        self.alliance_page = page
        await self.refresh(interaction)

    async def _turn_codes(self, interaction: discord.Interaction, page: int):
        self.code_page = page
        await self.refresh(interaction)

    def _alliance_ids(self) -> list[int]:
        """The picked alliances in the order they redeem: by priority, the ones without a priority last."""
        if self.alliance != self.ALL:
            return [int(self.alliance)]
        self.cog.cursor.execute("SELECT alliance_id FROM giftcodecontrol ORDER BY priority ASC, alliance_id ASC")
        ranked = [aid for (aid,) in self.cog.cursor.fetchall() if aid in self.alliances]
        return ranked + sorted(set(self.alliances) - set(ranked))

    async def _redeem(self, interaction: discord.Interaction):
        codes = list(self.codes) if self.code == self.ALL else [self.code]
        await interaction.response.defer()
        try:
            await self.cog.add_manual_redemption_to_queue(codes, self._alliance_ids(), interaction)
            queue = await self.cog.get_queue_status()
        except Exception as e:
            self.cog.logger.exception(f"Error queueing gift code redemptions: {e}")
            await interaction.followup.send(
                f"{theme.deniedIcon} The redemption couldn't be queued. Please try again.", ephemeral=True)
            return

        waiting = [f"`{code}` · {count_text(sum(1 for i in items if i.get('alliance_id')), 'alliance')}"
                   for code, items in queue['queue_by_code'].items()]
        position = min((i['position'] for code in codes for i in queue['queue_by_code'].get(code, [])), default=None)
        self.show(
            ui_v2.header(theme.verifiedIcon, "Redemption Queued"),
            ui_v2.text(f"Redeeming {self._code_text()} for {self._alliance_text()}."),
            ui_v2.separator(),
            ui_v2.text(f"{theme.listIcon} **Queue**"),
            ui_v2.listing(waiting or ["Empty"], limit=1500),
            *([ui_v2.note(f"Yours starts at number {position} of {queue['queue_length']}")] if position else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)),
            color=theme.emColor3)
        await self.display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_gift_menu(interaction)


def member_counts() -> dict[str, int]:
    """Number of members per alliance ID (as text)."""
    with closing(sqlite3.connect('db/users.sqlite')) as db:
        return {str(aid): count for aid, count in db.execute("SELECT alliance, COUNT(*) FROM users GROUP BY alliance")}
