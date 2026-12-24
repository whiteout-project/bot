"""Gift code Redemption History viewer: per-account outcomes (redeemed / already
redeemed / failed) for a chosen code, paginated and filterable by alliance."""

import asyncio
import sqlite3
from collections import Counter
from contextlib import closing

import discord

from . import ui_v2
# The RTL helpers: an LRM prefix keeps the whole line left-to-right (so icons/numbers/parens
# stay in order) while each RTL name is wrapped in an FSI…PDI isolate.
from .bear_track import _isolate_rtl, _ltr_line
from .pimp_my_bot import theme, menu_timeout, count_text
from .permission_handler import PermissionManager

PAGE_SIZE = 20


# Every other status is a failure. 'code': the code itself is bad/expired, not a
# per-account outcome, so it's shown as a banner.
STATUS_BUCKETS = {
    "SUCCESS": "success", "SAME TYPE EXCHANGE": "success", "RECEIVED": "already",
    "CDK_NOT_FOUND": "code", "USAGE_LIMIT": "code", "TIME_ERROR": "code",
}

FAILURE_LABELS = {
    "CONNECTION_ERROR": "Connection error",
    "CAPTCHA_INVALID": "Captcha failed",
    "ERROR": "Error",
    "TIMEOUT_RETRY": "Rate limited",
    "ROLE_NOT_EXIST": "Account no longer exists",
    "TOO_POOR_SPEND_MORE": "VIP level too low",
    "TOO_SMALL_SPEND_MORE": "Furnace level too low",
    "STATE_MISMATCH": "Wrong state on file",
    "NO_STATE": "No state on file",
    "DB_UNAVAILABLE": "Bot couldn't read its database",
}

BUCKETS = {
    "success": ("Redeemed", "verifiedIcon"),
    "already": ("Already Redeemed", "giftIcon"),
    "failed": ("Failed", "deniedIcon"),
}


def _load_results(redemptions):
    """Merge [(fid, status)] (giftcode.sqlite) with nicknames/alliance."""
    with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as conn:
        users = {fid: (nickname, alliance)
                 for fid, nickname, alliance in conn.execute("SELECT fid, nickname, alliance FROM users")}
    rows = []
    for fid, status in redemptions:
        nickname, alliance = users.get(fid, (None, None))
        rows.append({
            "fid": fid,
            "nickname": nickname or str(fid),
            "alliance": str(alliance) if alliance is not None else None,
            "status": status,
            "bucket": STATUS_BUCKETS.get(status, "failed"),
        })
    return rows


async def show_redeem_results(cog, interaction: discord.Interaction):
    """Entry point from the main Gift Code menu."""
    if not PermissionManager.is_admin(interaction.user.id)[0]:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only bot admins can view redeem history.", ephemeral=True)
        return

    cog.cursor.execute("SELECT giftcode, date FROM gift_codes ORDER BY date DESC")
    codes = cog.cursor.fetchall()
    alliances, is_global = PermissionManager.get_admin_alliances(
        interaction.user.id, interaction.guild_id or 0
    )
    allowed_ids = None if is_global else {str(aid) for aid, _ in alliances}

    await RedeemHistoryView(cog, interaction.user.id, codes, alliances, allowed_ids).display(interaction)


class RedeemHistoryView(ui_v2.MenuLayout):
    """Who redeemed a gift code: a code and an alliance dropdown, a button per result, and pages."""

    def __init__(self, cog, user_id, codes, alliances, allowed_ids):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.codes = codes                  # [(giftcode, date), ...]
        self.alliances = alliances          # [(alliance_id, name), ...]
        self.allowed_ids = allowed_ids      # None => global (all)

        self.selected_code = None
        self.all_rows = []                  # permission-scoped rows for selected code
        self.alliance_filter = None         # None => all accessible
        self.active_buckets = set(BUCKETS)
        self.page = self.code_page = self.alliance_page = 0
        self._build()

    # --- rendering ------------------------------------------------------
    def _build(self):
        self.show(
            ui_v2.header(theme.archiveIcon, "Redemption History"),
            *ui_v2.paged_select(
                "Pick a gift code…",
                [discord.SelectOption(label=code[:100], value=code, emoji=theme.giftIcon,
                                      description=f"Added {str(date)[:10]}" if date else None,
                                      default=code == self.selected_code) for code, date in self.codes],
                self._on_code, self.code_page, self._turn_codes, name="Codes", empty="No gift codes yet"),
            *(self._result_blocks() if self.selected_code is not None
              else [ui_v2.text("Pick a gift code to see who redeemed it, already had it, or failed.")]),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.cog.show_gift_menu, emoji=theme.backIcon)))

    def _result_blocks(self) -> list:
        blocks = []
        if len(self.alliances) > 1:
            everyone = [discord.SelectOption(label="All alliances", value="__all__", emoji=theme.globeIcon,
                                             default=self.alliance_filter is None)]
            blocks += ui_v2.paged_select(
                "Filter by alliance",
                [discord.SelectOption(label=name[:100], value=str(aid), emoji=theme.allianceIcon,
                                      default=str(aid) == self.alliance_filter) for aid, name in self.alliances],
                self._on_alliance, self.alliance_page, self._turn_alliances, name="Alliances", extra=everyone)

        rows = [r for r in self.all_rows if self.alliance_filter in (None, r["alliance"])]
        counts = Counter(r["bucket"] for r in rows)
        visible = [r for r in rows if r["bucket"] in self.active_buckets]
        pages = max(1, -(-len(visible) // PAGE_SIZE))
        self.page = max(0, min(self.page, pages - 1))

        blocks.append(ui_v2.row(*(
            ui_v2.button(f"{label} ({counts[bucket]})", self._make_toggle(bucket), emoji=getattr(theme, icon),
                         style=discord.ButtonStyle.success if bucket in self.active_buckets
                         else discord.ButtonStyle.secondary)
            for bucket, (label, icon) in BUCKETS.items())))
        blocks.append(ui_v2.separator())
        if counts["code"]:
            blocks.append(ui_v2.text(f"{theme.warnIcon} The code was invalid or expired for "
                                     f"{count_text(counts['code'], 'player')}."))
        lines = [
            _ltr_line(f"{getattr(theme, BUCKETS[r['bucket']][1])} **{_isolate_rtl(r['nickname'])}** "
                      f"(`{r['fid']}`)"
                      + (f" · {FAILURE_LABELS.get(r['status'], r['status'])}" if r["bucket"] == "failed" else ""))
            for r in visible[self.page * PAGE_SIZE:(self.page + 1) * PAGE_SIZE]]
        blocks.append(ui_v2.listing(lines or ["No players match these filters."]))
        return blocks + ui_v2.pager(self.page, pages, self._prev, self._next)

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    # --- callbacks ------------------------------------------------------
    async def _on_code(self, interaction: discord.Interaction):
        self.selected_code = interaction.data["values"][0]
        await interaction.response.defer()
        self.cog.cursor.execute(
            "SELECT fid, status FROM user_giftcodes WHERE giftcode = ?", (self.selected_code,))
        rows = await asyncio.to_thread(_load_results, self.cog.cursor.fetchall())
        self.all_rows = [r for r in rows if self.allowed_ids is None or r["alliance"] in self.allowed_ids]
        self.alliance_filter = None
        self.active_buckets = set(BUCKETS)
        self.page = 0
        await self.refresh(interaction)

    async def _on_alliance(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        self.alliance_filter = None if value == "__all__" else value
        self.page = 0
        await self.refresh(interaction)

    def _make_toggle(self, bucket):
        async def _toggle(interaction: discord.Interaction):
            self.active_buckets ^= {bucket}
            self.page = 0
            await self.refresh(interaction)
        return _toggle

    async def _turn_codes(self, interaction: discord.Interaction, page: int):
        self.code_page = page
        await self.refresh(interaction)

    async def _turn_alliances(self, interaction: discord.Interaction, page: int):
        self.alliance_page = page
        await self.refresh(interaction)

    async def _prev(self, interaction: discord.Interaction):
        self.page -= 1
        await self.refresh(interaction)

    async def _next(self, interaction: discord.Interaction):
        self.page += 1
        await self.refresh(interaction)
