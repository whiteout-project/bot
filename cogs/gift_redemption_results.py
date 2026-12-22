"""Gift code Redemption History viewer: per-account outcomes (redeemed / already
redeemed / failed) for a chosen code, paginated and filterable by alliance."""

import asyncio
import sqlite3
import logging

import discord

from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, count_text
from .permission_handler import PermissionManager

logger = logging.getLogger('gift')

PAGE_SIZE = 20

# Reuse the proven RTL helpers shared with bear_track / attendance: an LRM prefix
# keeps the whole line left-to-right (so icons/numbers/parens stay in order) while
# each RTL name is wrapped in an FSI…PDI isolate.
from .bear_track import _isolate_rtl, _ltr_line


SUCCESS_STATUSES = {"SUCCESS", "SAME TYPE EXCHANGE"}
ALREADY_STATUSES = {"RECEIVED"}
# The code itself is bad/expired — not a per-account outcome. Shown as a banner.
CODE_LEVEL_STATUSES = {"CDK_NOT_FOUND", "USAGE_LIMIT", "TIME_ERROR"}

STATUS_LABELS = {
    "SUCCESS": "Redeemed",
    "SAME TYPE EXCHANGE": "Redeemed",
    "RECEIVED": "Already redeemed",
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

BUCKET_ORDER = ("success", "already", "failed")
BUCKET_META = {
    "success": ("Redeemed", "verifiedIcon"),
    "already": ("Already Redeemed", "giftIcon"),
    "failed": ("Failed", "deniedIcon"),
}


def _bucket(status: str) -> str:
    if status in SUCCESS_STATUSES:
        return "success"
    if status in ALREADY_STATUSES:
        return "already"
    if status in CODE_LEVEL_STATUSES:
        return "code"
    return "failed"


def _load_results(giftcode: str, cursor_rows):
    """Merge redemption rows (giftcode.sqlite) with nicknames/alliance."""
    fids = [r[0] for r in cursor_rows]
    users = {}
    if fids:
        with sqlite3.connect('db/users.sqlite', timeout=30.0) as uconn:
            ucur = uconn.cursor()
            for i in range(0, len(fids), 500):
                chunk = fids[i:i + 500]
                placeholders = ",".join("?" * len(chunk))
                ucur.execute(
                    f"SELECT fid, nickname, alliance FROM users WHERE fid IN ({placeholders})",
                    chunk,
                )
                for fid, nickname, alliance in ucur.fetchall():
                    users[fid] = (nickname, alliance)

    rows = []
    for fid, status, ts in cursor_rows:
        nickname, alliance = users.get(fid, (None, None))
        rows.append({
            "fid": fid,
            "nickname": nickname or str(fid),
            "alliance": str(alliance) if alliance is not None else None,
            "status": status,
            "bucket": _bucket(status),
            "ts": ts,
        })
    return rows


async def show_redeem_results(cog, interaction: discord.Interaction):
    """Entry point from the main Gift Code menu."""
    is_admin, _ = PermissionManager.is_admin(interaction.user.id)
    if not is_admin:
        msg = f"{theme.deniedIcon} Only bot admins can view redeem history."
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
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
        self.active_buckets = set(BUCKET_ORDER)
        self.page = self.code_page = self.alliance_page = 0
        self._build()

    # --- data helpers ---------------------------------------------------
    def _alliance_rows(self):
        if self.alliance_filter is None:
            return self.all_rows
        return [r for r in self.all_rows if r["alliance"] == self.alliance_filter]

    def _counts(self, rows):
        counts = {"success": 0, "already": 0, "failed": 0, "code": 0}
        for r in rows:
            counts[r["bucket"]] = counts.get(r["bucket"], 0) + 1
        return counts

    def _visible_rows(self, rows):
        return [r for r in rows if r["bucket"] in self.active_buckets]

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
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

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

        rows = self._alliance_rows()
        counts, visible = self._counts(rows), self._visible_rows(rows)
        pages = max(1, -(-len(visible) // PAGE_SIZE))
        self.page = max(0, min(self.page, pages - 1))

        blocks.append(ui_v2.row(*(
            ui_v2.button(f"{BUCKET_META[bucket][0]} ({counts[bucket]})", self._make_toggle(bucket),
                         emoji=getattr(theme, BUCKET_META[bucket][1]),
                         style=discord.ButtonStyle.success if bucket in self.active_buckets
                         else discord.ButtonStyle.secondary)
            for bucket in BUCKET_ORDER)))
        blocks.append(ui_v2.separator())
        if counts["code"]:
            blocks.append(ui_v2.text(f"{theme.warnIcon} The code was invalid or expired for "
                                     f"{count_text(counts['code'], 'player')}."))
        lines = [
            _ltr_line(f"{getattr(theme, BUCKET_META[r['bucket']][1])} **{_isolate_rtl(r['nickname'])}** "
                      f"(`{r['fid']}`)"
                      + (f" · {STATUS_LABELS.get(r['status'], r['status'])}" if r["bucket"] == "failed" else ""))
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
            "SELECT fid, status, last_attempt_at FROM user_giftcodes WHERE giftcode = ?",
            (self.selected_code,),
        )
        cursor_rows = self.cog.cursor.fetchall()
        rows = await asyncio.to_thread(_load_results, self.selected_code, cursor_rows)
        if self.allowed_ids is None:
            self.all_rows = rows
        else:
            self.all_rows = [r for r in rows if r["alliance"] in self.allowed_ids]
        self.alliance_filter = None
        self.active_buckets = set(BUCKET_ORDER)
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

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_gift_menu(interaction)
