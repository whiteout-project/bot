"""
Alliance member operations. Handles member imports, removals, and transfers.
"""
import discord
from discord.ext import commands
from discord.utils import escape_markdown
import sqlite3
import asyncio
import time
import logging
from typing import List, Optional
from datetime import datetime, timezone
import os
import csv
import io
import re
from contextlib import closing
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, safe_edit_message, menu_timeout, confirm_timeout, plural, count_text
from .process_queue import MEMBER_ADD, PreemptedException
from .bot_level_mapping import LEVEL_MAPPING, parse_furnace_level
from .alliance import resolve_alliance_kid, state_lock_reason, STATE_CHECK_UNAVAILABLE
from .alliance_api_sync import TROOP_COLUMNS, TROOPS, api_available_async, look_up_new_member, store_new_member
from .alliance_member_edit import (
    BulkMemberEditModal, MemberEditModal, apply_edit_lines, build_prefill,
    edit_result_embed, enqueue_catchups, is_placeholder_name, parse_edit_line,
    parse_power,
)
from . import alliance_discipline
from . import alliance_power_changes
from . import discord_link
from . import minister_reminders

logger = logging.getLogger('alliance')

_RELOAD_COLUMNS = (
    "fid", "nickname", "furnace_lv", "kid", "power", "power_updated_at",
    "combat_power", "combat_power_updated_at", "discord_id", *TROOP_COLUMNS,
)


def _may_edit_members(user_id: int, guild_id, alliance_id) -> bool:
    """Same alliance-admin gate that opens Manage Members and Edit."""
    from .bot_main_menu import _can_manage_alliance
    return _can_manage_alliance(user_id, guild_id, alliance_id)


def _link_reply(result: str) -> str:
    if result == discord_link.ALREADY:
        return f"{theme.verifiedIcon} This player is already linked to that Discord user."
    if result == discord_link.LINKED:
        return f"{theme.verifiedIcon} Linked this player to that Discord user."
    if result == discord_link.MOVED:
        return f"{theme.verifiedIcon} This player is now linked to that Discord user."
    if result == discord_link.CLEARED:
        return f"{theme.verifiedIcon} Removed the Discord user from this player."
    if result == discord_link.CONFLICT:
        return f"{theme.deniedIcon} This player is already linked to another Discord user."
    return f"{theme.deniedIcon} That member is no longer on the roster."


def _member_record(row) -> dict:
    discord_id = row[4] if len(row) > 4 else None
    return {
        'fid': row[0],
        'nickname': row[1] or '',
        'furnace_lv': row[2] or 0,
        'kid': row[3],
        'discord_id': discord_id,
    }


_ID_HEADERS = {"id", "fid", "player id", "player_id"}
_NAME_HEADERS = {"name", "nickname", "player name", "player_name"}
_LEVEL_HEADERS = {"fc_level", "fc level", "furnace", "furnace_lv", "furnace level", "level"}
_STATE_HEADERS = {"state", "kid", "kingdom", "home state"}
_POWER_HEADERS = {"power"}
_NO_PROFILE = ("", "", "", "", "")
_COMBAT_POWER_HEADERS = {"combat power", "combat_power", "cp"}
_DISCORD_HEADERS = {"discord user id", "discord id", "discord_id"}
# Same bounds as minister_leaders.parse_discord_id.
_DISCORD_ID_LENGTHS = range(17, 21)


def _power_cell(value: str) -> str:
    """Normalize to plain digits so the value survives the comma-separated edit line."""
    return str(parse_power(value) or value.replace(",", ""))


def _join_names(names, limit: int = 1000) -> str:
    names = [str(n) for n in names]
    shown, length = [], 0
    for i, name in enumerate(names):
        length += len(name) + (2 if shown else 0)
        if length > limit:
            return ", ".join(shown) + f" …and {len(names) - i} more"
        shown.append(name)
    return ", ".join(shown) or "-"


# -> (ok, locked_kid, allowed_fids, skipped_names); ok=False means the lock could not be read.
def _split_by_state_lock(alliance_id, fids):
    ok, locked_kid = resolve_alliance_kid(alliance_id)
    if not ok:
        return False, None, [], []
    if locked_kid is None or not fids:
        return True, locked_kid, list(fids), []
    placeholders = ",".join("?" * len(fids))
    with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as users_db:
        rows = users_db.execute(
            f"SELECT fid, nickname, kid FROM users WHERE fid IN ({placeholders})", list(fids)
        ).fetchall()
    by_fid = {str(fid): (nick, kid) for fid, nick, kid in rows}
    allowed, skipped = [], []
    for fid in fids:
        nick, kid = by_fid.get(str(fid), (None, None))
        if state_lock_reason(locked_kid, kid) is None:
            allowed.append(fid)
        else:
            skipped.append(nick or str(fid))
    return True, locked_kid, allowed, skipped


def _state_skip_line(target_name, locked_kid, skipped) -> str:
    return (
        f"Skipped **{len(skipped)}** {plural(len(skipped), 'member')} from another state, "
        f"because **{target_name}** only accepts State #{locked_kid}: {_join_names(skipped, 500)}"
    )


def _no_members_moved_embed(lock_ok, target_name, locked_kid, skipped) -> discord.Embed:
    return discord.Embed(
        title=f"{theme.deniedIcon} No Members Moved",
        description=(STATE_CHECK_UNAVAILABLE if not lock_ok
                     else _state_skip_line(target_name, locked_kid, skipped)),
        color=theme.emColor2,
    )


# Public messages get a bot-token handle, since the interaction token dies after 15 minutes.
def _bot_editable_message(interaction: discord.Interaction, message):
    channel = interaction.channel
    if message.flags.ephemeral or channel is None or not hasattr(channel, "get_partial_message"):
        return message
    return channel.get_partial_message(message.id)


def _extract_profiles_from_csv(text: str) -> dict:
    """{fid: (name, level, state, power, combat_power)} from an export-shaped CSV; {} without a header row."""
    rows = list(csv.reader(io.StringIO(text.strip())))
    if len(rows) < 2:
        return {}
    header = [h.strip().lower() for h in rows[0]]

    def _col(names):
        return next((i for i, h in enumerate(header) if h in names), None)

    id_col = _col(_ID_HEADERS)
    if id_col is None:
        return {}
    cols = [_col(_NAME_HEADERS), _col(_LEVEL_HEADERS), _col(_STATE_HEADERS),
            _col(_POWER_HEADERS), _col(_COMBAT_POWER_HEADERS)]
    if all(c is None for c in cols):
        return {}

    def _cell(row, col):
        return row[col].strip() if col is not None and len(row) > col else ""

    profiles = {}
    for row in rows[1:]:
        if len(row) <= id_col:
            continue
        fid = row[id_col].strip()
        if not fid.isdigit():
            continue
        name, level, state, power, combat_power = (_cell(row, c) for c in cols)
        profile = (name, level, state, _power_cell(power), _power_cell(combat_power))
        if any(profile):
            profiles[fid] = profile
    return profiles


def _extract_ids_from_csv(text: str) -> list[str]:
    """Numeric player IDs from an uploaded CSV. With a recognised ID/FID header
    only that column is read (so the export's other columns don't leak in as
    bogus ids); otherwise every numeric cell is taken (plain ID lists). Order
    preserved, deduplicated."""
    rows = list(csv.reader(io.StringIO(text.strip())))
    if not rows:
        return []
    header = [h.strip().lower() for h in rows[0]]
    id_col = next((i for i, h in enumerate(header) if h in _ID_HEADERS), None)
    if id_col is not None:
        cells = (r[id_col] for r in rows[1:] if len(r) > id_col)
    else:
        cells = (cell for r in rows for cell in r)
    seen: set[str] = set()
    out: list[str] = []
    for cell in cells:
        v = cell.strip()
        if v.isdigit() and v not in seen:
            seen.add(v)
            out.append(v)
    return out


def _csv_rows(text: str):
    return list(csv.reader(io.StringIO((text or "").strip())))


def _header_index(header, names):
    return next((i for i, cell in enumerate(header) if cell in names), None)


def _csv_cell(row, index) -> str:
    if index is None or len(row) <= index:
        return ""
    return row[index].strip()


def _discord_user_id(cell: str):
    """A Discord user ID, or None when the cell is not one."""
    text = (cell or "").strip()
    if text.isascii() and text.isdigit() and len(text) in _DISCORD_ID_LENGTHS:
        return int(text)
    return None


def _discord_cells(text: str) -> list[tuple[str, str]]:
    """(player id, raw Discord cell) in file order.

    The player is the ID or FID column, one player per row. Blank cells are
    included so the caller can leave the current link. A file without this
    column returns nothing.
    """
    rows = _csv_rows(text)
    if len(rows) < 2:
        return []
    header = [cell.strip().lower() for cell in rows[0]]
    id_col = _header_index(header, _ID_HEADERS)
    discord_col = _header_index(header, _DISCORD_HEADERS)
    if id_col is None or discord_col is None:
        return []
    found = []
    for row in rows[1:]:
        fid = _csv_cell(row, id_col)
        if not fid.isdigit():
            continue
        found.append((fid, _csv_cell(row, discord_col)))
    return found


def _rounded_by_spreadsheet(cell: str, stored) -> bool:
    """Excel rounds an 18-digit ID when it saves, so that cell can't be trusted as a change."""
    if re.fullmatch(r"\d([.,]\d+)?E\+\d+", cell, re.IGNORECASE):
        return True
    return bool(stored) and cell[:15] == str(stored)[:15] and len(cell) == len(str(stored)) and set(cell[15:]) == {"0"}


def _stored_discord_ids() -> dict:
    try:
        with closing(sqlite3.connect("db/users.sqlite", timeout=30.0)) as db:
            return {str(fid): value for fid, value in db.execute("SELECT fid, discord_id FROM users")}
    except sqlite3.Error as e:
        logger.warning(f"Member import: could not read the linked Discord users: {e}")
        return {}


def _discord_id_error(fid: str, cell: str) -> str:
    """Same sentence shape as a bad power cell on an edit line."""
    return f"`{fid}` - `{cell[:30]}` isn't a Discord user ID (try `123456789012345678`)"


def _link_member_discord(fid, discord_id, server_id) -> str | None:
    try:
        with discord_link.users_db() as conn, discord_link.signup_db() as svs:
            return discord_link.set_discord_user(conn, fid, discord_id, server_id, svs_conn=svs)
    except sqlite3.Error as e:
        logger.error(f"Member import: could not link {fid} to Discord user {discord_id}: {e}")
        return None


def _apply_member_csv(text, alliance_id, server_id, known):
    """Update existing members from a member CSV.

    One row is updated, unchanged, or one error. A Discord user ID counts
    as an update when it is set or moved, and as unchanged when the cell is
    blank or already that member's user. A cell that is not a Discord user
    ID rejects the row, so nothing else on it is saved. Players not on the
    roster yet are returned for the add path. A bad Discord user ID is not
    added.

    Returns updated, skipped, errors, state fids, pending Discord ids, and
    fids that must not be added.
    """
    profiles = _extract_profiles_from_csv(text)
    discord_by_fid = dict(_discord_cells(text))
    stored = _stored_discord_ids() if discord_by_fid else {}
    updated, skipped = 0, 0
    errors, state_fids = [], []
    pending, blocked = {}, set()

    for fid in _extract_ids_from_csv(text):
        has_discord = fid in discord_by_fid
        cell = (discord_by_fid.get(fid) or "").strip() if has_discord else ""
        if fid in known and cell and _rounded_by_spreadsheet(cell, stored.get(fid)):
            cell = ""
        discord_id = _discord_user_id(cell) if cell else None
        profile = profiles.get(fid)
        line = f"{fid}, {', '.join(profile)}" if profile else ""

        # A bad earlier column wins, the same way an edit line stops at its first bad cell.
        if fid in known and line:
            parsed = parse_edit_line(line)
            if isinstance(parsed, str):
                errors.append(parsed)
                continue
        if has_discord and cell and discord_id is None:
            errors.append(_discord_id_error(fid, cell))
            blocked.add(fid)
            continue
        if fid not in known:
            if discord_id is not None:
                pending[fid] = discord_id
            continue

        edit_changed = False
        if line:
            row_updated, _, row_errors, row_states = apply_edit_lines(line, alliance_id)
            if row_errors:
                errors.extend(row_errors)
                continue
            edit_changed = bool(row_updated)
            state_fids.extend(row_states)

        discord_changed = False
        if discord_id is not None:
            result = _link_member_discord(fid, discord_id, server_id)
            if result in (discord_link.LINKED, discord_link.MOVED):
                discord_changed = True
            elif result == discord_link.MISSING:
                pending[fid] = discord_id

        if line or has_discord:
            if edit_changed or discord_changed:
                updated += 1
            else:
                skipped += 1

    return updated, skipped, errors, state_fids, pending, blocked


def _ids_from_table(ids: str) -> list[str]:
    """IDs from pasted CSV/TSV: the id/fid column, or the first column when there's no header."""
    lines = [line.strip() for line in ids.split('\n') if line.strip()]
    if not lines or not any(delimiter in lines[0] for delimiter in [',', '\t']):
        return []
    delimiter = '\t' if '\t' in lines[0] else ','
    try:
        rows = list(csv.reader(io.StringIO(ids), delimiter=delimiter))
    except Exception:
        return []
    if len(rows) <= 1:
        return []
    headers = [h.strip().lower() for h in rows[0]]
    id_col = next((i for i, h in enumerate(headers) if h in ['id', 'fid']), None)
    if id_col is None:
        if not (rows[0] and rows[0][0].strip().isdigit()):
            return []
        id_col, rows = 0, [[]] + rows
    cells = (row[id_col] for row in rows[1:] if len(row) > id_col and row[id_col].strip())
    return [fid for fid in (''.join(c for c in cell if c.isdigit()) for cell in cells) if fid]


def parse_member_ids(ids: str) -> list[str]:
    """IDs from the add-members box (table, one per line, or comma-separated), duplicates dropped."""
    ids_list = _ids_from_table(ids)
    if not ids_list:
        separator = '\n' if '\n' in ids else ','
        ids_list = [fid.strip() for fid in ids.split(separator) if fid.strip()]
    return list(dict.fromkeys(ids_list))


class _MemberAddProgress:
    # Drops the target message after MAX_FAILS edits fail in a row so callers
    # can fall through to a DM once the ephemeral interaction's 15-min webhook
    # token expires mid-operation.
    MAX_FAILS = 3

    def __init__(self, message):
        self.message = message
        self._fails = 0

    async def edit(self, embed):
        if self.message is None:
            return
        try:
            await self.message.edit(embed=embed)
            self._fails = 0
        except Exception as e:
            self._fails += 1
            if self._fails >= self.MAX_FAILS:
                logger.warning(
                    f"member_add: dropping progress message after {self._fails} failed edits "
                    f"(likely expired interaction: {e}); switching to headless"
                )
                self.message = None

_RTL_RANGES = [(0x0590, 0x08FF), (0xFB1D, 0xFDFF), (0xFE70, 0xFEFF)]


def _has_rtl(text: str) -> bool:
    return bool(text) and any(
        any(lo <= ord(c) <= hi for lo, hi in _RTL_RANGES) for c in text
    )


def _isolate_rtl(text: str) -> str:
    """Wrap RTL chars in FSI\u2026PDI so they don't reorder surrounding tokens."""
    if not _has_rtl(text):
        return text or ""
    return f"\u2068{text}\u2069"


def _ltr_line(text: str) -> str:
    """Prepend LRM so the whole line stays left-to-right when it contains
    RTL chars (FSI alone only protects neighbouring tokens, not the line)."""
    if not text:
        return text or ""
    return "\u200e" + text if _has_rtl(text) else text


def _troops_cell(member) -> str | None:
    tiers = [member.get(column) for column in TROOP_COLUMNS]
    if all(tier is None for tier in tiers):
        return None
    return "Troops " + "/".join("?" if tier is None else f"T{tier}" for tier in tiers)


def _highest_tier(member) -> int:
    return max(member.get(column) or 0 for column in TROOP_COLUMNS)


def _troops_rank(member):
    return -_highest_tier(member), -sum(member.get(column) or 0 for column in TROOP_COLUMNS)


EMBED_DESCRIPTION_LIMIT = 4096
SELECTION_PREVIEW_LIMIT = 10
TROOPS_KEY = f"{' / '.join(troop.title() for troop in TROOPS)} tier, from Player Sync"


def _compact_power(n) -> str:
    """Short power display (120.5M / 45.1B) for dense member lists."""
    try:
        n = int(n)
    except (TypeError, ValueError):
        return "—"
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.2f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n / 1_000:.0f}K"
    return str(n)


class MemberFilterModal(discord.ui.Modal):
    def __init__(self, parent_view: "MemberListView"):
        super().__init__(title="Filter Members")
        self.parent_view = parent_view
        self.name_input = discord.ui.TextInput(
            label="Name contains",
            default=parent_view.filter_name,
            required=False,
            max_length=100,
        )
        self.id_input = discord.ui.TextInput(
            label="ID contains",
            default=parent_view.filter_id,
            required=False,
            max_length=20,
        )
        self.state_input = discord.ui.TextInput(
            label="State (exact match)",
            default=parent_view.filter_state,
            required=False,
            max_length=10,
        )
        self.discord_input = discord.ui.TextInput(
            label="Discord user ID",
            default=parent_view.filter_discord,
            placeholder="The numeric Discord user ID",
            required=False,
            max_length=20,
        )
        self.tier_input = discord.ui.TextInput(
            label="Highest troop tier (at least)",
            default=parent_view.filter_tier,
            placeholder="Like 10 for members with a T10 troop or better",
            required=False,
            max_length=3,
        )
        self.add_item(self.name_input)
        self.add_item(self.id_input)
        self.add_item(self.state_input)
        self.add_item(self.discord_input)
        self.add_item(self.tier_input)

    async def on_submit(self, interaction: discord.Interaction):
        self.parent_view.filter_name = self.name_input.value.strip()
        self.parent_view.filter_id = self.id_input.value.strip()
        self.parent_view.filter_state = self.state_input.value.strip()
        self.parent_view.filter_discord = self.discord_input.value.strip()
        self.parent_view.filter_tier = self.tier_input.value.strip().upper().lstrip("T")
        self.parent_view.current_page = 0
        self.parent_view._build_components()
        await interaction.response.edit_message(
            embed=self.parent_view.build_embed(),
            view=self.parent_view,
        )


def selected_members_text(members, selected) -> str:
    picked = [(fid, name) for fid, name, _ in members if int(fid) in selected]
    lines = [f"• {name or '(no name)'} (`{fid}`)" for fid, name in picked[:SELECTION_PREVIEW_LIMIT]]
    if len(picked) > SELECTION_PREVIEW_LIMIT:
        lines.append(f"... and {len(picked) - SELECTION_PREVIEW_LIMIT} more")
    return "\n".join(lines)


def selection_summary(members, selected) -> str:
    return (f"**{theme.pinIcon} Selected: {count_text(len(selected), 'member')}**\n"
            f"{selected_members_text(members, selected)}")


class MemberListView(discord.ui.View):
    # Subclasses that offer Edit/Bulk Edit flip this so the embed can point at them.
    CAN_EDIT = False
    sync_ready = False  # set by the opener from api_available_async(); adds Player Sync to the hints
    PAGE_SIZE = 20
    SORTS = [
        ("FC \u2193",      lambda m: (-m['furnace_lv'], m['nickname'].casefold()), False),
        ("FC \u2191",      lambda m: (m['furnace_lv'], m['nickname'].casefold()),  False),
        ("Name A→Z",  lambda m: m['nickname'].casefold(),                      False),
        ("Name Z→A",  lambda m: m['nickname'].casefold(),                      True),
        ("ID \u2191",      lambda m: m['fid'],                                       False),
        ("State \u2191",   lambda m: (m['kid'] is None, m['kid'] or 0, -m['furnace_lv']), False),
        ("Troops \u2193",  lambda m: (*_troops_rank(m), m['nickname'].casefold()), False),
    ]

    def __init__(self, members, alliance_id, alliance_name, cog, author_id):
        super().__init__(timeout=menu_timeout())
        self.all_members = [_member_record(row) for row in members]
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.cog = cog
        self.author_id = author_id
        self.message = None
        self.current_page = 0
        self.sort_idx = 0
        self.filter_name = ""
        self.filter_id = ""
        self.filter_state = ""
        self.filter_discord = ""
        self.filter_tier = ""
        self.filter_unnamed = False
        self._reload_members()
        self._build_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only the user who opened this view can use these controls.",
                ephemeral=True,
            )
            return False
        return True

    def _has_filter(self) -> bool:
        return bool(self.filter_name or self.filter_id or self.filter_state
                    or self.filter_discord or self.filter_tier or self.filter_unnamed)

    def _unnamed(self):
        return [m for m in self.all_members if is_placeholder_name(m['nickname'], m['fid'])]

    def _filtered(self):
        out = self.all_members
        if self.filter_name:
            n = self.filter_name.casefold()
            out = [m for m in out if n in m['nickname'].casefold()]
        if self.filter_id:
            out = [m for m in out if self.filter_id in str(m['fid'])]
        if self.filter_state:
            try:
                target = int(self.filter_state)
                out = [m for m in out if m['kid'] == target]
            except ValueError:
                pass
        if self.filter_discord:
            try:
                target = int(self.filter_discord)
            except ValueError:
                out = []
            else:
                out = [m for m in out
                       if m.get('discord_id') is not None and int(m['discord_id']) == target]
        if self.filter_tier:
            out = ([m for m in out if _highest_tier(m) >= int(self.filter_tier)]
                   if self.filter_tier.isdigit() else [])
        if self.filter_unnamed:
            out = [m for m in out if is_placeholder_name(m['nickname'], m['fid'])]
        return out

    def _sorted_filtered(self):
        label, key, reverse = self.SORTS[self.sort_idx]
        return sorted(self._filtered(), key=key, reverse=reverse)

    def _build_components(self):
        self.clear_items()
        items = self._sorted_filtered()
        total_pages = max(1, (len(items) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        if self.current_page >= total_pages:
            self.current_page = max(0, total_pages - 1)

        prev_btn = discord.ui.Button(
            emoji=theme.prevIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page == 0,
            row=0,
        )
        prev_btn.callback = self._on_prev
        self.add_item(prev_btn)

        sort_btn = discord.ui.Button(
            label=f"Sort: {self.SORTS[self.sort_idx][0]}",
            style=discord.ButtonStyle.secondary,
            row=0,
        )
        sort_btn.callback = self._on_sort
        self.add_item(sort_btn)

        next_btn = discord.ui.Button(
            emoji=theme.nextIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page >= total_pages - 1,
            row=0,
        )
        next_btn.callback = self._on_next
        self.add_item(next_btn)

        filter_btn = discord.ui.Button(
            label="Filter",
            emoji=theme.searchIcon,
            style=discord.ButtonStyle.primary,
            row=1,
        )
        filter_btn.callback = self._on_filter
        self.add_item(filter_btn)

        if self._has_filter():
            clear_btn = discord.ui.Button(
                label="Clear Filter",
                emoji=theme.deniedIcon,
                style=discord.ButtonStyle.secondary,
                row=1,
            )
            clear_btn.callback = self._on_clear
            self.add_item(clear_btn)

        export_btn = discord.ui.Button(
            label="Export",
            emoji=theme.exportIcon,
            style=discord.ButtonStyle.success,
            row=1,
        )
        export_btn.callback = self._on_export
        self.add_item(export_btn)

    def build_embed(self) -> discord.Embed:
        items = self._sorted_filtered()
        total = len(items)
        total_pages = max(1, (total + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        start = self.current_page * self.PAGE_SIZE
        page_items = items[start:start + self.PAGE_SIZE]

        all_count = len(self.all_members)
        if self.all_members:
            max_fl = max(m['furnace_lv'] for m in self.all_members)
            avg_fl = sum(m['furnace_lv'] for m in self.all_members) / all_count
            max_label = self.cog.level_mapping.get(max_fl, str(max_fl))
            avg_label = self.cog.level_mapping.get(int(avg_fl), str(int(avg_fl)))
        else:
            max_label = avg_label = "-"

        header = [
            *self._intro_lines(),
            (f"{theme.chartIcon} **Total:** `{all_count}`  ·  "
             f"**Highest:** `{max_label}`  ·  **Avg:** `{avg_label}`"),
            f"{theme.listIcon} **Sort:** `{self.SORTS[self.sort_idx][0]}`",
        ]
        if any(m.get('power') is not None or m.get('combat_power') is not None
               for m in self.all_members):
            sources = ("from screenshot uploads, Edit or Player Sync" if self.sync_ready
                       else "from screenshot uploads or Edit")
            header.append(f"{theme.infoIcon} **PWR / CPWR:** Power and Combat Power, {sources}")
        unnamed_count = len(self._unnamed())
        if unnamed_count:
            hint = ""
            if self.CAN_EDIT:
                hint = ("  ·  select one and press Edit, use Bulk Edit, or let Player Sync fill them in"
                        if self.sync_ready else "  ·  select one and press Edit, or use Bulk Edit")
            header.append(f"{theme.warnIcon} **Still unnamed:** `{unnamed_count}`{hint}")
        if any(_troops_cell(m) for m in self.all_members):
            header.append(f"{theme.trainingIcon} **Troops:** {TROOPS_KEY}")
        if self._has_filter():
            parts = []
            if self.filter_name:
                parts.append(f"name~`{self.filter_name}`")
            if self.filter_id:
                parts.append(f"id~`{self.filter_id}`")
            if self.filter_state:
                parts.append(f"state=`{self.filter_state}`")
            if self.filter_discord:
                parts.append(f"discord=`{self.filter_discord}`")
            if self.filter_tier:
                parts.append(f"troops≥`T{self.filter_tier}`")
            if self.filter_unnamed:
                parts.append("unnamed only")
            header.append(
                f"{theme.searchIcon} **Filter:** {' · '.join(parts)}  →  `{total}` match"
            )
        header.append(f"{theme.lowerDivider}")

        if not page_items:
            body = f"\n{theme.deniedIcon} No members match the current filter."
        else:
            off_fids = minister_reminders.stopped_member_fids(m["fid"] for m in page_items)
            discipline = self._discipline_counts(page_items)
            rows = []
            for offset, m in enumerate(page_items, start=start + 1):
                level = self.cog.level_mapping.get(m['furnace_lv'], str(m['furnace_lv']))
                raw_nick = m['nickname'] or "(no name)"
                nick = _isolate_rtl(raw_nick)
                line1 = _ltr_line(f"`{offset:>3}.` {theme.userIcon} **{nick}**")
                line2 = f"     `{level}` · `ID {m['fid']}` · `State {m['kid']}`"
                row_lines = [line1, line2]
                pwr = []
                if m.get('power') is not None:
                    pwr.append(f"`PWR {_compact_power(m['power'])}`")
                if m.get('combat_power') is not None:
                    pwr.append(f"`CPWR {int(m['combat_power']):,}`")
                if troops := _troops_cell(m):
                    pwr.append(f"`{troops}`")
                if pwr:
                    row_lines.append("     " + " · ".join(pwr))
                if m.get('discord_id'):
                    row_lines.append(f"     {theme.linkIcon} <@{int(m['discord_id'])}>")
                if int(m["fid"]) in off_fids:
                    row_lines.append(f"     {theme.muteIcon} {minister_reminders.MEMBER_OFF}")
                if notes := discipline.get(int(m["fid"])):
                    row_lines.append(f"     {theme.warnIcon} {count_text(notes, 'active discipline note')}")
                rows.append("\n".join(row_lines))
            body = "\n".join(rows)

        embed = discord.Embed(
            title=f"{theme.userIcon} {self.alliance_name} \u2014 Member List",
            description="\n".join(header) + "\n" + body,
            color=theme.emColor1,
        )
        embed.set_footer(text=f"Page {self.current_page + 1}/{total_pages}")
        return embed

    def _intro_lines(self) -> list[str]:
        return [theme.upperDivider]

    def _discipline_counts(self, page_items) -> dict:
        if not self.CAN_EDIT:
            return {}
        return alliance_discipline.active_counts(self.alliance_id, (m["fid"] for m in page_items))

    async def _rerender(self, interaction: discord.Interaction):
        self._build_components()
        await interaction.response.edit_message(
            embed=self.build_embed(), view=self
        )

    async def _on_prev(self, interaction: discord.Interaction):
        if self.current_page > 0:
            self.current_page -= 1
        await self._rerender(interaction)

    async def _on_next(self, interaction: discord.Interaction):
        items = self._sorted_filtered()
        total_pages = max(1, (len(items) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        if self.current_page < total_pages - 1:
            self.current_page += 1
        await self._rerender(interaction)

    async def _on_sort(self, interaction: discord.Interaction):
        self.sort_idx = (self.sort_idx + 1) % len(self.SORTS)
        self.current_page = 0
        await self._rerender(interaction)

    async def _on_filter(self, interaction: discord.Interaction):
        await interaction.response.send_modal(MemberFilterModal(self))

    async def _on_clear(self, interaction: discord.Interaction):
        self.filter_name = self.filter_id = self.filter_state = self.filter_discord = self.filter_tier = ""
        self.filter_unnamed = False
        self.current_page = 0
        await self._rerender(interaction)

    async def _on_toggle_unnamed(self, interaction: discord.Interaction):
        self.filter_unnamed = not self.filter_unnamed
        self.current_page = 0
        await self._rerender(interaction)

    def _reload_members(self):
        """Re-read names/levels/state/power so the list shows what is saved."""
        for m in self.all_members:
            m.setdefault('discord_id', None)
            for key in ('power', 'power_updated_at', 'combat_power', 'combat_power_updated_at', *TROOP_COLUMNS):
                m.setdefault(key, None)
        try:
            with discord_link.users_db() as db:
                present = {row[1] for row in db.execute("PRAGMA table_info(users)")}
                columns = [name for name in _RELOAD_COLUMNS if name in present]
                if "fid" not in columns:
                    return
                rows = db.execute(
                    f"SELECT {', '.join(columns)} FROM users WHERE alliance = ?",
                    (str(self.alliance_id),)).fetchall()
        except sqlite3.Error as e:
            logger.warning(f"Member list: could not load members: {e}")
            return
        fresh = {row[0]: dict(zip(columns, row)) for row in rows}
        for m in self.all_members:
            row = fresh.get(m['fid'])
            if not row:
                continue
            if "nickname" in row:
                m['nickname'] = row['nickname'] or ''
            if "furnace_lv" in row:
                m['furnace_lv'] = row['furnace_lv'] or 0
            for key in ('kid', 'power', 'power_updated_at', 'combat_power',
                        'combat_power_updated_at', 'discord_id', *TROOP_COLUMNS):
                if key in row:
                    m[key] = row[key]

    async def refresh_after_edit(self, interaction: discord.Interaction, note,
                                 already_responded: bool = False):
        """Redraw the list after an edit; `note` is an optional ephemeral."""
        self._reload_members()
        self._build_components()
        if already_responded or interaction.response.is_done():
            if self.message:
                try:
                    await self.message.edit(embed=self.build_embed(), view=self)
                except discord.HTTPException:
                    pass
            return
        await interaction.response.edit_message(embed=self.build_embed(), view=self)
        if note:
            await interaction.followup.send(f"{theme.verifiedIcon} {note}", ephemeral=True)

    async def _on_edit_selected(self, interaction: discord.Interaction):
        fid = next(iter(self.pending_selections))
        member = next((m for m in self.all_members if m['fid'] == fid), None)
        if member is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} That member is no longer in this alliance.", ephemeral=True)
            return
        await interaction.response.send_modal(MemberEditModal(
            self, fid, member['nickname'], member['furnace_lv'], self.alliance_id,
            kid=member.get('kid'), power=member.get('power'),
            combat_power=member.get('combat_power')))

    async def _on_bulk_edit(self, interaction: discord.Interaction):
        """Prefill from the selection, else the current page."""
        if self.pending_selections:
            members = [m for m in self.all_members if m['fid'] in self.pending_selections]
        else:
            items = self._sorted_filtered()
            members = items[self.current_page * self.PAGE_SIZE:
                            (self.current_page + 1) * self.PAGE_SIZE]
        if not members:
            await interaction.response.send_message(
                f"{theme.deniedIcon} No members to edit in the current view.", ephemeral=True)
            return
        await interaction.response.send_modal(BulkMemberEditModal(
            self, self.alliance_id, prefill=build_prefill(members)))

    async def _on_export(self, interaction: discord.Interaction):
        items = self._sorted_filtered()
        if not items:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Nothing to export \u2014 current filter matches no members.",
                ephemeral=True,
            )
            return
        column_embed = discord.Embed(
            title=f"{theme.chartIcon} Select Export Columns",
            description=(
                f"**Alliance:** {self.alliance_name}\n"
                f"**Members in export:** {len(items)}"
                + (" (filtered view)" if self._has_filter() else "")
                + "\n\nClick the buttons to toggle columns on/off.\n"
                "All columns are selected by default."
            ),
            color=theme.emColor1,
        )
        column_view = ExportColumnSelectView(
            self.alliance_id, self.alliance_name, self.cog,
            include_alliance=False,
            prefiltered_members=items,
        )
        await interaction.response.send_message(
            embed=column_embed, view=column_view, ephemeral=True
        )


class MemberDiscordLinkView(discord.ui.View):
    """Follow-up for one player. The member list already uses every row."""

    def __init__(self, parent: "ManageMembersView", member: dict):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.fid = member['fid']
        self.nickname = escape_markdown(member.get('nickname') or 'Unnamed')
        self.discord_id = member.get('discord_id')
        picker_kwargs = {}
        if self.discord_id:
            picker_kwargs["default_values"] = [discord.Object(id=int(self.discord_id))]
        picker = discord.ui.UserSelect(
            placeholder="Pick a Discord user…",
            min_values=1,
            max_values=1,
            row=0,
            **picker_kwargs,
        )
        picker.callback = self._on_pick
        self.add_item(picker)
        clear_btn = discord.ui.Button(
            label="Remove Link",
            emoji=theme.minusIcon,
            style=discord.ButtonStyle.danger,
            row=1,
            disabled=not self.discord_id,
        )
        clear_btn.callback = self._on_clear
        self.add_item(clear_btn)

    def build_embed(self) -> discord.Embed:
        linked = f"<@{int(self.discord_id)}>" if self.discord_id else "None yet"
        return discord.Embed(
            title=f"{theme.linkIcon} Discord Link",
            description=(
                f"**Player:** {self.nickname} `{self.fid}`\n"
                f"**Discord:** {linked}\n\n"
                "Pick a Discord user.\n"
                f"{theme.minusIcon} **Remove Link** unlinks the current user."
            ),
            color=theme.emColor1,
        )

    async def _allowed(self, interaction: discord.Interaction) -> bool:
        guild_id = getattr(interaction, "guild_id", None)
        if (interaction.user.id == self.parent.author_id
                and self.parent.CAN_EDIT
                and await asyncio.to_thread(
                    _may_edit_members, interaction.user.id, guild_id, self.parent.alliance_id)):
            return True
        await interaction.response.send_message(
            f"{theme.deniedIcon} You don't have permission to edit members.",
            ephemeral=True,
        )
        return False

    def _remember(self, discord_id):
        for member in self.parent.all_members:
            if member['fid'] == self.fid:
                member['discord_id'] = discord_id
                return

    async def _finish(self, interaction: discord.Interaction, result: str, discord_id=None):
        if result in (discord_link.LINKED, discord_link.MOVED, discord_link.CLEARED):
            self._remember(None if result == discord_link.CLEARED else discord_id)
            self.parent._reload_members()
            self.parent._build_components()
            if self.parent.message is not None:
                try:
                    await self.parent.message.edit(embed=self.parent.build_embed(), view=self.parent)
                except discord.HTTPException as e:
                    logger.warning(f"Member list: could not refresh after a Discord link: {e}")
        member = next((m for m in self.parent.all_members if m['fid'] == self.fid), {'fid': self.fid})
        fresh = MemberDiscordLinkView(self.parent, member)
        embed = fresh.build_embed()
        embed.description = f"{_link_reply(result)}\n\n{embed.description}"
        await interaction.response.edit_message(embed=embed, view=fresh)

    async def _on_pick(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        picker = next(c for c in self.children if isinstance(c, discord.ui.UserSelect))
        chosen = picker.values
        if not chosen:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Pick a Discord user.", ephemeral=True,
            )
            return
        discord_id = int(chosen[0].id)
        guild = getattr(interaction, "guild", None)
        server_id = getattr(guild, "id", None)
        if server_id is None:
            server_id = getattr(interaction, "guild_id", None)
        with discord_link.users_db() as conn, discord_link.signup_db() as svs:
            result = discord_link.set_discord_user(
                conn, self.fid, discord_id, server_id, replace=True, svs_conn=svs,
            )
        await self._finish(interaction, result, discord_id)

    async def _on_clear(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        with discord_link.users_db() as conn, discord_link.signup_db() as svs:
            result = discord_link.clear_discord_user(conn, self.fid, svs_conn=svs)
        await self._finish(interaction, result)


class ManageMembersView(MemberListView):
    """One-stop alliance member view: filter, sort, multi-select, then act.

    Adds a multi-select dropdown of the current page plus action buttons
    (Remove / Transfer / Add / Select IDs / Export) on top of the existing
    filterable list. Selection persists across pages via `pending_selections`.
    """

    CAN_EDIT = True
    PAGE_SIZE = 15  # the Actions block plus 20 fully synced rows passes Discord's 4,096-character embed limit

    def __init__(self, members, alliance_id, alliance_name, cog, author_id,
                 alliances=None):
        self.pending_selections: set = set()
        self.alliances = alliances or []  # [(aid, name, count?), ...] for Transfer
        super().__init__(members, alliance_id, alliance_name, cog, author_id)

    @property
    def members(self):
        """3-tuple compatibility shim for IDMultiSelectModal."""
        return [(m['fid'], m['nickname'], m['furnace_lv']) for m in self.all_members]

    def _build_main_embed(self) -> discord.Embed:
        """IDMultiSelectModal compatibility — same content as build_embed."""
        return self.build_embed()

    def update_select_menu(self):
        """IDMultiSelectModal compatibility — rebuild everything."""
        self._build_components()

    def update_action_buttons(self):
        """IDMultiSelectModal compatibility — covered by _build_components."""

    def _intro_lines(self) -> list[str]:
        return [
            "**Actions**",
            theme.upperDivider,
            f"{theme.searchIcon} **Filter** / {theme.searchIcon} **Select IDs**",
            "└ Narrow the list, or pick members by ID",
            f"{theme.addIcon} **Add Members** / {theme.minusIcon} **Remove**",
            "└ Add players by ID, or remove the picked members",
            f"{theme.transferIcon} **Transfer**",
            "└ Move the picked members to another alliance",
            f"{theme.editListIcon} **Edit** / {theme.linkIcon} **Discord**",
            "└ Change one member's details or Discord",
            f"{theme.warnIcon} **Discipline**",
            "└ Warnings and kicks noted for one member",
            f"{theme.editListIcon} **Bulk Edit** / {theme.importIcon} **Import** / {theme.exportIcon} **Export**",
            "└ Edit many members, or load and save a CSV file",
            theme.middleDivider,
        ]

    def build_embed(self) -> discord.Embed:
        embed = super().build_embed()
        if self.pending_selections:
            embed.description = (
                f"{embed.description}\n\n"
                f"{selection_summary(self.members, self.pending_selections)}"
            )
        if len(embed.description) > EMBED_DESCRIPTION_LIMIT:
            embed.description = embed.description.replace(
                "\n".join(self._intro_lines()), theme.upperDivider, 1)
        return embed

    def _build_components(self):
        self.clear_items()
        items = self._sorted_filtered()
        total_pages = max(1, (len(items) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        if self.current_page >= total_pages:
            self.current_page = max(0, total_pages - 1)
        page_items = items[self.current_page * self.PAGE_SIZE:
                           (self.current_page + 1) * self.PAGE_SIZE]

        # Row 0: multi-select dropdown of current page (if anything to show)
        if page_items:
            options = []
            for m in page_items[:25]:
                fid = m['fid']
                level = self.cog.level_mapping.get(m['furnace_lv'], str(m['furnace_lv']))
                is_selected = fid in self.pending_selections
                options.append(discord.SelectOption(
                    label=(m['nickname'] or "(no name)")[:50],
                    value=str(fid),
                    description=f"ID: {fid} · {level} · State {m['kid']}"[:100],
                    emoji=theme.verifiedIcon if is_selected else theme.userIcon,
                    default=is_selected,
                ))
            select = discord.ui.Select(
                placeholder=f"{theme.membersIcon} Select members on this page (Page "
                            f"{self.current_page + 1}/{total_pages})",
                options=options,
                min_values=0,
                max_values=len(options),
                row=0,
            )
            select.callback = self._on_select
            self.add_item(select)

        # Row 1: pagination + sort
        prev_btn = discord.ui.Button(
            emoji=theme.prevIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page == 0,
            row=1,
        )
        prev_btn.callback = self._on_prev
        self.add_item(prev_btn)

        sort_btn = discord.ui.Button(
            label=f"Sort: {self.SORTS[self.sort_idx][0]}",
            style=discord.ButtonStyle.secondary,
            row=1,
        )
        sort_btn.callback = self._on_sort
        self.add_item(sort_btn)

        next_btn = discord.ui.Button(
            emoji=theme.nextIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page >= total_pages - 1,
            row=1,
        )
        next_btn.callback = self._on_next
        self.add_item(next_btn)

        if self._has_filter():
            clear_btn = discord.ui.Button(
                label="Clear Filter", emoji=theme.deniedIcon,
                style=discord.ButtonStyle.secondary, row=1,
            )
            clear_btn.callback = self._on_clear
            self.add_item(clear_btn)

        unnamed_count = len(self._unnamed())
        if unnamed_count or self.filter_unnamed:
            unnamed_btn = discord.ui.Button(
                label=f"Unnamed ({unnamed_count})", emoji=theme.warnIcon,
                style=discord.ButtonStyle.success if self.filter_unnamed
                else discord.ButtonStyle.secondary,
                row=1,
            )
            unnamed_btn.callback = self._on_toggle_unnamed
            self.add_item(unnamed_btn)

        # Row 2: find, add and remove members
        filter_btn = discord.ui.Button(
            label="Filter", emoji=theme.searchIcon,
            style=discord.ButtonStyle.primary, row=2,
        )
        filter_btn.callback = self._on_filter
        self.add_item(filter_btn)

        select_ids_btn = discord.ui.Button(
            label="Select IDs", emoji=theme.searchIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        select_ids_btn.callback = self._on_select_ids
        self.add_item(select_ids_btn)

        add_btn = discord.ui.Button(
            label="Add Members", emoji=theme.addIcon,
            style=discord.ButtonStyle.success, row=2,
        )
        add_btn.callback = self._on_add_members
        self.add_item(add_btn)

        has_selection = bool(self.pending_selections)
        remove_btn = discord.ui.Button(
            label=f"Remove ({len(self.pending_selections)})" if has_selection else "Remove",
            emoji=theme.minusIcon,
            style=discord.ButtonStyle.danger,
            disabled=not has_selection,
            row=2,
        )
        remove_btn.callback = self._on_remove_selected
        self.add_item(remove_btn)

        # Row 3: act on the picked members

        # Need 2+ alliances to transfer
        can_transfer = has_selection and len(self.alliances) >= 2
        transfer_btn = discord.ui.Button(
            label=f"Transfer ({len(self.pending_selections)})" if has_selection else "Transfer",
            emoji=theme.transferIcon,
            style=discord.ButtonStyle.primary,
            disabled=not can_transfer,
            row=3,
        )
        transfer_btn.callback = self._on_transfer_selected
        self.add_item(transfer_btn)

        edit_btn = discord.ui.Button(
            label="Edit", emoji=theme.editListIcon,
            style=discord.ButtonStyle.primary,
            disabled=len(self.pending_selections) != 1,
            row=3,
        )
        edit_btn.callback = self._on_edit_selected
        self.add_item(edit_btn)

        if self.CAN_EDIT:
            discord_btn = discord.ui.Button(
                label="Discord",
                emoji=theme.linkIcon,
                style=discord.ButtonStyle.primary,
                custom_id="member_discord",
                disabled=len(self.pending_selections) != 1,
                row=3,
            )
            discord_btn.callback = self._on_discord_link
            self.add_item(discord_btn)

            discipline_btn = discord.ui.Button(
                label="Discipline",
                emoji=theme.warnIcon,
                style=discord.ButtonStyle.primary,
                disabled=len(self.pending_selections) != 1,
                row=3,
            )
            discipline_btn.callback = self._on_discipline
            self.add_item(discipline_btn)

        # Row 4: bulk changes, file transfer + back to alliance hub
        bulk_btn = discord.ui.Button(
            label="Bulk Edit", emoji=theme.editListIcon,
            style=discord.ButtonStyle.primary, row=4,
        )
        bulk_btn.callback = self._on_bulk_edit
        self.add_item(bulk_btn)

        import_btn = discord.ui.Button(
            label="Import", emoji=theme.importIcon,
            style=discord.ButtonStyle.success, row=4,
        )
        import_btn.callback = self._on_import
        self.add_item(import_btn)

        export_btn = discord.ui.Button(
            label="Export", emoji=theme.exportIcon,
            style=discord.ButtonStyle.success, row=4,
        )
        export_btn.callback = self._on_export
        self.add_item(export_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=4,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    async def _on_select(self, interaction: discord.Interaction):
        select = next(c for c in self.children if isinstance(c, discord.ui.Select))
        items = self._sorted_filtered()
        page_items = items[self.current_page * self.PAGE_SIZE:
                           (self.current_page + 1) * self.PAGE_SIZE]
        page_fids = {m['fid'] for m in page_items}
        # Replace this page's contribution with the new selection
        self.pending_selections -= page_fids
        for value in select.values:
            self.pending_selections.add(int(value))
        await self._rerender(interaction)

    async def _single_editable_member(self, interaction: discord.Interaction, purpose: str):
        """The one selected member, or None after telling the user why not."""
        guild_id = getattr(interaction, "guild_id", None)
        if (interaction.user.id != self.author_id or not self.CAN_EDIT
                or not await asyncio.to_thread(
                    _may_edit_members, interaction.user.id, guild_id, self.alliance_id)):
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have permission to edit members.",
                ephemeral=True,
            )
            return None
        if len(self.pending_selections) != 1:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Select one member to {purpose}.",
                ephemeral=True,
            )
            return None
        fid = next(iter(self.pending_selections))
        member = next((m for m in self.all_members if m['fid'] == fid), None)
        if member is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} That member is no longer in this alliance.",
                ephemeral=True,
            )
        return member

    async def _on_discord_link(self, interaction: discord.Interaction):
        member = await self._single_editable_member(interaction, "link a Discord user")
        if member is None:
            return
        view = MemberDiscordLinkView(self, member)
        await interaction.response.send_message(
            embed=view.build_embed(), view=view, ephemeral=True,
        )

    async def _on_discipline(self, interaction: discord.Interaction):
        member = await self._single_editable_member(interaction, "open its Discipline Log")
        if member is None:
            return
        view = alliance_discipline.DisciplineLogView(
            interaction.user.id, self.alliance_id, member['fid'], member['nickname'] or "Unnamed",
            on_change=self._refresh_message)
        await view.show(interaction, ephemeral=True)

    async def _refresh_message(self):
        self._build_components()
        if self.message is not None:
            try:
                await self.message.edit(embed=self.build_embed(), view=self)
            except discord.HTTPException as e:
                logger.warning(f"Member list: could not refresh after a discipline change: {e}")

    async def _on_add_members(self, interaction: discord.Interaction):
        await interaction.response.send_modal(AddMemberModal(self.alliance_id))

    async def _on_import(self, interaction: discord.Interaction):
        """Bulk-add members from an uploaded .csv. A Discord User ID column links those players."""
        instructions = discord.Embed(
            title=f"{theme.importIcon} Import Members from CSV",
            description=(
                f"Upload a **.csv** file **in this channel** within 2 minutes.\n\n"
                f"**Format**\n"
                f"{theme.upperDivider}\n"
                f"• Header row with an **`ID`** (or `FID`) column, or the bot's export file as-is.\n"
                f"• Add **`Name`**, **`FC Level`**, **`State`**, **`Power`**, **`Combat Power`** or **`Discord User ID`** "
                f"columns to set them. Members already in the alliance get updated, new ones "
                f"are added already named.\n"
                f"• Give several players the same **`Discord User ID`** to link them all to that person.\n"
                f"• Levels take either form: `82` or `FC 10 - 2`. Power takes `134512345` or `134.5M`.\n"
                f"• A plain list of IDs (one per line or comma-separated) works too.\n"
                f"{theme.lowerDivider}\n\n"
                f"{theme.boltIcon} Export this alliance, fill in the names in a spreadsheet, "
                f"then import the file back to apply them all at once."
            ),
            color=theme.emColor1,
        )
        await interaction.response.send_message(embed=instructions, ephemeral=True)

        def _check(m: discord.Message) -> bool:
            return (
                m.author.id == self.author_id
                and m.channel.id == interaction.channel_id
                and bool(m.attachments)
                and m.attachments[0].filename.lower().endswith(".csv")
            )

        try:
            upload = await self.cog.bot.wait_for("message", check=_check, timeout=120)
        except asyncio.TimeoutError:
            await interaction.edit_original_response(embed=discord.Embed(
                title=f"{theme.deniedIcon} Import Timeout",
                description="No .csv was uploaded within 2 minutes. Tap Import to try again.",
                color=theme.emColor2,
            ))
            return

        try:
            raw = await upload.attachments[0].read()
            ids = raw.decode("utf-8-sig", errors="replace")
        except Exception as e:
            logger.error(f"Member import: could not read CSV: {e}")
            await interaction.edit_original_response(embed=discord.Embed(
                title=f"{theme.deniedIcon} Couldn't Read File",
                description=f"That file couldn't be read: {e}",
                color=theme.emColor2,
            ))
            return

        try:
            await upload.delete()  # the upload was just transport; keep the channel tidy
        except discord.HTTPException:
            pass

        fids = _extract_ids_from_csv(ids)
        if not fids:
            await interaction.edit_original_response(embed=discord.Embed(
                title=f"{theme.deniedIcon} No IDs Found",
                description="That file had no usable player IDs. Use the export file "
                            "as-is, or a list of numeric IDs.",
                color=theme.emColor2,
            ))
            return

        # Existing members get updated; new IDs are added (and named) below.
        # A Discord user ID is one of those columns: one row is updated,
        # unchanged, or a single couldn't-read line.
        profiles = _extract_profiles_from_csv(ids)
        known = await asyncio.to_thread(self._known_fids)
        guild = getattr(interaction, "guild", None)
        server_id = getattr(guild, "id", None)
        if server_id is None:
            server_id = getattr(interaction, "guild_id", None)
        updated, skipped, errors, state_fids, pending, blocked = await asyncio.to_thread(
            _apply_member_csv, ids, self.alliance_id, server_id, known)
        caught = enqueue_catchups(self.cog.bot, state_fids)
        logger.info(
            f"Member import on alliance {self.alliance_id}: "
            f"{updated} updated, {skipped} unchanged, {len(errors)} rejected"
        )

        new_fids = [f for f in fids if f not in known and f not in blocked]
        if not new_fids:
            await interaction.edit_original_response(
                embed=edit_result_embed(f"{theme.importIcon} Import Complete",
                                        updated, skipped, errors, added=0, caught=caught))
            await self.refresh_after_edit(interaction, None, already_responded=True)
            return

        if updated or skipped or errors:
            await interaction.followup.send(
                embed=edit_result_embed(f"{theme.editListIcon} Existing Members Updated",
                                        updated, skipped, errors, caught=caught),
                ephemeral=True)
        # Hand off only the ID column so the count isn't polluted by the export's
        # other columns; the profiles ride along so new members land already named.
        await self.cog.add_user(
            interaction, self.alliance_id, "\n".join(new_fids),
            profiles=profiles, discord_ids=pending, discord_server_id=server_id)

    def _known_fids(self) -> set:
        try:
            with sqlite3.connect('db/users.sqlite', timeout=30.0) as db:
                return {str(r[0]) for r in db.execute("SELECT fid FROM users").fetchall()}
        except sqlite3.Error as e:
            logger.warning(f"Member import: could not read existing IDs: {e}")
            return set()

    async def _on_select_ids(self, interaction: discord.Interaction):
        await interaction.response.send_modal(IDMultiSelectModal(self))

    async def _on_remove_selected(self, interaction: discord.Interaction):
        if not self.pending_selections:
            return
        await interaction.response.send_message(
            embed=discord.Embed(
                title=f"{theme.warnIcon} Confirm Removal",
                description=(
                    f"Remove **{count_text(len(self.pending_selections), 'member')}** "
                    f"from **{self.alliance_name}**?\n"
                    f"{selected_members_text(self.members, self.pending_selections)}\n\n"
                    f"This is permanent and cannot be undone."
                ),
                color=theme.emColor2,
            ),
            view=_RemoveSelectedConfirmView(self),
            ephemeral=True,
        )

    async def _on_transfer_selected(self, interaction: discord.Interaction):
        if not self.pending_selections or len(self.alliances) < 2:
            return
        target_options = [
            discord.SelectOption(
                label=name[:50],
                value=str(aid),
                description=f"ID: {aid}" + (f" · {count} members" if count is not None else ""),
                emoji=theme.allianceIcon,
            )
            for aid, name, count in (
                (a[0], a[1], a[2] if len(a) > 2 else None) for a in self.alliances
            )
            if aid != self.alliance_id
        ]
        if not target_options:
            await interaction.response.send_message(
                f"{theme.deniedIcon} No other alliances available to transfer to.",
                ephemeral=True,
            )
            return

        target_select = discord.ui.Select(
            placeholder=f"{theme.pinIcon} Choose the target alliance…",
            options=target_options,
        )
        target_view = discord.ui.View(timeout=menu_timeout())
        target_view.add_item(target_select)

        parent_view = self
        async def target_callback(target_interaction: discord.Interaction):
            try:
                target_alliance_id = int(target_select.values[0])
                with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                    cur = alliance_db.cursor()
                    cur.execute(
                        "SELECT name FROM alliance_list WHERE alliance_id = ?",
                        (target_alliance_id,),
                    )
                    target_name = cur.fetchone()[0]
                lock_ok, locked_kid, moved, skipped = await transfer_members(
                    parent_view.cog.bot, target_interaction.user,
                    [m for m in parent_view.all_members if m['fid'] in parent_view.pending_selections],
                    (parent_view.alliance_id, parent_view.alliance_name), (target_alliance_id, target_name))
                if not moved:
                    await target_interaction.response.edit_message(
                        embed=_no_members_moved_embed(lock_ok, target_name, locked_kid, skipped), view=None)
                    return

                # Refresh parent view's data — drop transferred members from local cache
                transferred = {m['fid'] for m in moved}
                parent_view.all_members = [
                    m for m in parent_view.all_members if m['fid'] not in transferred
                ]
                parent_view.pending_selections.clear()
                parent_view._build_components()

                await target_interaction.response.edit_message(
                    embed=discord.Embed(
                        title=f"{theme.verifiedIcon} Transfer Complete",
                        description=(
                            f"Moved **{len(moved)}** member(s) from "
                            f"**{parent_view.alliance_name}** to **{target_name}**.\n\n"
                            + (f"{_state_skip_line(target_name, locked_kid, skipped)}\n\n" if skipped else "")
                            + "_The Manage Members list behind this dialog has been refreshed._"
                        ),
                        color=theme.emColor3,
                    ),
                    view=None,
                )
                if parent_view.message:
                    try:
                        await parent_view.message.edit(
                            embed=parent_view.build_embed(), view=parent_view,
                        )
                    except discord.HTTPException:
                        pass
            except Exception as e:
                logger.error(f"Transfer error: {e}")
                print(f"Transfer error: {e}")
                await target_interaction.response.edit_message(
                    embed=discord.Embed(
                        title=f"{theme.deniedIcon} Error",
                        description="An error occurred during the transfer operation.",
                        color=theme.emColor2,
                    ),
                    view=None,
                )

        target_select.callback = target_callback
        await interaction.response.send_message(
            embed=discord.Embed(
                title=f"{theme.pinIcon} Target Alliance",
                description=(
                    f"Transferring **{count_text(len(self.pending_selections), 'member')}** "
                    f"out of **{self.alliance_name}**:\n"
                    f"{selected_members_text(self.members, self.pending_selections)}\n\n"
                    f"Pick a target alliance below."
                ),
                color=theme.emColor1,
            ),
            view=target_view,
            ephemeral=True,
        )

    async def _on_back(self, interaction: discord.Interaction):
        main_menu = self.cog.bot.get_cog("MainMenu")
        if main_menu:
            await main_menu.show_alliance_hub(interaction, self.alliance_id)
        else:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Main Menu module not found.", ephemeral=True
            )


async def _post_alliance_log(bot, alliance_id, embed) -> None:
    """Send an embed to the alliance's configured Activity Log channel, if set."""
    try:
        with sqlite3.connect('db/settings.sqlite', timeout=30.0) as conn:
            row = conn.execute(
                "SELECT channel_id FROM alliance_logs WHERE alliance_id = ?",
                (alliance_id,),
            ).fetchone()
        if not (row and row[0]):
            return
        ch = bot.get_channel(int(row[0]))
        if ch:
            await ch.send(embed=embed)
    except Exception as e:
        logger.error(f"Alliance log post failed: {e}")


async def transfer_members(bot, user, members, source, target, actor_label="Administrator"):
    """Moves member rows between two (id, name) alliances and logs it in both. Honors the target's
    state lock. Returns (lock_ok, locked_kid, moved rows, skipped names)."""
    (source_id, source_name), (target_id, target_name) = source, target
    lock_ok, locked_kid, fids, skipped = await asyncio.to_thread(
        _split_by_state_lock, target_id, [m['fid'] for m in members])
    if not lock_ok or not fids:
        return lock_ok, locked_kid, [], skipped
    with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as users_db:
        placeholders = ",".join("?" * len(fids))
        users_db.execute(f"UPDATE users SET alliance = ? WHERE fid IN ({placeholders})", [target_id, *fids])
        users_db.commit()
    logger.info(f"Bulk transfer: {len(fids)} members from {source_name} to {target_name}")

    allowed = set(fids)
    moved = [m for m in members if m['fid'] in allowed]
    for alliance_id, name, extra_line in (
        (source_id, source_name, f"**Transferred To:** {target_name}\n"),
        (target_id, target_name, f"**Transferred From:** {source_name}\n"),
    ):
        await _post_alliance_log(bot, alliance_id, _member_action_log_embed(
            f"{theme.allianceIcon} Member Transfer", name, user, moved,
            extra_line=extra_line, actor_label=actor_label))
    return lock_ok, locked_kid, moved, skipped


def _member_action_log_embed(title, alliance_name, admin, rows, extra_line="", actor_label="Administrator"):
    """Audit embed for a bulk member action (remove/transfer), listing up to 20 members."""
    listed = "\n".join(f"ID{i+1}: {m['fid']} - {m['nickname']}" for i, m in enumerate(rows[:20]))
    if len(rows) > 20:
        listed += f"\n... and {len(rows) - 20} more"
    return discord.Embed(
        title=title,
        description=(
            f"**Alliance:** {alliance_name}\n"
            f"**{actor_label}:** {admin.name} (`{admin.id}`)\n"
            f"**Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
            f"{extra_line}"
            f"**Total Members:** {len(rows)}\n\n"
            "**Members:**\n```\n" + listed + "\n```"
        ),
        color=theme.emColor2,
    )


class _RemoveSelectedConfirmView(discord.ui.View):
    """Yes/no confirmation for ManageMembersView's Remove Selected action."""

    def __init__(self, parent_view: ManageMembersView):
        super().__init__(timeout=confirm_timeout())
        self.parent_view = parent_view

    @discord.ui.button(label="Confirm Remove", emoji=theme.minusIcon,
                       style=discord.ButtonStyle.danger)
    async def confirm(self, interaction: discord.Interaction, button: discord.ui.Button):
        fids = list(self.parent_view.pending_selections)
        if not fids:
            await interaction.response.edit_message(
                embed=discord.Embed(
                    title=f"{theme.deniedIcon} Nothing Selected",
                    description="No members are selected.",
                    color=theme.emColor2,
                ),
                view=None,
            )
            return
        try:
            removed = set(fids)
            removed_rows = [m for m in self.parent_view.all_members if m['fid'] in removed]
            with sqlite3.connect('db/users.sqlite') as users_db:
                cur = users_db.cursor()
                placeholders = ",".join("?" * len(fids))
                cur.execute(
                    f"DELETE FROM users WHERE fid IN ({placeholders})", fids
                )
                users_db.commit()
            logger.info(
                f"Bulk remove: {len(fids)} members from "
                f"{self.parent_view.alliance_name}"
            )
            await _post_alliance_log(
                self.parent_view.cog.bot, self.parent_view.alliance_id,
                _member_action_log_embed(
                    f"{theme.trashIcon} Bulk Member Removal",
                    self.parent_view.alliance_name, interaction.user, removed_rows,
                ),
            )
            self.parent_view.all_members = [
                m for m in self.parent_view.all_members if m['fid'] not in removed
            ]
            self.parent_view.pending_selections.clear()
            self.parent_view._build_components()
            await interaction.response.edit_message(
                embed=discord.Embed(
                    title=f"{theme.verifiedIcon} Members Removed",
                    description=(
                        f"Removed **{len(fids)}** member(s) from "
                        f"**{self.parent_view.alliance_name}**."
                    ),
                    color=theme.emColor3,
                ),
                view=None,
            )
            if self.parent_view.message:
                try:
                    await self.parent_view.message.edit(
                        embed=self.parent_view.build_embed(),
                        view=self.parent_view,
                    )
                except discord.HTTPException:
                    pass
        except Exception as e:
            logger.error(f"Remove error: {e}")
            print(f"Remove error: {e}")
            await interaction.response.edit_message(
                embed=discord.Embed(
                    title=f"{theme.deniedIcon} Error",
                    description=f"Failed to remove members: {e}",
                    color=theme.emColor2,
                ),
                view=None,
            )

    @discord.ui.button(label="Cancel", emoji=theme.deniedIcon,
                       style=discord.ButtonStyle.secondary)
    async def cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.edit_message(
            embed=discord.Embed(
                title=f"{theme.deniedIcon} Removal Cancelled",
                description="No members were removed.",
                color=theme.emColor4,
            ),
            view=None,
        )


class AllianceMemberOperations(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.conn_alliance = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.c_alliance = self.conn_alliance.cursor()

        self.conn_users = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.c_users = self.conn_users.cursor()
        
        self.level_mapping = LEVEL_MAPPING


        # Log directory for audit logs (member additions)
        self.log_directory = 'log'
        if not os.path.exists(self.log_directory):
            os.makedirs(self.log_directory)
        self.log_file = os.path.join(self.log_directory, 'alliance_memberlog.txt')

    async def show_power_rankings_for(self, interaction: discord.Interaction, alliance_id: int):
        """Show the alliance roster sorted by Power (highest first) with last-updated timestamps."""
        with sqlite3.connect('db/alliance.sqlite') as alliance_db:
            row = alliance_db.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)
            ).fetchone()
        if not row:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Alliance not found.", ephemeral=True
            )
            return
        alliance_name = row[0]

        with sqlite3.connect('db/users.sqlite') as users_db:
            members = users_db.execute(
                "SELECT fid, nickname, power, power_updated_at, "
                "combat_power, combat_power_updated_at "
                "FROM users WHERE alliance = ?",
                (alliance_id,),
            ).fetchall()

        view = AlliancePowerRankingsView(
            members, alliance_id, alliance_name, self, interaction.user.id,
        )
        await safe_edit_message(
            interaction, embed=view.build_embed(), view=view, content=None,
        )
        try:
            view.message = _bot_editable_message(interaction, await interaction.original_response())
        except discord.HTTPException:
            pass

    async def show_manage_members_for(self, interaction: discord.Interaction, alliance_id: int):
        """Open the unified Manage Members view (filter, sort, multi-select, act)."""
        with sqlite3.connect('db/alliance.sqlite') as alliance_db:
            cursor = alliance_db.cursor()
            cursor.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)
            )
            row = cursor.fetchone()
        if not row:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Alliance not found.", ephemeral=True
            )
            return
        alliance_name = row[0]

        with sqlite3.connect('db/users.sqlite') as users_db:
            present = {row[1] for row in users_db.execute("PRAGMA table_info(users)")}
            columns = [name for name in ("fid", "nickname", "furnace_lv", "kid", "discord_id")
                       if name in present]
            members = users_db.execute(
                f"SELECT {', '.join(columns)} FROM users WHERE alliance = ?",
                (alliance_id,),
            ).fetchall()

        # Alliances accessible to this admin — used for Transfer Selected target picker
        accessible, _ = PermissionManager.get_admin_alliances(
            interaction.user.id, interaction.guild_id
        )
        alliances_with_counts = []
        for aid, name in accessible:
            with sqlite3.connect('db/users.sqlite') as users_db:
                cur = users_db.cursor()
                cur.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (aid,))
                count = cur.fetchone()[0] or 0
            alliances_with_counts.append((aid, name, count))

        view = ManageMembersView(
            members, alliance_id, alliance_name, self,
            interaction.user.id, alliances=alliances_with_counts,
        )
        view.sync_ready = await api_available_async()
        await safe_edit_message(
            interaction, embed=view.build_embed(), view=view, content=None,
        )
        try:
            view.message = _bot_editable_message(interaction, await interaction.original_response())
        except Exception:
            pass

    async def show_export_members(self, interaction: discord.Interaction):
        """Direct entry to Export Members flow (skip the operations sub-menu)."""
        try:
            alliances, is_global = PermissionManager.get_admin_alliances(
                interaction.user.id,
                interaction.guild_id
            )

            if not alliances:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} No alliance found with your permissions.",
                    ephemeral=True
                )
                return

            select_embed = discord.Embed(
                title=f"{theme.chartIcon} Alliance Selection - Export Members",
                description=(
                    f"Select the alliance to export members from:\n\n"
                    f"**Permission Details**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.userIcon} **Access Level:** `{'Global Admin' if is_global else 'Alliance Admin'}`\n"
                    f"{theme.searchIcon} **Access Type:** `{'All Alliances' if is_global else 'Assigned Alliances'}`\n"
                    f"{theme.chartIcon} **Available Alliances:** `{len(alliances)}`\n"
                    f"{theme.lowerDivider}"
                ),
                color=theme.emColor1
            )

            alliances_with_counts = []
            for alliance_id, name in alliances:
                with sqlite3.connect('db/users.sqlite') as users_db:
                    cursor = users_db.cursor()
                    cursor.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (alliance_id,))
                    member_count = cursor.fetchone()[0]
                    alliances_with_counts.append((alliance_id, name, member_count))

            view = AllianceSelectViewWithAll(alliances_with_counts, self)

            async def select_callback(select_interaction: discord.Interaction):
                selected_value = view.current_select.values[0]

                if selected_value == "all":
                    alliance_id = "all"
                    alliance_name = "ALL ALLIANCES"
                    column_embed = discord.Embed(
                        title=f"{theme.chartIcon} Select Export Columns",
                        description=(
                            f"**Export Type:** ALL ALLIANCES\n"
                            f"**Total Alliances:** {len(alliances_with_counts)}\n\n"
                            "Click the buttons to toggle columns on/off.\n"
                            "All columns are selected by default.\n\n"
                            "**Available Columns:**\n"
                            "• **Alliance** - Alliance name\n"
                            "• **ID** - Member ID\n"
                            "• **Name** - Member's nickname\n"
                            "• **FC Level** - Furnace level\n"
                            "• **State** - State ID\n"
                            "• **Discord User ID** - Linked Discord user"
                        ),
                        color=theme.emColor1
                    )
                    column_view = ExportColumnSelectView(alliance_id, alliance_name, self, include_alliance=True)
                else:
                    alliance_id = int(selected_value)
                    alliance_name = next((name for aid, name, _ in alliances_with_counts if aid == alliance_id), "Unknown")
                    column_embed = discord.Embed(
                        title=f"{theme.chartIcon} Select Export Columns",
                        description=(
                            f"**Alliance:** {alliance_name}\n\n"
                            "Click the buttons to toggle columns on/off.\n"
                            "All columns are selected by default.\n\n"
                            "**Available Columns:**\n"
                            "• **ID** - Member ID\n"
                            "• **Name** - Member's nickname\n"
                            "• **FC Level** - Furnace level\n"
                            "• **State** - State ID\n"
                            "• **Discord User ID** - Linked Discord user"
                        ),
                        color=theme.emColor1
                    )
                    column_view = ExportColumnSelectView(alliance_id, alliance_name, self, include_alliance=False)

                await select_interaction.response.edit_message(embed=column_embed, view=column_view)

            view.callback = select_callback
            await interaction.response.send_message(
                embed=select_embed,
                view=view,
                ephemeral=True
            )

        except Exception as e:
            logger.error(f"Error in show_export_members: {e}")
            print(f"Error in show_export_members: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} An error occurred during the export process.",
                ephemeral=True
            )

    async def show_transfer_members(self, interaction: discord.Interaction):
        """Direct entry to Transfer Members flow (skip the operations sub-menu)."""
        try:
            alliances, is_global = PermissionManager.get_admin_alliances(
                interaction.user.id,
                interaction.guild_id
            )

            if not alliances:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} No alliance found with your permissions.",
                    ephemeral=True
                )
                return

            select_embed = discord.Embed(
                title=f"{theme.refreshIcon} Alliance Selection - Member Transfer",
                description=(
                    f"Select the **source** alliance from which you want to transfer members:\n\n"
                    f"**Permission Details**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.userIcon} **Access Level:** `{'Global Admin' if is_global else 'Alliance Admin'}`\n"
                    f"{theme.searchIcon} **Access Type:** `{'All Alliances' if is_global else 'Assigned Alliances'}`\n"
                    f"{theme.chartIcon} **Available Alliances:** `{len(alliances)}`\n"
                    f"{theme.lowerDivider}"
                ),
                color=theme.emColor1
            )

            alliances_with_counts = []
            for alliance_id, name in alliances:
                with sqlite3.connect('db/users.sqlite') as users_db:
                    cursor = users_db.cursor()
                    cursor.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (alliance_id,))
                    member_count = cursor.fetchone()[0]
                    alliances_with_counts.append((alliance_id, name, member_count))

            view = AllianceSelectView(alliances_with_counts, self)

            async def source_callback(source_interaction: discord.Interaction):
                try:
                    source_alliance_id = int(view.current_select.values[0])

                    with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                        cursor = alliance_db.cursor()
                        cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (source_alliance_id,))
                        source_alliance_name = cursor.fetchone()[0]

                    with sqlite3.connect('db/users.sqlite') as users_db:
                        cursor = users_db.cursor()
                        cursor.execute("""
                            SELECT fid, nickname, furnace_lv
                            FROM users
                            WHERE alliance = ?
                            ORDER BY furnace_lv DESC, nickname
                        """, (source_alliance_id,))
                        members = cursor.fetchall()

                    if not members:
                        await source_interaction.response.send_message(
                            f"{theme.deniedIcon} No members found in this alliance.",
                            ephemeral=True
                        )
                        return

                    max_fl = max(member[2] for member in members)
                    avg_fl = sum(member[2] for member in members) / len(members)

                    member_embed = discord.Embed(
                        title=f"{theme.userIcon} {source_alliance_name} - Member Selection",
                        description=(
                            f"```ml\n"
                            f"Alliance Statistics\n"
                            f"══════════════════════════\n"
                            f"{theme.chartIcon} Total Members    : {len(members)}\n"
                            f"{theme.levelIcon} Highest Level    : {self.level_mapping.get(max_fl, str(max_fl))}\n"
                            f"{theme.chartIcon} Average Level    : {self.level_mapping.get(int(avg_fl), str(int(avg_fl)))}\n"
                            f"══════════════════════════\n"
                            f"```\n"
                            f"Select the member to transfer:\n\n"
                            f"**Selection Methods**\n"
                            f"{theme.num1Icon} Pick members from the dropdown below\n"
                            f"{theme.num2Icon} Click **Select IDs** to add one or more IDs at once\n"
                            f"{theme.middleDivider}"
                        ),
                        color=theme.emColor1
                    )

                    member_view = MemberSelectView(
                        members,
                        source_alliance_name,
                        self,
                        is_remove_operation=False,
                        alliance_id=source_alliance_id,
                        alliances=alliances_with_counts
                    )

                    async def member_callback(member_interaction: discord.Interaction, selected_fids=None):
                        if not selected_fids:
                            await member_interaction.response.send_message("No members selected", ephemeral=True)
                            return

                        with sqlite3.connect('db/users.sqlite') as users_db:
                            cursor = users_db.cursor()
                            placeholders = ','.join('?' * len(selected_fids))
                            cursor.execute(f"SELECT fid, nickname FROM users WHERE fid IN ({placeholders})", selected_fids)
                            selected_members = cursor.fetchall()

                        member_list = "\n".join([f"• {nickname} (ID: {fid})" for fid, nickname in selected_members[:10]])
                        if len(selected_members) > 10:
                            member_list += f"\n... and {len(selected_members) - 10} more"

                        target_embed = discord.Embed(
                            title=f"{theme.pinIcon} Target Alliance Selection",
                            description=(
                                f"**Transferring {len(selected_fids)} member(s):**\n"
                                f"{member_list}\n\n"
                                f"Select the target alliance:"
                            ),
                            color=theme.emColor1
                        )

                        target_options = [
                            discord.SelectOption(
                                label=f"{name[:50]}",
                                value=str(alliance_id),
                                description=f"ID: {alliance_id} | Members: {count}",
                                emoji=theme.allianceIcon
                            ) for alliance_id, name, count in alliances_with_counts
                            if alliance_id != source_alliance_id
                        ]
                        if not target_options:
                            no_target_msg = f"{theme.deniedIcon} There is no other alliance to transfer these members to."
                            if member_interaction.response.is_done():
                                await member_interaction.followup.send(no_target_msg, ephemeral=True)
                            else:
                                await member_interaction.response.send_message(no_target_msg, ephemeral=True)
                            return

                        target_select = discord.ui.Select(
                            placeholder=f"{theme.pinIcon} Select target alliance...",
                            options=target_options
                        )

                        target_view = discord.ui.View(timeout=menu_timeout())
                        target_view.add_item(target_select)

                        async def target_callback(target_interaction: discord.Interaction):
                            target_alliance_id = int(target_select.values[0])

                            try:
                                with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                                    cursor = alliance_db.cursor()
                                    cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (target_alliance_id,))
                                    target_alliance_name = cursor.fetchone()[0]

                                lock_ok, locked_kid, moved_fids, skipped = await asyncio.to_thread(
                                    _split_by_state_lock, target_alliance_id, selected_fids
                                )
                                if not lock_ok or not moved_fids:
                                    await target_interaction.response.edit_message(
                                        embed=_no_members_moved_embed(
                                            lock_ok, target_alliance_name, locked_kid, skipped),
                                        view=None
                                    )
                                    return

                                with sqlite3.connect('db/users.sqlite') as users_db:
                                    cursor = users_db.cursor()
                                    placeholders = ','.join('?' * len(moved_fids))
                                    cursor.execute(
                                        f"UPDATE users SET alliance = ? WHERE fid IN ({placeholders})",
                                        [target_alliance_id] + moved_fids
                                    )
                                    users_db.commit()

                                moved = {str(f) for f in moved_fids}
                                moved_list = "\n".join(
                                    f"• {nickname} (ID: {fid})"
                                    for fid, nickname in [m for m in selected_members if str(m[0]) in moved][:10]
                                )
                                if len(moved_fids) > 10:
                                    moved_list += f"\n... and {len(moved_fids) - 10} more"
                                skip_text = (f"\n\n{_state_skip_line(target_alliance_name, locked_kid, skipped)}"
                                             if skipped else "")
                                success_embed = discord.Embed(
                                    title=f"{theme.verifiedIcon} Transfer Successful",
                                    description=(
                                        f"**Members Transferred:** {len(moved_fids)}\n"
                                        f"{theme.allianceOldIcon} **Source:** {source_alliance_name}\n"
                                        f"{theme.allianceIcon} **Target:** {target_alliance_name}\n\n"
                                        f"**Transferred Members:**\n{moved_list}{skip_text}"
                                    ),
                                    color=theme.emColor3
                                )

                                await target_interaction.response.edit_message(
                                    embed=success_embed,
                                    view=None
                                )

                                logger.info(
                                    f"Bulk transfer: {len(moved_fids)} members from {source_alliance_name} to {target_alliance_name}"
                                )

                            except Exception as e:
                                logger.error(f"Transfer error: {e}")
                                print(f"Transfer error: {e}")
                                error_embed = discord.Embed(
                                    title=f"{theme.deniedIcon} Error",
                                    description="An error occurred during the transfer operation.",
                                    color=theme.emColor2
                                )
                                await target_interaction.response.edit_message(
                                    embed=error_embed,
                                    view=None
                                )

                        target_select.callback = target_callback
                        try:
                            await member_interaction.response.edit_message(
                                embed=target_embed,
                                view=target_view
                            )
                        except Exception:
                            await member_interaction.edit_original_response(
                                embed=target_embed,
                                view=target_view
                            )

                    member_view.callback = member_callback
                    await source_interaction.response.edit_message(
                        embed=member_embed,
                        view=member_view
                    )

                except Exception as e:
                    logger.error(f"Source callback error: {e}")
                    await source_interaction.response.send_message(
                        f"{theme.deniedIcon} An error occurred. Please try again.",
                        ephemeral=True
                    )

            view.callback = source_callback
            await interaction.response.send_message(
                embed=select_embed,
                view=view,
                ephemeral=True
            )

        except Exception as e:
            logger.error(f"Error in show_transfer_members: {e}")
            print(f"Error in show_transfer_members: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} An error occurred during the transfer operation.",
                ephemeral=True
            )

    def _get_queue_size(self) -> int:
        """Get the current ProcessQueue size, or 0 if unavailable."""
        process_queue = self.bot.get_cog('ProcessQueue')
        if not process_queue:
            return 0
        return process_queue.get_queue_info().get('queue_size', 0)

    async def handle_member_add_process(self, process):
        details = process.get('details', {})
        alliance_id = details.get('alliance_id')
        alliance_name = details.get('alliance_name')
        ids = details.get('ids')
        invoker_id = details.get('invoker_id')
        invoker_name = details.get('invoker_name', 'unknown')

        if not alliance_id or not ids:
            logger.error(f"member_add process {process['id']} missing alliance_id or ids")
            return

        process_queue = self.bot.get_cog('ProcessQueue')
        runtime = process_queue.get_runtime_context(process['id']) if process_queue else {}
        interaction = runtime.get('interaction')

        message = None
        if interaction is not None:
            try:
                message = await interaction.original_response()
            except Exception as e:
                logger.warning(f"member_add process {process['id']}: could not fetch progress message ({e}); running headless")

        if message is None:
            logger.info(f"member_add process {process['id']}: running headless (no live message)")

        await self._process_add_user(
            message, alliance_id, alliance_name, ids, invoker_id, invoker_name,
            process_id=process['id'], resumed_state=details.get('resumed_state'),
            profiles=details.get('profiles'),
            discord_ids=details.get('discord_ids'),
            discord_server_id=details.get('discord_server_id'),
        )

    async def add_user(self, interaction: discord.Interaction, alliance_id: str, ids: str,
                       profiles: Optional[dict] = None, discord_ids: Optional[dict] = None,
                       discord_server_id=None):
        self.c_alliance.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
        alliance_name = self.c_alliance.fetchone()
        if alliance_name:
            alliance_name = alliance_name[0]
        else:
            await interaction.response.send_message("Alliance not found.", ephemeral=True)
            return

        if not await self.is_admin(interaction.user.id):
            await interaction.response.send_message("You do not have permission to use this command.", ephemeral=True)
            return

        process_queue = self.bot.get_cog('ProcessQueue')
        if not process_queue:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Process Queue module not found.",
                ephemeral=True
            )
            return

        # Mirror the processing parse (newlines win over commas) so the preview count matches.
        member_count = len([x for x in (ids.split('\n') if '\n' in ids else ids.split(',')) if x.strip()])

        # Always send the progress embed up front (whether queued or starting now)
        embed = discord.Embed(
            title=f"{theme.userIcon} User Addition Progress",
            description=f"Processing {member_count} members for **{alliance_name}**...\n\n**Progress:** `0/{member_count}`",
            color=theme.emColor1
        )
        embed.add_field(
            name=f"\n{theme.verifiedIcon} Successfully Added (0/{member_count})",
            value="-",
            inline=False
        )
        embed.add_field(
            name=f"{theme.deniedIcon} Failed (0/{member_count})",
            value="-",
            inline=False
        )
        embed.add_field(
            name=f"{theme.warnIcon} Already Exists (0/{member_count})",
            value="-",
            inline=False
        )
        # Import reuses this with an already-answered interaction (it showed
        # upload instructions first), so edit that ephemeral instead.
        if interaction.response.is_done():
            await interaction.edit_original_response(content=None, embed=embed)
        else:
            await interaction.response.send_message(embed=embed, ephemeral=True)

        # Enqueue the operation, attaching the live interaction for progress updates
        process_id = process_queue.enqueue(
            action='member_add',
            priority=MEMBER_ADD,
            alliance_id=int(alliance_id) if str(alliance_id).isdigit() else None,
            details={
                'alliance_id': str(alliance_id),
                'alliance_name': alliance_name,
                'ids': ids,
                'invoker_id': interaction.user.id,
                'invoker_name': interaction.user.name,
                'profiles': profiles or {},
                'discord_ids': discord_ids or {},
                'discord_server_id': discord_server_id,
            },
        )
        process_queue.attach_runtime_context(process_id, {
            'interaction': interaction,
        })

        # If anything is ahead of us, surface queue position + DM-fallback note
        # so the admin knows it's normal for the embed to sit idle for a while.
        try:
            pos = process_queue.get_position(process_id)
            if pos and pos > 1:
                qs = self._get_queue_size()
                embed.description = (
                    f"Processing {member_count} members for **{alliance_name}**...\n\n"
                    f"{theme.listIcon} **Queue position:** {pos} of {qs}\n"
                    f"{theme.warnIcon} If processing takes longer than ~14 minutes "
                    f"(Discord ephemeral expiry), the final result will be DM'd to you.\n\n"
                    f"**Progress:** `0/{member_count}`"
                )
                await interaction.edit_original_response(embed=embed)
        except Exception:
            pass  # non-fatal — the operation still runs

    def _insert_member(self, fid, nickname, furnace_lv, kid, alliance_id, power, combat_power):
        # Roll back on failure: this connection lives as long as the cog and would hold the lock.
        now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            self.c_users.execute("""
                INSERT INTO users (fid, nickname, furnace_lv, kid, stove_lv_content, alliance,
                                   power, power_updated_at, combat_power, combat_power_updated_at)
                VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)
            """, (fid, nickname, furnace_lv, kid, alliance_id,
                  power, now_iso if power else None,
                  combat_power, now_iso if combat_power else None))
            self.conn_users.commit()
        except sqlite3.Error:
            self.conn_users.rollback()
            raise

    async def _resolve_new_member(self, fid, alliance_id, kid_ok, locked_kid, profile):
        """(NewMember, denial reason or None): the API's state when it has one, else one probe."""
        csv_name, csv_level, *_ = profile or _NO_PROFILE
        member = await look_up_new_member(self.bot, fid, alliance_id, csv_name, parse_furnace_level(csv_level))
        if not kid_ok:
            return member, STATE_CHECK_UNAVAILABLE
        if locked_kid is not None and not member.verified:
            return member, state_lock_reason(locked_kid, member.kid)
        return member, None

    async def _process_add_user(self, message: Optional[discord.Message], alliance_id: str, alliance_name: str,
                                ids: str, invoker_id: Optional[int], invoker_name: str,
                                process_id: Optional[int] = None,
                                resumed_state: Optional[dict] = None,
                                profiles: Optional[dict] = None,
                                discord_ids: Optional[dict] = None,
                                discord_server_id=None):
        progress = _MemberAddProgress(message)
        ids_list = parse_member_ids(ids)

        # Pre-check which IDs already exist in the database
        already_in_db = []
        fids_to_process = []
        
        for fid in ids_list:
            self.c_users.execute("SELECT nickname, alliance FROM users WHERE fid=?", (fid,))
            existing = self.c_users.fetchone()
            if existing:
                alliance_val = existing[1]
                self.c_alliance.execute("SELECT 1 FROM alliance_list WHERE alliance_id=?", (alliance_val,))
                if alliance_val and self.c_alliance.fetchone() is None:
                    # Orphan (alliance deleted): drop stale row so the ID can be re-added.
                    self.c_users.execute("DELETE FROM users WHERE fid=?", (fid,))
                    self.conn_users.commit()
                    fids_to_process.append(fid)
                else:
                    already_in_db.append((fid, existing[0]))
            else:
                fids_to_process.append(fid)
        
        total_users = len(ids_list)

        # Build a fresh progress embed. When `message` is provided, we edit it in place;
        # when it's None (headless / crash recovery), we just update the local copy and
        # DM the final version to the invoker at the end.
        embed = discord.Embed(
            title=f"{theme.userIcon} User Addition Progress",
            description=f"Processing {total_users} members for **{alliance_name}**...\n\n**Progress:** `0/{total_users}`",
            color=theme.emColor1,
        )
        embed.add_field(name=f"\n{theme.verifiedIcon} Successfully Added (0/{total_users})", value="-", inline=False)
        embed.add_field(name=f"{theme.deniedIcon} Failed (0/{total_users})", value="-", inline=False)
        embed.add_field(name=f"{theme.warnIcon} Already Exists (0/{total_users})", value="-", inline=False)

        rate_text = ""

        # Update embed with rate information
        qs = self._get_queue_size()
        queue_info = f"\n{theme.listIcon} **Operations in queue:** {qs}" if qs > 0 else ""
        embed.description = f"Processing {total_users} members...\n{rate_text}{queue_info}\n\n**Progress:** `0/{total_users}`"
        embed.color = discord.Color.blue()
        await progress.edit(embed)

        # On resume after preempt, credit prior-run successes to Successfully-Added
        # so the counters don't visually reset to zero.
        prior_added_fids = set(resumed_state.get('added_fids', [])) if resumed_state else set()
        prior_error_fids = resumed_state.get('error_fids', []) if resumed_state else []

        added_users = [(fid, nick) for (fid, nick) in already_in_db if fid in prior_added_fids]
        already_exists_users = [(fid, nick) for (fid, nick) in already_in_db if fid not in prior_added_fids]
        error_users = list(prior_error_fids)

        added_count = len(added_users)
        error_count = len(error_users)
        already_exists_count = len(already_exists_users)

        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_file_path = os.path.join(self.log_directory, 'add_memberlog.txt')
        
        # Determine input format
        input_format = "Simple IDs"
        if '\t' in ids and ',' not in ids.split('\n')[0] if '\n' in ids else ids:
            input_format = "TSV Format"
        elif ',' in ids and len(ids.split(',')[0]) > 10:
            input_format = "CSV Format"
        
        try:
            with open(log_file_path, 'a', encoding='utf-8') as log_file:
                log_file.write(f"\n{'='*50}\n")
                log_file.write(f"Date: {timestamp}\n")
                log_file.write(f"Administrator: {invoker_name} (ID: {invoker_id})\n")
                log_file.write(f"Alliance: {alliance_name} (ID: {alliance_id})\n")
                log_file.write(f"Input Format: {input_format}\n")
                # Avoid nested f-strings for Python 3.9+ compatibility
                if len(ids_list) <= 20:
                    ids_display = ', '.join(ids_list)
                else:
                    ids_display = f"{', '.join(ids_list[:20])}... ({len(ids_list)} total)"
                log_file.write(f"IDs to Process: {ids_display}\n")
                log_file.write(f"Total Members to Process: {total_users}\n")
                log_file.write(f"Operations in Queue: {self._get_queue_size()}\n")
                log_file.write('-'*50 + '\n')

            if added_count > 0:
                embed.set_field_at(
                    0,
                    name=f"{theme.verifiedIcon} Successfully Added ({added_count}/{total_users})",
                    value=_join_names([n for _, n in added_users]),
                    inline=False
                )
            if error_count > 0:
                embed.set_field_at(
                    1,
                    name=f"{theme.deniedIcon} Failed ({error_count}/{total_users})",
                    value=_join_names(error_users),
                    inline=False
                )
            if already_exists_count > 0:
                embed.set_field_at(
                    2,
                    name=f"{theme.warnIcon} Already Exists ({already_exists_count}/{total_users})",
                    value=_join_names([n for _, n in already_exists_users]),
                    inline=False
                )
            if added_count > 0 or error_count > 0 or already_exists_count > 0:
                await progress.edit(embed)
            
            # Cooperative preemption: yield to higher-priority work between members
            process_queue_cog = self.bot.get_cog('ProcessQueue')

            # Resolve the alliance's state lock once for the whole batch.
            kid_ok, locked_kid = resolve_alliance_kid(alliance_id)

            index = 0
            while index < len(fids_to_process):
                if process_queue_cog and process_queue_cog.stop_requested():
                    logger.info(f"AllianceMemberOps: member add for {alliance_name} stopped by an admin")
                    break
                # Check for higher-priority work
                if process_queue_cog and process_queue_cog.should_preempt():
                    logger.info(f"AllianceMemberOps: Preempting member add for {alliance_name} - higher priority work waiting")
                    self._checkpoint_member_add_state(
                        process_queue_cog, process_id, alliance_id, alliance_name,
                        ids, invoker_id, invoker_name, added_users, error_users,
                        profiles=profiles, discord_ids=discord_ids,
                        discord_server_id=discord_server_id,
                    )
                    raise PreemptedException()

                fid = fids_to_process[index]
                try:
                    # Update progress
                    qs = self._get_queue_size()
                    queue_info = f"\n{theme.listIcon} **Operations in queue:** {qs}" if qs > 0 else ""
                    current_progress = already_exists_count + index + 1
                    embed.description = f"Processing {total_users} members...\n{rate_text}{queue_info}\n\n**Progress:** `{current_progress}/{total_users}`"
                    await progress.edit(embed)
                    
                    profile = (profiles or {}).get(str(fid))
                    member, state_error = await self._resolve_new_member(
                        fid, alliance_id, kid_ok, locked_kid, profile)

                    if state_error:
                        with open(log_file_path, 'a', encoding='utf-8') as log_file:
                            log_file.write(f"REJECTED: ID {fid} - {state_error}\n")
                        error_count += 1
                        error_users.append(fid)
                        embed.set_field_at(
                            1,
                            name=f"{theme.deniedIcon} Failed ({error_count}/{total_users})",
                            value=_join_names(error_users),
                            inline=False
                        )
                        await progress.edit(embed)
                        index += 1
                        continue

                    # State comes from the add-path check above so locks still apply;
                    # CSV state only updates existing members.
                    *_, csv_power, csv_combat_power = profile or _NO_PROFILE
                    nickname, kid = member.nickname, member.kid
                    power = member.power or parse_power(csv_power)
                    combat_power = parse_power(csv_combat_power)
                    try:  # Pre-filtered, so this ID should not already exist.
                        self._insert_member(fid, nickname, member.furnace_lv, kid, alliance_id, power, combat_power)
                        await store_new_member(member, fid)

                        with open(self.log_file, 'a', encoding='utf-8') as f:
                            f.write(f"[{timestamp}] Successfully added member - ID: {fid}, State: {kid}\n")

                        added_count += 1
                        added_users.append((fid, nickname))
                        embed.set_field_at(
                            0,
                            name=f"{theme.verifiedIcon} Successfully Added ({added_count}/{total_users})",
                            value=_join_names([n for _, n in added_users]),
                            inline=False
                        )
                        await progress.edit(embed)

                    except sqlite3.IntegrityError as e:
                        with open(log_file_path, 'a', encoding='utf-8') as log_file:
                            log_file.write(f"ERROR: Member already exists (race condition?) - ID {fid}: {str(e)}\n")
                        already_exists_count += 1
                        already_exists_users.append((fid, nickname))
                        embed.set_field_at(
                            2,
                            name=f"{theme.warnIcon} Already Exists ({already_exists_count}/{total_users})",
                            value=_join_names([n for _, n in already_exists_users]),
                            inline=False
                        )
                        await progress.edit(embed)

                    except Exception as e:
                        with open(log_file_path, 'a', encoding='utf-8') as log_file:
                            log_file.write(f"ERROR: Database error for ID {fid}: {str(e)}\n")
                        error_count += 1
                        error_users.append(fid)
                        embed.set_field_at(
                            1,
                            name=f"{theme.deniedIcon} Failed ({error_count}/{total_users})",
                            value=_join_names(error_users),
                            inline=False
                        )
                        await progress.edit(embed)

                    index += 1

                except PreemptedException:
                    raise
                except Exception as e:
                    with open(log_file_path, 'a', encoding='utf-8') as log_file:
                        log_file.write(f"ERROR: Request failed for ID {fid}: {str(e)}\n")
                    error_count += 1
                    error_users.append(fid)
                    await progress.edit(embed)
                    index += 1

            self._apply_pending_discord_links(discord_ids, discord_server_id)

            # After the loop: a GIFT_REDEEM catch-up would preempt this MEMBER_ADD.
            if added_users:
                caught = enqueue_catchups(self.bot, [fid for fid, _ in added_users])
                if caught:
                    logger.info(f"member_add: queued code catch-up for {caught} new member(s) "
                                f"in alliance {alliance_id}")

            embed.set_field_at(0, name=f"{theme.verifiedIcon} Successfully Added ({added_count}/{total_users})",
                value=_join_names([nickname for _, nickname in added_users]),
                inline=False
            )
            
            embed.set_field_at(1, name=f"{theme.deniedIcon} Failed ({error_count}/{total_users})",
                value=_join_names(error_users),
                inline=False
            )
            
            embed.set_field_at(2, name=f"{theme.warnIcon} Already Exists ({already_exists_count}/{total_users})",
                value=_join_names([nickname for _, nickname in already_exists_users]),
                inline=False
            )

            await progress.edit(embed)

            try:
                with sqlite3.connect('db/settings.sqlite') as settings_db:
                    cursor = settings_db.cursor()
                    cursor.execute("""
                        SELECT channel_id 
                        FROM alliance_logs 
                        WHERE alliance_id = ?
                    """, (alliance_id,))
                    alliance_log_result = cursor.fetchone()
                    
                    if alliance_log_result and alliance_log_result[0]:
                        added_ids = [str(fid) for fid, _ in added_users]
                        failed_ids = [str(fid) for fid in error_users]
                        existing_ids = [str(fid) for fid, _ in already_exists_users]
                        description = (
                            f"**Alliance:** {alliance_name}\n"
                            f"**Administrator:** {invoker_name} (`{invoker_id}`)\n"
                            f"**Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
                            f"**Results:**\n"
                            f"{theme.verifiedIcon} Successfully Added: {added_count}\n"
                            f"{theme.deniedIcon} Failed: {error_count}\n"
                            f"{theme.warnIcon} Already Exists: {already_exists_count}\n"
                        )
                        if added_ids:
                            description += f"\n**Added IDs:**\n```\n{', '.join(added_ids)}\n```"
                        if failed_ids:
                            description += f"\n**Failed IDs:**\n```\n{', '.join(failed_ids)}\n```"
                        if existing_ids:
                            description += f"\n**Already Existing IDs:**\n```\n{', '.join(existing_ids)}\n```"
                        log_embed = discord.Embed(
                            title=f"{theme.userIcon} Members Added to Alliance",
                            description=description,
                            color=theme.emColor3
                        )

                        try:
                            alliance_channel_id = int(alliance_log_result[0])
                            alliance_log_channel = self.bot.get_channel(alliance_channel_id)
                            if alliance_log_channel:
                                await alliance_log_channel.send(embed=log_embed)
                        except Exception as e:
                            with open(log_file_path, 'a', encoding='utf-8') as log_file:
                                log_file.write(f"ERROR: Alliance Log Sending Error: {str(e)}\n")

            except Exception as e:
                with open(log_file_path, 'a', encoding='utf-8') as log_file:
                    log_file.write(f"ERROR: Log record error: {str(e)}\n")

            with open(log_file_path, 'a', encoding='utf-8') as log_file:
                log_file.write(f"\nFinal Results:\n")
                log_file.write(f"Successfully Added: {added_count}\n")
                log_file.write(f"Failed: {error_count}\n")
                log_file.write(f"Already Exists: {already_exists_count}\n")
                log_file.write(f"{'='*50}\n")

        except PreemptedException:
            raise
        except Exception as e:
            with open(log_file_path, 'a', encoding='utf-8') as log_file:
                log_file.write(f"CRITICAL ERROR: {str(e)}\n")
                log_file.write(f"{'='*50}\n")

        # Calculate total processing time
        end_time = datetime.now()
        start_time = datetime.strptime(timestamp, '%Y-%m-%d %H:%M:%S')
        processing_time = (end_time - start_time).total_seconds()

        qs = self._get_queue_size()
        queue_info = f"\n{theme.listIcon} **Operations still in queue:** {qs}" if qs > 0 else ""

        embed.title = f"{theme.verifiedIcon} User Addition Completed"
        embed.description = (
            f"Process completed for {total_users} members.\n"
            f"**Processing Time:** {processing_time:.1f} seconds{queue_info}\n\n"
        )
        embed.color = discord.Color.green()
        await progress.edit(embed)

        await self._notify_invoker_if_headless(progress.message, invoker_id, embed)

    def _apply_pending_discord_links(self, discord_ids, server_id):
        """Link players added from a Discord User ID column. Other players stay."""
        if not discord_ids:
            return
        for fid, discord_id in discord_ids.items():
            _link_member_discord(fid, discord_id, server_id)

    def _checkpoint_member_add_state(self, process_queue_cog, process_id: Optional[int],
                                     alliance_id: str, alliance_name: str, ids: str,
                                     invoker_id: Optional[int], invoker_name: str,
                                     added_users: list, error_users: list,
                                     profiles: Optional[dict] = None,
                                     discord_ids: Optional[dict] = None,
                                     discord_server_id=None):
        if process_queue_cog is None or process_id is None:
            return
        try:
            process_queue_cog.update_details(process_id, {
                'alliance_id': str(alliance_id),
                'alliance_name': alliance_name,
                'ids': ids,
                'invoker_id': invoker_id,
                'invoker_name': invoker_name,
                'profiles': profiles or {},
                'discord_ids': discord_ids or {},
                'discord_server_id': discord_server_id,
                'resumed_state': {
                    'added_fids': [fid for (fid, _) in added_users],
                    'error_fids': list(error_users),
                },
            })
        except Exception as e:
            logger.warning(f"member_add: failed to checkpoint state for process {process_id} ({e})")

    async def _notify_invoker_if_headless(self, message: Optional[discord.Message],
                                          invoker_id: Optional[int], embed: discord.Embed):
        if message is not None or not invoker_id:
            return
        try:
            user = self.bot.get_user(invoker_id) or await self.bot.fetch_user(invoker_id)
            if user is None:
                return
            note = discord.Embed(
                description=(
                    f"{theme.warnIcon} Your earlier member-add operation resumed after a bot restart. "
                    f"The original progress message is no longer reachable, so here is the final result:"
                ),
                color=theme.emColor2,
            )
            await user.send(embed=note)
            await user.send(embed=embed)
        except Exception as e:
            logger.warning(f"member_add: could not DM invoker {invoker_id} with headless result ({e})")

    async def is_admin(self, user_id):
        is_admin, _ = PermissionManager.is_admin(user_id)
        return is_admin

    def register_queue_handlers(self, process_queue_cog):
        process_queue_cog.register_handler('member_add', self.handle_member_add_process)
        logger.info("AllianceMemberOps: Registered member_add handler with ProcessQueue")

    def _register_with_queue(self):
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if process_queue_cog:
            self.register_queue_handlers(process_queue_cog)
        else:
            logger.error("AllianceMemberOps: ProcessQueue cog not found, member_add operations will not work")

    async def cog_load(self):
        # A reload never re-fires on_ready, so re-register here when already connected.
        if self.bot.is_ready():
            self._register_with_queue()

    @commands.Cog.listener()
    async def on_ready(self):
        self._register_with_queue()

    async def cog_unload(self):
        self.conn_users.close()
        self.conn_alliance.close()

    async def process_member_export(self, interaction: discord.Interaction, alliance_id, alliance_name: str, selected_columns: list, export_format: str, prefiltered_members: list | None = None):
        """Process the member export with selected columns and format.
        When prefiltered_members is provided, uses it instead of querying DB."""
        try:
            # Update the message to show processing
            processing_embed = discord.Embed(
                title="⏳ Processing Export",
                description="Generating your export file...",
                color=theme.emColor1
            )
            await interaction.response.edit_message(embed=processing_embed, view=None)

            # Build the SQL query based on selected columns
            db_columns = [col[0] for col in selected_columns]
            headers = [col[1] for col in selected_columns]

            if prefiltered_members is not None:
                filtered_columns = [col for col in selected_columns if col[0] != 'alliance_name']
                db_columns = [col[0] for col in filtered_columns]
                headers = [col[1] for col in filtered_columns]
                members = [
                    tuple(m.get(col) if col == "discord_id" else m[col] for col in db_columns)
                    for m in prefiltered_members
                ]
            elif alliance_id == "all":
                # Need to join with alliance table to get alliance names
                with sqlite3.connect('db/users.sqlite') as users_db:
                    # Attach the alliance database to get alliance names
                    cursor = users_db.cursor()
                    cursor.execute("ATTACH DATABASE 'db/alliance.sqlite' AS alliance_db")
                    
                    # Build query columns
                    query_columns = []
                    for db_col, _ in selected_columns:
                        if db_col == 'alliance_name':
                            query_columns.append('a.name AS alliance_name')
                        else:
                            query_columns.append(f'u.{db_col}')
                    
                    # Query with join
                    query = f"""
                        SELECT {', '.join(query_columns)}
                        FROM users u
                        JOIN alliance_db.alliance_list a ON u.alliance = a.alliance_id
                        ORDER BY a.name, u.furnace_lv DESC, u.nickname
                    """
                    cursor.execute(query)
                    members = cursor.fetchall()
                    cursor.execute("DETACH DATABASE alliance_db")
            else:
                # Single alliance export
                with sqlite3.connect('db/users.sqlite') as users_db:
                    cursor = users_db.cursor()
                    # Filter out alliance_name if it's in the columns (not applicable for single alliance)
                    filtered_columns = [col for col in selected_columns if col[0] != 'alliance_name']
                    db_columns = [col[0] for col in filtered_columns]
                    headers = [col[1] for col in filtered_columns]
                    
                    query = f"SELECT {', '.join(db_columns)} FROM users WHERE alliance = ? ORDER BY furnace_lv DESC, nickname"
                    cursor.execute(query, (alliance_id,))
                    members = cursor.fetchall()
            
            if not members:
                error_embed = discord.Embed(
                    title=f"{theme.deniedIcon} No Members Found",
                    description="No members found in this alliance to export.",
                    color=theme.emColor2
                )
                await interaction.edit_original_response(embed=error_embed)
                return
            
            # Create the export file in memory
            output = io.StringIO()
            delimiter = '\t' if export_format == 'tsv' else ','
            writer = csv.writer(output, delimiter=delimiter)
            
            # Write headers
            writer.writerow(headers)
            
            # Process and write member data
            for member in members:
                row = []
                # Use the appropriate columns list based on whether it's a single or all export
                columns_to_use = selected_columns if alliance_id == "all" else filtered_columns
                for i, (db_col, header) in enumerate(columns_to_use):
                    value = member[i]
                    
                    # Special formatting for FC Level
                    if db_col == 'furnace_lv' and value is not None:
                        value = self.level_mapping.get(value, str(value))
                    
                    # Handle None values
                    if value is None:
                        value = ''
                    
                    row.append(value)
                
                writer.writerow(row)
            
            # Get the CSV/TSV content
            output.seek(0)
            file_content = output.getvalue()
            
            # Create filename with timestamp
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"{alliance_name.replace(' ', '_')}_members_{timestamp}.{export_format}"
            
            # Create Discord file
            file = discord.File(io.BytesIO(file_content.encode('utf-8')), filename=filename)
            
            # Create summary embed
            summary_embed = discord.Embed(
                title=f"{theme.chartIcon} Export Ready",
                description=(
                    f"**Alliance:** {alliance_name}\n"
                    f"**Total Members:** {len(members)}\n"
                    f"**Format:** {export_format.upper()}\n"
                    f"**Columns Included:** {', '.join(headers)}\n\n"
                    "Attempting to send the file via DM..."
                ),
                color=theme.emColor3
            )
            
            # Try to DM the user
            try:
                dm_embed = discord.Embed(
                    title=f"{theme.chartIcon} Alliance Member Export",
                    description=(
                        f"**Alliance:** {alliance_name}\n"
                        f"**Export Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                        f"**Total Members:** {len(members)}\n"
                        f"**Format:** {export_format.upper()}\n"
                        f"**Columns:** {', '.join(headers)}\n"
                    ),
                    color=theme.emColor1
                )
                
                # Add statistics
                if 'furnace_lv' in db_columns:
                    fc_index = db_columns.index('furnace_lv')
                    fc_levels = [m[fc_index] for m in members if m[fc_index] is not None]
                    if fc_levels:
                        max_fc = max(fc_levels)
                        avg_fc = sum(fc_levels) / len(fc_levels)
                        dm_embed.add_field(
                            name=f"{theme.chartIcon} Statistics",
                            value=(
                                f"**Highest FC:** {self.level_mapping.get(max_fc, str(max_fc))}\n"
                                f"**Average FC:** {self.level_mapping.get(int(avg_fc), str(int(avg_fc)))}"
                            ),
                            inline=False
                        )
                
                # Send DM with file
                await interaction.user.send(embed=dm_embed, file=file)
                
                # Update summary embed with success
                summary_embed.description += f"\n\n{theme.verifiedIcon} **File successfully sent via DM!**"
                summary_embed.color = discord.Color.green()
                
            except discord.Forbidden:
                # DM failed, provide alternative
                summary_embed.description += (
                    f"\n\n{theme.deniedIcon} **Could not send DM** (DMs may be disabled)\n"
                    "The file will be posted here instead."
                )
                summary_embed.color = discord.Color.orange()
                
                # Since DM failed, edit the original message with the file
                await interaction.edit_original_response(embed=summary_embed)
                # Send file as a follow-up
                await interaction.followup.send(file=file, ephemeral=True)
                return
            
            await interaction.edit_original_response(embed=summary_embed)
            
        except Exception as e:
            logger.error(f"Error in process_member_export: {e}")
            print(f"Error in process_member_export: {e}")
            error_embed = discord.Embed(
                title=f"{theme.deniedIcon} Export Failed",
                description=f"An error occurred during the export process: {str(e)}",
                color=theme.emColor2
            )
            if interaction.response.is_done():
                await interaction.edit_original_response(embed=error_embed)
            else:
                await interaction.response.send_message(embed=error_embed, ephemeral=True)

class AddMemberModal(discord.ui.Modal):
    def __init__(self, alliance_id):
        super().__init__(title="Add Member")
        self.alliance_id = alliance_id
        self.add_item(discord.ui.TextInput(
            label="Enter IDs or paste CSV/TSV data",
            placeholder="12345,67890, or newline-separated IDs, or paste your CSV/TSV export",
            style=discord.TextStyle.paragraph
        ))

    async def on_submit(self, interaction: discord.Interaction):
        try:
            ids = self.children[0].value
            await interaction.client.get_cog("AllianceMemberOperations").add_user(
                interaction, 
                self.alliance_id, 
                ids
            )
        except Exception as e:
            logger.error(f"Modal submit error: {e}")
            print(f"ERROR: Modal submit error - {str(e)}")
            await interaction.response.send_message(
                "An error occurred. Please try again.",
                ephemeral=True
            )

class AllianceSelectView(discord.ui.View):
    def __init__(self, alliances_with_counts, cog=None, page=0, context="transfer", extra_options=None):
        super().__init__(timeout=menu_timeout())
        self.alliances = alliances_with_counts
        self.cog = cog
        self.page = page
        # Options like "All alliances" repeat on every page, so alliances get the remaining slots.
        self.extra_options = extra_options or []
        self.page_size = 25 - len(self.extra_options)
        self.max_page = (len(alliances_with_counts) - 1) // self.page_size if alliances_with_counts else 0
        self.current_select = None
        self.callback = None
        self.selected_alliance_id = None
        self.context = context  # "transfer", "furnace_history", or "nickname_history"
        self.update_select_menu()

    def update_select_menu(self):
        for item in self.children[:]:
            if isinstance(item, discord.ui.Select):
                self.remove_item(item)

        start_idx = self.page * self.page_size
        current_alliances = self.alliances[start_idx:start_idx + self.page_size]

        options = list(self.extra_options)
        for alliance_data in current_alliances:
            # Handle both 3-tuple and 4-tuple formats
            if len(alliance_data) == 4:
                alliance_id, name, count, is_assigned = alliance_data
                label = f"{name[:45]} {'✓ Assigned' if is_assigned else ''}"[:50]
                description = f"ID: {alliance_id} | Members: {count}{' | Already Assigned' if is_assigned else ''}"[:100]
            else:
                alliance_id, name, count = alliance_data
                label = f"{name[:50]}"
                description = f"ID: {alliance_id} | Members: {count}"

            options.append(
                discord.SelectOption(
                    label=label,
                    value=str(alliance_id),
                    description=description,
                    emoji=theme.verifiedIcon if len(alliance_data) == 4 and alliance_data[3] else theme.allianceIcon
                )
            )

        select = discord.ui.Select(
            placeholder=f"{theme.allianceIcon} Select an alliance... (Page {self.page + 1}/{self.max_page + 1})",
            options=options
        )
        
        async def select_callback(interaction: discord.Interaction):
            self.current_select = select
            if self.callback:
                await self.callback(interaction)
        
        select.callback = select_callback
        self.add_item(select)
        self.current_select = select

        if hasattr(self, 'prev_button'):
            self.prev_button.disabled = self.page == 0
        if hasattr(self, 'next_button'):
            self.next_button.disabled = self.page == self.max_page

    @discord.ui.button(label="", emoji=f"{theme.prevIcon}", style=discord.ButtonStyle.secondary)
    async def prev_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self.update_select_menu()
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="", emoji=f"{theme.nextIcon}", style=discord.ButtonStyle.secondary)
    async def next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.max_page, self.page + 1)
        self.update_select_menu()
        await interaction.response.edit_message(view=self)

    @discord.ui.button(label="Find by Player ID", emoji=theme.searchIcon, style=discord.ButtonStyle.secondary)
    async def fid_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            if self.current_select and self.current_select.values:
                self.selected_alliance_id = self.current_select.values[0]
            
            modal = IDSearchModal(
                selected_alliance_id=self.selected_alliance_id,
                alliances=self.alliances,
                callback=self.callback,
                context=self.context,
                cog=self.cog
            )
            await interaction.response.send_modal(modal)
        except Exception as e:
            logger.error(f"ID button error: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} An error has occurred. Please try again.",
                ephemeral=True
            )

class IDSearchModal(discord.ui.Modal):
    def __init__(self, selected_alliance_id=None, alliances=None, callback=None, context="transfer", cog=None):
        super().__init__(title="Search Members with ID")
        self.selected_alliance_id = selected_alliance_id
        self.alliances = alliances
        self.callback = callback
        self.context = context
        self.cog = cog

        self.add_item(discord.ui.TextInput(
            label="Member ID",
            placeholder="Example: 12345",
            min_length=1,
            max_length=20,
            required=True
        ))

    async def on_submit(self, interaction: discord.Interaction):
        try:
            fid = self.children[0].value.strip()
            
            # Validate ID input
            if not fid:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Please enter a valid ID.",
                    ephemeral=True
                )
                return
            
            # Check if we're in a history context
            if self.context in ["furnace_history", "nickname_history"]:
                # Get the AllianceHistory cog
                changes_cog = self.cog.bot.get_cog("AllianceHistory") if self.cog else interaction.client.get_cog("AllianceHistory")
                if changes_cog:
                    await interaction.response.defer()
                    if self.context == "furnace_history":
                        await changes_cog.show_furnace_history(interaction, int(fid))
                    else:
                        await changes_cog.show_nickname_history(interaction, int(fid))
                else:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} History feature is not available.",
                        ephemeral=True
                    )
                return

            # Get member information
            with sqlite3.connect('db/users.sqlite') as users_db:
                cursor = users_db.cursor()
                cursor.execute("""
                    SELECT fid, nickname, furnace_lv, alliance
                    FROM users
                    WHERE fid = ?
                """, (fid,))
                user_result = cursor.fetchone()

                if not user_result:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} No member with this ID was found.",
                        ephemeral=True
                    )
                    return

                fid, nickname, furnace_lv, current_alliance_id = user_result

                with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                    cursor = alliance_db.cursor()
                    cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (current_alliance_id,))
                    row = cursor.fetchone()
                    current_alliance_name = row[0] if row else "Unknown"

                has_permission = any(str(aid) == str(current_alliance_id) for aid, _, _ in self.alliances)
                if not has_permission:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} You don't have permission to manage the alliance this member belongs to.",
                        ephemeral=True
                    )
                    return

                # Handle remove context
                if self.context == "remove":
                    embed = discord.Embed(
                        title=f"{theme.verifiedIcon} Member Found - Delete Process",
                        description=(
                            f"**Member Information:**\n"
                            f"{theme.userIcon} **Name:** {nickname}\n"
                            f"{theme.fidIcon} **ID:** {fid}\n"
                            f"{theme.levelIcon} **Level:** {self.cog.level_mapping.get(furnace_lv, str(furnace_lv))}\n"
                            f"{theme.allianceIcon} **Current Alliance:** {current_alliance_name}\n\n"
                            f"{theme.warnIcon} **Are you sure you want to delete this member?**"
                        ),
                        color=theme.emColor2
                    )

                    view = discord.ui.View(timeout=confirm_timeout())
                    confirm_button = discord.ui.Button(
                        label=f"{theme.verifiedIcon} Confirm Delete",
                        style=discord.ButtonStyle.danger
                    )
                    cancel_button = discord.ui.Button(
                        label=f"{theme.deniedIcon} Cancel",
                        style=discord.ButtonStyle.secondary
                    )

                    async def confirm_callback(confirm_interaction: discord.Interaction):
                        try:
                            with sqlite3.connect('db/users.sqlite') as users_db:
                                cursor = users_db.cursor()
                                cursor.execute("DELETE FROM users WHERE fid = ?", (fid,))
                                users_db.commit()

                            success_embed = discord.Embed(
                                title=f"{theme.verifiedIcon} Member Deleted",
                                description=(
                                    f"{theme.userIcon} **Member:** {nickname}\n"
                                    f"{theme.fidIcon} **ID:** {fid}\n"
                                    f"{theme.allianceIcon} **Alliance:** {current_alliance_name}"
                                ),
                                color=theme.emColor3
                            )

                            await confirm_interaction.response.edit_message(
                                embed=success_embed,
                                view=None
                            )

                            logger.info(f"Member deleted via ID search: {nickname} (ID: {fid}) from {current_alliance_name}")

                        except Exception as e:
                            logger.error(f"Delete error: {e}")
                            print(f"Delete error: {e}")
                            error_embed = discord.Embed(
                                title=f"{theme.deniedIcon} Error",
                                description="An error occurred during the delete operation.",
                                color=theme.emColor2
                            )
                            await confirm_interaction.response.edit_message(
                                embed=error_embed,
                                view=None
                            )

                    async def cancel_callback(cancel_interaction: discord.Interaction):
                        cancel_embed = discord.Embed(
                            title=f"{theme.deniedIcon} Deletion Cancelled",
                            description="Member was not deleted.",
                            color=theme.emColor4
                        )
                        await cancel_interaction.response.edit_message(
                            embed=cancel_embed,
                            view=None
                        )

                    confirm_button.callback = confirm_callback
                    cancel_button.callback = cancel_callback
                    view.add_item(confirm_button)
                    view.add_item(cancel_button)

                    await interaction.response.send_message(
                        embed=embed,
                        view=view,
                        ephemeral=True
                    )
                    return

                # Handle giftcode context - invoke callback with alliance
                if self.context == "giftcode":
                    # Invoke callback with the alliance ID
                    if self.callback:
                        await self.callback(interaction, alliance_id=current_alliance_id)
                    return

                # Transfer logic
                embed = discord.Embed(
                    title=f"{theme.verifiedIcon} Member Found - Transfer Process",
                    description=(
                        f"**Member Information:**\n"
                        f"{theme.userIcon} **Name:** {nickname}\n"
                        f"{theme.fidIcon} **ID:** {fid}\n"
                        f"{theme.levelIcon} **Level:** {self.cog.level_mapping.get(furnace_lv, str(furnace_lv))}\n"
                        f"{theme.allianceIcon} **Current Alliance:** {current_alliance_name}\n\n"
                        "**Transfer Process**\n"
                        "Please select the alliance you want to transfer the member to:"
                    ),
                    color=theme.emColor1
                )

                target_options = [
                    discord.SelectOption(
                        label=f"{name[:50]}",
                        value=str(alliance_id),
                        description=f"ID: {alliance_id}",
                        emoji=theme.allianceIcon
                    ) for alliance_id, name, _ in self.alliances
                    if str(alliance_id) != str(current_alliance_id)
                ]
                if not target_options:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} There is no other alliance to transfer this member to.",
                        ephemeral=True
                    )
                    return

                select = discord.ui.Select(
                    placeholder=f"{theme.pinIcon} Choose the target alliance...",
                    options=target_options
                )

                view = discord.ui.View(timeout=menu_timeout())
                view.add_item(select)

                async def select_callback(select_interaction: discord.Interaction):
                    target_alliance_id = int(select.values[0])

                    try:
                        with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                            cursor = alliance_db.cursor()
                            cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (target_alliance_id,))
                            target_alliance_name = cursor.fetchone()[0]

                        lock_ok, locked_kid, allowed, _ = await asyncio.to_thread(
                            _split_by_state_lock, target_alliance_id, [fid])
                        if not lock_ok or not allowed:
                            await select_interaction.response.edit_message(
                                embed=discord.Embed(
                                    title=f"{theme.deniedIcon} Transfer Blocked",
                                    description=(STATE_CHECK_UNAVAILABLE if not lock_ok
                                                 else f"**{nickname}** wasn't moved. "
                                                      f"{state_lock_reason(locked_kid, None)}"),
                                    color=theme.emColor2
                                ),
                                view=None
                            )
                            return

                        with sqlite3.connect('db/users.sqlite') as users_db:
                            cursor = users_db.cursor()
                            cursor.execute(
                                "UPDATE users SET alliance = ? WHERE fid = ?",
                                (target_alliance_id, fid)
                            )
                            users_db.commit()


                        success_embed = discord.Embed(
                            title=f"{theme.verifiedIcon} Transfer Successful",
                            description=(
                                f"{theme.userIcon} **Member:** {nickname}\n"
                                f"{theme.fidIcon} **ID:** {fid}\n"
                                f"{theme.allianceOldIcon} **Source:** {current_alliance_name}\n"
                                f"{theme.allianceIcon} **Target:** {target_alliance_name}"
                            ),
                            color=theme.emColor3
                        )

                        await select_interaction.response.edit_message(
                            embed=success_embed,
                            view=None
                        )

                    except Exception as e:
                        logger.error(f"Transfer error: {e}")
                        print(f"Transfer error: {e}")
                        error_embed = discord.Embed(
                            title=f"{theme.deniedIcon} Error",
                            description="An error occurred during the transfer operation.",
                            color=theme.emColor2
                        )
                        await select_interaction.response.edit_message(
                            embed=error_embed,
                            view=None
                        )

                select.callback = select_callback
                await interaction.response.send_message(
                    embed=embed,
                    view=view,
                    ephemeral=True
                )

        except Exception as e:
            logger.error(f"Error in IDSearchModal on_submit: {e.__class__.__name__}: {e}")
            if not interaction.response.is_done():
                await interaction.response.send_message(
                    f"{theme.deniedIcon} An error has occurred. Please try again.",
                    ephemeral=True
                )

class AllianceSelectViewWithAll(discord.ui.View):
    def __init__(self, alliances_with_counts, cog):
        super().__init__(timeout=menu_timeout())
        self.alliances = alliances_with_counts
        self.cog = cog
        self.current_select = None
        self.callback = None
        
        # Calculate total members across all alliances
        total_members = sum(count for _, _, count in alliances_with_counts)
        
        # Create select menu with ALL option
        options = [
            discord.SelectOption(
                label="ALL ALLIANCES",
                value="all",
                description=f"Export all {total_members} members from {len(alliances_with_counts)} alliances",
                emoji=theme.stateIcon
            )
        ]
        
        # Add individual alliance options
        for alliance_id, name, count in alliances_with_counts[:24]:  # Discord limit is 25 options
            options.append(
                discord.SelectOption(
                    label=f"{name[:50]}",
                    value=str(alliance_id),
                    description=f"ID: {alliance_id} | Members: {count}",
                    emoji=theme.allianceIcon
                )
            )
        
        select = discord.ui.Select(
            placeholder=f"{theme.allianceIcon} Select an alliance or ALL...",
            options=options
        )
        
        async def select_callback(interaction: discord.Interaction):
            self.current_select = select
            if self.callback:
                await self.callback(interaction)
        
        select.callback = select_callback
        self.add_item(select)
        self.current_select = select

class ExportColumnSelectView(discord.ui.View):
    def __init__(self, alliance_id, alliance_name, cog, include_alliance=False,
                 prefiltered_members=None):
        super().__init__(timeout=menu_timeout())
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.cog = cog
        self.include_alliance = include_alliance
        self.prefiltered_members = prefiltered_members
        
        # Track selected columns (all selected by default)
        self.selected_columns = {
            'id': True,
            'name': True,
            'fc_level': True,
            'state': True,
            'power': True,
            'combat_power': True,
            'discord_id': True,
            'troops': True,
        }

        # Add alliance column if needed
        if include_alliance:
            self.selected_columns['alliance'] = True
            alliance_btn = discord.ui.Button(
                label=f"{theme.verifiedIcon} Alliance",
                style=discord.ButtonStyle.primary,
                custom_id="toggle_alliance",
                row=0
            )
            alliance_btn.callback = self.toggle_alliance_button
            self.add_item(alliance_btn)

        # Add other column buttons (row 0 = identity, row 1 = power, row 2 = actions)
        id_btn = discord.ui.Button(label=f"{theme.verifiedIcon} ID", style=discord.ButtonStyle.primary, custom_id="toggle_id", row=0)
        id_btn.callback = self.toggle_id_button
        self.add_item(id_btn)

        name_btn = discord.ui.Button(label=f"{theme.verifiedIcon} Name", style=discord.ButtonStyle.primary, custom_id="toggle_name", row=0)
        name_btn.callback = self.toggle_name_button
        self.add_item(name_btn)

        fc_btn = discord.ui.Button(label=f"{theme.verifiedIcon} FC Level", style=discord.ButtonStyle.primary, custom_id="toggle_fc", row=0)
        fc_btn.callback = self.toggle_fc_button
        self.add_item(fc_btn)

        state_btn = discord.ui.Button(label=f"{theme.verifiedIcon} State", style=discord.ButtonStyle.primary, custom_id="toggle_state", row=0)
        state_btn.callback = self.toggle_state_button
        self.add_item(state_btn)

        power_btn = discord.ui.Button(label=f"{theme.verifiedIcon} Power", style=discord.ButtonStyle.primary, custom_id="toggle_power", row=1)
        power_btn.callback = self.toggle_power_button
        self.add_item(power_btn)

        cp_btn = discord.ui.Button(label=f"{theme.verifiedIcon} Combat Power", style=discord.ButtonStyle.primary, custom_id="toggle_combat_power", row=1)
        cp_btn.callback = self.toggle_combat_power_button
        self.add_item(cp_btn)

        discord_btn = discord.ui.Button(
            label=f"{theme.verifiedIcon} Discord User ID",
            style=discord.ButtonStyle.primary,
            custom_id="toggle_discord",
            row=1,
        )
        discord_btn.callback = self.toggle_discord_button
        self.add_item(discord_btn)

        troops_btn = discord.ui.Button(label=f"{theme.verifiedIcon} Troop Tiers", style=discord.ButtonStyle.primary,
                                       custom_id="toggle_troops", row=1)
        troops_btn.callback = self.toggle_troops_button
        self.add_item(troops_btn)

        next_btn = discord.ui.Button(label="Next", emoji=theme.forwardIcon, style=discord.ButtonStyle.success, custom_id="next_step", row=2)
        next_btn.callback = self.next_button
        self.add_item(next_btn)

        cancel_btn = discord.ui.Button(label="Cancel", style=discord.ButtonStyle.danger, custom_id="cancel", row=2)
        cancel_btn.callback = self.cancel_button
        self.add_item(cancel_btn)

        self.update_buttons()
    
    def update_buttons(self):
        # Update button styles based on selection state
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                if item.custom_id == 'toggle_alliance' and self.include_alliance:
                    item.style = discord.ButtonStyle.primary if self.selected_columns.get('alliance', False) else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} Alliance" if self.selected_columns.get('alliance', False) else f"{theme.deniedIcon} Alliance"
                elif item.custom_id == 'toggle_id':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['id'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} ID" if self.selected_columns['id'] else f"{theme.deniedIcon} ID"
                elif item.custom_id == 'toggle_name':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['name'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} Name" if self.selected_columns['name'] else f"{theme.deniedIcon} Name"
                elif item.custom_id == 'toggle_fc':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['fc_level'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} FC Level" if self.selected_columns['fc_level'] else f"{theme.deniedIcon} FC Level"
                elif item.custom_id == 'toggle_state':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['state'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} State" if self.selected_columns['state'] else f"{theme.deniedIcon} State"
                elif item.custom_id == 'toggle_power':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['power'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} Power" if self.selected_columns['power'] else f"{theme.deniedIcon} Power"
                elif item.custom_id == 'toggle_combat_power':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['combat_power'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} Combat Power" if self.selected_columns['combat_power'] else f"{theme.deniedIcon} Combat Power"
                elif item.custom_id == 'toggle_discord':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['discord_id'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon} Discord User ID" if self.selected_columns['discord_id'] else f"{theme.deniedIcon} Discord User ID"
                elif item.custom_id == 'toggle_troops':
                    item.style = discord.ButtonStyle.primary if self.selected_columns['troops'] else discord.ButtonStyle.secondary
                    item.label = f"{theme.verifiedIcon if self.selected_columns['troops'] else theme.deniedIcon} Troop Tiers"

    async def toggle_alliance_button(self, interaction: discord.Interaction):
        if self.include_alliance:
            self.selected_columns['alliance'] = not self.selected_columns.get('alliance', True)
            self.update_buttons()
            
            if not any(self.selected_columns.values()):
                self.selected_columns['alliance'] = True
                self.update_buttons()
                await interaction.response.edit_message(
                    content=f"{theme.warnIcon} At least one column must be selected!",
                    view=self
                )
            else:
                await interaction.response.edit_message(view=self)
    
    async def toggle_id_button(self, interaction: discord.Interaction):
        self.selected_columns['id'] = not self.selected_columns['id']
        self.update_buttons()
        
        if not any(self.selected_columns.values()):
            self.selected_columns['id'] = True
            self.update_buttons()
            await interaction.response.edit_message(
                content=f"{theme.warnIcon} At least one column must be selected!",
                view=self
            )
        else:
            await interaction.response.edit_message(view=self)
    
    async def toggle_name_button(self, interaction: discord.Interaction):
        self.selected_columns['name'] = not self.selected_columns['name']
        self.update_buttons()
        
        if not any(self.selected_columns.values()):
            self.selected_columns['name'] = True
            self.update_buttons()
            await interaction.response.edit_message(
                content=f"{theme.warnIcon} At least one column must be selected!",
                view=self
            )
        else:
            await interaction.response.edit_message(view=self)
    
    async def toggle_fc_button(self, interaction: discord.Interaction):
        self.selected_columns['fc_level'] = not self.selected_columns['fc_level']
        self.update_buttons()
        
        if not any(self.selected_columns.values()):
            self.selected_columns['fc_level'] = True
            self.update_buttons()
            await interaction.response.edit_message(
                content=f"{theme.warnIcon} At least one column must be selected!",
                view=self
            )
        else:
            await interaction.response.edit_message(view=self)
    
    async def toggle_state_button(self, interaction: discord.Interaction):
        self.selected_columns['state'] = not self.selected_columns['state']
        self.update_buttons()

        if not any(self.selected_columns.values()):
            self.selected_columns['state'] = True
            self.update_buttons()
            await interaction.response.edit_message(
                content=f"{theme.warnIcon} At least one column must be selected!",
                view=self
            )
        else:
            await interaction.response.edit_message(view=self)

    async def _toggle(self, interaction: discord.Interaction, key: str):
        self.selected_columns[key] = not self.selected_columns[key]
        self.update_buttons()
        if not any(self.selected_columns.values()):
            self.selected_columns[key] = True
            self.update_buttons()
            await interaction.response.edit_message(
                content=f"{theme.warnIcon} At least one column must be selected!",
                view=self
            )
        else:
            await interaction.response.edit_message(view=self)

    async def toggle_power_button(self, interaction: discord.Interaction):
        await self._toggle(interaction, 'power')

    async def toggle_combat_power_button(self, interaction: discord.Interaction):
        await self._toggle(interaction, 'combat_power')

    async def toggle_discord_button(self, interaction: discord.Interaction):
        await self._toggle(interaction, 'discord_id')

    async def toggle_troops_button(self, interaction: discord.Interaction):
        await self._toggle(interaction, 'troops')

    async def next_button(self, interaction: discord.Interaction):
        # Build selected columns list
        columns = []
        if self.include_alliance and self.selected_columns.get('alliance', False):
            columns.append(('alliance_name', 'Alliance'))
        if self.selected_columns['id']:
            columns.append(('fid', 'ID'))
        if self.selected_columns['name']:
            columns.append(('nickname', 'Name'))
        if self.selected_columns['fc_level']:
            columns.append(('furnace_lv', 'FC Level'))
        if self.selected_columns['state']:
            columns.append(('kid', 'State'))
        if self.selected_columns.get('power'):
            columns.append(('power', 'Power'))
            columns.append(('power_updated_at', 'Power Updated'))
        if self.selected_columns.get('combat_power'):
            columns.append(('combat_power', 'Combat Power'))
            columns.append(('combat_power_updated_at', 'Combat Power Updated'))
        if self.selected_columns.get('discord_id'):
            columns.append(('discord_id', 'Discord User ID'))
        if self.selected_columns.get('troops'):
            columns += [(column, f"{troop.title()} Tier") for troop, column in zip(TROOPS, TROOP_COLUMNS)]
        
        # Show format selection
        format_embed = discord.Embed(
            title=f"{theme.exportIcon} Select Export Format",
            description=(
                f"**Alliance:** {self.alliance_name}\n"
                f"**Selected Columns:** {', '.join([col[1] for col in columns])}\n\n"
                "Please select the export format:"
            ),
            color=theme.emColor1
        )
        
        format_view = ExportFormatSelectView(
            self.alliance_id, self.alliance_name, columns, self.cog,
            prefiltered_members=self.prefiltered_members,
        )
        await interaction.response.edit_message(embed=format_embed, view=format_view, content=None)
    
    async def cancel_button(self, interaction: discord.Interaction):
        await interaction.response.edit_message(
            content=f"{theme.deniedIcon} Export cancelled.",
            embed=None,
            view=None
        )

class ExportFormatSelectView(discord.ui.View):
    def __init__(self, alliance_id, alliance_name, selected_columns, cog,
                 prefiltered_members=None):
        super().__init__(timeout=menu_timeout())
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.selected_columns = selected_columns
        self.cog = cog
        self.prefiltered_members = prefiltered_members

    @discord.ui.button(label="CSV (Comma-separated)", emoji=theme.averageIcon, style=discord.ButtonStyle.primary, custom_id="csv")
    async def csv_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.process_member_export(
            interaction,
            self.alliance_id,
            self.alliance_name,
            self.selected_columns,
            'csv',
            prefiltered_members=self.prefiltered_members,
        )

    @discord.ui.button(label="TSV (Tab-separated)", emoji=theme.listIcon, style=discord.ButtonStyle.primary, custom_id="tsv")
    async def tsv_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await self.cog.process_member_export(
            interaction,
            self.alliance_id,
            self.alliance_name,
            self.selected_columns,
            'tsv',
            prefiltered_members=self.prefiltered_members,
        )
    
    @discord.ui.button(label="Back", style=discord.ButtonStyle.secondary, custom_id="back")
    async def back_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        column_embed = discord.Embed(
            title=f"{theme.chartIcon} Select Export Columns",
            description=(
                f"**Alliance:** {self.alliance_name}\n\n"
                "Click the buttons to toggle columns on/off.\n"
                "All columns are selected by default.\n\n"
                "**Available Columns:**\n"
                "• **ID** - Member ID\n"
                "• **Name** - Member's nickname\n"
                "• **FC Level** - Furnace level\n"
                "• **State** - State ID\n"
                "• **Discord User ID** - Linked Discord user"
            ),
            color=theme.emColor1
        )
        
        # Check if it's an all-alliance export by checking the alliance_id
        include_alliance = self.alliance_id == "all"
        if include_alliance:
            column_embed.description = (
                f"**Export Type:** ALL ALLIANCES\n\n"
                "Click the buttons to toggle columns on/off.\n"
                "All columns are selected by default.\n\n"
                "**Available Columns:**\n"
                "• **Alliance** - Alliance name\n"
                "• **ID** - Member ID\n"
                "• **Name** - Member's nickname\n"
                "• **FC Level** - Furnace level\n"
                "• **State** - State ID\n"
                "• **Discord User ID** - Linked Discord user"
            )
        
        column_view = ExportColumnSelectView(
            self.alliance_id, self.alliance_name, self.cog, include_alliance,
            prefiltered_members=self.prefiltered_members,
        )
        await interaction.response.edit_message(embed=column_embed, view=column_view)
    
    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.danger, custom_id="cancel")
    async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.edit_message(
            content=f"{theme.deniedIcon} Export cancelled.",
            embed=None,
            view=None
        )

def _parse_member_ids(text: str) -> list:
    """Extract IDs from raw user input. Supports CSV/TSV (with optional 'id'/'fid'
    header), plus comma- or newline-separated lists. Returns numeric strings."""
    if not text:
        return []

    ids = []
    lines = [line.strip() for line in text.split('\n') if line.strip()]
    if not lines:
        return ids

    if any(d in lines[0] for d in [',', '\t']):
        delimiter = '\t' if '\t' in lines[0] else ','
        try:
            reader = csv.reader(io.StringIO(text), delimiter=delimiter)
            rows = list(reader)
            if rows:
                headers = [h.strip().lower() for h in rows[0]]
                id_col = next((i for i, h in enumerate(headers) if h in ('id', 'fid')), None)
                if id_col is not None:
                    for row in rows[1:]:
                        if len(row) > id_col:
                            fid = ''.join(c for c in row[id_col] if c.isdigit())
                            if fid:
                                ids.append(fid)
                    return ids
                if rows[0] and rows[0][0].strip().isdigit():
                    for row in rows:
                        if row and row[0].strip():
                            fid = ''.join(c for c in row[0] if c.isdigit())
                            if fid:
                                ids.append(fid)
                    return ids
        except Exception:
            pass

    if '\n' in text:
        for line in text.split('\n'):
            fid = line.strip()
            if fid:
                ids.append(fid)
    else:
        for fid in text.split(','):
            fid = fid.strip()
            if fid:
                ids.append(fid)
    return ids


class IDMultiSelectModal(discord.ui.Modal):
    """Bulk-add IDs into an existing MemberSelectView's pending selection.

    Accepts the same input formats as Add Members (newline / comma / CSV / TSV).
    IDs not present in the parent view's member list are reported back as ignored.
    """

    def __init__(self, parent_view: "MemberSelectView"):
        super().__init__(title="Select Members by ID")
        self.parent_view = parent_view
        self.add_item(discord.ui.TextInput(
            label="Enter IDs (one per line, comma, or CSV/TSV)",
            placeholder="12345\n67890\n... or paste an exported member list",
            style=discord.TextStyle.paragraph,
            required=True,
        ))

    async def on_submit(self, interaction: discord.Interaction):
        try:
            requested = _parse_member_ids(self.children[0].value or "")

            available = {fid for fid, _, _ in self.parent_view.members}
            added = []
            already = []
            unknown = []
            for fid_str in requested:
                try:
                    fid = int(fid_str)
                except ValueError:
                    unknown.append(fid_str)
                    continue
                if fid not in available:
                    unknown.append(fid_str)
                elif fid in self.parent_view.pending_selections:
                    already.append(fid)
                else:
                    self.parent_view.pending_selections.add(fid)
                    added.append(fid)

            self.parent_view.update_select_menu()
            self.parent_view.update_action_buttons()
            await interaction.response.edit_message(
                embed=self.parent_view._build_main_embed(),
                view=self.parent_view,
            )

            if unknown or already:
                lines = [f"{theme.verifiedIcon} Added **{len(added)}** ID(s) to selection."]
                if already:
                    lines.append(f"{theme.warnIcon} **{len(already)}** were already selected.")
                if unknown:
                    sample = ", ".join(unknown[:10])
                    extra = f" (+{len(unknown) - 10} more)" if len(unknown) > 10 else ""
                    lines.append(
                        f"{theme.deniedIcon} **{len(unknown)}** not in this alliance: "
                        f"{sample}{extra}"
                    )
                await interaction.followup.send("\n".join(lines), ephemeral=True)

        except Exception as e:
            logger.error(f"IDMultiSelectModal error: {e}")
            print(f"IDMultiSelectModal error: {e}")
            try:
                if not interaction.response.is_done():
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} An error occurred while processing IDs.",
                        ephemeral=True,
                    )
                else:
                    await interaction.followup.send(
                        f"{theme.deniedIcon} An error occurred while processing IDs.",
                        ephemeral=True,
                    )
            except Exception:
                pass


class MemberSelectView(discord.ui.View):
    def __init__(self, members, source_alliance_name, cog, page=0, is_remove_operation=False, alliance_id=None, alliances=None):
        super().__init__(timeout=menu_timeout())
        self.members = members
        self.source_alliance_name = source_alliance_name
        self.cog = cog
        self.page = page
        self.max_page = (len(members) - 1) // 25
        self.current_select = None
        self.callback = None
        self.selected_alliance_id = alliance_id
        self.alliances = alliances
        self.is_remove_operation = is_remove_operation
        self.context = "remove" if is_remove_operation else "transfer"
        self.pending_selections = set()  # Track selected FIDs across pages

        # Remove "Delete All" button if not in remove operation mode
        if not is_remove_operation:
            self.remove_item(self._delete_all_button)

        self.update_select_menu()
        self.update_action_buttons()

    def update_select_menu(self):
        for item in self.children[:]:
            if isinstance(item, discord.ui.Select):
                self.remove_item(item)

        start_idx = self.page * 25
        end_idx = min(start_idx + 25, len(self.members))
        current_members = self.members[start_idx:end_idx]

        options = []

        # Build member options
        for fid, nickname, furnace_lv in current_members:
            # Mark as default if already selected
            is_selected = int(fid) in self.pending_selections
            options.append(discord.SelectOption(
                label=f"{nickname[:50]}",
                value=str(fid),
                description=f"ID: {fid} | FC: {self.cog.level_mapping.get(furnace_lv, str(furnace_lv))}",
                emoji=theme.verifiedIcon if is_selected else theme.userIcon,
                default=is_selected
            ))

        # Determine placeholder based on context (remove vs transfer)
        if self.is_remove_operation:
            placeholder_text = f"{theme.membersIcon} Select members to remove (Page {self.page + 1}/{self.max_page + 1})"
        else:
            placeholder_text = f"{theme.membersIcon} Select members to transfer (Page {self.page + 1}/{self.max_page + 1})"

        # Multi-select dropdown
        max_vals = min(len(options), 25)
        select = discord.ui.Select(
            placeholder=placeholder_text,
            options=options,
            max_values=max_vals,
            min_values=0
        )

        async def select_callback(interaction: discord.Interaction):
            try:
                self.current_select = select

                # Get FIDs on current page
                current_page_fids = {int(fid) for fid, _, _ in current_members}

                # Remove old selections from this page
                self.pending_selections -= current_page_fids

                # Add new selections
                for val in select.values:
                    self.pending_selections.add(int(val))

                # Update UI
                self.update_select_menu()
                self.update_action_buttons()
                await self.update_main_embed(interaction)

            except Exception as e:
                logger.error(f"Select callback error: {e}")
                error_embed = discord.Embed(
                    title=f"{theme.deniedIcon} Error",
                    description="An error occurred while selecting members. Please try again.",
                    color=theme.emColor2
                )
                try:
                    await interaction.response.edit_message(embed=error_embed, view=self)
                except Exception:
                    await interaction.followup.send(embed=error_embed, ephemeral=True)

        select.callback = select_callback
        self.add_item(select)
        self.current_select = select

        # Update navigation button states
        if hasattr(self, '_prev_button'):
            self._prev_button.disabled = self.page == 0
        if hasattr(self, '_next_button'):
            self._next_button.disabled = self.page == self.max_page

    def _build_main_embed(self) -> discord.Embed:
        """Build the member-selection embed reflecting current selection state."""
        max_fl = max(member[2] for member in self.members)
        avg_fl = sum(member[2] for member in self.members) / len(self.members)

        selection_text = ""
        if self.pending_selections:
            selection_text = f"\n\n{selection_summary(self.members, self.pending_selections)}"

        return discord.Embed(
            title=f"{theme.membersIcon} {self.source_alliance_name} - Member Selection",
            description=(
                "```ml\n"
                "Alliance Statistics\n"
                "══════════════════════════\n"
                f"{theme.chartIcon} Total Members    : {len(self.members)}\n"
                f"{theme.levelIcon} Highest Level    : {self.cog.level_mapping.get(max_fl, str(max_fl))}\n"
                f"{theme.chartIcon} Average Level    : {self.cog.level_mapping.get(int(avg_fl), str(int(avg_fl)))}\n"
                "══════════════════════════\n"
                "```"
                f"{selection_text}\n"
                f"Select members using the dropdown below:"
            ),
            color=theme.emColor2 if self.is_remove_operation else discord.Color.blue()
        )

    async def update_main_embed(self, interaction: discord.Interaction):
        """Update the main embed (used by dropdown / pagination callbacks)."""
        embed = self._build_main_embed()
        if not interaction.response.is_done():
            await interaction.response.defer()
        await interaction.edit_original_response(embed=embed, view=self)

    def update_action_buttons(self):
        """Update the state of action buttons based on selections"""
        has_selections = len(self.pending_selections) > 0

        if hasattr(self, '_process_button'):
            self._process_button.disabled = not has_selections
        if hasattr(self, '_clear_button'):
            self._clear_button.disabled = not has_selections

    @discord.ui.button(label="", emoji=f"{theme.prevIcon}", style=discord.ButtonStyle.secondary, row=1)
    async def _prev_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self.update_select_menu()
        await self.update_main_embed(interaction)

    @discord.ui.button(label="", emoji=f"{theme.nextIcon}", style=discord.ButtonStyle.secondary, row=1)
    async def _next_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(self.max_page, self.page + 1)
        self.update_select_menu()
        await self.update_main_embed(interaction)

    @discord.ui.button(label="Select IDs", emoji=theme.searchIcon, style=discord.ButtonStyle.secondary, row=1)
    async def fid_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        try:
            await interaction.response.send_modal(IDMultiSelectModal(self))
        except Exception as e:
            logger.error(f"ID button error: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} An error has occurred. Please try again.",
                ephemeral=True
            )

    @discord.ui.button(label="Process Selected", emoji=theme.verifiedIcon, style=discord.ButtonStyle.success, row=2, disabled=True)
    async def _process_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        """Process selected members (delete or transfer)"""
        if not self.pending_selections:
            await interaction.response.send_message("No members selected", ephemeral=True)
            return

        if self.callback:
            await self.callback(interaction, list(self.pending_selections))

    @discord.ui.button(label="Clear Selection", emoji=theme.trashIcon, style=discord.ButtonStyle.secondary, row=2, disabled=True)
    async def _clear_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        """Clear all selected members"""
        self.pending_selections.clear()
        self.update_select_menu()
        self.update_action_buttons()
        await self.update_main_embed(interaction)

    @discord.ui.button(label="Delete All", emoji=theme.warnIcon, style=discord.ButtonStyle.danger, row=2)
    async def _delete_all_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        """Delete all members in the alliance (only shown for remove operations)"""
        if not self.is_remove_operation:
            return

        await interaction.response.send_message(
            f"{theme.warnIcon} This will delete ALL {len(self.members)} members from **{self.source_alliance_name}**. Are you sure?",
            view=DeleteAllConfirmView(self),
            ephemeral=True
        )

class DeleteAllConfirmView(discord.ui.View):
    def __init__(self, parent_view):
        super().__init__(timeout=confirm_timeout())
        self.parent_view = parent_view

    @discord.ui.button(label=f"{theme.verifiedIcon} Confirm Delete All", style=discord.ButtonStyle.danger)
    async def confirm_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Call the parent's delete all callback
        if self.parent_view.callback:
            all_fids = [fid for fid, _, _ in self.parent_view.members]
            await self.parent_view.callback(interaction, all_fids, delete_all=True)

    @discord.ui.button(label=f"{theme.deniedIcon} Cancel", style=discord.ButtonStyle.secondary)
    async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        cancel_embed = discord.Embed(
            title=f"{theme.deniedIcon} Cancelled",
            description="Delete all operation cancelled.",
            color=theme.emColor4
        )
        await interaction.response.edit_message(embed=cancel_embed, view=None)

class AlliancePowerRankingsView(discord.ui.View):
    """Paginated power-rankings view for one alliance. Sorted desc by power, with last-updated <t:R> stamps."""

    PAGE_SIZE = 20

    def __init__(self, members, alliance_id: int, alliance_name: str,
                 cog, user_id: int):
        super().__init__(timeout=menu_timeout())
        self.members = sorted(
            members,
            key=lambda m: (m[2] if m[2] is not None else -1),
            reverse=True,
        )
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.cog = cog
        self.user_id = user_id
        self.current_page = 0
        self.message = None
        self._build_components()

    def _total_pages(self) -> int:
        if not self.members:
            return 1
        return (len(self.members) + self.PAGE_SIZE - 1) // self.PAGE_SIZE

    def _build_components(self):
        self.clear_items()
        total = self._total_pages()

        prev_btn = discord.ui.Button(
            label="Prev", emoji=theme.prevIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page == 0, row=0,
        )
        prev_btn.callback = self._prev
        self.add_item(prev_btn)

        page_btn = discord.ui.Button(
            label=f"{self.current_page + 1} / {total}",
            style=discord.ButtonStyle.secondary,
            disabled=True, row=0,
        )
        self.add_item(page_btn)

        next_btn = discord.ui.Button(
            label="Next", emoji=theme.nextIcon,
            style=discord.ButtonStyle.secondary,
            disabled=self.current_page >= total - 1, row=0,
        )
        next_btn.callback = self._next
        self.add_item(next_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=1,
        )
        back_btn.callback = self._back
        self.add_item(back_btn)

    @staticmethod
    def _format_power(power) -> str:
        if power is None:
            return "—"
        try:
            return f"{int(power):,}"
        except (TypeError, ValueError):
            return "—"

    @staticmethod
    def _relative(ts_iso) -> str:
        if not ts_iso:
            return ""
        try:
            from datetime import datetime
            dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00"))
            return f" · <t:{int(dt.timestamp())}:R>"
        except (TypeError, ValueError):
            return ""

    def build_embed(self) -> discord.Embed:
        start = self.current_page * self.PAGE_SIZE
        end = start + self.PAGE_SIZE
        page = self.members[start:end]

        fids = [m[0] for m in self.members]
        pdeltas = alliance_power_changes.latest_deltas(fids, "power")

        lines = [
            f"**Name** (`ID`) — **Power** — `CP` **Combat Power** · "
            f"times shown are last-updated.",
            f"{theme.upperDivider}",
        ]
        if not page:
            lines.append(f"{theme.warnIcon} No members in this alliance yet.")
        else:
            for idx, (fid, nickname, power, power_at, cp, cp_at) in enumerate(page, start=start + 1):
                name = _isolate_rtl(nickname or '?')
                head = f"`{idx:>3}` **{name}** (`{fid}`)"
                if power is None:
                    lines.append(_ltr_line(f"{head} — *no power data yet*"))
                else:
                    badge = f"  {alliance_power_changes.format_delta(pdeltas[fid]['pct'])}" if fid in pdeltas else ""
                    lines.append(_ltr_line(
                        f"{head} — {self._format_power(power)}{self._relative(power_at)}{badge}"))
                    if cp is not None:
                        lines.append(_ltr_line(
                            f"      `CP` {self._format_power(cp)}{self._relative(cp_at)}"))
        lines.append(f"{theme.lowerDivider}")
        return discord.Embed(
            title=f"{theme.allianceIcon} {self.alliance_name} — Power Rankings",
            description="\n".join(lines),
            color=theme.emColor1,
        )

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.user_id:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only the user who opened this menu can use it.",
                ephemeral=True,
            )
            return False
        return True

    async def _prev(self, interaction: discord.Interaction):
        if self.current_page > 0:
            self.current_page -= 1
        self._build_components()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _next(self, interaction: discord.Interaction):
        if self.current_page < self._total_pages() - 1:
            self.current_page += 1
        self._build_components()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _back(self, interaction: discord.Interaction):
        main_menu = self.cog.bot.get_cog("MainMenu")
        if main_menu and hasattr(main_menu, "show_alliance_hub"):
            await main_menu.show_alliance_hub(interaction, self.alliance_id)
        else:
            await interaction.response.send_message(
                f"{theme.deniedIcon} The alliance menu is unavailable right now.",
                ephemeral=True,
            )


async def setup(bot):
    await bot.add_cog(AllianceMemberOperations(bot))