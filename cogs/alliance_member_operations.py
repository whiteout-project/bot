"""
Alliance member operations. Handles member imports, removals, and transfers.
"""
import discord
from discord.ext import commands
import sqlite3
import asyncio
import logging
from typing import Optional
from datetime import datetime, timezone
import os
import csv
import io
import re
from contextlib import closing
from . import discord_link, ui_v2
from .permission_handler import PermissionManager
from .pimp_my_bot import theme, count_text
from .process_queue import MEMBER_ADD, PreemptedException
from .bot_level_mapping import parse_furnace_level
from .alliance import resolve_alliance_kid, state_lock_reason, STATE_CHECK_UNAVAILABLE
from .alliance_api_sync import api_available_async, look_up_new_member, store_new_member
from .alliance_member_edit import apply_edit_lines, edit_result, enqueue_catchups, parse_edit_line, parse_power

logger = logging.getLogger('alliance')


def alliance_name_of(alliance_id) -> str | None:
    with closing(sqlite3.connect('db/alliance.sqlite', timeout=30.0)) as db:
        row = db.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()
    return row[0] if row else None


_ID_HEADERS = {"id", "fid", "player id", "player_id"}
_NAME_HEADERS = {"name", "nickname", "player name", "player_name"}
_LEVEL_HEADERS = {"fc_level", "fc level", "furnace", "furnace_lv", "furnace level", "level"}
_STATE_HEADERS = {"state", "kid", "kingdom", "home state"}
_POWER_HEADERS = {"power"}
_NO_PROFILE = ("", "", "", "", "")
_COMBAT_POWER_HEADERS = {"combat power", "combat_power", "cp"}
_DISCORD_HEADERS = {"discord user id", "discord id", "discord_id"}
# How many digits a Discord user ID has.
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


def state_skip_line(target_name, locked_kid, skipped) -> str:
    return (f"{theme.warnIcon} Skipped {count_text(len(skipped), 'member')} from another state, because "
            f"**{target_name}** only accepts State {locked_kid}: {_join_names(skipped, 500)}")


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

    async def edit(self, layout):
        if self.message is None:
            return
        try:
            await self.message.edit(view=layout)
            self._fails = 0
        except Exception as e:
            self._fails += 1
            if self._fails >= self.MAX_FAILS:
                logger.warning(
                    f"member_add: dropping progress message after {self._fails} failed edits "
                    f"(likely expired interaction: {e}); switching to headless"
                )
                self.message = None


class MemberAddReport:
    """Who was added, who failed and who was already there, as the progress and the result message."""

    def __init__(self, alliance_name: str, total: int):
        self.alliance_name = alliance_name
        self.total = total
        self.added = []     # (fid, name)
        self.failed = []    # fid
        self.existing = []  # (fid, name)

    @property
    def done(self) -> int:
        return len(self.added) + len(self.failed) + len(self.existing)

    def _results(self) -> list[str]:
        return [f"{icon} **{label}: {len(names)}**" + (f"\n{_join_names(names)}" if names else "")
                for icon, label, names in (
                    (theme.verifiedIcon, "Added", [name for _, name in self.added]),
                    (theme.deniedIcon, "Failed", self.failed),
                    (theme.warnIcon, "Already in an alliance", [name for _, name in self.existing]))]

    def progress(self, *notes: str) -> ui_v2.MenuLayout:
        return ui_v2.post(f"{theme.hourglassIcon} Adding Members to {self.alliance_name}",
                          "\n".join([f"{self.done} of {self.total} done", *notes]), *self._results())

    def result(self, *notes: str) -> ui_v2.MenuLayout:
        return ui_v2.post(f"{theme.verifiedIcon} Members Added to {self.alliance_name}", *notes, *self._results(),
                          color=theme.emColor3 if self.added or not self.failed else theme.emColor2)

    def log(self, admin_name: str, admin_id) -> ui_v2.MenuLayout:
        """The Activity Log post, with the IDs."""
        return ui_v2.post(
            f"{theme.addIcon} Members Added",
            f"{theme.allianceIcon} {self.alliance_name}\n{theme.userIcon} By {admin_name} (`{admin_id}`)",
            *(f"{icon} **{label}: {len(ids)}**\n{_join_names(ids)}" for icon, label, ids in (
                (theme.verifiedIcon, "Added", [f"{name} ({fid})" for fid, name in self.added]),
                (theme.deniedIcon, "Failed", self.failed),
                (theme.warnIcon, "Already in an alliance", [f"{name} ({fid})" for fid, name in self.existing]))
              if ids),
            color=theme.emColor3)


async def _post_alliance_log(bot, alliance_id, layout) -> None:
    """Posts to the alliance's Activity Log channel, if it has one."""
    try:
        with closing(sqlite3.connect('db/settings.sqlite', timeout=30.0)) as conn:
            row = conn.execute("SELECT channel_id FROM alliance_logs WHERE alliance_id = ?", (alliance_id,)).fetchone()
        channel = bot.get_channel(int(row[0])) if row and row[0] else None
        if channel:
            await ui_v2.send(channel, layout)
    except Exception as e:
        logger.error(f"Alliance log post failed: {e}")


async def post_member_action(bot, alliance_id, title, alliance_name, user, members, extra="",
                             actor_label="Administrator") -> None:
    """Notes a removal or transfer in the Activity Log."""
    about = [f"{theme.allianceIcon} {alliance_name}", *([extra] if extra else []),
             f"{theme.userIcon} {actor_label}: {user.name} (`{user.id}`)"]
    await _post_alliance_log(bot, alliance_id, ui_v2.post(
        title, "\n".join(about),
        ui_v2.listing([f"- {m['nickname'] or '(no name)'} (`{m['fid']}`)" for m in members]), color=theme.emColor2))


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
    for alliance_id, name, extra in (
        (source_id, source_name, f"{theme.forwardIcon} Moved to {target_name}"),
        (target_id, target_name, f"{theme.importIcon} Came from {source_name}"),
    ):
        await post_member_action(bot, alliance_id, f"{theme.transferIcon} Members Transferred", name, user, moved,
                                 extra, actor_label)
    return lock_ok, locked_kid, moved, skipped


def _known_fids() -> set[str]:
    with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as db:
        return {str(fid) for (fid,) in db.execute("SELECT fid FROM users")}


async def import_member_file(cog, interaction: discord.Interaction, alliance_id, text: str) -> tuple[str, bool]:
    """Updates the known members of a CSV and queues the new ones to be added, already named.
    Returns the result text and whether it needs a page of its own."""
    fids = _extract_ids_from_csv(text)
    if not fids:
        return f"{theme.deniedIcon} That file has no player IDs.", False
    known = await asyncio.to_thread(_known_fids)
    updated, skipped, errors, state_fids, pending, blocked = await asyncio.to_thread(
        _apply_member_csv, text, alliance_id, interaction.guild_id, known)
    caught = enqueue_catchups(cog.bot, state_fids)
    logger.info(f"Member import on alliance {alliance_id}: "
                f"{updated} updated, {skipped} unchanged, {len(errors)} rejected")
    new_fids = [fid for fid in fids if fid not in known and fid not in blocked]
    if new_fids:
        await cog.add_user(interaction, alliance_id, "\n".join(new_fids), profiles=_extract_profiles_from_csv(text),
                           discord_ids=pending, discord_server_id=interaction.guild_id)
    result, long = edit_result(updated, skipped, errors, caught=caught)
    if new_fids:
        result += f"\n{theme.addIcon} New members being added: {len(new_fids)}"
    return result, long


class AllianceMemberOperations(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.conn_alliance = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.c_alliance = self.conn_alliance.cursor()

        self.conn_users = sqlite3.connect('db/users.sqlite', timeout=30.0, check_same_thread=False)
        self.c_users = self.conn_users.cursor()
        


        # Log directory for audit logs (member additions)
        self.log_directory = 'log'
        if not os.path.exists(self.log_directory):
            os.makedirs(self.log_directory)
        self.log_file = os.path.join(self.log_directory, 'alliance_memberlog.txt')

    async def _show(self, interaction: discord.Interaction, alliance_id: int, build):
        """Opens the screen that `build(alliance name)` makes."""
        name = alliance_name_of(alliance_id)
        if name is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Alliance not found.")
            return
        await build(name).display(interaction)

    async def show_power_rankings_for(self, interaction: discord.Interaction, alliance_id: int):
        from .alliance_members import PowerRankingsView
        await self._show(interaction, alliance_id,
                         lambda name: PowerRankingsView(self, interaction.user.id, alliance_id, name))

    async def show_manage_members_for(self, interaction: discord.Interaction, alliance_id: int):
        from .alliance_members import ManageMembersView
        player_sync = await api_available_async()
        await self._show(interaction, alliance_id, lambda name: ManageMembersView(
            self, interaction.user.id, interaction.guild_id, alliance_id, name, player_sync=player_sync))

    async def _back_to_alliances(self, interaction: discord.Interaction):
        await self.bot.get_cog("MainMenu").show_alliance_management(interaction)

    async def show_export_members(self, interaction: discord.Interaction):
        from .alliance_members import ExportMembersView
        await ExportMembersView(self, interaction, self._back_to_alliances).display(interaction)

    async def show_transfer_members(self, interaction: discord.Interaction):
        from .alliance_members import TransferMembersView
        await TransferMembersView(self, interaction, self._back_to_alliances).display(interaction)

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
        message = runtime.get('message')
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
        """Queues the entered IDs and shows the progress in a private message."""
        alliance_name = alliance_name_of(alliance_id)
        process_queue = self.bot.get_cog('ProcessQueue')
        if alliance_name is None or process_queue is None or not await self.is_admin(interaction.user.id):
            await ui_v2.tell(interaction, f"{theme.deniedIcon} " + (
                "Alliance not found." if alliance_name is None else "The process queue isn't loaded."
                if process_queue is None else "You don't have permission to add members."))
            return

        report = MemberAddReport(alliance_name, len(parse_member_ids(ids)))
        if interaction.response.is_done():
            message = await interaction.followup.send(
                view=report.progress(), ephemeral=True, wait=True, allowed_mentions=ui_v2.NO_PINGS)
        else:
            await interaction.response.send_message(
                view=report.progress(), ephemeral=True, allowed_mentions=ui_v2.NO_PINGS)
            message = await interaction.original_response()

        # Enqueue the operation, attaching the live message for progress updates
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
        process_queue.attach_runtime_context(process_id, {'message': message})

        position = process_queue.get_position(process_id)
        if position and position > 1:
            await _MemberAddProgress(message).edit(report.progress(
                f"{theme.listIcon} Place {position} in the queue",
                "-# If this takes longer than 14 minutes, the result is sent to you as a direct message"))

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
        report = MemberAddReport(alliance_name, len(ids_list))

        # On resume after preempt, members added by the earlier run count as added, not as already there.
        prior_added_fids = set(resumed_state.get('added_fids', [])) if resumed_state else set()
        report.failed = list(resumed_state.get('error_fids', [])) if resumed_state else []

        fids_to_process = []
        for fid in ids_list:
            self.c_users.execute("SELECT nickname, alliance FROM users WHERE fid=?", (fid,))
            existing = self.c_users.fetchone()
            if existing:
                nickname, home = existing
                self.c_alliance.execute("SELECT 1 FROM alliance_list WHERE alliance_id=?", (home,))
                if home and self.c_alliance.fetchone() is None:
                    # Orphan (alliance deleted): drop stale row so the ID can be re-added.
                    self.c_users.execute("DELETE FROM users WHERE fid=?", (fid,))
                    self.conn_users.commit()
                else:
                    (report.added if fid in prior_added_fids else report.existing).append((fid, nickname))
                    continue
            if fid not in report.failed:
                fids_to_process.append(fid)

        async def show_progress():
            waiting = self._get_queue_size()
            await progress.edit(report.progress(
                *([f"-# {count_text(waiting, 'other task')} waiting"] if waiting else [])))

        log_file_path = os.path.join(self.log_directory, 'add_memberlog.txt')

        def log(text: str):
            with open(log_file_path, 'a', encoding='utf-8') as log_file:
                log_file.write(f"{text}\n")

        try:
            shown_ids = ', '.join(ids_list[:20]) + (f"... ({len(ids_list)} total)" if len(ids_list) > 20 else "")
            log(f"\n{'='*50}\n"
                f"Date: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
                f"Administrator: {invoker_name} (ID: {invoker_id})\n"
                f"Alliance: {alliance_name} (ID: {alliance_id})\n"
                f"IDs to Process: {shown_ids}\n"
                f"Operations in Queue: {self._get_queue_size()}\n{'-'*50}")
            await show_progress()

            # Cooperative preemption: yield to higher-priority work between members
            process_queue_cog = self.bot.get_cog('ProcessQueue')

            # Resolve the alliance's state lock once for the whole batch.
            kid_ok, locked_kid = resolve_alliance_kid(alliance_id)

            for fid in fids_to_process:
                if process_queue_cog and process_queue_cog.stop_requested():
                    logger.info(f"AllianceMemberOps: member add for {alliance_name} stopped by an admin")
                    break
                if process_queue_cog and process_queue_cog.should_preempt():
                    logger.info(f"AllianceMemberOps: Preempting member add for {alliance_name} - higher priority work waiting")
                    self._checkpoint_member_add_state(
                        process_queue_cog, process_id, alliance_id, alliance_name,
                        ids, invoker_id, invoker_name, report.added, report.failed,
                        profiles=profiles, discord_ids=discord_ids,
                        discord_server_id=discord_server_id,
                    )
                    raise PreemptedException()

                try:
                    profile = (profiles or {}).get(str(fid))
                    member, state_error = await self._resolve_new_member(
                        fid, alliance_id, kid_ok, locked_kid, profile)
                    if state_error:
                        log(f"REJECTED: ID {fid} - {state_error}")
                        report.failed.append(fid)
                    else:
                        # State comes from the add-path check above so locks still apply;
                        # CSV state only updates existing members.
                        *_, csv_power, csv_combat_power = profile or _NO_PROFILE
                        self._insert_member(fid, member.nickname, member.furnace_lv, member.kid, alliance_id,
                                            member.power or parse_power(csv_power), parse_power(csv_combat_power))
                        report.added.append((fid, member.nickname))
                        await store_new_member(member, fid)
                        with open(self.log_file, 'a', encoding='utf-8') as f:
                            f.write(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] Successfully added member - "
                                    f"ID: {fid}, State: {member.kid}\n")
                except sqlite3.IntegrityError as e:
                    log(f"ERROR: Member already exists (race condition?) - ID {fid}: {e}")
                    report.existing.append((fid, member.nickname))
                except Exception as e:
                    log(f"ERROR: Request failed for ID {fid}: {e}")
                    if not (report.added and report.added[-1][0] == fid):
                        report.failed.append(fid)
                await show_progress()

            self._apply_pending_discord_links(discord_ids, discord_server_id)

            # After the loop: a GIFT_REDEEM catch-up would preempt this MEMBER_ADD.
            if report.added:
                caught = enqueue_catchups(self.bot, [fid for fid, _ in report.added])
                if caught:
                    logger.info(f"member_add: queued code catch-up for {caught} new member(s) "
                                f"in alliance {alliance_id}")

            await _post_alliance_log(self.bot, alliance_id, report.log(invoker_name, invoker_id))
            log(f"\nFinal Results:\nSuccessfully Added: {len(report.added)}\nFailed: {len(report.failed)}\n"
                f"Already Exists: {len(report.existing)}\n{'='*50}")

        except PreemptedException:
            raise
        except Exception as e:
            logger.error(f"member_add: adding members to {alliance_name} failed: {e}")
            log(f"CRITICAL ERROR: {e}\n{'='*50}")

        await progress.edit(report.result())
        await self._notify_invoker_if_headless(progress.message, invoker_id, report)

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
                                          invoker_id: Optional[int], report: MemberAddReport):
        """Sends the result as a direct message when the progress message can't be reached anymore."""
        if message is not None or not invoker_id:
            return
        try:
            user = self.bot.get_user(invoker_id) or await self.bot.fetch_user(invoker_id)
            await ui_v2.send(user, report.result(
                "-# Sent here because the progress message could no longer be updated"))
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


async def setup(bot):
    await bot.add_cog(AllianceMemberOperations(bot))
