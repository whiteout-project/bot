"""
Screens for alliance members: Manage Members, Transfer Members, Export Members and Power Rankings.
"""
import asyncio
import csv
import io
import logging
import sqlite3
from contextlib import closing
from datetime import datetime

import discord

from . import alliance_discipline, alliance_power_changes, discord_link, minister_reminders, ui_v2
from .alliance import STATE_CHECK_UNAVAILABLE
from .alliance_api_sync import TROOP_COLUMNS, TROOPS
from .alliance_member_edit import BulkMemberEditModal, MemberEditModal, build_prefill, is_placeholder_name
from .alliance_member_operations import (
    alliance_name_of, import_member_file, parse_member_ids, post_member_action, state_skip_line, transfer_members,
)
from .alliance_menu import alliance_options, may_manage
from .bear_track import _isolate_rtl, _ltr_line
from .bot_level_mapping import format_furnace_level
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme

logger = logging.getLogger('alliance')

SELECTION_PREVIEW_LIMIT = 10
TEXT_ROOM = 3900  # Discord allows 4000 characters per message
MEMBER_COLUMNS = ("fid", "nickname", "furnace_lv", "kid", "power", "power_updated_at", "combat_power",
                  "combat_power_updated_at", "discord_id", *TROOP_COLUMNS)


def load_members(alliance_id) -> list[dict]:
    """Every member of an alliance as a dict of MEMBER_COLUMNS. Columns an older database lacks are None."""
    with discord_link.users_db() as db:
        present = {row[1] for row in db.execute("PRAGMA table_info(users)")}
        columns = [name for name in MEMBER_COLUMNS if name in present]
        rows = db.execute(f"SELECT {', '.join(columns)} FROM users WHERE alliance = ?", (str(alliance_id),)).fetchall()
    members = [dict.fromkeys(MEMBER_COLUMNS) | dict(zip(columns, row)) for row in rows]
    for member in members:
        member["nickname"] = member["nickname"] or ""
        member["furnace_lv"] = member["furnace_lv"] or 0
    return members


def compact_power(n) -> str:
    """Short power display (120.5M / 45.1B) for dense member lists."""
    for size, digits, unit in ((1_000_000_000, 2, "B"), (1_000_000, 1, "M"), (1_000, 0, "K")):
        if n >= size:
            return f"{n / size:.{digits}f}{unit}"
    return str(n)


def highest_tier(member) -> int:
    return max(member[column] or 0 for column in TROOP_COLUMNS)


def troops_text(member) -> str | None:
    tiers = [member[column] for column in TROOP_COLUMNS]
    if all(tier is None for tier in tiers):
        return None
    return "Troops " + "/".join("?" if tier is None else f"T{tier}" for tier in tiers)


def selected_members_text(members) -> str:
    names = [f"{_isolate_rtl(m['nickname'] or '(no name)')} (`{m['fid']}`)" for m in members[:SELECTION_PREVIEW_LIMIT]]
    more = len(members) - len(names)
    return ", ".join(names) + (f" and {more} more" if more else "")


def member_option(member, picked) -> discord.SelectOption:
    state = "" if member["kid"] is None else f" · State {member['kid']}"
    return discord.SelectOption(
        label=(member["nickname"] or "(no name)")[:100], value=str(member["fid"]), emoji=theme.userIcon or None,
        description=f"ID {member['fid']} · {format_furnace_level(member['furnace_lv'])}{state}"[:100],
        default=member["fid"] in picked)


# --- Manage Members ---

def _name(member):
    return member["nickname"].casefold()


SORTS = {
    "level_down": ("Highest furnace level first", lambda m: (-m["furnace_lv"], _name(m))),
    "level_up": ("Lowest furnace level first", lambda m: (m["furnace_lv"], _name(m))),
    "name": ("Name", _name),
    "id": ("ID", lambda m: m["fid"]),
    "state": ("State", lambda m: (m["kid"] is None, m["kid"] or 0, -m["furnace_lv"])),
    "power": ("Highest power first", lambda m: (-(m["power"] or 0), _name(m))),
    "troops": ("Highest troop tier first",
               lambda m: (-highest_tier(m), -sum(m[column] or 0 for column in TROOP_COLUMNS), _name(m))),
}

# key: (label in the form, how the active filter reads, (member, value) -> kept)
FILTERS = {
    "name": ("Name contains", "name has `{}`", lambda m, value: value.casefold() in _name(m)),
    "id": ("ID contains", "ID has `{}`", lambda m, value: value in str(m["fid"])),
    "state": ("State (exact match)", "state is `{}`", lambda m, value: str(m["kid"]) == value),
    "discord": ("Discord user ID", "Discord user is `{}`", lambda m, value: str(m["discord_id"]) == value),
    "tier": ("Highest troop tier (at least)", "troops are T{} or better",
             lambda m, value: value.isdigit() and highest_tier(m) >= int(value)),
}


class MemberFilterModal(discord.ui.Modal, title="Filter Members"):
    def __init__(self, view: "ManageMembersView"):
        super().__init__()
        self.view = view
        self.inputs = {}
        for key, (label, _, _) in FILTERS.items():
            self.inputs[key] = discord.ui.TextInput(label=label, default=view.filters.get(key, ""), required=False,
                                                    max_length=100 if key == "name" else 20)
            self.add_item(self.inputs[key])

    async def on_submit(self, interaction: discord.Interaction):
        values = {key: field.value.strip() for key, field in self.inputs.items()}
        values["tier"] = values["tier"].upper().lstrip("T")
        self.view.filters = {key: value for key, value in values.items() if value}
        self.view.page = 0
        await self.view.refresh(interaction)


class SelectIdsModal(discord.ui.Modal):
    """Hands the entered IDs to `on_ids(interaction, ids)`."""

    def __init__(self, on_ids, title: str = "Select Members by ID", label: str = "IDs, separated by commas or lines"):
        super().__init__(title=title)
        self.on_ids = on_ids
        self.ids = discord.ui.TextInput(label=label, placeholder="12345678, 23456789",
                                        style=discord.TextStyle.paragraph)
        self.add_item(self.ids)

    async def on_submit(self, interaction: discord.Interaction):
        await self.on_ids(interaction, parse_member_ids(self.ids.value))


class AddMembersModal(discord.ui.Modal, title="Add Members"):
    def __init__(self, view: "ManageMembersView"):
        super().__init__()
        self.view = view
        self.ids = discord.ui.TextInput(
            label="IDs, or a pasted CSV or TSV table", placeholder="12345678, 23456789",
            style=discord.TextStyle.paragraph)
        self.add_item(self.ids)

    async def on_submit(self, interaction: discord.Interaction):
        await self.view.cog.add_user(interaction, self.view.alliance_id, self.ids.value)


class ImportMembersModal(discord.ui.Modal, title="Import Members"):
    def __init__(self, view: "ManageMembersView"):
        super().__init__()
        self.view = view
        self.file = discord.ui.FileUpload(min_values=1, max_values=1)
        self.add_item(discord.ui.Label(
            text="CSV file", description="An exported member list, or any CSV with an ID column", component=self.file))
        self.add_item(discord.ui.TextDisplay(
            "Known members are updated and new IDs are added. Columns that can be set: Name, FC Level, State, Power, "
            "Combat Power and Discord User ID.\n"
            "-# Tip: Export, fill in the names in a spreadsheet, save it as CSV and import it here"))

    async def on_submit(self, interaction: discord.Interaction):
        upload = self.file.values[0]
        if not upload.filename.lower().endswith((".csv", ".txt")):
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Upload a `.csv` file.")
            return
        await interaction.response.defer()
        text = (await upload.read()).decode("utf-8-sig", errors="replace")
        await self.view.show_result(
            interaction, *await import_member_file(self.view.cog, interaction, self.view.alliance_id, text))


class ManageMembersView(ui_v2.MenuLayout):
    """The member list of one alliance: filter, sort and pick members, then change them."""

    PAGE_SIZE = 15

    def __init__(self, cog, user_id: int, guild_id: int | None, alliance_id: int, alliance_name: str, *,
                 player_sync: bool = False):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.guild_id = guild_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.player_sync = player_sync
        self.can_transfer = len(alliance_options(user_id, guild_id)) > 1
        self.page = 0
        self.sort = "level_down"
        self.filters: dict[str, str] = {}
        self.only_unnamed = False
        self.picked: set[int] = set()
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    # --- The list ---

    def _is_unnamed(self, member) -> bool:
        return is_placeholder_name(member["nickname"], member["fid"])

    def listed(self) -> list[dict]:
        """The members that match the filter, sorted."""
        kept = [m for m in self.members
                if all(FILTERS[key][2](m, value) for key, value in self.filters.items())
                and (not self.only_unnamed or self._is_unnamed(m))]
        return sorted(kept, key=SORTS[self.sort][1])

    def selected(self) -> list[dict]:
        return [m for m in self.members if m["fid"] in self.picked]

    def _facts(self, listed) -> str:
        if not self.members:
            return f"{theme.membersIcon} No members yet. Add them by ID or import a file."
        levels = [m["furnace_lv"] for m in self.members]
        lines = [f"{theme.membersIcon} {count_text(len(levels), 'member')} · "
                 f"Highest {format_furnace_level(max(levels))} · "
                 f"Average {format_furnace_level(sum(levels) // len(levels))}"]
        unnamed = sum(map(self._is_unnamed, self.members))
        if unnamed:
            lines.append(f"{theme.warnIcon} {count_text(unnamed, 'member')} without a name. Edit or import them"
                         + (", or let Player Sync fill them in." if self.player_sync else "."))
        if any(map(troops_text, self.members)):
            lines.append(f"-# Troops are {' / '.join(troop.title() for troop in TROOPS)} tiers from Player Sync")
        active = [FILTERS[key][1].format(value) for key, value in self.filters.items()]
        active += ["name is missing"] if self.only_unnamed else []
        if active:
            lines.append(f"{theme.searchIcon} **Filter:** {', '.join(active)} · {len(listed)} found")
        return "\n".join(lines)

    def _rows(self, shown, first: int) -> list[str]:
        reminders_off = minister_reminders.stopped_member_fids(m["fid"] for m in shown)
        notes = alliance_discipline.active_counts(self.alliance_id, (m["fid"] for m in shown))
        rows = []
        for number, m in enumerate(shown, start=first):
            fid = int(m["fid"])
            about = [f"`{m['fid']}`", format_furnace_level(m["furnace_lv"]),
                     "No state" if m["kid"] is None else f"State {m['kid']}"]
            if m["power"] is not None:
                about.append(f"Power {compact_power(m['power'])}")
            if m["combat_power"] is not None:
                about.append(f"CP {compact_power(m['combat_power'])}")
            about += [text for text in (troops_text(m),) if text]
            extra = [f"{theme.linkIcon} <@{int(m['discord_id'])}>"] if m["discord_id"] else []
            if fid in reminders_off:
                extra.append(f"{theme.muteIcon} {minister_reminders.MEMBER_OFF}")
            if notes.get(fid):
                extra.append(f"{theme.warnIcon} {count_text(notes[fid], 'active discipline note')}")
            rows.append("\n".join([_ltr_line(f"**{number}\\. {_isolate_rtl(m['nickname'] or '(no name)')}**"),
                                   f"-# {' · '.join(about)}", *([f"-# {' · '.join(extra)}"] if extra else [])]))
        return rows

    # --- The screen ---

    def _build(self, notice: str = ""):
        self.members = load_members(self.alliance_id)
        self.picked &= {m["fid"] for m in self.members}
        listed = self.listed()
        pages = max(1, -(-len(listed) // self.PAGE_SIZE))
        self.page = min(self.page, pages - 1)
        first = self.page * self.PAGE_SIZE
        self.shown = listed[first:first + self.PAGE_SIZE]

        title = ui_v2.header(theme.membersIcon, f"Manage Members · {self.alliance_name}")
        facts = ui_v2.text("\n".join(filter(None, [self._facts(listed), notice])))
        selection = self._selection_blocks()
        room = TEXT_ROOM - sum(len(block.content) for block in (title, facts, *selection)
                               if isinstance(block, discord.ui.TextDisplay))
        blocks = []
        if self.members:
            blocks = [
                ui_v2.separator(),
                ui_v2.listing(self._rows(self.shown, first + 1), limit=room) if self.shown
                else ui_v2.text("No members match this filter."),
                *ui_v2.pager(self.page, pages, self._go(-1), self._go(1)),
                ui_v2.select("Pick members to change…", [member_option(m, self.picked) for m in self.shown],
                             self._on_pick, min_values=0, max_values=max(1, len(self.shown)),
                             empty="No members on this page"),
                *selection,
                ui_v2.select("Sort by…", [discord.SelectOption(label=f"Sort: {label}", value=key,
                                                               default=key == self.sort)
                                          for key, (label, _) in SORTS.items()], self._on_sort),
                self._filter_row()]
        primary, success = discord.ButtonStyle.primary, discord.ButtonStyle.success
        self.show(title, facts, *blocks, ui_v2.separator(), ui_v2.row(
            ui_v2.button("Back", self._back, emoji=theme.backIcon),
            ui_v2.button("Add Members", self._on_add, style=success, emoji=theme.addIcon),
            ui_v2.button("Bulk Edit", self._on_bulk_edit, style=primary, emoji=theme.editListIcon,
                         disabled=not self.shown),
            ui_v2.button("Import", self._on_import, style=primary, emoji=theme.importIcon),
            ui_v2.button("Export", self._on_export, style=primary, emoji=theme.exportIcon, disabled=not self.shown)))

    def _filter_row(self) -> discord.ui.ActionRow:
        buttons = [ui_v2.button("Filter", self._on_filter, emoji=theme.searchIcon),
                   ui_v2.button("Select IDs", self._on_select_ids, emoji=theme.fidIcon)]
        if self.only_unnamed or any(map(self._is_unnamed, self.members)):
            buttons.append(ui_v2.button(
                "Unnamed", self._on_unnamed, emoji=theme.warnIcon,
                style=discord.ButtonStyle.success if self.only_unnamed else discord.ButtonStyle.secondary))
        if self.filters or self.only_unnamed:
            buttons.append(ui_v2.button("Clear Filter", self._on_clear, emoji=theme.deniedIcon))
        return ui_v2.row(*buttons)

    def _selection_blocks(self) -> list:
        """The picked members and what can be done with them."""
        picked = self.selected()
        if not picked:
            return []
        one, primary = len(picked) == 1, discord.ButtonStyle.primary
        return [
            ui_v2.text(f"{theme.pinIcon} **{count_text(len(picked), 'member')} selected:** "
                       f"{selected_members_text(picked)}"),
            ui_v2.row(
                ui_v2.button("Edit", self._on_edit, style=primary, emoji=theme.editListIcon, disabled=not one),
                ui_v2.button("Discord", self._on_discord, style=primary, emoji=theme.linkIcon, disabled=not one),
                ui_v2.button("Discipline", self._on_discipline, style=primary, emoji=theme.warnIcon,
                             disabled=not one),
                ui_v2.button("Transfer", self._on_transfer, style=primary, emoji=theme.transferIcon,
                             disabled=not self.can_transfer),
                ui_v2.button("Remove", self._on_remove, style=discord.ButtonStyle.danger, emoji=theme.minusIcon))]

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def show_result(self, interaction: discord.Interaction, text: str, long: bool = False):
        """The list with the result above it, or the result on its own page when it's long."""
        if long:
            await ui_v2.back_page("Member Changes", text, self.refresh,
                                  user_id=self.original_user_id).display(interaction)
        else:
            await self.refresh(interaction, text)

    # --- Browsing ---

    def _go(self, step: int):
        async def go(interaction: discord.Interaction):
            self.page += step
            await self.refresh(interaction)
        return go

    async def _on_sort(self, interaction: discord.Interaction):
        self.sort = interaction.data["values"][0]
        self.page = 0
        await self.refresh(interaction)

    async def _on_filter(self, interaction: discord.Interaction):
        await interaction.response.send_modal(MemberFilterModal(self))

    async def _on_clear(self, interaction: discord.Interaction):
        self.filters, self.only_unnamed, self.page = {}, False, 0
        await self.refresh(interaction)

    async def _on_unnamed(self, interaction: discord.Interaction):
        self.only_unnamed, self.page = not self.only_unnamed, 0
        await self.refresh(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_hub(interaction, self.alliance_id)

    # --- Picking members ---

    async def _on_pick(self, interaction: discord.Interaction):
        self.picked -= {m["fid"] for m in self.shown}
        self.picked |= {int(value) for value in interaction.data["values"]}
        await self.refresh(interaction)

    async def _on_select_ids(self, interaction: discord.Interaction):
        await interaction.response.send_modal(SelectIdsModal(self._pick_ids))

    async def _pick_ids(self, interaction: discord.Interaction, ids: list[str]):
        known = {str(m["fid"]): m["fid"] for m in self.members}
        self.picked |= {known[fid] for fid in ids if fid in known}
        await self.refresh(interaction, not_found_text([fid for fid in ids if fid not in known], "in this alliance"))

    # --- Changing members ---

    async def _one(self, interaction: discord.Interaction) -> dict | None:
        """The single picked member. Someone else may have removed them since."""
        self.members = load_members(self.alliance_id)
        picked = self.selected()
        if len(picked) == 1:
            return picked[0]
        await self.refresh(interaction, f"{theme.warnIcon} That member is no longer in this alliance.")
        return None

    async def _on_edit(self, interaction: discord.Interaction):
        member = await self._one(interaction)
        if member:
            await interaction.response.send_modal(MemberEditModal(
                self, member["fid"], member["nickname"], member["furnace_lv"], self.alliance_id, kid=member["kid"],
                power=member["power"], combat_power=member["combat_power"]))

    async def _on_discord(self, interaction: discord.Interaction):
        member = await self._one(interaction)
        if member:
            await MemberDiscordView(self, member).display(interaction)

    async def _on_discipline(self, interaction: discord.Interaction):
        """The notes open in a private message, because this menu is visible to the channel."""
        member = await self._one(interaction)
        if member is None:
            return
        menu_message = interaction.message

        async def update_list():
            self._build()
            try:
                await menu_message.edit(view=self)
            except discord.HTTPException as e:
                logger.warning(f"Member list: could not refresh after a discipline change: {e}")

        await alliance_discipline.DisciplineLogView(
            interaction.user.id, self.alliance_id, member["fid"], member["nickname"] or "Unnamed",
            on_change=update_list).open(interaction, private=True)

    async def _on_bulk_edit(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BulkMemberEditModal(
            self, self.alliance_id, prefill=build_prefill(self.selected() or self.shown)))

    async def _on_add(self, interaction: discord.Interaction):
        await interaction.response.send_modal(AddMembersModal(self))

    async def _on_import(self, interaction: discord.Interaction):
        await interaction.response.send_modal(ImportMembersModal(self))

    async def _on_export(self, interaction: discord.Interaction):
        await ExportMembersView(self.cog, interaction, self.refresh, members=self.listed(),
                                name=self.alliance_name).display(interaction)

    async def _on_transfer(self, interaction: discord.Interaction):
        await TransferMembersView(self.cog, interaction, self.refresh, self.alliance_id,
                                  self.picked).display(interaction)

    async def _on_remove(self, interaction: discord.Interaction):
        picked = self.selected()
        await ui_v2.ConfirmPage(
            f"Remove {count_text(len(picked), 'member')}?",
            f"From **{self.alliance_name}**: {selected_members_text(picked)}\nThis can't be undone.",
            "Remove", self._remove, self.refresh, user_id=self.original_user_id,
            icon=theme.minusIcon).display(interaction)

    async def _remove(self, interaction: discord.Interaction):
        if not await may_manage(interaction, self.alliance_id):
            return
        self.members = load_members(self.alliance_id)
        gone = self.selected()
        await interaction.response.defer()
        await asyncio.to_thread(remove_members, self.alliance_id, [m["fid"] for m in gone])
        logger.info(f"Bulk remove: {len(gone)} members from {self.alliance_name}")
        await post_member_action(self.cog.bot, self.alliance_id, f"{theme.minusIcon} Members Removed",
                                 self.alliance_name, interaction.user, gone)
        await self.refresh(interaction, f"{theme.verifiedIcon} Removed {count_text(len(gone), 'member')}.")


def remove_members(alliance_id, fids) -> None:
    with closing(sqlite3.connect("db/users.sqlite", timeout=30.0)) as db, db:
        db.executemany("DELETE FROM users WHERE fid = ? AND alliance = ?", [(fid, str(alliance_id)) for fid in fids])


def not_found_text(ids: list[str], where: str) -> str:
    if not ids:
        return ""
    more = f" and {len(ids) - 10} more" if len(ids) > 10 else ""
    return f"{theme.warnIcon} Not {where}: {', '.join(f'`{fid[:20]}`' for fid in ids[:10])}{more}"


LINK_RESULTS = {
    discord_link.ALREADY: "They were already linked.",
    discord_link.LINKED: "Linked.",
    discord_link.MOVED: "Linked to the new Discord user.",
    discord_link.CLEARED: "Link removed.",
}


class MemberDiscordView(ui_v2.MenuLayout):
    """Which Discord user a player belongs to."""

    def __init__(self, parent: ManageMembersView, member: dict):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.original_user_id = parent.original_user_id
        self.fid = member["fid"]
        self.nickname = member["nickname"] or "Unnamed"
        self.discord_id = member["discord_id"]
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.parent.interaction_check(interaction)

    def _build(self, notice: str = ""):
        linked = [discord.Object(id=int(self.discord_id))] if self.discord_id else []
        picker = discord.ui.UserSelect(placeholder="Pick a Discord user…", default_values=linked)
        picker.callback = self._on_pick
        self.show(
            ui_v2.header(theme.linkIcon, f"Discord User · {_isolate_rtl(self.nickname)}"),
            ui_v2.text(f"ID `{self.fid}` · " + (f"Linked to <@{int(self.discord_id)}>" if linked else "Not linked")
                       + (f"\n{notice}" if notice else "")),
            ui_v2.row(picker), ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.parent.refresh, emoji=theme.backIcon),
                      ui_v2.button("Remove Link", self._on_clear, style=discord.ButtonStyle.danger,
                                   emoji=theme.minusIcon, disabled=not linked)))

    async def _finish(self, interaction: discord.Interaction, result: str, discord_id: int | None):
        if result in LINK_RESULTS:
            self.discord_id = discord_id
            self._build(f"{theme.verifiedIcon} {LINK_RESULTS[result]}")
            await self.display(interaction)
        else:
            await self.parent.refresh(interaction, f"{theme.warnIcon} That member is no longer in this alliance.")

    async def _on_pick(self, interaction: discord.Interaction):
        discord_id = int(interaction.data["values"][0])
        with discord_link.users_db() as conn, discord_link.signup_db() as svs:
            result = discord_link.set_discord_user(conn, self.fid, discord_id, interaction.guild_id, replace=True,
                                                   svs_conn=svs)
        await self._finish(interaction, result, discord_id)

    async def _on_clear(self, interaction: discord.Interaction):
        with discord_link.users_db() as conn, discord_link.signup_db() as svs:
            result = discord_link.clear_discord_user(conn, self.fid, svs_conn=svs)
        await self._finish(interaction, result, None)


# --- Transfer Members ---

class TransferMembersView(ui_v2.MenuLayout):
    """Moves members from one alliance to another. `on_back(interaction)` shows the screen it was opened from."""

    def __init__(self, cog, interaction: discord.Interaction, on_back, source: int | None = None, picked=()):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = interaction.user.id
        self.guild_id = interaction.guild_id
        self.on_back = on_back
        self.source = source
        self.target: int | None = None
        self.picked: set[int] = set(picked)
        self.pages = {"source": 0, "members": 0, "target": 0}
        self._build()

    def _alliances(self, picked) -> list[discord.SelectOption]:
        return alliance_options(self.original_user_id, self.guild_id, picked)

    def _build(self, notice: str = ""):
        self.members = [] if self.source is None else sorted(load_members(self.source), key=SORTS["level_down"][1])
        self.picked &= {m["fid"] for m in self.members}
        self.options = [member_option(m, self.picked) for m in self.members]
        chosen = [m for m in self.members if m["fid"] in self.picked]
        targets = [option for option in self._alliances(self.target) if option.value != str(self.source)]
        self.show(
            ui_v2.header(theme.transferIcon, "Transfer Members"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.separator(),
            ui_v2.text(f"{theme.allianceIcon} **From**"),
            *ui_v2.paged_select("Pick the alliance they're in…", self._alliances(self.source), self._pick_source,
                                self.pages["source"], self._turn("source"), name="Alliances", empty="No alliances"),
            *(ui_v2.paged_select("Pick the members to move…", self.options, self._pick_members,
                                 self.pages["members"], self._turn("members"), name="Members", multi=True,
                                 empty="This alliance has no members") if self.source is not None else []),
            *([ui_v2.text(f"{theme.pinIcon} **{count_text(len(chosen), 'member')} selected:** "
                          f"{selected_members_text(chosen)}")] if chosen else []),
            *([ui_v2.text(f"{theme.allianceIcon} **To**"),
               *ui_v2.paged_select("Pick their new alliance…", targets, self._pick_target, self.pages["target"],
                                   self._turn("target"), name="Alliances", empty="No other alliance")]
              if self.source is not None else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.on_back, emoji=theme.backIcon),
                      ui_v2.button("Find by ID", self._find, emoji=theme.searchIcon),
                      ui_v2.button("Transfer", self._transfer, style=discord.ButtonStyle.success,
                                   emoji=theme.transferIcon, disabled=not chosen or self.target is None)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    def _turn(self, name: str):
        async def turn(interaction: discord.Interaction, page: int):
            self.pages[name] = page
            await self.refresh(interaction)
        return turn

    def _set_source(self, alliance_id: int):
        if alliance_id != self.source:
            self.source, self.picked, self.pages["members"] = alliance_id, set(), 0
        if self.target == alliance_id:
            self.target = None

    async def _pick_source(self, interaction: discord.Interaction):
        self._set_source(int(interaction.data["values"][0]))
        await self.refresh(interaction)

    async def _pick_members(self, interaction: discord.Interaction):
        self.picked = {int(fid) for fid in ui_v2.repick(self.options, self.pages["members"],
                                                        interaction.data["values"], self.picked)}
        await self.refresh(interaction)

    async def _pick_target(self, interaction: discord.Interaction):
        self.target = int(interaction.data["values"][0])
        await self.refresh(interaction)

    async def _find(self, interaction: discord.Interaction):
        await interaction.response.send_modal(SelectIdsModal(self._pick_ids))

    async def _pick_ids(self, interaction: discord.Interaction, ids: list[str]):
        """Picks the entered members. When none are in the open alliance, their own alliance opens."""
        allowed = {option.value for option in self._alliances(None)}
        with closing(sqlite3.connect("db/users.sqlite", timeout=30.0)) as db:
            homes = {fid: str(row[0]) for fid in ids if fid.isdecimal() and len(fid) < 19
                     for row in db.execute("SELECT alliance FROM users WHERE fid = ?", (int(fid),))
                     if str(row[0]) in allowed}
        if homes and str(self.source) not in homes.values():
            self._set_source(int(next(iter(homes.values()))))
        found = {fid for fid, home in homes.items() if home == str(self.source)}
        self.picked |= {int(fid) for fid in found}
        where = "in your alliances" if self.source is None else f"in {alliance_name_of(self.source)}"
        await self.refresh(interaction, not_found_text([fid for fid in ids if fid not in found], where))

    async def _transfer(self, interaction: discord.Interaction):
        for alliance_id in (self.source, self.target):
            if not await may_manage(interaction, alliance_id):
                return
        await interaction.response.defer()
        target_name = alliance_name_of(self.target)
        members = [m for m in load_members(self.source) if m["fid"] in self.picked]
        lock_ok, locked_state, moved, skipped = await transfer_members(
            self.cog.bot, interaction.user, members, (self.source, alliance_name_of(self.source)),
            (self.target, target_name))
        lines = [f"{theme.verifiedIcon} Moved {count_text(len(moved), 'member')} to **{target_name}**."] if moved \
            else [f"{theme.deniedIcon} Nobody was moved."]
        if not lock_ok:
            lines.append(STATE_CHECK_UNAVAILABLE)
        elif skipped:
            lines.append(state_skip_line(target_name, locked_state, skipped))
        self.picked.clear()
        await self.refresh(interaction, "\n".join(lines))


# --- Export Members ---

EXPORT_COLUMNS = {
    "alliance": ("Alliance", [("alliance", "Alliance")]),
    "id": ("ID", [("fid", "ID")]),
    "name": ("Name", [("nickname", "Name")]),
    "level": ("FC Level", [("furnace_lv", "FC Level")]),
    "state": ("State", [("kid", "State")]),
    "power": ("Power", [("power", "Power"), ("power_updated_at", "Power Updated")]),
    "combat_power": ("Combat Power", [("combat_power", "Combat Power"),
                                      ("combat_power_updated_at", "Combat Power Updated")]),
    "discord": ("Discord User ID", [("discord_id", "Discord User ID")]),
    "troops": ("Troop Tiers", [(column, f"{troop.title()} Tier") for troop, column in zip(TROOPS, TROOP_COLUMNS)]),
}


def members_file(name: str, members: list[dict], columns, file_type: str) -> discord.File:
    """A CSV or TSV table of the members with the picked EXPORT_COLUMNS."""
    fields = [field for key in EXPORT_COLUMNS if key in columns for field in EXPORT_COLUMNS[key][1]]
    output = io.StringIO()
    writer = csv.writer(output, delimiter="\t" if file_type == "tsv" else ",")
    writer.writerow([title for _, title in fields])
    for member in members:
        level = member["furnace_lv"]
        values = member | {"furnace_lv": format_furnace_level(level).removeprefix("Level ") if level else ""}
        writer.writerow(["" if values.get(field) is None else values[field] for field, _ in fields])
    filename = f"{name.replace(' ', '_')}_members_{datetime.now():%Y%m%d_%H%M%S}.{file_type}"
    return discord.File(io.BytesIO(output.getvalue().encode()), filename=filename)


class ExportMembersView(ui_v2.MenuLayout):
    """Saves members as a file: of one or all alliances, or the given `members` of one alliance."""

    ALL = "all"

    def __init__(self, cog, interaction: discord.Interaction, on_back, members: list[dict] | None = None,
                 name: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = interaction.user.id
        self.guild_id = interaction.guild_id
        self.on_back = on_back
        self.members = members
        self.name = name
        self.alliance = self.ALL
        self.columns = [key for key in EXPORT_COLUMNS if members is None or key != "alliance"]
        self.file_type = "csv"
        self.page = 0
        self._build()

    def _build(self, notice: str = ""):
        everyone = discord.SelectOption(label="All alliances", value=self.ALL, emoji=theme.globeIcon or None,
                                        default=self.alliance == self.ALL)
        picked = None if self.alliance == self.ALL else int(self.alliance)
        offered = [key for key in EXPORT_COLUMNS if self.members is None or key != "alliance"]
        self.show(
            ui_v2.header(theme.exportIcon, "Export Members"),
            *([ui_v2.text(notice)] if notice else []),
            *([ui_v2.text(f"{theme.allianceIcon} **{self.name}** · {count_text(len(self.members), 'member')} "
                          "from the list")] if self.members is not None else
              ui_v2.paged_select("Pick an alliance…", alliance_options(self.original_user_id, self.guild_id, picked),
                                 self._pick_alliance, self.page, self._turn, name="Alliances", extra=[everyone],
                                 empty="No alliances")),
            ui_v2.text(f"{theme.listIcon} **Columns**"),
            ui_v2.select("Pick the columns…", [
                discord.SelectOption(label=EXPORT_COLUMNS[key][0], value=key, default=key in self.columns)
                for key in offered], self._pick_columns, max_values=len(offered)),
            ui_v2.text(f"{theme.documentIcon} **File type**"),
            ui_v2.select("File type", [
                discord.SelectOption(label="CSV", value="csv", description="For Excel, Google Sheets and Import",
                                     default=self.file_type == "csv"),
                discord.SelectOption(label="TSV", value="tsv", description="Columns separated by tabs",
                                     default=self.file_type == "tsv")], self._pick_type),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.on_back, emoji=theme.backIcon),
                      ui_v2.button("Export", self._export, style=discord.ButtonStyle.success,
                                   emoji=theme.exportIcon)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _pick_alliance(self, interaction: discord.Interaction):
        self.alliance = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _pick_columns(self, interaction: discord.Interaction):
        self.columns = interaction.data["values"]
        await self.refresh(interaction)

    async def _pick_type(self, interaction: discord.Interaction):
        self.file_type = interaction.data["values"][0]
        await self.refresh(interaction)

    def _collect(self) -> tuple[str, list[dict]]:
        """(file name, members), limited to the alliances this admin manages."""
        if self.members is not None:
            return self.name, self.members
        alliances = dict(PermissionManager.get_admin_alliances(self.original_user_id, self.guild_id)[0])
        if self.alliance != self.ALL:
            alliances = {aid: name for aid, name in alliances.items() if str(aid) == self.alliance}
        members = [member | {"alliance": name} for aid, name in sorted(alliances.items(), key=lambda a: a[1].casefold())
                   for member in sorted(load_members(aid), key=SORTS["level_down"][1])]
        return ("All Alliances" if self.alliance == self.ALL else next(iter(alliances.values()), "Members")), members

    async def _export(self, interaction: discord.Interaction):
        await interaction.response.defer()
        name, members = await asyncio.to_thread(self._collect)
        if not members:
            await self.refresh(interaction, f"{theme.warnIcon} There are no members to export.")
            return
        text = f"{theme.exportIcon} **{name}** · {count_text(len(members), 'member')}"
        try:
            await interaction.user.send(text, file=members_file(name, members, self.columns, self.file_type))
            notice = f"{theme.verifiedIcon} The file was sent to you as a direct message."
        except discord.HTTPException:  # direct messages are off
            await interaction.followup.send(
                text, file=members_file(name, members, self.columns, self.file_type), ephemeral=True)
            notice = f"{theme.verifiedIcon} The file is below. Only you can see it."
        await self.refresh(interaction, notice)


# --- Power Rankings ---

class PowerRankingsView(ui_v2.MenuLayout):
    """The members of one alliance, strongest first."""

    PAGE_SIZE = 20

    def __init__(self, cog, user_id: int, alliance_id: int, alliance_name: str):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.members = sorted(load_members(alliance_id), key=lambda m: (-(m["power"] or 0), _name(m)))
        self.changes = alliance_power_changes.latest_deltas([m["fid"] for m in self.members], "power")
        self.page = 0
        self._build()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await super().interaction_check(interaction) and await may_manage(interaction, self.alliance_id)

    def _row(self, number: int, member: dict) -> str:
        line = f"**{number}\\. {_isolate_rtl(member['nickname'] or '(no name)')}** · "
        if member["power"] is None:
            return _ltr_line(line + "No power yet")
        change = self.changes.get(member["fid"])
        line += f"{member['power']:,}" + (f" {alliance_power_changes.format_delta(change['pct'])}" if change else "")
        about = [updated_text(member["power_updated_at"])]
        if member["combat_power"] is not None:
            about.append(f"Combat Power {member['combat_power']:,}")
        return _ltr_line(line) + (f"\n-# {' · '.join(filter(None, about))}" if any(about) else "")

    def _build(self):
        pages = max(1, -(-len(self.members) // self.PAGE_SIZE))
        first = self.page * self.PAGE_SIZE
        shown = self.members[first:first + self.PAGE_SIZE]
        total = sum(m["power"] or 0 for m in self.members)
        self.show(
            ui_v2.header(theme.chartIcon, f"Power Rankings · {self.alliance_name}"),
            ui_v2.text(f"{theme.membersIcon} {count_text(len(self.members), 'member')}"
                       + (f" · Total power {total:,}" if total else "")),
            ui_v2.separator(),
            ui_v2.listing([self._row(first + i, m) for i, m in enumerate(shown, 1)], limit=3500) if shown
            else ui_v2.text("No members in this alliance yet."),
            *ui_v2.pager(self.page, pages, self._go(-1), self._go(1)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    def _go(self, step: int):
        async def go(interaction: discord.Interaction):
            self.page += step
            self._build()
            await self.display(interaction)
        return go

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_hub(interaction, self.alliance_id)


def updated_text(timestamp: str | None) -> str:
    """"Updated 2 days ago" as a Discord timestamp, or nothing when unknown."""
    try:
        return f"Updated <t:{int(datetime.fromisoformat(timestamp.replace('Z', '+00:00')).timestamp())}:R>"
    except (AttributeError, ValueError):
        return ""
