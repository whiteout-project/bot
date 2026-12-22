"""Member state management, under Alliances -> Member States."""

import asyncio
import logging

import discord

from . import gift_state_resolver as gsr, ui_v2
from .alliance_api_sync import api_available_async, budget_spent
from .gift_redemption import API_LIMIT_PROGRESS, API_LIMIT_SCAN_NOW
from .bot_level_mapping import parse_state
from .pimp_my_bot import theme, check_interaction_user, count_text, menu_timeout, require_global_admin

PRIMARY = discord.ButtonStyle.primary
logger = logging.getLogger('gift')


def _scan_lines(cog):
    """Live state-scan progress lines, or nothing when no scan is queued."""
    running = cog.kingdom_scan_status()
    if not running:
        return []
    checked = running['total'] - len(running['remaining'])
    label = "Auto-scan" if running.get('mode') == 'auto' else "Scanning now"
    out = [f"{theme.hourglassIcon} {label}: `{checked}/{running['total']}` members checked, "
           f"`{running.get('resolved', 0)}` found."]
    if running.get('status') == 'queued' and not running.get('started'):
        out.append("-# Waiting for its turn in the queue.")
    elif running.get('status') == 'queued' and checked < running['total']:
        out.append("-# Paused while other work runs. It picks up where it left off.")
    elif running.get('waiting'):
        out.append("-# Waiting while the bot is busy reading screenshots or near its game API limit.")
    elif running.get('probe_total'):
        out.append(f"-# `{running['probe']}/{running['probe_total']}` states checked "
                   f"for the member being scanned.")
    if running.get('mode') != 'auto':
        out.append("-# Detailed progress is posted in each alliance's log channel.")
    return out


def _catchup_lines(cog):
    """Live 'still redeeming missed codes' line, or nothing when no catch-up is queued."""
    catching = cog.member_catchup_status()
    if not catching:
        return []
    return [f"{theme.giftIcon} Redeeming missed codes: "
            f"`{catching['done']}/{catching['codes']}` for {count_text(catching['members'], 'member')}."]


def _hub_counts():
    survey = gsr.survey_alliance_bindings()
    unbound = [r for r in survey if r["current_kid"] is None and not r["multistate"]]
    return {
        **gsr.member_fix_counts(),
        'unbound': len(unbound),
        'bindable': sum(1 for r in unbound if r["proposed_kid"] is not None),
    }


def parse_scan_range(lo_text, hi_text):
    """(min, max) from the range modal, None for both blank (default range), or the error text."""
    if not lo_text.strip() and not hi_text.strip():
        return None
    try:
        lo, hi = int(lo_text.strip()), int(hi_text.strip())
    except ValueError:
        return "Enter whole numbers only, like `1` and `2000`."
    if lo < 1 or hi > gsr.SCAN_MAX_KINGDOM:
        return f"State numbers run from 1 to {gsr.SCAN_MAX_KINGDOM}."
    if lo > hi:
        return "The lowest state can't be higher than the highest state."
    return lo, hi


def parse_transfer_cap(text):
    """The cap in % from the modal, None for blank (no cap), or the error text."""
    raw = text.strip()
    if not raw:
        return None
    if not raw.isdigit() or not 1 <= int(raw) <= 99:
        return "Enter a whole number from 1 to 99, or leave it empty for no cap."
    return int(raw)


def _transfer_cap_text(cap):
    return f"{cap}%" if cap else "Off"


def _queue_result_text(queued, api_on=False):
    if queued is None:
        return "A state scan is already running."
    if queued == 0:
        return "Nobody needs a scan."
    if api_on:
        return (f"Looking up {count_text(queued, 'member')} through your API now. Anyone it doesn't know "
                f"is scanned in the background, which can take a while.")
    return (f"Scanning {count_text(queued, 'member')} now. It steps aside whenever a gift code needs "
            f"redeeming, so it can take a while.")


# Every action here spans all alliances, so it's Global-only.
DENIAL = "Only global administrators can manage member states."


async def show_state_management(cog, interaction: discord.Interaction):
    if await require_global_admin(interaction, DENIAL):
        await StateManagementView(cog, interaction.user.id).refresh(interaction)


class _StatesView(ui_v2.GlobalAdminLayout):
    """Shared plumbing: load and show in place, Back to Member States."""
    denial_text = DENIAL

    def __init__(self, cog, user_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.page = 0

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        await self.build(notice)
        await self.display(interaction)

    def _top(self, icon: str, title: str, *lines: str, notice: str = "") -> list:
        lines = [line for line in lines if line]
        return [ui_v2.header(icon, title), *([ui_v2.text("\n".join(lines))] if lines else []),
                *([ui_v2.text(notice)] if notice else [])]

    async def _back(self, interaction: discord.Interaction):
        await StateManagementView(self.cog, self.original_user_id).refresh(interaction)

    def _back_row(self) -> list:
        return [ui_v2.separator(), ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon))]


class StateManagementView(_StatesView):
    """What needs fixing at a glance, with a way into each part."""

    async def build(self, notice: str = ""):
        counts = await asyncio.to_thread(_hub_counts)
        settings = await asyncio.to_thread(gsr.get_scan_settings)
        self.transfer_cap = await asyncio.to_thread(gsr.get_transfer_cap)
        to_fix = (f"{counts['wrong']} with a wrong state, {counts['missing']} without one"
                  if counts['wrong'] or counts['missing'] else "Every member has a working state")
        unbound = (f"{count_text(counts['unbound'], 'alliance')} without a state" if counts['unbound']
                   else "Every alliance has its state")
        scan = f"On, states {settings['min']}-{settings['max']}" if settings['enabled'] else "Off"
        self.show(
            *self._top(theme.stateIcon, "Member States", "Gift codes can only be redeemed with a member's state.",
                       *_scan_lines(self.cog), *_catchup_lines(self.cog), notice=notice),
            ui_v2.separator(),
            ui_v2.open_row(theme.membersIcon, "Members to Fix", to_fix, self._open(MembersToFixView)),
            ui_v2.open_row(theme.allianceIcon, "Alliance States", unbound, self._open(AllianceKingdomsView)),
            ui_v2.open_row(theme.searchIcon, "State Scan", scan, self._open(KingdomScanView)),
            ui_v2.setting_row(theme.transferIcon, "Transfer Cap",
                              "Auto-remove pauses when more of an alliance moves at once",
                              ui_v2.button(_transfer_cap_text(self.transfer_cap), self._change_cap, style=PRIMARY)),
            *self._back_row())

    async def _change_cap(self, interaction: discord.Interaction):
        await interaction.response.send_modal(TransferCapModal(self, self.transfer_cap))

    def _open(self, view_class):
        async def callback(interaction: discord.Interaction):
            await view_class(self.cog, self.original_user_id).refresh(interaction)
        return callback

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_management(interaction)


class _RowsView(_StatesView):
    """A screen with a dropdown over many rows. Turning a page keeps the loaded rows."""
    rows = None

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self.rows = None
        await super().refresh(interaction, notice)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.build()
        await self.display(interaction)


class MembersToFixView(_RowsView):
    """Members with no state on file, or whose state the game rejected (error 40020)."""

    @staticmethod
    def option_description(fid, kid, reason):
        if reason == 'wrong':
            return f"ID {fid} - state {kid} was rejected"[:100]
        return f"ID {fid} - no state on file"[:100]

    async def build(self, notice: str = ""):
        if self.rows is None:
            self.rows = await asyncio.to_thread(gsr.members_to_fix)
        self.wrong = [row[0] for row in self.rows if row[3] == 'wrong']
        wrong, missing = len(self.wrong), len(self.rows) - len(self.wrong)
        progress = [*_scan_lines(self.cog), *_catchup_lines(self.cog)]
        if not self.rows:
            self.show(*self._top(theme.membersIcon, "Members to Fix",
                                 f"{theme.verifiedIcon} Every member has a working state.", *progress, notice=notice),
                      *self._back_row())
            return
        options = [discord.SelectOption(label=str(nick or fid)[:100], value=str(fid),
                                        description=self.option_description(fid, kid, reason))
                   for fid, nick, kid, reason in self.rows]
        scan = ("Ask your API, then search in the background for the rest" if await api_available_async()
                else "Search in the background until a state fits. This can take hours")
        self.show(
            *self._top(theme.membersIcon, "Members to Fix",
                       wrong and f"{theme.warnIcon} {count_text(wrong, 'member')} with a state the game rejected. "
                                 "They usually transferred or left the game.",
                       missing and f"{theme.infoIcon} {count_text(missing, 'member')} without a state",
                       *progress, notice=notice),
            *ui_v2.paged_select("Pick a member to set their state", options, self._pick, self.page, self._turn,
                                name="Members"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.stateIcon, "Wrong States", "Put all of them in one state, for a group that moved together",
                              ui_v2.button("Set All", self._set_all, disabled=not wrong, style=PRIMARY)),
            ui_v2.setting_row(theme.allianceIcon, "Missing States", "Give each member their alliance's state",
                              ui_v2.button("Fill In", self._use_alliance, disabled=not missing, style=PRIMARY)),
            ui_v2.setting_row(theme.searchIcon, "Look Them Up", scan, ui_v2.button("Scan Now", self._scan, style=PRIMARY)),
            ui_v2.setting_row(theme.trashIcon, "Warnings", "Members who are still wrong show up again after the next gift code",
                              ui_v2.button("Dismiss", self._dismiss, disabled=not wrong)),
            *self._back_row())

    async def _pick(self, interaction: discord.Interaction):
        fid = int(interaction.data["values"][0])
        nickname, kid = next((row[1], row[2]) for row in self.rows if row[0] == fid)
        await interaction.response.send_modal(MemberStateModal(self, fid, nickname or str(fid), kid))

    async def _set_all(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BulkStateModal(self, self.wrong))

    async def _use_alliance(self, interaction: discord.Interaction):
        n, caught = await asyncio.to_thread(self.cog.assign_alliance_state_to_missing)
        await self.refresh(interaction, (
            f"{theme.verifiedIcon} Gave {count_text(n, 'member')} their alliance's state."
            + (f" Redeeming the codes {caught} of them missed." if caught else "")
            if n else f"{theme.infoIcon} Their alliances don't have a state yet either. "
                      "Give the alliances a state first."))

    async def _scan(self, interaction: discord.Interaction):
        if await asyncio.to_thread(budget_spent):
            notice = API_LIMIT_SCAN_NOW
        else:
            notice = _queue_result_text(self.cog.queue_kingdom_scan('now'), await api_available_async())
        await self.refresh(interaction, f"{theme.infoIcon} {notice}")

    async def _dismiss(self, interaction: discord.Interaction):
        await asyncio.to_thread(gsr.clear_state_mismatch_many, self.wrong)
        self.cog.logger.info(f"GiftOps: admin dismissed {len(self.wrong)} wrong-state warning(s)")
        await self.refresh(interaction, f"{theme.verifiedIcon} Dismissed {count_text(len(self.wrong), 'warning')}.")


class AllianceKingdomsView(_RowsView):
    """Each alliance's home state, auto-bind, and the multistate flag."""

    @staticmethod
    def status(row) -> str:
        if row["multistate"]:
            return "Multistate"
        return f"State {row['current_kid']}" if row["current_kid"] else "No state"

    @staticmethod
    def action(row):
        return "unmark" if row["multistate"] else "mark"

    async def build(self, notice: str = ""):
        if self.rows is None:
            self.rows = await asyncio.to_thread(gsr.survey_alliance_bindings)
            self.rows.sort(key=lambda r: (not r["multistate"], str(r["name"]).lower()))
        options = [discord.SelectOption(label=str(r["name"])[:100], value=str(r["alliance_id"]),
                                        description=f"{self.status(r)}. Pick to {self.action(r)} "
                                                    "as multistate")
                   for r in self.rows]
        self.show(
            *self._top(theme.allianceIcon, "Alliance States",
                       "Members without a state of their own use their alliance's state, and only players from "
                       "that state can join. A multistate alliance takes players from any state.", notice=notice),
            *([ui_v2.separator(), ui_v2.listing([f"**{r['name']}** · {self.status(r)}" for r in self.rows],
                                                "alliances", limit=1500)] if self.rows else []),
            *ui_v2.paged_select("Mark or unmark an alliance as multistate", options, self._pick, self.page, self._turn,
                                name="Alliances", empty="No alliances yet"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.chartIcon, "Missing States", "Give alliances the state most of their members are in",
                              ui_v2.button("Auto-bind", self._bind, disabled=not self.rows, style=PRIMARY)),
            ui_v2.note("To set a state by hand, pick the alliance under Alliances and use Home State."),
            *self._back_row())

    async def _pick(self, interaction: discord.Interaction):
        alliance_id = int(interaction.data["values"][0])
        currently = await asyncio.to_thread(gsr.is_multistate, alliance_id)
        await asyncio.to_thread(gsr.set_multistate, alliance_id, not currently)
        await self.refresh(interaction)

    async def _bind(self, interaction: discord.Interaction):
        result = await asyncio.to_thread(self.cog.bind_alliance_states)
        b, m = len(result["bound"]), len(result["multistate"])
        await self.refresh(interaction, (
            f"{theme.verifiedIcon} Gave {count_text(b, 'alliance')} a state and marked {m} as multistate."
            if b or m else f"{theme.infoIcon} No alliance had a clear majority to go by."))


class KingdomScanView(_StatesView):
    """The background state scan: on/off and the range of states it checks."""

    async def build(self, notice: str = ""):
        settings = await asyncio.to_thread(gsr.get_scan_settings)
        waiting, needing = await asyncio.to_thread(gsr.scan_counts)
        on = settings['enabled']
        source = "set by you" if settings['custom'] else "up to the highest state on file"
        notes = ["A full scan can take several hours per member."]
        if await api_available_async():
            notes.append("Player Sync's Auto Sync also fills in missing states.")
        self.show(
            *self._top(theme.searchIcon, "State Scan",
                       "Finds a member's state by trying state numbers until the gift code service accepts their ID. "
                       "Members it finds get the codes they missed.", notice=notice),
            ui_v2.text("\n".join([
                f"{theme.membersIcon} **Waiting:** {count_text(waiting, 'member')}",
                f"{theme.deniedIcon} **Not found:** {count_text(needing - waiting, 'member')}, "
                f"tried again after {gsr.SCAN_RETRY_DAYS} days",
                *_scan_lines(self.cog),
                *([f"{theme.infoIcon} {API_LIMIT_PROGRESS}"] if on and await asyncio.to_thread(budget_spent) else [])])),
            ui_v2.separator(),
            ui_v2.setting_row(theme.searchIcon, "Auto-scan", "Scan members who need a state whenever the bot is idle",
                              ui_v2.toggle_button(on, self._toggle)),
            ui_v2.setting_row(theme.stateIcon, "Range", f"States {settings['min']}-{settings['max']}, {source}",
                              ui_v2.button("Change", self._change_range, style=PRIMARY)),
            ui_v2.note(" ".join(notes)),
            *self._back_row())

    async def _toggle(self, interaction: discord.Interaction):
        on = not await asyncio.to_thread(gsr.scan_enabled)
        await asyncio.to_thread(gsr.set_scan_enabled, on)
        logger.info(f"GiftOps: admin turned the state auto-scan {'on' if on else 'off'}")
        await self.refresh(interaction, f"{theme.verifiedIcon} " + (
            "Auto-scan is on. It starts within 5 minutes once the bot is idle."
            if on else "Auto-scan is off. A running auto-scan stops at its next state check."))

    async def _change_range(self, interaction: discord.Interaction):
        settings = await asyncio.to_thread(gsr.get_scan_settings)
        await interaction.response.send_modal(ScanRangeModal(self, settings))


async def _still_allowed(interaction: discord.Interaction, view: _StatesView) -> bool:
    return (await require_global_admin(interaction, DENIAL)
            and await check_interaction_user(interaction, view.original_user_id))


class ScanRangeModal(discord.ui.Modal):
    """Lowest and highest state the scan checks."""

    def __init__(self, parent_view, settings):
        super().__init__(title="State Scan Range")
        self.parent_view = parent_view
        hint = "Leave both empty for 1 to the highest state on file"
        lo, hi = (str(settings['min']), str(settings['max'])) if settings['custom'] else (None, None)
        self.lo = discord.ui.TextInput(label="Lowest state", default=lo, placeholder=hint,
                                       required=False, max_length=5)
        self.hi = discord.ui.TextInput(label="Highest state", default=hi, placeholder=hint,
                                       required=False, max_length=5)
        self.add_item(self.lo)
        self.add_item(self.hi)

    async def on_submit(self, interaction: discord.Interaction):
        if not await _still_allowed(interaction, self.parent_view):
            return
        parsed = parse_scan_range(self.lo.value, self.hi.value)
        if isinstance(parsed, str):
            await interaction.response.send_message(f"{theme.deniedIcon} {parsed}", ephemeral=True)
            return
        if parsed is None:
            await asyncio.to_thread(gsr.clear_scan_range)
            logger.info("GiftOps: admin reset the state scan range to the default")
            await self.parent_view.refresh(
                interaction, f"{theme.verifiedIcon} The scan goes up to the highest state on file again.")
            return
        lo, hi = parsed
        await asyncio.to_thread(gsr.set_scan_range, lo, hi)
        logger.info(f"GiftOps: admin set the state scan range to {lo}-{hi}")
        await self.parent_view.refresh(interaction, f"{theme.verifiedIcon} The scan covers states {lo}-{hi}.")


class TransferCapModal(discord.ui.Modal):
    """The share of an alliance Auto-remove Transfers may drop at once; empty for no cap."""

    def __init__(self, parent_view, cap):
        super().__init__(title="Transfer Cap")
        self.parent_view = parent_view
        self.cap = discord.ui.TextInput(label="Most of an alliance removed at once (%)",
                                        default=str(cap) if cap else None,
                                        placeholder="Leave empty for no cap", required=False, max_length=2)
        self.add_item(self.cap)

    async def on_submit(self, interaction: discord.Interaction):
        if not await _still_allowed(interaction, self.parent_view):
            return
        cap = parse_transfer_cap(self.cap.value)
        if isinstance(cap, str):
            await interaction.response.send_message(f"{theme.deniedIcon} {cap}", ephemeral=True)
            return
        await asyncio.to_thread(gsr.set_transfer_cap, cap)
        logger.info(f"GiftOps: admin set the transfer cap to {_transfer_cap_text(cap)}")
        await self.parent_view.refresh(interaction, f"{theme.verifiedIcon} " + (
            f"Transfer cap set to {cap}%. When more of an alliance moves at once, they're kept and flagged."
            if cap else "No cap. Every transfer your API confirms is removed."))


class MemberStateModal(discord.ui.Modal):
    """Set one member's state by hand."""
    def __init__(self, parent_view, fid, nickname, current_kid):
        super().__init__(title="Set Member State")
        self.parent_view = parent_view
        self.fid = fid
        self.nickname = nickname
        self.state = discord.ui.TextInput(
            label=f"State for {str(nickname)[:30]}",
            placeholder="The state number the member is in now, e.g. 911",
            default=str(current_kid) if current_kid is not None else None,
            required=True, max_length=5,
        )
        self.add_item(self.state)

    async def on_submit(self, interaction: discord.Interaction):
        if not await _still_allowed(interaction, self.parent_view):
            return
        kid = parse_state(self.state.value)
        if kid is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} `{self.state.value.strip()}` isn't a state number. "
                f"Enter digits only, like `911`.",
                ephemeral=True)
            return
        from . import gift_redemption
        cog = self.parent_view.cog
        await asyncio.to_thread(gsr.set_user_kid, self.fid, kid)
        cog.logger.info(f"GiftOps: admin set state {kid} for FID {self.fid} ({self.nickname})")
        queued = gift_redemption.enqueue_member_redemption(cog, self.fid, self.nickname)
        await self.parent_view.refresh(interaction, f"{theme.verifiedIcon} " + (
            f"{self.nickname} is now in state {kid}. "
            + (f"Redeeming {count_text(queued, 'code')} they missed." if queued
               else "They already have every code.")))


class BulkStateModal(discord.ui.Modal):
    """Set one state on every listed member - for a batch that transferred together."""
    def __init__(self, parent_view, fids):
        super().__init__(title="Set State for All")
        self.parent_view = parent_view
        self.fids = fids
        self.state = discord.ui.TextInput(
            label=f"State for all {count_text(len(fids), 'member')}",
            placeholder="The state they're all in now, e.g. 911",
            required=True, max_length=5,
        )
        self.add_item(self.state)

    async def on_submit(self, interaction: discord.Interaction):
        if not await _still_allowed(interaction, self.parent_view):
            return
        from . import gift_redemption
        kid = parse_state(self.state.value)
        if kid is None:
            await interaction.response.send_message(
                f"{theme.deniedIcon} `{self.state.value.strip()}` isn't a state number. "
                f"Enter digits only, like `911`.",
                ephemeral=True)
            return
        cog = self.parent_view.cog
        await asyncio.to_thread(gsr.set_user_kid_many, self.fids, kid)
        caught = sum(1 for fid in self.fids if gift_redemption.enqueue_member_redemption(cog, fid))
        cog.logger.info(f"GiftOps: admin set state {kid} for {len(self.fids)} listed member(s)")
        await self.parent_view.refresh(interaction, f"{theme.verifiedIcon} " + (
            f"Set {count_text(len(self.fids), 'member')} to state {kid}."
            + (f" Catching up {caught} on missed codes." if caught else "")))
