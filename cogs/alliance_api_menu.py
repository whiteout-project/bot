"""Player Sync menu: set up the player-data API, test it, and run or schedule syncs."""
import asyncio
import io
import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import discord

from . import alliance_api_sync as sync, ui_v2
from .alliance_channels import channel_picker
from .bot_level_mapping import format_furnace_level
from .permission_handler import PermissionManager
from .pimp_my_bot import (check_interaction_user, confirm_timeout, count_text, menu_timeout, plural, report_failed_click,
                          require_global_admin, theme)

PRIMARY = discord.ButtonStyle.primary
logger = logging.getLogger('alliance')

FIELD_LABELS = {"name": "Name", "level": "Furnace level", "kingdom": "State", "power": "Power",
                "avatar": "Avatar picture",
                **{f"{troop}_tier": f"{troop.title()} tier" for troop in sync.TROOPS}}
FIELD_EXAMPLES = {"name": "player.nick_name", "level": "player.furnace_level",
                  "kingdom": "player.state", "power": "player.power", "avatar": "player.avatar_url",
                  **{f"{troop}_tier": f"troops.type={troop}.tier" for troop in sync.TROOPS}}
ROSTER_EXAMPLES = {"name": "nick_name", "level": "level", "kingdom": "kid", "power": "power",
                   "avatar": "avatar_url"}
QUEUE_TEXT = {
    'queued': "The sync is queued and starts shortly. You can follow it in Bot Health → Running Now.",
    'busy': "A sync is already running or waiting to start.",
    'unavailable': "The sync couldn't start because the bot's task queue isn't running. The bot log has the details.",
}
STATUS_HINTS = {
    **sync.KEY_ERRORS,
    404: "The API doesn't know this player ID. If it should, check the player path under Connection.",
    429: "The API asked the bot to slow down. Wait a minute and try again.",
}
KEY_CLEARED = "Since the API changed, the old key was removed. Add the key for the new API under API Key."
DENIAL = "Only global administrators can set up Player Sync."


def _done(text) -> str:
    return f"{theme.verifiedIcon} {text}"


def queue_result(status) -> str:
    icon = {'queued': theme.verifiedIcon, 'busy': theme.infoIcon}.get(status, theme.deniedIcon)
    return f"{icon} {QUEUE_TEXT[status]}"


async def open_player_sync(cog, interaction: discord.Interaction):
    if await require_global_admin(interaction, DENIAL):
        await PlayerSyncView(cog, interaction.user.id).refresh(interaction)


def _clip(value) -> str:
    return str(value).replace("`", "'")[:60]


def test_report(answer, profile) -> str:
    if answer.status == 0:
        return "The API didn't answer. Check the base URL, or try again in a bit."
    if answer.status == 202:
        return "The API is still looking up this player for the first time. Test again in a minute."
    if answer.status != 200:
        return f"The API answered with error {answer.status}. {STATUS_HINTS.get(answer.status, '')}".strip()
    if answer.payload is None:
        return sync.NOT_JSON
    lines = ["It worked. Here's what the bot read:"]
    for field, label in FIELD_LABELS.items():
        path = profile["fields"][field]
        if not path:
            lines.append(f"• {label}: skipped")
            continue
        raw = sync.extract(answer.payload, path)
        value = sync.convert(field, raw)
        if value is None:
            shown = "nothing found at this path"
        elif field == "level":
            shown = format_furnace_level(value)
        elif field == "power":
            shown = f"{value:,}"
        elif field == "avatar":
            lines.append(f"• {label}: {value}")
            continue
        else:
            shown = _clip(value)
        lines.append(f"• {label}: `{_clip(raw)}` → {shown}")
    return "\n".join(lines)


def _whole_number(text):
    text = (text or "").strip().replace(",", "")
    return int(text) if text.isdigit() else None


async def _store_profile(profile):
    found = sync.problems(profile)
    if found:
        return " ".join(found)
    await asyncio.to_thread(sync.save_setting, "profile", profile)
    return None


async def _save_profile(change):
    profile = await asyncio.to_thread(sync.load_setting, "profile")
    change(profile)
    return await _store_profile(profile)


def _outcome(error, done_text):
    return (error, None) if error else (None, _done(done_text))


def _host(url) -> str:
    return urlparse(url or "").netloc.lower()


async def _clear_key_if_site_changed(old_url, new_url) -> bool:
    old_host = _host(old_url)
    if not old_host or old_host == _host(new_url) or not await asyncio.to_thread(sync.load_setting, "key"):
        return False
    await asyncio.to_thread(sync.save_setting, "key", "")
    logger.info("Player Sync: API key cleared because the API changed")
    return True


class _SyncView(ui_v2.GlobalAdminLayout):
    """Shared plumbing: load and show in place, open another screen, Back."""
    denial_text = DENIAL
    guild = None

    def __init__(self, cog, user_id: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.page = 0

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self.guild = interaction.guild
        await self.build(notice)
        await self.display(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    def _open(self, view_class):
        async def callback(interaction: discord.Interaction):
            await view_class(self.cog, self.original_user_id).refresh(interaction)
        return callback

    def _opens_form(self, modal_class):
        """A button callback that opens a form with the saved setup filled in."""
        async def callback(interaction: discord.Interaction):
            profile = await asyncio.to_thread(sync.load_setting, "profile")
            await interaction.response.send_modal(modal_class(self, profile))
        return callback

    def _top(self, icon: str, title: str, *lines: str, notice: str = "") -> list:
        return [ui_v2.header(icon, title), ui_v2.text("\n".join(lines)), *([ui_v2.text(notice)] if notice else [])]

    def _back_row(self, back) -> list:
        return [ui_v2.separator(), ui_v2.row(ui_v2.button("Back", back, emoji=theme.backIcon))]


def _hub_state():
    state = sync.load_settings("profile", "enabled", "interval", "key", "last_run", "budget", "tags", "troop_interval")
    return {
        **state,
        "rosters": sync.roster_targets(),
        "usage": sync.load_usage(),
        "missing": sync.missing_for_sync(state["profile"]),
        "key": sync.mask_key(state["key"]),
        "used": sync.used_today(state["budget"], sync.utc_today()),
    }


def _finished_at(last_run) -> str:
    try:
        return f"<t:{int(datetime.fromisoformat(last_run.get('finished_at', '')).timestamp())}:R>"
    except (TypeError, ValueError):
        return "Unknown time"


def _last_run_line(last_run) -> str:
    if not last_run:
        return "Hasn't run yet"
    scope = last_run.get('scope', 'All alliances')
    scope = "all alliances" if scope == "All alliances" else scope
    line = (f"{_finished_at(last_run)} for {scope}. Checked {count_text(last_run.get('checked', 0), 'member')}, "
            f"found {count_text(last_run.get('changes', 0), 'change')}.")
    stopped = last_run.get("stopped")
    return f"{line} {stopped}" if stopped else line


def _turned_on_text(last_queued, interval_hours) -> str:
    if sync.is_due(datetime.now(timezone.utc), last_queued, interval_hours):
        return "Automatic sync is on. The first sync starts within 5 minutes."
    return f"Automatic sync is on. The next sync runs {_next_run(last_queued, interval_hours)}."


def _job_line(job, active) -> list:
    if not job:
        return []
    return [f"{theme.processingIcon} **{active if job.get('status') == 'active' else 'Waiting to start'}**"]


def _next_run(last, hours) -> str:
    if sync.is_due(datetime.now(timezone.utc), last, hours):
        return "within 5 minutes"
    return f"<t:{int((last + timedelta(hours=hours)).timestamp())}:R>"


def _schedule_text(hours) -> str:
    return sync.every_text(hours).capitalize() if hours else "Off"


def _troop_status(profile, hours, rosters) -> str:
    if not sync.tracks_troops(profile):
        return "Off, the API fields for troop tiers aren't set"
    if not sync.roster_ready(profile) or not rosters:
        return "Updated with every sync"
    return _schedule_text(hours)


def _roster_status(profile, tags) -> str:
    if not sync.roster_ready(profile):
        return "Off"
    return f"On for {count_text(len(tags), 'alliance')}" if tags else "Ready, add an alliance tag to use it"


def _fields_text(profile) -> str:
    chosen = [label for field, label in FIELD_LABELS.items()
              if profile["fields"][field] and field not in sync.TROOP_COLUMNS]
    if sync.tracks_troops(profile):
        chosen.append("Troops")
    return sync.and_list(chosen) if chosen else "None yet"


class PlayerSyncView(_SyncView):
    async def build(self, notice: str = ""):
        state = await asyncio.to_thread(_hub_state)
        profile, last_run, on = state["profile"], state["last_run"], state["enabled"]
        ready = not state["missing"]
        facts = [f"{theme.timeIcon} **Last run:** {_last_run_line(last_run)}"]
        if last_run.get("error"):
            facts.append(f"{theme.deniedIcon} **Last error:** {last_run['error']}")
        facts.append(f"{theme.chartIcon} **Requests today:** {state['used']} of {profile['per_day']}")
        facts += _job_line(self.cog.sync_job(), "Syncing")
        facts += [f"{theme.warnIcon} {warning}" for warning in state["usage"].warnings(sync.SYNC)]
        self.show(
            *self._top(theme.retryIcon, "Player Sync",
                       "Keeps names, furnace levels, states, power, pictures and troop tiers up to date.", notice=notice),
            ui_v2.text("\n".join(facts)),
            ui_v2.row(ui_v2.button("Sync Now", self._sync_now, style=PRIMARY, emoji=theme.retryIcon, disabled=not ready),
                      ui_v2.button("Sync One Alliance", self._sync_one, style=PRIMARY, emoji=theme.allianceIcon,
                                   disabled=not ready)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.retryIcon, "Auto Sync", "Sync all alliances on a schedule",
                              ui_v2.button("On" if on else "Off", self._toggle, disabled=not ready and not on,
                                           style=discord.ButtonStyle.success if on else discord.ButtonStyle.secondary)),
            ui_v2.setting_row(theme.timeIcon, "Interval", f"Auto Sync runs {sync.every_text(state['interval'])}",
                              ui_v2.button("Change", self._change_interval, style=PRIMARY)),
            ui_v2.open_row(theme.announceIcon, "Sync Log", "Where and how results are posted", self._open(ChannelsView)),
            ui_v2.open_row(theme.trainingIcon, "Troop Tiers",
                           _troop_status(profile, state['troop_interval'], state['rosters']), self._open(TroopTiersView)),
            ui_v2.open_row(theme.settingsIcon, "API Setup",
                           "Ready" if ready else f"Still needs {sync.and_list(state['missing'])}", self._open(ApiSetupView)),
            *self._back_row(self._back))

    async def _toggle(self, interaction):
        on = not await asyncio.to_thread(sync.load_setting, "enabled")
        await asyncio.to_thread(sync.save_setting, "enabled", on)
        logger.info(f"Player Sync: admin turned automatic sync {'on' if on else 'off'}")
        if on:
            state = await asyncio.to_thread(sync.load_settings, "last_queued", "interval")
            text = _turned_on_text(state["last_queued"], state["interval"])
        else:
            text = "Automatic sync is off. A sync that's already running will still finish."
        await self.refresh(interaction, _done(text))

    async def _sync_now(self, interaction):
        await self.refresh(interaction, queue_result(self.cog.queue_sync()))

    async def _sync_one(self, interaction):
        await AlliancePickView(self, "Sync One Alliance", "Pick an alliance to sync", PermissionManager.list_alliances,
                               self.cog.queue_sync).refresh(interaction)

    async def _change_interval(self, interaction):
        hours = await asyncio.to_thread(sync.load_setting, "interval")
        await interaction.response.send_modal(ScheduleModal(self, sync.SYNC, hours))

    async def _back(self, interaction):
        await self.cog.bot.get_cog("MainMenu").show_alliance_management(interaction)


class ApiSetupView(_SyncView):
    """The connection to the player-data API."""

    async def build(self, notice: str = ""):
        state = await asyncio.to_thread(_hub_state)
        profile, missing = state["profile"], state["missing"]
        ready = not missing
        self.show(
            *self._top(theme.settingsIcon, "API Setup",
                       "Player Sync reads from a player-data API that you have access to.",
                       f"{theme.verifiedIcon} Ready to sync" if ready
                       else f"{theme.warnIcon} Still needs {sync.and_list(missing)}", notice=notice),
            ui_v2.separator(),
            ui_v2.setting_row(theme.globeIcon, "Connection", profile["base_url"] or "The API's address and player path",
                              ui_v2.button("Change", self._opens_form(ConnectionModal), style=PRIMARY)),
            ui_v2.setting_row(theme.shieldIcon, "API Key", state["key"] if state["key"] != "not set" else "Not added yet",
                              ui_v2.button("Change", self._opens_form(KeyModal), style=PRIMARY)),
            ui_v2.open_row(theme.editListIcon, "Fields", _fields_text(profile), self._open(FieldPickView)),
            ui_v2.open_row(theme.membersIcon, "Roster", f"Read a whole alliance in one request. "
                                                        f"{_roster_status(profile, state['tags'])}", self._open(RosterView)),
            ui_v2.setting_row(theme.chartIcon, "Request Limits",
                              f"Up to {profile['per_minute']} a minute and {profile['per_day']} a day",
                              ui_v2.button("Change", self._opens_form(LimitsModal), style=PRIMARY)),
            ui_v2.setting_row(theme.magnifyingIcon, "Test", "Look up one player to check the setup",
                              ui_v2.button("Test", self._opens_form(TestModal), disabled=not ready, style=PRIMARY)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._open(PlayerSyncView), emoji=theme.backIcon),
                      ui_v2.button("Import Setup", self._opens_form(ImportModal), emoji=theme.importIcon),
                      ui_v2.button("Export Setup", self._export, emoji=theme.exportIcon)),
            ui_v2.note("Setup files leave out your API key. Bot backups include it, so keep those private."))

    async def _export(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        file = discord.File(io.BytesIO(sync.export_profile(profile).encode("utf-8")), filename="api-profile.json")
        await ui_v2.tell(interaction, f"{theme.exportIcon} Here's your setup file. It's safe to share, since your "
                                      "API key stays out of it.", file=file)


class AlliancePickView(_SyncView):
    """Pick one alliance to sync or check. Goes back to the screen it came from."""

    def __init__(self, view: _SyncView, title: str, prompt: str, load, queue):
        super().__init__(view.cog, view.original_user_id)
        self.view, self.title, self.prompt, self.load, self.queue = view, title, prompt, load, queue

    async def build(self, notice: str = ""):
        options = [discord.SelectOption(label=name[:100], value=str(alliance_id))
                   for alliance_id, name in await asyncio.to_thread(self.load)]
        self.show(ui_v2.header(theme.allianceIcon, self.title),
                  *ui_v2.paged_select(self.prompt, options, self._pick, self.page, self._turn, name="Alliances",
                                      empty="No alliances yet"),
                  *self._back_row(self.view.refresh))

    async def _pick(self, interaction):
        await self.view.refresh(interaction, queue_result(self.queue(int(interaction.data["values"][0]))))


def _channels_state():
    state = sync.load_settings("keep", "keep_minutes")
    return {**state, "alliances": PermissionManager.list_alliances(), "channels": sync.sync_channels()}


KEEP_LABELS = {sync.KEEP_ALL: "All", sync.KEEP_CHANGES: "Changes", sync.KEEP_NONE: "None"}


def _keep_text(mode, minutes) -> str:
    if mode == sync.KEEP_ALL:
        return "All results stay in the channel"
    if mode == sync.KEEP_CHANGES:
        return f"Changes stay, other results are deleted after {count_text(minutes, 'minute')}"
    return f"Every result is deleted after {count_text(minutes, 'minute')}"


def _next_keep(mode) -> str:
    modes = list(sync.KEEP_STORED)
    return modes[(modes.index(mode) + 1) % len(modes)]


class ChannelsView(_SyncView):
    """The Sync Log channel of each alliance, and how long results stay there."""

    def __init__(self, cog, user_id, alliance_id=None):
        super().__init__(cog, user_id)
        self.alliance_id = alliance_id

    def _picked_blocks(self, name, channel_id) -> list:
        channel = self.guild.get_channel(channel_id) if self.guild and channel_id else None
        return [ui_v2.setting_row(theme.announceIcon, name, f"<#{channel_id}>" if channel_id else "No channel yet",
                                  ui_v2.button("Remove", self._remove, disabled=not channel_id)),
                channel_picker(channel, self._set_channel)]

    async def build(self, notice: str = ""):
        state = await asyncio.to_thread(_channels_state)
        alliances, channels = state["alliances"], state["channels"]
        self.names = dict(alliances)
        if len(alliances) == 1:
            self.alliance_id = alliances[0][0]
        mode, minutes = state["keep"], state["keep_minutes"]
        blocks = []
        if len(alliances) != 1:
            chosen = [f"**{name}** · <#{channels[str(aid)]}>" for aid, name in alliances if channels.get(str(aid))]
            if chosen:
                blocks.append(ui_v2.listing(chosen, "alliances", limit=1500))
            blocks += ui_v2.paged_select(
                "Pick an alliance to set its channel",
                [discord.SelectOption(label=name[:100], value=str(aid), default=aid == self.alliance_id,
                                      emoji=theme.verifiedIcon if channels.get(str(aid)) and theme.verifiedIcon else None)
                 for aid, name in alliances],
                self._pick, self.page, self._turn, name="Alliances", empty="No alliances yet")
        if self.alliance_id in self.names:
            blocks += self._picked_blocks(self.names[self.alliance_id], channels.get(str(self.alliance_id)))
        self.show(
            *self._top(theme.announceIcon, "Sync Log",
                       "A sync posts its progress and results in the alliance's channel.", notice=notice),
            ui_v2.separator(), *blocks, ui_v2.separator(),
            ui_v2.setting_row(theme.documentIcon, "Keep Results", _keep_text(mode, minutes),
                              ui_v2.button(KEEP_LABELS[mode], self._next_keep, style=PRIMARY)),
            *([] if mode == sync.KEEP_ALL else [ui_v2.setting_row(
                theme.timeIcon, "Delete After", "How long the other results stay",
                ui_v2.button(count_text(minutes, "minute"), self._delete_after, style=PRIMARY))]),
            *self._back_row(self._open(PlayerSyncView)))

    async def _pick(self, interaction):
        self.alliance_id = int(interaction.data["values"][0])
        await self.refresh(interaction)

    async def _set_channel(self, interaction):
        channel_id = int(interaction.data["values"][0])
        await asyncio.to_thread(sync.set_sync_channel, self.alliance_id, channel_id)
        logger.info(f"Player Sync: Sync Log for alliance {self.alliance_id} set to channel {channel_id}")
        await self.refresh(interaction, _done(f"Results for {self.names[self.alliance_id]} go to <#{channel_id}>."))

    async def _remove(self, interaction):
        await asyncio.to_thread(sync.clear_sync_channel, self.alliance_id)
        logger.info(f"Player Sync: Sync Log for alliance {self.alliance_id} cleared")
        await self.refresh(interaction, _done(f"Results for {self.names[self.alliance_id]} are no longer posted."))

    async def _next_keep(self, interaction):
        mode = _next_keep(await asyncio.to_thread(sync.load_setting, "keep"))
        await asyncio.to_thread(sync.save_setting, "keep", mode)
        await self.refresh(interaction)

    async def _delete_after(self, interaction):
        minutes = await asyncio.to_thread(sync.load_setting, "keep_minutes")
        await interaction.response.send_modal(DeleteAfterModal(self, minutes))


FIELDS_HELP = ("Each value has a path in the API's answer, with dots between the steps. "
               "In `{\"player\": {\"nick_name\": \"Ann\"}}` the name is at `player.nick_name`.\n"
               "-# Use a number to pick from a list, like `heroes.0.name`, or `key=value` to pick the entry that "
               "matches, like `troops.type=infantry.tier`.")


def _path_lines(paths, fields) -> str:
    return "\n".join(f"**{FIELD_LABELS[field]}:** " + (f"`{paths[field]}`" if paths[field] else "skipped")
                     for field in fields)


def _field_select(prompt, paths, fields, callback) -> discord.ui.ActionRow:
    return ui_v2.select(prompt, [discord.SelectOption(label=FIELD_LABELS[field], value=field,
                                                      description=(paths[field] or "Skipped")[:100])
                                 for field in fields], callback)


class FieldPickView(_SyncView):
    async def build(self, notice: str = ""):
        paths = (await asyncio.to_thread(sync.load_setting, "profile"))["fields"]
        self.show(
            *self._top(theme.editListIcon, "Fields", FIELDS_HELP, notice=notice), ui_v2.separator(),
            ui_v2.text(_path_lines(paths, FIELD_LABELS)),
            _field_select("Pick a field to change its path", paths, FIELD_LABELS, self._pick),
            *self._back_row(self._open(ApiSetupView)))

    async def _pick(self, interaction):
        field = interaction.data["values"][0]
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(FieldPathModal(self, field, profile["fields"][field]))


def _roster_state():
    return {**sync.load_settings("profile", "tags"), "alliances": PermissionManager.list_alliances(),
            "kingdoms": sync.alliance_kingdoms()}


def _tag_line(name, tag, kingdom) -> str:
    if not tag:
        return f"**{name}:** no tag, members are looked up one by one"
    if kingdom is None:
        return f"**{name}:** `{tag}`, but needs its state set under Member States, then Alliance States"
    return f"**{name}:** `{tag}` in State {kingdom}"


ROSTER_HELP = ("Some APIs return a whole alliance in one request. Members are then read from that roster first, "
               "which saves most of your daily requests. It needs the roster path, the fields and each alliance's tag.")


class RosterView(_SyncView):
    async def build(self, notice: str = ""):
        state = await asyncio.to_thread(_roster_state)
        profile, tags, alliances = state["profile"], state["tags"], state["alliances"]
        self.names = {str(aid): name for aid, name in alliances}
        missing = sync.missing_for_roster(profile)
        paths = profile["roster_fields"]
        status = (f"{theme.warnIcon} Still needs {sync.and_list(missing)}" if missing else f"{theme.verifiedIcon} Ready")
        self.show(
            *self._top(theme.membersIcon, "Roster", ROSTER_HELP, status, notice=notice), ui_v2.separator(),
            ui_v2.setting_row(theme.globeIcon, "Roster Paths", profile["roster_path"] or "Where the roster is and how to "
                              "find members in it", ui_v2.button("Change", self._opens_form(RosterPathModal), style=PRIMARY)),
            ui_v2.text(_path_lines(paths, sync.ROSTER_FIELDS)),
            _field_select("Pick a member field to change its path", paths, sync.ROSTER_FIELDS, self._pick_field),
            ui_v2.separator(),
            *([ui_v2.listing([_tag_line(name, tags.get(str(aid)), state["kingdoms"].get(str(aid)))
                              for aid, name in alliances], "alliances", limit=1200)] if alliances else []),
            *ui_v2.paged_select("Pick an alliance to set its tag", [
                discord.SelectOption(label=name[:100], value=str(aid),
                                     description=f"Tag: {tags.get(str(aid), 'none')}"[:100])
                for aid, name in alliances], self._pick_alliance, self.page, self._turn, name="Alliances",
                empty="No alliances yet"),
            *([ui_v2.note("Rosters leave out troop tiers. Player Sync's Troop Tiers screen sets when they're checked.")]
              if sync.tracks_troops(profile) else []),
            *self._back_row(self._open(ApiSetupView)))

    async def _pick_field(self, interaction):
        field = interaction.data["values"][0]
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(
            FieldPathModal(self, field, profile["roster_fields"][field], "roster_fields"))

    async def _pick_alliance(self, interaction):
        alliance_id = interaction.data["values"][0]
        tags = await asyncio.to_thread(sync.load_setting, "tags")
        await interaction.response.send_modal(TagModal(self, alliance_id, self.names[alliance_id], tags.get(alliance_id)))


SCHEDULE_PRESETS = (("Off", 0), ("Every day", 24), ("Every 3 days", 72), ("Every week", 168),
                    ("Every 2 weeks", 336), ("Every 30 days", 720))
CUSTOM = "custom"
TROOP_HELP = ("Alliances with a roster tag are read in one request, which leaves out troop tiers. "
              "Troop checks look those members up one by one, on their own schedule.")
TROOPS_NEED_FIELDS = "Add the troop tier paths under API Setup, then Fields, and choose here when they're checked."
TROOPS_WITH_SYNC = ("None of your alliances has a roster tag, so every sync already updates troop tiers "
                    "and you don't need troop checks.")


def _roster_alliances() -> list:
    """[(alliance id, name)] of alliances read by roster."""
    rosters = sync.roster_targets()
    return [(str(aid), name) for aid, name in PermissionManager.list_alliances() if str(aid) in rosters]


def _troop_state():
    state = sync.load_settings("profile", "troop_interval", "troop_alliances", "troop_queued", "troops_checked",
                               "troop_last")
    names = dict(_roster_alliances())
    rosters = list(names)
    picked = [alliance for alliance in rosters if alliance in state["troop_alliances"]] or rosters
    return {**state, "usage": sync.load_usage(), "names": names, "rosters": rosters, "picked": picked}


def _alliances_text(picked, rosters, names) -> str:
    if len(rosters) == 1:
        return names[rosters[0]]
    if len(picked) == len(rosters):
        return f"All {len(rosters)} with a roster tag"
    if len(picked) > 5:
        return f"{len(picked)} of {len(rosters)} with a roster tag"
    return f"{sync.and_list([names[alliance] for alliance in picked])} ({len(picked)} of {len(rosters)} with a roster tag)"


def _daily_text(usage) -> str:
    parts = [f"`{usage.daily(sync.TROOP_CHECK):,}` for troop checks"]
    if usage.daily(sync.SYNC):
        parts.append(f"`{usage.daily(sync.SYNC):,}` for Auto Sync")
    return f"About {' and '.join(parts)}, of your `{usage.per_day:,}` limit"


class TroopTiersView(_SyncView):
    async def build(self, notice: str = ""):
        state = await asyncio.to_thread(_troop_state)
        top = self._top(theme.trainingIcon, "Troop Tiers", TROOP_HELP, notice=notice)
        back = self._back_row(self._open(PlayerSyncView))
        if not sync.troop_checks_needed(state["profile"]) or not state["rosters"]:
            missing = TROOPS_WITH_SYNC if sync.tracks_troops(state["profile"]) else TROOPS_NEED_FIELDS
            self.show(*top, ui_v2.separator(), ui_v2.text(f"{theme.infoIcon} {missing}"), *back)
            return
        hours, picked = state["troop_interval"], state["picked"]
        schedule = [discord.SelectOption(label=label, value=str(value), default=value == hours)
                    for label, value in SCHEDULE_PRESETS]
        if hours not in dict(map(reversed, SCHEDULE_PRESETS)):
            schedule.append(discord.SelectOption(label=_schedule_text(hours), value=str(hours), default=True))
        schedule.append(discord.SelectOption(label="Custom...", value=CUSTOM, description="Type your own, like 2d5h"))
        self.options = [discord.SelectOption(label=state["names"][alliance][:100], value=alliance,
                                             default=alliance in picked) for alliance in state["rosters"]]
        self.picked = picked
        self.show(
            *top, ui_v2.separator(), ui_v2.text("\n".join(self._status_lines(state, state["usage"], hours))),
            ui_v2.row(ui_v2.button("Check Now", self._check_now, style=PRIMARY, emoji=theme.retryIcon),
                      ui_v2.button("Check One Alliance", self._check_one, style=PRIMARY, emoji=theme.allianceIcon)),
            ui_v2.separator(), ui_v2.text(f"{theme.timeIcon} **Schedule**"),
            ui_v2.select("Pick a schedule", schedule, self._pick_schedule),
            ui_v2.text(f"{theme.allianceIcon} **Alliances to check**"),
            *ui_v2.paged_select("All alliances with a roster tag", self.options, self._pick_alliances, self.page,
                                self._turn, name="Alliances", multi=True),
            ui_v2.note("New members get their troop tiers when they're added."), *back)

    def _status_lines(self, state, usage, hours) -> list:
        lines = [
            f"{theme.allianceIcon} **Alliances:** {_alliances_text(state['picked'], state['rosters'], state['names'])}",
            f"{theme.chartIcon} **Each check:** `{usage.troop_requests:,}` {plural(usage.troop_requests, 'request')}, "
            f"about {sync.duration_text(usage.seconds(sync.TROOP_CHECK))}",
            f"{theme.chartIcon} **Requests a day:** {_daily_text(usage)}",
            f"{theme.timeIcon} **Last check:** {_last_run_line(state['troop_last'])}",
        ]
        if hours:
            lines.append(f"{theme.timeIcon} **Next check:** {_next_run(sync.troop_last_queued(state), hours)}")
        lines += _job_line(self.cog.sync_job(), "Running")
        return lines + [f"{theme.warnIcon} {warning}" for warning in usage.warnings(sync.TROOP_CHECK)]

    async def _pick_schedule(self, interaction):
        value = interaction.data["values"][0]
        if value == CUSTOM:
            hours = await asyncio.to_thread(sync.load_setting, "troop_interval")
            await interaction.response.send_modal(ScheduleModal(self, sync.TROOP_CHECK, hours))
            return
        await apply_schedule(interaction, self, sync.TROOP_CHECK, int(value))

    async def _pick_alliances(self, interaction):
        picked = ui_v2.repick(self.options, self.page, interaction.data["values"], self.picked)
        rosters = {option.value for option in self.options}
        await asyncio.to_thread(sync.save_setting, "troop_alliances", [] if rosters <= set(picked) else picked)
        logger.info(f"Player Sync: troop checks now include alliances {picked}")
        await self.refresh(interaction)

    async def _check_now(self, interaction):
        await self.refresh(interaction, queue_result(self.cog.queue_troop_check()))

    async def _check_one(self, interaction):
        await AlliancePickView(self, "Check One Alliance", "Pick an alliance to check", _roster_alliances,
                               self.cog.queue_troop_check).refresh(interaction)


class _SyncModal(discord.ui.Modal):
    """A form that saves something, then shows the screen it was opened from again."""
    slow = False

    def __init__(self, view: _SyncView, title: str):
        super().__init__(title=title)
        self.view = view

    async def _allowed(self, interaction) -> bool:
        return (await require_global_admin(interaction, DENIAL)
                and await check_interaction_user(interaction, self.view.original_user_id))

    async def on_submit(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        if self.slow:
            await interaction.response.defer()
        error, done = await self.apply()
        if error:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {error}")
            return
        await self.view.refresh(interaction, done)

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        await report_failed_click(interaction, type(self).__name__, error)


def _text_input(label, default=None, placeholder=None, max_length=200, style=discord.TextStyle.short):
    return discord.ui.TextInput(label=label, default=default or None, placeholder=placeholder,
                                required=False, max_length=max_length, style=style)


class ConnectionModal(_SyncModal):
    def __init__(self, view, profile):
        super().__init__(view, "Connection")
        self.base_url = _text_input("Base URL", profile["base_url"], "https://api.example.com")
        self.player_path = _text_input("Player path ({id} = player ID)", profile["player_path"],
                                       "/v1/players/{id}")
        self.add_item(self.base_url)
        self.add_item(self.player_path)

    async def apply(self):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        old_url = profile["base_url"]
        profile.update(base_url=self.base_url.value.strip(), player_path=self.player_path.value.strip())
        error = await _store_profile(profile)
        if error:
            return error, None
        if await _clear_key_if_site_changed(old_url, self.base_url.value.strip()):
            return None, f"{theme.infoIcon} Connection saved. {KEY_CLEARED}"
        return None, _done("Connection saved.")


class KeyModal(_SyncModal):
    def __init__(self, view, profile):
        super().__init__(view, "API Key")
        self.header = _text_input("Header name", profile["auth_header"], "Authorization or X-Api-Key", 60)
        self.key = _text_input("Key (include Bearer if the API needs it)", None,
                               "Leave empty to keep your current key", 500)
        self.add_item(self.header)
        self.add_item(self.key)

    async def apply(self):
        error = await _save_profile(lambda p: p.update(auth_header=self.header.value.strip()))
        if error:
            return error, None
        if self.key.value.strip():
            await asyncio.to_thread(sync.save_setting, "key", self.key.value)
            logger.info("Player Sync: admin changed the API key")
            return None, _done("API key saved.")
        return None, _done("Header saved. Your key stays the same.")


class LimitsModal(_SyncModal):
    def __init__(self, view, profile):
        super().__init__(view, "Request Limits")
        self.per_minute = _text_input("Requests per minute", str(profile["per_minute"]), "30", 4)
        self.per_day = _text_input("Requests per day", str(profile["per_day"]), "1000", 7)
        self.add_item(self.per_minute)
        self.add_item(self.per_day)

    async def apply(self):
        per_minute, per_day = _whole_number(self.per_minute.value), _whole_number(self.per_day.value)
        error = await _save_profile(lambda p: p.update(per_minute=per_minute, per_day=per_day))
        return _outcome(error, f"Saved. The bot will make up to {per_minute} requests a minute and {per_day} a day.")


class DeleteAfterModal(_SyncModal):
    def __init__(self, view, minutes):
        super().__init__(view, "Delete After")
        self.minutes = _text_input(f"Minutes before deleting ({sync.KEEP_MINUTES_MIN} to {sync.KEEP_MINUTES_MAX})",
                                   str(minutes), "5", 4)
        self.add_item(self.minutes)

    async def apply(self):
        minutes = _whole_number(self.minutes.value)
        try:
            await asyncio.to_thread(sync.save_setting, "keep_minutes", minutes if minutes is not None else -1)
        except ValueError:
            return (f"Enter a whole number of minutes from {sync.KEEP_MINUTES_MIN} to {sync.KEEP_MINUTES_MAX}.", None)
        return None, _done(f"Results are deleted after {count_text(minutes, 'minute')}.")


class FieldPathModal(_SyncModal):
    EXAMPLES = {"fields": FIELD_EXAMPLES, "roster_fields": ROSTER_EXAMPLES}

    def __init__(self, view, field, current, group="fields"):
        super().__init__(view, f"{FIELD_LABELS[field]} Path")
        self.field, self.group = field, group
        self.path = _text_input(f"{FIELD_LABELS[field]} path (leave empty to skip)", current,
                                self.EXAMPLES[group][field])
        self.add_item(self.path)

    async def apply(self):
        path = self.path.value.strip()
        done = (f"{FIELD_LABELS[self.field]} path saved." if path
                else f"{FIELD_LABELS[self.field]} will be skipped.")
        return _outcome(await _save_profile(lambda p: p[self.group].update({self.field: path})), done)


class RosterPathModal(_SyncModal):
    def __init__(self, view, profile):
        super().__init__(view, "Roster")
        self.roster_path = _text_input("Roster path ({kingdom} and {tag})", profile["roster_path"],
                                       "/v1/alliances/{kingdom}/{tag}")
        self.roster_list = _text_input("Member list path", profile["roster_list"], "members")
        self.roster_id = _text_input("Player ID path (inside each member)", profile["roster_id"], "id")
        for item in (self.roster_path, self.roster_list, self.roster_id):
            self.add_item(item)

    async def apply(self):
        values = {"roster_path": self.roster_path.value.strip(), "roster_list": self.roster_list.value.strip(),
                  "roster_id": self.roster_id.value.strip()}
        return _outcome(await _save_profile(lambda p: p.update(values)), "Roster paths saved.")


class TagModal(_SyncModal):
    def __init__(self, view, alliance_id, name, current):
        super().__init__(view, f"Tag for {name}"[:45])
        self.alliance_id, self.name = alliance_id, name
        self.tag = _text_input("Alliance tag, as shown in the game", current,
                               "Leave empty to look members up one by one", 20)
        self.add_item(self.tag)

    async def apply(self):
        tag = self.tag.value.strip()
        await asyncio.to_thread(sync.save_tag, self.alliance_id, tag)
        return None, _done(f"Tag for {self.name} saved." if tag else f"{self.name} has no tag.")


class ImportModal(_SyncModal):
    slow = True

    def __init__(self, view, profile):
        super().__init__(view, "Import Setup")
        self.file = discord.ui.FileUpload(min_values=1, max_values=1)
        self.add_item(discord.ui.Label(text="Setup file", component=self.file,
                                       description="An api-profile.json file saved with Export Setup"))

    async def apply(self):
        content = (await self.file.values[0].read()).decode("utf-8-sig", errors="replace")
        profile, error = sync.import_profile(content)
        if error:
            return error, None
        old_url = (await asyncio.to_thread(sync.load_setting, "profile"))["base_url"]
        await asyncio.to_thread(sync.save_setting, "profile", profile)
        logger.info("Player Sync: admin imported a setup")
        if await _clear_key_if_site_changed(old_url, profile["base_url"]):
            return None, f"{theme.infoIcon} Setup imported. {KEY_CLEARED}"
        return None, _done("Setup imported. Add your API key, then use Test.")


class TestModal(_SyncModal):
    slow = True

    def __init__(self, view, profile):
        super().__init__(view, "Test One Player")
        self.fid = _text_input("Player ID", None, "A member's in-game ID", 12)
        self.add_item(self.fid)

    async def apply(self):
        fid = _whole_number(self.fid.value)
        if fid is None:
            return "Player IDs are numbers only. Please try again.", None
        profile, key = await asyncio.to_thread(sync.load_connection)
        await asyncio.to_thread(sync.take_request, sync.utc_today())
        answer = await sync.fetch_player(self.view.cog.session(), profile, key, fid)
        if answer.status == 202:
            icon = theme.infoIcon
        elif answer.status == 200 and answer.payload is not None:
            icon = theme.verifiedIcon
        else:
            icon = theme.deniedIcon
        return None, f"{icon} Test with player `{fid}`:\n{test_report(answer, profile)}"


# --- Schedules: typed intervals, checked against the API limits before saving ----------

SCHEDULE_FORMAT = (f"Type the time in days and hours, like `12h`, `3d` or `2d5h`. "
                   f"It can be 1 hour to {sync.INTERVAL_MAX_HOURS // 24} days.")
SCHEDULE_SETTINGS = {sync.SYNC: "interval", sync.TROOP_CHECK: "troop_interval"}


def _schedule_saved_text(kind, hours) -> str:
    if kind == sync.SYNC:
        return f"Automatic syncs run {sync.every_text(hours)}."
    return f"Troop tiers are checked {sync.every_text(hours)}." if hours else "Troop checks are off."


async def apply_schedule(interaction, view: _SyncView, kind, hours):
    """Saves the schedule and shows the menu again, or asks first when it costs too much."""
    usage = (await asyncio.to_thread(sync.load_usage)).with_hours(kind, hours)
    if usage.warnings(kind):
        await ScheduleConfirmPage(view, kind, usage).display(interaction)
    else:
        await _save_schedule(interaction, view, kind, hours)


async def _save_schedule(interaction, view: _SyncView, kind, hours):
    await asyncio.to_thread(sync.save_setting, SCHEDULE_SETTINGS[kind], hours)
    logger.info(f"Player Sync: admin set the {kind} schedule to {hours} hours")
    await view.refresh(interaction, _done(_schedule_saved_text(kind, hours)))


class ScheduleModal(_SyncModal):
    def __init__(self, view, kind, hours):
        super().__init__(view, "Sync Interval" if kind == sync.SYNC else "Troop Check Schedule")
        self.kind = kind
        label = "Time between syncs" if kind == sync.SYNC else "Time between troop checks"
        self.when = _text_input(label, sync.short_hours(hours) if hours else None, "Like 12h, 3d or 2d5h", 20)
        self.add_item(self.when)

    async def on_submit(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        hours = sync.parse_hours(self.when.value)
        if hours is None or not sync.INTERVAL_MIN_HOURS <= hours <= sync.INTERVAL_MAX_HOURS:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {SCHEDULE_FORMAT}")
            return
        await apply_schedule(interaction, self.view, self.kind, hours)


class ScheduleConfirmPage(ui_v2.GlobalAdminLayout):
    """Asks before saving a schedule that costs a lot of requests."""
    denial_text = DENIAL

    def __init__(self, view: _SyncView, kind, usage):
        super().__init__(timeout=confirm_timeout())
        self.original_user_id = view.original_user_id
        self.view, self.kind = view, kind
        requests, self.hours = usage.cost(kind)
        doing = "Syncing" if kind == sync.SYNC else "Checking troop tiers"
        self.show(
            ui_v2.header(theme.warnIcon, "Check This Schedule"),
            ui_v2.text(f"{doing} {sync.every_text(self.hours)} takes {count_text(requests, 'request')} and about "
                       f"{sync.duration_text(usage.seconds(kind))} each time. That's {usage.daily(kind):,} requests a day."),
            ui_v2.text("\n".join(f"{theme.warnIcon} {warning}" for warning in usage.warnings(kind))),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", view.refresh, emoji=theme.backIcon),
                      ui_v2.button("Change It", self._change, emoji=theme.editListIcon),
                      ui_v2.button("Save Anyway", self._save, emoji=theme.warnIcon, style=discord.ButtonStyle.danger)),
            color=theme.emColor4)

    async def _save(self, interaction):
        await _save_schedule(interaction, self.view, self.kind, self.hours)

    async def _change(self, interaction):
        await interaction.response.send_modal(ScheduleModal(self.view, self.kind, self.hours))
