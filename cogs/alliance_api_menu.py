"""Player Sync menu: set up the player-data API, test it, and run or schedule syncs."""
import asyncio
import io
import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import discord

from . import alliance_api_sync as sync
from .alliance_channels import ChannelPickerView
from .bot_level_mapping import format_furnace_level
from .permission_handler import PermissionManager
from .pimp_my_bot import (ConfirmView, GlobalAdminView, check_interaction_user, count_text, report_failed_click,
                          require_global_admin, safe_edit_message, theme)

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


def _done(text):
    return theme.verifiedIcon, text


def queue_result(status):
    icon = {'queued': theme.verifiedIcon, 'busy': theme.infoIcon}.get(status, theme.deniedIcon)
    return icon, QUEUE_TEXT[status]


async def open_player_sync(cog, interaction: discord.Interaction):
    if await require_global_admin(interaction, DENIAL):
        await show_player_sync(cog, interaction)


async def show_player_sync(cog, interaction: discord.Interaction, last_result=None):
    await PlayerSyncView(cog, interaction.user.id, last_result).show(interaction)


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


class _SyncView(GlobalAdminView):
    denial_text = DENIAL

    def __init__(self, cog, user_id, last_result=None):
        super().__init__(cog, user_id)
        self.last_result = last_result

    async def show(self, interaction):
        await safe_edit_message(interaction, embed=await self.build_embed(), view=self, content=None)

    def _result_line(self, lines):
        if self.last_result:
            icon, text = self.last_result
            lines.append(f"\n{icon} {text}")

    async def _to_hub(self, interaction, last_result=None):
        await show_player_sync(self.cog, interaction, last_result)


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
        return "Off, add the troop tier paths under Fields first"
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
    return sync.and_list(chosen) if chosen else "None yet, so a sync has nothing to read. Press **Fields** to add one."


class PlayerSyncView(_SyncView):
    async def build_embed(self):
        state = await asyncio.to_thread(_hub_state)
        job = self.cog.sync_job()
        ready = not state["missing"]
        on = state["enabled"]

        self.clear_items()
        primary, secondary = discord.ButtonStyle.primary, discord.ButtonStyle.secondary
        self._add_button(f"Auto Sync: {'On' if on else 'Off'}", theme.retryIcon,
                         discord.ButtonStyle.success if on else secondary, 0, self._on_toggle,
                         not ready and not on)
        self._add_button("Sync Now", theme.retryIcon, primary, 0, self._on_sync_now, not ready)
        self._add_button("Sync Alliance", theme.allianceIcon, primary, 0, self._on_sync_alliance, not ready)
        self._add_button("Interval", theme.timeIcon, primary, 0, self._on_interval)
        self._add_button("Channels", theme.announceIcon, primary, 0, self._on_channels)
        self._add_button("Connection", theme.globeIcon, primary, 1, self._on_connection)
        self._add_button("API Key", theme.shieldIcon, primary, 1, self._on_key)
        self._add_button("Fields", theme.editListIcon, primary, 1, self._on_fields)
        self._add_button("Roster", theme.membersIcon, primary, 1, self._on_roster)
        self._add_button("Troop Tiers", theme.trainingIcon, primary, 1, self._on_troops)
        self._add_button("Limits", theme.chartIcon, primary, 2, self._on_limits)
        self._add_button("Test", theme.magnifyingIcon, primary, 2, self._on_test, not ready)
        self._add_button("Import", theme.importIcon, secondary, 2, self._on_import)
        self._add_button("Export", theme.exportIcon, secondary, 2, self._on_export)
        self._add_button("Back", theme.backIcon, secondary, 2, self._on_back)

        profile = state["profile"]
        setup = "Ready" if ready else f"Still needs {sync.and_list(state['missing'])}"
        auto = f"On, {sync.every_text(state['interval'])}" if on else "Off"
        key = state['key'] if state['key'] != "not set" else "Not added yet"
        lines = [
            "Syncs member names, furnace levels, states, power, pictures and troop tiers from a player-data API. "
            "Set the connection, API key and fields, then turn on Auto Sync.\n",
            f"{theme.upperDivider}",
            f"{theme.settingsIcon} **Setup:** {setup}",
            f"{theme.editListIcon} **Fields:** {_fields_text(profile)}",
            f"{theme.membersIcon} **Roster:** {_roster_status(profile, state['tags'])}",
            f"{theme.retryIcon} **Automatic sync:** {auto}",
            f"{theme.trainingIcon} **Troop checks:** {_troop_status(profile, state['troop_interval'], state['rosters'])}",
            f"{theme.shieldIcon} **API key:** {key}",
            f"{theme.chartIcon} **Requests today:** `{state['used']}` of `{profile['per_day']}`",
            f"{theme.timeIcon} **Last run:** {_last_run_line(state['last_run'])}",
        ]
        if state["last_run"].get("error"):
            lines.append(f"{theme.deniedIcon} **Last error:** {state['last_run']['error']}")
        lines += _job_line(job, "Syncing")
        lines += [f"{theme.warnIcon} {warning}" for warning in state["usage"].warnings(sync.SYNC)]
        lines += [
            f"{theme.lowerDivider}",
            f"{theme.retryIcon} **Auto Sync** / **Sync Now** / **Sync Alliance**",
            "└ Sync on a schedule, or sync all alliances or just one.",
            f"{theme.timeIcon} **Interval**",
            "└ Set how often Auto Sync runs, like `24h` or `2d5h`.",
            f"{theme.announceIcon} **Channels**",
            "└ Where and how sync results are posted.",
            f"{theme.globeIcon} **Connection**",
            "└ Set the API's base URL and player path.",
            f"{theme.shieldIcon} **API Key**",
            "└ Set your API key and the header it's sent in.",
            f"{theme.editListIcon} **Fields**",
            "└ Map each value to its path in the API's response.",
            f"{theme.membersIcon} **Roster**",
            "└ Read a whole alliance in one request, if your API offers it.",
            f"{theme.trainingIcon} **Troop Tiers**",
            "└ Choose when and for which alliances troop tiers are checked.",
            f"{theme.chartIcon} **Limits**",
            "└ Configure API limits to avoid exceeding them.",
            f"{theme.magnifyingIcon} **Test**",
            "└ Fetch one player to check the setup.",
            f"{theme.importIcon} **Import** / {theme.exportIcon} **Export**",
            "└ Load or save the setup as a file. The file never contains your API key.",
            f"\n{theme.warnIcon} Bot backups include your API key, so keep them private.",
        ]
        self._result_line(lines)
        return discord.Embed(title=f"{theme.retryIcon} Player Sync", description="\n".join(lines),
                             color=theme.emColor1)

    async def _on_toggle(self, interaction):
        on = not await asyncio.to_thread(sync.load_setting, "enabled")
        await asyncio.to_thread(sync.save_setting, "enabled", on)
        logger.info(f"Player Sync: admin turned automatic sync {'on' if on else 'off'}")
        if not on:
            self.last_result = _done("Automatic sync is off. A sync that's already running will still finish.")
        else:
            last_queued = await asyncio.to_thread(sync.load_setting, "last_queued")
            hours = await asyncio.to_thread(sync.load_setting, "interval")
            self.last_result = _done(_turned_on_text(last_queued, hours))
        await self.show(interaction)

    async def _on_sync_now(self, interaction):
        self.last_result = queue_result(self.cog.queue_sync())
        await self.show(interaction)

    async def _on_sync_alliance(self, interaction):
        await AlliancePickView(self.cog, self.original_user_id).show(interaction)

    async def _on_interval(self, interaction):
        hours = await asyncio.to_thread(sync.load_setting, "interval")
        await interaction.response.send_modal(ScheduleModal(self.cog, self.original_user_id, sync.SYNC, hours))

    async def _on_connection(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(ConnectionModal(self.cog, self.original_user_id, profile))

    async def _on_key(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(KeyModal(self.cog, self.original_user_id, profile))

    async def _on_fields(self, interaction):
        await FieldPickView(self.cog, self.original_user_id).show(interaction)

    async def _on_roster(self, interaction):
        await RosterView(self.cog, self.original_user_id).show(interaction)

    async def _on_troops(self, interaction):
        await TroopTiersView(self.cog, self.original_user_id).show(interaction)

    async def _on_limits(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(LimitsModal(self.cog, self.original_user_id, profile))

    async def _on_channels(self, interaction):
        await ChannelsView(self.cog, self.original_user_id).show(interaction)

    async def _on_test(self, interaction):
        await interaction.response.send_modal(TestModal(self.cog, self.original_user_id))

    async def _on_import(self, interaction):
        await interaction.response.send_modal(ImportModal(self.cog, self.original_user_id))

    async def _on_export(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        file = discord.File(io.BytesIO(sync.export_profile(profile).encode("utf-8")), filename="api-profile.json")
        embed = discord.Embed(title=f"{theme.exportIcon} Player Sync Setup",
                              description="Here's your setup file. It's safe to share, since your API key stays out of it.",
                              color=theme.emColor1)
        await interaction.response.send_message(embed=embed, file=file, ephemeral=True)

    async def _on_back(self, interaction):
        main_menu = self.cog.bot.get_cog("MainMenu")
        if main_menu:
            await main_menu.show_alliance_management(interaction)


class AlliancePickView(_SyncView):
    title, prompt, empty = ("Sync One Alliance", "Choose the alliance to sync.",
                            "Add an alliance first, then you can sync it here.")
    placeholder = "Pick an alliance to sync"

    def _alliances(self):
        return PermissionManager.list_alliances()[:25]

    def _queue(self, alliance_id):
        return self.cog.queue_sync(alliance_id)

    async def _back(self, interaction, last_result=None):
        await self._to_hub(interaction, last_result)

    async def build_embed(self):
        alliances = await asyncio.to_thread(self._alliances)
        self.clear_items()
        if alliances:
            select = discord.ui.Select(placeholder=self.placeholder, row=0, options=[
                discord.SelectOption(label=name[:100], value=str(aid)) for aid, name in alliances])
            select.callback = self._on_select
            self.add_item(select)
        self._add_button("Back", theme.backIcon, discord.ButtonStyle.secondary, 1, self._back)
        return discord.Embed(title=f"{theme.allianceIcon} {self.title}",
                             description=self.prompt if alliances else self.empty, color=theme.emColor1)

    async def _on_select(self, interaction):
        alliance_id = int(interaction.data["values"][0])
        await self._back(interaction, queue_result(self._queue(alliance_id)))


class TroopAlliancePickView(AlliancePickView):
    title, prompt, empty = ("Check One Alliance", "Choose the alliance to check troop tiers for.",
                            "Add alliance tags under Roster first, then you can check an alliance here.")
    placeholder = "Pick an alliance to check"

    def _alliances(self):
        return _roster_alliances()

    def _queue(self, alliance_id):
        return self.cog.queue_troop_check(alliance_id)

    async def _back(self, interaction, last_result=None):
        await TroopTiersView(self.cog, self.original_user_id, last_result).show(interaction)


def _channels_state():
    state = sync.load_settings("keep", "keep_minutes")
    return {**state, "alliances": PermissionManager.list_alliances()[:25], "channels": sync.sync_channels()}


def _channel_text(channel_id) -> str:
    return f"<#{channel_id}>" if channel_id else "Not set"


KEEP_LABELS = {sync.KEEP_ALL: "All", sync.KEEP_CHANGES: "Changes", sync.KEEP_NONE: "None"}


def _keep_text(mode, minutes) -> str:
    if mode == sync.KEEP_ALL:
        return "All, results stay in the channel"
    if mode == sync.KEEP_CHANGES:
        return f"Changes, other results are deleted after {count_text(minutes, 'minute')}"
    return f"None, every result is deleted after {count_text(minutes, 'minute')}"


def _next_keep(mode) -> str:
    modes = list(sync.KEEP_STORED)
    return modes[(modes.index(mode) + 1) % len(modes)]


class ChannelsView(_SyncView):
    def __init__(self, cog, user_id, alliance_id=None, last_result=None):
        super().__init__(cog, user_id, last_result)
        self.alliance_id = alliance_id
        self.names = {}

    def _picked_name(self):
        return self.names.get(self.alliance_id, f"Alliance {self.alliance_id}")

    async def build_embed(self):
        state = await asyncio.to_thread(_channels_state)
        self.names = dict(state["alliances"])
        if self.alliance_id is None and len(self.names) == 1:
            self.alliance_id = next(iter(self.names))
        picked = self.alliance_id in self.names
        picked_channel = state["channels"].get(str(self.alliance_id)) if picked else None
        mode, minutes = state["keep"], state["keep_minutes"]

        self.clear_items()
        if self.names:
            select = discord.ui.Select(placeholder="Pick an alliance to set its Sync Log", row=0, options=[
                discord.SelectOption(label=name[:100], value=str(aid), default=aid == self.alliance_id)
                for aid, name in state["alliances"]])
            select.callback = self._on_select
            self.add_item(select)
        self._add_button("Set Channel", theme.announceIcon, discord.ButtonStyle.primary, 1, self._on_set,
                         not picked)
        self._add_button("Clear", theme.deniedIcon, discord.ButtonStyle.secondary, 1, self._on_clear,
                         not picked_channel)
        keep_all = mode == sync.KEEP_ALL
        self._add_button(f"Keep: {KEEP_LABELS[mode]}", theme.trashIcon,
                         discord.ButtonStyle.secondary if keep_all else discord.ButtonStyle.success, 2, self._on_keep)
        self._add_button("Delete After", theme.timeIcon, discord.ButtonStyle.primary, 2, self._on_delete_after,
                         keep_all)
        self._add_button("Back", theme.backIcon, discord.ButtonStyle.secondary, 2, self._to_hub)

        lines = ["Set a Sync Log channel per alliance. During a sync, the bot posts a progress message "
                 "there and updates it with the results.\n", f"{theme.upperDivider}"]
        lines += [f"{theme.allianceIcon} **{name}:** {_channel_text(state['channels'].get(str(aid)))}"
                  for aid, name in state["alliances"]] or ["Add an alliance first, then you can pick its channel here."]
        lines += [f"{theme.trashIcon} **Keep:** {_keep_text(mode, minutes)}", f"{theme.lowerDivider}"]
        if picked and len(self.names) > 1:
            lines.append(f"**Picked:** {self._picked_name()}, Sync Log {_channel_text(picked_channel)}\n")
        lines += [
            f"{theme.announceIcon} **Set Channel** / {theme.deniedIcon} **Clear**",
            "└ Set or clear the Sync Log for the selected alliance.",
            f"{theme.trashIcon} **Keep**",
            "└ Choose what stays: All, Changes (results with name, furnace or state changes) or None.",
            f"{theme.timeIcon} **Delete After**",
            "└ Set how long results stay before they're deleted.",
        ]
        self._result_line(lines)
        return discord.Embed(title=f"{theme.announceIcon} Sync Log Channels", description="\n".join(lines),
                             color=theme.emColor1)

    async def _on_select(self, interaction):
        self.alliance_id = int(interaction.data["values"][0])
        self.last_result = None
        await self.show(interaction)

    async def _on_set(self, interaction):
        channels = interaction.guild.text_channels if interaction.guild else []
        if not channels:
            await interaction.response.send_message(
                f"{theme.deniedIcon} This server has no text channels to pick from.", ephemeral=True)
            return
        embed = discord.Embed(title=f"{theme.announceIcon} Pick the Sync Log Channel",
                              description=f"Pick the channel for **{self._picked_name()}**, "
                                          f"or press **Back** to keep the current one.",
                              color=theme.emColor1)
        await safe_edit_message(interaction, embed=embed, view=ChannelPickerView(channels, "sync", self),
                                content=None)

    async def apply_pick(self, interaction, kind, channel_id):
        await asyncio.to_thread(sync.set_sync_channel, self.alliance_id, channel_id)
        logger.info(f"Player Sync: Sync Log for alliance {self.alliance_id} set to channel {channel_id}")
        self.last_result = _done(f"Sync results for {self._picked_name()} now go to <#{channel_id}>.")

    async def _on_clear(self, interaction):
        await asyncio.to_thread(sync.clear_sync_channel, self.alliance_id)
        logger.info(f"Player Sync: Sync Log for alliance {self.alliance_id} cleared")
        self.last_result = _done(f"Sync Log cleared for {self._picked_name()}.")
        await self.show(interaction)

    async def _on_keep(self, interaction):
        state = await asyncio.to_thread(sync.load_settings, "keep", "keep_minutes")
        mode = _next_keep(state["keep"])
        await asyncio.to_thread(sync.save_setting, "keep", mode)
        self.last_result = _done(f"Keep is set to {_keep_text(mode, state['keep_minutes'])}.")
        await self.show(interaction)

    async def _on_delete_after(self, interaction):
        minutes = await asyncio.to_thread(sync.load_setting, "keep_minutes")
        await interaction.response.send_modal(
            DeleteAfterModal(self.cog, self.original_user_id, minutes, self.alliance_id))


class FieldPickView(_SyncView):
    async def build_embed(self):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        self.clear_items()
        select = discord.ui.Select(placeholder="Choose a field to edit", row=0, options=[
            discord.SelectOption(label=label, value=field,
                                 description=(profile["fields"][field] or "Skipped")[:100])
            for field, label in FIELD_LABELS.items()])
        select.callback = self._on_select
        self.add_item(select)
        self._add_button("Back", theme.backIcon, discord.ButtonStyle.secondary, 1, self._to_hub)
        lines = ["Map each value to its path in the API's response, with dots between the steps. "
                 "In `{\"player\": {\"nick_name\": \"Ann\"}}` the name is at `player.nick_name`. "
                 "Use a number to pick from a list, like `heroes.0.name`, or `key=value` to pick the entry that matches, "
                 "like `troops.type=infantry.tier`. Leave a path empty to skip that value. "
                 "To check your paths, go **Back** and press **Test**.\n"]
        lines += [f"**{label}:** `{profile['fields'][field]}`" if profile["fields"][field]
                  else f"**{label}:** skipped" for field, label in FIELD_LABELS.items()]
        self._result_line(lines)
        return discord.Embed(title=f"{theme.editListIcon} Field Paths", description="\n".join(lines),
                             color=theme.emColor1)

    async def _on_select(self, interaction):
        field = interaction.data["values"][0]
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(
            FieldPathModal(self.cog, self.original_user_id, field, profile["fields"][field]))


def _roster_state():
    return {**sync.load_settings("profile", "tags"), "alliances": PermissionManager.list_alliances()[:25],
            "kingdoms": sync.alliance_kingdoms()}


def _tag_line(name, tag, kingdom) -> str:
    if not tag:
        return f"**{name}:** no tag, members are looked up one by one"
    if kingdom is None:
        return f"**{name}:** `{tag}`, but needs its state set under Member States, then Alliance States"
    return f"**{name}:** `{tag}` in State {kingdom}"


ROSTER_HELP = ("Some APIs return a whole alliance in one request. Player Sync then reads each alliance's roster "
               "first and looks up only the members it misses. That saves most of your daily requests. "
               "Set the roster path, then where each value sits inside one member, then each alliance's tag.\n")
TROOPS_NOTE = "Rosters don't include troop tiers. Choose when they're checked under **Troop Tiers**."


class RosterView(_SyncView):
    async def build_embed(self):
        state = await asyncio.to_thread(_roster_state)
        profile, tags = state["profile"], state["tags"]
        self.clear_items()
        fields = discord.ui.Select(placeholder="Choose a member field to edit", row=0, options=[
            discord.SelectOption(label=FIELD_LABELS[field], value=field,
                                 description=(profile["roster_fields"][field] or "Skipped")[:100])
            for field in sync.ROSTER_FIELDS])
        fields.callback = self._on_field
        self.add_item(fields)
        self.names = {str(aid): name for aid, name in state["alliances"]}
        if state["alliances"]:
            alliances = discord.ui.Select(placeholder="Choose an alliance to set its tag", row=1, options=[
                discord.SelectOption(label=name[:100], value=str(aid), description=f"Tag: {tags.get(str(aid), 'none')}"[:100])
                for aid, name in state["alliances"]])
            alliances.callback = self._on_alliance
            self.add_item(alliances)
        self._add_button("Roster Paths", theme.editListIcon, discord.ButtonStyle.primary, 2, self._on_paths)
        self._add_button("Back", theme.backIcon, discord.ButtonStyle.secondary, 2, self._to_hub)

        missing = sync.missing_for_roster(profile)
        lines = [ROSTER_HELP, f"{theme.upperDivider}",
                 f"{theme.settingsIcon} **Setup:** {'Ready' if not missing else f'Still needs {sync.and_list(missing)}'}",
                 f"{theme.globeIcon} **Roster path:** `{profile['roster_path'] or 'not set'}`",
                 f"{theme.membersIcon} **Member list:** `{profile['roster_list'] or 'not set'}`, "
                 f"player ID `{profile['roster_id'] or 'not set'}`"]
        lines += [f"**{FIELD_LABELS[field]}:** `{profile['roster_fields'][field]}`" if profile["roster_fields"][field]
                  else f"**{FIELD_LABELS[field]}:** skipped" for field in sync.ROSTER_FIELDS]
        lines.append(f"{theme.lowerDivider}")
        lines += [_tag_line(name, tags.get(str(aid)), state["kingdoms"].get(str(aid))) for aid, name in state["alliances"]]
        if sync.tracks_troops(profile):
            lines += ["", f"{theme.infoIcon} {TROOPS_NOTE}"]
        lines += ["", f"{theme.editListIcon} **Roster Paths**", "└ Where the roster is and how to find members in it."]
        self._result_line(lines)
        return discord.Embed(title=f"{theme.membersIcon} Roster", description="\n".join(lines), color=theme.emColor1)

    async def _on_field(self, interaction):
        field = interaction.data["values"][0]
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(FieldPathModal(self.cog, self.original_user_id, field,
                                                             profile["roster_fields"][field], "roster_fields"))

    async def _on_alliance(self, interaction):
        alliance_id = interaction.data["values"][0]
        tags = await asyncio.to_thread(sync.load_setting, "tags")
        await interaction.response.send_modal(TagModal(self.cog, self.original_user_id, alliance_id,
                                                       self.names.get(alliance_id, alliance_id), tags.get(alliance_id)))

    async def _on_paths(self, interaction):
        profile = await asyncio.to_thread(sync.load_setting, "profile")
        await interaction.response.send_modal(RosterPathModal(self.cog, self.original_user_id, profile))


SCHEDULE_PRESETS = (("Off", 0), ("Every day", 24), ("Every 3 days", 72), ("Every week", 168),
                    ("Every 2 weeks", 336), ("Every 30 days", 720))
CUSTOM = "custom"
TROOP_HELP = ("A sync normally looks each member up on their own, which includes their troop tiers. "
              "Alliances with a roster tag are read in one request instead. That saves requests, but the roster "
              "has no troop tiers, so troop checks look those members up separately, on their own schedule.\n")
TROOPS_NEED_FIELDS = "Add the troop tier paths under **Fields** first, then choose here when they're checked."
TROOPS_WITH_SYNC = ("None of your alliances has a roster tag, so every sync already updates troop tiers "
                    "and you don't need troop checks.")


def _roster_alliances() -> list:
    """[(alliance id, name)] of alliances read by roster, as many as a dropdown holds."""
    rosters = sync.roster_targets()
    return [(str(aid), name) for aid, name in PermissionManager.list_alliances() if str(aid) in rosters][:25]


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
        return f"All {len(rosters)} alliances with a roster tag"
    return f"{sync.and_list([names[alliance] for alliance in picked])} ({len(picked)} of {len(rosters)} with a roster tag)"


def _daily_text(usage) -> str:
    parts = [f"`{usage.daily(sync.TROOP_CHECK):,}` for troop checks"]
    if usage.daily(sync.SYNC):
        parts.append(f"`{usage.daily(sync.SYNC):,}` for Auto Sync")
    return f"About {' and '.join(parts)}, of your `{usage.per_day:,}` limit"


class TroopTiersView(_SyncView):
    async def build_embed(self):
        state = await asyncio.to_thread(_troop_state)
        profile, usage, hours = state["profile"], state["usage"], state["troop_interval"]
        self.clear_items()
        lines = [TROOP_HELP, f"{theme.upperDivider}"]
        if not sync.troop_checks_needed(profile) or not state["rosters"]:
            note = TROOPS_WITH_SYNC if sync.tracks_troops(profile) else TROOPS_NEED_FIELDS
            lines += [f"{theme.infoIcon} {note}", f"{theme.lowerDivider}"]
        else:
            self._add_controls(state, hours)
            lines += self._status_lines(state, usage, hours) + [
                f"{theme.lowerDivider}",
                f"{theme.timeIcon} **Schedule**",
                "└ How often to check. Pick Custom to type your own, like `2d5h`.",
                f"{theme.allianceIcon} **Alliances**",
                "└ Which alliances with a roster tag to check.",
                f"{theme.retryIcon} **Check Now** / {theme.allianceIcon} **Check Alliance**",
                "└ Check the chosen alliances, or just one.",
                f"\n{theme.infoIcon} New members get their troop tiers when they're added, without waiting for a troop check.",
            ]
        self._add_button("Back", theme.backIcon, discord.ButtonStyle.secondary, 2, self._to_hub)
        self._result_line(lines)
        return discord.Embed(title=f"{theme.trainingIcon} Troop Tiers", description="\n".join(lines),
                             color=theme.emColor1)

    def _add_controls(self, state, hours):
        schedule = discord.ui.Select(placeholder=f"Schedule: {_schedule_text(hours)}", row=0, options=[
            *(discord.SelectOption(label=label, value=str(value)) for label, value in SCHEDULE_PRESETS),
            discord.SelectOption(label="Custom...", value=CUSTOM, description="Type your own, like 2d5h")])
        schedule.callback = self._on_schedule
        self.add_item(schedule)
        rosters, picked = state["rosters"], state["picked"]
        alliances = discord.ui.Select(placeholder="Alliances to check", row=1, min_values=1,
                                      max_values=len(rosters), options=[
            discord.SelectOption(label=state["names"][alliance][:100], value=alliance, default=alliance in picked)
            for alliance in rosters])
        alliances.callback = self._on_alliances
        self.add_item(alliances)
        primary = discord.ButtonStyle.primary
        self._add_button("Check Now", theme.retryIcon, primary, 2, self._on_check_now)
        self._add_button("Check Alliance", theme.allianceIcon, primary, 2, self._on_check_alliance)

    def _status_lines(self, state, usage, hours) -> list:
        lines = [
            f"{theme.timeIcon} **Schedule:** {_schedule_text(hours)}",
            f"{theme.allianceIcon} **Alliances:** {_alliances_text(state['picked'], state['rosters'], state['names'])}",
            f"{theme.chartIcon} **Each check:** `{usage.troop_requests:,}` requests, "
            f"about {sync.duration_text(usage.seconds(sync.TROOP_CHECK))}",
            f"{theme.chartIcon} **Requests a day:** {_daily_text(usage)}",
            f"{theme.timeIcon} **Last check:** {_last_run_line(state['troop_last'])}",
        ]
        if hours:
            lines.append(f"{theme.timeIcon} **Next check:** {_next_run(sync.troop_last_queued(state), hours)}")
        lines += _job_line(self.cog.sync_job(), "Running")
        return lines + [f"{theme.warnIcon} {warning}" for warning in usage.warnings(sync.TROOP_CHECK)]

    async def _on_schedule(self, interaction):
        value = interaction.data["values"][0]
        if value == CUSTOM:
            hours = await asyncio.to_thread(sync.load_setting, "troop_interval")
            await interaction.response.send_modal(ScheduleModal(self.cog, self.original_user_id,
                                                                sync.TROOP_CHECK, hours))
            return
        await apply_schedule(interaction, self.cog, self.original_user_id, sync.TROOP_CHECK, int(value))

    async def _on_alliances(self, interaction):
        picked = interaction.data["values"]
        rosters = [alliance for alliance, _ in await asyncio.to_thread(_roster_alliances)]
        await asyncio.to_thread(sync.save_setting, "troop_alliances", [] if set(rosters) <= set(picked) else picked)
        logger.info(f"Player Sync: troop checks now include alliances {picked}")
        self.last_result = _done("Saved. Troop checks include the alliances you picked.")
        await self.show(interaction)

    async def _on_check_now(self, interaction):
        self.last_result = queue_result(self.cog.queue_troop_check())
        await self.show(interaction)

    async def _on_check_alliance(self, interaction):
        await TroopAlliancePickView(self.cog, self.original_user_id).show(interaction)


class _SyncModal(discord.ui.Modal):
    def __init__(self, cog, user_id, title):
        super().__init__(title=title)
        self.cog = cog
        self.user_id = user_id

    async def _allowed(self, interaction) -> bool:
        return await require_global_admin(interaction, DENIAL) and await check_interaction_user(interaction, self.user_id)

    async def on_submit(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        error, done = await self.apply()
        if error:
            await interaction.response.send_message(f"{theme.deniedIcon} {error}", ephemeral=True)
            return
        await self.show_saved(interaction, done)

    async def show_saved(self, interaction, done):
        await show_player_sync(self.cog, interaction, done)

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        await report_failed_click(interaction, type(self).__name__, error)


def _text_input(label, default=None, placeholder=None, max_length=200, style=discord.TextStyle.short):
    return discord.ui.TextInput(label=label, default=default or None, placeholder=placeholder,
                                required=False, max_length=max_length, style=style)


class ConnectionModal(_SyncModal):
    def __init__(self, cog, user_id, profile):
        super().__init__(cog, user_id, "Connection")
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
            return None, (theme.infoIcon, f"Connection saved. {KEY_CLEARED}")
        return None, _done("Connection saved.")


class KeyModal(_SyncModal):
    def __init__(self, cog, user_id, profile):
        super().__init__(cog, user_id, "API Key")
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
    def __init__(self, cog, user_id, profile):
        super().__init__(cog, user_id, "Request Limits")
        self.per_minute = _text_input("Requests per minute", str(profile["per_minute"]), "30", 4)
        self.per_day = _text_input("Requests per day", str(profile["per_day"]), "1000", 7)
        self.add_item(self.per_minute)
        self.add_item(self.per_day)

    async def apply(self):
        per_minute, per_day = _whole_number(self.per_minute.value), _whole_number(self.per_day.value)
        error = await _save_profile(lambda p: p.update(per_minute=per_minute, per_day=per_day))
        return _outcome(error, f"Saved. The bot will make up to {per_minute} requests a minute and {per_day} a day.")


class _NumberModal(_SyncModal):
    """One bounded whole-number setting; the save rejects values out of range."""
    setting = unit = ""
    lowest = highest = 0

    def __init__(self, cog, user_id, title, label, current, placeholder, max_length):
        super().__init__(cog, user_id, title)
        self.number = _text_input(label, str(current), placeholder, max_length)
        self.add_item(self.number)

    async def apply(self):
        number = _whole_number(self.number.value)
        try:
            await asyncio.to_thread(sync.save_setting, self.setting, number if number is not None else -1)
        except ValueError:
            return f"Enter a whole number of {self.unit} from {self.lowest} to {self.highest}.", None
        return None, _done(self.saved_text(number))


class DeleteAfterModal(_NumberModal):
    setting, unit = "keep_minutes", "minutes"
    lowest, highest = sync.KEEP_MINUTES_MIN, sync.KEEP_MINUTES_MAX

    def __init__(self, cog, user_id, minutes, alliance_id=None):
        super().__init__(cog, user_id, "Delete After", f"Minutes before deleting ({sync.KEEP_MINUTES_MIN} to "
                         f"{sync.KEEP_MINUTES_MAX})", minutes, "5", 4)
        self.alliance_id = alliance_id

    @staticmethod
    def saved_text(minutes):
        return f"Saved. Results are deleted after {count_text(minutes, 'minute')} unless Keep is set to All."

    async def show_saved(self, interaction, done):
        await ChannelsView(self.cog, self.user_id, self.alliance_id, done).show(interaction)


class FieldPathModal(_SyncModal):
    GROUPS = {"fields": (FIELD_EXAMPLES, FieldPickView), "roster_fields": (ROSTER_EXAMPLES, RosterView)}

    def __init__(self, cog, user_id, field, current, group="fields"):
        super().__init__(cog, user_id, f"{FIELD_LABELS[field]} Path")
        self.field, self.group = field, group
        examples, self.view = self.GROUPS[group]
        self.path = _text_input(f"{FIELD_LABELS[field]} path (leave empty to skip)", current, examples[field])
        self.add_item(self.path)

    async def apply(self):
        path = self.path.value.strip()
        done = (f"{FIELD_LABELS[self.field]} path saved." if path
                else f"{FIELD_LABELS[self.field]} will be skipped.")
        return _outcome(await _save_profile(lambda p: p[self.group].update({self.field: path})), done)

    async def show_saved(self, interaction, done):
        await self.view(self.cog, self.user_id, done).show(interaction)


class RosterPathModal(_SyncModal):
    def __init__(self, cog, user_id, profile):
        super().__init__(cog, user_id, "Roster")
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

    async def show_saved(self, interaction, done):
        await RosterView(self.cog, self.user_id, done).show(interaction)


class TagModal(_SyncModal):
    def __init__(self, cog, user_id, alliance_id, name, current):
        super().__init__(cog, user_id, f"Tag for {name}"[:45])
        self.alliance_id, self.name = alliance_id, name
        self.tag = _text_input("Alliance tag, as shown in the game", current,
                               "Leave empty to look members up one by one", 20)
        self.add_item(self.tag)

    async def apply(self):
        tag = self.tag.value.strip()
        await asyncio.to_thread(sync.save_tag, self.alliance_id, tag)
        return None, _done(f"Tag for {self.name} saved." if tag else f"{self.name} has no tag.")

    async def show_saved(self, interaction, done):
        await RosterView(self.cog, self.user_id, done).show(interaction)


class ImportModal(_SyncModal):
    def __init__(self, cog, user_id):
        super().__init__(cog, user_id, "Import Setup")
        self.text = _text_input("Paste the whole setup file", None, '{"base_url": ...}', 4000,
                                discord.TextStyle.paragraph)
        self.add_item(self.text)

    async def apply(self):
        profile, error = sync.import_profile(self.text.value)
        if error:
            return error, None
        old_url = (await asyncio.to_thread(sync.load_setting, "profile"))["base_url"]
        await asyncio.to_thread(sync.save_setting, "profile", profile)
        logger.info("Player Sync: admin imported a setup")
        if await _clear_key_if_site_changed(old_url, profile["base_url"]):
            return None, (theme.infoIcon, f"Setup imported. {KEY_CLEARED}")
        return None, _done("Setup imported. Add your key under API Key, then press Test.")


class TestModal(_SyncModal):
    def __init__(self, cog, user_id):
        super().__init__(cog, user_id, "Test One Player")
        self.fid = _text_input("Player ID", None, "A member's in-game ID", 12)
        self.add_item(self.fid)

    async def on_submit(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        fid = _whole_number(self.fid.value)
        if fid is None:
            await interaction.response.send_message(f"{theme.deniedIcon} Player IDs are numbers only. Please try again.",
                                                    ephemeral=True)
            return
        await interaction.response.defer()
        profile, key = await asyncio.to_thread(sync.load_connection)
        await asyncio.to_thread(sync.take_request, sync.utc_today())
        answer = await sync.fetch_player(self.cog.session(), profile, key, fid)
        if answer.status == 202:
            icon = theme.infoIcon
        elif answer.status == 200 and answer.payload is not None:
            icon = theme.verifiedIcon
        else:
            icon = theme.deniedIcon
        await show_player_sync(self.cog, interaction, (icon, f"Test with player `{fid}`:\n{test_report(answer, profile)}"))


# --- Schedules: typed intervals, checked against the API limits before saving ----------

SCHEDULE_FORMAT = (f"Type the time in days and hours, like `12h`, `3d` or `2d5h`. "
                   f"It can be 1 hour to {sync.INTERVAL_MAX_HOURS // 24} days.")
SCHEDULE_SETTINGS = {sync.SYNC: "interval", sync.TROOP_CHECK: "troop_interval"}


def _schedule_saved_text(kind, hours) -> str:
    if kind == sync.SYNC:
        return f"Automatic syncs run {sync.every_text(hours)}."
    return f"Troop tiers are checked {sync.every_text(hours)}." if hours else "Troop checks are off."


def _schedule_view(cog, user_id, kind, last_result):
    view = PlayerSyncView if kind == sync.SYNC else TroopTiersView
    return view(cog, user_id, last_result)


async def _save_schedule(kind, hours):
    await asyncio.to_thread(sync.save_setting, SCHEDULE_SETTINGS[kind], hours)
    logger.info(f"Player Sync: admin set the {kind} schedule to {hours} hours")


def schedule_warning_embed(kind, usage) -> discord.Embed:
    requests, hours = usage.cost(kind)
    doing = "Syncing" if kind == sync.SYNC else "Checking troop tiers"
    lines = [f"{doing} {sync.every_text(hours)} takes {count_text(requests, 'request')} and about "
             f"{sync.duration_text(usage.seconds(kind))} each time. That's {usage.daily(kind):,} requests a day.", ""]
    lines += [f"{theme.warnIcon} {warning}" for warning in usage.warnings(kind)]
    lines += ["", "Save it anyway?"]
    return discord.Embed(title=f"{theme.warnIcon} Check This Schedule", description="\n".join(lines),
                         color=theme.emColor4)


async def apply_schedule(interaction, cog, user_id, kind, hours, confirm=None):
    """Saves the schedule, or asks first when it costs too much; `confirm` is the dialog it was changed from."""
    parent = confirm.parent_message if confirm else interaction.message
    if confirm:
        confirm.stop()
    usage = (await asyncio.to_thread(sync.load_usage)).with_hours(kind, hours)
    if usage.warnings(kind):
        view = ScheduleConfirmView(cog, user_id, kind, hours, parent)
        if confirm:
            await interaction.response.edit_message(embed=schedule_warning_embed(kind, usage), view=view)
            view.message = confirm.message
        else:
            await interaction.response.send_message(embed=schedule_warning_embed(kind, usage), view=view,
                                                    ephemeral=True)
            view.message = await interaction.original_response()
        return
    if confirm:
        await _save_from_dialog(interaction, cog, user_id, kind, hours, parent)
        return
    await _save_schedule(kind, hours)
    await _schedule_view(cog, user_id, kind, _done(_schedule_saved_text(kind, hours))).show(interaction)


async def _save_from_dialog(interaction, cog, user_id, kind, hours, parent):
    """Saves from the private dialog, refreshes the menu it came from, then closes the dialog."""
    await interaction.response.defer()
    await _save_schedule(kind, hours)
    view = _schedule_view(cog, user_id, kind, _done(_schedule_saved_text(kind, hours)))
    await parent.edit(embed=await view.build_embed(), view=view, content=None)
    await interaction.delete_original_response()


class ScheduleModal(_SyncModal):
    def __init__(self, cog, user_id, kind, hours, confirm=None):
        super().__init__(cog, user_id, "Sync Interval" if kind == sync.SYNC else "Troop Check Schedule")
        self.kind, self.confirm = kind, confirm
        label = "Time between syncs" if kind == sync.SYNC else "Time between troop checks"
        self.when = _text_input(label, sync.short_hours(hours) if hours else None, "Like 12h, 3d or 2d5h", 20)
        self.add_item(self.when)

    async def on_submit(self, interaction: discord.Interaction):
        if not await self._allowed(interaction):
            return
        hours = sync.parse_hours(self.when.value)
        if hours is None or not sync.INTERVAL_MIN_HOURS <= hours <= sync.INTERVAL_MAX_HOURS:
            await interaction.response.send_message(f"{theme.deniedIcon} {SCHEDULE_FORMAT}", ephemeral=True)
            return
        await apply_schedule(interaction, self.cog, self.user_id, self.kind, hours, self.confirm)


class ScheduleConfirmView(ConfirmView):
    """Private 'are you sure?' for a costly schedule; Save Anyway updates the menu it came from."""

    def __init__(self, cog, user_id, kind, hours, parent_message):
        super().__init__("schedule confirmation")
        self.cog, self.user_id, self.kind, self.hours = cog, user_id, kind, hours
        self.parent_message = parent_message
        for label, emoji, style, callback in (
                ("Save Anyway", theme.warnIcon, discord.ButtonStyle.danger, self._on_save),
                ("Change It", theme.editListIcon, discord.ButtonStyle.secondary, self._on_change)):
            button = discord.ui.Button(label=label, emoji=emoji, style=style)
            button.callback = callback
            self.add_item(button)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return (await require_global_admin(interaction, DENIAL)
                and await check_interaction_user(interaction, self.user_id))

    async def _on_save(self, interaction):
        self.stop()
        await _save_from_dialog(interaction, self.cog, self.user_id, self.kind, self.hours, self.parent_message)

    async def _on_change(self, interaction):
        await interaction.response.send_modal(ScheduleModal(self.cog, self.user_id, self.kind, self.hours, self))
