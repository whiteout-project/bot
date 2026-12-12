"""Player Sync menu: hub layout, gating until set up, Test report and the Alliances entry."""
import asyncio
import sqlite3
import types
from contextlib import closing
from datetime import datetime, timezone

import pytest

import cogs.alliance_api_menu as menu
import cogs.alliance_api_sync as sync
from cogs.alliance_api_sync import FetchResult, export_profile, normalise
from cogs.pimp_my_bot import theme

PROFILE = normalise({"base_url": "https://api.example.com", "player_path": "/p/{id}",
                     "fields": {"name": "player.name", "level": "player.tc", "power": "player.power"}})


def _cog(job=None):
    return types.SimpleNamespace(sync_job=lambda: job)


def _build(view_job=None):
    async def build():
        view = menu.PlayerSyncView(_cog(view_job), 1)
        embed = await view.build_embed()
        return view, embed
    return asyncio.run(build())


def _rows(view):
    rows = {}
    for item in view.children:
        rows.setdefault(item.row, []).append(item.label)
    return [rows[r] for r in sorted(rows)]


def test_hub_rows_are_even(dbs):
    view, _ = _build()
    assert _rows(view) == [
        ["Auto Sync: Off", "Sync Now", "Sync Alliance", "Interval", "Channels"],
        ["Connection", "API Key", "Fields", "Roster", "Troop Tiers"],
        ["Limits", "Test", "Import", "Export", "Back"],
    ]


def test_actions_disabled_until_set_up(dbs):
    view, embed = _build()
    disabled = {item.label for item in view.children if item.disabled}
    assert disabled == {"Auto Sync: Off", "Sync Now", "Sync Alliance", "Test"}
    assert "Still needs the base URL, the player path and at least one field" in embed.description
    assert "**Fields:** None yet, so a sync has nothing to read. Press **Fields** to add one." in embed.description


def test_hub_lists_the_fields_that_are_set(dbs):
    sync.save_setting("profile", PROFILE)
    _, embed = _build()
    assert f"**Fields:** Name, {menu.FIELD_LABELS['level']} and Power" in embed.description


def test_actions_enabled_once_set_up(dbs):
    sync.save_setting("profile", PROFILE)
    view, embed = _build()
    assert not any(item.disabled for item in view.children)
    assert "Still needs" not in embed.description


def test_hub_text_names_no_site_and_mentions_backups(dbs):
    _, embed = _build()
    text = embed.description
    assert "from a player-data API" in text and "backups include your API key" in text
    for button in ("**Connection**", "**API Key**", "**Fields**", "**Channels**", "**Test**", "**Import**",
                   "**Export**"):
        assert button in text


def test_hub_shows_running_job(dbs):
    _, embed = _build({"status": "active", "details": {}})
    assert "**Syncing**" in embed.description


def test_test_report_reads_each_field():
    answer = FetchResult(200, {"player": {"name": "Alpha", "tc": 45, "power": "nope"}})
    text = menu.test_report(answer, PROFILE)
    assert "Name: `Alpha` → Alpha" in text
    assert "Furnace level: `45` → FC 3" in text
    assert "Power: `nope` → nothing found at this path" in text
    assert "State: skipped" in text


def test_test_report_shows_the_whole_avatar_url():
    url = "https://cdn.example.com/avatars/" + "a" * 120 + ".png"
    profile = {**PROFILE, "fields": {**PROFILE["fields"], "avatar": "player.avatar"}}
    answer = FetchResult(200, {"player": {"name": "Alpha", "avatar": url}})
    assert f"Avatar picture: {url}" in menu.test_report(answer, profile)


def test_test_report_groups_power_digits():
    answer = FetchResult(200, {"player": {"name": "Alpha", "tc": 45, "power": 9695312}})
    assert "Power: `9695312` → 9,695,312" in menu.test_report(answer, PROFILE)


def test_test_report_reads_troops():
    profile = {**PROFILE, "fields": {**PROFILE["fields"], "infantry_tier": "troops.infantry.tier"}}
    answer = FetchResult(200, {"player": {"name": "Alpha"}, "troops": {"infantry": {"tier": 11}}})
    text = menu.test_report(answer, profile)
    assert "Infantry tier: `11` → 11" in text and "Marksman tier: skipped" in text


@pytest.mark.parametrize("field", list(menu.FIELD_LABELS))
def test_every_field_path_modal_fits_discord_limits(field):
    async def build():
        return menu.FieldPathModal(_cog(), 1, field, "").path.to_component_dict()
    component = asyncio.run(build())
    assert len(component["label"]) <= 45 and len(component["placeholder"]) <= 100


def test_hub_names_troop_fields_once():
    profile = normalise({**PROFILE, "fields": {"name": "n", "infantry_tier": "a", "marksman_tier": "b"}})
    assert menu._fields_text(profile) == "Name and Troops"


def test_connection_modal_names_the_id_placeholder():
    async def build():
        return menu.ConnectionModal(_cog(), 1, PROFILE).player_path.to_component_dict()
    field = asyncio.run(build())
    assert field["label"] == "Player path ({id} = player ID)" and field["placeholder"] == "/v1/players/{id}"


@pytest.mark.parametrize("answer, fragment", [
    (FetchResult(0), "didn't answer"),
    (FetchResult(202), "still looking up this player"),
    (FetchResult(401), "key"),
    (FetchResult(404), "doesn't know this player"),
    (FetchResult(200), "not with player data"),
])
def test_test_report_explains_failures(answer, fragment):
    assert fragment in menu.test_report(answer, PROFILE)


def test_alliances_entry_has_player_sync_and_even_rows():
    import cogs.bot_main_menu as mm

    async def build():
        view = mm.AllianceManagementEntryView(types.SimpleNamespace(), [], mm.TIER_GLOBAL)
        return [(item.row, getattr(item, "label", None)) for item in view.children
                if getattr(item, "custom_id", "").startswith("alliance_entry_") and item.row >= 2]

    rows = {}
    for row, label in asyncio.run(build()):
        rows.setdefault(row, []).append(label)
    assert rows[2] == ["Add Alliance", "Self-Registration", "Transfer Members", "Export Members"]
    assert rows[3] == ["Member States", "Player Sync", "Main Menu"]


def _apply(make_modal, **values):
    async def run():
        modal = make_modal()
        for name, value in values.items():
            getattr(modal, name)._value = value
        return await modal.apply()
    return asyncio.run(run())


def _connection(base_url):
    return _apply(lambda: menu.ConnectionModal(_cog(), 1, sync.load_setting("profile")),
                  base_url=base_url, player_path="/p/{id}")


def _import(base_url):
    return _apply(lambda: menu.ImportModal(_cog(), 1),
                  text=export_profile(normalise({**PROFILE, "base_url": base_url})))


@pytest.mark.parametrize("save", [_connection, _import])
def test_new_site_clears_the_key(dbs, save):
    sync.save_setting("profile", PROFILE)
    sync.save_setting("key", "Bearer secret-key-1234")
    error, (icon, text) = save("https://other.example.com")
    assert error is None and sync.load_setting("key") == ""
    assert "the old key was removed" in text and icon == theme.infoIcon


@pytest.mark.parametrize("save", [_connection, _import])
def test_same_site_keeps_the_key(dbs, save):
    sync.save_setting("profile", PROFILE)
    sync.save_setting("key", "Bearer secret-key-1234")
    error, (icon, text) = save("https://api.example.com/v2")
    assert error is None and sync.load_setting("key") == "Bearer secret-key-1234"
    assert "cleared" not in text and icon == theme.verifiedIcon


def test_hub_shows_the_result_icon(dbs):
    async def build():
        view = menu.PlayerSyncView(_cog(), 1, (theme.deniedIcon, "Something failed."))
        return await view.build_embed()
    assert f"{theme.deniedIcon} Something failed." in asyncio.run(build()).description


def test_field_paths_show_the_result_line(dbs):
    async def build():
        view = menu.FieldPickView(_cog(), 1, (theme.verifiedIcon, "Name path saved."))
        return await view.build_embed()
    description = asyncio.run(build()).description
    assert description.endswith(f"{theme.verifiedIcon} Name path saved.")


def test_queue_results_only_queued_is_success():
    assert menu.queue_result("queued")[0] == theme.verifiedIcon
    assert menu.queue_result("busy")[0] != theme.verifiedIcon
    assert menu.queue_result("unavailable")[0] != theme.verifiedIcon


@pytest.mark.parametrize("answer, icon", [(FetchResult(200, {"player": {}}), "verifiedIcon"),
                                          (FetchResult(404), "deniedIcon"), (FetchResult(0), "deniedIcon")])
def test_test_result_icon(dbs, monkeypatch, answer, icon):
    sync.save_setting("profile", PROFILE)
    shown = []

    async def allow(*args):
        return True

    async def fetch(*args):
        return answer

    async def show(cog, interaction, last_result=None):
        shown.append(last_result)

    async def defer():
        pass

    monkeypatch.setattr(menu, "require_global_admin", allow)
    monkeypatch.setattr(menu, "check_interaction_user", allow)
    monkeypatch.setattr(sync, "fetch_player", fetch)
    monkeypatch.setattr(menu, "show_player_sync", show)
    inter = types.SimpleNamespace(response=types.SimpleNamespace(defer=defer))
    cog = types.SimpleNamespace(session=lambda: None)

    async def run():
        modal = menu.TestModal(cog, 1)
        modal.fid._value = "123"
        await modal.on_submit(inter)
    asyncio.run(run())
    assert shown[0][0] == getattr(theme, icon)


def test_auto_sync_can_be_turned_off_when_not_set_up(dbs):
    sync.save_setting("enabled", True)
    view, _ = _build()
    toggle = next(item for item in view.children if item.label.startswith("Auto Sync"))
    assert not toggle.disabled


def _toggle_text(last_queued):
    if last_queued:
        sync.save_setting("last_queued", last_queued)
    sync.save_setting("profile", PROFILE)
    seen = []

    async def run():
        view = menu.PlayerSyncView(_cog(), 1)

        async def show(interaction):
            seen.append(view.last_result)
        view.show = show
        await view._on_toggle(None)
    asyncio.run(run())
    return seen[0][1]


def test_toggle_on_says_first_run_soon_when_due(dbs):
    assert "within 5 minutes" in _toggle_text(None)


def test_toggle_on_names_next_due_time(dbs):
    last = datetime.now(timezone.utc).replace(microsecond=0)
    text = _toggle_text(last)
    due = int(last.timestamp()) + 24 * 3600
    assert "within 5 minutes" not in text and f"<t:{due}:R>" in text


def test_modal_errors_are_reported(monkeypatch):
    reported = []

    async def report(interaction, where, error):
        reported.append(where)

    monkeypatch.setattr(menu, "report_failed_click", report)

    async def run():
        await menu.TestModal(_cog(), 1).on_error(None, RuntimeError("boom"))
    asyncio.run(run())
    assert reported == ["TestModal"]


@pytest.mark.parametrize("last_run", [{"finished_at": "2026-10-10T08:00:00+00:00"}, {"scope": "All"},
                                      {"finished_at": "garbage", "checked": "x"}])
def test_last_run_line_survives_odd_summaries(last_run):
    assert isinstance(menu._last_run_line(last_run), str)


def _hub_calls(monkeypatch, is_global):
    rendered, denied = [], []

    async def render(cog, interaction, last_result=None):
        rendered.append(last_result)

    async def send_message(text, ephemeral):
        denied.append(text)

    monkeypatch.setattr(menu.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, is_global)))
    monkeypatch.setattr(menu, "show_player_sync", render)
    return rendered, denied, types.SimpleNamespace(user=types.SimpleNamespace(id=1),
                                                   response=types.SimpleNamespace(send_message=send_message))


@pytest.mark.parametrize("is_global", [True, False])
def test_opening_the_hub_needs_a_global_admin(monkeypatch, is_global):
    rendered, denied, inter = _hub_calls(monkeypatch, is_global)
    asyncio.run(menu.open_player_sync(_cog(), inter))
    assert (rendered == [None]) is is_global and bool(denied) is not is_global


@pytest.mark.parametrize("hours, shown", [(6, "6h"), (24, "1d"), (53, "2d5h")])
def test_interval_modal_shows_the_given_hours(hours, shown):
    async def build():
        return menu.ScheduleModal(_cog(), 1, sync.SYNC, hours).when.default
    assert asyncio.run(build()) == shown


def test_rendering_the_hub_skips_the_admin_check(dbs, monkeypatch):
    edits = []

    async def edit(interaction, **kwargs):
        edits.append(kwargs)

    monkeypatch.setattr(menu.PermissionManager, "is_admin", staticmethod(lambda user_id: (False, False)))
    monkeypatch.setattr(menu, "safe_edit_message", edit)
    inter = types.SimpleNamespace(user=types.SimpleNamespace(id=1))
    asyncio.run(menu.show_player_sync(_cog(), inter, (theme.verifiedIcon, "Saved.")))
    assert len(edits) == 1 and "Saved." in edits[0]["embed"].description


def test_export_reply_has_a_title_and_no_key(dbs):
    sync.save_setting("profile", PROFILE)
    sync.save_setting("key", "Bearer secret-key-1234")
    sent = []

    async def send_message(**kwargs):
        sent.append(kwargs)

    async def run():
        view = menu.PlayerSyncView(_cog(), 1)
        await view._on_export(types.SimpleNamespace(response=types.SimpleNamespace(send_message=send_message)))
    asyncio.run(run())
    embed, file = sent[0]["embed"], sent[0]["file"]
    assert sent[0]["ephemeral"] and embed.title and file.filename == "api-profile.json"
    assert b"secret-key" not in file.fp.read()


def test_hub_guide_lines_follow_the_button_order(dbs):
    _, embed = _build()
    text = embed.description[embed.description.rindex(theme.lowerDivider):]
    order = ["**Interval**", "**Channels**", "**Connection**", "**API Key**", "**Fields**", "**Roster**",
             "**Troop Tiers**", "**Limits**", "**Test**"]
    assert [text.index(name) for name in order] == sorted(text.index(name) for name in order)


# --- Channels: the Sync Log per alliance, auto-delete and how long results stay -----------

ALLIANCES = [(10, "Wolves"), (20, "Bears")]


@pytest.fixture
def alliances(dbs, monkeypatch):
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: list(ALLIANCES)))
    return dbs


def _channels(alliance_id=None, last_result=None, run=None):
    async def build():
        view = menu.ChannelsView(_cog(), 1, alliance_id, last_result)
        if run:
            await run(view)
        return view, await view.build_embed()
    return asyncio.run(build())


def _channel_rows(view):
    rows = {}
    for item in view.children:
        rows.setdefault(item.row, []).append(getattr(item, "label", None) or item.placeholder)
    return [rows[r] for r in sorted(rows)]


def test_channels_layout_before_an_alliance_is_picked(alliances):
    view, embed = _channels()
    assert _channel_rows(view) == [["Pick an alliance to set its Sync Log"], ["Set Channel", "Clear"],
                                   ["Keep: Changes", "Delete After", "Back"]]
    disabled = {item.label for item in view.children if getattr(item, "disabled", False)}
    assert disabled == {"Set Channel", "Clear"}
    assert "**Wolves:** Not set" in embed.description and "**Bears:** Not set" in embed.description
    assert "**Keep:** Changes, other results are deleted after 5 minutes" in embed.description


def test_channels_shows_the_picked_alliance(alliances):
    sync.set_sync_channel(10, 555)
    view, embed = _channels(10)
    assert "**Wolves:** <#555>" in embed.description and "**Picked:** Wolves, Sync Log <#555>" in embed.description
    assert not any(getattr(item, "disabled", False) for item in view.children)
    select = view.children[0]
    assert [o.default for o in select.options] == [True, False]


def test_channels_single_alliance_is_picked_for_you(dbs, monkeypatch):
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: [(10, "Wolves")]))
    view, _ = _channels()
    assert view.alliance_id == 10


def test_channels_pick_and_clear(alliances, monkeypatch):
    async def no_edit(interaction, **kwargs):
        pass
    monkeypatch.setattr(menu, "safe_edit_message", no_edit)

    async def pick(view):
        await view.build_embed()
        await view.apply_pick(None, "sync", 555)
    view, embed = _channels(20, run=pick)
    assert sync.sync_channels().get("20") == 555
    assert f"{theme.verifiedIcon} Sync results for Bears now go to <#555>." in embed.description

    async def clear(view):
        await view.build_embed()
        await view._on_clear(None)
    view, embed = _channels(20, run=clear)
    assert sync.sync_channels().get("20") is None and "Sync Log cleared for Bears." in embed.description


def test_channels_keep_cycles_through_the_modes(alliances, monkeypatch):
    async def no_edit(interaction, **kwargs):
        pass
    monkeypatch.setattr(menu, "safe_edit_message", no_edit)

    async def cycle(view):
        await view._on_keep(None)
    seen = []
    for mode, label, style in (("none", "Keep: None", "success"), ("all", "Keep: All", "secondary"),
                               ("changes", "Keep: Changes", "success")):
        view, embed = _channels(run=cycle)
        buttons = {getattr(item, "label", None): item for item in view.children}
        assert sync.load_setting("keep") == mode and buttons[label].style.name == style
        seen.append((buttons["Delete After"].disabled, embed.description))
    assert [disabled for disabled, _ in seen] == [False, True, False]
    assert "Keep is set to None, every result is deleted after 5 minutes." in seen[0][1]
    assert "Keep is set to All, results stay in the channel." in seen[1][1]


@pytest.mark.parametrize("value, saved", [("30", 30), ("0", 5), ("1441", 5), ("abc", 5)])
def test_delete_after_modal(alliances, value, saved):
    error, done = _apply(lambda: menu.DeleteAfterModal(_cog(), 1, 5, 10), number=value)
    assert sync.load_setting("keep_minutes") == saved
    if saved == 30:
        assert error is None and "30 minutes" in done[1]
    else:
        assert "from 1 to 1440" in error


def test_delete_after_modal_returns_to_channels_with_the_alliance(alliances, monkeypatch):
    shown = []

    async def edit(interaction, **kwargs):
        shown.append(kwargs["embed"].description)
    monkeypatch.setattr(menu, "safe_edit_message", edit)

    async def run():
        await menu.DeleteAfterModal(_cog(), 1, 5, 10).show_saved(None, (theme.verifiedIcon, "Saved."))
    asyncio.run(run())
    assert "**Picked:** Wolves" in shown[0] and shown[0].endswith("Saved.")


# --- Channel Setup: the alliance's Sync Log row edits the same setting ---------------------

def _channel_setup(alliance_id=10):
    import cogs.alliance_channels as channels

    async def build():
        return channels.ChannelSetupView(alliance_id, "Wolves", types.SimpleNamespace())
    return asyncio.run(build())


def test_channel_setup_has_a_sync_log_row(dbs):
    view = _channel_setup()
    rows = {}
    for item in view.children:
        rows.setdefault(item.row, []).append(item.label)
    assert rows == {0: ["Set ID Channel", "Clear"], 1: ["Set Activity Log", "Clear"],
                    2: ["Set Redemption Log", "Clear"], 3: ["Set Sync Log", "Clear"], 4: ["Back"]}


def test_channel_setup_sync_log_shares_the_player_sync_setting(dbs, monkeypatch):
    view = _channel_setup()
    monkeypatch.setattr(view, "_get_id_channel", lambda: None)
    monkeypatch.setattr(view, "_get_activity_log_channel", lambda: None)
    inter = types.SimpleNamespace(guild_id=1, user=types.SimpleNamespace(id=1))
    asyncio.run(view.apply_pick(inter, "sync", 555))
    assert sync.sync_channels().get("10") == 555
    assert "**Sync Log**\n└ <#555>\n└ Posts the changes Player Sync finds" in asyncio.run(view.build_embed(None)).description
    view._clear_sync_log(guild_id=1)
    assert "**Sync Log**\n└ _(none)_" in asyncio.run(view.build_embed(None)).description


def test_hub_edit_name_renames_off_the_event_loop(dbs, monkeypatch):
    import threading
    import cogs.alliance as alliance
    renamed = []
    monkeypatch.setattr(alliance, "rename_alliance",
                        lambda aid, name: renamed.append((aid, name, threading.current_thread() is threading.main_thread())))

    async def run():
        modal = alliance.EditNameModal(10, "Old")
        modal.name_input._value = " New "

        async def edit_message(**kw):
            pass
        await modal.on_submit(types.SimpleNamespace(response=types.SimpleNamespace(edit_message=edit_message)))
    asyncio.run(run())
    assert renamed == [(10, "New", False)]


# --- Roster: one request per alliance -------------------------------------------------------

ROSTER = normalise({**PROFILE, "roster_path": "/a/{kingdom}/{tag}", "roster_list": "members", "roster_id": "id",
                    "roster_fields": {"name": "nick_name"}})


def _roster_view(alliances_list=()):
    async def build():
        view = menu.RosterView(_cog(), 1)
        return view, await view.build_embed()
    return asyncio.run(build())


def test_hub_roster_status(dbs):
    assert "**Roster:** Off" in _build()[1].description
    sync.save_setting("profile", ROSTER)
    assert "**Roster:** Ready, add an alliance tag to use it" in _build()[1].description
    sync.save_tag(10, "WLF")
    assert "**Roster:** On for 1 alliance" in _build()[1].description


def test_roster_view_lists_paths_and_tags(alliances):
    sync.save_setting("profile", ROSTER)
    sync.save_tag(10, "WLF")
    view, embed = _roster_view()
    assert [item.label for item in view.children if item.row == 2] == ["Roster Paths", "Back"]
    assert "**Setup:** Ready" in embed.description and "**Name:** `nick_name`" in embed.description
    assert "**Wolves:** `WLF`, but needs its state set" in embed.description
    assert "**Bears:** no tag" in embed.description and "troop tiers" not in embed.description


def test_roster_view_explains_the_weekly_troop_sync(alliances):
    sync.save_setting("profile", {**ROSTER, "fields": {**ROSTER["fields"], "infantry_tier": "t"}})
    assert menu.TROOPS_NOTE in _roster_view()[1].description


def test_roster_path_modal_saves_and_checks_the_tag_placeholder(dbs):
    make = lambda: menu.RosterPathModal(_cog(), 1, sync.load_setting("profile"))
    error, _ = _apply(make, roster_path="/a/{kingdom}", roster_list="members", roster_id="id")
    assert "Put {tag} in the roster path" in error
    error, done = _apply(make, roster_path="/a/{kingdom}/{tag}", roster_list="members", roster_id="id")
    assert error is None and sync.load_setting("profile")["roster_list"] == "members"


def test_tag_modal_saves_and_clears(dbs):
    make = lambda: menu.TagModal(_cog(), 1, "10", "Wolves", None)
    assert _apply(make, tag=" WLF ")[1][1] == "Tag for Wolves saved."
    assert sync.load_setting("tags") == {"10": "WLF"}
    assert _apply(make, tag="")[1][1] == "Wolves has no tag."
    assert sync.load_setting("tags") == {}


def test_roster_field_modal_saves_into_the_roster_paths(dbs):
    make = lambda: menu.FieldPathModal(_cog(), 1, "power", "", "roster_fields")
    _apply(make, path="power")
    profile = sync.load_setting("profile")
    assert profile["roster_fields"]["power"] == "power" and profile["fields"]["power"] == ""


def test_roster_modals_fit_discord_limits(dbs):
    async def build():
        modals = [menu.RosterPathModal(_cog(), 1, ROSTER), menu.TagModal(_cog(), 1, "10", "W" * 80, None)]
        modals += [menu.FieldPathModal(_cog(), 1, field, "", "roster_fields") for field in sync.ROSTER_FIELDS]
        return [(m.title, [c.to_component_dict() for c in m.children]) for m in modals]
    for title, components in asyncio.run(build()):
        assert len(title) <= 45
        assert all(len(c["label"]) <= 45 and len(c.get("placeholder") or "") <= 100 for c in components)


# --- Troop Tiers: schedule, alliances and the cost guard ---------------------------------

TROOP_ROSTER = normalise({**ROSTER, "fields": {**ROSTER["fields"], "infantry_tier": "troops.infantry.tier"}})


def _set_alliance(alliance_id, name, tag, members):
    with closing(sqlite3.connect("db/alliance.sqlite")) as conn:
        conn.execute("INSERT INTO alliance_list (alliance_id, name, kid, multistate) VALUES (?, ?, 172, 0)",
                     (alliance_id, name))
        conn.commit()
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        conn.executemany("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (?, ?, 40, 172, ?)",
                         [(alliance_id * 1000 + n, f"P{n}", str(alliance_id)) for n in range(members)])
        conn.commit()
    if tag:
        sync.save_tag(alliance_id, tag)


@pytest.fixture
def troops(alliances):
    sync.save_setting("profile", TROOP_ROSTER)
    _set_alliance(10, "Wolves", "WLF", 160)
    _set_alliance(20, "Bears", "BRS", 40)
    return alliances


def _troop_view(cog=None, last_result=None):
    async def build():
        view = menu.TroopTiersView(cog or _cog(), 1, last_result)
        return view, await view.build_embed()
    return asyncio.run(build())


@pytest.mark.parametrize("profile, note", [(PROFILE, menu.TROOPS_NEED_FIELDS),
                                           (normalise({**PROFILE, "fields": {**PROFILE["fields"], "infantry_tier": "t"}}),
                                            menu.TROOPS_WITH_SYNC)])
def test_troop_tiers_explains_when_checks_arent_needed(dbs, profile, note):
    sync.save_setting("profile", profile)
    view, embed = _troop_view()
    assert note in embed.description and [item.label for item in view.children] == ["Back"]


def test_troop_tiers_waits_for_a_roster_tag(alliances):
    sync.save_setting("profile", TROOP_ROSTER)
    _set_alliance(10, "Wolves", None, 160)
    view, embed = _troop_view()
    assert menu.TROOPS_WITH_SYNC in embed.description and [item.label for item in view.children] == ["Back"]
    assert "**Troop checks:** Updated with every sync" in _build()[1].description


def test_troop_tiers_shows_schedule_cost_and_alliances(troops):
    view, embed = _troop_view()
    text = embed.description
    assert "**Schedule:** Every week" in text and "All 2 alliances with a roster tag" in text
    assert "**Each check:** `200` requests, about 7 minutes" in text
    assert "About `29` for troop checks, of your `1,000` limit" in text
    assert "**Next check:** within 5 minutes" in text and theme.warnIcon not in text
    schedule, picked = view.children[0], view.children[1]
    assert schedule.placeholder == "Schedule: Every week" and schedule.options[-1].value == menu.CUSTOM
    assert [o.default for o in picked.options] == [True, True] and picked.max_values == 2
    assert [item.label for item in view.children[2:]] == ["Check Now", "Check Alliance", "Back"]


def test_troop_tiers_warns_when_the_schedule_asks_too_much(troops):
    sync.save_setting("troop_interval", 1)
    _, embed = _troop_view()
    assert f"{theme.warnIcon} That's 4,800 requests a day, more than your daily limit of 1,000." in embed.description


def _select(values):
    return types.SimpleNamespace(data={"values": values}, user=types.SimpleNamespace(id=1))


def _no_edit(monkeypatch):
    shown = []

    async def edit(interaction, **kwargs):
        shown.append(kwargs)
    monkeypatch.setattr(menu, "safe_edit_message", edit)
    return shown


@pytest.mark.parametrize("picked, stored", [(["10", "20"], []), (["20"], ["20"])])
def test_picking_alliances_saves_them(troops, monkeypatch, picked, stored):
    shown = _no_edit(monkeypatch)
    view, _ = _troop_view()
    asyncio.run(view._on_alliances(_select(picked)))
    assert sync.load_setting("troop_alliances") == stored and "Saved." in shown[0]["embed"].description
    if stored:
        assert "Bears (1 of 2 with a roster tag)" in shown[0]["embed"].description


class FakeResponse:
    def __init__(self):
        self.sent, self.modal, self.edited, self.deferred = None, None, None, False

    async def send_message(self, content=None, **kwargs):
        self.sent = {"content": content, **kwargs}

    async def send_modal(self, modal):
        self.modal = modal

    async def edit_message(self, **kwargs):
        self.edited = kwargs

    async def defer(self):
        self.deferred = True


class FakeMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)


class FakeInteraction:
    def __init__(self, message=None):
        self.response, self.message = FakeResponse(), message or FakeMessage()
        self.user = types.SimpleNamespace(id=1)
        self.deleted = False

    async def original_response(self):
        return "dialog"

    async def delete_original_response(self):
        self.deleted = True


def test_a_preset_that_fits_is_saved_at_once(troops, monkeypatch):
    shown = _no_edit(monkeypatch)
    view, _ = _troop_view()
    asyncio.run(view._on_schedule(types.SimpleNamespace(**vars(FakeInteraction()), data={"values": ["24"]})))
    assert sync.load_setting("troop_interval") == 24
    assert "Troop tiers are checked every day." in shown[0]["embed"].description


def test_custom_opens_the_box_with_the_current_schedule(troops):
    sync.save_setting("troop_interval", 53)
    view, _ = _troop_view()
    inter = FakeInteraction()
    inter.data = {"values": [menu.CUSTOM]}
    asyncio.run(view._on_schedule(inter))
    assert isinstance(inter.response.modal, menu.ScheduleModal) and inter.response.modal.when.default == "2d5h"


def _submit(modal, text, inter=None):
    modal.when._value = text
    inter = inter or FakeInteraction()

    async def allow(*args):
        return True
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(menu, "require_global_admin", allow)
        patch.setattr(menu, "check_interaction_user", allow)
        asyncio.run(modal.on_submit(inter))
    return inter


@pytest.mark.parametrize("text", ["soon", "0h", "31d", "5m"])
def test_schedule_box_refuses_bad_times(troops, text):
    inter = _submit(menu.ScheduleModal(_cog(), 1, sync.TROOP_CHECK, 168), text)
    assert menu.SCHEDULE_FORMAT in inter.response.sent["content"] and inter.response.sent["ephemeral"]
    assert sync.load_setting("troop_interval") == 168


def test_a_costly_schedule_asks_first(troops):
    parent = FakeMessage()
    inter = _submit(menu.ScheduleModal(_cog(), 1, sync.TROOP_CHECK, 168), "1h", FakeInteraction(parent))
    sent = inter.response.sent
    assert sent["ephemeral"] and isinstance(sent["view"], menu.ScheduleConfirmView)
    text = sent["embed"].description
    assert text.startswith("Checking troop tiers every hour takes 200 requests and about 7 minutes each time. "
                           "That's 4,800 requests a day.")
    assert text.endswith("Save it anyway?") and sync.load_setting("troop_interval") == 168
    assert sent["view"].parent_message is parent and sent["view"].message == "dialog"
    assert [b.label for b in sent["view"].children] == ["Save Anyway", "Change It"]


def test_save_anyway_saves_and_updates_the_menu(troops):
    parent = FakeMessage()
    confirm = asyncio.run(_confirm(parent))
    inter = FakeInteraction()
    asyncio.run(confirm._on_save(inter))
    assert sync.load_setting("troop_interval") == 1 and inter.deleted
    assert "Troop tiers are checked every hour." in parent.edits[0]["embed"].description


async def _confirm(parent, kind=sync.TROOP_CHECK, hours=1):
    return menu.ScheduleConfirmView(_cog(), 1, kind, hours, parent)


def test_change_it_reopens_the_box_and_a_fitting_answer_closes_the_dialog(troops):
    parent = FakeMessage()
    confirm = asyncio.run(_confirm(parent))
    confirm.message = "dialog"
    inter = FakeInteraction(FakeMessage())
    asyncio.run(confirm._on_change(inter))
    modal = inter.response.modal
    assert modal.when.default == "1h" and modal.confirm is confirm
    answer = _submit(modal, "3d", FakeInteraction(FakeMessage()))
    assert sync.load_setting("troop_interval") == 72 and answer.deleted and confirm.is_finished()
    assert "every 3 days" in parent.edits[0]["embed"].description


def test_change_it_to_another_costly_time_updates_the_dialog(troops):
    confirm = asyncio.run(_confirm(FakeMessage()))
    confirm.message = "dialog"
    answer = _submit(menu.ScheduleModal(_cog(), 1, sync.TROOP_CHECK, 1, confirm), "2h")
    view = answer.response.edited["view"]
    assert isinstance(view, menu.ScheduleConfirmView) and view.hours == 2 and view.message == "dialog"
    assert sync.load_setting("troop_interval") == 168


def test_sync_interval_uses_the_same_box_and_guard(troops):
    sync.save_setting("profile", {**TROOP_ROSTER, "per_day": 10})
    inter = _submit(menu.ScheduleModal(_cog(), 1, sync.SYNC, 24), "1h")
    assert inter.response.sent["embed"].description.startswith("Syncing every hour takes 2 requests")
    assert sync.load_setting("interval") == 24


def test_hub_shows_the_troop_check_schedule(troops):
    assert "**Troop checks:** Every week" in _build()[1].description
    sync.save_setting("troop_interval", 0)
    assert "**Troop checks:** Off" in _build()[1].description


def test_troop_alliance_pick_lists_only_roster_alliances(troops, monkeypatch):
    _set_alliance(30, "Owls", None, 5)
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: [*ALLIANCES, (30, "Owls")]))

    async def build():
        view = menu.TroopAlliancePickView(_cog(), 1)
        await view.build_embed()
        return view
    assert [o.label for o in asyncio.run(build()).children[0].options] == ["Wolves", "Bears"]
