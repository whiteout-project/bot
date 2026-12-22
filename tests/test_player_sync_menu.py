"""Player Sync menu: hub layout, gating until set up, Test report and the Alliances entry."""
import asyncio
import sqlite3
import types
from contextlib import closing
from datetime import datetime, timezone

import discord
import pytest

from v2_text import v2_text

import cogs.alliance_api_menu as menu
import cogs.alliance_api_sync as sync
from cogs.alliance_api_sync import FetchResult, export_profile, normalise
from cogs.pimp_my_bot import theme

PROFILE = normalise({"base_url": "https://api.example.com", "player_path": "/p/{id}",
                     "fields": {"name": "player.name", "level": "player.tc", "power": "player.power"}})


def _cog(job=None):
    return types.SimpleNamespace(sync_job=lambda: job)


def _view(cog=None):
    return types.SimpleNamespace(cog=cog or _cog(), original_user_id=1)


def _screen(view_class, *args, job=None):
    """(the screen, its text)"""
    async def build():
        view = view_class(_cog(job), 1, *args)
        await view.build()
        return view, v2_text(view)
    return asyncio.run(build())


def _named(view, label):
    return next(item for item in view.walk_children() if getattr(item, "label", None) == label)


def _setting(view, name):
    """The button beside a setting."""
    return next(item.accessory for item in view.walk_children()
                if isinstance(item, discord.ui.Section) and f"**{name}**" in item.children[0].content)


def _menus(view):
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Select)]


def test_setup_lists_the_fields_that_are_set(dbs):
    assert "None yet" in _screen(menu.ApiSetupView)[1]
    sync.save_setting("profile", PROFILE)
    assert f"Name, {menu.FIELD_LABELS['level']} and Power" in _screen(menu.ApiSetupView)[1]


def test_setup_says_what_is_in_backups(dbs):
    assert "Setup files leave out your API key. Bot backups include it" in _screen(menu.ApiSetupView)[1]


def test_hub_shows_running_job(dbs):
    assert "**Syncing**" in _screen(menu.PlayerSyncView, job={"status": "active", "details": {}})[1]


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
        return menu.FieldPathModal(_view(), field, "").path.to_component_dict()
    component = asyncio.run(build())
    assert len(component["label"]) <= 45 and len(component["placeholder"]) <= 100


def test_hub_names_troop_fields_once():
    profile = normalise({**PROFILE, "fields": {"name": "n", "infantry_tier": "a", "marksman_tier": "b"}})
    assert menu._fields_text(profile) == "Name and Troops"


def test_connection_modal_names_the_id_placeholder():
    async def build():
        return menu.ConnectionModal(_view(), PROFILE).player_path.to_component_dict()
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


def _apply(make_modal, **values):
    async def run():
        modal = make_modal()
        for name, value in values.items():
            getattr(modal, name)._value = value
        return await modal.apply()
    return asyncio.run(run())


def _connection(base_url):
    return _apply(lambda: menu.ConnectionModal(_view(), sync.load_setting("profile")),
                  base_url=base_url, player_path="/p/{id}")


def _import(base_url):
    class Upload:
        async def read(self):
            return export_profile(normalise({**PROFILE, "base_url": base_url})).encode()

    async def run():
        modal = menu.ImportModal(_view(), None)
        modal.file._values = [Upload()]
        return await modal.apply()
    return asyncio.run(run())


@pytest.mark.parametrize("save", [_connection, _import])
def test_new_site_clears_the_key(dbs, save):
    sync.save_setting("profile", PROFILE)
    sync.save_setting("key", "Bearer secret-key-1234")
    error, text = save("https://other.example.com")
    assert error is None and sync.load_setting("key") == ""
    assert "the old key was removed" in text and text.startswith(theme.infoIcon)


@pytest.mark.parametrize("save", [_connection, _import])
def test_same_site_keeps_the_key(dbs, save):
    sync.save_setting("profile", PROFILE)
    sync.save_setting("key", "Bearer secret-key-1234")
    error, text = save("https://api.example.com/v2")
    assert error is None and sync.load_setting("key") == "Bearer secret-key-1234"
    assert "removed" not in text and text.startswith(theme.verifiedIcon)


def test_queue_results_only_queued_is_success():
    assert menu.queue_result("queued").startswith(theme.verifiedIcon)
    assert not menu.queue_result("busy").startswith(theme.verifiedIcon)
    assert not menu.queue_result("unavailable").startswith(theme.verifiedIcon)


@pytest.mark.parametrize("answer, icon", [(FetchResult(200, {"player": {}}), "verifiedIcon"),
                                          (FetchResult(404), "deniedIcon"), (FetchResult(0), "deniedIcon")])
def test_test_result_icon(dbs, monkeypatch, answer, icon):
    sync.save_setting("profile", PROFILE)

    async def fetch(*args):
        return answer
    monkeypatch.setattr(sync, "fetch_player", fetch)
    error, text = _apply(lambda: menu.TestModal(_view(types.SimpleNamespace(session=lambda: None)), None), fid="123")
    assert error is None and text.startswith(getattr(theme, icon))


def test_auto_sync_can_be_turned_off_when_not_set_up(dbs):
    sync.save_setting("enabled", True)
    assert not _setting(_screen(menu.PlayerSyncView)[0], "Auto Sync").disabled


def _toggle_text(last_queued):
    if last_queued:
        sync.save_setting("last_queued", last_queued)
    sync.save_setting("profile", PROFILE)
    seen = []

    async def run():
        view = menu.PlayerSyncView(_cog(), 1)

        async def refresh(interaction, notice):
            seen.append(notice)
        view.refresh = refresh
        await view._toggle(None)
    asyncio.run(run())
    return seen[0]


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
        await menu.TestModal(_view(), None).on_error(None, RuntimeError("boom"))
    asyncio.run(run())
    assert reported == ["TestModal"]


@pytest.mark.parametrize("last_run", [{"finished_at": "2026-10-10T08:00:00+00:00"}, {"scope": "All"},
                                      {"finished_at": "garbage", "checked": "x"}])
def test_last_run_line_survives_odd_summaries(last_run):
    assert isinstance(menu._last_run_line(last_run), str)


@pytest.mark.parametrize("is_global", [True, False])
def test_opening_the_hub_needs_a_global_admin(dbs, monkeypatch, is_global):
    shown, denied = [], []

    async def edit_message(**kwargs):
        shown.append(kwargs)

    async def send_message(text, ephemeral):
        denied.append(text)
    monkeypatch.setattr(menu.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, is_global)))
    inter = types.SimpleNamespace(user=types.SimpleNamespace(id=1), guild=None, response=types.SimpleNamespace(
        send_message=send_message, edit_message=edit_message, is_done=lambda: False))
    asyncio.run(menu.open_player_sync(_cog(), inter))
    assert bool(shown) is is_global and bool(denied) is not is_global


@pytest.mark.parametrize("hours, shown", [(6, "6h"), (24, "1d"), (53, "2d5h")])
def test_interval_modal_shows_the_given_hours(hours, shown):
    async def build():
        return menu.ScheduleModal(_view(), sync.SYNC, hours).when.default
    assert asyncio.run(build()) == shown


# --- Channels: the Sync Log per alliance, auto-delete and how long results stay -----------

ALLIANCES = [(10, "Wolves"), (20, "Bears")]


@pytest.fixture
def alliances(dbs, monkeypatch):
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: list(ALLIANCES)))
    return dbs


def test_channels_before_an_alliance_is_picked(alliances):
    view, text = _screen(menu.ChannelsView)
    assert [o.label for o in _menus(view)[0].options] == ["Wolves", "Bears"]
    assert not any(isinstance(item, discord.ui.ChannelSelect) for item in view.walk_children())
    assert "Changes stay, other results are deleted after 5 minutes" in text and "<#" not in text


def test_channels_shows_the_picked_alliance(alliances):
    sync.set_sync_channel(10, 555)
    view, text = _screen(menu.ChannelsView, 10)
    assert "**Wolves** · <#555>" in text and not _setting(view, "Wolves").disabled
    assert [o.default for o in _menus(view)[0].options] == [True, False]


def test_channels_single_alliance_is_picked_for_you(dbs, monkeypatch):
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: [(10, "Wolves")]))
    view, _ = _screen(menu.ChannelsView)
    assert view.alliance_id == 10 and not _menus(view)


@pytest.mark.parametrize("value, saved", [("30", 30), ("0", 5), ("1441", 5), ("abc", 5)])
def test_delete_after_modal(alliances, value, saved):
    error, done = _apply(lambda: menu.DeleteAfterModal(_view(), 5), minutes=value)
    assert sync.load_setting("keep_minutes") == saved
    if saved == 30:
        assert error is None and "30 minutes" in done
    else:
        assert "from 1 to 1440" in error


# --- Roster: one request per alliance -------------------------------------------------------

ROSTER = normalise({**PROFILE, "roster_path": "/a/{kingdom}/{tag}", "roster_list": "members", "roster_id": "id",
                    "roster_fields": {"name": "nick_name"}})


def test_roster_status(dbs):
    assert "one request. Off" in _screen(menu.ApiSetupView)[1]
    sync.save_setting("profile", ROSTER)
    assert "Ready, add an alliance tag to use it" in _screen(menu.ApiSetupView)[1]
    sync.save_tag(10, "WLF")
    assert "On for 1 alliance" in _screen(menu.ApiSetupView)[1]


def test_roster_view_lists_paths_and_tags(alliances):
    sync.save_setting("profile", ROSTER)
    sync.save_tag(10, "WLF")
    _, text = _screen(menu.RosterView)
    assert f"{theme.verifiedIcon} Ready" in text and "**Name:** `nick_name`" in text
    assert "**Wolves:** `WLF`, but needs its state set" in text
    assert "**Bears:** no tag" in text and "troop tiers" not in text


def test_roster_view_explains_the_troop_checks(alliances):
    sync.save_setting("profile", {**ROSTER, "fields": {**ROSTER["fields"], "infantry_tier": "t"}})
    assert "Rosters leave out troop tiers" in _screen(menu.RosterView)[1]


def test_roster_path_modal_saves_and_checks_the_tag_placeholder(dbs):
    make = lambda: menu.RosterPathModal(_view(), sync.load_setting("profile"))
    error, _ = _apply(make, roster_path="/a/{kingdom}", roster_list="members", roster_id="id")
    assert "Put {tag} in the roster path" in error
    error, done = _apply(make, roster_path="/a/{kingdom}/{tag}", roster_list="members", roster_id="id")
    assert error is None and sync.load_setting("profile")["roster_list"] == "members"


def test_tag_modal_saves_and_clears(dbs):
    make = lambda: menu.TagModal(_view(), "10", "Wolves", None)
    assert _apply(make, tag=" WLF ")[1].endswith("Tag for Wolves saved.")
    assert sync.load_setting("tags") == {"10": "WLF"}
    assert _apply(make, tag="")[1].endswith("Wolves has no tag.")
    assert sync.load_setting("tags") == {}


def test_roster_field_modal_saves_into_the_roster_paths(dbs):
    make = lambda: menu.FieldPathModal(_view(), "power", "", "roster_fields")
    _apply(make, path="power")
    profile = sync.load_setting("profile")
    assert profile["roster_fields"]["power"] == "power" and profile["fields"]["power"] == ""


def test_roster_modals_fit_discord_limits(dbs):
    async def build():
        modals = [menu.RosterPathModal(_view(), ROSTER), menu.TagModal(_view(), "10", "W" * 80, None)]
        modals += [menu.FieldPathModal(_view(), field, "", "roster_fields") for field in sync.ROSTER_FIELDS]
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


@pytest.mark.parametrize("profile, note", [(PROFILE, menu.TROOPS_NEED_FIELDS),
                                           (normalise({**PROFILE, "fields": {**PROFILE["fields"], "infantry_tier": "t"}}),
                                            menu.TROOPS_WITH_SYNC)])
def test_troop_tiers_explains_when_checks_arent_needed(dbs, profile, note):
    sync.save_setting("profile", profile)
    view, text = _screen(menu.TroopTiersView)
    assert note in text and not _menus(view)


def test_troop_tiers_waits_for_a_roster_tag(alliances):
    sync.save_setting("profile", TROOP_ROSTER)
    _set_alliance(10, "Wolves", None, 160)
    assert menu.TROOPS_WITH_SYNC in _screen(menu.TroopTiersView)[1]
    assert "Updated with every sync" in _screen(menu.PlayerSyncView)[1]


def test_troop_tiers_shows_schedule_cost_and_alliances(troops):
    view, text = _screen(menu.TroopTiersView)
    assert "All 2 with a roster tag" in text
    assert "**Each check:** `200` requests, about 7 minutes" in text
    assert "About `29` for troop checks, of your `1,000` limit" in text
    assert "**Next check:** within 5 minutes" in text and theme.warnIcon not in text
    schedule, picked = _menus(view)
    assert [o.label for o in schedule.options if o.default] == ["Every week"]
    assert schedule.options[-1].value == menu.CUSTOM
    assert [o.default for o in picked.options] == [True, True] and picked.max_values == 2


def test_troop_tiers_shows_a_schedule_of_your_own(troops):
    sync.save_setting("troop_interval", 1)
    view, text = _screen(menu.TroopTiersView)
    assert [o.label for o in _menus(view)[0].options if o.default] == ["Every hour"]
    assert f"{theme.warnIcon} That's 4,800 requests a day, more than your daily limit of 1,000." in text


class FakeResponse:
    def __init__(self):
        self.sent = self.modal = self.view = None

    def is_done(self):
        return False

    async def send_message(self, content, **kwargs):
        self.sent = {"content": content, **kwargs}

    async def send_modal(self, modal):
        self.modal = modal

    async def edit_message(self, **kwargs):
        self.view = kwargs["view"]


def _interaction(*values):
    return types.SimpleNamespace(response=FakeResponse(), guild=None, user=types.SimpleNamespace(id=1),
                                 data={"values": list(values)})


@pytest.mark.parametrize("picked, stored", [(["10", "20"], []), (["20"], ["20"])])
def test_picking_alliances_saves_them(troops, picked, stored):
    view, _ = _screen(menu.TroopTiersView)
    asyncio.run(view._pick_alliances(_interaction(*picked)))
    assert sync.load_setting("troop_alliances") == stored
    if stored:
        assert "Bears (1 of 2 with a roster tag)" in v2_text(view)


def test_custom_opens_the_box_with_the_current_schedule(troops):
    sync.save_setting("troop_interval", 53)
    view, _ = _screen(menu.TroopTiersView)
    inter = _interaction(menu.CUSTOM)
    asyncio.run(view._pick_schedule(inter))
    assert isinstance(inter.response.modal, menu.ScheduleModal) and inter.response.modal.when.default == "2d5h"


def _submit(view_class, kind, hours, text):
    """Types a schedule into the box; returns what the bot answers with."""
    inter = _interaction()

    async def allow(*args):
        return True

    async def run():
        modal = menu.ScheduleModal(view_class(_cog(), 1), kind, hours)
        modal.when._value = text
        await modal.on_submit(inter)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(menu, "require_global_admin", allow)
        patch.setattr(menu, "check_interaction_user", allow)
        asyncio.run(run())
    return inter.response


@pytest.mark.parametrize("text", ["soon", "0h", "31d", "5m"])
def test_schedule_box_refuses_bad_times(troops, text):
    answer = _submit(menu.TroopTiersView, sync.TROOP_CHECK, 168, text)
    assert menu.SCHEDULE_FORMAT in answer.sent["content"] and answer.sent["ephemeral"]
    assert sync.load_setting("troop_interval") == 168


def test_a_schedule_that_fits_is_saved(troops):
    assert "Troop tiers are checked every 3 days." in v2_text(
        _submit(menu.TroopTiersView, sync.TROOP_CHECK, 168, "3d").view)
    assert sync.load_setting("troop_interval") == 72


def test_a_costly_schedule_asks_first(troops):
    asked = _submit(menu.TroopTiersView, sync.TROOP_CHECK, 168, "1h").view
    assert isinstance(asked, menu.ScheduleConfirmPage) and sync.load_setting("troop_interval") == 168
    assert ("Checking troop tiers every hour takes 200 requests and about 7 minutes each time. "
            "That's 4,800 requests a day.") in v2_text(asked)
    inter = _interaction()
    asyncio.run(_named(asked, "Save Anyway").callback(inter))
    assert sync.load_setting("troop_interval") == 1
    assert "Troop tiers are checked every hour." in v2_text(inter.response.view)


def test_change_it_reopens_the_box(troops):
    asked = _submit(menu.TroopTiersView, sync.TROOP_CHECK, 168, "1h").view
    inter = _interaction()
    asyncio.run(_named(asked, "Change It").callback(inter))
    assert inter.response.modal.when.default == "1h"


def test_sync_interval_uses_the_same_box_and_guard(troops):
    sync.save_setting("profile", {**TROOP_ROSTER, "per_day": 10})
    asked = _submit(menu.PlayerSyncView, sync.SYNC, 24, "1h").view
    assert "Syncing every hour takes 2 requests" in v2_text(asked) and sync.load_setting("interval") == 24


def test_hub_shows_the_troop_check_schedule(troops):
    assert "**Troop Tiers**\n-# Every week" in _screen(menu.PlayerSyncView)[1]
    sync.save_setting("troop_interval", 0)
    assert "**Troop Tiers**\n-# Off" in _screen(menu.PlayerSyncView)[1]


def test_only_roster_alliances_can_be_checked_on_their_own(troops, monkeypatch):
    _set_alliance(30, "Owls", None, 5)
    monkeypatch.setattr(menu.PermissionManager, "list_alliances", staticmethod(lambda: [*ALLIANCES, (30, "Owls")]))
    assert menu._roster_alliances() == [("10", "Wolves"), ("20", "Bears")]
