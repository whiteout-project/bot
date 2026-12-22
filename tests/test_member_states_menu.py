"""Member States menu: hub layout, sub-menus, range input and WOS wording."""
import asyncio
import inspect
import re
import types

import pytest

from v2_text import v2_text

import cogs.alliance_member_states as ams
from cogs.permission_handler import PermissionManager

SETTINGS_OFF = {"enabled": False, "min": 1, "max": 900, "custom": False}


def _cog(status=None):
    return types.SimpleNamespace(kingdom_scan_status=lambda: status, member_catchup_status=lambda: None)


@pytest.fixture(autouse=True)
def api_limit(monkeypatch):
    state = types.SimpleNamespace(spent=False)

    monkeypatch.setattr(ams, "budget_spent", lambda: state.spent)
    return state


@pytest.fixture(autouse=True)
def transfer_cap(monkeypatch):
    state = types.SimpleNamespace(cap=None, saved=[])
    monkeypatch.setattr(ams.gsr, "get_transfer_cap", lambda: state.cap)
    monkeypatch.setattr(ams.gsr, "set_transfer_cap", state.saved.append)
    return state


@pytest.mark.parametrize("lo,hi,expected", [("1", "2000", (1, 2000)), (" 50 ", "60", (50, 60))])
def test_parse_scan_range_ok(lo, hi, expected):
    assert ams.parse_scan_range(lo, hi) == expected


@pytest.mark.parametrize("lo,hi", [("0", "10"), ("20", "10"), ("abc", "10"), ("1", "100000"), ("", "5")])
def test_parse_scan_range_rejects(lo, hi):
    assert isinstance(ams.parse_scan_range(lo, hi), str)


def _hub(monkeypatch):
    monkeypatch.setattr(ams, "_hub_counts",
                        lambda: {"wrong": 2, "missing": 3, "unbound": 0, "bindable": 0})
    monkeypatch.setattr(ams.gsr, "get_scan_settings", lambda: SETTINGS_OFF)

    return _screen(ams.StateManagementView)


def _screen(view_class, cog=None):
    """(the screen, its text)"""
    async def build():
        view = view_class(cog or _cog(), 1)
        await view.build()
        return view, v2_text(view)
    return asyncio.run(build())


def _button(view, label):
    return next(item for item in view.walk_children() if getattr(item, "label", None) == label)


def test_hub_counts_what_needs_fixing(monkeypatch, transfer_cap):
    transfer_cap.cap = 25
    view, text = _hub(monkeypatch)
    assert "2 with a wrong state, 3 without one" in text and "Every alliance has its state" in text
    assert _button(view, "25%")


@pytest.mark.parametrize("text,expected", [("", None), ("  ", None), ("25", 25), (" 5 ", 5), ("99", 99)])
def test_parse_transfer_cap_ok(text, expected):
    assert ams.parse_transfer_cap(text) == expected


@pytest.mark.parametrize("text", ["0", "100", "abc", "-3", "12.5"])
def test_parse_transfer_cap_rejects(text):
    assert isinstance(ams.parse_transfer_cap(text), str)


def test_transfer_cap_modal_saves_and_refreshes_the_hub(monkeypatch, transfer_cap):
    monkeypatch.setattr(PermissionManager, "is_admin", staticmethod(lambda uid: (True, True)))
    refreshed = []

    async def refresh(interaction, notice):
        refreshed.append(notice)

    parent = types.SimpleNamespace(original_user_id=1, refresh=refresh)
    inter = types.SimpleNamespace(user=types.SimpleNamespace(id=1))

    async def submit(value):
        modal = ams.TransferCapModal(parent, None)
        modal.cap._value = value
        await modal.on_submit(inter)

    asyncio.run(submit("30"))
    asyncio.run(submit(""))
    assert transfer_cap.saved == [30, None] and len(refreshed) == 2
    assert "No cap" in refreshed[-1]


def test_members_to_fix_buttons_follow_what_is_listed(monkeypatch):
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: [(1, "Ann", None, "missing")])
    view, _ = _screen(ams.MembersToFixView)
    assert _button(view, "Dismiss").disabled        # nothing flagged as wrong
    assert not _button(view, "Fill In").disabled
    assert "no state on file" in ams.MembersToFixView.option_description(1, None, "missing")
    assert "259" in ams.MembersToFixView.option_description(1, 259, "wrong")


def test_kingdom_scan_view_shows_toggle_state_and_range(monkeypatch):
    monkeypatch.setattr(ams.gsr, "get_scan_settings",
                        lambda: {"enabled": True, "min": 100, "max": 2000, "custom": True})
    monkeypatch.setattr(ams.gsr, "scan_counts", lambda: (2, 3))

    view, text = _screen(ams.KingdomScanView)
    assert _button(view, "On")
    assert "100-2000" in text and "set by you" in text
    assert "**Waiting:** 2 members" in text and "**Not found:** 1 member," in text


def test_scan_lines_report_paused_and_progress():
    paused = ams._scan_lines(_cog({"mode": "auto", "total": 4, "remaining": [3, 4],
                                   "resolved": 1, "status": "queued", "started": True}))
    assert any("Paused" in line for line in paused)
    running = ams._scan_lines(_cog({"mode": "now", "total": 4, "remaining": [4], "resolved": 2,
                                    "status": "active", "probe": 30, "probe_total": 900}))
    assert any("30/900" in line for line in running)
    assert ams._scan_lines(_cog(None)) == []


def test_wos_menu_strings_have_no_kingdom_wording():
    strings = re.findall(r'"([^"]*)"', inspect.getsource(ams))
    offenders = [s for s in strings if re.search(r"\b(kingdom|kingdoms|multi-kingdom)\b", s, re.I)]
    assert offenders == []


def test_every_click_rechecks_global_admin(monkeypatch):
    sent = []

    async def send_message(*a, **k):
        sent.append(k)

    inter = types.SimpleNamespace(user=types.SimpleNamespace(id=5),
                                  response=types.SimpleNamespace(send_message=send_message))

    async def check(is_global):
        monkeypatch.setattr(PermissionManager, "is_admin", staticmethod(lambda uid: (True, is_global)))
        return await ams.KingdomScanView(_cog(), 5).interaction_check(inter)

    assert asyncio.run(check(False)) is False and sent[0]["ephemeral"] is True
    assert asyncio.run(check(True)) is True


def test_set_all_only_covers_members_with_a_wrong_kingdom(monkeypatch):
    rows = [(1, "Ann", 259, "wrong"), (2, "Bob", None, "missing")]
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: rows)
    sent = {}

    async def send_modal(modal):
        sent["modal"] = modal

    async def run():
        view = ams.MembersToFixView(_cog(), 1)
        await view.build()
        await view._set_all(types.SimpleNamespace(response=types.SimpleNamespace(send_modal=send_modal)))
        return view

    asyncio.run(run())
    assert sent["modal"].fids == [1]


def test_parse_scan_range_both_blank_means_default():
    assert ams.parse_scan_range("", "  ") is None


def test_scan_lines_tell_queued_paused_and_waiting_apart():
    queued = ams._scan_lines(_cog({"mode": "auto", "total": 2, "remaining": [1, 2], "status": "queued"}))
    assert any("Waiting for its turn" in line for line in queued)
    paused = ams._scan_lines(_cog({"mode": "auto", "total": 2, "remaining": [2], "status": "queued",
                                   "started": True}))
    assert any("Paused" in line for line in paused)
    waiting = ams._scan_lines(_cog({"mode": "auto", "total": 2, "remaining": [2], "status": "active",
                                    "started": True, "waiting": True}))
    assert any("bot is busy" in line for line in waiting)


def test_modals_recheck_global_admin(monkeypatch):
    sent = []

    async def send_message(*a, **k):
        sent.append(k)

    inter = types.SimpleNamespace(user=types.SimpleNamespace(id=1),
                                  response=types.SimpleNamespace(send_message=send_message))
    monkeypatch.setattr(PermissionManager, "is_admin", staticmethod(lambda uid: (True, False)))

    async def submit():
        parent = types.SimpleNamespace(original_user_id=1)
        modal = ams.ScanRangeModal(parent, {"enabled": False, "min": 1, "max": 99, "custom": True})
        await modal.on_submit(inter)

    asyncio.run(submit())
    assert sent and sent[0]["ephemeral"] is True


def test_member_modal_uses_id_when_name_missing(monkeypatch):
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: [(7, None, None, "missing")])
    sent = {}

    async def send_modal(modal):
        sent["modal"] = modal

    async def run():
        view = ams.MembersToFixView(_cog(), 1)
        await view.build()
        inter = types.SimpleNamespace(user=types.SimpleNamespace(id=1), data={"values": ["7"]},
                                      response=types.SimpleNamespace(send_modal=send_modal))
        monkeypatch.setattr(ams, "check_interaction_user", _allow)
        await view._pick(inter)

    asyncio.run(run())
    assert sent["modal"].nickname == "7"


async def _allow(*a, **k):
    return True



def test_range_modal_is_blank_while_on_the_default_range():
    async def build(custom):
        parent = types.SimpleNamespace(original_user_id=1)
        settings = {"enabled": False, "min": 1 if not custom else 100, "max": 900 if not custom else 2000,
                    "custom": custom}
        modal = ams.ScanRangeModal(parent, settings)
        return modal.lo.default, modal.hi.default

    assert asyncio.run(build(False)) == (None, None)
    assert asyncio.run(build(True)) == ("100", "2000")


def test_page_flip_reuses_loaded_rows(monkeypatch):
    loads = []
    monkeypatch.setattr(ams.gsr, "members_to_fix",
                        lambda: loads.append(1) or [(n, f"P{n}", None, "missing") for n in range(60)])

    async def edit_message(**kwargs):
        pass

    async def run():
        inter = types.SimpleNamespace(response=types.SimpleNamespace(edit_message=edit_message, is_done=lambda: False))
        view = ams.MembersToFixView(_cog(), 1)
        await view.refresh(inter)
        await view._turn(inter, 1)
        assert len(loads) == 1 and _button(view, "Members 2/3")
        await view.refresh(inter)               # any other render reloads
        assert len(loads) == 2
    asyncio.run(run())


# --- Player Sync's API: Members to Fix looks states up there first --------------------------


@pytest.mark.parametrize("api_on", [True, False])
def test_members_to_fix_says_where_it_looks(monkeypatch, api_on):
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: [(1, "Ann", 259, "wrong")])

    async def api():
        return api_on
    monkeypatch.setattr(ams, "api_available_async", api)
    _, text = _screen(ams.MembersToFixView)
    assert ("Ask your API" in text) is api_on and ("can take hours" in text) is not api_on


def test_scan_these_now_with_the_api_queues_the_scan_and_says_so(monkeypatch):
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: [(1, "Ann", None, "missing")])
    queued = []
    cog = _cog()
    cog.queue_kingdom_scan = lambda mode: queued.append(mode) or 1

    async def api():
        return True

    monkeypatch.setattr(ams, "api_available_async", api)
    view = ams.MembersToFixView(cog, 1)
    notices = []

    async def refresh(interaction, notice):
        notices.append(notice)
    view.refresh = refresh
    asyncio.run(view._scan(types.SimpleNamespace()))
    assert queued == ["now"]
    assert "through your API" in notices[0]


def test_scan_these_now_waits_for_tomorrow_when_the_api_limit_is_used_up(monkeypatch, api_limit):
    monkeypatch.setattr(ams.gsr, "members_to_fix", lambda: [(1, "Ann", None, "missing")])
    queued = []
    cog = _cog()
    cog.queue_kingdom_scan = lambda mode: queued.append(mode) or 1
    api_limit.spent = True

    view = ams.MembersToFixView(cog, 1)
    notices = []

    async def refresh(interaction, notice):
        notices.append(notice)
    view.refresh = refresh
    asyncio.run(view._scan(types.SimpleNamespace()))
    assert queued == [] and "daily request limit" in notices[0]


def test_state_scan_screen_mentions_auto_sync_and_the_api_limit(monkeypatch, api_limit):
    monkeypatch.setattr(ams.gsr, "get_scan_settings",
                        lambda: {"enabled": True, "min": 1, "max": 900, "custom": False})
    monkeypatch.setattr(ams.gsr, "scan_counts", lambda: (2, 3))

    async def build(spent, api_on=True):
        async def api():
            return api_on
        monkeypatch.setattr(ams, "api_available_async", api)
        cog = _cog()
        api_limit.spent = spent
        view = ams.KingdomScanView(cog, 1)
        await view.build()
        return v2_text(view)

    assert "Auto Sync" in asyncio.run(build(False))
    assert "Auto Sync" not in asyncio.run(build(False, api_on=False))
    assert "daily request limit" in asyncio.run(build(True))
    assert "daily request limit" not in asyncio.run(build(False))
