"""Behaviour that is tedious to check by hand: permission tiers, missing Administrator,
expired menus, the menu timeout setting and stale confirmations."""
import pytest

from sim_harness import SETTINGS_TITLE, clickable, title

pytestmark = pytest.mark.asyncio

STOPPED_WORKING = "This button stopped working"


async def _expire(sim, seconds):
    await sim.env.advance_time(seconds + 1)


def _menu_seconds():
    from cogs.pimp_my_bot import menu_timeout
    return menu_timeout()


async def test_non_admin_is_refused(sim):
    result = await sim.users["member"].slash(sim.channel, "settings")
    assert result.response.ephemeral
    assert not result.response.message.components


async def test_missing_administrator_is_explained(sim_without_admin):
    result = await sim_without_admin.users["owner"].slash(sim_without_admin.channel, "settings")
    assert result.response.ephemeral
    assert "Administrator" in result.response.content


@pytest.mark.parametrize("tier", ["owner", "global", "server", "alliance"])
async def test_every_area_opens_for_the_admin_who_sees_it(sim, tier):
    areas = clickable(await sim.open_settings(tier))
    assert ("Permissions" in areas) == (tier in ("owner", "global"))
    for area in areas:
        click = await sim.click(await sim.open_settings(tier), area, user=tier)
        assert not click.problems() and not click.screen[1], (area, click.problems())


async def test_permissions_refuses_other_admins(sim):
    refused = await sim.click(await sim.open_settings(), "Permissions", user="server")
    assert refused.screen[1] and "Only Global Admins" in refused.screen[0].content


async def test_click_on_expired_menu_is_answered(sim):
    """The opener should see the main menu reopen in place. That branch reads the deprecated
    message.interaction field, which SimCord does not send, so here every dead click gets the
    'stopped working' note; the test pins that a dead click is answered, not left failing."""
    hub = (await sim.click(await sim.open_settings(), "Gift Codes")).screen[0]
    await _expire(sim, _menu_seconds())
    click = await sim.click(sim.current(hub), "Main Menu")
    assert not click.problems()
    message, ephemeral = click.screen
    assert ephemeral and STOPPED_WORKING in message.content


async def test_menus_never_expire_when_timeout_is_zero(sim):
    from cogs.pimp_my_bot import set_menu_timeout_minutes
    set_menu_timeout_minutes(0)
    hub = (await sim.click(await sim.open_settings(), "Gift Codes")).screen[0]
    await _expire(sim, 30 * 24 * 3600)
    click = await sim.click(sim.current(hub), "Main Menu")
    assert not click.problems()
    assert title(click.screen[0]).endswith(SETTINGS_TITLE)


async def test_expired_confirmation_does_nothing(sim):
    from cogs.pimp_my_bot import confirm_timeout
    from cogs.permission_handler import PermissionManager, TIER_SERVER
    permissions = await sim.walk("Permissions")
    admin = (await sim.select(permissions, "Open an admin", "server-admin")).screen[0]
    confirm = (await sim.click(admin, "Remove")).screen[0]
    assert title(confirm).endswith("Remove Access")
    await _expire(sim, confirm_timeout())
    click = await sim.click(sim.current(confirm), "Remove")
    assert not click.problems() and STOPPED_WORKING in click.screen[0].content
    assert PermissionManager.get_tier(sim.users["server"].id) == TIER_SERVER


@pytest.mark.parametrize("hub", ["Alliances", "Permissions", "Maintenance"])
async def test_menu_that_fails_to_open_says_so(sim, monkeypatch, hub):
    import cogs.bot_main_menu as main_menu

    async def broken_edit(*args, **kwargs):
        raise RuntimeError("simulated failure")

    menu = await sim.open_settings()
    monkeypatch.setattr(main_menu.ui_v2.MenuLayout, "display", broken_edit)
    click = await sim.click(menu, hub)
    assert click.result.acknowledged
    message, ephemeral = click.screen
    assert ephemeral and "couldn't be opened" in message.content


async def test_restart_button_relaunches_in_place_in_a_container(sim, monkeypatch):
    import os
    import sys
    import cogs.bot_health as bot_health
    relaunched = []
    monkeypatch.setattr(os, "execl", lambda *args: relaunched.append(args))
    monkeypatch.setattr(bot_health, "is_container", lambda: True)
    monkeypatch.setattr(sys, "platform", "linux")  # hosting panels run Linux containers
    health = await sim.walk("Maintenance", "Bot Health")
    confirm = (await sim.click(health, "Restart Bot")).screen[0]
    click = await sim.click(confirm, "Restart")
    await sim.env.advance_time(5)
    assert relaunched, "the bot exited instead of relaunching in place"
    assert not click.raised
