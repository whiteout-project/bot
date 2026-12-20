"""Behaviour that is tedious to check by hand: permission tiers, missing Administrator,
expired menus, the menu timeout setting and stale confirmations."""
import sqlite3
from contextlib import closing

import pytest

from sim_harness import SETTINGS_TITLE, labels, modal_fields, title

pytestmark = pytest.mark.asyncio

STOPPED_WORKING = "This button stopped working"
# Hubs that refuse each admin tier; a change here is a permission change.
REFUSED_HUBS = {
    "owner": set(),
    "global": set(),
    "server": {"Permissions"},
    "alliance": {"Permissions"},
}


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


async def _refused_hubs(sim, tier):
    refused = set()
    for hub in labels(await sim.open_settings(tier), enabled_only=True):
        click = await sim.click(await sim.open_settings(tier), hub, user=tier)
        assert not click.problems(), (tier, hub, click.problems())
        if click.screen and click.screen[1]:
            refused.add(hub)
    return refused


async def test_hubs_refused_by_tier(sim):
    assert {tier: await _refused_hubs(sim, tier) for tier in REFUSED_HUBS} == REFUSED_HUBS


async def test_click_on_expired_menu_is_answered(sim):
    """The opener should see the main menu reopen in place. That branch reads the deprecated
    message.interaction field, which SimCord does not send, so here every dead click gets the
    'stopped working' note; the test pins that a dead click is answered, not left failing."""
    hub = (await sim.click(await sim.open_settings(), "Gift Codes")).screen[0]
    await _expire(sim, _menu_seconds())
    click = await sim.click(sim.current(hub), labels(hub, enabled_only=True)[0])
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


async def _open_remove_confirmation(sim, target):
    permissions = (await sim.click(await sim.open_settings(), "Permissions")).screen[0]
    admin = (await sim.select(permissions, "Open an admin…", target)).screen[0]
    return (await sim.click(admin, "Remove Admin")).screen[0]


async def test_expired_confirmation_is_replaced_by_notice(sim):
    from cogs.pimp_my_bot import confirm_timeout
    from cogs.permission_handler import PermissionManager, TIER_SERVER
    confirm = await _open_remove_confirmation(sim, "server-admin")
    assert "Confirm Remove" in title(confirm)
    await _expire(sim, confirm_timeout())
    expired = sim.current(confirm)
    assert "Confirm Remove" not in title(expired)
    assert "Confirm" not in labels(expired)
    assert PermissionManager.get_tier(sim.users["server"].id) == TIER_SERVER


@pytest.mark.parametrize("hub", ["Alliances", "Permissions", "Maintenance"])
async def test_menu_that_fails_to_open_says_so(sim, monkeypatch, hub):
    import cogs.bot_main_menu as main_menu

    async def broken_edit(*args, **kwargs):
        raise RuntimeError("simulated failure")

    monkeypatch.setattr(main_menu, "safe_edit_message", broken_edit)
    click = await sim.click(await sim.open_settings(), hub)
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
    click = await sim.click(confirm, "Confirm Restart")
    await sim.env.advance_time(5)
    assert relaunched, "the bot exited instead of relaunching in place"
    assert not click.raised


# --- Minister sign-up, first come first served -------------------------------------------------


def _description(message):
    return message.embeds[0].description or ""


def _post_lines(post):
    return "\n".join(field.value for field in post.embeds[0].fields).replace("‪", "").replace("‬", "")


def _option_starting(message, placeholder, prefix):
    menu = next(item for row in message.components for item in row.children
                if getattr(item, "placeholder", None) == placeholder)
    return next(option.label for option in menu.options if option.label.startswith(prefix))


async def _day_post(sim, mode="fcfs"):
    import simcord
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute("REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', ?)", (sim.guild.id, mode))
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.execute("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (10004, 'Player 10004', 0, 1, '1')")
    post_cog = sim.bot.get_cog("MinisterPost")
    await post_cog.refresh_day_post(sim.guild.id, "Research Day")
    stored = sim.env.backend.get_message(sim.channel.id, post_cog.reference(sim.guild.id, "Research Day"))
    return simcord.results.to_discord_message(sim.env, stored)


async def _sign_up(sim, post):
    shown = await sim.click(post, "Sign up", user="member")
    assert list(modal_fields(shown)) == ["Player ID", "Alliance tag", "In-game name"]
    picker = await sim.submit_modal(shown, {"Player ID": "10004", "Alliance tag": "[LOL]", "In-game name": "Phatty"},
                                    user="member")
    assert not picker.problems() and labels(picker.screen[0]) == ["Book", "Change Tag"], picker.problems()
    block = _option_starting(picker.screen[0], "Pick a six-hour block…", "12:00")
    chosen = await sim.select(picker.screen[0], "Pick a six-hour block…", block, user="member")
    take = next(label for label in labels(chosen.screen[0]) if label.startswith("Book "))
    return await sim.click(chosen.screen[0], take, user="member"), take.removeprefix("Book ")


async def test_minister_fcfs_sign_up_takes_a_slot(sim):
    post = await _day_post(sim)
    done, time = await _sign_up(sim, post)
    assert not done.problems(), done.problems()
    message, ephemeral = done.screen
    assert ephemeral and _description(message) == f"You're registered for Research Day at {time} UTC"
    assert labels(message) == ["Change Time", "Cancel My Slot", "Change Tag"]
    assert f"`{time}` [LOL] Phatty" in _post_lines(sim.current(post))


async def test_minister_my_slot_cancels_the_booking(sim):
    post = await _day_post(sim)
    _, time = await _sign_up(sim, post)
    my_slot = await sim.click(post, "My Slot", user="member")
    assert not my_slot.problems() and labels(my_slot.screen[0]) == ["Change Time", "Cancel My Slot", "Change Tag"]
    cancelled = await sim.click(my_slot.screen[0], "Cancel My Slot", user="member")
    assert not cancelled.problems() and "is canceled" in _description(cancelled.screen[0])
    assert not labels(cancelled.screen[0])
    assert f"`{time}` open" in _post_lines(sim.current(post))


async def test_minister_apply_window_then_form_confirms(sim):
    post = await _day_post(sim, "apply")
    shown = await sim.click(post, "Apply", user="member")
    saved = await sim.submit_modal(shown, {"Player ID": "10004", "Alliance tag": "[LOL]", "In-game name": "Phatty"},
                                   user="member")
    assert not saved.problems() and labels(saved.screen[0]) == ["Continue"], saved.problems()
    form = await sim.click(saved.screen[0], "Continue", user="member")
    fields = ["Online from", "Online until", "Research speedups"]
    assert not form.problems() and list(modal_fields(form)) == fields, form.problems()
    answers = {"Online from": ["20"], "Online until": ["3"], "Research speedups": "lots"}
    bad = await sim.submit_modal(form, answers, user="member")
    assert not bad.problems() and "Research speedups" in _description(bad.screen[0]), bad.problems()
    assert labels(bad.screen[0]) == ["Try again"]
    form = await sim.click(bad.screen[0], "Try again", user="member")
    done = await sim.submit_modal(form, {**answers, "Research speedups": "1.5k"}, user="member")
    assert not done.problems(), done.problems()
    message, ephemeral = done.screen
    assert ephemeral and "20:00 to 03:00 UTC" in _description(message)
    assert "**Research speedups:** 1,500" in _description(message)
    assert labels(message) == ["Edit Application", "Withdraw", "Change Tag"]
    assert "1 applied" in _description(sim.current(post))


async def test_selected_members_are_named_up_to_the_removal_prompt(sim):
    from cogs.pimp_my_bot import theme
    alliances = await sim.walk("Alliances")
    hub = await sim.select(alliances, f"{theme.allianceIcon} Pick an alliance to manage…", "Test Alliance")
    members = (await sim.click(hub.screen[0], "Manage Members")).screen[0]
    form = await sim.click(members, "Select IDs")
    picked = await sim.submit_modal(form, {"Enter IDs (one per line, comma, or CSV/TSV)": "10001"})
    assert not picked.problems(), picked.problems()
    assert "Selected: 1 member**\n• Frosty (`10001`)" in sim.current(members).embeds[0].description

    confirm = await sim.click(sim.current(members), "Remove (1)")
    prompt = confirm.screen[0].embeds[0].description
    assert "Remove **1 member** from **Test Alliance**?\n• Frosty (`10001`)" in prompt


async def test_large_selections_are_counted_not_listed():
    from cogs.alliance_member_operations import selected_members_text
    members = [(fid, f"P{fid}", 30) for fid in range(1, 13)]
    lines = selected_members_text(members, set(range(1, 13))).splitlines()
    assert len(lines) == 11 and lines[-1] == "... and 2 more"
