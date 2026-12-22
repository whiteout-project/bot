"""Moving yourself to another alliance."""
import sqlite3
from contextlib import closing

import pytest

from sim_harness import ALLIANCE_ID, labels, setting_button

pytestmark = pytest.mark.asyncio
OTHER_ALLIANCE = 2


def _alliance_of(fid):
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        return int(db.execute("SELECT alliance FROM users WHERE fid = ?", (fid,)).fetchone()[0])


def seed_moves(sim, *, linked=True):
    """A second alliance, /register on, and Frosty linked to the plain member."""
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (?, 'Second Alliance', ?)",
                   (OTHER_ALLIANCE, sim.guild.id))
    sim.bot.get_cog("AllianceRegistration").set_registration_enabled(True)
    if linked:
        with closing(sqlite3.connect("db/users.sqlite")) as db, db:
            db.execute("UPDATE users SET discord_id = ?, discord_server_id = ? WHERE fid = 10001",
                       (sim.users["member"].id, sim.guild.id))


async def register(sim, alliance=OTHER_ALLIANCE):
    return await sim.users["member"].slash(sim.channel, "register", id=10001, alliance=alliance)


async def turn_moves_on(sim):
    menu = await sim.walk("Alliances", "Self-Registration")
    return await sim.click(menu, "Alliance Moves")


# --- Moving to another alliance ------------------------------------------------------------


async def test_menu_toggles_alliance_moves(sim):
    menu = await sim.walk("Alliances", "Self-Registration")
    assert setting_button(menu, "Alliance Moves").label == "Off"
    on = await sim.click(menu, "Alliance Moves")
    assert not on.problems(), on.problems()
    assert setting_button(on.screen[0], "Alliance Moves").label == "On"


async def test_register_only_names_the_alliance_while_moves_are_off(sim):
    seed_moves(sim)
    reply = (await register(sim)).response
    assert reply.ephemeral and "It's in **Test Alliance**, not **Second Alliance**" in reply.message.content
    assert labels(reply.message) == [] and _alliance_of(10001) == ALLIANCE_ID


async def test_register_moves_after_confirming(sim):
    seed_moves(sim)
    await turn_moves_on(sim)
    prompt = (await register(sim)).response
    assert prompt.ephemeral and labels(prompt.message) == ["Move", "Cancel"]
    assert _alliance_of(10001) == ALLIANCE_ID
    moved = await sim.click(prompt.message, "Move", user="member")
    assert not moved.raised and not moved.logged
    after = sim.current(prompt.message)
    assert "moved from **Test Alliance** to **Second Alliance**" in after.content and labels(after) == []
    assert _alliance_of(10001) == OTHER_ALLIANCE


async def post_in_id_channel(sim):
    with closing(sqlite3.connect("db/id_channel.sqlite")) as db, db:
        db.execute("INSERT INTO id_channels (guild_id, alliance_id, channel_id) VALUES (?, ?, ?)",
                   (sim.guild.id, OTHER_ALLIANCE, sim.channel.id))
    await sim.users["member"].send(sim.channel, "10001")
    return await latest_message(sim)


async def latest_message(sim):
    channel = sim.bot.get_channel(sim.channel.id)
    return [m async for m in channel.history(limit=1)][0]


async def test_id_channel_prompt_is_for_the_poster_only(sim):
    seed_moves(sim, linked=False)
    await turn_moves_on(sim)
    prompt = await post_in_id_channel(sim)
    assert "Move it to **Second Alliance**?" in prompt.content and labels(prompt) == ["Move", "Cancel"]

    refused = await sim.click(prompt, "Move", user="owner")
    assert refused.screen[1] and "for someone else" in refused.screen[0].content
    assert _alliance_of(10001) == ALLIANCE_ID

    moved = await sim.click(prompt, "Move", user="member")
    assert not moved.raised and not moved.logged
    assert _alliance_of(10001) == OTHER_ALLIANCE
