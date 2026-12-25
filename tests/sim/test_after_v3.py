"""Going back from bot v3: its posts can't be edited into embeds, so v2 posts them again."""
import sqlite3
from contextlib import closing

import discord
import pytest

pytestmark = pytest.mark.asyncio


async def _v3_post(sim):
    view = discord.ui.LayoutView()
    view.add_item(discord.ui.TextDisplay("Posted by bot v3"))
    return await sim.bot.get_channel(sim.channel.id).send(view=view)


async def _is_deleted(message):
    with pytest.raises(discord.NotFound):
        await message.channel.fetch_message(message.id)
    return True


async def test_notification_board(sim):
    schedule = sim.bot.get_cog("NotificationSchedule")
    board_id, _ = await schedule.create_schedule_board(sim.guild.id, sim.channel.id, "server", None, 1, {})
    old = await _v3_post(sim)
    await old.pin()
    with closing(sqlite3.connect("db/beartime.sqlite")) as db, db:
        db.execute("UPDATE notification_schedule_boards SET message_id = ?", (old.id,))
    assert await schedule.update_schedule_board(board_id)
    with closing(sqlite3.connect("db/beartime.sqlite")) as db:
        message_id = db.execute("SELECT message_id FROM notification_schedule_boards").fetchone()[0]
    new = await old.channel.fetch_message(message_id)
    assert new.embeds and new.pinned and await _is_deleted(old)
    assert await schedule.update_schedule_board(board_id)
    assert (await old.channel.fetch_message(message_id)).embeds


async def test_minister_posts(sim):
    from cogs.minister_leaders import PANEL_CONTEXT
    post, leaders = sim.bot.get_cog("MinisterPost"), sim.bot.get_cog("MinisterLeaders")
    channel = sim.bot.get_channel(sim.channel.id)
    for context, publish in (("Construction Day", lambda: post.publish_day_post(sim.guild.id, "Construction Day", channel)),
                             (PANEL_CONTEXT, lambda: leaders.publish_panel(sim.guild.id, channel))):
        old = await _v3_post(sim)
        post.store_reference(sim.guild.id, context, old.id)
        await publish()
        new_id = post.reference(sim.guild.id, context)
        assert (await channel.fetch_message(new_id)).embeds and await _is_deleted(old)
        await publish()
        assert post.reference(sim.guild.id, context) == new_id


async def test_restart_message(sim):
    old = await _v3_post(sim)
    with closing(sqlite3.connect("db/settings.sqlite")) as db, db:
        db.execute("REPLACE INTO restart_marker VALUES (1, ?, ?, strftime('%s', 'now'))", (sim.channel.id, old.id))
    await sim.bot.get_cog("BotHealth")._consume_restart_marker()
    assert "Restart Complete" in (await old.channel.fetch_message(old.id)).components[0].content


@pytest.mark.parametrize("found, buttons", [
    (("v2.4.0", "v2.4.0", [], False, None), []),
    (("v2.4.0", "v2.4.0", [], False, "v3.0.0"), ["Switch to v3"]),
    (("v2.4.0", "v2.4.1", [], True, "v3.0.0"), ["Update & Restart", "Switch to v3"]),
])
async def test_switch_to_v3_is_offered(sim, monkeypatch, found, buttons):
    import sys
    from sim_harness import labels

    async def check():
        return found
    calls = []
    monkeypatch.setattr(sys.modules["cogs.bot_health"], "restart_process", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(sim.bot.get_cog("BotOperations"), "check_for_updates", check)
    shown = await sim.click(await sim.walk("Maintenance"), "Check for Updates")
    assert not shown.raised and labels(shown.screen[0]) == buttons
    if "Switch to v3" in buttons:
        assert not (await sim.click(shown.screen[0], "Switch to v3")).raised
        await sim.env.advance_time(2)
        assert calls == [{"allow_update": True, "major": 3}]
