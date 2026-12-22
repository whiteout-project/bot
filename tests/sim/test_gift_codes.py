"""Every Gift Codes screen and the messages a redemption posts, on data as large as a real server."""
import sqlite3
import sys
from contextlib import closing

import discord
import pytest

from sim_harness import ALLIANCE_ID, MEMBERS, clickable, labels, limit_problems, modal_fields, rows, setting_button, text, title

pytestmark = pytest.mark.asyncio

PICK_ALLIANCE, PICK_CODE = "Select an alliance", "Select a gift code"
SETTINGS = ("Gift Codes", "Settings")
ALLIANCE_SETTINGS = (*SETTINGS, "Alliance Settings")


def _module():
    return sys.modules["cogs.gift_redemption"]


def _cog(sim):
    return sim.bot.get_cog("GiftOperations")


def _add_codes(count, status="validated", prefix="CODE"):
    with closing(sqlite3.connect("db/giftcode.sqlite")) as db, db:
        db.executemany("INSERT INTO gift_codes (giftcode, date, validation_status) VALUES (?, ?, ?)",
                       [(f"{prefix}{n:02d}", f"2026-11-{n % 28 + 1:02d}", status) for n in range(count)])


def _stored(query, *args):
    with closing(sqlite3.connect("db/giftcode.sqlite")) as db:
        return db.execute(query, args).fetchall()


def _menu(message, placeholder):
    return next(item for row in rows(message) for item in row.children
                if getattr(item, "placeholder", None) == placeholder)


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    assert not limit_problems(click.screen[0])
    return click.screen[0]


async def _next(sim, message, pages):
    """Clicks Next beside a page number such as 'Codes 1/2'."""
    row = next(row for row in rows(message) if pages in [getattr(item, "label", None) for item in row.children])
    return await _ok(sim._interact(sim.users["owner"].click(message, custom_id=row.children[-1].custom_id)))


async def _alliance(sim):
    return await _ok(sim.select(await sim.walk(*ALLIANCE_SETTINGS), PICK_ALLIANCE, "Test Alliance"))


@pytest.fixture
def answers(sim, monkeypatch):
    """What the game answers per player ID. Everyone else redeems the code."""
    by_player = {}

    async def claim(cog, player_id, giftcode, **_):
        return by_player.get(int(player_id), "SUCCESS")

    monkeypatch.setattr(_module(), "claim_giftcode_rewards_wos", claim)
    monkeypatch.setattr(_module().random, "uniform", lambda *_: 0)
    return by_player


# --- Menu, list, adding and deleting ---


async def test_menu_and_every_screen_lead_back(sim):
    menu = await sim.walk("Gift Codes")
    assert menu.flags.components_v2 and "No working codes yet" in text(menu)
    for name in ("Redeem Gift Codes", "Gift Code List", "Redemption History", "Settings"):
        screen = await _ok(sim.click(await sim.walk("Gift Codes"), name))
        assert title(await _ok(sim.click(screen, "Back"))).endswith("Gift Codes"), name


async def test_list_shows_working_codes_first_and_who_has_them(sim):
    _add_codes(1, "invalid", "OLD")
    _add_codes(1)
    with closing(sqlite3.connect("db/giftcode.sqlite")) as db, db:
        db.executemany("INSERT INTO user_giftcodes (fid, giftcode, status) VALUES (?, 'CODE00', ?)",
                       [(1, "SUCCESS"), (2, "RECEIVED"), (3, "ERROR")])
    shown = text(await sim.walk("Gift Codes", "Gift Code List"))
    assert shown.index("CODE00") < shown.index("OLD00") and "added 2026-11-01 · 2 redeemed" in shown


async def test_delete_any_code_from_a_long_list(sim):
    _add_codes(45)
    screen = await sim.walk("Gift Codes", "Gift Code List", "Next", "Next")
    code = _menu(screen, "Pick a code to delete…").options[-1].value
    assert "Delete Gift Code" not in labels(screen, enabled_only=True)
    picked = await _ok(sim.select(screen, "Pick a code to delete…", code))
    confirm = await _ok(sim.click(picked, "Delete Gift Code"))
    assert code in text(confirm) and "can't be undone" in text(confirm)
    after = await _ok(sim.click(await _ok(sim.click(confirm, "Back")), "Delete Gift Code"))
    after = await _ok(sim.click(after, "Delete"))
    assert f"`{code}` was deleted" in text(after)
    assert len(_stored("SELECT 1 FROM gift_codes")) == 44


async def test_only_global_admins_can_delete_codes(sim):
    _add_codes(3)
    screen = await sim.walk("Gift Codes", "Gift Code List", user="server")
    assert "Delete Gift Code" not in labels(screen) and "CODE00" in text(screen)


@pytest.mark.parametrize("verdict, heading, stored", [
    (True, "Gift Code Added", None), (False, "Invalid Gift Code", None), (None, "Gift Code Saved", "pending")])
async def test_add_a_gift_code(sim, monkeypatch, verdict, heading, stored):
    async def validate(cog, code, source="unknown", force=False):
        return verdict, "Checked"

    monkeypatch.setattr(_module(), "validate_gift_code_immediately", validate)
    monkeypatch.setattr(_module(), "schedule_revalidation", lambda *_: None)
    monkeypatch.setattr(_cog(sim), "api", None)
    form = await sim.click(await sim.walk("Gift Codes"), "Add Gift Code")
    click = await sim.submit_modal(form, {"Gift Code": "SNOWDAY"})
    assert not click.problems()
    shown = sim.current(click.screen[0])
    assert title(shown).endswith(heading) and "`SNOWDAY`" in text(shown)
    assert [row[0] for row in _stored("SELECT validation_status FROM gift_codes")] == ([stored] if stored else [])


async def test_adding_a_known_code_says_so(sim):
    _add_codes(1)
    form = await sim.click(await sim.walk("Gift Codes"), "Add Gift Code")
    click = await sim.submit_modal(form, {"Gift Code": "CODE00"})
    assert "already has `CODE00`" in text(sim.current(click.screen[0]))


# --- Redeeming ---


async def test_redeem_needs_an_alliance_and_a_code(sim):
    screen = await sim.walk("Gift Codes", "Redeem Gift Codes")
    assert "There are no gift codes" in text(screen) and _menu(screen, "No gift codes").disabled
    _add_codes(2)
    screen = await sim.walk("Gift Codes", "Redeem Gift Codes")
    screen = await _ok(sim.select(screen, PICK_ALLIANCE, "Test Alliance"))
    assert "Redeem" not in labels(screen, enabled_only=True)
    screen = await _ok(sim.select(screen, PICK_CODE, "CODE01"))
    assert "Redeem `CODE01` for **Test Alliance**." in text(screen) and "Redeem" in labels(screen, enabled_only=True)


async def _redeem(sim, alliance, code):
    screen = await sim.walk("Gift Codes", "Redeem Gift Codes")
    screen = await _ok(sim.select(screen, PICK_ALLIANCE, alliance))
    return await sim.click(await _ok(sim.select(screen, PICK_CODE, code)), "Redeem")


async def test_redeem_all_codes_for_all_alliances_by_priority(big_sim, monkeypatch):
    sim, queued = big_sim, []
    _add_codes(40)
    _cog(sim).cursor.executemany("INSERT INTO giftcodecontrol (alliance_id, status, priority) VALUES (?, 1, ?)",
                                 [(120, 1), (105, 2)])

    async def enqueue(cog, *, giftcode, alliance_id, **_):
        queued.append((alliance_id, giftcode))

    monkeypatch.setattr(_module(), "enqueue_redemption", enqueue)
    click = await _redeem(sim, "All alliances", "All gift codes")
    assert not click.raised and not click.logged
    assert len(queued) == 31 * 40
    assert list(dict.fromkeys(alliance for alliance, _ in queued))[:3] == [120, 105, 1]
    assert not limit_problems(click.screen[0])


async def test_alliances_and_codes_past_the_first_25_can_be_picked(big_sim):
    sim = big_sim
    _add_codes(40)
    screen = await sim.walk("Gift Codes", "Redeem Gift Codes")
    assert labels(screen).count("Next") == 2 and not limit_problems(screen)
    screen = await _next(sim, await _next(sim, screen, "Alliances 1/2"), "Codes 1/2")
    screen = await _ok(sim.select(screen, PICK_ALLIANCE, "Alliance 29 With A Long Name"))
    screen = await _ok(sim.select(screen, PICK_CODE, _menu(screen, PICK_CODE).options[-1].label))
    assert "Redeem `CODE" in text(screen) and "for **Alliance 29 With A Long Name**." in text(screen)


async def test_a_redemption_posts_its_progress_and_results(sim, answers):
    _add_codes(1)
    answers[MEMBERS[1][0]] = "RECEIVED"
    answers[MEMBERS[2][0]] = "TOO_POOR_SPEND_MORE"
    _module().set_summary_settings(_cog(sim), ALLIANCE_ID, enabled=True, success=True, already=True, failed=True)
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliancesettings (alliance_id, redemption_channel_id) VALUES (?, ?)",
                   (ALLIANCE_ID, sim.channel.id))
    assert await _module().use_giftcode_for_alliance(_cog(sim), ALLIANCE_ID, "CODE00")

    messages = [m async for m in sim.bot.get_channel(sim.channel.id).history(oldest_first=True)]
    assert len(messages) == 4 and all(m.flags.components_v2 for m in messages)
    assert [title(m).split(" ", 1)[1] for m in messages] == [
        "Redemption Complete", "Redeemed (1)", "Already Redeemed (1)", "Failed (1)"]
    progress = text(messages[0])
    assert "3 of 3 members" in progress and "**Failed:** `1`" in progress and "Why it failed" in progress
    assert MEMBERS[0][1] in text(messages[1]) and MEMBERS[2][1] in text(messages[3])


async def test_progress_continues_on_a_message_from_an_older_version(sim, answers):
    _add_codes(1)
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliancesettings (alliance_id, redemption_channel_id) VALUES (?, ?)",
                   (ALLIANCE_ID, sim.channel.id))
    old = await sim.bot.get_channel(sim.channel.id).send(embed=discord.Embed(title="Gift Code Redemption"))
    process = {"id": 1, "details": {"progress_message_id": old.id}}
    assert await _module().use_giftcode_for_alliance(_cog(sim), ALLIANCE_ID, "CODE00", process=process)
    now = sim.current(old)
    assert not now.embeds and title(now).endswith("Redemption Complete")


async def test_results_of_a_full_alliance_fit(sim):
    names = [f"Player{n:03d}WithAVeryLongName" for n in range(400)]
    failed = {n: (name, f"Reason number {n % 30} that is fairly long", 1) for n, name in enumerate(names)}
    _module().set_summary_settings(_cog(sim), ALLIANCE_ID, enabled=True, success=True, already=True, failed=True)
    channel = sim.bot.get_channel(sim.channel.id)
    await _module().post_redemption_summary(_cog(sim), channel, ALLIANCE_ID, "A" * 40, "C" * 20, names, names, failed)
    messages = [m async for m in channel.history()]
    assert len(messages) == 3 and not [p for m in messages for p in limit_problems(m)]


async def test_a_code_posted_in_the_channel_is_answered(sim, monkeypatch):
    async def validate(cog, code, source="unknown", force=False):
        return True, "Works"

    monkeypatch.setattr(_module(), "validate_gift_code_immediately", validate)
    channel = sim.bot.get_channel(sim.channel.id)
    posted = await channel.send("SNOWDAY")
    await _module()._send_validation_response(_cog(sim), posted, "SNOWDAY", True, "Works")
    await _module()._send_validation_response(_cog(sim), posted, "SNOWDAY", None, "No answer yet")
    await _module()._send_existing_code_response(_cog(sim), posted, "SNOWDAY", channel)
    titles = [title(m) async for m in channel.history(oldest_first=True, after=posted)]
    assert [t.split(" ", 1)[1] for t in titles] == ["Gift Code Added", "Gift Code Saved", "Gift Code Already Known"]


# --- Settings ---


async def test_automatic_redemption_per_alliance_and_for_all(sim):
    screen = await _alliance(sim)
    assert setting_button(screen, "Automatic Redemption").label == "Off"
    screen = await _ok(sim.click(screen, "Automatic Redemption"))
    assert setting_button(screen, "Automatic Redemption").label == "On"
    assert _stored("SELECT status, priority FROM giftcodecontrol WHERE alliance_id = ?", ALLIANCE_ID) == [(1, 1)]

    overview = await _ok(sim.select(screen, PICK_ALLIANCE, "All alliances"))
    assert "Turn On for All" not in labels(overview, enabled_only=True)
    overview = await _ok(sim.click(overview, "Turn Off for All"))
    assert _stored("SELECT status, priority FROM giftcodecontrol") == [(0, 1)]
    assert "Turn On for All" in labels(overview, enabled_only=True)


async def test_gift_code_channel_is_set_and_removed(sim):
    screen = await _alliance(sim)
    assert setting_button(screen, "Channel History").disabled and setting_button(screen, "Gift Code Channel").disabled
    picker = next(item for row in rows(screen) for item in row.children
                  if item.type is discord.ComponentType.channel_select)
    screen = await _ok(sim._interact(sim.users["owner"].select(screen, [sim.channel], custom_id=picker.custom_id)))
    assert _stored("SELECT alliance_id, channel_id FROM giftcode_channel") == [(ALLIANCE_ID, sim.channel.id)]
    assert not setting_button(screen, "Channel History").disabled

    screen = await _ok(sim.click(screen, "Gift Code Channel"))
    assert not _stored("SELECT 1 FROM giftcode_channel") and setting_button(screen, "Channel History").disabled


async def test_channel_history_scan(sim, monkeypatch):
    async def validate(cog, code, source="unknown", force=False):
        return True, "Works"

    monkeypatch.setattr(_module(), "validate_gift_code_immediately", validate)
    await sim.users["owner"].send(sim.channel, "SNOWDAY")
    _cog(sim).cursor.execute("INSERT INTO giftcode_channel (alliance_id, channel_id) VALUES (?, ?)",
                             (ALLIANCE_ID, sim.channel.id))
    _cog(sim).conn.commit()
    confirm = await _ok(sim.click(await _alliance(sim), "Channel History"))
    assert "last 75 messages" in text(confirm)
    done = await _ok(sim.click(confirm, "Start Scan"))
    assert title(done).endswith("Scan Complete") and "Found **1 gift code**" in text(done)
    posts = [text(m) async for m in sim.bot.get_channel(sim.channel.id).history()]
    assert any("Channel History Scan" in post and "`SNOWDAY`" in post for post in posts)
    assert title(await _ok(sim.click(done, "Back"))).endswith("Alliance Gift Code Settings")


async def test_results_post(sim):
    screen = await _ok(sim.click(await _alliance(sim), "Results Post"))
    menu = _menu(screen, "Players to list…")
    assert [option.label for option in menu.options if option.default] == ["Failed"]
    await _ok(sim._interact(sim.users["owner"].select(screen, ["success", "already"], custom_id=menu.custom_id)))
    assert _module().get_summary_settings(_cog(sim), ALLIANCE_ID) == {
        "enabled": 1, "success": 1, "already": 1, "failed": 0}


async def test_global_settings_are_locked_for_other_admins(sim):
    screen = await sim.walk(*SETTINGS, user="server")
    locked = [name for name in ("Redemption Priority", "Test ID", "Redemption Records")
              if setting_button(screen, name).disabled]
    assert len(locked) == 3 and "Alliance Settings" in clickable(screen)


async def test_test_id(sim):
    screen = await sim.walk(*SETTINGS)
    assert "tried on a random member" in text(screen)
    form = await sim.click(screen, "Test ID")
    number = next(label for label in modal_fields(form) if "#" in label)
    screen = await _ok(sim.submit_modal(form, {"Player ID (blank = rotate members)": "12345", number: "7"}))
    assert "tried on player 12345" in text(screen)


async def test_priority_moves_alliances_past_the_first_page(big_sim):
    sim = big_sim
    screen = await sim.walk(*SETTINGS, "Redemption Priority", "Next")
    screen = await _ok(sim.select(screen, "Pick an alliance to move…", "26. Alliance 24 With A Long Name"))
    screen = await _ok(sim.click(screen, "Move Up"))
    assert "`25.` **Alliance 24 With A Long Name** ◀" in text(screen)
    order = [aid for (aid,) in _stored("SELECT alliance_id FROM giftcodecontrol ORDER BY priority")]
    assert order[23:27] == [122, 124, 123, 125] and len(order) == 31
    assert title(await _ok(sim.click(screen, "Back"))).endswith("Gift Code Settings")


async def test_clearing_the_records_asks_first(sim):
    with closing(sqlite3.connect("db/giftcode.sqlite")) as db, db:
        db.executemany("INSERT INTO user_giftcodes (fid, giftcode, status) VALUES (?, 'CODE00', 'SUCCESS')", [(1,), (2,)])
    confirm = await _ok(sim.click(await sim.walk(*SETTINGS), "Redemption Records"))
    confirm = await _ok(sim.click(await _ok(sim.click(confirm, "Back")), "Redemption Records"))
    assert len(_stored("SELECT 1 FROM user_giftcodes")) == 2
    assert "2 records cleared" in text(await _ok(sim.click(confirm, "Clear Records")))
    assert not _stored("SELECT 1 FROM user_giftcodes")


async def test_big_server_overview_fits(big_sim):
    screen = await big_sim.walk(*ALLIANCE_SETTINGS)
    assert not limit_problems(screen) and "Alliance 29" in text(screen)
    screen = await _ok(big_sim.click(screen, "Turn On for All"))
    assert _stored("SELECT COUNT(*), MAX(priority) FROM giftcodecontrol WHERE status = 1") == [(31, 31)]


# --- Redemption history ---


async def test_history_filters_and_pages(big_sim):
    sim = big_sim
    _add_codes(30)
    statuses = ("SUCCESS", "RECEIVED", "TOO_POOR_SPEND_MORE", "TIME_ERROR")
    with closing(sqlite3.connect("db/giftcode.sqlite")) as db, db:
        db.executemany("INSERT INTO user_giftcodes (fid, giftcode, status) VALUES (?, 'CODE27', ?)",
                       [(20000 + n, statuses[n % 4]) for n in range(400)])
    screen = await sim.walk("Gift Codes", "Redemption History")
    screen = await _ok(sim.select(screen, "Pick a gift code…", "CODE27"))
    assert "invalid or expired for 100 players" in text(screen)
    assert {"Redeemed (100)", "Already Redeemed (100)", "Failed (100)"} <= set(labels(screen))
    screen = await _ok(sim.click(await _ok(sim.click(screen, "Redeemed (100)")), "Already Redeemed (100)"))
    assert "Page 1/5" in labels(screen)
    screen = await _ok(sim.select(screen, "Filter by alliance", "Alliance 02 With A Long Name"))
    assert "Failed (25)" in labels(screen) and "Player02" in text(screen) and "Player00" not in text(screen)
