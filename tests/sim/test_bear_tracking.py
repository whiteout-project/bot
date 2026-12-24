"""Every Bear Tracking screen, from the menu to an uploaded hunt, on data as large as a real alliance."""
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

import discord
import pytest

from sim_harness import ALLIANCE_ID, clickable, labels, limit_problems, rows, text, title

pytestmark = pytest.mark.asyncio

PLAYERS = 45
TRAPS = (1, 2, 3)
PICK_ALLIANCE = "Select an alliance"
EDIT_PLAYER = "Edit or remove a player…"


def _day(days_ago):
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).strftime("%Y-%m-%d")


@pytest.fixture
def hunts(sim):
    """30 hunts of 45 players over 3 traps. The last two rows of each hunt have no member."""
    with closing(sqlite3.connect("db/bear_data.sqlite")) as db, db:
        for n in range(30):
            hunt = db.execute(
                "INSERT INTO bear_hunts (alliance_id, date, hunting_trap, rallies, total_damage) VALUES (?, ?, ?, ?, ?)",
                (ALLIANCE_ID, _day(2 * n + 1), TRAPS[n % 3], 40 + n, 123_456_789_012 - n * 10 ** 9)).lastrowid
            db.executemany(
                "INSERT INTO bear_player_damage (hunt_id, fid, raw_name, resolved_nickname, damage, rank) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [(hunt, None if p >= PLAYERS - 2 else 20000 + p, f"Player{p:02d}LongName",
                  None if p >= PLAYERS - 2 else f"Player{p:02d}LongName", 9_876_543_210 - p * 10 ** 7 - n * 10 ** 6, p + 1)
                 for p in range(PLAYERS)])
    return sim


def _options(message, placeholder):
    return next(item for row in rows(message) for item in row.children
                if getattr(item, "placeholder", None) == placeholder).options


def _picked(message, placeholder):
    return [option.label for option in _options(message, placeholder) if option.default]


def _images(message):
    return [item.media.url for part in message.components for child in part.children
            if isinstance(child, discord.MediaGalleryComponent) for item in child.items]


async def _ok(action):
    click = await action
    assert not click.problems(), click.problems()
    return click.screen[0]


async def _chart(sim):
    viewer = await sim.walk("Bear Tracking", "Bear Damage")
    return await _ok(sim.select(viewer, PICK_ALLIANCE, "Test Alliance"))


def _settings(sim):
    return sim.bot.get_cog("BearTrack").get_bear_settings(ALLIANCE_ID)


# --- Menu, channel setup, farm alliance, character recognition ---


async def test_menu_shows_a_hint_until_a_channel_is_set(sim):
    assert "New here?" in text(await sim.walk("Bear Tracking"))
    sim.bot.get_cog("BearTrack").update_bear_setting(ALLIANCE_ID, "bear_score_channel", sim.channel.id)
    assert "New here?" not in text(await sim.walk("Bear Tracking"))


async def test_only_admins_open_the_setup_screens(sim):
    menu = await sim.walk("Bear Tracking")
    refused = await sim.click(menu, "Farm Alliance", user="member")
    assert refused.screen[1] and title(sim.current(menu)).endswith("Bear Damage Tracking")


async def _channel_setup(sim):
    setup = await sim.walk("Bear Tracking", "Bear Channel Setup")
    return await _ok(sim.select(setup, PICK_ALLIANCE, "Test Alliance"))


def _channel_picker(message):
    return next(item for row in rows(message) for item in row.children
                if item.type is discord.ComponentType.channel_select)


async def _pick_channel(sim, setup, channel):
    return await sim._interact(sim.users["owner"].select(
        setup, [channel], custom_id=_channel_picker(setup).custom_id))


async def test_channel_setup_saves_the_channel(sim):
    setup = await _ok(_pick_channel(sim, await _channel_setup(sim), sim.channel))
    assert _settings(sim)["channel_id"] == sim.channel.id
    assert [value.id for value in _channel_picker(setup).default_values] == [sim.channel.id]


async def test_channel_setup_refuses_another_alliances_channel(sim):
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (2, 'Other', ?)",
                   (sim.guild.id,))
        db.execute("INSERT INTO alliancesettings (alliance_id, bear_score_channel) VALUES (2, ?)", (sim.channel.id,))
    setup = await _ok(_pick_channel(sim, await _channel_setup(sim), sim.channel))
    assert _settings(sim)["channel_id"] is None and "Other" in text(setup)
    assert not _channel_picker(setup).default_values


async def test_channel_setup_keywords_and_damage_range(sim):
    setup = await _channel_setup(sim)
    assert "Every uploaded screenshot is read" in text(setup) and "All hunts" in labels(setup)

    form = await sim.click(setup, "Keywords")
    setup = await _ok(sim.submit_modal(form, {"Required words in the typed message text": "bear, damage"}))
    assert "Only reads messages with: bear, damage" in text(setup)

    form = await sim.click(setup, "Damage Range")
    setup = await _ok(sim.submit_modal(form, {"Number of days (0 = full history)": "30"}))
    assert "30 days" in labels(setup) and _settings(sim)["damage_range"] == 30


async def test_character_recognition(sim):
    sim.bot.get_cog("BearTrack").update_bear_setting(ALLIANCE_ID, "bear_damage_range", 0)  # saves the settings row
    screen = await _ok(sim.click(await _channel_setup(sim), "Character Recognition"))
    assert "Nothing yet" in text(screen)
    screen = await _ok(sim.click(screen, "Auto-Manage"))
    screen = await _ok(sim.select(screen, "None picked", "Korean"))
    assert _picked(screen, "None picked") == ["Korean"]
    screen = await _ok(sim.select(screen, "Primary OCR language", "Japanese"))
    assert _picked(screen, "Primary OCR language") == ["Japanese"]

    from cogs.bear_track import record_ocr_lang_run
    for _ in range(6):
        record_ocr_lang_run(ALLIANCE_ID, "japan", "primary", 3)
        record_ocr_lang_run(ALLIANCE_ID, "korean", "fallback", 0)
    setup = await _ok(sim.click(screen, "Back"))
    assert "Reads names in Japanese, Korean" in text(setup)
    screen = await _ok(sim.click(setup, "Character Recognition"))
    assert "Japanese · 6 runs · 18 names read · last used today" in text(screen)
    assert "You can remove Korean" in text(screen)


async def test_farm_alliance_links_and_unlinks(sim):
    from cogs.bear_track import get_farm_link
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (2, 'Farm', ?)",
                   (sim.guild.id,))
    screen = await sim.walk("Bear Tracking", "Farm Alliance")
    screen = await _ok(sim.select(screen, "Main alliance…", "Test Alliance"))
    assert [o.label for o in _options(screen, "Farm alliance…")] == ["Farm"]
    screen = await _ok(sim.select(screen, "Farm alliance…", "Farm"))
    assert get_farm_link(ALLIANCE_ID) == 2 and _picked(screen, "Farm alliance…") == ["Farm"]
    await _ok(sim.click(screen, "Remove Link"))
    assert get_farm_link(ALLIANCE_ID) is None


# --- Charts, top players, player history ---


async def test_chart_filters(hunts):
    sim = hunts
    chart = await _chart(sim)
    assert title(chart).endswith("Test Alliance · Trap 1") and "10 hunts" in text(chart)
    assert len(_images(chart)) == 1

    chart = await _ok(sim.select(chart, "Trap…", "All Traps"))
    assert "**Trap 3** · 10 hunts" in text(chart) and len(_images(chart)) == 1

    chart = await _ok(sim.select(chart, "Time range…", "All Time"))
    assert _picked(chart, "Time range…") == ["All Time"] and _picked(chart, "Trap…") == ["All Traps"]

    form = await sim.click(chart, "Custom Dates")
    chart = await _ok(sim.submit_modal(form, {"From Date (YYYY-MM-DD)": "2020-01-01",
                                              "To Date (YYYY-MM-DD)": "2020-01-31"}))
    assert _picked(chart, "Time range…") == ["2020-01-01 to 2020-01-31"]
    assert "No hunts recorded in this time range." in text(chart)
    assert not _images(chart) and not chart.attachments


async def test_top_players_and_history(hunts):
    sim = hunts
    top = await _ok(sim.click(await _chart(sim), "Top Players"))
    assert title(top).endswith("Top Players · Test Alliance") and "Page 1/3" in labels(top)
    assert not top.attachments, "the chart must go away with its screen"
    top = await _ok(sim.click(top, "Next"))
    assert "`#16`" in text(top)
    top = await _ok(sim.select(top, "Sort by…", "Sort by Average Damage"))
    assert "Page 1/3" in labels(top) and _picked(top, "Sort by…") == ["Sort by Average Damage"]

    history = await _ok(sim.select(top, "View a player's history…", "Player00LongName"))
    assert title(history).endswith("Player00LongName · Trap 1") and len(_images(history)) == 1
    history = await _ok(sim.select(history, "Trap…", "All Traps"))
    assert "30 hunts" in text(history)
    top = await _ok(sim.click(history, "Back"))
    assert title(top).endswith("Top Players · Test Alliance") and not top.attachments
    assert len(_images(await _ok(sim.click(top, "Back")))) == 1


# --- Saved hunts ---


async def _open_hunt(sim):
    listed = await _ok(sim.click(await _chart(sim), "Hunts"))
    return await _ok(sim.select(listed, "Pick a hunt…", f"{_day(1)} · Trap 1"))


async def test_hunt_pages_and_edits(hunts):
    sim = hunts
    hunt = await _open_hunt(sim)
    assert "Players (45)" in text(hunt) and "2 names not matched" in text(hunt)
    hunt = await _ok(sim.click(await _ok(sim.click(hunt, "Next")), "Next"))
    assert "Page 3/3" in labels(hunt) and "Player44LongName" in text(hunt)

    form = await sim.select(hunt, EDIT_PLAYER, "#45 Player44LongName")
    hunt = await _ok(sim.submit_modal(form, {"Player (ID or name — blank to delete)": "10001"}))
    assert "Frosty · `10001`" in text(hunt) and "1 name not matched" in text(hunt)

    form = await sim.select(hunt, EDIT_PLAYER, "#44 Player43LongName")
    hunt = await _ok(sim.submit_modal(form, {"Player (ID or name — blank to delete)": ""}))
    assert "Players (44)" in text(hunt) and "Re-match Names" not in labels(hunt)

    form = await sim.click(hunt, "Add Player")
    hunt = await _ok(sim.submit_modal(form, {"Player (ID or name)": "Glacier", "Damage": "5"}))
    assert "Players (45)" in text(hunt)

    form = await sim.click(hunt, "Edit Hunt")
    hunt = await _ok(sim.submit_modal(form, {"Rallies": "77"}))
    assert "**Rallies:** 77" in text(hunt)


async def test_rematch_reports_and_delete_returns_to_the_list(hunts):
    sim = hunts
    hunt = await _ok(sim.click(await _open_hunt(sim), "Re-match Names"))
    assert "No new matches found" in text(hunt)
    confirm = await _ok(sim.click(hunt, "Delete Hunt"))
    assert "can't be undone" in text(confirm)
    hunt = await _ok(sim.click(confirm, "Back"))
    listed = await _ok(sim.click(await _ok(sim.click(hunt, "Delete Hunt")), "Delete Hunt"))
    assert title(listed).endswith("Hunts · Test Alliance")
    assert f"{_day(1)} · Trap 1" not in [o.label for o in _options(listed, "Pick a hunt…")]


async def test_plain_members_can_look_but_not_edit(hunts):
    sim = hunts
    from cogs.bear_track import BearDamageEditView
    view = BearDamageEditView(sim.bot.get_cog("BearTrack"), sim.users["member"].id, alliance_id=ALLIANCE_ID)
    view._load_records()
    view._select_record(view._records[0][0])
    view._build()
    names = [item.label for item in view.walk_children() if isinstance(item, discord.ui.Button)]
    assert names == ["Prev", "Page 1/3", "Next", "Back"]


# --- Slash commands ---


async def test_slash_commands(hunts):
    sim = hunts
    shown = await sim.users["member"].slash(sim.channel, "bear_damage_view", alliance=str(ALLIANCE_ID), hunting_trap=2)
    message = shown.followups[-1].message
    assert title(message).endswith("Trap 2") and _picked(message, "Time range…") == ["All Time"]
    refused = await sim.click(message, "Back")
    assert refused.screen[1], "only the person who ran it can click"

    shown = await sim.users["member"].slash(
        sim.channel, "bear_player_history", alliance=str(ALLIANCE_ID), player="20000", hunting_trap=2)
    message = shown.followups[-1].message
    assert title(message).endswith("Bear Hunts · Trap 2") and not clickable(message) and _images(message)


# --- Upload: progress, review, posted hunt ---


async def _review(sim, names, **kwargs):
    from cogs.bear_track import BearHuntReviewView
    cog = sim.bot.get_cog("BearTrack")
    review = BearHuntReviewView(
        cog=cog, data_submit=cog.data_submit,
        hunt_meta={"date": _day(0), "hunting_trap": 1, "rallies": 30, "total_damage": 10 ** 11, "event_time": "19:00"},
        rows=[{"name": name, "damage": 9 * 10 ** 9 - n, "rank": n + 1} for n, name in enumerate(names)],
        roster=cog.get_match_roster(ALLIANCE_ID), alliance_id=ALLIANCE_ID, alliance_name="Test Alliance",
        original_user_id=sim.users["owner"].id, **kwargs)
    review.message = await sim.bot.get_channel(sim.channel.id).send(view=review)
    await sim.env.settle()
    return sim.current(review.message), review


async def test_review_edit_and_submit(sim):
    message, _ = await _review(sim, ["Frosty", "Glacier", "Nobody Known"])
    assert title(message).endswith("Review Bear Hunt") and "1 name not matched" in text(message)

    shown = await sim.select(message, "Pick the trap…", "Trap 3 (farm)")
    assert not shown.raised and _picked(shown.screen[0], "Pick the trap…") == ["Trap 3 (farm)"]
    form = await sim.select(shown.screen[0], EDIT_PLAYER, "#3 Nobody Known")
    fixed = await sim.submit_modal(form, {"Player (ID or name — blank to delete)": "Blizzard"})
    assert "Blizzard · `10003`" in text(fixed.screen[0]) and "not matched" not in text(fixed.screen[0])

    saved = await sim.click(fixed.screen[0], "Submit")
    assert not saved.raised and not saved.logged
    posted = sim.current(message)
    assert title(posted).endswith("Test Alliance · Trap 3") and "Hunt saved · 3 players" in text(posted)
    assert "Player Damage" in text(posted) and _images(posted) and not clickable(posted)


async def test_large_hunt_fits_discord(sim):
    """100 players: the review pages, and the posted hunt says how many didn't fit."""
    names = [f"Player{n:02d}LongNameHere" for n in range(100)]
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.executemany("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (?, ?, 30, 1, ?)",
                       [(500000000 + n, name, str(ALLIANCE_ID)) for n, name in enumerate(names)])
    message, _ = await _review(sim, names)
    assert not limit_problems(message) and "Page 1/4" in labels(message)
    page = await sim.click(message, "Next")
    assert not page.raised and "Page 2/4" in labels(page.screen[0])
    await sim.click(page.screen[0], "Submit")
    posted = sim.current(message)
    assert "Hunt saved · 100 players" in text(posted) and "See them all under Bear Damage > Hunts" in text(posted)
    assert not limit_problems(posted)


async def test_review_cancel_and_expiry_leave_a_note(sim):
    message, _ = await _review(sim, ["Frosty"])
    await sim.click(message, "Cancel")
    assert "review canceled" in text(sim.current(message)) and not clickable(sim.current(message))

    message, review = await _review(sim, ["Frosty"])
    await review.on_timeout()
    await sim.env.settle()
    assert title(sim.current(message)).endswith("Bear Hunt Review Expired") and not clickable(sim.current(message))


async def test_unknown_player_is_confirmed_before_joining(sim, monkeypatch):
    bear_track = sys.modules["cogs.bear_track"]
    from cogs.alliance_api_sync import NewMember

    async def found(*_args):
        return NewMember("Newcomer", 30, 1)

    async def allowed(*_args):
        return None
    monkeypatch.setattr(bear_track, "look_up_new_member", found)
    monkeypatch.setattr(bear_track, "unknown_fid_refusal", allowed)
    message, _ = await _review(sim, ["Nobody Known"])
    form = await sim.select(message, EDIT_PLAYER, "#1 Nobody Known")
    card = await sim.submit_modal(form, {"Player (ID or name — blank to delete)": "777777777"})
    assert not card.problems() and card.screen[1] and title(card.screen[0]).endswith("Add Player to Alliance?")
    added = await sim.click(card.screen[0], "Confirm & Add")
    assert not added.raised and "Newcomer" in text(sim.current(message))


@pytest.mark.parametrize("button", ["Done Uploading", "Cancel"])
async def test_upload_session(sim, button):
    from cogs.bear_track import BearSession, BearSessionView, EventGroup, _active_sessions
    cog = sim.bot.get_cog("BearTrack")
    owner = sim.users["owner"].id
    session = BearSession(cog=cog, channel_id=sim.channel.id, user_id=owner, alliance_id=ALLIANCE_ID,
                          alliance_name="Test Alliance", roster=cog.get_match_roster(ALLIANCE_ID),
                          primary_lang="en", fallback_langs=[], timeout_min=15, auto_delete=False)
    _active_sessions[(sim.channel.id, owner)] = session
    session.session_view = BearSessionView(session)
    session.session_view.show_progress(*session.progress_blocks())
    session.progress_msg = await sim.bot.get_channel(sim.channel.id).send(view=session.session_view)
    assert "Reading the first screenshot" in text(sim.current(session.progress_msg))

    session.current_image_idx, session.current_image_total, session.current_lang = 1, 2, "en"
    await session.render_progress()
    assert "**1/2**" in text(sim.current(session.progress_msg)) and "(Latin)" in text(sim.current(session.progress_msg))

    event = EventGroup()
    event.trap_value, event.damage_int, event.image_count = "1", 5000, 1
    event.merged_rows = {4000: {"name": "Frosty", "damage": 4000, "rank": 1}}
    session.events, session.processed_images, session.current_image_idx = [event], 1, None
    session.any_ocr_success = True
    await session.render_progress()
    message = sim.current(session.progress_msg)
    assert "**1 screenshot** read · Trap 1 · 1 player · 5,000 total" in text(message)

    refused = await sim.click(message, button, user="member")
    assert refused.screen[1]
    clicked = await sim.click(message, button)
    await sim.env.settle()
    assert not clicked.raised and not clicked.logged
    now = sim.current(message)
    if button == "Cancel":
        assert "upload cancelled" in text(now) and not clickable(now)
    else:
        assert title(now).endswith("Review Bear Hunt") and "Frosty · `10001`" in text(now)
