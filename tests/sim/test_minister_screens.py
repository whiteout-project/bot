"""Minister Scheduling: day posts, sign-ups, the leaders' panel, the Google Sheet and the Event Archive."""
import sqlite3
import sys
from contextlib import closing

import pytest

from sim_harness import entries, labels, modal_fields, rows, setting_button, text, title

pytestmark = pytest.mark.asyncio

SIX_HOURS = "Pick six hours of the day"


# --- Minister sign-up, first come first served -------------------------------------------------


def _plain(message):
    """What a message says, without the marks around player names."""
    return text(message).replace("\u202a", "").replace("\u202c", "")


def _ok(click):
    """Like Click.problems(), for private screens that have a Back button."""
    assert click.result.acknowledged and not click.raised and not click.logged, (click.raised, click.logged)
    return click.screen[0]


def _option(message, placeholder, start):
    """The label of the first dropdown option that begins with `start`."""
    menu = next(item for row in rows(message) for item in row.children
                if getattr(item, "placeholder", None) == placeholder)
    return next(option.label for option in menu.options if option.label.startswith(start))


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
    chosen = await sim.select(picker.screen[0], SIX_HOURS, _option(picker.screen[0], SIX_HOURS, "12:00"), user="member")
    take = next(label for label in labels(chosen.screen[0]) if label.startswith("Book "))
    return await sim.click(chosen.screen[0], take, user="member"), take.removeprefix("Book ")


async def test_minister_fcfs_sign_up_takes_a_slot(sim):
    post = await _day_post(sim)
    done, time = await _sign_up(sim, post)
    assert not done.problems(), done.problems()
    message, ephemeral = done.screen
    assert ephemeral and f"You're registered for Research Day at {time} UTC" in text(message)
    assert labels(message) == ["Change Time", "Change Tag", "Cancel My Slot"]
    assert f"`{time}` [LOL] Phatty" in _plain(sim.current(post))


async def test_minister_my_slot_cancels_the_booking(sim):
    post = await _day_post(sim)
    _, time = await _sign_up(sim, post)
    my_slot = await sim.click(post, "My Slot", user="member")
    assert not my_slot.problems() and labels(my_slot.screen[0]) == ["Change Time", "Change Tag", "Cancel My Slot"]
    cancelled = await sim.click(my_slot.screen[0], "Cancel My Slot", user="member")
    assert not cancelled.problems() and "is canceled" in text(cancelled.screen[0])
    assert not labels(cancelled.screen[0])
    assert f"`{time}` open" in _plain(sim.current(post))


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
    assert not bad.problems() and "Research speedups" in text(bad.screen[0]), bad.problems()
    assert labels(bad.screen[0]) == ["Try again"]
    form = await sim.click(bad.screen[0], "Try again", user="member")
    done = await sim.submit_modal(form, {**answers, "Research speedups": "1.5k"}, user="member")
    assert not done.problems(), done.problems()
    message, ephemeral = done.screen
    assert ephemeral and "20:00 to 03:00 UTC" in text(message)
    assert "**Research speedups:** 1,500" in text(message)
    assert labels(message) == ["Edit Application", "Change Tag", "Withdraw"]
    assert "1 applied" in text(sim.current(post))


# --- Minister day post -------------------------------------------------------------------------


async def test_minister_day_post_shows_blocks_and_buttons(sim):
    import simcord
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'fcfs')",
            (sim.guild.id,),
        )
    post_cog = sim.bot.get_cog("MinisterPost")
    await post_cog.refresh_day_post(sim.guild.id, "Research Day")
    stored = sim.env.backend.get_message(sim.channel.id, post_cog.reference(sim.guild.id, "Research Day"))
    post = simcord.results.to_discord_message(sim.env, stored)
    assert all(f"`{time}` open" in text(post) for time in ("00:00", "06:00", "12:00", "23:30"))
    assert labels(post) == ["Sign up", "My Slot"]
    signup = await sim.click(post, "Sign up", user="member")
    assert not signup.problems() and "Player ID" in modal_fields(signup), signup.problems()
    my_slot = await sim.click(post, "My Slot", user="member")
    assert not my_slot.problems() and my_slot.screen[1], my_slot.problems()


# --- Minister day page -------------------------------------------------------------------------


def _set_day_channels(sim):
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.executemany("REPLACE INTO reference (guild_id, context, context_id) VALUES (?, ?, ?)", [
            (sim.guild.id, "Research Day channel", sim.channel.id),
            (sim.guild.id, "minister log channel", sim.channel.id)])


def _bookings():
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        return db.execute("SELECT fid, time FROM appointments ORDER BY fid").fetchall()


async def test_minister_day_page_books_moves_and_removes(sim):
    _set_day_channels(sim)
    day = await sim.walk("Minister Scheduling", "Research Day")
    for button, start, expected in (("Book", "12:00", "14:00"), ("Move to", "18:00", "20:30")):
        page = (await sim.select(day, "Pick a member", "Frosty")).screen[0]
        page = (await sim.select(page, SIX_HOURS, _option(page, SIX_HOURS, start))).screen[0]
        page = (await sim.select(page, "Pick a free time", _option(page, "Pick a free time", expected))).screen[0]
        booked = await sim.click(page, f"{button} {expected}")
        assert not booked.problems() and _bookings() == [(10001, expected)], booked.problems()
        day = booked.screen[0]
    page = (await sim.select(day, "Pick a member", "Frosty")).screen[0]
    removed = await sim.click(page, "Remove Booking")
    assert not removed.problems() and _bookings() == [], removed.problems()


async def test_minister_day_page_searches_members(sim):
    _set_day_channels(sim)
    form = await sim.click(await sim.walk("Minister Scheduling", "Research Day"), "Search")
    found = await sim.submit_modal(form, {"Name or ID": "glac"})
    assert not found.problems() and "Members matching **glac**: 1" in text(found.screen[0])
    cleared = await sim.click(found.screen[0], "Clear Search")
    assert not cleared.problems() and "matching" not in text(cleared.screen[0])


async def test_minister_screens_fit_a_full_day_on_a_big_server(big_sim):
    sim = big_sim
    _set_day_channels(sim)
    post = sim.bot.get_cog("MinisterPost")
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute("REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'fcfs')", (sim.guild.id,))
        db.executemany("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                       "VALUES (?, ?, 'Research Day', ?, 100, 'ABC', 'button')",
                       [(sim.guild.id, 20000 + n, slot) for n, slot in enumerate(post.day_slots(sim.guild.id))])
    day = await sim.walk("Minister Scheduling", "Research Day")
    picked = await sim.select(day, "Pick a member", _option(day, "Pick a member", "Player0000"))
    assert not picked.problems(), picked.problems()
    leaders = await sim.walk("Minister Scheduling", "Leaders' Panel", "Research Day", "Edit Slots")
    block = await sim.select(leaders, SIX_HOURS, _option(leaders, SIX_HOURS, "06:00"))
    assert not block.problems(), block.problems()
    assert await post.refresh_day_post(sim.guild.id, "Research Day")


# --- Minister sign-up settings -----------------------------------------------------------------


def _signup_setting(key):
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        row = db.execute("SELECT value FROM minister_settings WHERE key = ?", (key,)).fetchone()
    return row and row[0]


async def test_minister_signup_settings_toggle_and_close_time(sim):
    settings = await sim.walk("Minister Scheduling", "Settings")
    assert "Sign-ups" in entries(settings)
    screen = await sim.click(settings, "Sign-ups")
    assert not screen.problems() and title(screen.screen[0]).endswith("Sign-ups"), screen.problems()
    toggled = await sim.click(screen.screen[0], "Open Registration")
    assert not toggled.problems() and _signup_setting("open_registration") == "1", toggled.problems()
    shown = await sim.click(toggled.screen[0], "Close Time")
    refused = await sim.submit_modal(shown, {"Hours before the day starts": "99"})
    assert refused.screen[1] and "0 to" in refused.screen[0].content and _signup_setting("close_offset_hours") is None
    saved = await sim.submit_modal(await sim.click(toggled.screen[0], "Close Time"), {"Hours before the day starts": "6"})
    assert not saved.problems() and setting_button(saved.screen[0], "Close Time").label == "6 hours before"
    back = await sim.click(saved.screen[0], "Back")
    assert not back.problems() and "Sign-ups" in entries(back.screen[0])


async def test_minister_signup_mode_change_asks_first_and_keeps_data(sim):
    settings = await sim.walk("Minister Scheduling", "Settings", "Sign-ups")
    asked = await sim.select(settings, "Pick a mode", "Apply")
    assert not asked.problems(), asked.problems()
    assert "kept" in text(asked.screen[0]) and _signup_setting("mode") is None
    done = await sim.click(asked.screen[0], "Switch")
    assert not done.problems() and _signup_setting("mode") == "apply", done.problems()
    assert title(done.screen[0]).endswith("Sign-ups")


# --- Minister identity step --------------------------------------------------------------------


async def _identity_post(sim, monkeypatch):
    import simcord
    reached = []

    async def next_step(interaction, fid):
        reached.append(fid)
        await interaction.response.send_message("Registered.", ephemeral=True)

    async def start_signup(interaction, day):
        await sys.modules["cogs.minister_post"].IdentityFlow(
            sim.bot, post_cog.svs_conn, post_cog.users_conn, sim.guild.id, next_step).start(interaction)

    post_cog = sim.bot.get_cog("MinisterPost")
    monkeypatch.setattr(post_cog, "start_signup", start_signup)
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'fcfs')",
            (sim.guild.id,),
        )
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.execute("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (10004, 'Player 10004', 0, 1, '1')")
    await post_cog.refresh_day_post(sim.guild.id, "Research Day")
    stored = sim.env.backend.get_message(sim.channel.id, post_cog.reference(sim.guild.id, "Research Day"))
    return simcord.results.to_discord_message(sim.env, stored), reached


async def test_minister_identity_first_sign_up_then_no_pop_up(sim, monkeypatch):
    post, reached = await _identity_post(sim, monkeypatch)
    shown = await sim.click(post, "Sign up", user="member")
    assert list(modal_fields(shown)) == ["Player ID", "Alliance tag", "In-game name"]
    done = await sim.submit_modal(shown, {"Player ID": "10001", "Alliance tag": "[SiR]"}, user="member")
    assert not done.problems() and reached == [10001], done.problems()
    again = await sim.click(post, "Sign up", user="member")
    assert not again.problems() and again.result.modal is None and reached == [10001, 10001], again.problems()
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT alliance_tag FROM minister_players WHERE fid = 10001").fetchone() == ("SiR",)


async def test_minister_identity_refusals_and_typed_name(sim, monkeypatch):
    post, reached = await _identity_post(sim, monkeypatch)
    expected = {"abc": "as a number", "99999": "Ask a leader to add you", "10001": "Ask a leader if it is yours"}
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute("INSERT INTO minister_players (fid, discord_id) VALUES (10001, 1)")
    for player_id, wording in expected.items():
        shown = await sim.click(post, "Sign up", user="member")
        reply = await sim.submit_modal(shown, {"Player ID": player_id, "Alliance tag": "SiR"}, user="member")
        assert not reply.problems(), reply.problems()
        assert wording in text(reply.screen[0]), (player_id, text(reply.screen[0]))
        assert labels(reply.screen[0]) == ["Try again"]
    shown = await sim.click(post, "Sign up", user="global")
    bad_tag = await sim.submit_modal(shown, {"Player ID": "10004", "Alliance tag": "ab"}, user="global")
    assert "3 letters or digits" in text(bad_tag.screen[0]) and labels(bad_tag.screen[0]) == ["Try again"]
    retry = await sim.click(bad_tag.screen[0], "Try again", user="global")
    no_name = await sim.submit_modal(retry, {"Player ID": "10004", "Alliance tag": "abc"}, user="global")
    assert "in-game name" in text(no_name.screen[0]) and reached == []
    retry = await sim.click(no_name.screen[0], "Try again", user="global")
    done = await sim.submit_modal(retry, {"Player ID": "10004", "Alliance tag": "abc", "In-game name": "Phatty"},
                                  user="global")
    assert not done.problems() and reached == [10004], done.problems()
    with closing(sqlite3.connect("db/users.sqlite")) as db:
        assert db.execute("SELECT nickname FROM users WHERE fid = 10004").fetchone() == ("Phatty",)


# --- Minister custom fields --------------------------------------------------------------------


async def test_minister_fields_add_rank_and_remove(sim):
    await _leaders_panel(sim)
    fields = await sim.walk("Minister Scheduling", "Leaders' Panel", "Research Day", "Fields")
    assert "**Research speedups**" in text(fields) and "Advanced Scoring" not in entries(fields)
    form = await sim.select(fields, "Add a field", "Your own field…")
    added = await sim.submit_modal(form, {"Field name": "Gems", "Hint": "count"})
    assert not added.problems() and "**Gems** (count)" in text(added.screen[0]), added.problems()
    picked = await sim.select(added.screen[0], "Pick a field to change", "Gems")
    ranked = await sim.click(picked.screen[0], "Rank Players by It")
    assert not ranked.problems() and "ranks players" in text(ranked.screen[0]).split("**Gems**")[1]
    picked = await sim.select(ranked.screen[0], "Pick a field to change", "Gems")
    removed = await sim.click(picked.screen[0], "Remove")
    assert not removed.problems() and "Gems" not in text(removed.screen[0])


# --- Minister leaders' panel -------------------------------------------------------------------


async def _leaders_panel(sim):
    import simcord
    role = sim.guild.create_role("Leaders")
    sim.users["leader"] = sim.guild.add_member(sim.env.create_user("leader"), roles=[role])
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute("REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'mode', 'apply')", (sim.guild.id,))
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'cycle_started_at', '2026-01-01T00:00:00+00:00')",
            (sim.guild.id,),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'leaders_channel', ?)",
            (sim.guild.id, str(sim.channel.id)),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'leader_role', ?)",
            (sim.guild.id, str(role.id)),
        )
        db.execute("""INSERT INTO minister_applications (guild_id, fid, appointment_type, window_from, window_until,
                      field_values, submitted_at, source, draft_time) VALUES (?, 10001, 'Research Day', 13, 20,
                      '{"Research speedups": 1500}', '2026-11-15T12:00:00', 'button', '14:15')""", (sim.guild.id,))
        db.execute("INSERT INTO minister_players (fid, alliance_tag) VALUES (10001, 'SiR')")
    leaders = sim.bot.get_cog("MinisterLeaders")
    assert await leaders.refresh_panel(sim.guild.id)
    stored = sim.env.backend.get_message(sim.channel.id, sim.bot.get_cog("MinisterPost").reference(sim.guild.id, "leaders panel"))
    return simcord.results.to_discord_message(sim.env, stored)


async def test_minister_leaders_panel_refuses_members_and_opens_private_day_screens(sim):
    panel = await _leaders_panel(sim)
    assert not panel.content and entries(panel) == [
        "Construction Day", "Research Day", "Troops Training Day", "Start New Cycle", "Sheet Settings"]
    refused = await sim.click(panel, "Research Day", user="member")
    assert refused.screen[1] and "Only leaders can use this" in refused.screen[0].content
    for user in ("leader", "owner"):
        day = await sim.click(panel, "Research Day", user=user)
        assert not day.problems() and day.screen[1], (user, day.problems())
    applications = _ok(await sim.click(day.screen[0], "Applications"))
    assert "[SiR] Frosty" in _plain(applications)
    back = _ok(await sim.click(applications, "Back"))
    assert entries(back)[0] == "Applications"


async def test_minister_leaders_publish_confirms_and_updates_the_day_screen(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="leader")
    asked = _ok(await sim.click(day.screen[0], "Publish", user="leader"))
    assert "1 player" in text(asked)
    done = _ok(await sim.click(asked, "Publish", user="leader"))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time, source FROM appointments WHERE fid = 10001").fetchone() == ("14:15", "apply")
    assert "Published" in text(done)


async def test_minister_leaders_panel_from_settings_menu(sim):
    await _leaders_panel(sim)
    days = await sim.walk("Minister Scheduling", "Leaders' Panel")
    assert title(days).endswith("Leaders' Panel")
    day = await sim.click(days, "Research Day")
    assert not day.problems() and labels(day.screen[0])[-1] == "Back", day.problems()
    closed = await sim.click(day.screen[0], "Sign-ups")
    assert not closed.problems() and setting_button(closed.screen[0], "Sign-ups").label == "Reopen", closed.problems()
    back = await sim.click(closed.screen[0], "Back")
    assert not back.problems() and "sign-ups closed" in text(back.screen[0])
    menu = await sim.click(back.screen[0], "Back")
    assert not menu.problems() and "Leaders' Panel" in entries(menu.screen[0])


async def test_minister_leaders_suggest_then_publish(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="leader")
    asked = _ok(await sim.click(day.screen[0], "Suggest Schedule", user="leader"))
    assert "This replaces 1 draft slot that isn't locked" in text(asked)
    suggested = _ok(await sim.click(asked, "Suggest", user="leader"))
    assert "Draft** (1)" in text(suggested)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        drafted = db.execute("SELECT draft_time FROM minister_applications WHERE fid = 10001").fetchone()[0]
        assert drafted and db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
    back = _ok(await sim.click(suggested, "Back", user="leader"))
    asked = _ok(await sim.click(back, "Publish", user="leader"))
    _ok(await sim.click(asked, "Publish", user="leader"))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time FROM appointments WHERE fid = 10001").fetchone() == (drafted,)


async def test_minister_leaders_edit_slots_adds_a_player_by_id(sim):
    panel = await _leaders_panel(sim)
    day = await sim.click(panel, "Research Day", user="owner")
    edit = _ok(await sim.click(day.screen[0], "Edit Slots", user="owner"))
    assert "Move Discord Link" in labels(edit)
    block = _ok(await sim.select(edit, SIX_HOURS, _option(edit, SIX_HOURS, "18:00"), user="owner"))
    slot = _ok(await sim.select(block, "Pick a slot to change", "20:00 · free", user="owner"))
    shown = await sim.click(slot, "Add Player", user="owner")
    added = _ok(await sim.submit_modal(shown, {"Player ID": "777", "In-game name": "Outsider", "Alliance tag": "ABC"},
                                       user="owner"))
    assert "[ABC] Outsider is booked at 20:00" in _plain(added)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT time, alliance_tag FROM appointments WHERE fid = 777").fetchone() == ("20:00", "ABC")


async def test_minister_leaders_start_new_cycle_archives_and_clears(sim):
    panel = await _leaders_panel(sim)
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                   "VALUES (?, 10001, 'Research Day', '14:15', 0, 'SiR', 'apply')", (sim.guild.id,))
    refused = await sim.click(panel, "Start New Cycle", user="leader")
    assert refused.screen[1] and "Global Admins and Server Admins" in refused.screen[0].content
    asked = _ok(await sim.click(panel, "Start New Cycle", user="owner"))
    assert "Event Archive" in text(asked)
    done = _ok(await sim.click(asked, "Start New Cycle", user="owner"))
    assert "New cycle started" in text(done) and labels(done) == []
    assert "Start New Cycle" in entries(sim.current(panel))
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM minister_applications").fetchone()[0] == 0
        assert db.execute("SELECT alliance_tag FROM minister_archive_appointments").fetchone() == ("SiR",)

# --- Minister Google Sheet import ----------------------------------------------------------------

SHEET_CSV = ("\ufeffTimestamp,Player ID,Name,Day,From,Until\n"
             "11/16/2026 13:05:22,10001,Frosty,Construction,13,18\n")


class _SheetContent:
    async def iter_chunked(self, size):
        yield SHEET_CSV.encode("utf-8")


class _SheetResponse:
    status, content_type, content = 200, "text/csv", _SheetContent()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _SheetSession:
    def __init__(self, **kwargs):
        pass

    def get(self, url, **kwargs):
        return _SheetResponse()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


async def test_minister_sheet_settings_link_then_mapping_preview(sim):
    from cogs.minister_sheet import LINK_REFUSED, PRIVACY_LINE
    await _leaders_panel(sim)
    sim.bot.get_cog("MinisterSheet").session_factory = _SheetSession
    days = await sim.walk("Minister Scheduling", "Leaders' Panel")
    shown = await sim.click(days, "Sheet Settings")
    assert shown.result.modal is not None and "Link of the response sheet" in modal_fields(shown)
    refused = await sim.submit_modal(shown, {"Link of the response sheet": "https://example.com/sheet"})
    assert refused.screen[1] and LINK_REFUSED in refused.screen[0].content
    again = await sim.click(days, "Sheet Settings")
    linked = await sim.submit_modal(again, {"Link of the response sheet":
                                            "https://docs.google.com/spreadsheets/d/AbC/edit#gid=0"})
    assert not linked.problems(), linked.problems()
    page = linked.screen[0]
    assert PRIVACY_LINE in text(page) and "Still to map: Player ID, Day" in text(page)
    for detail, column in (("Player ID", "Player ID"), ("Day", "Day"), ("Available from", "From"),
                           ("Available until", "Until"), ("Timestamp", "Timestamp")):
        picked = _ok(await sim.select(page, "Pick a detail to change its column", detail))
        page = _ok(await sim.select(picked, f"Column for {detail}", column))
    assert "`10001` · No name · Construction Day" in text(page)
    assert "Every column the import needs is mapped." in text(page)
    back = await sim.click(page, "Back")
    assert not back.problems() and "Import Now" in entries(back.screen[0]), back.problems()
    imported = _ok(await sim.click(back.screen[0], "Import Now"))
    assert "Imported 1, 0 problems." in text(imported)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT window_from, window_until, source FROM minister_applications WHERE fid = 10001 "
                          "AND appointment_type = 'Construction Day'").fetchone() == (13, 18, "sheet")



async def test_minister_sheet_buttons_on_the_public_panel(sim):
    import json
    from cogs.minister_sheet import SHEET_REMOVED
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'sheet_url', ?)",
            (sim.guild.id, "https://docs.google.com/spreadsheets/d/AbC/edit"),
        )
        db.execute(
            "REPLACE INTO minister_settings (guild_id, key, value) VALUES (?, 'sheet_mapping', ?)",
            (sim.guild.id, json.dumps({"id": "Player ID", "day": "Day", "from": "From", "until": "Until",
                                       "timestamp": "Timestamp"})),
        )
    panel = await _leaders_panel(sim)
    sim.bot.get_cog("MinisterSheet").session_factory = _SheetSession
    assert entries(panel)[-3:] == ["Sheet Settings", "Import Now", "Sheet Problems"]
    imported = await sim.click(panel, "Import Now", user="leader")
    assert imported.screen[1] and "Imported 1, 0 problems." in text(sim.current(_ok(imported)))
    problems = await sim.click(panel, "Sheet Problems", user="leader")
    assert not problems.problems() and problems.screen[1], problems.problems()
    assert "Every row from the sheet was imported." in text(problems.screen[0])
    settings = await sim.click(panel, "Sheet Settings", user="leader")
    screen = sim.current(_ok(settings))
    assert settings.screen[1]
    assert "Every column the import needs is mapped." in text(screen) and "Back" not in labels(screen)
    asked = _ok(await sim.click(screen, "Remove Sheet", user="leader"))
    assert title(asked).endswith("Remove the sheet?")
    after = _ok(await sim.click(asked, "Remove Sheet", user="leader"))
    assert SHEET_REMOVED in text(after) and labels(after) == ["Set Link"]
    assert entries(sim.current(panel))[-1] == "Sheet Settings"
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM minister_settings WHERE key LIKE 'sheet_%'").fetchone()[0] == 0
        assert db.execute("SELECT source FROM minister_applications WHERE appointment_type = 'Construction Day'"
                          ).fetchone() == ("sheet",)

# --- Minister Event Archive ----------------------------------------------------------------------


async def test_minister_event_archive_saves_then_clears(sim):
    with closing(sqlite3.connect("db/svs.sqlite")) as db, db:
        db.execute(
            "REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', ?)",
            (sim.guild.id, sim.channel.id),
        )
        db.execute("INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance, alliance_tag, source) "
                   "VALUES (?, 10001, 'Research Day', '14:15', 0, 'SiR', 'button')", (sim.guild.id,))
    archive = await sim.walk("Minister Scheduling", "Event Archive")
    shown = await sim.click(archive, "Save Current Schedule")
    saved = await sim.submit_modal(shown, {"Name": "SvS Sim"})
    assert not saved.raised and not saved.logged, (saved.raised, saved.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT archive_name FROM minister_archives").fetchall() == [("SvS Sim",)]
    assert "Saved 1 booking as **SvS Sim**" in text(saved.screen[0])
    cleared = await sim.click(saved.screen[0], "Clear All Days")
    assert not cleared.raised and not cleared.logged, (cleared.raised, cleared.logged)
    with closing(sqlite3.connect("db/svs.sqlite")) as db:
        assert db.execute("SELECT COUNT(*) FROM appointments").fetchone()[0] == 0
