import asyncio
import re
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

import cogs.minister_menu as mm
import cogs.minister_post as mp
import cogs.minister_schedule as ms
from cogs.pimp_my_bot import confirm_timeout
from v2_text import Click, pick, press, v2_button, v2_select, v2_text
from cogs.minister_signup import get_reference, scope_minister_tables, ensure_signup_schema, get_setting, set_setting

GUILD = 1

DAYS = ["Construction Day", "Research Day", "Troops Training Day"]


class RefreshSpy:
    """Stands in for the day posts and the leaders' panel."""

    def __init__(self):
        self.days, self.panels = [], []

    async def refresh_days(self, guild_id, days):
        self.days.extend(days)
        return True

    async def refresh_panel(self, guild_id):
        self.panels.append(guild_id)
        return True

    async def remove_panel_setup(self, guild_id):
        self.panels.remove(guild_id)


@pytest.fixture
def svs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect(tmp_path / "db" / "svs.sqlite")) as setup:
        setup.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
        setup.execute("""CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT,
            alliance INTEGER, PRIMARY KEY (fid, appointment_type))""")
        setup.execute("CREATE TABLE minister_archive_appointments (archive_id INTEGER, fid INTEGER)")
        setup.commit()
    conn = sqlite3.connect(tmp_path / "db" / "svs.sqlite", check_same_thread=False)
    scope_minister_tables(conn)
    ensure_signup_schema(conn)
    yield conn
    conn.close()


@pytest.fixture(autouse=True)
def admin_user(monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, True)))


@pytest.fixture
def spy():
    return RefreshSpy()


@pytest.fixture
def cog(svs, spy):
    menu = mm.MinisterMenu.__new__(mm.MinisterMenu)
    menu.svs_conn = svs
    menu.bot = SimpleNamespace(get_guild=lambda guild_id: None, get_cog=lambda name: spy)
    return menu


def _run(coro):
    return asyncio.run(coro)


def _schedule(svs, post=None):
    schedule = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    schedule.svs_conn = svs
    schedule.bot = SimpleNamespace(get_cog=lambda name: post)
    return schedule


def _choose_channel(svs, context, channel_id=77, guild_id=GUILD, post=None):
    guild = SimpleNamespace(id=guild_id, get_channel=lambda channel_id: None)
    _run(_schedule(svs, post).save_channel(guild, context, channel_id))


def test_first_day_channel_sets_fcfs(svs):
    _choose_channel(svs, "Research Day channel")
    assert get_setting(svs, GUILD, "mode") == "fcfs"
    assert get_setting(svs, GUILD, "archive_mode") == "automatic"


def test_log_channel_does_not_set_mode(svs):
    _choose_channel(svs, "minister log channel")
    assert get_setting(svs, GUILD, "mode") is None


def test_existing_install_with_mode_off_keeps_it(svs):
    svs.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', 5)", (GUILD,))
    set_setting(svs, GUILD, "mode", "off")
    _choose_channel(svs, "Construction Day channel")
    assert get_setting(svs, GUILD, "mode") == "off"


def _settings(cog):
    return mm.SignupSettings(cog, GUILD)


def test_mode_change_asks_first_then_refreshes_posts(cog, spy):
    asked = pick(_settings(cog), "Pick a mode", "apply")
    assert "kept" in asked.text and asked.view.timeout == confirm_timeout()
    assert get_setting(cog.svs_conn, GUILD, "mode") is None and spy.days == []
    done = asked.press("Switch")
    assert get_setting(cog.svs_conn, GUILD, "mode") == "apply" and spy.days == DAYS
    assert _picked_modes(done) == ["apply"]


def test_mode_change_can_be_left(cog, spy):
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    back = pick(_settings(cog), "Pick a mode", "off").press("Back")
    assert get_setting(cog.svs_conn, GUILD, "mode") == "fcfs" and spy.days == []
    assert _picked_modes(back) == ["fcfs"]


def test_picking_the_current_mode_asks_nothing(cog):
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    assert _picked_modes(pick(_settings(cog), "Pick a mode", "fcfs")) == ["fcfs"]


def _picked_modes(click):
    return [option.value for option in v2_select(click.view, "Pick a mode").options if option.default]


@pytest.mark.parametrize("name, key, on, off", [("Open Registration", "open_registration", "1", "0"),
                                                ("Auto-Cycle", "archive_mode", "automatic", "manual")])
def test_toggles(cog, name, key, on, off):
    turned_on = press(_settings(cog), name)
    assert get_setting(cog.svs_conn, GUILD, key) == on
    assert v2_button(turned_on.view, name).label == "On"
    turned_on.press(name)
    assert get_setting(cog.svs_conn, GUILD, key) == off


@pytest.mark.parametrize("text,saved", [("0", "0"), ("24", "24"), (" 72 ", "72")])
def test_close_time_accepts_whole_hours_and_refreshes_the_posts(cog, spy, text, saved):
    press(_settings(cog), "Close Time").submit(text)
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") == saved and spy.days == DAYS


@pytest.mark.parametrize("text", ["-1", "73", "2.5", "abc", "", "²"])
def test_close_time_refuses_anything_else(cog, text):
    set_setting(cog.svs_conn, GUILD, "close_offset_hours", "5")
    refused = press(_settings(cog), "Close Time").submit(text)
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") == "5"
    assert "0 to 72" in refused.told[0] and refused.view is None


@pytest.mark.parametrize("hours, shown", [("0", "Day start"), ("1", "1 hour before"), ("3", "3 hours before")])
def test_close_time_is_shown(cog, hours, shown):
    set_setting(cog.svs_conn, GUILD, "close_offset_hours", hours)
    assert v2_button(_settings(cog), "Close Time").label == shown


def test_leaders_channel_saved_and_cleared(cog, spy):
    pick(_settings(cog), "Pick a channel", "321")
    assert get_setting(cog.svs_conn, GUILD, "leaders_channel") == "321" and spy.panels == [GUILD]
    assert "panel is removed" in pick(_settings(cog), "Pick a channel").text and spy.panels == []


def test_leader_role_saved_and_cleared(cog):
    pick(_settings(cog), "Pick a role", "55")
    assert get_setting(cog.svs_conn, GUILD, "leader_role") == "55"
    pick(_settings(cog), "Pick a role")
    assert get_setting(cog.svs_conn, GUILD, "leader_role") is None


@pytest.mark.parametrize("rights", [(False, False), (True, False)])
def test_only_global_admins_change_signups(cog, monkeypatch, rights):
    opened = press(_settings(cog), "Close Time")
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: rights))
    for refused in (press(_settings(cog), "Open Registration"), opened.submit("5")):
        assert refused.view is None and "Global Admins" in refused.told[0]
    assert get_setting(cog.svs_conn, GUILD, "open_registration") is None
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") is None


def test_refresh_error_does_not_fail_the_mode_change(cog):
    async def boom(guild_id, day):
        raise RuntimeError("x")
    post = mp.MinisterPost.__new__(mp.MinisterPost)
    post.waiting_refreshes, post.day_channel = set(), boom
    cog.bot.get_cog = lambda name: post
    pick(_settings(cog), "Pick a mode", "apply").press("Switch")
    assert get_setting(cog.svs_conn, GUILD, "mode") == "apply"


def test_settings_show_only_what_you_may_use(cog):
    everything = v2_text(mm.MinisterSettings(cog, GUILD, True, "By hand"))
    assert all(f"**{name}**" in everything for name in
               ("Sign-ups", "Slot Reminders", "List Display", "Time Slot Mode", "Update Names", "Clear a Day"))
    names_only = v2_text(mm.MinisterSettings(cog, GUILD, False, "By hand"))
    assert re.findall(r"\*\*(.+?)\*\*", names_only) == ["Update Names"]


def test_race_loser_with_no_free_slot_keeps_taken_notice(tmp_path, monkeypatch):
    from tests.test_minister_post import _make_dbs, _fake_bot
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    cog = mp.MinisterPost(_fake_bot(None))
    try:
        monkeypatch.setattr(cog, "can_change", lambda guild_id, day, mode="fcfs", state=None: True)
        monkeypatch.setattr(cog, "day_slots", lambda guild_id: ["12:00"])
        cog.svs_conn.execute(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, 9, 'Research Day', '12:00', 5)")
        replies = []

        async def capture(interaction, title, text, *rows):
            replies.append(text)
        monkeypatch.setattr(mp, "reply_privately", capture)
        _run(cog.show_pick_time(Click(), "Research Day", 1, notice=mp.SLOT_TAKEN))
        assert replies[0].startswith(mp.SLOT_TAKEN) and "Every time on Research Day is taken" in replies[0]
    finally:
        cog.close_connections()


def test_day_channel_picker_offers_text_channels_only(cog):
    setup = mm.ChannelSetup(cog, Click().guild, True)
    pickers = [item for item in setup.walk_children() if isinstance(item, mm.discord.ui.ChannelSelect)]
    assert [picker.channel_types for picker in pickers[:3]] == [[mm.discord.ChannelType.text]] * 3
    assert all(picker.min_values == 0 for picker in pickers)
    assert "Clear a choice" not in v2_text(mm.ChannelSetup(cog, Click().guild, False))


def test_schema_without_reference_table_does_not_raise():
    conn = sqlite3.connect(":memory:")
    scope_minister_tables(conn)
    ensure_signup_schema(conn)
    assert get_setting(conn, GUILD, "mode") is None
    conn.close()


def test_failed_schema_setup_releases_the_database():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE appointments (
        guild_id INTEGER NOT NULL, fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
        PRIMARY KEY (guild_id, fid, appointment_type))""")
    conn.execute("CREATE TABLE minister_settings (setting_name TEXT PRIMARY KEY, setting_value TEXT)")
    conn.execute("""CREATE TABLE IF NOT EXISTS reference (
        guild_id INTEGER NOT NULL, context TEXT NOT NULL, context_id INTEGER,
        PRIMARY KEY (guild_id, context))""")
    conn.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', 1)", (GUILD,))
    with pytest.raises(sqlite3.OperationalError):
        scope_minister_tables(conn)
        ensure_signup_schema(conn)
    assert not conn.in_transaction
    conn.close()


def test_day_channel_is_saved_for_its_server(svs):
    _choose_channel(svs, "Research Day channel", guild_id=42)
    assert get_reference(svs, 42, "Research Day channel") == 77


def test_first_day_channel_on_fresh_install_posts(tmp_path, monkeypatch):
    from tests.test_minister_post import CHANNEL_ID, NEW_MESSAGE_ID, FakeChannel, _make_dbs, _fake_bot
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    channel = FakeChannel()
    bot = _fake_bot(None)
    bot.get_channel = lambda channel_id: channel if channel_id == CHANNEL_ID else None
    post = mp.MinisterPost(bot)
    try:
        _choose_channel(post.svs_conn, "Research Day channel", CHANNEL_ID, post=post)
        assert len(channel.sent) == 1 and post.reference(GUILD, "Research Day") == NEW_MESSAGE_ID
    finally:
        post.close_connections()


def _slot_mode(cog, mode):
    cog.svs_conn.execute("INSERT OR REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'slot_mode', ?)",
                         (GUILD, mode))
    cog.svs_conn.commit()


def _switch(cog, mode):
    """Picks a mode on the Time Slot Mode page. Returns what the page says."""
    return pick(mm.SlotModePage(cog, GUILD), "Pick a mode", str(mode)).text


def test_slot_mode_switch_moves_drafts_and_refreshes_posts_without_bookings(cog, svs, spy):
    from cogs.minister_signup import get_application, save_application, set_draft_time
    _slot_mode(cog, 0)
    save_application(svs, GUILD, 7, "Research Day", 13, 20, {}, "button", "2026-11-15T12:00:00+00:00")
    set_draft_time(svs, GUILD, 7, "Research Day", "14:30")
    svs.commit()
    shown = _switch(cog, 1)
    assert get_application(svs, GUILD, 7, "Research Day")["draft_time"] == "14:15"
    assert svs.execute("SELECT context_id FROM reference WHERE context = 'slot_mode'").fetchone()[0] == 1
    assert spy.days == DAYS and "Switched to **Offset**" in shown


def test_slot_mode_switch_moves_flagged_times(cog, svs, spy):
    from cogs.minister_leaders import flagged_players
    from cogs.minister_signup import save_application
    _slot_mode(cog, 0)
    save_application(svs, GUILD, 7, "Research Day", 13, 20, {}, "button", "2026-11-15T12:00:00+00:00")
    svs.execute("UPDATE minister_applications SET flagged_time = '18:30' WHERE fid = 7")
    svs.commit()
    _switch(cog, 1)
    assert flagged_players(svs, GUILD, "Research Day") == [(7, "18:15")]


def test_slot_mode_switch_refuses_when_a_draft_collides_with_a_booking(cog, svs, spy):
    from cogs.minister_signup import save_application, set_draft_time
    _slot_mode(cog, 1)
    svs.execute(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, 9, 'Research Day', '23:15', 0)")
    save_application(svs, GUILD, 7, "Research Day", 22, 2, {}, "button", "2026-11-15T12:00:00+00:00")
    set_draft_time(svs, GUILD, 7, "Research Day", "23:45")
    svs.commit()
    assert "same new slot" in _switch(cog, 0)
    assert svs.execute("SELECT time FROM appointments WHERE fid = 9").fetchone()[0] == "23:15"


def test_slot_mode_switch_refuses_when_old_duplicates_share_a_time(cog, svs, spy):
    _slot_mode(cog, 0)
    svs.executemany(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, ?, 'Research Day', '14:30', 0)",
                    [(7,), (8,)])
    svs.commit()
    assert "same new slot" in _switch(cog, 1)
    assert svs.execute("SELECT context_id FROM reference WHERE context = 'slot_mode'").fetchone()[0] == 0


def test_new_schema_starts_the_cycle_clock():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER)")
    db.execute("INSERT INTO reference VALUES ('minister guild id', ?)", (GUILD,))
    db.execute("INSERT INTO reference VALUES ('Research Day channel', 1)")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    first = get_setting(db, GUILD, "cycle_started_at")
    assert first is not None
    scope_minister_tables(db)
    ensure_signup_schema(db)
    assert get_setting(db, GUILD, "cycle_started_at") == first


def test_no_old_settings_paths_remain():
    import inspect
    import cogs.minister_schedule as schedule
    for module in (mm, schedule):
        source = inspect.getsource(module)
        assert "Other Features" not in source and "-->" not in source
