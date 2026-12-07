import asyncio
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

import cogs.minister_menu as mm
import cogs.minister_post as mp
from cogs.minister_schedule import ChannelSelect
from cogs.minister_signup import get_reference, scope_minister_tables, ensure_signup_schema, get_setting, set_setting

GUILD = 1

DAYS = ["Construction Day", "Research Day", "Troops Training Day"]


class FakeResponse:
    def __init__(self):
        self.sent, self.edited, self.modals, self.deferred = [], [], [], False

    def is_done(self):
        return bool(self.sent or self.edited or self.modals or self.deferred)

    async def send_message(self, *args, **kwargs):
        self.sent.append({**kwargs, "content": args[0] if args else None})

    async def edit_message(self, **kwargs):
        self.edited.append(kwargs)

    async def send_modal(self, modal):
        self.modals.append(modal)

    async def defer(self, **kwargs):
        self.deferred = True


class FakeInteraction:
    def __init__(self, parent_message=None):
        self.response = FakeResponse()
        self.user = SimpleNamespace(id=1)
        self.guild = SimpleNamespace(id=GUILD, get_channel=lambda channel_id: None)
        self.message = parent_message
        self.deleted = False

    async def delete_original_response(self):
        self.deleted = True


class FakeParentMessage:
    def __init__(self):
        self.edits = []

    async def edit(self, **kwargs):
        self.edits.append(kwargs)


class FakeCog:
    def __init__(self, conn, bot):
        self.svs_conn, self.bot = conn, bot
        self.shown = []

    async def show_signup_settings(self, interaction, notice=None):
        self.shown.append(notice)

    async def show_settings_menu(self, interaction):
        self.shown.append("settings")


class RefreshSpy:
    def __init__(self):
        self.days = []

    async def refresh_days(self, guild_id, days):
        self.days.extend(days)
        return True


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
    bot = SimpleNamespace(get_cog=lambda name: spy if name == "MinisterPost" else None)
    return FakeCog(svs, bot)


def _run(coro):
    return asyncio.run(coro)


def _choose_channel(monkeypatch, context, channel_id=77):
    select = ChannelSelect(SimpleNamespace(get_cog=lambda name: None), context)
    monkeypatch.setattr(ChannelSelect, "values", property(lambda self: [SimpleNamespace(id=channel_id)]))
    _run(select.callback(FakeInteraction()))


def _child(view, label=None, kind=None):
    return next(c for c in view.children
                if (label is None or getattr(c, "label", None) == label) and (kind is None or isinstance(c, kind)))


def test_first_day_channel_sets_fcfs(svs, monkeypatch):
    _choose_channel(monkeypatch, "Research Day channel")
    assert get_setting(svs, GUILD, "mode") == "fcfs"
    assert get_setting(svs, GUILD, "archive_mode") == "automatic"


def test_log_channel_does_not_set_mode(svs, monkeypatch):
    _choose_channel(monkeypatch, "minister log channel")
    assert get_setting(svs, GUILD, "mode") is None


def test_existing_install_with_mode_off_keeps_it(svs, monkeypatch):
    svs.execute("INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'Research Day channel', 5)", (GUILD,))
    set_setting(svs, GUILD, "mode", "off")
    _choose_channel(monkeypatch, "Construction Day channel")
    assert get_setting(svs, GUILD, "mode") == "off"


def test_mode_select_opens_confirm_without_saving(cog, monkeypatch):
    select = _child(mm.SignupSettingsView(cog, GUILD), kind=mm.ModeSelect)
    monkeypatch.setattr(mm.ModeSelect, "values", property(lambda self: ["apply"]))
    interaction = FakeInteraction(FakeParentMessage())
    _run(select.callback(interaction))
    sent = interaction.response.sent[0]
    assert sent["ephemeral"] and "kept" in sent["embed"].description
    assert isinstance(sent["view"], mm.ModeConfirmView) and sent["view"].timeout == mm.confirm_timeout()
    assert get_setting(cog.svs_conn, GUILD, "mode") is None


def test_mode_change_refreshes_posts(cog, spy):
    parent = FakeParentMessage()
    confirm = mm.ModeConfirmView(cog, GUILD, "apply", FakeInteraction(parent))
    interaction = FakeInteraction()
    _run(_child(confirm, "Confirm").callback(interaction))
    assert get_setting(cog.svs_conn, GUILD, "mode") == "apply"
    assert spy.days == DAYS
    assert parent.edits and parent.edits[0]["content"] is None and parent.edits[0]["embed"] is not None
    assert interaction.deleted


def test_mode_cancel_dismisses_and_keeps_mode(cog, spy):
    set_setting(cog.svs_conn, GUILD, "mode", "fcfs")
    parent = FakeParentMessage()
    confirm = mm.ModeConfirmView(cog, GUILD, "off", FakeInteraction(parent))
    interaction = FakeInteraction()
    _run(_child(confirm, "Cancel").callback(interaction))
    assert get_setting(cog.svs_conn, GUILD, "mode") == "fcfs" and spy.days == [] and interaction.deleted
    mode_select = _child(parent.edits[0]["view"], kind=mm.ModeSelect)
    assert [option.value for option in mode_select.options if option.default] == ["fcfs"]


def test_open_registration_toggles(cog):
    button = _child(mm.SignupSettingsView(cog, GUILD), "Open Registration: Off")
    _run(button.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "open_registration") == "1"
    _run(button.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "open_registration") == "0"


def test_auto_cycle_toggles_between_modes(cog):
    button = _child(mm.SignupSettingsView(cog, GUILD), "Auto-Cycle: Off")
    _run(button.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "archive_mode") == "automatic"
    _run(button.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "archive_mode") == "manual"


@pytest.mark.parametrize("text,saved", [("0", "0"), ("24", "24"), (" 72 ", "72")])
def test_close_time_accepts_whole_hours(cog, text, saved):
    modal = mm.CloseTimeModal(cog, GUILD)
    modal.hours._value = text
    _run(modal.on_submit(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") == saved


@pytest.mark.parametrize("text", ["-1", "73", "2.5", "abc", "", "²"])
def test_close_time_refuses_anything_else(cog, text):
    set_setting(cog.svs_conn, GUILD, "close_offset_hours", "5")
    modal = mm.CloseTimeModal(cog, GUILD)
    modal.hours._value = text
    interaction = FakeInteraction()
    _run(modal.on_submit(interaction))
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") == "5"
    assert cog.shown == [mm.CLOSE_TIME_REFUSAL] and not interaction.response.sent


def test_leaders_channel_saved(cog, monkeypatch):
    select = _child(mm.SignupSettingsView(cog, GUILD), kind=mm.LeadersChannelSelect)
    monkeypatch.setattr(mm.LeadersChannelSelect, "values", property(lambda self: [SimpleNamespace(id=321)]))
    _run(select.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "leaders_channel") == "321"


def test_leader_role_saved_and_cleared(cog, monkeypatch):
    select = _child(mm.SignupSettingsView(cog, GUILD), kind=mm.LeaderRoleSelect)
    assert select.min_values == 0
    monkeypatch.setattr(mm.LeaderRoleSelect, "values", property(lambda self: [SimpleNamespace(id=55)]))
    _run(select.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "leader_role") == "55"
    shown = _child(mm.SignupSettingsView(cog, GUILD), kind=mm.LeaderRoleSelect)
    assert [value.id for value in shown.default_values] == [55]
    monkeypatch.setattr(mm.LeaderRoleSelect, "values", property(lambda self: []))
    _run(select.callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "leader_role") is None


def test_embed_lists_controls_in_order_with_current_values(svs):
    set_setting(svs, GUILD, "mode", "fcfs")
    set_setting(svs, GUILD, "close_offset_hours", "3")
    text = mm.signup_settings_embed(svs, GUILD).description
    names = ("Mode", "Leaders Channel", "Leader Role", "Open Registration", "Auto-Cycle", "Close Time")
    positions = [text.index(f"**{name}**") for name in names]
    assert positions == sorted(positions)
    assert "First come, first served" in text and "3 hours" in text


def test_embed_notice_shown_first(svs):
    assert mm.signup_settings_embed(svs, GUILD, "Nope").description.startswith("Nope")


def test_back_returns_to_settings(cog):
    _run(_child(mm.SignupSettingsView(cog, GUILD), "Back").callback(FakeInteraction()))
    assert cog.shown == ["settings"]


def test_settings_view_rows_fit(cog):
    view = mm.SignupSettingsView(cog, GUILD)
    assert view.timeout == mm.menu_timeout()
    rows = {}
    for child in view.children:
        rows.setdefault(child.row, []).append(child)
    assert [c.label for c in rows[max(rows)]] == ["Open Registration: Off", "Auto-Cycle: Off", "Close Time", "Back"]
    assert all(len(items) <= 5 for items in rows.values())


def test_non_admin_is_refused_everywhere(cog, monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (False, False)))
    interaction = FakeInteraction(FakeParentMessage())
    assert _run(mm.SignupSettingsView(cog, GUILD).interaction_check(interaction)) is False
    assert "permission" in interaction.response.sent[0]["content"]
    assert _run(mm.ModeConfirmView(cog, GUILD, "apply", interaction).interaction_check(FakeInteraction())) is False
    modal = mm.CloseTimeModal(cog, GUILD)
    modal.hours._value = "5"
    _run(modal.on_submit(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "close_offset_hours") is None


def test_refresh_error_does_not_fail_confirm(cog):
    async def boom(day):
        raise RuntimeError("x")
    post = mp.MinisterPost.__new__(mp.MinisterPost)
    post.waiting_refreshes, post.day_channel = set(), boom
    cog.bot = SimpleNamespace(get_cog=lambda name: post)
    _run(_child(mm.ModeConfirmView(cog, GUILD, "apply", FakeInteraction(FakeParentMessage())), "Confirm").callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "mode") == "apply"


def test_settings_menu_has_signups_button():
    view = mm.MinisterSettingsView(SimpleNamespace(), SimpleNamespace(), True)
    assert "Sign-ups" in [c.label for c in view.children]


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

        async def capture(interaction, title, text, view=None):
            replies.append(text)
        monkeypatch.setattr(mp, "reply_privately", capture)
        _run(cog.show_pick_time(FakeInteraction(), "Research Day", 1, notice=mp.SLOT_TAKEN))
        assert replies[0].startswith(mp.SLOT_TAKEN) and "Every time on Research Day is taken" in replies[0]
    finally:
        cog.close_connections()


def test_alliance_admin_cannot_change_signups(cog, monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, False)))
    interaction = FakeInteraction(FakeParentMessage())
    assert _run(mm.SignupSettingsView(cog, GUILD).interaction_check(interaction)) is False
    assert "permission" in interaction.response.sent[0]["content"]
    assert _child(mm.MinisterSettingsView(SimpleNamespace(), SimpleNamespace(), False), "Sign-ups").disabled


def test_mode_change_refreshes_posts_when_parent_edit_fails(cog, spy):
    class GoneMessage:
        async def edit(self, **kwargs):
            raise mm.discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Unknown Message")
    confirm = mm.ModeConfirmView(cog, GUILD, "apply", FakeInteraction(GoneMessage()))
    _run(_child(confirm, "Confirm").callback(FakeInteraction()))
    assert get_setting(cog.svs_conn, GUILD, "mode") == "apply" and spy.days == DAYS


def test_close_time_says_one_hour(svs):
    set_setting(svs, GUILD, "close_offset_hours", "1")
    assert "1 hour before the day starts" in mm.signup_settings_embed(svs, GUILD).description


def test_minister_settings_rows_balanced():
    view = mm.MinisterSettingsView(SimpleNamespace(), SimpleNamespace(), True)
    rows = {}
    for child in view.children:
        rows.setdefault(child.row, []).append(child.label)
    assert list(rows.values()) == [["Update Names", "Time Slot Mode", "Slot Reminders", "Sign-ups"],
                                   ["List Display", "Delete All Reservations", "Clear Channels", "Back"]]


def test_minister_settings_embed_lists_every_button_in_order():
    text = _run(mm.minister_settings_embed("Done")).description
    assert text.startswith(f"{mm.theme.verifiedIcon} **Done**")
    names = ("Update Names", "Time Slot Mode", "Slot Reminders", "Sign-ups", "List Display",
             "Delete All Reservations", "Clear Channels")
    positions = [text.index(f"**{name}**") for name in names]
    assert positions == sorted(positions)


def test_day_channel_select_offers_text_channels_only():
    select = ChannelSelect(SimpleNamespace(get_cog=lambda name: None), "Research Day channel")
    assert select.channel_types == [mm.discord.ChannelType.text]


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


def test_day_channel_select_records_the_server(svs, monkeypatch):
    select = ChannelSelect(SimpleNamespace(get_cog=lambda name: None), "Research Day channel")
    monkeypatch.setattr(ChannelSelect, "values", property(lambda self: [SimpleNamespace(id=77)]))
    interaction = FakeInteraction()
    interaction.guild = SimpleNamespace(id=42)
    _run(select.callback(interaction))
    assert get_reference(svs, 42, "Research Day channel") == 77


def test_first_day_channel_on_fresh_install_posts(tmp_path, monkeypatch):
    from tests.test_minister_post import CHANNEL_ID, NEW_MESSAGE_ID, FakeChannel, _make_dbs, _fake_bot
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    channel = FakeChannel()
    bot = _fake_bot(None)
    post = mp.MinisterPost(bot)
    menu = mm.MinisterMenu.__new__(mm.MinisterMenu)
    menu.bot = bot
    bot.get_channel = lambda channel_id: channel if channel_id == CHANNEL_ID else None
    bot.get_cog = lambda name: {"MinisterPost": post, "MinisterMenu": menu}.get(name)
    try:
        monkeypatch.setattr(ChannelSelect, "values", property(lambda self: [SimpleNamespace(id=CHANNEL_ID)]))
        _run(ChannelSelect(bot, "Research Day channel").callback(FakeInteraction()))
        assert len(channel.sent) == 1 and post.reference(GUILD, "Research Day") == NEW_MESSAGE_ID
    finally:
        post.close_connections()


def test_close_time_save_refreshes_the_day_posts(cog, spy):
    modal = mm.CloseTimeModal(cog, GUILD)
    modal.hours._value = "6"
    _run(modal.on_submit(FakeInteraction()))
    assert spy.days == DAYS


class FakeFollowup:
    def __init__(self):
        self.sent = []

    async def send(self, *args, **kwargs):
        self.sent.append({**kwargs, "content": args[0] if args else None})


def _slot_menu(svs, spy):
    menu = object.__new__(mm.MinisterMenu)
    menu.svs_conn, menu.svs_cursor = svs, svs.cursor()
    menu.bot = SimpleNamespace(get_cog=lambda name: spy if name == "MinisterPost" else None)
    menu.shown = []

    async def show_time_slot_mode_menu(interaction, notice=None):
        menu.shown.append(notice)
    menu.show_time_slot_mode_menu = show_time_slot_mode_menu
    svs.execute("INSERT OR REPLACE INTO reference (guild_id, context, context_id) VALUES (?, 'slot_mode', 0)", (GUILD,))
    svs.commit()
    return menu


def _switch(menu):
    interaction = FakeInteraction()
    interaction.followup = FakeFollowup()
    _run(menu.migrate_time_slots(interaction, 0, 1))
    return interaction


def test_slot_mode_switch_moves_drafts_and_refreshes_posts_without_bookings(svs, spy):
    from cogs.minister_signup import get_application, save_application, set_draft_time
    menu = _slot_menu(svs, spy)
    save_application(svs, GUILD, 7, "Research Day", 13, 20, {}, "button", "2026-11-15T12:00:00+00:00")
    set_draft_time(svs, GUILD, 7, "Research Day", "14:30")
    svs.commit()
    _switch(menu)
    assert get_application(svs, GUILD, 7, "Research Day")["draft_time"] == "14:15"
    assert svs.execute("SELECT context_id FROM reference WHERE context = 'slot_mode'").fetchone()[0] == 1
    assert spy.days == DAYS and len(menu.shown) == 1 and "Switched to **Offset**" in menu.shown[0]


def test_slot_mode_switch_moves_flagged_times(svs, spy):
    from cogs.minister_leaders import flagged_players
    from cogs.minister_signup import save_application
    menu = _slot_menu(svs, spy)
    save_application(svs, GUILD, 7, "Research Day", 13, 20, {}, "button", "2026-11-15T12:00:00+00:00")
    svs.execute("UPDATE minister_applications SET flagged_time = '18:30' WHERE fid = 7")
    svs.commit()
    _switch(menu)
    assert flagged_players(svs, GUILD, "Research Day") == [(7, "18:15")]


def test_slot_mode_switch_refuses_when_a_draft_collides_with_a_booking(svs, spy):
    from cogs.minister_signup import save_application, set_draft_time
    menu = _slot_menu(svs, spy)
    svs.execute(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, 9, 'Research Day', '23:15', 0)")
    save_application(svs, GUILD, 7, "Research Day", 22, 2, {}, "button", "2026-11-15T12:00:00+00:00")
    set_draft_time(svs, GUILD, 7, "Research Day", "23:45")
    svs.commit()
    interaction = FakeInteraction()
    interaction.followup = FakeFollowup()
    _run(menu.migrate_time_slots(interaction, 1, 0))
    assert "same new time slot" in interaction.followup.sent[0]["content"]
    assert svs.execute("SELECT time FROM appointments WHERE fid = 9").fetchone()[0] == "23:15"


def test_slot_mode_switch_refuses_when_old_duplicates_share_a_time(svs, spy):
    menu = _slot_menu(svs, spy)
    svs.executemany(f"INSERT INTO appointments (guild_id, fid, appointment_type, time, alliance) VALUES ({GUILD}, ?, 'Research Day', '14:30', 0)",
                    [(7,), (8,)])
    svs.commit()
    interaction = _switch(menu)
    assert "same new time slot" in interaction.followup.sent[0]["content"]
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


def test_auto_cycle_help_explains_the_cycle_in_plain_words(svs):
    text = mm.signup_settings_embed(svs, GUILD).description
    assert ("On: the Sunday after the battle (00:00 UTC), the schedule is archived and cleared for the next "
            "SvS. Off: a bot admin taps **Start New Cycle**.") in text
    assert "Clear the choice to remove the panel." in text


def test_no_old_settings_paths_remain():
    import inspect
    import cogs.minister_schedule as schedule
    for module in (mm, schedule):
        source = inspect.getsource(module)
        assert "Other Features" not in source and "-->" not in source
