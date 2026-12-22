"""Reminder leads, opt-out, and a closed DM.

The slot instant is the UTC date of the prep day leaders chose for that
minister day. A marker from before today's UTC midnight is dropped and not
written back.
"""
import asyncio
import sqlite3
from calendar import timegm
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.alliance_members as am
import cogs.minister_post as mp
import cogs.minister_reminders as mr
from cogs.permission_handler import PermissionManager
from cogs.minister_signup import (
    BATTLE_DAY_NUMBER,
    ensure_signup_schema,
    get_setting,
    scope_minister_tables,
    set_setting,
)
from v2_text import Click, pick, press, v2_button, v2_select, v2_text

DAY = "Construction Day"
UNIX = timegm((2026, 12, 5, 0, 0, 0))
YESTERDAY = timegm((2026, 12, 4, 0, 0, 0))
NOON = timegm((2026, 12, 5, 12, 0, 0))
NEXT_UNIX = timegm((2026, 12, 6, 0, 0, 0))
SLOT = "00:30"
LOG_ID = 8
LEAD = 15
GUILD = 1
OTHER_GUILD = 2


def _forbidden():
    return discord.Forbidden(
        SimpleNamespace(status=403, reason="Forbidden"),
        "Cannot send messages to this user",
    )


def _http_error(error, status):
    return error(SimpleNamespace(status=status, reason="x"), "x")


class _User:
    def __init__(self, fail=False):
        self.fail = fail
        self.sent = []

    async def send(self, content=None, **kwargs):
        if self.fail is True:
            raise _forbidden()
        if self.fail:
            raise self.fail
        self.sent.append({"content": content, "view": kwargs.get("view")})


class _LogCog:
    def __init__(self):
        self.sent = []
        self.guilds = []

    async def send_log(self, guild_id, title, text, *_, **__):
        self.sent.append(text)
        self.guilds.append(guild_id)


class _Bot:
    def __init__(self, user=None, *, log=True):
        self.user = user if user is not None else _User()
        self.no_dm = True
        self.fetches = []
        self.log = _LogCog()
        self._log = log

    async def fetch_user(self, user_id):
        self.fetches.append(int(user_id))
        return self.user

    def get_guild(self, guild_id):
        return None

    def get_cog(self, name):
        return self.log if name == "MinisterPost" and self._log else None

    async def wait_until_ready(self):
        return None


def _prep_day(svs, day_unix, number=1, guild_id=GUILD):
    """Pick prep day ``number`` for DAY in a cycle whose date for it is ``day_unix``."""
    day = datetime.fromtimestamp(day_unix, timezone.utc).date()
    saturday = day + timedelta(days=BATTLE_DAY_NUMBER - number)
    set_setting(svs, guild_id, "cycle_saturday", saturday.isoformat())
    set_setting(svs, guild_id, f"{DAY} number", str(number))


def _schema(svs, *, date=UNIX, log=True):
    assert scope_minister_tables(svs) is True
    ensure_signup_schema(svs)
    if log:
        svs.execute(
            "INSERT INTO reference (guild_id, context, context_id) VALUES (?, 'minister log channel', ?)",
            (GUILD, LOG_ID),
        )
    if date is not None:
        _prep_day(svs, date)
    mr.ensure_schema(svs)
    mr.add_lead(svs, GUILD, LEAD)


def _users():
    users = sqlite3.connect(":memory:")
    users.execute(
        """CREATE TABLE users (
            fid INTEGER PRIMARY KEY,
            nickname TEXT,
            discord_id INTEGER,
            alliance INTEGER,
            furnace_lv INTEGER,
            kid INTEGER,
            power INTEGER,
            power_updated_at TEXT,
            combat_power INTEGER,
            combat_power_updated_at TEXT
        )"""
    )
    return users


def _person(users, fid, nickname, discord_id, alliance=5):
    users.execute(
        """INSERT INTO users
           (fid, nickname, discord_id, alliance, furnace_lv, kid)
           VALUES (?, ?, ?, ?, 30, 9)""",
        (fid, nickname, discord_id, alliance),
    )
    users.commit()


def _player(svs, fid, discord_id, nickname=None):
    svs.execute(
        "INSERT INTO minister_players (fid, nickname, discord_id) VALUES (?, ?, ?)",
        (fid, nickname, discord_id),
    )
    svs.commit()


def _book(svs, fid, time_slot, alliance=0, day=DAY, guild_id=GUILD):
    svs.execute(
        """INSERT INTO appointments
           (guild_id, fid, appointment_type, time, alliance, alliance_tag)
           VALUES (?, ?, ?, ?, ?, NULL)""",
        (guild_id, fid, day, time_slot, alliance),
    )
    svs.commit()


def _world(
    *,
    discord_id=100,
    user_discord=999,
    nickname="Ann",
    fail=False,
    log=True,
    date=UNIX,
    time_slot=SLOT,
):
    """Link the player through minister_players, not the users discord id."""
    svs = sqlite3.connect(":memory:")
    _schema(svs, date=date, log=log)
    users = _users()
    _person(users, 1, nickname, user_discord)
    if discord_id is not None:
        _player(svs, 1, discord_id, nickname)
    _book(svs, 1, time_slot)
    bot = _Bot(_User(fail=fail), log=log)
    return svs, users, bot


def _instant(day_unix=UNIX, time_slot=SLOT):
    hour, minute = time_slot.split(":")
    return day_unix + int(hour) * 3600 + int(minute) * 60


def _sentence(instant, time_slot=SLOT, day=DAY):
    return f"Your **{day}** slot starts <t:{instant}:R>, at `{time_slot}` UTC (<t:{instant}:t> your time)."


def _dms(bot):
    return [v2_text(item["view"]).split("\n")[1] for item in bot.user.sent]


def _logged(bot):
    return bot.log.sent


ANN_CLOSED = "**Ann** (1) has private messages closed, so the reminder for **Construction Day** at `00:30` UTC wasn't delivered."


def _sent_rows(svs):
    return svs.execute(
        """SELECT appointment_type, fid, slot_unix, lead_minutes, outcome
           FROM minister_reminder_sent
           ORDER BY fid, slot_unix, lead_minutes"""
    ).fetchall()


def _mark(svs, slot_unix, outcome=mr.SENT, fid=1, lead=None):
    svs.execute(
        """INSERT INTO minister_reminder_sent
           (guild_id, appointment_type, fid, slot_unix, lead_minutes, outcome)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (GUILD, DAY, fid, slot_unix, LEAD if lead is None else lead, outcome),
    )
    svs.commit()


class _Cog:
    def __init__(self, svs):
        self.svs_conn = svs


@pytest.fixture(autouse=True)
def admin(monkeypatch):
    """Whether the user is a Global Admin."""
    rights = {"global": True}
    monkeypatch.setattr(PermissionManager, "is_admin", staticmethod(lambda user_id: (True, rights["global"])))
    return rights


def test_a_due_lead_sends_the_relative_timestamp_once_and_ignores_no_dm():
    svs, users, bot = _world()
    _book_time = "14:00"
    svs.execute("UPDATE appointments SET time=? WHERE fid=1", (_book_time,))
    svs.commit()
    instant = _instant(time_slot=_book_time)
    now = instant - LEAD * 60
    asyncio.run(mr.run_once(bot, now=now, svs=svs, users=users))

    sentence = _sentence(instant, _book_time)
    assert bot.no_dm is True
    assert _dms(bot) == [sentence]
    assert bot.fetches == [100]
    view = bot.user.sent[0]["view"]
    assert view.timeout is None
    stop = v2_button(view, "Stop reminders")
    assert stop.custom_id == mr.STOP_ID and stop.style == discord.ButtonStyle.secondary
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SENT)]
    assert bot.log.sent == []

    asyncio.run(mr.run_once(bot, now=now, svs=svs, users=users))
    assert _dms(bot) == [sentence]
    assert bot.fetches == [100]


def test_users_discord_id_is_used_when_the_player_row_has_none():
    svs, users, bot = _world(discord_id=None, user_discord=100)
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert bot.fetches == [100]
    assert _dms(bot) == [_sentence(instant)]


def test_a_late_lead_still_sends_when_the_slot_has_not_started():
    svs, users, bot = _world(time_slot="14:00")
    instant = _instant(time_slot="14:00")
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=instant - 30, svs=svs, users=users))
    assert _dms(bot) == [_sentence(instant, "14:00")]
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SENT)]


def test_a_started_slot_is_a_skip():
    svs, users, bot = _world()
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant, svs=svs, users=users))
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SKIP)]


def test_the_reminder_date_matches_the_day_post_date():
    svs, users, bot = _world()
    saturday = date.fromisoformat(get_setting(svs, GUILD, "cycle_saturday"))
    assert mr.read_day_unix(svs, GUILD, DAY) == timegm(mp.day_date(svs, GUILD, DAY, saturday).timetuple()) == UNIX


def test_no_prep_day_sends_nothing():
    svs, users, bot = _world(date=None)
    asyncio.run(mr.run_once(bot, now=_instant() - 60, svs=svs, users=users))
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []
    assert _sent_rows(svs) == []


def test_no_discord_user_from_link_owner_skips():
    svs, users, bot = _world(discord_id=None, user_discord=None)
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SKIP)]


def test_a_stored_date_before_today_drops_the_marker_and_sends_nothing():
    svs, users, bot = _world(date=YESTERDAY)
    instant = _instant(YESTERDAY)
    _mark(svs, instant)
    asyncio.run(mr.run_once(bot, now=NOON, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=NOON, svs=svs, users=users))
    assert _sent_rows(svs) == []
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []


def test_an_earlier_slot_today_keeps_its_marker_and_does_not_send_again():
    svs, users, bot = _world(date=UNIX)
    instant = _instant()
    assert UNIX <= instant < NOON
    _mark(svs, instant)
    asyncio.run(mr.run_once(bot, now=NOON, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=NOON, svs=svs, users=users))
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SENT)]
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []


def test_a_slot_at_todays_midnight_is_kept():
    svs, users, bot = _world(date=UNIX, time_slot="00:00")
    instant = _instant(time_slot="00:00")
    assert instant == UNIX == mr._utc_midnight(NOON)
    _mark(svs, instant)
    asyncio.run(mr.run_once(bot, now=NOON, svs=svs, users=users))
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SENT)]
    assert bot.user.sent == []
    assert bot.fetches == []


def test_changing_the_prep_day_or_the_slot_drops_the_old_marker():
    svs, users, bot = _world()
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert len(bot.user.sent) == 1

    set_setting(svs, GUILD, f"{DAY} number", "2")
    asyncio.run(mr.run_once(bot, now=instant, svs=svs, users=users))
    assert (DAY, 1, instant, LEAD, mr.SENT) not in _sent_rows(svs)
    assert len(bot.user.sent) == 1

    new_instant = _instant(NEXT_UNIX)
    asyncio.run(mr.run_once(bot, now=new_instant - 60, svs=svs, users=users))
    assert (DAY, 1, new_instant, LEAD, mr.SENT) in _sent_rows(svs)
    assert len(bot.user.sent) == 2
    asyncio.run(mr.run_once(bot, now=new_instant - 30, svs=svs, users=users))
    assert len(bot.user.sent) == 2

    svs.execute("UPDATE appointments SET time=? WHERE fid=1", ("02:00",))
    svs.commit()
    moved = _instant(NEXT_UNIX, "02:00")
    asyncio.run(mr.run_once(bot, now=moved - 60, svs=svs, users=users))
    rows = _sent_rows(svs)
    assert (DAY, 1, new_instant, LEAD, mr.SENT) not in rows
    assert (DAY, 1, moved, LEAD, mr.SENT) in rows
    assert len(bot.user.sent) == 3
    asyncio.run(mr.run_once(bot, now=moved - 60, svs=svs, users=users))
    assert len(bot.user.sent) == 3


def test_a_closed_dm_is_logged_once_for_the_user_day_and_slot():
    svs, users, bot = _world(fail=True)
    assert mr.add_lead(svs, GUILD, 60) is None
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=instant - 30, svs=svs, users=users))
    assert bot.user.sent == []
    assert _logged(bot) == [ANN_CLOSED]
    assert _sent_rows(svs) == [
        (DAY, 1, instant, LEAD, mr.CLOSED),
        (DAY, 1, instant, 60, mr.CLOSED),
    ]


def test_two_players_of_one_user_on_the_same_slot_log_once():
    svs, users, bot = _world(fail=True)
    _person(users, 2, "Bea", 100)
    _book(svs, 2, SLOT)
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert _logged(bot) == [ANN_CLOSED]
    assert _sent_rows(svs) == [
        (DAY, 1, instant, LEAD, mr.CLOSED),
        (DAY, 2, instant, LEAD, mr.CLOSED),
    ]


def test_a_missing_log_channel_still_keeps_the_failure_row():
    svs, users, bot = _world(fail=True, log=False)
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=instant - 30, svs=svs, users=users))
    assert bot.log.sent == []
    assert bot.user.sent == []
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.CLOSED)]


def test_opt_out_skips_every_player_with_no_log_line(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    svs = sqlite3.connect("db/svs.sqlite")
    _schema(svs)
    users = sqlite3.connect("db/users.sqlite")
    users.execute(
        """CREATE TABLE users (
            fid INTEGER PRIMARY KEY,
            nickname TEXT,
            discord_id INTEGER,
            alliance INTEGER,
            furnace_lv INTEGER,
            kid INTEGER,
            power INTEGER,
            power_updated_at TEXT,
            combat_power INTEGER,
            combat_power_updated_at TEXT
        )"""
    )
    _person(users, 1, "Ann", 100)
    _person(users, 2, "Bea", 100)
    _person(users, 3, "Cal", 200)
    _book(svs, 1, "14:00")
    _book(svs, 2, "14:30")
    mr.set_stopped(svs, 100, True)

    bot = _Bot()
    ann_at = _instant(time_slot="14:00")
    bea_at = _instant(time_slot="14:30")
    asyncio.run(mr.run_once(bot, now=ann_at - 60, svs=svs, users=users))
    asyncio.run(mr.run_once(bot, now=bea_at - 60, svs=svs, users=users))
    assert bot.user.sent == []
    assert bot.fetches == []
    assert bot.log.sent == []
    assert {row[1] for row in _sent_rows(svs)} == {1, 2}
    assert {row[4] for row in _sent_rows(svs)} == {mr.SKIP}
    svs.close()
    users.close()

    monkeypatch.setattr(am, "alliance_options", lambda user_id, guild_id: [])
    monkeypatch.setattr(am, "load_members", lambda alliance_id: [
        dict.fromkeys(am.MEMBER_COLUMNS) | {"fid": fid, "nickname": name, "furnace_lv": 30, "kid": 9}
        for fid, name in ((1, "Ann"), (2, "Bea"), (3, "Cal"))])
    ann, bea, cal = v2_text(am.ManageMembersView(None, 7, GUILD, 5, "North")).split(". ")[1:4]
    assert mr.MEMBER_OFF in ann
    assert mr.MEMBER_OFF in bea
    assert mr.MEMBER_OFF not in cal

    alliance = sqlite3.connect("db/alliance.sqlite")
    alliance.execute("CREATE TABLE alliance_list (alliance_id INTEGER PRIMARY KEY, name TEXT)")
    alliance.commit()
    alliance.close()
    cog = mp.MinisterPost(SimpleNamespace())
    try:
        lines = v2_text(cog.day_post(GUILD, DAY, mp.DayState("off", None, False))).splitlines()
    finally:
        cog.close_connections()
    ann_line = next(line for line in lines if "14:00" in line)
    bea_line = next(line for line in lines if "14:30" in line)
    assert ann_line.endswith(f" {mr.LINE_OFF}")
    assert bea_line.endswith(f" {mr.LINE_OFF}")
    assert "`14:00`" in ann_line and ann_line.index("`14:00`") < ann_line.index(mr.LINE_OFF)
    open_lines = [line for line in lines if line.endswith(" open")]
    assert open_lines
    assert all(mr.LINE_OFF not in line for line in open_lines)


def _leads_db(*leads):
    svs = sqlite3.connect(":memory:")
    mr.ensure_schema(svs)
    for minutes in leads:
        mr.add_lead(svs, GUILD, minutes)
    return svs


def test_reminders_start_off():
    svs = sqlite3.connect(":memory:")
    mr.ensure_schema(svs)
    mr.ensure_schema(svs)
    assert mr.list_leads(svs, GUILD) == []
    page = mr.LeadsPage(_Cog(svs), GUILD)
    assert "**Off.**" in v2_text(page) and v2_select(page, "No reminder times").disabled


def test_bad_lead_edits_leave_the_list(admin):
    svs = _leads_db(LEAD)
    assert mr.add_lead(svs, GUILD, 0) == mr.range_message()
    assert mr.add_lead(svs, GUILD, mr.MAX_LEAD + 1) == mr.range_message()
    assert mr.add_lead(svs, GUILD, LEAD) == mr.DUPLICATE
    assert mr.remove_lead(svs, GUILD, 60) == mr.MISSING
    assert mr.list_leads(svs, GUILD) == [LEAD]

    page = mr.LeadsPage(_Cog(svs), GUILD)
    for text, problem in (("0", mr.range_message()), ("10081", mr.range_message()), ("nope", mr.range_message()),
                          ("15", mr.DUPLICATE)):
        refused = press(page, "Add Time").submit(text)
        assert refused.view is None and problem in refused.told[0]
    opened = press(page, "Add Time")
    admin["global"] = False
    assert mr.SET_DENIED in opened.submit("30").told[0]
    assert mr.list_leads(svs, GUILD) == [LEAD]


def test_reminder_times_are_added_and_removed_on_one_page():
    svs = _leads_db(LEAD)
    page = mr.LeadsPage(_Cog(svs), GUILD)
    assert v2_button(page, "Remove").disabled
    added = press(page, "Add Time").submit("60")
    assert "**On:** 15, 60 minutes before the slot" in added.text
    removed = added.pick("Pick a time to remove", str(LEAD)).press("Remove")
    assert "Removed 15 minutes" in removed.text and mr.list_leads(svs, GUILD) == [60]


@pytest.mark.parametrize("sent_as_embed", [False, True])
def test_stop_and_resume_update_the_reminder_in_place(tmp_path, monkeypatch, sent_as_embed):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    svs = sqlite3.connect("db/svs.sqlite")
    mr.ensure_schema(svs)
    text = mr.dm_text(DAY, SLOT, UNIX, "North")
    if sent_as_embed:
        monkeypatch.setattr(mr.discord.ui.LayoutView, "from_message", None)
        message = SimpleNamespace(embeds=[discord.Embed(description=text)])
    else:
        message = SimpleNamespace(embeds=[])
        monkeypatch.setattr(mr.discord.ui.LayoutView, "from_message", lambda message: mr.ReminderDm(False, text))

    def click(stopped):
        clicked = Click(user_id=100)
        clicked.message = message
        asyncio.run(v2_button(mr.ReminderDm(stopped), mr.RESUME_LABEL if stopped else mr.STOP_LABEL).callback(clicked))
        assert text in clicked.text
        return clicked
    stopped = click(False)
    assert v2_button(stopped.view, mr.RESUME_LABEL).custom_id == mr.RESUME_ID and mr.STOPPED_FOOTER in stopped.text
    assert svs.execute("SELECT discord_id FROM minister_reminder_opt_out").fetchall() == [(100,)]

    resumed = click(True)
    assert resumed.labels == [mr.STOP_LABEL] and mr.ACTIVE_FOOTER in resumed.text
    assert svs.execute("SELECT discord_id FROM minister_reminder_opt_out").fetchall() == []
    svs.close()


def test_an_unknown_discord_user_is_a_skip():
    svs, users, bot = _world(fail=_http_error(discord.NotFound, 404))
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SKIP)]
    assert bot.log.sent == []


def test_a_discord_outage_retries_next_minute_and_does_not_stop_the_run():
    svs, users, bot = _world(fail=_http_error(discord.HTTPException, 503))
    _person(users, 2, "Bea", 200)
    _book(svs, 2, SLOT)

    class Split(_Bot):
        async def fetch_user(self, user_id):
            self.fetches.append(int(user_id))
            return self.user if int(user_id) == 100 else self.healthy

    bot = Split(bot.user)
    bot.healthy = _User()
    instant = _instant()
    asyncio.run(mr.run_once(bot, now=instant - 60, svs=svs, users=users))
    assert _sent_rows(svs) == [(DAY, 2, instant, LEAD, mr.SENT)]
    assert len(bot.healthy.sent) == 1

    bot.user.fail = False
    asyncio.run(mr.run_once(bot, now=instant - 30, svs=svs, users=users))
    assert _sent_rows(svs) == [(DAY, 1, instant, LEAD, mr.SENT), (DAY, 2, instant, LEAD, mr.SENT)]


def test_someone_who_is_not_a_global_admin_cannot_change_slot_reminders(admin):
    svs = _leads_db(LEAD)
    admin["global"] = False
    opened = Click()
    asyncio.run(mr.open_leads(_Cog(svs), opened))
    clicked = pick(mr.LeadsPage(_Cog(svs), GUILD), "Pick a time to remove", str(LEAD))
    for click in (opened, clicked):
        assert click.view is None and mr.SET_DENIED in click.told[0]
    assert mr.list_leads(svs, GUILD) == [LEAD]


def test_startup_registers_the_stop_and_resume_views(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    added = []

    class Bot(_Bot):
        def add_view(self, view, message_id=None):
            added.append(view)

    bot = Bot()

    async def exercise():
        mr.stop()
        mr.start(bot)
        try:
            await asyncio.sleep(0)
        finally:
            mr.stop()
            task = mr.reminder_loop._task
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    asyncio.run(exercise())
    assert {view.timeout for view in added} == {None}
    assert [child.custom_id for view in added for child in view.walk_children() if getattr(child, "custom_id", None)
            and isinstance(child, discord.ui.Button)] == [
        mr.STOP_ID,
        mr.RESUME_ID,
    ]


def test_removing_the_last_lead_queues_nothing():
    svs, users, bot = _world()
    assert mr.remove_lead(svs, GUILD, LEAD) is None
    assert mr.list_leads(svs, GUILD) == []
    asyncio.run(mr.run_once(bot, now=_instant() - 60, svs=svs, users=users))
    assert bot.user.sent == []
    assert _sent_rows(svs) == []


def test_each_server_keeps_its_own_times_and_its_own_reminders():
    svs, users, bot = _world()
    _prep_day(svs, NEXT_UNIX, number=2, guild_id=OTHER_GUILD)
    _book(svs, 1, "02:00", guild_id=OTHER_GUILD)
    assert mr.list_leads(svs, OTHER_GUILD) == []
    assert mr.add_lead(svs, OTHER_GUILD, 60) is None
    assert mr.list_leads(svs, GUILD) == [LEAD]
    assert mr.list_leads(svs, OTHER_GUILD) == [60]

    here = _instant()
    there = _instant(NEXT_UNIX, "02:00")
    asyncio.run(mr.run_once(bot, now=here - LEAD * 60, svs=svs, users=users))
    assert _dms(bot) == [_sentence(here)]

    # The other server's slot time on this server's prep day sends nothing.
    asyncio.run(mr.run_once(bot, now=_instant(time_slot="02:00") - 60 * 60, svs=svs, users=users))
    assert _dms(bot) == [_sentence(here)]

    asyncio.run(mr.run_once(bot, now=there - 60 * 60, svs=svs, users=users))
    assert _dms(bot) == [_sentence(here), _sentence(there, "02:00")]
    # Yesterday's marker is dropped once the other server's day comes round.
    assert [row[:4] for row in _sent_rows(svs)] == [(DAY, 1, there, 60)]


def test_a_reminder_names_the_server_it_came_from():
    assert mr.dm_text(DAY, SLOT, UNIX, "North") == (
        f"Your **{DAY}** slot in **North** starts <t:{UNIX}:R>, at `{SLOT}` UTC (<t:{UNIX}:t> your time)."
    )


def test_the_closed_dm_line_goes_to_that_servers_log():
    svs, users, bot = _world(fail=True)
    asyncio.run(mr.run_once(bot, now=_instant() - 60, svs=svs, users=users))
    assert bot.log.guilds == [GUILD]


def test_existing_reminder_times_move_onto_the_pinned_server():
    svs = sqlite3.connect(":memory:")
    svs.executescript(
        """CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER,
               PRIMARY KEY (fid, appointment_type));
           CREATE TABLE reference (context TEXT PRIMARY KEY, context_id INTEGER);
           INSERT INTO reference VALUES ('minister guild id', 1);
           CREATE TABLE minister_reminder_leads (minutes INTEGER PRIMARY KEY);
           INSERT INTO minister_reminder_leads VALUES (15);
           CREATE TABLE minister_reminder_sent (appointment_type TEXT NOT NULL, fid INTEGER NOT NULL,
               slot_unix INTEGER NOT NULL, lead_minutes INTEGER NOT NULL, outcome TEXT NOT NULL,
               PRIMARY KEY (appointment_type, fid, slot_unix, lead_minutes));
           INSERT INTO minister_reminder_sent VALUES ('Construction Day', 1, 100, 15, 'sent');"""
    )
    assert scope_minister_tables(svs) is True
    mr.ensure_schema(svs)
    assert mr.list_leads(svs, GUILD) == [LEAD]
    assert svs.execute("SELECT guild_id, fid FROM minister_reminder_sent").fetchall() == [(GUILD, 1)]
