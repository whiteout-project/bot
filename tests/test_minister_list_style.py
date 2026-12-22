"""List switches for the alliance and for code on the day post and /minister_list.

Missing minister_settings keys are the defaults and are not inserted on a read.
A flip saves that key and refreshes the three day posts. Appointments stay.
"""
import asyncio
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

import cogs.minister_menu as mm
import cogs.minister_post as mp
import cogs.minister_schedule as ms
import cogs.minister_signup as signup
from v2_text import pick, press, v2_text
from tests.test_minister_post import _book, _fake_bot, _ltr, _make_dbs

DAY = "Research Day"
GUILD = 1
STYLE_KEYS = (signup.LIST_SHOW_ALLIANCE, signup.LIST_CODE_ALLIANCE, signup.LIST_CODE_NAME)


class RefreshSpy:
    def __init__(self):
        self.calls = []

    async def refresh_days(self, guild_id, days):
        self.calls.append((guild_id, tuple(days)))
        return True


def _run(coro):
    return asyncio.run(coro)


def _slot(text, slot):
    return next(line for line in text.splitlines() if line.startswith(f"`{slot}`"))


def _appointments(conn):
    return conn.execute(
        "SELECT fid, appointment_type, time, alliance, alliance_tag FROM appointments "
        "ORDER BY appointment_type, time, fid"
    ).fetchall()


def _style_rows(conn):
    marks = ",".join("?" * len(STYLE_KEYS))
    return conn.execute(
        f"SELECT key, value FROM minister_settings WHERE guild_id = ? AND key IN ({marks}) ORDER BY key",
        (GUILD, *STYLE_KEYS),
    ).fetchall()


def _menu(cog, spy):
    menu = mm.MinisterMenu.__new__(mm.MinisterMenu)
    menu.svs_conn, menu.users_conn, menu.alliance_conn = cog.svs_conn, cog.users_conn, cog.alliance_conn
    menu.bot = SimpleNamespace(get_cog=lambda name: spy if name == "MinisterPost" else None)
    return menu


def _list_line(cog, slot):
    schedule = ms.MinisterSchedule.__new__(ms.MinisterSchedule)
    schedule.svs_conn = cog.svs_conn
    schedule.users_conn = cog.users_conn
    schedule.alliance_conn = cog.alliance_conn
    lines, _ = schedule.generate_time_list(GUILD, schedule.booked_times(GUILD, DAY))
    return _slot("\n".join(lines), slot)


def _rename(cog, fid, nickname):
    cog.users_conn.execute("UPDATE users SET nickname = ? WHERE fid = ?", (nickname, fid))
    cog.users_conn.commit()


@pytest.fixture
def cog(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: date(2026, 11, 21))
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 15, 12, tzinfo=timezone.utc))
    built = mp.MinisterPost(_fake_bot(None))
    yield built
    built.close_connections()


@pytest.fixture(autouse=True)
def global_admin(monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, True)))


def test_defaults_show_the_alliance_in_brackets_and_a_plain_name(cog):
    _book(cog, 1, DAY, "06:15", 5)
    before = _appointments(cog.svs_conn)

    text = v2_text(cog.day_post(GUILD, DAY))

    assert _slot(text, "06:15") == f"`06:15` [TestAlli] {_ltr('Alice')}"
    assert _list_line(cog, "06:15") == f"`06:15` - [TestAlli] {_ltr('Alice')} - 1"
    assert _style_rows(cog.svs_conn) == []
    assert _appointments(cog.svs_conn) == before


def test_global_admin_hides_the_alliance_codes_the_name_and_refreshes(cog):
    _book(cog, 1, DAY, "06:15", 5)
    before = _appointments(cog.svs_conn)
    spy = RefreshSpy()
    menu = _menu(cog, spy)
    settings = mm.MinisterSettings(menu, GUILD, True, "")
    screen = press(settings, "List Display")
    assert screen.labels == ["On", "Off", "Off", "Back"]

    for label in ("Alliance", "Alliance in a Grey Box", "Name in a Grey Box"):
        screen = screen.press(label)

    assert screen.labels[:3] == ["Off", "On", "On"]
    assert _style_rows(cog.svs_conn) == [
        (signup.LIST_CODE_ALLIANCE, "1"),
        (signup.LIST_CODE_NAME, "1"),
        (signup.LIST_SHOW_ALLIANCE, "0"),
    ]
    assert spy.calls == [(GUILD, signup.DAYS), (GUILD, signup.DAYS), (GUILD, signup.DAYS)]
    assert _appointments(cog.svs_conn) == before

    text = v2_text(cog.day_post(GUILD, DAY))
    assert _slot(text, "06:15") == f"`06:15` {_ltr('`Alice`')}"
    assert _list_line(cog, "06:15") == f"`06:15` - {_ltr('`Alice`')} - 1"
    assert _appointments(cog.svs_conn) == before


def test_backtick_name_in_code_stays_on_one_line(cog):
    _book(cog, 1, DAY, "06:15", 5)
    _book(cog, 2, DAY, "06:45", 5)
    _rename(cog, 1, "Ann`e")
    before = _appointments(cog.svs_conn)
    signup.set_setting(cog.svs_conn, GUILD, signup.LIST_CODE_NAME, "1")

    lines = v2_text(cog.day_post(GUILD, DAY)).splitlines()

    assert [line for line in lines if "Ann`e" in line] == [
        f"`06:15` [TestAlli] {_ltr('``Ann`e``')}"
    ]
    assert f"`06:45` [TestAlli] {_ltr('`Bob`')}" in lines
    assert _list_line(cog, "06:15") == f"`06:15` - [TestAlli] {_ltr('``Ann`e``')} - 1"
    assert _appointments(cog.svs_conn) == before
    coded = signup.ListStyle(False, False, True)
    assert signup.day_list_text(None, "`Ann", coded) == f"{_ltr('`` `Ann ``')}"
    assert signup.day_list_text(None, "Ann`", coded) == f"{_ltr('`` Ann` ``')}"


def test_line_break_becomes_a_space(cog):
    _book(cog, 1, DAY, "06:15", 5)
    _book(cog, 2, DAY, "06:45", 5)
    _rename(cog, 1, "Ann\ne")
    before = _appointments(cog.svs_conn)

    plain = v2_text(cog.day_post(GUILD, DAY))
    assert _slot(plain, "06:15") == f"`06:15` [TestAlli] {_ltr('Ann e')}"
    assert _style_rows(cog.svs_conn) == []

    signup.set_setting(cog.svs_conn, GUILD, signup.LIST_CODE_NAME, "1")
    coded = v2_text(cog.day_post(GUILD, DAY))
    assert _slot(coded, "06:15") == f"`06:15` [TestAlli] {_ltr('`Ann e`')}"
    assert _slot(coded, "06:45") == f"`06:45` [TestAlli] {_ltr('`Bob`')}"
    assert _appointments(cog.svs_conn) == before


def test_alliance_in_code_wraps_the_label(cog):
    _book(cog, 1, DAY, "06:15", 5)
    before = _appointments(cog.svs_conn)
    signup.set_setting(cog.svs_conn, GUILD, signup.LIST_CODE_ALLIANCE, "1")

    text = v2_text(cog.day_post(GUILD, DAY))

    assert _slot(text, "06:15") == f"`06:15` [`TestAlli`] {_ltr('Alice')}"
    assert _list_line(cog, "06:15") == f"`06:15` - [`TestAlli`] {_ltr('Alice')} - 1"
    assert _style_rows(cog.svs_conn) == [(signup.LIST_CODE_ALLIANCE, "1")]
    assert _appointments(cog.svs_conn) == before


def test_user_who_is_not_a_global_admin_cannot_open_or_use_list(cog, monkeypatch):
    monkeypatch.setattr(mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, False)))
    _book(cog, 1, DAY, "06:15", 5)
    before = _appointments(cog.svs_conn)
    menu = _menu(cog, RefreshSpy())
    settings = v2_text(mm.MinisterSettings(menu, GUILD, False, ""))
    assert "Update Names" in settings and "List Display" not in settings

    for clicked in (press(mm.ListSettings(menu, GUILD), "Alliance"),
                    pick(mm.ListSettings(menu, GUILD), "Pick a style", "t")):
        assert clicked.view is None and "Global Admins" in clicked.told[0]
    assert _style_rows(cog.svs_conn) == []
    assert _appointments(cog.svs_conn) == before
    assert menu.bot.get_cog("MinisterPost").calls == []
