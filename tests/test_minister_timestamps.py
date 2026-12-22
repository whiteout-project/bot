"""Discord timestamps after the UTC clock on a standing minister day."""
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest

import cogs.minister_menu as mm
import cogs.minister_post as mp
import cogs.minister_timestamps as mt
from cogs.minister_signup import DAYS, prep_date, set_day_number
from cogs.minister_schedule import day_slots
from v2_text import pick, v2_select, v2_text
from tests.test_minister_post import (
    OLD_MESSAGE_ID, FakeChannel, _book, _fake_bot, _ltr, _make_dbs, _set_channel,
)

SATURDAY = date(2026, 11, 21)
DAY = "Research Day"
GUILD = 1
DAY_NUMBER = 2
LABELS = ["Off", "Short Time", "Long Time", "Short Date/Time", "Long Date/Time", "Relative"]
VALUES = ["off", "t", "T", "f", "F", "R"]
DESCRIPTIONS = [
    "UTC time only",
    "Local short time",
    "Local time with seconds",
    "Local short date and time",
    "Local long date and time",
    "Local relative time",
]


def _instant(day, slot: str) -> int:
    hour, minute = (int(part) for part in slot.split(":"))
    return int(datetime(day.year, day.month, day.day, hour, minute, tzinfo=timezone.utc).timestamp())


def _title(cog) -> str:
    return v2_text(cog.day_post(GUILD, DAY)).splitlines()[0]


def _slots(layout) -> str:
    """The post without its title."""
    return v2_text(layout).split("\n", 1)[1]


def _style_row(cog):
    return cog.svs_conn.execute(
        "SELECT guild_id, context, context_id FROM reference WHERE guild_id = ? AND context = ?",
        (GUILD, mt.STYLE_KEY),
    ).fetchone()


def _prep_day():
    return prep_date(SATURDAY, DAY_NUMBER)


def _menu(cog):
    menu = mm.MinisterMenu.__new__(mm.MinisterMenu)
    menu.svs_conn, menu.users_conn, menu.alliance_conn = cog.svs_conn, cog.users_conn, cog.alliance_conn
    menu.bot = SimpleNamespace(get_cog=lambda name: cog if name == "MinisterPost" else None)
    return menu


def _as_admin(monkeypatch, is_global: bool):
    monkeypatch.setattr(
        mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, is_global))
    )


def _pick(menu, cog, value: str):
    """Picks a style. Also returns the refreshes that followed."""
    seen, original = [], cog.refresh_days
    settings = mm.ListSettings(menu, GUILD)

    async def refresh_days(guild_id, days):
        seen.append({"guild_id": guild_id, "days": list(days)})
        return await original(guild_id, days)
    cog.refresh_days = refresh_days
    return pick(settings, "Pick a style", value), seen


def _picked_style(layout) -> str:
    return next(option.label for option in v2_select(layout, "Pick a style").options if option.default)


def _quiet(kwargs):
    mentions = kwargs["allowed_mentions"]
    assert kwargs["content"] is None
    assert mentions.everyone is False
    assert mentions.users is False
    assert mentions.roles is False
    assert mentions.replied_user is False


@pytest.fixture
def posted(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _make_dbs(tmp_path)
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: SATURDAY)
    monkeypatch.setattr(mp, "utc_now", lambda: datetime(2026, 11, 15, 12, tzinfo=timezone.utc))
    channel = FakeChannel(existing_ids={OLD_MESSAGE_ID})
    cog = mp.MinisterPost(_fake_bot(SimpleNamespace(get_channel=lambda channel_id: channel)))
    set_day_number(cog.svs_conn, GUILD, DAY, DAY_NUMBER)
    yield cog, channel
    cog.close_connections()


def test_off_on_a_dated_day_posts_the_clock_alone(posted):
    cog, _channel = posted
    day = _prep_day()
    title = _title(cog)
    assert f"{day:%a} {day.day} {day:%b}" in title and "<t:" not in title
    before = _slots(cog.day_post(GUILD, DAY))
    assert "`00:00` open" in before and "<t:" not in before

    mt.save_style(cog.svs_conn, GUILD, "t")
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")
    mt.save_style(cog.svs_conn, GUILD, mt.OFF_VALUE)
    assert _style_row(cog) is None
    assert _title(cog) == title and _slots(cog.day_post(GUILD, DAY)) == before


def test_short_time_keeps_the_clock_and_the_rewrite_does_not_ping(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    _book(cog, 1, DAY, "06:15", 5)
    day, title = _prep_day(), _title(cog)
    click, seen = _pick(_menu(cog), cog, "t")

    assert not click.told and _picked_style(click.view) == "Short Time"
    assert seen == [{"guild_id": GUILD, "days": list(DAYS)}]
    assert len(channel.edited) == 1
    message_id, kwargs = channel.edited[0]
    assert message_id == OLD_MESSAGE_ID
    _quiet(kwargs)
    text = _slots(kwargs["view"])
    assert _title(cog) == title and "<t:" not in title
    assert f"`00:00` <t:{_instant(day, '00:00')}:t> open" in text
    assert f"`06:15` <t:{_instant(day, '06:15')}:t> [TestAlli] {_ltr('Alice')}" in text
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")


def test_relative_uses_the_same_instant(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    _pick(_menu(cog), cog, "R")

    unix = _instant(_prep_day(), "00:00")
    text = _slots(channel.edited[0][1]["view"])
    assert f"`00:00` <t:{unix}:R> open" in text and f"<t:{unix}:t>" not in text
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "R")


def test_style_without_a_battle_saturday_stays_the_clock(posted, monkeypatch):
    cog, _channel = posted
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    title = _title(cog)
    mt.save_style(cog.svs_conn, GUILD, "t")
    text = _slots(cog.day_post(GUILD, DAY))
    assert _title(cog) == title
    assert "`00:00` open" in text and "<t:" not in text


def test_selecting_the_saved_style_does_not_rewrite(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    mt.save_style(cog.svs_conn, GUILD, "t")
    click, seen = _pick(_menu(cog), cog, "t")

    assert click.calls == ["defer"]
    assert seen == [] and channel.edited == [] and channel.sent == []
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")


def test_dropdown_is_the_six_styles(posted):
    cog, _channel = posted
    options = v2_select(mm.ListSettings(_menu(cog), GUILD), "Pick a style").options
    assert [option.value for option in options if option.default] == [mt.OFF_VALUE]
    assert [option.label for option in options] == LABELS
    assert [option.description for option in options] == DESCRIPTIONS
    assert [option.value for option in options] == VALUES


def test_a_full_day_drops_the_local_times_before_the_message_is_too_long(posted):
    cog, _channel = posted
    mt.save_style(cog.svs_conn, GUILD, "t")
    assert "<t:" in _slots(cog.day_post(GUILD, DAY))
    slots = day_slots(cog.svs_conn, GUILD)
    for index, slot in enumerate(slots, start=100):
        cog.users_conn.execute("INSERT INTO users VALUES (?, '________________', '6')", (index,))
        _book(cog, index, DAY, slot, 6)
    post = cog.day_post(GUILD, DAY)
    text = _slots(post)
    assert "<t:" not in text and all(f"`{slot}` [A Very Long" in text for slot in slots)
    assert post.content_length() <= 4000


@pytest.mark.parametrize("letter", ["d", "D", "x"])
def test_a_stored_date_only_or_unknown_letter_is_off(posted, letter):
    cog, _channel = posted
    cog.svs_conn.execute(
        "INSERT INTO reference (guild_id, context, context_id) VALUES (?, ?, ?)",
        (GUILD, mt.STYLE_KEY, letter),
    )
    cog.svs_conn.commit()
    text = _slots(cog.day_post(GUILD, DAY))
    assert mt.read_style(cog.svs_conn, GUILD) is None
    assert "`00:00` open" in text and "<t:" not in text
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, letter)


def test_the_timestamp_follows_the_day_leaders_choose(posted):
    cog, _channel = posted
    mt.save_style(cog.svs_conn, GUILD, "t")
    set_day_number(cog.svs_conn, GUILD, DAY, 4)
    unix = _instant(prep_date(SATURDAY, 4), "00:00")
    assert f"`00:00` <t:{unix}:t> open" in _slots(cog.day_post(GUILD, DAY))
    set_day_number(cog.svs_conn, GUILD, DAY, None)
    assert "<t:" not in _slots(cog.day_post(GUILD, DAY))
