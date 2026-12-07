"""Discord timestamps after the UTC clock on a standing minister day."""
import asyncio
import re
from datetime import date, datetime, timezone
from types import SimpleNamespace

import discord
import pytest

import cogs.minister_menu as mm
import cogs.minister_post as mp
import cogs.minister_timestamps as mt
from cogs.minister_signup import DAYS, prep_date, set_day_number, slot_blocks
from cogs.minister_schedule import day_slots
from cogs.pimp_my_bot import theme
from tests.test_minister_post import (
    OLD_MESSAGE_ID, FakeChannel, _book, _fake_bot, _ltr, _make_dbs, _set_channel,
)

SATURDAY = date(2026, 11, 21)
DAY = "Research Day"
GUILD = 1
DAY_NUMBER = 2
TOKEN = re.compile(r"<t:\d+:[A-Za-z]>")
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


def _fields(embed) -> str:
    return "\n".join(field.value for field in embed.fields)


def _style_row(cog):
    return cog.svs_conn.execute(
        "SELECT guild_id, context, context_id FROM reference WHERE guild_id = ? AND context = ?",
        (GUILD, mt.STYLE_KEY),
    ).fetchone()


def _prep_day():
    return prep_date(SATURDAY, DAY_NUMBER)


class _Response:
    def __init__(self):
        self.sent, self.edited = [], []
        self.deferred = False

    def is_done(self):
        return bool(self.sent or self.edited or self.deferred)

    async def send_message(self, *args, **kwargs):
        self.sent.append({**kwargs, "content": args[0] if args else None})

    async def edit_message(self, **kwargs):
        self.edited.append(kwargs)

    async def defer(self, **kwargs):
        self.deferred = True


class _Followup:
    def __init__(self):
        self.sent = []

    async def send(self, *args, **kwargs):
        self.sent.append({**kwargs, "content": args[0] if args else None})


class Click:
    def __init__(self):
        self.response = _Response()
        self.followup = _Followup()
        self.user = SimpleNamespace(id=7)
        self.guild = SimpleNamespace(id=GUILD)
        self.original = []

    async def edit_original_response(self, **kwargs):
        self.original.append(kwargs)


def _run(coro):
    return asyncio.run(coro)


def _menu(cog):
    menu = mm.MinisterMenu.__new__(mm.MinisterMenu)
    menu.svs_conn = cog.svs_conn
    menu.svs_cursor = cog.svs_conn.cursor()
    menu.bot = SimpleNamespace(get_cog=lambda name: cog if name == "MinisterPost" else None)
    return menu


def _as_admin(monkeypatch, is_global: bool):
    monkeypatch.setattr(
        mm.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, is_global))
    )


def _select(view):
    return next(child for child in view.children if isinstance(child, discord.ui.Select))


def _open(menu) -> Click:
    click = Click()
    _run(menu.show_list_settings(click))
    return click


def _watch(cog, click):
    seen = []
    original = cog.refresh_days

    async def refresh_days(guild_id, days):
        seen.append({"answered": click.response.is_done(), "menu": len(click.response.edited),
                     "guild_id": guild_id, "days": list(days)})
        return await original(guild_id, days)

    cog.refresh_days = refresh_days
    return seen


def _pick(menu, cog, value: str):
    opened = _open(menu)
    click = Click()
    seen = _watch(cog, click)
    _select(opened.response.edited[-1]["view"])._values = [value]
    _run(_select(opened.response.edited[-1]["view"]).callback(click))
    return click, seen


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
    embed = cog.build_day_embed(GUILD, DAY)
    assert f"{day:%a} {day.day} {day:%b}" in embed.title
    assert "<t:" not in embed.title
    assert "`00:00` open" in embed.fields[0].value
    assert "<t:" not in _fields(embed)

    mt.save_style(cog.svs_conn, GUILD, "t")
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")
    mt.save_style(cog.svs_conn, GUILD, mt.OFF_VALUE)
    assert _style_row(cog) is None
    again = cog.build_day_embed(GUILD, DAY)
    assert again.title == embed.title
    assert "`00:00` open" in again.fields[0].value
    assert "<t:" not in _fields(again)


def test_short_time_keeps_the_clock_and_the_rewrite_does_not_ping(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    _book(cog, 1, DAY, "06:15", 5)
    day = _prep_day()
    before = cog.build_day_embed(GUILD, DAY)
    click, seen = _pick(_menu(cog), cog, "t")

    assert not click.followup.sent
    assert seen == [{"answered": True, "menu": 1, "guild_id": GUILD, "days": list(DAYS)}]
    assert len(channel.edited) == 1
    message_id, kwargs = channel.edited[0]
    assert message_id == OLD_MESSAGE_ID
    _quiet(kwargs)
    embed = kwargs["embed"]
    assert embed.title == before.title
    assert f"{day:%a} {day.day} {day:%b}" in embed.title
    assert "<t:" not in embed.title
    assert f"`00:00` <t:{_instant(day, '00:00')}:t> open" in embed.fields[0].value
    assert f"`06:15` <t:{_instant(day, '06:15')}:t> [TestAlli] {_ltr('Alice')}" in _fields(embed)
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")
    assert "**Local time**: Short Time" in click.response.edited[0]["embed"].description


def test_relative_uses_the_same_instant(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    day = _prep_day()
    click, seen = _pick(_menu(cog), cog, "R")

    assert not click.followup.sent
    assert seen[0]["answered"] is True and seen[0]["menu"] == 1
    _quiet(channel.edited[0][1])
    embed = channel.edited[0][1]["embed"]
    unix = _instant(day, "00:00")
    assert f"`00:00` <t:{unix}:R> open" in embed.fields[0].value
    assert f"<t:{unix}:t>" not in _fields(embed)
    assert "<t:" not in embed.title
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "R")


def test_style_without_a_battle_saturday_stays_the_clock(posted, monkeypatch):
    cog, _channel = posted
    monkeypatch.setattr(mp, "next_battle_saturday", lambda guild_id, now: None)
    plain = cog.build_day_embed(GUILD, DAY)
    mt.save_style(cog.svs_conn, GUILD, "t")
    embed = cog.build_day_embed(GUILD, DAY)
    assert embed.title == plain.title
    assert "`00:00` open" in embed.fields[0].value
    assert "<t:" not in _fields(embed)
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")


def test_selecting_the_saved_style_does_not_rewrite(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, True)
    _set_channel(cog, DAY, OLD_MESSAGE_ID)
    mt.save_style(cog.svs_conn, GUILD, "t")
    click, seen = _pick(_menu(cog), cog, "t")

    assert not click.followup.sent
    assert seen == []
    assert channel.edited == []
    assert channel.sent == []
    description = click.response.edited[0]["embed"].description
    assert "**Local time**: Short Time" in description
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")


def test_dropdown_is_the_six_styles(posted):
    cog, _channel = posted
    opened = _open(_menu(cog))
    embed = opened.response.edited[0]["embed"]
    view = opened.response.edited[0]["view"]
    assert embed.title == f"{theme.listIcon} List Display"
    assert "**Local time**: Off" in embed.description
    select = _select(view)
    assert [option.value for option in select.options if option.default] == [mt.OFF_VALUE]
    labels = [option.label.removeprefix("Local time: ") for option in select.options]
    assert labels == LABELS
    assert "Short Date" not in labels
    assert "Long Date" not in labels
    assert [option.description for option in select.options] == DESCRIPTIONS
    assert [option.value for option in select.options] == VALUES


def test_a_longer_line_stays_inside_the_field(posted):
    cog, _channel = posted
    block = slot_blocks(day_slots(cog.svs_conn, GUILD))[0]
    assert len(block) == 13
    day = _prep_day()
    for index, slot in enumerate(block, start=1):
        _book(cog, index, DAY, slot, 5, tag="T" * 60)
    mt.save_style(cog.svs_conn, GUILD, "t")
    embed = cog.build_day_embed(GUILD, DAY)
    title = mp.BLOCK_TITLES[0]
    fields = [field for field in embed.fields
              if field.name == title or field.name == f"{title} (continued)"]
    assert [field.name for field in fields][0] == title
    assert f"{title} (continued)" in [field.name for field in fields]
    assert all(len(field.value) <= mp.FIELD_LIMIT for field in fields)
    lines = "\n".join(field.value for field in fields).split("\n")
    assert len(lines) == len(block)
    for slot, line in zip(block, lines):
        token = f"<t:{_instant(day, slot)}:t>"
        assert line.startswith(f"`{slot}` {token}")
        assert line.count("<t:") == 1
    assert "<t:" not in TOKEN.sub("", "\n".join(lines))


def test_non_global_admin_sees_the_line_and_cannot_change_the_style(posted, monkeypatch):
    cog, channel = posted
    _as_admin(monkeypatch, False)
    mt.save_style(cog.svs_conn, GUILD, "t")
    menu = _menu(cog)

    async def is_admin(user_id):
        return True

    async def get_admin_permissions(user_id, guild_id=None):
        return True, False, [5]

    menu.is_admin = is_admin
    menu.get_admin_permissions = get_admin_permissions
    click = Click()
    _run(menu.show_settings_menu(click))
    text = click.response.edited[0]["embed"].description
    view = click.response.edited[0]["view"]
    assert f"{theme.listIcon} **List Display**" in text
    button = next(child for child in view.children if child.label == "List Display")
    assert button.disabled is True
    denied = Click()
    _run(button.callback(denied))
    assert denied.response.sent[0]["ephemeral"] is True
    assert denied.response.sent[0]["content"] == f"{theme.deniedIcon} {mm.LIST_DENIED}"
    assert not denied.response.edited
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, "t")
    assert channel.edited == []


@pytest.mark.parametrize("letter", ["d", "D", "x"])
def test_a_stored_date_only_or_unknown_letter_is_off(posted, letter):
    cog, _channel = posted
    cog.svs_conn.execute(
        "INSERT INTO reference (guild_id, context, context_id) VALUES (?, ?, ?)",
        (GUILD, mt.STYLE_KEY, letter),
    )
    cog.svs_conn.commit()
    embed = cog.build_day_embed(GUILD, DAY)
    assert mt.read_style(cog.svs_conn, GUILD) is None
    assert "`00:00` open" in embed.fields[0].value
    assert "<t:" not in _fields(embed)
    assert _style_row(cog) == (GUILD, mt.STYLE_KEY, letter)


def test_the_timestamp_follows_the_day_leaders_choose(posted):
    cog, _channel = posted
    mt.save_style(cog.svs_conn, GUILD, "t")
    set_day_number(cog.svs_conn, GUILD, DAY, 4)
    unix = _instant(prep_date(SATURDAY, 4), "00:00")
    assert f"`00:00` <t:{unix}:t> open" in cog.build_day_embed(GUILD, DAY).fields[0].value
    set_day_number(cog.svs_conn, GUILD, DAY, None)
    assert "<t:" not in _fields(cog.build_day_embed(GUILD, DAY))
