"""/w shows the stored profile, or a live Player Sync lookup for admins."""
import asyncio
import importlib
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import discord
import pytest

from v2_text import v2_text

from harness import fake_player_api

w_cmd = importlib.import_module("cogs.alliance_w_command")
permissions = importlib.import_module("cogs.permission_handler")

API_PLAYER = {"nickname": "Delta", "furnace_lv": 80, "kid": 245, "power": 1234567,
              "avatar_url": "https://i.example.com/9.png"}


@pytest.fixture
def dbs(dbs, monkeypatch):
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        conn.execute("ALTER TABLE users ADD COLUMN discord_id INTEGER")
        conn.execute("ALTER TABLE users ADD COLUMN discord_id_updated_at TEXT")
        conn.commit()
    monkeypatch.setattr(permissions.PermissionManager, "is_admin", staticmethod(lambda user_id: (True, True)))
    return dbs


def _user(fid, **columns):
    columns = {"fid": fid, **columns}
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        conn.execute(f"INSERT INTO users ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
                     list(columns.values()))
        conn.commit()


def _run_w(fid, user_id=1):
    sent = []

    async def send(*args, **kwargs):
        sent.append(kwargs.get("view") or args[0])

    async def defer(**kwargs):
        sent.append("deferred")
    interaction = SimpleNamespace(user=SimpleNamespace(id=user_id), response=SimpleNamespace(defer=defer), followup=SimpleNamespace(send=send))
    cog = w_cmd.WCommand.__new__(w_cmd.WCommand)
    cog.bot = SimpleNamespace(get_cog=lambda name: object())
    asyncio.run(cog.fetch_user_info(interaction, fid))
    assert sent[0] == "deferred"
    return sent[-1]


def _w_text(fid, user_id=1):
    return v2_text(_run_w(fid, user_id))


def _picture(layout):
    return next((item.media.url for item in layout.walk_children() if isinstance(item, discord.ui.Thumbnail)), None)


# --- /w ---------------------------------------------------------------------------------

def test_w_shows_everything_for_a_synced_member(dbs):
    _user(7, nickname="Ana", furnace_lv=80, kid=245, power=1234567,
          avatar_url="https://i.example.com/7.png", api_synced_at="2026-10-11T10:00:00+00:00")
    profile = _run_w("7")
    assert "FC 10" in v2_text(profile)
    assert "1,234,567" in v2_text(profile)
    assert "Last synced:** <t:" in v2_text(profile)
    assert _picture(profile) == "https://i.example.com/7.png"


def test_w_shows_troop_tiers(dbs):
    _user(7, nickname="Ana", kid=245, infantry_tier=12, lancer_tier=10)
    text = _w_text("7")
    assert "Troops:** Infantry `T12` · Lancer `T10`\n" in text


def test_w_live_lookup_shows_troops(dbs, monkeypatch):
    fake_player_api(monkeypatch, {**API_PLAYER, "infantry_tier": 11})
    assert "Infantry `T11`" in _w_text("9")


def test_w_leaves_out_what_a_member_has_no_data_for(dbs):
    _user(8, nickname="Ben", furnace_lv=0, kid=245)
    profile = _run_w("8")
    assert "Last synced" not in v2_text(profile) and "Power" not in v2_text(profile)
    assert "Troops" not in v2_text(profile) and not _picture(profile)


def test_w_looks_up_an_unknown_id_live_when_the_api_is_on(dbs, monkeypatch):
    looked_up = fake_player_api(monkeypatch, API_PLAYER).asked
    profile = _run_w("9")
    assert looked_up == ["9"]
    assert "Delta" in v2_text(profile) and "FC 10" in v2_text(profile) and "1,234,567" in v2_text(profile)
    assert _picture(profile) == "https://i.example.com/9.png"
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0


def test_w_explains_an_unknown_id_when_the_api_is_off(dbs, monkeypatch):
    looked_up = fake_player_api(monkeypatch, API_PLAYER, available=False).asked
    profile = _run_w("9")
    assert looked_up == []
    assert "isn't in any of your alliances yet" in v2_text(profile)
    assert "removed" not in v2_text(profile)


def test_w_explains_an_id_the_api_does_not_know(dbs, monkeypatch):
    fake_player_api(monkeypatch, None)
    assert "isn't in any of your alliances yet" in _w_text("9")


def test_w_live_lookup_without_an_avatar_has_no_thumbnail(dbs, monkeypatch):
    fake_player_api(monkeypatch, {**API_PLAYER, "avatar_url": None})
    assert not _picture(_run_w("9"))


def test_w_ignores_an_avatar_that_is_not_a_web_address(dbs, monkeypatch):
    fake_player_api(monkeypatch, {**API_PLAYER, "avatar_url": "not a url"})
    assert not _picture(_run_w("9"))


def test_w_live_lookup_is_for_admins_only(dbs, monkeypatch):
    looked_up = fake_player_api(monkeypatch, API_PLAYER).asked
    monkeypatch.setattr(permissions.PermissionManager, "is_admin", staticmethod(lambda user_id: (False, False)))
    profile = _run_w("9", user_id=2)
    assert looked_up == []
    assert "isn't in any of your alliances yet" in v2_text(profile)


def test_w_shows_a_member_on_file_to_non_admins(dbs, monkeypatch):
    _user(7, nickname="Ana", furnace_lv=80, kid=245)
    monkeypatch.setattr(permissions.PermissionManager, "is_admin", staticmethod(lambda user_id: (False, False)))
    assert "FC 10" in _w_text("7", user_id=2)


def test_w_tells_non_admins_without_pointing_at_admin_menus(dbs, monkeypatch):
    fake_player_api(monkeypatch, API_PLAYER)
    monkeypatch.setattr(permissions.PermissionManager, "is_admin", staticmethod(lambda user_id: (False, False)))
    text = _w_text("9", user_id=2)
    assert "isn't in any of your alliances yet" in text and "Add them" not in text and "Player Sync" not in text


def test_w_tells_admins_when_the_lookup_found_nothing(dbs, monkeypatch):
    fake_player_api(monkeypatch, None)
    text = _w_text("9")
    assert "Pick your alliance under Alliances" in text and "Player Sync couldn't look them up right now." in text


def test_w_without_the_api_only_explains_how_to_add(dbs, monkeypatch):
    fake_player_api(monkeypatch, API_PLAYER, available=False)
    text = _w_text("9")
    assert "Pick your alliance under Alliances" in text and "Player Sync" not in text
