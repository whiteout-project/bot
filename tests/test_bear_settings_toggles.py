"""Bear Settings shows each value on the button beside its setting and refreshes after a toggle."""
import asyncio
import re
import sqlite3
from types import SimpleNamespace

import discord

from cogs import bear_track

ALLIANCE = 7


class _Cog:
    def __init__(self):
        self.alliance_conn = sqlite3.connect(":memory:")
        self.alliance_conn.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT)")
        self.alliance_conn.execute("INSERT INTO alliance_list VALUES (?, 'Test Alliance')", (ALLIANCE,))
        self.settings = {
            "session_timeout_min": 15, "auto_delete_screenshots": 1, "match_all_history": 0,
            "post_info_message": 0, "pin_info_message": 1, "admin_only_add": 1, "admin_only_view": 0,
            "review_editors": "uploader", "channel_id": None,
        }

    def get_bear_settings(self, alliance_id):
        return dict(self.settings)

    def update_bear_setting(self, alliance_id, column, value):
        self.settings[column.removeprefix("bear_")] = value

    async def check_bear_permission(self, interaction, alliance_id, action):
        return True


def _view(monkeypatch, alliance_id=ALLIANCE):
    monkeypatch.setattr(bear_track, "menu_timeout", lambda: 60.0)
    monkeypatch.setattr(bear_track.PermissionManager, "get_admin_alliances",
                        staticmethod(lambda user_id, guild_id: ([(ALLIANCE, "Test Alliance")], False)))
    cog = _Cog()

    async def build():
        view = bear_track.BearSettingsView(cog, original_user_id=1)
        view.alliance_id = alliance_id
        view._build()
        return view

    return cog, asyncio.run(build())


def _values(view):
    """Setting name -> the button beside it."""
    return {re.search(r"\*\*(.+?)\*\*", item.children[0].content).group(1): item.accessory
            for item in view.walk_children() if isinstance(item, discord.ui.Section)}


def test_buttons_show_the_value_and_highlight_what_is_on(monkeypatch):
    _, view = _view(monkeypatch)

    on, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary
    assert {name: (button.label, button.style) for name, button in _values(view).items()} == {
        "Session Timeout": ("15 min", discord.ButtonStyle.primary),
        "Auto-Delete": ("On", on),
        "Name History": ("Off", off),
        "Uploaders": ("Admins only", on),
        "Viewers": ("Everyone", off),
        "Editors": ("Uploader only", off),
        "Info Message": ("Off", off),
        "Pin Info": ("On", on),
    }


def test_without_alliance_only_the_picker_and_back_show(monkeypatch):
    _, view = _view(monkeypatch, alliance_id=None)

    assert not _values(view)
    assert [item.label for item in view.walk_children() if isinstance(item, discord.ui.Button)] == ["Back"]


def test_toggle_refreshes_the_button(monkeypatch):
    cog, view = _view(monkeypatch)

    async def shown(interaction, file=None):
        pass

    monkeypatch.setattr(view, "display", shown)
    interaction = SimpleNamespace(user=SimpleNamespace(id=1))

    asyncio.run(view._toggle_auto_delete_callback(interaction))
    asyncio.run(view._toggle_view_callback(interaction))
    asyncio.run(view._toggle_edit_callback(interaction))
    asyncio.run(view._toggle_info_message_callback(interaction))

    values = {name: button.label for name, button in _values(view).items()}
    assert values["Auto-Delete"] == "Off"
    assert values["Viewers"] == "Admins only"
    assert values["Editors"] == "Uploader + admins"
    assert values["Info Message"] == "On"
    assert any("Set a bear channel first" in item.content for item in view.walk_children()
               if isinstance(item, discord.ui.TextDisplay))


def test_fits_discord_limits(monkeypatch):
    cog, view = _view(monkeypatch)
    view.notice = "Set a bear channel first to post the info message."
    view._build()
    assert view.total_children_count <= 40
    assert view.content_length() <= 4000
