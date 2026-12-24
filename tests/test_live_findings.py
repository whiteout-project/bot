"""Wording and lookups found while testing v3 on a real server."""
import sqlite3
from types import SimpleNamespace

import cogs.attendance as attendance
import cogs.attendance_ocr_setup as ocr_setup
import cogs.bear_track as bear_track
import cogs.bot_main_menu as main_menu
import cogs.notification_fields as fields
from cogs.pimp_my_bot import theme


def test_made_up_ids_stay_hidden():
    assert attendance.id_text(123) == " `123`" and attendance.id_text(-5) == attendance.id_text("-5") == ""


def test_info_messages_have_no_dividers(monkeypatch):
    monkeypatch.setattr(ocr_setup, "get_enabled_events", lambda channel_id: ["foundry_battle"])
    monkeypatch.setattr(ocr_setup, "get_channel_settings", lambda channel_id: {"alliance_id": 1})
    monkeypatch.setattr(ocr_setup, "get_ocr_upload_admin_only", lambda alliance_id: False)
    for text in (bear_track.render_bear_info_message(), ocr_setup.render_info_message(1)):
        assert theme.upperDivider not in text and theme.lowerDivider not in text


def test_picked_member_keeps_their_name(monkeypatch):
    monkeypatch.setattr(fields, "_member_names", {7: "Frosty"})
    guild = SimpleNamespace(get_member=lambda _: None, get_role=lambda _: None)

    def shown(mention):
        return next(o.label for o in fields.mention_picker(mention, guild, None).children[0].options if o.default)

    assert shown("member_7") == "@Frosty" and shown("member_8") == "A member"


def test_last_event_has_a_readable_name(monkeypatch):
    def query(database, sql, args=()):
        if database != "attendance":
            raise sqlite3.OperationalError
        return [("foundry_battle", "2026-05-03")]

    monkeypatch.setattr(main_menu, "_query", query)
    monkeypatch.setattr(main_menu.PermissionManager, "get_admin_alliances", staticmethod(lambda *a: ([(1, "A")], False)))
    fact = main_menu.menu_facts(1, 1)["Attendance"]
    assert "foundry_battle" not in fact and "2026-05-03" in fact
