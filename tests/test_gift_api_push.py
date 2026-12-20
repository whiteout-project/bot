"""Pushing our validated codes to the gift code API.

A code the API couldn't check (busy, rate limited) was pushed again on every
sync, every 5-10 minutes, and each push cost the API a game-server check.
"""
import asyncio
import importlib
import json
import logging
import sqlite3

api_mod = importlib.import_module("cogs.gift_operationsapi")


class FakeResponse:
    def __init__(self, status, payload):
        self.status = status
        self._text = json.dumps(payload)

    async def text(self):
        return self._text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, status, payload):
        self.reply = (status, payload)
        self.posts = []

    def post(self, url, json=None, headers=None):
        self.posts.append(json["code"])
        return FakeResponse(*self.reply)


def _client():
    api = api_mod.GiftCodeAPI.__new__(api_mod.GiftCodeAPI)
    api.logger = logging.getLogger("test")
    api.api_url = "http://example.invalid/giftcode_api.php"
    api.failed_pushes = {}
    api.current_backoff = api.max_backoff_time = api.cloudflare_backoff_time = 0
    api.conn = sqlite3.connect(":memory:")
    api.cursor = api.conn.cursor()
    api.cursor.execute("CREATE TABLE gift_codes (giftcode TEXT, date TEXT, validation_status TEXT)")
    api.cursor.execute("INSERT INTO gift_codes VALUES ('CODE1', '2026-12-01', 'validated')")

    async def not_in_api(code):
        return False

    async def no_wait():
        pass

    api.check_giftcode = not_in_api
    api._wait_for_rate_limit = no_wait
    return api


def _status(api):
    return api.cursor.execute("SELECT validation_status FROM gift_codes WHERE giftcode = 'CODE1'").fetchone()[0]


def test_push_the_api_could_not_check_is_not_repeated_every_sync():
    api = _client()
    session = FakeSession(503, {"detail": "WOS validation temporarily unavailable or failed: WOS_TIMEOUT_RETRY"})

    asyncio.run(api._push_code(session, {}, "CODE1", "2026-12-01"))

    assert api.push_recently_failed("CODE1")
    assert _status(api) == "validated"


def test_any_400_marks_the_code_invalid():
    """The API's 400 means it holds the code invalid, whatever the wording."""
    api = _client()
    session = FakeSession(400, {"detail": "WOS Validation Failed: TIME_ERROR"})

    asyncio.run(api._push_code(session, {}, "CODE1", "2026-12-01"))

    assert _status(api) == "invalid"
    assert not api.push_recently_failed("CODE1")


def test_successful_push_is_not_remembered_as_failed():
    api = _client()
    session = FakeSession(200, {"success": True})

    asyncio.run(api._push_code(session, {}, "CODE1", "2026-12-01"))

    assert session.posts == ["CODE1"]
    assert not api.push_recently_failed("CODE1")


def test_failed_push_is_tried_again_after_the_wait(monkeypatch):
    api = _client()
    monkeypatch.setattr(api_mod, "FAILED_PUSH_RETRY_SECONDS", 0)
    api.failed_pushes["CODE1"] = 0

    assert not api.push_recently_failed("CODE1")
