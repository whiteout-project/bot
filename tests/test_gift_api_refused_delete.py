"""A delete the gift code API refuses must not be retried on every sync.

When this bot's own check calls a code invalid but the API's check says it
is still valid, the API refuses the delete. Retrying each sync made one bot
send about 1000 deletes a day, each costing the API a game-server check.
"""
import asyncio
import importlib
import json
import logging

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
    deletes = []

    def __init__(self, *a, **k):
        pass

    def delete(self, url, json=None, headers=None):
        FakeSession.deletes.append(json["code"])
        return FakeResponse(200, {"success": False, "message": "Cannot delete: WOS reports code as valid (RECEIVED)."})

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _client(monkeypatch):
    api = api_mod.GiftCodeAPI.__new__(api_mod.GiftCodeAPI)
    api.logger = logging.getLogger("test")
    api.api_url = "http://example.invalid/giftcode_api.php"
    api.api_key = "key"
    api.ssl_context = None
    api.refused_deletes = {}
    api.checks = []

    async def check_giftcode(code):
        api.checks.append(code)
        return True

    async def no_wait():
        pass

    api.check_giftcode = check_giftcode
    api._wait_for_rate_limit = no_wait
    FakeSession.deletes = []
    monkeypatch.setattr(api_mod.aiohttp, "ClientSession", FakeSession)
    monkeypatch.setattr(api_mod.aiohttp, "TCPConnector", lambda **k: None)
    return api


def test_refused_delete_is_remembered(monkeypatch):
    api = _client(monkeypatch)

    assert asyncio.run(api.remove_giftcode("STILLVALID", from_validation=True)) is False

    assert api.delete_recently_refused("STILLVALID")


def test_refused_delete_is_not_sent_again(monkeypatch):
    api = _client(monkeypatch)
    asyncio.run(api.remove_giftcode("STILLVALID", from_validation=True))

    asyncio.run(api.remove_giftcode("STILLVALID", from_validation=True))

    assert FakeSession.deletes == ["STILLVALID"]
    assert api.checks == ["STILLVALID"]


def test_refusal_expires(monkeypatch):
    api = _client(monkeypatch)
    monkeypatch.setattr(api_mod, "REFUSED_DELETE_RETRY_SECONDS", 0)
    asyncio.run(api.remove_giftcode("STILLVALID", from_validation=True))

    assert not api.delete_recently_refused("STILLVALID")


def test_other_codes_are_unaffected(monkeypatch):
    api = _client(monkeypatch)
    asyncio.run(api.remove_giftcode("STILLVALID", from_validation=True))

    assert not api.delete_recently_refused("OTHERCODE")
