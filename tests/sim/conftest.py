"""Fixtures for the SimCord UI suite. Run with: pytest tests/sim --sim"""
import logging
import socket
import sys
from datetime import datetime, timezone

import pytest
import pytest_asyncio

import sim_harness

LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Asyncio on Windows and the screenshot preview need loopback; everything else is blocked.

    The bot checks the gift code APIs by itself, so names don't resolve, as on a computer without internet."""
    attempts = []
    real_connect, real_lookup = socket.socket.connect, socket.getaddrinfo

    def guarded_connect(sock, address):
        if isinstance(address, tuple) and address[0] in LOOPBACK:
            return real_connect(sock, address)
        attempts.append(address)
        raise OSError(f"network blocked in the SimCord suite: {address}")

    def guarded_lookup(host, *args, **kwargs):
        if host is None or host in LOOPBACK:
            return real_lookup(host, *args, **kwargs)
        raise socket.gaierror(f"no internet in the SimCord suite: {host}")

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket, "getaddrinfo", guarded_lookup)
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):  # a local proxy would let requests through
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    yield
    assert not attempts, f"code tried to reach the network: {attempts}"


MINISTER_CLOCK = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def freeze_minister_clock(monkeypatch):
    """A Sunday after the battle, so every day post is open whatever today's date is."""
    for module in ("cogs.minister_post", "cogs.minister_leaders", "cogs.minister_sheet"):
        if module in sys.modules:
            monkeypatch.setattr(sys.modules[module], "utc_now", lambda: MINISTER_CLOCK)


class _ErrorLog(logging.Handler):
    def __init__(self):
        super().__init__(logging.ERROR)
        self.messages = []

    def emit(self, record):
        self.messages.append(f"{record.name}: {record.getMessage()}")


@pytest.fixture
def logged_errors():
    handler = _ErrorLog()
    root = logging.getLogger()
    root.addHandler(handler)
    yield handler.messages
    root.removeHandler(handler)


def _sim_fixture(scenario, **options):
    @pytest_asyncio.fixture
    async def fixture(tmp_path, monkeypatch, logged_errors):
        monkeypatch.chdir(tmp_path)
        async with sim_harness.running(scenario, **options) as sim:
            freeze_minister_clock(monkeypatch)
            sim.logged_errors = logged_errors
            yield sim
    return fixture


sim = _sim_fixture("populated")
big_sim = _sim_fixture("big")
empty_sim = _sim_fixture("empty")
sim_without_admin = _sim_fixture("populated", bot_admin=False)
