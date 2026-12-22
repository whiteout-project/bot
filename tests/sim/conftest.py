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
    """Asyncio on Windows and the screenshot preview need loopback; everything else is blocked."""
    attempts = []
    real_connect = socket.socket.connect

    def guarded_connect(sock, address):
        if isinstance(address, tuple) and address[0] in LOOPBACK:
            return real_connect(sock, address)
        attempts.append(address)
        raise OSError(f"network blocked in the SimCord suite: {address}")

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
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
