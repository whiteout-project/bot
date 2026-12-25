"""Bot v2 and v3 live side by side: each one only updates to its own releases and switches when asked."""
import asyncio
import sys
from types import SimpleNamespace

import pytest

from cogs import bot_operations, bot_restart
from cogs.bot_version import MAJOR, OTHER_MAJOR, chosen_major, newest_release

RELEASES = [
    {"tag_name": "v3.1.0", "prerelease": True, "body": ""},
    {"tag_name": "v3.0.9", "body": "- Three"},
    {"tag_name": "v3.0.10", "body": "Hi\n- New three"},
    {"tag_name": "v2.5.0", "draft": True, "body": ""},
    {"tag_name": "v2.4.1", "body": "- New two"},
    {"tag_name": "nightly", "body": ""},
    {"tag_name": "v2.4.0", "body": ""},
]


def test_newest_release_of_each_version():
    assert newest_release(RELEASES, 2)["tag_name"] == "v2.4.1"
    assert newest_release(RELEASES, 3)["tag_name"] == "v3.0.10"
    assert newest_release([], 3) is None


@pytest.mark.parametrize("args, major", [([], None), (["--autoupdate", "--v2"], 2), (["--v3"], 3), (["--verbose"], None)])
def test_version_from_the_start_command(monkeypatch, args, major):
    monkeypatch.setattr(sys, "argv", ["main.py", *args])
    assert chosen_major() == major


def test_switching_replaces_the_version_and_leaves_beta(monkeypatch):
    calls = []
    monkeypatch.setattr(bot_restart.os, "execl", lambda path, *args: calls.append(args[1:]))
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(sys, "argv", ["main.py", "--beta", "--autoupdate", "--no-update", f"--v{MAJOR}"])
    bot_restart.restart_process(allow_update=True, major=OTHER_MAJOR)
    assert calls == [("main.py", "--autoupdate", f"--v{OTHER_MAJOR}")]


@pytest.mark.parametrize("installed, releases, newer, other", [
    ("v3.0.0", RELEASES, True, "v2.4.1"),
    ("v3.0.10", RELEASES, False, "v2.4.1"),
    ("v3.9.0", [r for r in RELEASES if r["tag_name"].startswith("v3")], False, None),
    ("beta-abc1234", RELEASES, False, None),
])
def test_update_check_stays_on_this_version(monkeypatch, installed, releases, newer, other):
    monkeypatch.setattr(bot_operations.requests, "get", lambda *args, **kwargs: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: releases))
    cog = SimpleNamespace(get_current_version=lambda: installed)
    current, latest, notes, is_newer, other_tag = asyncio.run(bot_operations.BotOperations.check_for_updates(cog))
    assert (current, is_newer, other_tag) == (installed, newer, other)
    if newer:
        assert (latest, notes) == ("v3.0.10", ["- New three"])
