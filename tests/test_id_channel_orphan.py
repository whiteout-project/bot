"""A saved player without an alliance can still join through the ID channel."""
import asyncio
import importlib
import sqlite3

import pytest

idc = importlib.import_module("cogs.alliance_id_channel")


@pytest.mark.parametrize("home", [None, "", "99"])
def test_player_without_a_living_alliance_is_let_through(tmp_path, monkeypatch, home):
    (tmp_path / "db").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(idc, "alliance_name_of", lambda alliance_id: None)
    with sqlite3.connect("db/users.sqlite") as db:
        db.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, alliance TEXT)")
        db.execute("INSERT INTO users VALUES (1, ?)", (home,))
    cog = idc.AllianceIDChannel.__new__(idc.AllianceIDChannel)
    assert asyncio.run(cog._already_registered(None, 1, 5, None)) is False
    with sqlite3.connect("db/users.sqlite") as db:
        assert db.execute("SELECT COUNT(*) FROM users").fetchone() == (0,)


def test_superscript_digits_are_not_an_id():
    assert idc.parse_id_post("12²") is None
