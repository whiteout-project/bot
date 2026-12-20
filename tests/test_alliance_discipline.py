from datetime import datetime, timedelta, timezone

import pytest

from cogs import alliance_discipline as discipline

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def temp_db(tmp_path, monkeypatch):
    monkeypatch.setattr(discipline, "DB_PATH", str(tmp_path / "discipline.sqlite"))


def _log(fid=100, alliance=1, action="Warning", days=30, now=NOW, event="Foundry"):
    return discipline.add_record(alliance, fid, "Frosty", "No Show", action, event, "", days, 555, now=now)


def test_record_round_trip():
    _log()
    [record] = discipline.member_records(1, 100, now=NOW)
    assert record["action"] == "Warning" and record["reason"] == "No Show"
    assert record["event"] == "Foundry" and record["notes"] is None
    assert record["expires_at"] == "2027-01-12 12:00:00" and record["active"]
    assert record["created_by"] == 555


def test_active_notes_come_before_expired_ones():
    _log(action="Kicked", days=7, now=NOW - timedelta(days=20))
    _log(action="Warning", days=30, now=NOW - timedelta(days=40))
    _log(action="Final Warning", days=None, now=NOW - timedelta(days=60))
    records = discipline.member_records(1, 100, now=NOW)
    assert [(r["action"], r["active"]) for r in records] == [
        ("Final Warning", True), ("Kicked", False), ("Warning", False)]


def test_notes_stay_with_their_alliance():
    record_id = _log(alliance=1)
    assert discipline.member_records(2, 100, now=NOW) == []
    assert not discipline.remove_record(2, record_id)
    assert discipline.remove_record(1, record_id)
    assert discipline.member_records(1, 100, now=NOW) == []


def test_active_counts_skip_expired_notes():
    _log(fid=100)
    _log(fid=100, days=7, now=NOW - timedelta(days=8))
    _log(fid=200, days=None)
    _log(fid=300, alliance=2)
    assert discipline.active_counts(1, [100, 200, 300], now=NOW) == {100: 1, 200: 1}
    assert discipline.active_counts(1, []) == {}
