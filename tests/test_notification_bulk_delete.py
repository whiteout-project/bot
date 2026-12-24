"""Deleting several notifications at once: only this server's, with each schedule board refreshed once."""
import asyncio
import logging
import sqlite3
from types import SimpleNamespace

import cogs.notification_schedule as sched
import cogs.notification_system as ns

SERVER, OTHER_SERVER = 9, 8


def _mk_cog(boards=()):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE bear_notifications (id INTEGER PRIMARY KEY, guild_id INTEGER, channel_id INTEGER)")
    conn.executemany("INSERT INTO bear_notifications VALUES (?, ?, ?)",
                     [(1, SERVER, 10), (2, SERVER, 10), (3, SERVER, 11), (4, SERVER, 12), (5, OTHER_SERVER, 20)])
    conn.execute("CREATE TABLE notification_schedule_boards (id INTEGER PRIMARY KEY, guild_id INTEGER, "
                 "board_type TEXT, target_channel_id INTEGER)")
    conn.executemany("INSERT INTO notification_schedule_boards VALUES (?, ?, ?, ?)", boards)
    conn.commit()

    schedule = sched.NotificationSchedule.__new__(sched.NotificationSchedule)
    schedule.cursor, schedule.logger, refreshed = conn.cursor(), logging.getLogger("test"), []

    async def update_schedule_board(board_id):
        refreshed.append(board_id)
    schedule.update_schedule_board = update_schedule_board

    cog = ns.NotificationSystem.__new__(ns.NotificationSystem)
    cog.conn, cog.cursor = conn, conn.cursor()
    cog.bot = SimpleNamespace(get_cog=lambda name: schedule)
    return cog, refreshed


def _left(cog):
    return [row[0] for row in cog.conn.execute("SELECT id FROM bear_notifications ORDER BY id")]


def test_deletes_the_picked_ones_only():
    cog, _ = _mk_cog()
    assert asyncio.run(cog.delete_notifications(SERVER, [1, 3])) == 2
    assert _left(cog) == [2, 4, 5]


def test_never_deletes_another_servers_notification():
    cog, _ = _mk_cog()
    assert asyncio.run(cog.delete_notifications(SERVER, [1, 5])) == 1
    assert _left(cog) == [2, 3, 4, 5]


def test_each_affected_board_is_refreshed_once():
    cog, refreshed = _mk_cog(boards=[(1, SERVER, "server", None), (2, SERVER, "channel", 10),
                                     (3, SERVER, "channel", 11), (4, SERVER, "channel", 12),
                                     (5, OTHER_SERVER, "server", None)])
    asyncio.run(cog.delete_notifications(SERVER, [1, 2, 3]))
    assert sorted(refreshed) == [1, 2, 3]


def test_already_deleted_ones_are_not_counted_and_refresh_nothing():
    cog, refreshed = _mk_cog(boards=[(1, SERVER, "server", None)])
    assert asyncio.run(cog.delete_notifications(SERVER, [99])) == 0
    assert refreshed == [] and _left(cog) == [1, 2, 3, 4, 5]


def test_a_database_error_deletes_nothing_and_says_so():
    cog, refreshed = _mk_cog(boards=[(1, SERVER, "server", None)])
    cog.conn.execute("CREATE TRIGGER locked BEFORE DELETE ON bear_notifications WHEN OLD.id = 3 "
                     "BEGIN SELECT RAISE(ABORT, 'no'); END")
    cog.conn.commit()
    assert asyncio.run(cog.delete_notifications(SERVER, [1, 3])) is None
    assert _left(cog) == [1, 2, 3, 4, 5] and refreshed == []


def test_deleting_one_refreshes_its_boards():
    cog, refreshed = _mk_cog(boards=[(1, SERVER, "server", None), (2, SERVER, "channel", 10),
                                     (3, SERVER, "channel", 11)])
    assert asyncio.run(cog.delete_notifications(SERVER, [1])) == 1
    assert refreshed == [2, 1]
