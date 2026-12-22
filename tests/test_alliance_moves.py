"""Players moving their own ID to another alliance, from /register and from ID channels."""
import asyncio
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from v2_text import v2_text

import cogs.alliance_id_channel as aic
import cogs.alliance_member_operations as amo
import cogs.alliance_registration as ar

open_cogs = []
PLAYER, STRANGER, SERVER = 42, 77, 9
HOME, LOCKED, OPEN = 1, 2, 3


@pytest.fixture
def dbs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "db").mkdir()
    with closing(sqlite3.connect("db/alliance.sqlite")) as conn, conn:
        conn.execute("CREATE TABLE alliance_list (alliance_id INTEGER, name TEXT, kid INTEGER, state_locked INTEGER)")
        conn.executemany("INSERT INTO alliance_list VALUES (?, ?, ?, ?)",
                         [(HOME, "Home", None, 0), (LOCKED, "Locked", 245, 1), (OPEN, "Open", 245, 0)])
    with closing(sqlite3.connect("db/users.sqlite")) as conn, conn:
        conn.execute("""CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, furnace_lv INTEGER, kid INTEGER,
            alliance TEXT, discord_id INTEGER, discord_server_id INTEGER, discord_id_updated_at TEXT)""")
        conn.execute("INSERT INTO users VALUES (7, 'Frosty', 30, 999, '1', ?, ?, NULL)", (PLAYER, SERVER))
    with closing(sqlite3.connect("db/settings.sqlite")) as conn, conn:
        conn.execute("CREATE TABLE bot_global_settings (setting_key TEXT PRIMARY KEY, setting_value TEXT)")
        conn.execute("CREATE TABLE register_settings (enabled BOOLEAN)")
        conn.execute("INSERT INTO register_settings VALUES (1)")
        conn.execute("CREATE TABLE alliance_logs (alliance_id INTEGER, channel_id INTEGER)")
        conn.executemany("INSERT INTO alliance_logs VALUES (?, ?)", [(HOME, 100), (OPEN, 300)])
    yield
    while open_cogs:
        asyncio.run(open_cogs.pop().cog_unload())


def _set_user(**values):
    with closing(sqlite3.connect("db/users.sqlite")) as conn, conn:
        for column, value in values.items():
            conn.execute(f"UPDATE users SET {column} = ? WHERE fid = 7", (value,))


def _user():
    with closing(sqlite3.connect("db/users.sqlite")) as conn:
        return conn.execute("SELECT alliance, discord_id, discord_server_id FROM users WHERE fid = 7").fetchone()


class FakeBot:
    def __init__(self):
        self.logs = {}

    def get_guild(self, guild_id):
        return None

    def get_channel(self, channel_id):
        async def send(view, **kwargs):
            self.logs.setdefault(channel_id, []).append(v2_text(view))
        return SimpleNamespace(send=send)


class FakeMessage:
    """A reply the bot sent, or an ID post it answers."""

    def __init__(self, content="", view=None, author_id=PLAYER):
        self.id, self.content, self.view = 1, content, view
        self.author = SimpleNamespace(id=author_id)
        self.guild = SimpleNamespace(id=SERVER)
        self.replies, self.reactions, self.deleted = [], [], None

    async def reply(self, content, view=None, delete_after=None):
        self.replies.append(FakeMessage(content, view))
        self.replies[-1].delete_after = delete_after
        return self.replies[-1]

    async def add_reaction(self, emoji):
        self.reactions.append(emoji)

    async def delete(self, *, delay=None):
        self.deleted = delay


class FakeInteraction:
    def __init__(self, user_id=PLAYER, guild_id=SERVER):
        self.user = SimpleNamespace(id=user_id, name="player")
        self.guild, self.guild_id = SimpleNamespace(id=guild_id, name="Here"), guild_id
        self.shown, self.view = None, None
        self.response = SimpleNamespace(send_message=self._show, edit_message=self._show,
                                        defer=self._defer, is_done=lambda: False)

    async def _show(self, content=None, view=None, ephemeral=False):
        self.shown, self.view, self.ephemeral = content, view, ephemeral

    async def _defer(self):
        pass

    async def original_response(self):
        return FakeMessage()

    async def edit_original_response(self, content, view):
        self.shown, self.view = content, view


async def _register(alliance, interaction=None):
    cog = ar.AllianceRegistration(FakeBot())
    open_cogs.append(cog)
    interaction = interaction or FakeInteraction()
    await ar.AllianceRegistration.register.callback(cog, interaction, fid=7, alliance=alliance)
    return interaction, cog.bot


async def _press(view, button="confirm", user_id=PLAYER):
    """Clicks a button as Discord would: the view's own check decides first."""
    click = FakeInteraction(user_id)
    if await view.interaction_check(click):
        await getattr(view, button).callback(click)
    return click


async def _post_id(alliance, author_id=PLAYER, delete_after=10):
    cog = aic.AllianceIDChannel.__new__(aic.AllianceIDChannel)
    cog.bot, cog._seen = FakeBot(), set()
    cog.get_guild_settings = lambda guild_id: {"delete_after": delete_after}
    post = FakeMessage("7", author_id=author_id)
    await cog.process_fid(post, 7, alliance)
    return post.replies[-1], cog.bot


def test_moves_are_off_by_default_and_can_be_switched(dbs):
    assert ar.moves_allowed() is False
    ar.set_moves_allowed(True)
    assert ar.moves_allowed() is True
    ar.set_moves_allowed(False)
    assert ar.moves_allowed() is False


# ── /register, moves off ──

def test_off_register_names_the_real_alliance_and_moves_nobody(dbs):
    reply, _ = asyncio.run(_register(OPEN))
    assert "It's in **Home**, not **Open**" in reply.shown and reply.view is None
    assert _user()[0] == "1"


def test_off_register_with_the_same_alliance_is_unchanged(dbs):
    reply, _ = asyncio.run(_register(HOME))
    assert reply.shown.endswith("ID `7` is already registered to you here. Nothing to change.")


def test_off_register_still_links_and_names_the_real_alliance(dbs):
    _set_user(discord_id=None, discord_server_id=None)
    reply, _ = asyncio.run(_register(OPEN))
    assert "Linked ID `7`" in reply.shown and "**Home**, not **Open**" in reply.shown and reply.view is None
    assert _user() == ("1", PLAYER, SERVER)


def test_register_link_to_the_same_alliance_says_nothing_extra(dbs):
    _set_user(discord_id=None, discord_server_id=None)
    reply, _ = asyncio.run(_register(HOME))
    assert reply.shown.endswith("Linked ID `7` to your Discord account.")


# ── /register, moves on ──

def test_on_register_moves_only_after_confirming_and_logs_it(dbs):
    ar.set_moves_allowed(True)

    async def scenario():
        reply, bot = await _register(OPEN)
        assert reply.ephemeral and "Move it to **Open**?" in reply.shown and _user()[0] == "1"
        return await _press(reply.view), bot
    click, bot = asyncio.run(scenario())
    assert "moved from **Home** to **Open**" in click.shown and click.view is None
    assert _user()[0] == str(OPEN)
    assert "Moved By: player" in bot.logs[100][0] and "Moved to Open" in bot.logs[100][0]
    assert "Came from Home" in bot.logs[300][0]


def test_on_register_cancel_moves_nobody(dbs):
    ar.set_moves_allowed(True)

    async def scenario():
        reply, _ = await _register(OPEN)
        return await _press(reply.view, "cancel")
    assert "wasn't moved" in asyncio.run(scenario()).shown and _user()[0] == "1"


def test_only_the_player_can_press_the_prompt(dbs):
    ar.set_moves_allowed(True)

    async def scenario():
        reply, _ = await _register(OPEN)
        return await _press(reply.view, user_id=STRANGER)
    click = asyncio.run(scenario())
    assert "for someone else" in click.shown and click.ephemeral and _user()[0] == "1"


def test_on_register_refuses_an_id_linked_to_someone_else(dbs):
    ar.set_moves_allowed(True)
    reply, _ = asyncio.run(_register(OPEN, FakeInteraction(STRANGER)))
    assert "already registered to another Discord user" in reply.shown and reply.view is None


def test_on_register_respects_the_target_lock(dbs):
    ar.set_moves_allowed(True)
    reply, _ = asyncio.run(_register(LOCKED))
    assert "It can't move to **Locked**" in reply.shown and "#245" in reply.shown and reply.view is None


def test_on_register_moves_into_a_locked_alliance_from_its_own_state(dbs):
    ar.set_moves_allowed(True)
    _set_user(kid=245)

    async def scenario():
        await _press((await _register(LOCKED))[0].view)
    asyncio.run(scenario())
    assert _user()[0] == str(LOCKED)


def test_on_register_from_another_server_moves_the_server_first(dbs):
    ar.set_moves_allowed(True)
    _set_user(discord_server_id=555)

    async def scenario():
        reply, _ = await _register(OPEN)
        assert "It's in **Home**" in reply.shown
        moved_here = await _press(reply.view)
        assert "now registered here" in moved_here.shown and _user() == ("1", PLAYER, SERVER)
        await _press(moved_here.view)
    asyncio.run(scenario())
    assert _user()[0] == str(OPEN)


def _turn_off():
    ar.set_moves_allowed(False)


def _link_to_someone_else():
    _set_user(discord_id=STRANGER)


def _lock_target():
    with closing(sqlite3.connect("db/alliance.sqlite")) as conn, conn:
        conn.execute("UPDATE alliance_list SET state_locked = 1 WHERE alliance_id = ?", (OPEN,))


def _delete_target():
    with closing(sqlite3.connect("db/alliance.sqlite")) as conn, conn:
        conn.execute("DELETE FROM alliance_list WHERE alliance_id = ?", (OPEN,))


@pytest.mark.parametrize("change", [_turn_off, _link_to_someone_else, _lock_target, _delete_target])
def test_conditions_are_checked_again_when_pressed(dbs, change):
    ar.set_moves_allowed(True)

    async def scenario():
        reply, _ = await _register(OPEN)
        change()
        return await _press(reply.view)
    assert "wasn't moved" in asyncio.run(scenario()).shown and _user()[0] == "1"


def test_an_admin_move_in_between_wins(dbs):
    ar.set_moves_allowed(True)

    async def scenario():
        reply, _ = await _register(OPEN)
        _set_user(alliance=str(LOCKED))
        return await _press(reply.view)
    assert "wasn't moved" in asyncio.run(scenario()).shown and _user()[0] == str(LOCKED)


# ── ID channel ──

def test_off_id_channel_reply_is_unchanged(dbs):
    reply, _ = asyncio.run(_post_id(OPEN))
    assert reply.content == "This ID (7) is already registered in another alliance: `Home`"
    assert reply.view is None and reply.delete_after == 10 and _user()[0] == "1"


def test_on_id_channel_moves_after_confirming_then_cleans_up(dbs):
    ar.set_moves_allowed(True)
    _set_user(discord_id=None, discord_server_id=None)

    async def scenario():
        reply, _ = await _post_id(OPEN)
        assert "Move it to **Open**?" in reply.content and _user()[0] == "1"
        stranger = await _press(reply.view, user_id=STRANGER)
        assert "for someone else" in stranger.shown and _user()[0] == "1"
        await _press(reply.view)
        return reply
    reply = asyncio.run(scenario())
    assert reply.deleted == 10
    assert _user() == (str(OPEN), None, None), "the ID channel must not link Discord accounts"


def test_on_id_channel_refuses_an_id_linked_to_someone_else(dbs):
    ar.set_moves_allowed(True)
    reply, _ = asyncio.run(_post_id(OPEN, author_id=STRANGER))
    assert "linked to a different Discord user" in reply.content
    assert reply.view is None and reply.delete_after == 10


def test_on_id_channel_respects_the_target_lock(dbs):
    ar.set_moves_allowed(True)
    reply, _ = asyncio.run(_post_id(LOCKED))
    assert "It can't move to **Locked**" in reply.content and reply.view is None


@pytest.mark.parametrize("delete_after, deleted", [(10, 0), (None, None)])
def test_an_unanswered_id_channel_prompt_is_removed_unless_replies_stay(dbs, monkeypatch, delete_after, deleted):
    ar.set_moves_allowed(True)

    async def no_notice(self):
        pass
    monkeypatch.setattr(ar.ConfirmView, "on_timeout", no_notice)

    async def scenario():
        reply, _ = await _post_id(OPEN, delete_after=delete_after)
        await reply.view.on_timeout()
        return reply
    assert asyncio.run(scenario()).deleted == deleted


def test_admin_transfers_still_log_the_administrator(monkeypatch):
    posts = []

    async def keep(bot, alliance_id, layout):
        posts.append(v2_text(layout))
    monkeypatch.setattr(amo, "_post_alliance_log", keep)
    asyncio.run(amo.post_member_action(None, 1, "t", "Home", SimpleNamespace(name="boss", id=1), []))
    assert "Administrator: boss" in posts[0]
