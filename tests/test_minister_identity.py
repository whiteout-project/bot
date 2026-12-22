import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

import cogs.minister_post as mp
from v2_text import v2_button, v2_text
from cogs.minister_post import claim_id, name_for, resolve_identity, save_typed_name
from cogs.minister_signup import scope_minister_tables, MAX_ID_DIGITS, ensure_signup_schema, get_player, upsert_player

GUILD = 1


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE IF NOT EXISTS reference (context TEXT PRIMARY KEY, context_id INTEGER)")
    db.execute("CREATE TABLE appointments (fid INTEGER, appointment_type TEXT, time TEXT, alliance INTEGER)")
    scope_minister_tables(db)
    ensure_signup_schema(db)
    yield db
    db.close()


@pytest.fixture
def users():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE users (fid INTEGER PRIMARY KEY, nickname TEXT, alliance TEXT, discord_id INTEGER)")
    db.executemany("INSERT INTO users VALUES (?, ?, ?, ?)", [
        (6, "Alice", "5", 99), (7, "Player 7", "5", None), (8, "Bob", "5", 3),
    ])
    db.commit()
    yield db
    db.close()


def users_nickname(users, fid):
    return users.execute("SELECT nickname FROM users WHERE fid = ?", (fid,)).fetchone()[0]


def fake_lookup(values):
    async def lookup(bot, fid):
        return SimpleNamespace(values=values, reason=None if values else "not set up")
    return lookup


NO_SYNC = SimpleNamespace(get_cog=lambda name: None)


def test_users_link_is_found(conn, users):
    assert resolve_identity(conn, users, 99) == 6


def test_signup_list_link_wins(conn, users):
    upsert_player(conn, 7, discord_id=99)
    assert resolve_identity(conn, users, 99) == 7


def test_no_link_gives_none(conn, users):
    assert resolve_identity(conn, users, 12345) is None


def test_claim_refuses_id_linked_elsewhere(conn, users):
    upsert_player(conn, 7, discord_id=1)
    assert claim_id(conn, users, 2, 7, True) == "taken"


def test_claim_refuses_id_linked_in_users(conn, users):
    assert claim_id(conn, users, 2, 8, True) == "taken"


def test_claim_allows_own_link(conn, users):
    assert claim_id(conn, users, 3, 8, False) == "ok"


def test_claim_unknown_when_open_registration_off(conn, users):
    assert claim_id(conn, users, 2, 555, False) == "unknown"


def test_claim_ok_for_member_list_id(conn, users):
    assert claim_id(conn, users, 2, 7, False) == "ok"


def test_claim_ok_for_any_id_when_open(conn, users):
    assert claim_id(conn, users, 2, 555, True) == "ok"


def test_name_from_player_sync_is_cached(monkeypatch, conn, users):
    monkeypatch.setattr(mp, "lookup_via_bot", fake_lookup({"nickname": "Phatty"}))
    assert asyncio.run(name_for(NO_SYNC, conn, users, 7)) == "Phatty"
    assert get_player(conn, 7)["nickname"] == "Phatty"


def test_stored_name_skips_lookup(monkeypatch, conn, users):
    monkeypatch.setattr(mp, "lookup_via_bot", fake_lookup({"nickname": "Other"}))
    assert asyncio.run(name_for(NO_SYNC, conn, users, 6)) == "Alice"


def test_placeholder_counts_as_no_name(conn, users):
    assert asyncio.run(name_for(NO_SYNC, conn, users, 7)) is None


def test_unknown_player_without_sync_has_no_name(conn, users):
    assert asyncio.run(name_for(NO_SYNC, conn, users, 555)) is None


def test_typed_name_fixes_member_placeholder(conn, users):
    save_typed_name(conn, users, 7, "Phatty")
    assert users_nickname(users, 7) == "Phatty"
    assert get_player(conn, 7)["nickname"] == "Phatty"


def test_typed_name_never_touches_real_member_name(conn, users):
    save_typed_name(conn, users, 6, "Other")
    assert users_nickname(users, 6) == "Alice"


class FakeResponse:
    def __init__(self):
        self.sent, self.modal = None, None

    async def send_message(self, view=None, ephemeral=False):
        self.sent = SimpleNamespace(view=view, text=v2_text(view).split("\n", 1)[1], ephemeral=ephemeral)

    async def send_modal(self, modal):
        self.modal = modal


def fake_interaction(user_id=3):
    return SimpleNamespace(user=SimpleNamespace(id=user_id), guild=SimpleNamespace(id=GUILD), message=None, response=FakeResponse())


def make_flow(conn, users, reached):
    async def next_step(interaction, fid):
        reached.append(fid)
    return mp.IdentityFlow(NO_SYNC, conn, users, GUILD, next_step)


def run_flow(conn, users, action):
    reached = []

    async def scenario():
        flow = make_flow(conn, users, reached)
        return await action(flow)
    return asyncio.run(scenario()), reached


@pytest.mark.parametrize("text, message", [("²", mp.ID_NOT_A_NUMBER), ("1" * 19, mp.ID_TOO_LONG),
                                           ("12a", mp.ID_NOT_A_NUMBER), ("", mp.ID_NOT_A_NUMBER),
                                           ("١٢", mp.ID_NOT_A_NUMBER)])
def test_bad_player_id_gets_its_message_and_retry_keeps_the_rest(conn, users, text, message):
    interaction = fake_interaction()
    run_flow(conn, users, lambda flow: flow.signup_entered(interaction, text, "SiR", "Phatty"))
    assert interaction.response.sent.text == message
    assert get_player(conn, 7) is None
    retry = fake_interaction()
    asyncio.run(v2_button(interaction.response.sent.view, "Try again").callback(retry))
    modal = retry.response.modal
    assert modal.tag_input.default == "SiR" and modal.name_input.default == "Phatty"


def test_player_id_of_max_length_is_accepted(conn, users):
    interaction = fake_interaction()
    run_flow(conn, users, lambda flow: flow.signup_entered(interaction, "9" * MAX_ID_DIGITS, "SiR", "Phatty"))
    assert interaction.response.sent.text == mp.ID_UNKNOWN
    retry = fake_interaction()
    asyncio.run(v2_button(interaction.response.sent.view, "Try again").callback(retry))
    modal = retry.response.modal
    assert modal.player_id.default == "9" * MAX_ID_DIGITS and modal.name_input.default == "Phatty"


def test_first_sign_up_asks_id_tag_and_name_in_one_pop_up(conn, users):
    interaction = fake_interaction(user_id=2)
    run_flow(conn, users, lambda flow: flow.start(interaction))
    modal = interaction.response.modal
    assert isinstance(modal, mp.SignupModal)
    assert [item.text for item in modal.children] == ["Player ID", "Alliance tag", "In-game name"]
    assert not modal.name_input.required


def test_first_sign_up_links_saves_and_goes_straight_on(conn, users):
    interaction = fake_interaction(user_id=2)
    _, reached = run_flow(conn, users, lambda flow: flow.signup_entered(interaction, " 7 ", "[SiR]", "Phatty"))
    assert reached == [7] and interaction.response.sent is None
    player = get_player(conn, 7)
    assert (player["discord_id"], player["alliance_tag"], player["nickname"]) == (2, "SiR", "Phatty")


def test_first_sign_up_without_a_name_the_bot_lacks_asks_again(conn, users):
    interaction = fake_interaction(user_id=2)
    _, reached = run_flow(conn, users, lambda flow: flow.signup_entered(interaction, "7", "SiR", ""))
    assert reached == [] and interaction.response.sent.text == mp.NAME_MISSING
    assert get_player(conn, 7) is None


def test_first_sign_up_keeps_the_name_the_bot_already_knows(conn, users):
    users.execute("INSERT INTO users VALUES (9, 'Carol', '5', NULL)")
    interaction = fake_interaction(user_id=2)
    _, reached = run_flow(conn, users, lambda flow: flow.signup_entered(interaction, "9", "SiR", "Typo"))
    assert reached == [9] and get_player(conn, 9)["nickname"] is None


def test_first_sign_up_refuses_an_id_linked_elsewhere(conn, users):
    interaction = fake_interaction(user_id=2)
    _, reached = run_flow(conn, users, lambda flow: flow.signup_entered(interaction, "6", "SiR", ""))
    assert reached == [] and interaction.response.sent.text == mp.ID_TAKEN


def test_returning_player_with_tag_and_name_gets_no_pop_up(conn, users):
    upsert_player(conn, 8, alliance_tag="SiR")
    interaction = fake_interaction(user_id=3)
    _, reached = run_flow(conn, users, lambda flow: flow.start(interaction))
    assert reached == [8] and interaction.response.modal is None


def test_returning_player_without_a_tag_is_asked_only_for_the_tag(conn, users):
    interaction = fake_interaction(user_id=3)
    _, reached = run_flow(conn, users, lambda flow: flow.start(interaction))
    modal = interaction.response.modal
    assert reached == [] and isinstance(modal, mp.TagModal) and modal.name_input is None


def test_id_only_on_the_signup_list_is_unknown_with_registration_off(conn, users):
    upsert_player(conn, 555, nickname="Listed")
    assert claim_id(conn, users, 2, 555, False) == "unknown"


def test_id_a_leader_added_stays_known_with_registration_off(conn, users):
    upsert_player(conn, 555, nickname="Guest", added_by_leader=True)
    upsert_player(conn, 555, alliance_tag="SiR")
    assert claim_id(conn, users, 2, 555, False) == "ok"


def test_linked_player_who_left_the_alliance_is_stopped(conn, users):
    upsert_player(conn, 555, alliance_tag="SiR", discord_id=4)
    interaction = fake_interaction(user_id=4)
    _, reached = run_flow(conn, users, lambda flow: flow.start(interaction))
    assert reached == [] and interaction.response.sent.text == mp.NO_LONGER_MEMBER


def test_linked_player_who_left_can_still_sign_up_with_open_registration(conn, users):
    from cogs.minister_signup import set_setting
    set_setting(conn, GUILD, "open_registration", "1")
    upsert_player(conn, 555, nickname="Guest", alliance_tag="SiR", discord_id=4)
    interaction = fake_interaction(user_id=4)
    _, reached = run_flow(conn, users, lambda flow: flow.start(interaction))
    assert reached == [555]


def test_blank_name_is_refused_and_retry_keeps_tag(conn, users):
    interaction = fake_interaction()
    _, reached = run_flow(conn, users, lambda flow: flow.details_entered(interaction, 7, "SiR", ""))
    assert reached == [] and get_player(conn, 7) is None
    assert interaction.response.sent.text == mp.NAME_MISSING
    retry = fake_interaction()
    asyncio.run(v2_button(interaction.response.sent.view, "Try again").callback(retry))
    modal = retry.response.modal
    assert modal.name_input is not None and modal.tag_input.default == "SiR"


def test_invalid_tag_retry_keeps_typed_name_and_tag(conn, users):
    interaction = fake_interaction()
    _, reached = run_flow(conn, users, lambda flow: flow.details_entered(interaction, 7, "ab", "Phatty"))
    assert reached == [] and get_player(conn, 7) is None
    assert interaction.response.sent.text == mp.TAG_INVALID
    retry = fake_interaction()
    asyncio.run(v2_button(interaction.response.sent.view, "Try again").callback(retry))
    modal = retry.response.modal
    assert modal.name_input.default == "Phatty" and modal.tag_input.default == "ab"


def test_slow_lookup_falls_back_to_asking_for_the_name(monkeypatch, conn, users):
    async def slow_lookup(bot, fid):
        await asyncio.sleep(5)
    monkeypatch.setattr(mp, "lookup_via_bot", slow_lookup)
    monkeypatch.setattr(mp, "LOOKUP_WAIT_SECONDS", 0.05)
    upsert_player(conn, 7, alliance_tag="SiR", discord_id=3)
    interaction = fake_interaction(user_id=3)
    run_flow(conn, users, lambda flow: flow.start(interaction))
    assert interaction.response.modal.name_input is not None



def test_moved_link_takes_access_from_the_old_account(conn, users):
    from cogs.minister_slots import move_link
    move_link(conn, 6, 42)
    assert resolve_identity(conn, users, 99) is None
    assert resolve_identity(conn, users, 42) == 6
    assert claim_id(conn, users, 42, 6, False) == "ok"
    assert claim_id(conn, users, 99, 6, False) == "taken"
