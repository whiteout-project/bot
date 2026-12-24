"""Alliance registration flow. /register links an in-game ID to a Discord account (multi-FID, cross-server). /unregister detaches one of your own."""
import discord
from discord.ext import commands
import sqlite3
import asyncio
import logging
from contextlib import closing
from datetime import datetime, timezone
from .pimp_my_bot import theme, menu_timeout, ConfirmView
from .alliance import check_alliance_state
from .db_helpers import alliance_name_of
from .gift_state_resolver import _put_setting, _setting, get_alliance_kid
from .bot_level_mapping import parse_furnace_level, parse_state
from .alliance_member_edit import api_state_refusal, apply_member_edit
from .alliance_api_sync import look_up_new_member, store_new_member
from .alliance_member_operations import transfer_members

logger = logging.getLogger('alliance')


MOVES_SETTING = 'allow_alliance_moves'


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


# ── Moving yourself to another alliance (/register and ID channels) ────────

def moves_allowed() -> bool:
    try:
        return _setting(MOVES_SETTING) == '1'
    except sqlite3.Error as e:
        logger.error(f"Error reading the alliance moves setting: {e}")
        return False


def set_moves_allowed(allowed: bool) -> None:
    _put_setting(MOVES_SETTING, '1' if allowed else '0')


async def _refuse(interaction: discord.Interaction, text: str):
    await interaction.response.send_message(f"{theme.deniedIcon} {text}", ephemeral=True)


async def _is_for(interaction: discord.Interaction, user_id: int) -> bool:
    """True when `user_id` pressed the button; anyone else is told that the prompt isn't theirs."""
    if interaction.user.id == user_id:
        return True
    await _refuse(interaction, "This prompt is for someone else.")
    return False


def _member_row(fid: int):
    with closing(sqlite3.connect("db/users.sqlite", timeout=30.0)) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute("SELECT fid, nickname, kid, alliance, discord_id FROM users WHERE fid = ?",
                            (fid,)).fetchone()


def _alliance_of(member) -> tuple:
    """(id, name) of a member's alliance. The name is None without one, or when it was deleted."""
    alliance_id = int(member['alliance']) if member['alliance'] else None
    return alliance_id, alliance_name_of(alliance_id)


def current_alliance_text(fid: int, target_id: int) -> str:
    """Names the alliance an ID is really in, or '' when that is the target already."""
    source_id, source_name = _alliance_of(_member_row(fid))
    if source_id == target_id:
        return ""
    if source_name is None:
        return "It isn't in an alliance."
    return f"It's in **{source_name}**, not **{alliance_name_of(target_id)}**."


def _move_refusal(member, user_id: int, target) -> "str | None":
    if not moves_allowed():
        return "To move it, ask an alliance admin."
    if member['discord_id'] is not None and member['discord_id'] != user_id:
        return "It's linked to a different Discord user, so you can't move it."
    lock_reason = check_alliance_state(target[0], member['kid'])
    return f"It can't move to **{target[1]}**. {lock_reason}" if lock_reason else None


def move_prompt(bot, fid: int, user_id: int, target_id: int, delete_after=None):
    """(text, view) for an ID used with another alliance than its own. No view means it can't move."""
    text = current_alliance_text(fid, target_id)
    if not text:
        return "", None
    member, target = _member_row(fid), (target_id, alliance_name_of(target_id))
    refusal = _move_refusal(member, user_id, target)
    if refusal:
        return f"{text} {refusal}", None
    view = AllianceMoveConfirmView(bot, fid, user_id, _alliance_of(member), target, delete_after)
    return f"{text}\nMove it to **{target[1]}**?", view


class AllianceRegistration(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.conn_users = sqlite3.connect("db/users.sqlite", timeout=30.0, check_same_thread=False)
        self.c_users = self.conn_users.cursor()

    async def cog_unload(self):
        self.conn_users.close()

    # ── Registration state helpers ─────────────────────────────────────────

    def _get_user_row(self, fid: int):
        """(discord_id, discord_server_id) of a stored player, or None."""
        return self.c_users.execute(
            "SELECT discord_id, discord_server_id FROM users WHERE fid = ?", (fid,)).fetchone()

    def _linked_fids_for(self, discord_id: int) -> list:
        """(fid, nickname) of every player this Discord user owns, across all servers."""
        return self.c_users.execute(
            "SELECT fid, nickname FROM users WHERE discord_id = ? ORDER BY nickname COLLATE NOCASE",
            (discord_id,)).fetchall()

    def set_registration_enabled(self, enabled: bool) -> None:
        """Persist the global self-registration toggle to settings.sqlite."""
        try:
            with closing(sqlite3.connect("db/settings.sqlite")) as conn, conn:
                conn.execute("CREATE TABLE IF NOT EXISTS register_settings (enabled BOOLEAN)")
                if not conn.execute("UPDATE register_settings SET enabled = ? WHERE rowid = 1", (enabled,)).rowcount:
                    conn.execute("INSERT INTO register_settings VALUES (?)", (enabled,))
        except Exception as e:
            logger.error(f"Error updating register settings: {e}")
            print(f"Error updating register settings: {e}")

    def is_registration_enabled(self) -> bool:
        """Check if registration is enabled in the settings database."""
        try:
            with closing(sqlite3.connect("db/settings.sqlite")) as conn:
                if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='register_settings'").fetchone():
                    return False
                row = conn.execute("SELECT enabled FROM register_settings WHERE rowid = 1").fetchone()
                return bool(row and row[0])

        except Exception as e:
            logger.error(f"Error checking registration status: {e}")
            print(f"Error checking registration status: {e}")
            return False

    async def alliance_autocomplete(self, interaction: discord.Interaction, current: str):
        def _read():
            with closing(sqlite3.connect("db/alliance.sqlite", timeout=30.0)) as conn:
                return conn.execute("SELECT alliance_id, name FROM alliance_list").fetchall()
        alliances = await asyncio.to_thread(_read)

        return [
            discord.app_commands.Choice(name=name, value=alliance_id)
            for alliance_id, name in alliances if current.lower() in name.lower()
        ][:25]

    # ── DB writes ──────────────────────────────────────────────────────────

    def _write_users(self, sql: str, params: tuple):
        # Roll back on failure: this connection lives as long as the cog and would hold the lock.
        try:
            self.c_users.execute(sql, params)
            self.conn_users.commit()
        except sqlite3.Error:
            self.conn_users.rollback()
            raise

    def _insert_new_user(self, fid: int, user_data: dict, alliance: int,
                         discord_id: int, server_id: int):
        self._write_users(
            "INSERT INTO users (fid, nickname, furnace_lv, kid, "
            "alliance, discord_id, discord_server_id, discord_id_updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (fid, user_data["nickname"], user_data["stove_lv"], user_data["kid"],
             alliance, discord_id, server_id, _now_iso()),
        )

    def _attach_discord_to_existing(self, fid: int, discord_id: int, server_id: int):
        self._write_users(
            "UPDATE users SET discord_id = ?, discord_server_id = ?, "
            "discord_id_updated_at = ? WHERE fid = ?",
            (discord_id, server_id, _now_iso(), fid),
        )

    def _move_registration_to_server(self, fid: int, new_server_id: int):
        self._write_users(
            "UPDATE users SET discord_server_id = ?, discord_id_updated_at = ? "
            "WHERE fid = ?",
            (new_server_id, _now_iso(), fid),
        )

    def _detach_discord(self, fid: int):
        self._write_users(
            "UPDATE users SET discord_id = NULL, discord_server_id = NULL, "
            "discord_id_updated_at = ? WHERE fid = ?",
            (_now_iso(), fid),
        )

    # ── /register ──────────────────────────────────────────────────────────

    @discord.app_commands.command(
        name="register",
        description="Link your in-game ID to your Discord account. Multiple IDs supported.",
    )
    @discord.app_commands.describe(
        fid="Your In-Game ID",
        alliance="Your Alliance Name",
        state="Your state number. Only needed if your alliance spans several states",
        name="Your in-game name (optional)",
        level="Your furnace level, like 30 or FC 10 (optional)",
    )
    @discord.app_commands.rename(fid="id")
    @discord.app_commands.autocomplete(alliance=alliance_autocomplete)
    async def register(self, interaction: discord.Interaction, fid: int, alliance: int,
                       state: "int | None" = None, name: "str | None" = None,
                       level: "str | None" = None):
        if not self.is_registration_enabled():
            await _refuse(interaction, "Registration is currently disabled.")
            return

        furnace_lv = parse_furnace_level(level) if level is not None else None
        if level is not None and furnace_lv is None:
            await _refuse(interaction, f"`{level}` isn't a furnace level. Try something like `30` or `FC 10`.")
            return

        # Autocomplete is only a suggestion UI - users can submit any integer.
        if alliance_name_of(alliance) is None:
            await _refuse(interaction, "That alliance doesn't exist. Pick one from the suggestions.")
            return

        existing = self._get_user_row(fid)
        if existing is None:
            await self._register_new(interaction, fid, alliance, state, name, furnace_lv)
            return
        owner_id, server_id = existing
        if owner_id is None:
            self._attach_discord_to_existing(fid, interaction.user.id, interaction.guild_id)
            if name or furnace_lv:
                await asyncio.to_thread(apply_member_edit, fid, nickname=name, furnace_lv=furnace_lv)
            await self._send_register_success(interaction, fid, "Linked", alliance)
        elif owner_id != interaction.user.id:
            await _refuse(interaction, "This ID is already registered to another Discord user. "
                                       "Contact an admin if this needs to be fixed.")
        elif server_id == interaction.guild_id:
            await self._update_own(interaction, fid, alliance, name, furnace_lv)
        else:
            await interaction.response.send_message(
                f"{theme.infoIcon} ID `{fid}` is currently registered on "
                f"**{self._server_name_or_id(server_id, interaction)}**. "
                f"{current_alliance_text(fid, alliance)}\n"
                f"Move the registration here ({self._server_name_or_id(interaction.guild_id, interaction)})?",
                view=_MoveServerView(self, fid, interaction.user.id, interaction.guild_id, alliance), ephemeral=True)

    async def _update_own(self, interaction: discord.Interaction, fid: int, alliance: int, name, furnace_lv):
        """/register for an ID that is already the caller's on this server."""
        changed = []
        if name or furnace_lv:
            changed = await asyncio.to_thread(apply_member_edit, fid, nickname=name, furnace_lv=furnace_lv)
        text, view = move_prompt(self.bot, fid, interaction.user.id, alliance)
        notes = [f"Updated your {' and '.join(changed)}."] if changed else []
        notes += [text] if text else []
        note = " ".join(notes) or "Nothing to change."
        await self._send_with_prompt(
            interaction, f"{theme.verifiedIcon} ID `{fid}` is already registered to you here. {note}", view)

    async def _register_new(self, interaction: discord.Interaction, fid: int, alliance: int, state, name, furnace_lv):
        # The API lookup and the state probe are slow, so defer first.
        await interaction.response.defer(ephemeral=True)
        typed_kid = parse_state(state) if state is not None else None
        if state is not None and typed_kid is None:
            await interaction.followup.send(
                f"{theme.deniedIcon} `{state}` isn't a state number. "
                f"Enter digits only, like `911`.", ephemeral=True)
            return
        member = await look_up_new_member(self.bot, fid, alliance, name, furnace_lv, probe=typed_kid is None)
        kid = member.kid if member.kid is not None else typed_kid
        if kid is None and await asyncio.to_thread(get_alliance_kid, alliance) is None:
            # No home state to inherit or confirm against, so we can't work it out.
            await interaction.followup.send(
                f"{theme.infoIcon} This alliance has members in several states, so "
                f"we can't tell which one you're in. Run `/register` again and fill in "
                f"the **state** option with your state number.", ephemeral=True)
            return

        state_error = api_state_refusal(check_alliance_state(alliance, kid), member.kid, typed_kid)
        if state_error:
            await interaction.followup.send(f"{theme.deniedIcon} {state_error}", ephemeral=True)
            return

        user_data = {"nickname": member.nickname, "stove_lv": member.furnace_lv, "kid": kid}
        self._insert_new_user(fid, user_data, alliance, interaction.user.id, interaction.guild_id)
        await store_new_member(member, fid)
        await self._send_register_success(interaction, fid, "Registered")

    async def _send_register_success(self, interaction: discord.Interaction, fid: int, verb: str,
                                     alliance: "int | None" = None):
        msg = f"{theme.verifiedIcon} {verb} ID `{fid}` to your Discord account."
        linked = self._linked_fids_for(interaction.user.id)
        if len(linked) > 1:
            msg += f"\n\nYou now have **{len(linked)} characters** linked:\n{_character_lines(linked)}"
        text, view = move_prompt(self.bot, fid, interaction.user.id, alliance) if alliance is not None else ("", None)
        if text:
            msg += f"\n\n{theme.infoIcon} About ID `{fid}`: {text}"
        # Called from both the deferred (new-user) and non-deferred (attach) paths.
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await self._send_with_prompt(interaction, msg, view)

    async def _send_with_prompt(self, interaction: discord.Interaction, text: str, view=None):
        if view is None:
            await interaction.response.send_message(text, ephemeral=True)
            return
        await interaction.response.send_message(text, view=view, ephemeral=True)
        view.message = await interaction.original_response()

    def _server_name_or_id(self, server_id, interaction):
        if server_id is None:
            return "(no server)"
        guild = self.bot.get_guild(server_id)
        if guild is None and interaction.guild and interaction.guild.id == server_id:
            guild = interaction.guild
        return guild.name if guild else f"server `{server_id}`"

    # ── /unregister ────────────────────────────────────────────────────────

    async def unregister_autocomplete(self, interaction: discord.Interaction, current: str):
        cur = current.lower()
        return [discord.app_commands.Choice(name=f"{nickname or '(unnamed)'} ({fid})"[:100], value=fid)
                for fid, nickname in self._linked_fids_for(interaction.user.id)
                if cur in str(fid) or cur in (nickname or "").lower()][:25]

    @discord.app_commands.command(
        name="unregister",
        description="Unlink one of your in-game IDs from your Discord account.",
    )
    @discord.app_commands.describe(fid="The in-game ID to unlink")
    @discord.app_commands.rename(fid="id")
    @discord.app_commands.autocomplete(fid=unregister_autocomplete)
    async def unregister(self, interaction: discord.Interaction, fid: int):
        existing = self._get_user_row(fid)
        if not existing:
            await _refuse(interaction, f"ID `{fid}` is not in the database.")
            return
        if existing[0] is None:
            await _refuse(interaction, f"ID `{fid}` is not linked to any Discord user.")
            return
        if existing[0] != interaction.user.id:
            await _refuse(interaction, f"ID `{fid}` is linked to a different Discord user. "
                                       f"Only the owner can unregister it (or an admin via the admin tools).")
            return

        self._detach_discord(fid)
        remaining = self._linked_fids_for(interaction.user.id)
        if remaining:
            extra = f"You still have **{len(remaining)} character(s)** linked:\n{_character_lines(remaining)}"
        else:
            extra = "You no longer have any characters linked."
        await interaction.response.send_message(
            f"{theme.verifiedIcon} Unlinked ID `{fid}` from your Discord account.\n\n{extra}", ephemeral=True)


def _character_lines(linked) -> str:
    return "\n".join(f"  {theme.fidIcon} `{fid}` — {nickname or '(unnamed)'}" for fid, nickname in linked)


class _MoveServerView(discord.ui.View):
    def __init__(self, cog: AllianceRegistration, fid: int, caller_id: int, new_server_id,
                 alliance: int):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.fid = fid
        self.caller_id = caller_id
        self.new_server_id = new_server_id
        self.alliance = alliance

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _is_for(interaction, self.caller_id)

    @discord.ui.button(label="Move here", style=discord.ButtonStyle.success,
                       emoji=f"{theme.verifiedIcon}")
    async def confirm(self, interaction: discord.Interaction, _button: discord.ui.Button):
        self.cog._move_registration_to_server(self.fid, self.new_server_id)
        for child in self.children:
            child.disabled = True
        text, prompt = move_prompt(self.cog.bot, self.fid, self.caller_id, self.alliance)
        await interaction.response.edit_message(
            content=f"{theme.verifiedIcon} ID `{self.fid}` is now registered here. {text}".rstrip(),
            view=prompt or self,
        )
        if prompt:
            prompt.message = await interaction.original_response()

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary,
                       emoji=f"{theme.backIcon}")
    async def cancel(self, interaction: discord.Interaction, _button: discord.ui.Button):
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(
            content=f"{theme.infoIcon} No change made. Registration remains on the original server.",
            view=self,
        )


class AllianceMoveConfirmView(ConfirmView):
    """Asks one player to confirm moving their ID. `delete_after` cleans up the reply in ID channels."""

    def __init__(self, bot, fid: int, user_id: int, source, target, delete_after=None):
        super().__init__("move confirmation")
        self.bot = bot
        self.fid = fid
        self.user_id = user_id
        self.source = source
        self.target = target
        self.delete_after = delete_after

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _is_for(interaction, self.user_id)

    async def on_timeout(self):
        if self.delete_after and self.message:
            await self.message.delete(delay=0)
        else:
            await super().on_timeout()

    @discord.ui.button(label="Move", style=discord.ButtonStyle.success, emoji=f"{theme.transferIcon}")
    async def confirm(self, interaction: discord.Interaction, _button: discord.ui.Button):
        self.stop()
        await interaction.response.defer()  # posting to both Activity Logs can take a while
        await self._finish(interaction, await self._move(interaction.user))

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, emoji=f"{theme.backIcon}")
    async def cancel(self, interaction: discord.Interaction, _button: discord.ui.Button):
        self.stop()
        await interaction.response.defer()
        await self._finish(interaction, f"{theme.infoIcon} ID `{self.fid}` wasn't moved.")

    async def _move(self, user) -> str:
        not_moved = f"{theme.deniedIcon} ID `{self.fid}` wasn't moved."
        member = _member_row(self.fid)
        if member is None or _alliance_of(member) != self.source or alliance_name_of(self.target[0]) is None:
            return f"{not_moved} Something changed after you were asked. Please try again."
        refusal = _move_refusal(member, self.user_id, self.target)
        if refusal:
            return f"{not_moved} {refusal}"
        source = (self.source[0], self.source[1] or "No alliance")
        _, _, moved, _ = await transfer_members(self.bot, user, [dict(member)], source, self.target,
                                                actor_label="Moved By")
        if not moved:
            return f"{not_moved} Please try again."
        return f"{theme.verifiedIcon} ID `{self.fid}` moved from **{source[1]}** to **{self.target[1]}**."

    async def _finish(self, interaction: discord.Interaction, text: str):
        await interaction.edit_original_response(content=text, view=None)
        if self.delete_after and self.message:
            await self.message.delete(delay=self.delete_after)


async def setup(bot):
    await bot.add_cog(AllianceRegistration(bot))
