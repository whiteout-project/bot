"""Runs the real WOS cogs inside SimCord's in-memory Discord."""
from __future__ import annotations

import ast
import re
import sqlite3
import sys
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass, field
from pathlib import Path

import discord
from discord.ext import commands

import simcord

REPO = Path(__file__).resolve().parents[2]
MAIN_SOURCE = (REPO / "main.py").read_text(encoding="utf-8")

MAX_COMPONENTS, MAX_CHARACTERS = 40, 4000
WAY_OUT_LABELS = ("Back", "Main Menu")
SETTINGS_TITLE = "Settings Menu"
ALLIANCE_ID = 1
MEMBERS = [(10001, "Frosty", 30), (10002, "Glacier", 25), (10003, "Blizzard", 18)]


def production_cogs() -> list[str]:
    match = re.search(r"cogs\s*=\s*(\[[^\]]*\])", MAIN_SOURCE)
    return ast.literal_eval(match.group(1))


def _main_node(predicate):
    return next(n for n in ast.walk(ast.parse(MAIN_SOURCE)) if predicate(n))


def build_schema() -> None:
    """Runs main.py's own create_tables() against db/ in the current folder."""
    databases = ast.literal_eval(_main_node(
        lambda n: isinstance(n, ast.Assign) and getattr(n.targets[0], "id", None) == "databases").value)
    functions = {n.name: n for n in ast.walk(ast.parse(MAIN_SOURCE)) if isinstance(n, ast.FunctionDef)}
    create_tables = functions["create_tables"]
    # main.py helpers create_tables calls (e.g. data cleanups) come along with it.
    called = {n.func.id for n in ast.walk(create_tables)
              if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in functions}
    body = [functions[name] for name in sorted(called - {"create_tables"})] + [create_tables]
    Path("db").mkdir(exist_ok=True)
    connections = {name: sqlite3.connect(path) for name, path in databases.items()}
    namespace = {"sqlite3": sqlite3, "connections": connections}
    exec(compile(ast.Module(body=body, type_ignores=[]), "main.py", "exec"), namespace)
    try:
        namespace["create_tables"]()
    finally:
        for conn in connections.values():
            conn.close()


def seed_alliance(guild_id: int) -> None:
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.execute("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (?, ?, ?)",
                   (ALLIANCE_ID, "Test Alliance", guild_id))
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.executemany("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (?, ?, ?, 1, ?)",
                       [(fid, name, level, str(ALLIANCE_ID)) for fid, name, level in MEMBERS])


def seed_big_server(guild_id: int) -> None:
    """30 alliances of 100 members with names as long as the game allows, to test Discord's limits."""
    names = [(100 + n, f"Alliance {n:02d} With A Long Name"[:32], guild_id) for n in range(30)]
    members = [(20000 + a * 100 + n, f"Player{a:02d}{n:02d}LongName", 30, str(alliance))
               for a, (alliance, _, _) in enumerate(names) for n in range(100)]
    with closing(sqlite3.connect("db/alliance.sqlite")) as db, db:
        db.executemany("INSERT INTO alliance_list (alliance_id, name, discord_server_id) VALUES (?, ?, ?)", names)
    with closing(sqlite3.connect("db/users.sqlite")) as db, db:
        db.executemany("INSERT INTO users (fid, nickname, furnace_lv, kid, alliance) VALUES (?, ?, ?, 1, ?)", members)


@dataclass
class Sim:
    env: simcord.Env
    bot: commands.Bot
    guild: simcord.GuildHandle
    channel: simcord.ChannelHandle
    users: dict[str, simcord.MemberActor] = field(default_factory=dict)
    logged_errors: list[str] = field(default_factory=list)

    async def open_settings(self, user: str = "owner") -> discord.Message:
        """Opens /settings fresh. Earlier menus are dropped, as a user walking away would,
        because every live view slows SimCord's settle down."""
        self.drop_open_menus()
        result = await self.users[user].slash(self.channel, "settings")
        return result.response.message

    def drop_open_menus(self) -> None:
        store = self.bot._connection._view_store
        views = {item.view for items in store._views.values() for item in items.values()}
        for view in views:
            if view is not None and view.timeout is not None:
                view.stop()

    def current(self, message: discord.Message) -> discord.Message:
        stored = self.env.backend.get_message(message.channel.id, message.id)
        return simcord.results.to_discord_message(self.env, stored)

    async def click(self, message: discord.Message, label: str, user: str = "owner") -> Click:
        """Clicks a button by its label, or the button beside an entry by the entry's name."""
        if label in entries(message):
            return await self.click_setting(message, label, user)
        return await self._interact(self.users[user].click(message, label=label))

    async def click_setting(self, message: discord.Message, name: str, user: str = "owner") -> Click:
        """Clicks the button beside a setting on a v2 screen."""
        custom_id = setting_button(message, name).custom_id
        return await self._interact(self.users[user].click(message, custom_id=custom_id))

    async def select(self, message: discord.Message, placeholder: str, option: str, user: str = "owner") -> Click:
        menu = next(item for row in rows(message) for item in row.children
                    if getattr(item, "placeholder", None) == placeholder)
        value = next(o.value for o in menu.options if o.label == option)
        return await self._interact(self.users[user].select(message, [value], custom_id=menu.custom_id))

    async def walk(self, *steps: str, user: str = "owner") -> discord.Message:
        """Clicks through menus from /settings; each step is a button label or an entry's name."""
        message = await self.open_settings(user)
        for label in steps:
            click = await self.click(message, label, user=user)
            assert not click.problems(), (label, click.problems())
            message = click.screen[0]
        return message

    async def submit_modal(self, shown: Click, values_by_label: dict[str, str], user: str = "owner") -> Click:
        """Submits the modal as a user would: pre-filled values stay unless overridden."""
        from simcord.actors import _modal_components
        values = {c["custom_id"]: c["value"] for c in _modal_components(shown.result.modal) if c.get("value")}
        fields = modal_fields(shown)
        values.update({fields[label]: value for label, value in values_by_label.items()})
        return await self._interact(self.users[user].submit_modal(shown.result, values))

    async def _interact(self, action) -> Click:
        error_mark, log_mark = self.env.error_cursor, len(self.logged_errors)
        result = await action
        raised = list(self.env.errors_since(error_mark))
        self.env.errors  # reported per click, so SimCord must not re-raise them at shutdown
        return Click(result, raised, self.logged_errors[log_mark:])


@dataclass
class Click:
    result: simcord.InteractionResult
    raised: list[BaseException]
    logged: list[str]

    @property
    def screen(self) -> tuple[discord.Message, bool] | None:
        """The message the click left on screen and whether it is ephemeral; None for a modal."""
        if self.result.modal is not None:
            return None
        reply = self.result.followups[-1] if self.result.followups else self.result.response
        return (reply.message, reply.ephemeral) if reply else None

    def problems(self) -> list[str]:
        found = [f"raised {error!r}" for error in self.raised] + [f"logged {line}" for line in self.logged]
        if not self.result.acknowledged:
            return found + ["click was never answered (This interaction failed)"]
        if self.screen is None:
            return found
        message, ephemeral = self.screen
        return found + screen_problems(message, ephemeral)


def screen_problems(message: discord.Message, ephemeral: bool) -> list[str]:
    found = []
    if message.flags.components_v2:
        found += limit_problems(message)
    if message.embeds and message.content:
        found.append(f"text above the embed: {message.content[:60]!r}")
    if not ephemeral and not message.embeds and not message.flags.components_v2:
        found.append(f"public message without an embed: {message.content[:60]!r}")
    if (message.embeds or message.flags.components_v2) and not title(message):
        found.append("menu has no title")
    if ephemeral and way_out(message):
        found.append(f"ephemeral message has a {way_out(message)} button")
    if not ephemeral and not way_out(message) and not title(message).endswith(SETTINGS_TITLE):
        found.append(f"no Back or Main Menu on {title(message)!r}, the user is stranded")
    return found


def modal_fields(shown: Click) -> dict[str, str]:
    """Label -> custom_id of the fields in the modal a click opened."""
    from simcord.actors import _modal_components
    fields = {}
    for component in shown.result.modal.get("components") or []:
        wrapped = component.get("component")
        if wrapped is not None:
            fields[component["label"]] = wrapped["custom_id"]
        else:
            fields.update({c["label"]: c["custom_id"] for c in _modal_components({"components": [component]})})
    return fields


def _walk(components):
    for component in components:
        yield component
        yield from _walk(getattr(component, "children", []))
        accessory = getattr(component, "accessory", None)
        if accessory is not None:
            yield accessory


def limit_problems(message: discord.Message) -> list[str]:
    """Discord refuses a v2 message over these limits."""
    parts = list(_walk(message.components))
    characters = sum(len(p.content) for p in parts if isinstance(p, discord.TextDisplay))
    found = []
    if len(parts) > MAX_COMPONENTS:
        found.append(f"{len(parts)} components, the limit is {MAX_COMPONENTS}")
    if characters > MAX_CHARACTERS:
        found.append(f"{characters} characters, the limit is {MAX_CHARACTERS}")
    return found


def rows(message: discord.Message) -> list[discord.ActionRow]:
    """The button and dropdown rows, whether the menu is v2 or an embed."""
    return [part for part in _walk(message.components) if isinstance(part, discord.ActionRow)]


def text(message: discord.Message) -> str:
    """Everything a v2 menu says."""
    return "\n".join(p.content for p in _walk(message.components) if isinstance(p, discord.TextDisplay))


def setting_button(message: discord.Message, name: str) -> discord.Button:
    """The button beside a setting on a v2 screen."""
    return next(part.accessory for part in _walk(message.components)
                if isinstance(part, discord.SectionComponent) and f"**{name}**" in part.children[0].content)


def entries(message: discord.Message, *, enabled_only: bool = False) -> list[str]:
    """The names of a v2 screen's rows that have a button beside them."""
    return [re.search(r"\*\*(.+?)\*\*", part.children[0].content).group(1) for part in _walk(message.components)
            if isinstance(part, discord.SectionComponent) and isinstance(part.accessory, discord.Button)
            and not (enabled_only and part.accessory.disabled)]


def clickable(message: discord.Message) -> list[str]:
    """Everything a user can click, by the name Sim.click takes."""
    beside = {id(part.accessory) for part in _walk(message.components) if isinstance(part, discord.SectionComponent)}
    return entries(message, enabled_only=True) + [
        part.label for part in _walk(message.components)
        if getattr(part, "label", None) and not part.disabled and id(part) not in beside]


def labels(message: discord.Message, *, enabled_only: bool = False) -> list[str]:
    return [part.label for part in _walk(message.components)
            if getattr(part, "label", None) and not (enabled_only and part.disabled)]


def way_out(message: discord.Message) -> str | None:
    return next((label for label in labels(message) if label in WAY_OUT_LABELS), None)


def title(message: discord.Message) -> str:
    if message.flags.components_v2:
        return next((line[3:] for line in text(message).splitlines() if line.startswith("## ")), "")
    return message.embeds[0].title or "" if message.embeds else ""


def grant_bot_administrator(env: simcord.Env, guild: simcord.GuildHandle, bot: commands.Bot) -> None:
    """The bot runs without the members intent, so admin rights go on its managed role.
    SimCord has no public API for this; env.backend is internal."""
    role = guild.roles[bot.user.name]
    env.backend.edit_role(guild.id, role.id, {"permissions": discord.Permissions(administrator=True).value})


def seed_admins(sim: Sim, scenario: str) -> None:
    from cogs.permission_handler import PermissionManager, TIER_GLOBAL, TIER_OWNER, TIER_SERVER, TIER_ALLIANCE
    tiers = {"owner": TIER_OWNER, "global": TIER_GLOBAL, "server": TIER_SERVER}
    if scenario == "populated":
        tiers["alliance"] = TIER_ALLIANCE
    for name, tier in tiers.items():
        sim.users[name] = sim.guild.add_member(sim.env.create_user(f"{name}-admin"))
        alliances = [ALLIANCE_ID] if tier == TIER_ALLIANCE else None
        PermissionManager.add_admin(sim.users[name].id, tier=tier, alliance_ids=alliances)
    sim.users["member"] = sim.guild.add_member(sim.env.create_user("plain-member"))


def keep_private_messages_private(env: simcord.Env) -> None:
    """Discord lets an edit change only the embed-suppression and v2 flags. SimCord replaces them all, which
    turns a private menu public as soon as it becomes v2."""
    backend, edit = env.backend, env.backend.edit_message

    def edit_message(channel_id, message_id, fields, *args, **kwargs):
        if fields.get("flags") is not None:
            old = backend.get_message(channel_id, message_id).flags
            fields = {**fields, "flags": int(fields["flags"]) | (old & discord.MessageFlags.ephemeral.flag)}
        return edit(channel_id, message_id, fields, *args, **kwargs)

    backend.edit_message = edit_message


def _forget_cogs() -> None:
    for name in [m for m in sys.modules if m == "cogs" or m.startswith("cogs.")]:
        del sys.modules[name]


def never_look_up_releases(bot: commands.Bot) -> None:
    async def up_to_date():
        return "v3.0.0", "v3.0.0", [], False, "v2.4.0"

    bot.get_cog("BotOperations").check_for_updates = up_to_date


@asynccontextmanager
async def running(scenario: str = "populated", *, bot_admin: bool = True):
    """A fresh bot with every production cog, in the current folder's db/."""
    build_schema()
    intents = discord.Intents.default()
    intents.message_content = True
    bot = commands.Bot(command_prefix="/", intents=intents)
    try:
        async with simcord.run(bot) as env:
            keep_private_messages_private(env)
            for cog in production_cogs():
                await bot.load_extension(f"cogs.{cog}")
            never_look_up_releases(bot)
            await bot.tree.sync()
            guild = env.create_guild("WOS Test")
            sim = Sim(env, bot, guild, guild.create_text_channel("general"))
            if bot_admin:
                grant_bot_administrator(env, guild, bot)
            if scenario != "empty":
                seed_alliance(guild.id)
            if scenario == "big":
                seed_big_server(guild.id)
            seed_admins(sim, scenario)
            await env.settle()
            yield sim
            for extension in list(bot.extensions):
                await bot.unload_extension(extension)
    finally:
        _forget_cogs()
