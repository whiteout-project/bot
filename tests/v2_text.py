"""Reads and finds things in a v2 message that was not sent anywhere."""
import asyncio
from types import SimpleNamespace

import discord
from discord.ui.select import BaseSelect


def v2_text(layout) -> str:
    return "\n".join(item.content for item in layout.walk_children() if isinstance(item, discord.ui.TextDisplay))


def v2_labels(layout) -> list[str]:
    """The labels of all buttons, in order."""
    return [item.label for item in layout.walk_children() if isinstance(item, discord.ui.Button)]


def v2_button(layout, label: str) -> discord.ui.Button:
    """A button by its label, or the button beside an entry by the entry's name."""
    for item in layout.walk_children():
        if isinstance(item, discord.ui.Section) and f"**{label}**" in item.children[0].content:
            return item.accessory
        if isinstance(item, discord.ui.Button) and item.label == label:
            return item
    raise AssertionError(f"no button {label!r} in:\n{v2_text(layout)}")


def v2_select(layout, placeholder: str) -> discord.ui.Select:
    """A dropdown by its grey text."""
    return next(item for item in layout.walk_children() if getattr(item, "placeholder", None) == placeholder)


class Click:
    """A fake interaction that keeps what the bot answered. `view` is the last screen it showed."""

    def __init__(self, *values, user_id: int = 1, guild_id: int = 1, private: bool = True):
        self.user = SimpleNamespace(id=user_id, display_name="Admin", roles=[], avatar=None, mention=f"<@{user_id}>")
        self.guild_id = guild_id
        self.guild = SimpleNamespace(id=guild_id, name="Test Server", get_channel=lambda channel_id: None,
                                     get_channel_or_thread=lambda channel_id: None, get_role=lambda role_id: None)
        self.message = SimpleNamespace(flags=SimpleNamespace(ephemeral=private))
        self.data = {"values": list(values)}
        self.response = self.followup = self
        self.view = self.modal = None
        self.told, self.calls = [], []

    def is_done(self) -> bool:
        return bool(self.calls)

    async def defer(self, **_):
        self.calls.append("defer")

    async def edit_message(self, view=None, **_):
        self.calls.append("edit")
        self.view = view

    edit_original_response = edit_message

    async def send_message(self, content=None, view=None, **_):
        self.calls.append("send")
        self.view = view or self.view
        if content:
            self.told.append(content)

    send = send_message

    async def send_modal(self, modal):
        self.calls.append("modal")
        self.modal = modal

    @property
    def text(self) -> str:
        return v2_text(self.view)

    @property
    def labels(self) -> list[str]:
        return v2_labels(self.view)

    def press(self, label: str, **who) -> "Click":
        """Presses a button on the screen this click showed."""
        return press(self.view, label, **who)

    def pick(self, placeholder: str, *values, **who) -> "Click":
        return pick(self.view, placeholder, *values, **who)

    def submit(self, *values, **who) -> "Click":
        """Fills in the form this click opened, field by field, and sends it."""
        inputs = [item for item in self.modal.walk_children()
                  if isinstance(item, (discord.ui.TextInput, BaseSelect))]
        for item, value in zip(inputs, values, strict=True):
            if isinstance(item, discord.ui.TextInput):
                item._value = value
            else:
                item._values = [value]
        click = Click(**who)
        asyncio.run(self.modal.on_submit(click))
        return click


def press(layout, label: str, **who) -> Click:
    return _run(v2_button(layout, label), Click(**who))


def pick(layout, placeholder: str, *values, **who) -> Click:
    menu = v2_select(layout, placeholder)
    menu._values = list(values)
    return _run(menu, Click(*values, **who))


def _run(item, click: Click) -> Click:
    async def go():
        if await item.view.interaction_check(click):
            await item.callback(click)
    asyncio.run(go())
    return click
