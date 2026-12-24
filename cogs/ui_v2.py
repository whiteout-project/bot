"""Shared building blocks for Components v2 screens, so every v3 menu looks the same.

Discord allows 40 components and 4000 characters per message. A setting_row counts as 3 components.
"""
import discord

from .pimp_my_bot import (theme, check_interaction_user, confirm_timeout, menu_timeout, report_failed_click,
                          require_global_admin)

NO_PINGS = discord.AllowedMentions.none()  # names in v2 text would ping, embeds never did


def header(icon: str, title: str) -> discord.ui.TextDisplay:
    return discord.ui.TextDisplay(f"## {icon} {title}")


def subheader(title: str) -> discord.ui.TextDisplay:
    return discord.ui.TextDisplay(f"### {title}")


def text(content: str) -> discord.ui.TextDisplay:
    return discord.ui.TextDisplay(content)


def note(content: str) -> discord.ui.TextDisplay:
    """Small grey text."""
    return discord.ui.TextDisplay(f"-# {content}")


def listing(lines: list[str], more: str = "more", limit: int = 3000) -> discord.ui.TextDisplay:
    """One line per item. Ends with "…and 12 more" when the lines don't fit the limit."""
    kept, room = [], limit
    for line in lines:
        room -= len(line) + 1
        if room < 0:
            kept.append(f"-# …and {len(lines) - len(kept)} {more}")
            break
        kept.append(line)
    return discord.ui.TextDisplay("\n".join(kept))


def image(filename: str) -> discord.ui.MediaGallery:
    """A picture sent along with the message."""
    return discord.ui.MediaGallery(discord.MediaGalleryItem(f"attachment://{filename}"))


def separator() -> discord.ui.Separator:
    return discord.ui.Separator()


def row(*items: discord.ui.Item) -> discord.ui.ActionRow:
    """Up to 5 buttons side by side, or a single dropdown."""
    return discord.ui.ActionRow(*items)


def button(label: str, callback, *, style=discord.ButtonStyle.secondary, emoji=None,
           disabled: bool = False) -> discord.ui.Button:
    item = discord.ui.Button(label=label, style=style, emoji=emoji or None, disabled=disabled)
    if callback is not None:
        item.callback = callback
    return item


def select(placeholder: str, options: list[discord.SelectOption], callback, *, empty: str = "Nothing to pick",
           disabled: bool = False, **limits) -> discord.ui.ActionRow:
    """A dropdown on its own row, greyed out when it has no options."""
    item = discord.ui.Select(
        placeholder=placeholder if options else empty, disabled=disabled or not options,
        options=options or [discord.SelectOption(label=empty, value="__none__")], **limits)
    item.callback = callback
    return row(item)


def pager(page: int, pages: int, on_prev, on_next, name: str = "Page") -> list[discord.ui.ActionRow]:
    """Prev and Next around the page number. Empty when everything fits on one page."""
    if pages <= 1:
        return []
    return [row(button("Prev", on_prev, emoji=theme.prevIcon, disabled=page == 0),
                button(f"{name} {page + 1}/{pages}", None, disabled=True),
                button("Next", on_next, emoji=theme.nextIcon, disabled=page >= pages - 1))]


def paged_select(placeholder: str, options: list[discord.SelectOption], callback, page: int, on_page, *,
                 name: str = "Page", extra=(), multi: bool = False, **kwargs) -> list[discord.ui.ActionRow]:
    """A dropdown for any number of options, with Prev and Next below it when there are more than 25.
    `extra` options come first on every page. `on_page(interaction, page)` shows another page.
    With `multi` any number can be picked; use repick() to keep the picks of the other pages."""
    size = 25 - len(extra)
    pages = max(1, -(-len(options) // size))
    page = min(page, pages - 1)
    shown = [*(extra if options else ()), *options[page * size:(page + 1) * size]]
    if multi:
        kwargs |= {"min_values": 0, "max_values": max(1, len(shown))}
    return [select(placeholder, shown, callback, **kwargs),
            *pager(page, pages, lambda i: on_page(i, page - 1), lambda i: on_page(i, page + 1), name)]


def repick(options: list[discord.SelectOption], page: int, picked: list[str], before) -> list[str]:
    """Everything picked in a paged multi-select: `picked` on this page plus the earlier picks of other pages."""
    shown = {option.value for option in options[page * 25:(page + 1) * 25]}
    return [value for value in map(str, before) if value not in shown] + picked


def setting_row(icon: str, name: str, description: str, value: discord.ui.Button) -> discord.ui.Section:
    """A setting with its button beside it. The button shows the current value."""
    return discord.ui.Section(f"{icon} **{name}**\n-# {description}", accessory=value)


def open_row(icon: str, name: str, description: str, callback) -> discord.ui.Section:
    """A menu entry that opens another screen."""
    return setting_row(icon, name, description, button("Open", callback, style=discord.ButtonStyle.primary))


def toggle_button(is_on: bool, callback) -> discord.ui.Button:
    return button("On" if is_on else "Off", callback,
                  style=discord.ButtonStyle.success if is_on else discord.ButtonStyle.secondary)


class MenuLayout(discord.ui.LayoutView):
    """A v2 menu: one container in the theme's color. Call show() to (re)build it, then display() it.
    When original_user_id is set, only that user can click."""

    original_user_id: int | None = None

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return self.original_user_id is None or await check_interaction_user(interaction, self.original_user_id)

    async def on_error(self, interaction: discord.Interaction, error: Exception, item) -> None:
        await report_failed_click(interaction, type(self).__name__, error)

    def show(self, *blocks: discord.ui.Item, color=None):
        self.clear_items()
        self.add_item(discord.ui.Container(*blocks, accent_colour=color or theme.emColor1))

    async def display(self, interaction: discord.Interaction, file: discord.File | None = None):
        """Shows this menu on the message that was clicked. A picture from the last screen goes away."""
        changes = {"content": None, "embed": None, "view": self, "attachments": [file] if file else []}
        if interaction.response.is_done():
            await interaction.edit_original_response(**changes)
        else:
            await interaction.response.edit_message(**changes)


class GlobalAdminLayout(MenuLayout):
    """A menu that re-checks Global Admin on every click, since rights can change while it's open."""
    denial_text = ""

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await require_global_admin(interaction, self.denial_text) and await super().interaction_check(interaction)


def page(*blocks: discord.ui.Item, color=None) -> MenuLayout:
    """A finished message without buttons."""
    layout = MenuLayout(timeout=None)
    layout.show(*blocks, color=color)
    return layout


def notice(content: str, *, title: str | None = None, color=None) -> MenuLayout:
    """A short message that takes the place of a finished menu."""
    return page(*([text(f"## {title}")] if title else []), text(content), color=color or theme.emColor2)


def back_page(title: str, content: str, on_back, *, user_id: int | None = None, color=None) -> MenuLayout:
    """A title, a text and a Back button, for results and for screens that have nothing to show."""
    layout = MenuLayout(timeout=menu_timeout())
    layout.original_user_id = user_id
    layout.show(text(f"## {title}"), text(content), separator(),
                row(button("Back", on_back, emoji=theme.backIcon)), color=color)
    return layout


class ConfirmPage(MenuLayout):
    """Asks before something that can't be undone: a Back button and a red button that does it."""

    def __init__(self, title: str, content: str, label: str, on_confirm, on_back, *, user_id: int | None = None,
                 icon=None):
        super().__init__(timeout=confirm_timeout())
        self.original_user_id = user_id
        self.show(header(theme.warnIcon, title), text(content), separator(),
                  row(button("Back", on_back, emoji=theme.backIcon),
                      button(label, on_confirm, emoji=icon or theme.trashIcon, style=discord.ButtonStyle.danger)),
                  color=theme.emColor2)


def post(title: str, *parts, color=None) -> MenuLayout:
    """A message without buttons: a title and its texts or blocks, with a line under the title."""
    return page(text(f"## {title}"), separator(),
                *(text(part) if isinstance(part, str) else part for part in parts), color=color)


async def tell(interaction: discord.Interaction, content: str, **extra):
    """A private reply next to the menu."""
    reply = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
    await reply(content, ephemeral=True, **extra)


async def send(target, layout: MenuLayout, **extra) -> discord.Message:
    """Sends a finished message without pinging anyone it names."""
    return await target.send(view=layout, allowed_mentions=NO_PINGS, **extra)


async def change(message: discord.Message, layout: MenuLayout):
    """Replaces a sent message. Also works when an older version of the bot sent it as an embed."""
    await message.edit(content=None, embed=None, view=layout)


def progress_bar(current: int, total: int) -> str:
    width = max(min(total, 12), 6)
    filled = max(0, min(width, round(current / total * width))) if total else 0
    return "▰" * filled + "▱" * (width - filled)
