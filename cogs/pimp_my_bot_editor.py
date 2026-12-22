"""
Theme editor: a theme's icons by category and its colors. Every change is saved as it is made.
"""
import re
import sqlite3
import time

import discord

from . import ui_v2
from .pimp_my_bot import (
    DEFAULT_EMOJI, DEFAULT_ICON_VALUES, ICON_CATEGORIES, ICON_NAMES, THEME_DB_PATH, count_text, menu_timeout,
    resolve_emoji_input, theme
)

COLORS = {  # column: (name, default, what it's used for)
    "emColorString1": ("Menus", "#3498DB", "Menus and lists"),
    "emColorString2": ("Errors", "#E74C3C", "Errors and deletions"),
    "emColorString3": ("Success", "#2ECC71", "Finished work"),
    "emColorString4": ("Warnings", "#F1C40F", "Warnings and work in progress"),
}
COLOR_PRESETS = {
    "Blue": "#3498DB", "Red": "#E74C3C", "Green": "#2ECC71", "Gold": "#F1C40F", "Purple": "#9B59B6",
    "Pink": "#E91E63", "Teal": "#1ABC9C", "Orange": "#FF5722", "Gray": "#607D8B", "White": "#FFFFFF",
}
CATEGORY_ICONS = {
    "Status": "verifiedIcon", "Navigation": "forwardIcon", "Actions": "targetIcon", "Display": "chartIcon",
    "Operations": "giftIcon", "Alliance History": "allianceIcon", "Notifications": "bellIcon",
    "Events": "calendarIcon", "Minister": "ministerIcon", "Bot Management": "robotIcon",
}
SESSION_SECONDS = 300  # how long the bot waits for an emoji in chat
SAMPLE_LENGTH = 260    # of a category's icons in the overview; custom emojis are long


def load_theme(theme_name: str) -> dict:
    with sqlite3.connect(THEME_DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM pimpsettings WHERE themeName=?", (theme_name,)).fetchone()
    return dict(row) if row else {}


def save_values(theme_name: str, values: dict):
    """Saves columns of a theme and shows the change in the bot. Only icons and colors can be saved."""
    assert set(values) <= {*ICON_NAMES, *COLORS}, "unknown theme column"
    with sqlite3.connect(THEME_DB_PATH) as conn:
        conn.execute(f"UPDATE pimpsettings SET {', '.join(f'{column}=?' for column in values)} WHERE themeName=?",
                     (*values.values(), theme_name))
    theme.load()


def icon_label(icon_name: str) -> str:
    """'bearTrapIcon' reads as 'Bear Trap'."""
    words = re.sub(r"(?<=[a-z])(?=[A-Z0-9])", " ", icon_name.removesuffix("Icon"))
    return "SvS" if words == "svs" else words[0].upper() + words[1:]


def color_square(hex_color: str) -> str:
    """The colored square closest to a color."""
    try:
        r, g, b = (int(hex_color.lstrip("#")[i:i + 2], 16) for i in (0, 2, 4))
    except ValueError:
        return "⬜"
    squares = {"🟥": (221, 46, 68), "🟧": (244, 144, 12), "🟨": (247, 200, 40), "🟩": (120, 177, 89),
               "🟦": (85, 172, 238), "🟪": (170, 142, 214), "🟫": (193, 105, 79), "⬛": (49, 55, 61),
               "⬜": (230, 231, 232)}
    return min(squares, key=lambda square: sum((x - y) ** 2 for x, y in zip(squares[square], (r, g, b))))


def color_number(hex_color: str) -> int:
    try:
        return int(hex_color.lstrip("#"), 16)
    except ValueError:
        return theme.emColor1


class ThemeEditorView(ui_v2.MenuLayout):
    """One theme: its icons by category and its colors."""

    def __init__(self, cog, original_user_id: int, guild_id: int, theme_name: str, *, read_only: bool = False,
                 notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.guild_id = guild_id
        self.theme_name = theme_name
        self.read_only = read_only
        self._build(notice)

    def _build(self, notice: str = ""):
        data = load_theme(self.theme_name)
        self.data = data
        about = [notice, data.get("themeDescription"), data.get("createdAt") and f"-# Created {data['createdAt']}"]
        colors = " ".join(color_square(data.get(column) or default) for column, (_, default, _) in COLORS.items())
        categories = [discord.SelectOption(label=name, description=count_text(len(icons), "icon"),
                                           emoji=getattr(theme, CATEGORY_ICONS[name]) or None)
                      for name, icons in ICON_CATEGORIES.items()]
        blocks = [
            ui_v2.header(theme.paletteIcon, f"Theme · {self.theme_name}"),
            *([ui_v2.text("\n".join(filter(None, about)))] if any(about) else []),
            ui_v2.separator(),
            ui_v2.text("\n".join(f"**{name}:** {self._sample(icons)}" for name, icons in ICON_CATEGORIES.items())),
        ]
        if not self.read_only:
            blocks += [ui_v2.select("Pick icons to change", categories, self._on_category),
                       ui_v2.separator(),
                       ui_v2.open_row(theme.paletteIcon, "Colors", colors, self._colors)]
        else:
            blocks += [ui_v2.separator(), ui_v2.text(f"**Colors:** {colors}")]
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon),
                   ui_v2.button("Preview", self._preview, emoji=theme.eyesIcon, style=discord.ButtonStyle.primary)]
        if not self.read_only:
            buttons.append(ui_v2.button("Reset Icons", self._ask_reset, emoji=theme.retryIcon,
                                        style=discord.ButtonStyle.danger))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(*buttons))

    def icon(self, icon_name: str) -> str:
        return self.data.get(icon_name) or DEFAULT_ICON_VALUES.get(icon_name) or DEFAULT_EMOJI

    def _sample(self, icons: list[str]) -> str:
        """As many of a category's icons as fit, then how many more there are."""
        shown, room = [], SAMPLE_LENGTH
        for icon_name in icons:
            room -= len(self.icon(icon_name)) + 1
            if room < 0:
                return f"{' '.join(shown)} +{len(icons) - len(shown)}"
            shown.append(self.icon(icon_name))
        return " ".join(shown)

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _on_category(self, interaction: discord.Interaction):
        await IconCategoryView(self, interaction.data["values"][0]).display(interaction)

    async def _colors(self, interaction: discord.Interaction):
        await ColorEditorView(self).display(interaction)

    async def _preview(self, interaction: discord.Interaction):
        from .pimp_my_bot_preview import ThemePreviewView
        await ThemePreviewView(self).display(interaction)

    async def _ask_reset(self, interaction: discord.Interaction):
        await ui_v2.ConfirmPage("Reset Icons", f"Every icon of **{self.theme_name}** goes back to the default emoji.",
                                "Reset", self._reset, self.refresh, user_id=self.original_user_id,
                                icon=theme.retryIcon).display(interaction)

    async def _reset(self, interaction: discord.Interaction):
        save_values(self.theme_name, DEFAULT_ICON_VALUES)
        await self.refresh(interaction, f"{theme.verifiedIcon} Icons reset.")

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_theme_menu(interaction, self.theme_name)


class IconCategoryView(ui_v2.MenuLayout):
    """The icons of one category."""

    def __init__(self, editor: ThemeEditorView, category: str):
        super().__init__(timeout=menu_timeout())
        self.editor = editor
        self.original_user_id = editor.original_user_id
        self.category = category
        self.page = 0
        self._build()

    def _build(self, notice: str = ""):
        self.editor.data = load_theme(self.editor.theme_name)
        icons = ICON_CATEGORIES[self.category]
        options = [discord.SelectOption(label=icon_label(name), value=name) for name in icons]
        self.show(
            ui_v2.header(theme.editListIcon, f"{self.category} Icons"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.listing([f"{self.editor.icon(name)} {icon_label(name)}" for name in icons]),
            *ui_v2.paged_select("Pick an icon to change", options, self._on_icon, self.page, self._on_page),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.editor.refresh, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _on_icon(self, interaction: discord.Interaction):
        await IconEditView(self, interaction.data["values"][0], interaction).display(interaction)


class IconEditView(ui_v2.MenuLayout):
    """Waits for a new emoji for one icon, from the chat or from a form."""

    def __init__(self, category: IconCategoryView, icon_name: str, interaction: discord.Interaction):
        super().__init__(timeout=menu_timeout())
        self.category = category
        self.original_user_id = category.original_user_id
        self.icon_name = icon_name
        self.cog = category.editor.cog
        self.message = interaction.message
        self.session_key = f"{interaction.user.id}_{interaction.channel_id}"
        self.cog.emoji_edit_sessions[self.session_key] = {
            "icon_name": icon_name, "theme_name": category.editor.theme_name, "on_change": self._from_chat,
            "timeout": SESSION_SECONDS, "created_at": time.time()}
        self.show(
            ui_v2.header(category.editor.icon(icon_name), icon_label(icon_name)),
            ui_v2.text(f"Send an emoji or a picture in this channel within {SESSION_SECONDS // 60} minutes, "
                       "or enter one here."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Enter", self._enter, emoji=theme.editListIcon, style=discord.ButtonStyle.primary)))

    def notice(self) -> str:
        return f"{theme.verifiedIcon} {icon_label(self.icon_name)} changed."

    async def _from_chat(self):
        self.category._build(self.notice())
        await ui_v2.change(self.message, self.category)

    async def _back(self, interaction: discord.Interaction):
        self.cog.emoji_edit_sessions.pop(self.session_key, None)
        await self.category.refresh(interaction)

    async def _enter(self, interaction: discord.Interaction):
        await interaction.response.send_modal(IconModal(self))


class IconModal(discord.ui.Modal):
    value = discord.ui.TextInput(label="Emoji or picture link", placeholder="🔥 or https://…/icon.png", max_length=500)

    def __init__(self, view: IconEditView):
        super().__init__(title=icon_label(view.icon_name)[:45])
        self.view = view

    async def on_submit(self, interaction: discord.Interaction):
        view, value = self.view, resolve_emoji_input(self.value.value)
        if value is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Enter one emoji or a link to a picture "
                                          "(.png, .jpg, .gif, .webp).")
            return
        await interaction.response.defer()
        if not await view.cog._process_emoji_update(view.icon_name, value, view.category.editor.theme_name):
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The icon couldn't be changed. Check that the link opens "
                                          "in your browser.")
            return
        view.cog.emoji_edit_sessions.pop(view.session_key, None)
        await view.category.refresh(interaction, view.notice())


class ColorEditorView(ui_v2.MenuLayout):
    def __init__(self, editor: ThemeEditorView):
        super().__init__(timeout=menu_timeout())
        self.editor = editor
        self.original_user_id = editor.original_user_id
        self.picked = ["emColorString1"]
        self._build()

    def _build(self):
        data = load_theme(self.editor.theme_name)
        self.values = {column: data.get(column) or default for column, (_, default, _) in COLORS.items()}
        targets = [discord.SelectOption(label=name, value=column, description=use, default=column in self.picked)
                   for column, (name, _, use) in COLORS.items()]
        presets = [discord.SelectOption(label=name, value=value, description=value, emoji=color_square(value))
                   for name, value in COLOR_PRESETS.items()]
        custom = discord.SelectOption(label="Another color…", value="custom", description="Enter its hex code")
        self.show(
            ui_v2.header(theme.paletteIcon, "Colors"),
            ui_v2.text("\n".join(f"{color_square(self.values[column])} **{name}:** `{self.values[column]}`"
                                 for column, (name, _, _) in COLORS.items())),
            ui_v2.note("This menu's edge shows the first color you picked."),
            ui_v2.select("Pick what to color", targets, self._on_target, max_values=len(targets)),
            ui_v2.select("Pick a color", [*presets, custom], self._on_color),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self.editor.refresh, emoji=theme.backIcon),
                      ui_v2.button("Reset Colors", self._reset, emoji=theme.retryIcon,
                                   style=discord.ButtonStyle.danger)),
            color=color_number(self.values[self.picked[0]]))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _on_target(self, interaction: discord.Interaction):
        self.picked = [column for column in COLORS if column in interaction.data["values"]]
        await self.refresh(interaction)

    async def _on_color(self, interaction: discord.Interaction):
        value = interaction.data["values"][0]
        if value == "custom":
            await interaction.response.send_modal(ColorModal(self))
        else:
            await self.save(interaction, value)

    async def save(self, interaction: discord.Interaction, value: str):
        save_values(self.editor.theme_name, dict.fromkeys(self.picked, value))
        await self.refresh(interaction)

    async def _reset(self, interaction: discord.Interaction):
        save_values(self.editor.theme_name, {column: default for column, (_, default, _) in COLORS.items()})
        await self.refresh(interaction)


class ColorModal(discord.ui.Modal, title="Another Color"):
    value = discord.ui.TextInput(label="Hex code", placeholder="#FF0080", min_length=6, max_length=7)

    def __init__(self, view: ColorEditorView):
        super().__init__()
        self.view = view
        self.value.default = view.values[view.picked[0]]

    async def on_submit(self, interaction: discord.Interaction):
        match = re.fullmatch(r"#?([0-9a-fA-F]{6})", self.value.value.strip())
        if not match:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Enter a hex code like #FF0080.")
            return
        await self.view.save(interaction, f"#{match[1].upper()}")
