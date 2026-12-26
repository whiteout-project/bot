"""
The Themes menu: pick a theme, use it for this server or everywhere, and make, import, export or delete themes.
"""
import discord

from . import ui_v2
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, menu_timeout, theme


def delete_page(cog, user_id: int, guild_id: int, theme_name: str) -> ui_v2.ConfirmPage:
    async def delete(interaction: discord.Interaction):
        allowed, reason = cog.can_delete_theme(theme_name, user_id, guild_id)
        if allowed:
            cog.delete_theme(theme_name)
            await cog.show_theme_menu(interaction, notice=f"{theme.verifiedIcon} **{theme_name}** deleted.")
        else:
            await cog.show_theme_menu(interaction, theme_name, f"{theme.deniedIcon} {reason}")

    async def back(interaction: discord.Interaction):
        await cog.show_theme_menu(interaction, theme_name)

    return ui_v2.ConfirmPage("Delete Theme", f"**{theme_name}** will be deleted for good.", "Delete", delete, back,
                             user_id=user_id)


class ThemeMenuView(ui_v2.MenuLayout):
    def __init__(self, cog, original_user_id: int, guild_id: int, selected: str = None, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.guild_id = guild_id
        self.selected = selected or cog.server_theme(guild_id)
        self.page = None
        self._build(notice)

    def _build(self, notice: str = ""):
        is_global_admin = PermissionManager.is_admin(self.original_user_id)[1]
        themes = self.cog.list_themes()
        names = [name for name, _, _ in themes]
        global_theme = next((name for name, is_active, _ in themes if is_active), "default")
        self.selected = self.selected or global_theme
        if self.selected not in names:
            self.selected = "default"
        server_theme = self.cog.server_theme(self.guild_id)
        can_edit = self.cog.can_edit_theme(self.selected, self.original_user_id, self.guild_id)
        if self.page is None:  # open on the page with the theme in use
            self.page = names.index(self.selected) // 25 if self.selected in names else 0

        def describe(name, made_on):
            facts = [fact for fact, is_true in (
                ("Used on this server", name == server_theme), ("Global default", name == global_theme),
                ("Made on this server", self.guild_id and made_on == self.guild_id)) if is_true]
            return " · ".join(facts) or None

        options = [discord.SelectOption(label=name[:100], value=name[:100], description=describe(name, made_on),
                                        default=name == self.selected) for name, _, made_on in themes]
        blocks = [
            ui_v2.header(theme.paletteIcon, "Themes"),
            ui_v2.text(f"{notice}\n" * bool(notice)
                       + f"**This server:** {server_theme or f'{global_theme} (the global default)'}\n"
                         f"**Global default:** {global_theme}\n{count_text(len(themes), 'theme')} to choose from"),
            *ui_v2.paged_select("Pick a theme", options, self._on_theme, self.page, self._on_page),
            ui_v2.separator(),
        ]
        if self.selected == server_theme:
            blocks.append(ui_v2.setting_row(theme.checkIcon, "This Server", f"Uses {self.selected}",
                                            ui_v2.button("Use Global Default", self._clear_server)))
        else:
            blocks.append(ui_v2.setting_row(theme.checkIcon, "This Server", f"Use {self.selected} on this server",
                                            ui_v2.button("Apply", self._apply_server,
                                                         style=discord.ButtonStyle.primary)))
        if is_global_admin:
            blocks.append(ui_v2.setting_row(
                theme.starIcon, "Global Default", "For every server that hasn't picked a theme",
                ui_v2.button("In Use" if self.selected == global_theme else "Set", self._set_global,
                             style=discord.ButtonStyle.primary, disabled=self.selected == global_theme)))
        blocks += [
            ui_v2.open_row(theme.editListIcon, "Edit", "Change its icons and colors", self._edit) if can_edit
            else ui_v2.open_row(theme.eyesIcon, "View", "See its icons and colors", self._edit),
            ui_v2.note("Icons missing? Import the theme again, the bot needs access to its emojis."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Main Menu", self._main_menu, emoji=theme.homeIcon),
                      ui_v2.button("Create", self._create, emoji=theme.addIcon, style=discord.ButtonStyle.success),
                      ui_v2.button("Import", self._import, emoji=theme.importIcon),
                      ui_v2.button("Export", self._export, emoji=theme.exportIcon),
                      ui_v2.button("Delete", self._delete, emoji=theme.trashIcon, style=discord.ButtonStyle.danger,
                                   disabled=self.selected == "default" or not can_edit)),
        ]
        self.show(*blocks)

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _on_theme(self, interaction: discord.Interaction):
        self.selected = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _apply_server(self, interaction: discord.Interaction):
        if not self.guild_id:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} This only works in a server.")
            return
        self.cog.activate_theme_for_server(self.guild_id, self.selected)
        theme.load()
        await self.refresh(interaction)

    async def _clear_server(self, interaction: discord.Interaction):
        self.cog.clear_server_theme(self.guild_id)
        theme.load()
        await self.refresh(interaction)

    async def _set_global(self, interaction: discord.Interaction):
        if not PermissionManager.is_admin(interaction.user.id)[1]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global admins can set the global default.")
            return
        self.cog.set_global_theme(self.selected)
        await self.refresh(interaction)

    async def _edit(self, interaction: discord.Interaction):
        from .pimp_my_bot_editor import ThemeEditorView
        can_edit = self.cog.can_edit_theme(self.selected, interaction.user.id, self.guild_id)
        await ThemeEditorView(self.cog, self.original_user_id, self.guild_id, self.selected,
                              read_only=not can_edit).display(interaction)

    async def _create(self, interaction: discord.Interaction):
        await interaction.response.send_modal(CreateThemeModal(self))

    async def _import(self, interaction: discord.Interaction):
        await interaction.response.send_modal(ImportThemeModal(self))

    async def _export(self, interaction: discord.Interaction):
        file = self.cog.export_file(self.selected)
        if file is None:
            await self.refresh(interaction, f"{theme.deniedIcon} That theme is gone.")
            return
        await ui_v2.tell(interaction, f"{theme.exportIcon} Theme **{self.selected}**", file=file)

    async def _delete(self, interaction: discord.Interaction):
        allowed, reason = self.cog.can_delete_theme(self.selected, interaction.user.id, self.guild_id)
        if not allowed:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {reason}")
            return
        await delete_page(self.cog, self.original_user_id, self.guild_id, self.selected).display(interaction)

    async def _main_menu(self, interaction: discord.Interaction):
        await interaction.client.get_cog("MainMenu").show_main_menu(interaction)


class CreateThemeModal(discord.ui.Modal, title="Create a Theme"):
    name = discord.ui.TextInput(label="Name", max_length=50)
    description = discord.ui.TextInput(label="Description (optional)", required=False, max_length=200,
                                       style=discord.TextStyle.paragraph)

    def __init__(self, menu: ThemeMenuView):
        super().__init__()
        self.menu = menu

    async def on_submit(self, interaction: discord.Interaction):
        from .pimp_my_bot_editor import ThemeEditorView
        menu, name = self.menu, self.name.value.strip()
        result = await menu.cog.create_theme_with_metadata(name, interaction.user.id, self.description.value.strip(),
                                                           menu.guild_id)
        if not result["success"]:
            await ui_v2.tell(interaction, result["error"])
            return
        await ThemeEditorView(
            menu.cog, menu.original_user_id, menu.guild_id, name,
            notice=f"{theme.verifiedIcon} Theme created. It starts with the default icons and colors."
        ).display(interaction)


class ImportThemeModal(discord.ui.Modal, title="Import a Theme"):
    file = discord.ui.Label(text="Theme file", description="The .json file you got from Export",
                            component=discord.ui.FileUpload(max_values=1))

    def __init__(self, menu: ThemeMenuView):
        super().__init__()
        self.menu = menu

    async def on_submit(self, interaction: discord.Interaction):
        try:
            name = self.menu.cog.save_import(
                await self.file.component.values[0].read(), interaction.user.id, interaction.guild_id)
        except ValueError:
            await self.menu.refresh(interaction, f"{theme.deniedIcon} That isn't an exported theme file.")
            return
        self.menu.selected, self.menu.page = name, None
        await self.menu.refresh(interaction, f"{theme.verifiedIcon} **{name}** imported.")
