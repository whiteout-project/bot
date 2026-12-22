"""
Theme preview: sample screens with the icons and colors of one theme.
"""
import discord

from . import ui_v2
from .pimp_my_bot import menu_timeout, theme
from .pimp_my_bot_editor import COLORS, ThemeEditorView, color_number


class ThemePreviewView(ui_v2.MenuLayout):
    def __init__(self, editor: ThemeEditorView):
        super().__init__(timeout=menu_timeout())
        self.editor = editor
        self.original_user_id = editor.original_user_id
        self.samples = {"Menu": self._menu, "Alliance Changes": self._changes, "Gift Code Results": self._gift_code,
                        "Player Profile": self._profile}
        self.picked = "Menu"
        self._build()

    def _build(self):
        blocks, color = self.samples[self.picked]()
        options = [discord.SelectOption(label=name, default=name == self.picked) for name in self.samples]
        _, default, _ = COLORS[color]
        self.show(*blocks, ui_v2.separator(),
                  ui_v2.select("Pick a sample", options, self._on_sample),
                  ui_v2.row(ui_v2.button("Back", self.editor.refresh, emoji=theme.backIcon)),
                  color=color_number(self.editor.data.get(color) or default))

    async def _on_sample(self, interaction: discord.Interaction):
        self.picked = interaction.data["values"][0]
        self._build()
        await self.display(interaction)

    def _menu(self):
        icon = self.editor.icon
        entries = [("castleBattleIcon", "Alliances", "Members, channels and settings"),
                   ("giftIcon", "Gift Codes", "Redeem and manage gift codes"),
                   ("bellIcon", "Notifications", "Reminders for events"),
                   ("ministerIcon", "Minister Scheduling", "Appointments of every day"),
                   ("paletteIcon", "Themes", "How the bot looks")]
        return [ui_v2.header(icon("settingsIcon"), "Settings Menu"),
                ui_v2.text("\n".join(f"{icon(name)} **{title}**\n-# {about}" for name, title, about in entries))
                ], "emColorString1"

    def _changes(self):
        icon = self.editor.icon
        return [ui_v2.header(icon("levelIcon"), "Alliance Changes"),
                ui_v2.text(f"{icon('userIcon')} **FrostWarrior**\n"
                           f"{icon('stoveOldIcon')} `FC 5` {icon('forwardIcon')} {icon('stoveIcon')} `FC 6`\n\n"
                           f"{icon('userIcon')} **IceQueen**\n"
                           f"{icon('avatarOldIcon')} `OldNickname` {icon('forwardIcon')} "
                           f"{icon('avatarIcon')} `IceQueen`\n\n"
                           f"{icon('userIcon')} **Wanderer**\n"
                           f"{icon('stateOldIcon')} State `123` {icon('forwardIcon')} {icon('stateIcon')} State `456`"),
                ui_v2.separator(),
                ui_v2.text(f"{icon('chartIcon')} **Changes:** 3")], "emColorString4"

    def _gift_code(self):
        icon = self.editor.icon
        return [ui_v2.header(icon("giftIcon"), "Gift Code Results"),
                ui_v2.text(f"{icon('allianceIcon')} **Alliance:** Really Cool Alliance\n"
                           f"{icon('ticketIcon')} **Code:** `WINTERGIFT`"),
                ui_v2.separator(),
                ui_v2.text(f"{icon('verifiedIcon')} **Redeemed:** 45\n{icon('infoIcon')} **Already redeemed:** 3\n"
                           f"{icon('deniedIcon')} **Failed:** 2\n{icon('timeIcon')} **Time:** 2m 34s")], "emColorString3"

    def _profile(self):
        icon = self.editor.icon
        about = discord.ui.Section(
            f"{icon('fidIcon')} **ID:** `123456789`\n{icon('allianceIcon')} **Alliance:** Really Cool Alliance\n"
            f"{icon('stoveIcon')} **Furnace:** FC 8\n{icon('stateIcon')} **State:** 999",
            accessory=discord.ui.Thumbnail("https://cdn.discordapp.com/embed/avatars/0.png"))
        return [ui_v2.header(icon("userIcon"), "FrostWarrior"), about, ui_v2.separator(),
                ui_v2.text(f"{icon('verifiedIcon')} On the member list")], "emColorString1"
