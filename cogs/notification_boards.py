"""Schedule boards: the post with the upcoming events, and the menus that create and change it."""
import discord

from . import ui_v2
from .alliance_menu import opens
from .notification_fields import FieldForm, channel_picker, field, read_zone, titled, zone_label
from .pimp_my_bot import count_text, menu_timeout, theme

DEFAULT_SETTINGS = {"max_events": 15, "timezone": "UTC", "use_user_timezone": 0, "show_disabled": 0, "auto_pin": 1,
                    "show_repeating_events": 1, "hide_daily_reset": 1}
MAX_EVENTS = 30


class BoardPost(ui_v2.MenuLayout):
    """The board in its channel. Prev and Next work for everyone."""

    def __init__(self, cog, board_id: int | None, content: str, updated: str = "", color: int = 0xFF0000,
                 page: int = 0, pages: int = 1):
        super().__init__(timeout=None)
        self.cog = cog
        self.board_id = board_id
        self.page = page
        lines = content.split("\n")
        self.show(ui_v2.text(f"## {theme.calendarIcon} Upcoming Events"),
                  ui_v2.listing(lines, "lines. Show fewer events per page to see them all", 3600),
                  *([ui_v2.note(updated)] if updated else []),
                  *ui_v2.pager(page, pages, self._prev, self._next), color=color)

    async def _turn(self, interaction: discord.Interaction, page: int):
        await (await self.cog.board_page(self.board_id, page)).display(interaction)

    async def _prev(self, interaction: discord.Interaction):
        await self._turn(interaction, self.page - 1)

    async def _next(self, interaction: discord.Interaction):
        await self._turn(interaction, self.page + 1)


class BoardsView(ui_v2.MenuLayout):
    """The server's schedule boards."""

    def __init__(self, cog, user_id: int, guild: discord.Guild, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.guild = guild
        self.page = 0
        self._build(notice)

    def _channel(self, channel_id: int | None) -> str:
        channel = self.guild.get_channel(channel_id) if channel_id else None
        return f"#{channel.name}" if channel else "deleted channel"

    def _build(self, notice: str = ""):
        self.cog.cursor.execute("SELECT id, board_type, target_channel_id, channel_id FROM notification_schedule_boards "
                                "WHERE guild_id = ? ORDER BY id", (self.guild.id,))
        boards = self.cog.cursor.fetchall()
        options = [discord.SelectOption(
            label=f"Board in {self._channel(channel_id)}"[:100], value=str(board_id), emoji=theme.calendarIcon or None,
            description=(f"Events of {self._channel(target_id)}" if kind == "channel" else "Events of every channel")[:100])
            for board_id, kind, target_id, channel_id in boards]
        self.show(
            ui_v2.header(theme.calendarIcon, "Schedule Boards"),
            ui_v2.text("A board is a post with the upcoming events. The bot keeps it up to date.\n"
                       + (f"{count_text(len(boards), 'board')} on this server." if boards else "No boards yet.")),
            *([ui_v2.text(notice)] if notice else []),
            *(ui_v2.paged_select("Pick a board to change", options, self._pick, self.page, self._turn, name="Boards")
              if boards else []),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", opens(self.cog.bot, "NotificationSystem", "show_notification_menu"),
                                   emoji=theme.backIcon),
                      ui_v2.button("New Board", self._new, emoji=theme.addIcon, style=discord.ButtonStyle.primary)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def _turn(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _pick(self, interaction: discord.Interaction):
        board = self.cog.get_board(int(interaction.data["values"][0]))
        if not board:
            await self.refresh(interaction, f"{theme.warnIcon} That board was deleted in the meantime.")
            return
        await BoardView(self, board).display(interaction)

    async def _new(self, interaction: discord.Interaction):
        await BoardView(self, DEFAULT_SETTINGS | {"board_type": "server"}).display(interaction)


class BoardView(ui_v2.MenuLayout):
    """The settings of one board. A new board has no id until it's created."""
    TOGGLES = (
        ("use_user_timezone", "globeIcon", "Local Times", "Everyone sees the times in their own timezone"),
        ("show_repeating_events", "refreshIcon", "Repeats", "Lists every repeat of the next 30 days"),
        ("show_disabled", "muteIcon", "Paused Notifications", "Lists them too"),
        ("hide_daily_reset", "timeIcon", "Daily Reset", "Lists the daily reset too"),
        ("auto_pin", "pinIcon", "Pinned", "Keeps the board in the pins of its channel"))

    def __init__(self, parent: BoardsView, board: dict):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.cog = parent.cog
        self.original_user_id = parent.original_user_id
        self.board = board
        self._build()

    def _is_on(self, name: str) -> bool:
        return bool(self.board[name]) != (name == "hide_daily_reset")  # saved the other way round

    def _toggles(self) -> list:
        def flip(name):
            async def callback(interaction: discord.Interaction):
                await self._change(interaction, **{name: int(not self.board[name])})
            return callback
        return [ui_v2.setting_row(getattr(theme, icon), label, description,
                                  ui_v2.toggle_button(self._is_on(name), flip(name)))
                for name, icon, label, description in self.TOGGLES]

    def _build(self, notice: str = ""):
        board, guild, primary = self.board, self.parent.guild, discord.ButtonStyle.primary
        saved = "id" in board
        channel = guild.get_channel(board.get("channel_id") or 0)
        source = guild.get_channel(board.get("target_channel_id") or 0) if board["board_type"] == "channel" else None
        sources = discord.ui.ChannelSelect(
            placeholder="Every channel" if board["board_type"] == "server" else "That channel was deleted",
            min_values=0, max_values=1, default_values=[source] if source else [],
            channel_types=[discord.ChannelType.text, discord.ChannelType.news])
        sources.callback = self._source
        self.show(
            ui_v2.header(theme.calendarIcon, "Schedule Board" if saved else "New Schedule Board"),
            *([ui_v2.text(notice)] if notice else []),
            *titled(theme.announceIcon, "Posted In", channel_picker(channel, self._move)),
            *titled(theme.bellIcon, "Shows the Events Of", ui_v2.row(sources)), ui_v2.separator(),
            ui_v2.setting_row(theme.levelIcon, "Events per Page", "Prev and Next show the other pages",
                              ui_v2.button(str(min(board["max_events"], MAX_EVENTS)), self._max_events, style=primary)),
            ui_v2.setting_row(theme.timeIcon, "Timezone", "Used unless Local Times is on",
                              ui_v2.button(zone_label(board["timezone"]), self._timezone, style=primary,
                                           disabled=bool(board["use_user_timezone"]))),
            *self._toggles(), ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      *([discord.ui.Button(label="Go to Board", url=f"https://discord.com/channels/{guild.id}/"
                                                                    f"{board['channel_id']}/{board['message_id']}"),
                         ui_v2.button("Delete", self._delete, emoji=theme.trashIcon, style=discord.ButtonStyle.danger)]
                        if saved else
                        [ui_v2.button("Create", self._create, emoji=theme.addIcon, style=discord.ButtonStyle.success,
                                      disabled=channel is None)])))

    async def _show(self, interaction: discord.Interaction, notice: str = ""):
        if "id" in self.board:
            board = self.cog.get_board(self.board["id"])
            if not board:
                await self.parent.refresh(interaction, f"{theme.warnIcon} That board was deleted in the meantime.")
                return
            self.board = board
        self._build(notice)
        await self.display(interaction)

    async def _change(self, interaction: discord.Interaction, **settings):
        notice = ""
        if "id" in self.board:
            await interaction.response.defer()  # updating the board can take a while
            if not await self.cog.change_board(self.board["id"], **settings):
                notice = f"{theme.warnIcon} That channel already has a board for the same events."
        else:
            self.board |= settings
        await self._show(interaction, notice)

    async def _source(self, interaction: discord.Interaction):
        picked = interaction.data["values"]
        await self._change(interaction, board_type="channel" if picked else "server",
                           target_channel_id=int(picked[0]) if picked else None)

    async def _move(self, interaction: discord.Interaction, channel_id: int):
        if "id" not in self.board:
            await self._change(interaction, channel_id=channel_id)
            return
        await interaction.response.defer()
        moved, error = await self.cog.move_schedule_board(self.board["id"], channel_id) \
            if channel_id != self.board["channel_id"] else (True, None)
        await self._show(interaction, "" if moved else f"{theme.deniedIcon} {error}")

    async def _max_events(self, interaction: discord.Interaction):
        async def save(interaction, amount):
            if not amount.strip().isdigit() or not 1 <= int(amount) <= MAX_EVENTS:
                raise ValueError(f"Enter a number from 1 to {MAX_EVENTS}.")
            await self._change(interaction, max_events=int(amount))
        await interaction.response.send_modal(FieldForm("Events per Page", save, amount=field(
            f"Events per page (1-{MAX_EVENTS})", min(self.board["max_events"], MAX_EVENTS), limit=2)))

    async def _timezone(self, interaction: discord.Interaction):
        async def save(interaction, zone):
            await self._change(interaction, timezone=read_zone(zone))
        await interaction.response.send_modal(FieldForm("Timezone", save, zone=field(
            "Timezone", zone_label(self.board["timezone"]), hint="UTC, UTC+3 or Europe/Istanbul", limit=50)))

    async def _create(self, interaction: discord.Interaction):
        await interaction.response.defer()
        board = self.board
        board_id, error = await self.cog.create_schedule_board(
            self.parent.guild.id, board["channel_id"], board["board_type"], board.get("target_channel_id"),
            interaction.user.id, board)
        if board_id:
            self.board = {"id": board_id}
        await self._show(interaction, f"{theme.deniedIcon} {error}" if error
                         else f"{theme.verifiedIcon} Board posted in <#{board['channel_id']}>.")

    async def _delete(self, interaction: discord.Interaction):
        async def confirmed(interaction):
            await interaction.response.defer()
            deleted, error = await self.cog.delete_schedule_board(self.board["id"])
            await self.parent.refresh(interaction, f"{theme.verifiedIcon} Board deleted." if deleted
                                      else f"{theme.deniedIcon} {error}")
        await ui_v2.ConfirmPage("Delete Board?", f"The post in <#{self.board['channel_id']}> is deleted too.", "Delete",
                                confirmed, self._show, user_id=self.original_user_id).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)
