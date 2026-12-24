"""
Event attendance tracking. Records and manages attendance for alliance events.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
import re
import asyncio
from datetime import datetime
import os
import uuid
from .permission_handler import PermissionManager
from . import ui_v2
from .pimp_my_bot import theme, menu_timeout, confirm_timeout, count_text
from .bot_level_mapping import format_furnace_level

logger = logging.getLogger('bot')

try:
    import matplotlib
    matplotlib.use('Agg', force=False)  # non-interactive backend; avoids Tkinter (fatal off the main thread on Windows)
    import matplotlib.pyplot as plt
    import matplotlib.font_manager as fm
    
    # Load Unifont if available
    font_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "fonts")
    unifont_path = os.path.join(font_dir, "unifont-16.0.04.otf")
    if os.path.exists(unifont_path):
        fm.fontManager.addfont(unifont_path)
    
    # Simple font configuration
    plt.rcParams['font.sans-serif'] = ['Unifont', 'DejaVu Sans']
    plt.rcParams['axes.unicode_minus'] = False
    
    MATPLOTLIB_AVAILABLE = True
except ImportError:
    MATPLOTLIB_AVAILABLE = False

EVENT_TYPES = ["Foundry", "Canyon Clash", "Crazy Joe", "Bear Trap", "Castle Battle", "Frostdragon Tyrant", "Other"]

EVENT_TYPE_ICONS = {
    "Foundry": "🏭",
    "Canyon Clash": "⚔️",
    "Crazy Joe": "🤪",
    "Bear Trap": "🐻",
    "Castle Battle": "🏰",
    "Frostdragon Tyrant": "🐉",
    "Other": "📋"
}

# OCR db keys → friendly (label, icon); manual events use EVENT_TYPE_ICONS.
_OCR_EVENT_DISPLAY = {
    "foundry_battle": ("Foundry Battle", "🏭"),
    "canyon_clash": ("Canyon Clash", "⚔️"),
    "alliance_showdown": ("Alliance Showdown", "🛡️"),
    "power_rankings": ("Power Rankings", "📊"),
    "bear": ("Bear Trap", "🐻"),
}


def event_type_display(event_type: str) -> tuple:
    """(label, icon) for an event_type that may be an OCR db key
    ('foundry_battle') or a manual label ('Crazy Joe')."""
    if event_type in _OCR_EVENT_DISPLAY:
        return _OCR_EVENT_DISPLAY[event_type]
    label = event_type or "Other"
    return label, EVENT_TYPE_ICONS.get(label, "📋")

# Event types that support legion selection (Legion 1, Legion 2)
LEGION_EVENT_TYPES = ["Foundry", "Canyon Clash"]


REPORT_TYPES = {
    "text": ("Text", "A list, page by page"),
    "matplotlib": ("Picture", "One table with every player"),
}
SORT_ORDERS = {
    "points_desc": ("By Points", "Present first, highest points on top"),
    "name_asc": ("Name A-Z", "Present first, then absent"),
    "name_asc_all": ("Name A-Z, Everyone", "Present and absent mixed"),
    "last_attended_first": ("Last Attended First", "Who came last time on top"),
}


def parse_points(points_str):
    try:
        points_str = points_str.strip().upper()
        points_str = points_str.replace(',', '')
        if points_str.endswith('M'):
            number = float(points_str[:-1])
            return int(number * 1_000_000)
        elif points_str.endswith('K'):
            number = float(points_str[:-1])
            return int(number * 1_000)
        else:
            return int(float(points_str))
    except (ValueError, TypeError):
        raise ValueError("Invalid points format")

class AttendanceSettingsView(ui_v2.MenuLayout):
    """How this user's reports look and how they are sorted."""

    def __init__(self, cog, user_id, alliance_id=None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self._build()

    def _build(self):
        report_type, sort_order = self.cog.get_report_preferences(self.original_user_id)
        if not MATPLOTLIB_AVAILABLE:
            report_type = "text"
        types = [discord.SelectOption(label=label, value=value, description=description, default=value == report_type)
                 for value, (label, description) in REPORT_TYPES.items()
                 if value == "text" or MATPLOTLIB_AVAILABLE]
        orders = [discord.SelectOption(label=label, value=value, description=description, default=value == sort_order)
                  for value, (label, description) in SORT_ORDERS.items()]
        self.show(
            ui_v2.header(theme.settingsIcon, "Attendance Settings"),
            ui_v2.note("These are your own choices. Other admins have theirs."),
            ui_v2.separator(),
            ui_v2.text(f"{theme.chartIcon} **Report Type**"),
            ui_v2.select("Pick a report type", types, self._on_type),
            ui_v2.text(f"{theme.listIcon} **Sort Order**"),
            ui_v2.select("Pick a sort order", orders, self._on_sort),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _on_type(self, interaction: discord.Interaction):
        self.cog.set_report_preference(interaction.user.id, "report_type", interaction.data["values"][0])
        self._build()
        await self.display(interaction)

    async def _on_sort(self, interaction: discord.Interaction):
        self.cog.set_report_preference(interaction.user.id, "sort_preference", interaction.data["values"][0])
        self._build()
        await self.display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_attendance_hub(interaction, self.alliance_id)


class AttendanceHubView(ui_v2.MenuLayout):
    """Everything works on the alliance picked in the dropdown. Settings are the user's own."""

    def __init__(self, cog, user_id, alliance_id, alliances):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliances = sorted(alliances, key=lambda a: a[1].lower())  # [(id, name, member count)]
        ids = [a[0] for a in self.alliances]
        self.page = ids.index(alliance_id) // 25 if alliance_id in ids else 0
        self._build()

    def _build(self):
        def entry(icon, name, description, callback):
            return ui_v2.setting_row(icon, name, description, ui_v2.button(
                "Open", callback, style=discord.ButtonStyle.primary, disabled=self.alliance_id is None))

        options = [discord.SelectOption(label=name[:100], value=str(aid), description=count_text(count, "member"),
                                        emoji=theme.allianceIcon, default=aid == self.alliance_id)
                   for aid, name, count in self.alliances]
        self.show(
            ui_v2.header(theme.listIcon, "Attendance"),
            *([ui_v2.note("Pick an alliance to start.")] if self.alliances and self.alliance_id is None else []),
            *ui_v2.paged_select("Pick an alliance", options, self._on_alliance, self.page, self._on_page,
                                name="Alliances", empty="No alliances yet"),
            ui_v2.separator(),
            entry(theme.editListIcon, "Mark Attendance", "Create a session or change one", self._mark),
            entry(theme.eyesIcon, "View Attendance", "Session reports to read, export or post", self._view),
            entry(theme.userIcon, "Player History", "One player's events and power", self._history),
            entry(theme.deniedIcon, "No-Shows", "Who registered and didn't play", self._no_shows),
            entry(theme.importIcon, "Screenshot Upload", "Channels where the bot reads event screenshots",
                  self._upload),
            ui_v2.open_row(theme.settingsIcon, "Settings", "How your reports look", self._settings),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Main Menu", self._main_menu, emoji=theme.homeIcon)))

    async def _on_alliance(self, interaction: discord.Interaction):
        self.alliance_id = int(interaction.data["values"][0])
        self._build()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _mark(self, interaction: discord.Interaction):
        await self.cog.show_session_selection_for_marking(interaction, self.alliance_id)

    async def _view(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("AttendanceReport").show_session_selection(interaction, self.alliance_id)

    async def _history(self, interaction: discord.Interaction):
        await self.cog.show_player_history_for(interaction, self.alliance_id)

    async def _no_shows(self, interaction: discord.Interaction):
        await self.cog.show_no_shows_for(interaction, self.alliance_id)

    async def _upload(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("AttendanceOCR").show_channel_setup_menu(
            interaction, alliance_id=self.alliance_id)

    async def _settings(self, interaction: discord.Interaction):
        await AttendanceSettingsView(self.cog, self.original_user_id, self.alliance_id).display(interaction)

    async def _main_menu(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_main_menu(interaction)


def event_type_options(current: str | None) -> list[discord.SelectOption]:
    return [discord.SelectOption(label=name, value=name, emoji=EVENT_TYPE_ICONS.get(name, "📋"),
                                 default=name == current) for name in EVENT_TYPES]


def legion_options(current: str | None) -> list[discord.SelectOption]:
    return [discord.SelectOption(label="Legion 1", value="Legion 1", emoji=theme.num1Icon,
                                 default=current == "Legion 1"),
            discord.SelectOption(label="Legion 2", value="Legion 2", emoji=theme.num2Icon,
                                 default=current == "Legion 2")]


def event_text(event_type: str, legion: str | None = None) -> str:
    label, icon = event_type_display(event_type)
    return f"{icon} {label}" + (f" · {legion}" if legion else "")


def id_text(fid) -> str:
    """The player ID after a name. Unmatched screenshot rows have a made-up negative one, which stays hidden."""
    return "" if str(fid).startswith("-") else f" `{fid}`"


def date_text(value) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M UTC")
    return value or "Not set"


def parse_event_date(raw: str) -> datetime | None:
    """The date from a form, None when it was left empty. ValueError when it can't be read."""
    raw = raw.strip()
    return datetime.strptime(raw, "%Y-%m-%d %H:%M") if raw else None


DATE_HINT = "Write the date like 2024-03-15 14:30."


class NewSessionView(ui_v2.MenuLayout):
    """Asks for the event type, and the legion where the event has them, then opens the player list."""

    def __init__(self, cog, user_id, alliance_id, name, event_date):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.name = name
        self.event_date = event_date
        self.event_type = None
        self._build()

    def _build(self):
        blocks = [
            ui_v2.header(theme.addIcon, "New Session"),
            ui_v2.text(f"**{self.name}**\n{theme.calendarIcon} "
                       f"{date_text(self.event_date) if self.event_date else 'Today'}"),
            ui_v2.separator(),
            ui_v2.select("Pick the event type", event_type_options(self.event_type), self._on_type)]
        if self.event_type in LEGION_EVENT_TYPES:
            blocks.append(ui_v2.select("Pick the legion", legion_options(None), self._on_legion))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _on_type(self, interaction: discord.Interaction):
        self.event_type = interaction.data["values"][0]
        if self.event_type in LEGION_EVENT_TYPES:
            self._build()
            await self.display(interaction)
        else:
            await self._open(interaction, None)

    async def _on_legion(self, interaction: discord.Interaction):
        await self._open(interaction, interaction.data["values"][0])

    async def _open(self, interaction: discord.Interaction, legion: str | None):
        await self.cog.show_attendance_marking(
            interaction, self.alliance_id, await self.cog._get_alliance_name(self.alliance_id), self.name,
            event_type=self.event_type, event_date=self.event_date, event_subtype=legion)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_session_selection_for_marking(interaction, self.alliance_id)


class SessionNameModal(discord.ui.Modal, title="New Session"):
    def __init__(self, alliance_id, cog):
        super().__init__()
        self.alliance_id = alliance_id
        self.cog = cog
        self.session_name = discord.ui.TextInput(label="Session Name", max_length=50)
        self.event_date = discord.ui.TextInput(
            label="Event Date/Time (UTC)", placeholder="YYYY-MM-DD HH:MM (empty = now)",
            required=False, max_length=16)
        self.add_item(self.session_name)
        self.add_item(self.event_date)

    async def on_submit(self, interaction: discord.Interaction):
        name = self.session_name.value.strip()
        if not name:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The session needs a name.")
            return
        try:
            event_date = parse_event_date(self.event_date.value)
        except ValueError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {DATE_HINT}")
            return
        await NewSessionView(self.cog, interaction.user.id, self.alliance_id, name, event_date).display(interaction)


class EditSessionView(ui_v2.MenuLayout):
    """A session's name, date, event type and legion. Every change is saved as it is made."""

    def __init__(self, parent_view):
        super().__init__(timeout=menu_timeout())
        self.parent_view = parent_view  # the PlayerSelectView this was opened from
        self.original_user_id = parent_view.original_user_id
        self._build()

    def _unmatched_count(self) -> int:
        if not self.parent_view.is_edit:
            return 0
        with sqlite3.connect('db/attendance.sqlite') as db:
            return db.execute("SELECT COUNT(*) FROM attendance_records WHERE session_id = ? AND player_id LIKE '-%'",
                              (self.parent_view.session_id,)).fetchone()[0]

    def _build(self, notice: str = ""):
        session, primary = self.parent_view, discord.ButtonStyle.primary
        unmatched = self._unmatched_count()
        blocks = [
            ui_v2.header(theme.settingsIcon, "Edit Session"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.setting_row(theme.editListIcon, "Name", session.session_name,
                              ui_v2.button("Rename", self._rename, style=primary)),
            ui_v2.setting_row(theme.calendarIcon, "Date", date_text(session.event_date),
                              ui_v2.button("Change", self._date, style=primary)),
        ]
        if unmatched:
            blocks.append(ui_v2.setting_row(
                theme.refreshIcon, "Unmatched Players", f"{unmatched} without a member. Try again after a rename.",
                ui_v2.button("Match Again", self._rematch, style=primary)))
        blocks += [ui_v2.separator(),
                   ui_v2.select("Pick the event type", event_type_options(session.event_type or "Other"),
                                self._on_type)]
        if session.event_type in LEGION_EVENT_TYPES:
            blocks.append(ui_v2.select("Pick the legion", [
                *legion_options(session.event_subtype),
                discord.SelectOption(label="No legion", value="none", default=not session.event_subtype)],
                self._on_legion))
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if session.is_edit:
            buttons.append(ui_v2.button("Delete Session", self._delete, emoji=theme.trashIcon,
                                        style=discord.ButtonStyle.danger))
        self.show(*blocks, ui_v2.separator(), ui_v2.row(*buttons))

    async def save(self, interaction: discord.Interaction, notice: str, **changes):
        """Changes the open session, and its records when it was saved before. `changes` are column names."""
        for name, value in changes.items():
            setattr(self.parent_view, name, value)
        if self.parent_view.is_edit:
            values = [v.isoformat() if isinstance(v, datetime) else v for v in changes.values()]
            with sqlite3.connect('db/attendance.sqlite') as db:
                db.execute(f"UPDATE attendance_records SET {', '.join(f'{name} = ?' for name in changes)} "
                           f"WHERE session_id = ?", (*values, self.parent_view.session_id))
        self._build(f"{theme.verifiedIcon} {notice}")
        await self.display(interaction)

    async def _rename(self, interaction: discord.Interaction):
        await interaction.response.send_modal(RenameSessionModal(self))

    async def _date(self, interaction: discord.Interaction):
        await interaction.response.send_modal(EventDateModal(self))

    async def _on_type(self, interaction: discord.Interaction):
        event_type = interaction.data["values"][0]
        legion = self.parent_view.event_subtype if event_type in LEGION_EVENT_TYPES else None
        await self.save(interaction, f"Event type set to {event_type}.", event_type=event_type, event_subtype=legion)

    async def _on_legion(self, interaction: discord.Interaction):
        legion = interaction.data["values"][0]
        legion = None if legion == "none" else legion
        await self.save(interaction, f"Legion set to {legion}." if legion else "Legion removed.",
                        event_subtype=legion)

    async def _rematch(self, interaction: discord.Interaction):
        from .attendance_ocr_parsers import rematch_unmatched_rows
        matched = rematch_unmatched_rows(self.parent_view.session_id, int(self.parent_view.alliance_id))
        self._build(f"{theme.verifiedIcon} Matched {count_text(matched, 'player')}." if matched
                    else f"{theme.infoIcon} No member's name is close enough.")
        await self.display(interaction)

    async def _delete(self, interaction: discord.Interaction):
        await ConfirmDeleteView(self).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.parent_view.refresh(interaction)


class EventDateModal(discord.ui.Modal, title="Session Date"):
    def __init__(self, parent_view: EditSessionView):
        super().__init__()
        self.parent_view = parent_view
        current = parent_view.parent_view.event_date
        self.event_date_input = discord.ui.TextInput(
            label="Event Date/Time (UTC)", placeholder="YYYY-MM-DD HH:MM", max_length=16,
            default=current.strftime("%Y-%m-%d %H:%M") if isinstance(current, datetime) else None)
        self.add_item(self.event_date_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            event_date = parse_event_date(self.event_date_input.value)
        except ValueError:
            event_date = None
        if event_date is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {DATE_HINT}")
            return
        await self.parent_view.save(interaction, "Date changed.", event_date=event_date)


class RenameSessionModal(discord.ui.Modal, title="Rename Session"):
    def __init__(self, parent_view: EditSessionView):
        super().__init__()
        self.parent_view = parent_view
        self.new_name = discord.ui.TextInput(
            label="Session Name", default=parent_view.parent_view.session_name[:50], max_length=50)
        self.add_item(self.new_name)

    async def on_submit(self, interaction: discord.Interaction):
        name = self.new_name.value.strip()
        if not name:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The session needs a name.")
            return
        await self.parent_view.save(interaction, "Session renamed.", session_name=name)


class ConfirmDeleteView(ui_v2.MenuLayout):
    def __init__(self, parent_view: EditSessionView):
        super().__init__(timeout=confirm_timeout())
        self.parent_view = parent_view
        self.original_user_id = parent_view.original_user_id
        self.show(
            ui_v2.header(theme.warnIcon, "Delete Session"),
            ui_v2.text(f"**{parent_view.parent_view.session_name}** and its attendance will be deleted for good."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Delete", self._delete, emoji=theme.trashIcon,
                                   style=discord.ButtonStyle.danger)),
            color=theme.emColor2)

    async def _delete(self, interaction: discord.Interaction):
        from .attendance_ocr_parsers import delete_session
        session = self.parent_view.parent_view
        delete_session(session.session_id)
        await session.cog.show_session_selection_for_marking(
            interaction, session.alliance_id, notice=f"{theme.verifiedIcon} **{session.session_name}** deleted.")

    async def _back(self, interaction: discord.Interaction):
        await self.parent_view.display(interaction)


class PlayerFilterModal(discord.ui.Modal, title="Search Players"):
    def __init__(self, parent_view):
        super().__init__()
        self.parent_view = parent_view
        self.filter_input = discord.ui.TextInput(
            label="Name or ID", placeholder="Part of it is enough", required=False, max_length=100,
            default=parent_view.filter_text)
        self.add_item(self.filter_input)

    async def on_submit(self, interaction: discord.Interaction):
        await self.parent_view.search(interaction, self.filter_input.value.strip())


class PlayerSelectView(ui_v2.MenuLayout):
    """Marks players as present or absent. Nothing is stored until Save."""

    PAGE_SIZE = 25

    def __init__(self, players, alliance_name, session_name, cog, user_id, alliance_id, session_id=None,
                 is_edit=False, event_type="Other", event_date=None, event_subtype=None):
        super().__init__(timeout=menu_timeout())
        self.players = players  # [(fid, nickname, furnace level, status, points)]
        self.alliance_name = alliance_name
        self.session_name = session_name
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.session_id = session_id
        self.is_edit = is_edit
        self.event_type = event_type
        self.event_date = event_date
        self.event_subtype = event_subtype
        self.selected_players = {
            fid: {'nickname': nickname, 'attendance_type': status, 'points': points, 'last_event_attendance': None}
            for fid, nickname, _, status, points in players} if is_edit else {}
        self.pending_selections = set()  # picked in the dropdown, on any page
        self.filter_text = ""
        self.page = 0
        self._build()

    def _status(self, fid) -> str:
        return self.selected_players.get(fid, {}).get('attendance_type', 'not_recorded')

    def _filtered(self) -> list[tuple]:
        wanted = self.filter_text.lower()
        return [p for p in self.players if wanted in str(p[0]) or wanted in p[1].lower()]

    def _build(self, notice: str = ""):
        players = self._filtered()
        self.page = min(self.page, max(0, (len(players) - 1) // self.PAGE_SIZE))
        shown = players[self.page * self.PAGE_SIZE:(self.page + 1) * self.PAGE_SIZE]
        self._page_fids = {p[0] for p in shown}
        statuses = [self._status(p[0]) for p in self.players]
        present, absent = statuses.count('present'), statuses.count('absent')
        picked = len(self.pending_selections)
        options = [discord.SelectOption(
            label=nickname[:100], value=str(fid), emoji=self.cog._get_status_emoji(self._status(fid)),
            description=f"ID {fid} · {format_furnace_level(level)}",
            default=fid in self.pending_selections) for fid, nickname, level, _, _ in players]
        lines = [f"**{self.session_name}** · {event_text(self.event_type, self.event_subtype)}",
                 f"{theme.verifiedIcon} {present} present · {theme.deniedIcon} {absent} absent · "
                 f"⚪ {len(statuses) - present - absent} not marked"]
        if self.filter_text:
            lines.append(f"{theme.searchIcon} {count_text(len(players), 'player')} for \"{self.filter_text}\"")
        if picked:
            lines.append(f"{theme.pinIcon} {count_text(picked, 'player')} picked")
        nothing = picked == 0
        self.show(
            ui_v2.header(theme.editListIcon, f"Mark Attendance · {self.alliance_name}"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.text("\n".join(lines)),
            ui_v2.separator(),
            *ui_v2.paged_select("Pick players", options, self._on_pick, self.page, self._on_page,
                                name="Players", empty="No players found", min_values=0, max_values=len(shown) or 1),
            ui_v2.row(ui_v2.button("Present", self._present, emoji=theme.verifiedIcon, disabled=nothing,
                                   style=discord.ButtonStyle.success),
                      ui_v2.button("Absent", self._absent, emoji=theme.deniedIcon, disabled=nothing,
                                   style=discord.ButtonStyle.danger),
                      ui_v2.button("Unpick All", self._unpick, disabled=nothing),
                      ui_v2.button("Clear Search" if self.filter_text else "Search",
                                   self._clear_search if self.filter_text else self._search,
                                   emoji=theme.searchIcon)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Edit Session", self._edit, emoji=theme.settingsIcon),
                      ui_v2.button("Preview", self._preview, emoji=theme.chartIcon, disabled=not present + absent),
                      ui_v2.button("Save", self._save, emoji=theme.saveIcon, disabled=not present + absent,
                                   style=discord.ButtonStyle.primary)))

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def search(self, interaction: discord.Interaction, wanted: str):
        self.filter_text, self.page = wanted, 0
        await self.refresh(interaction)

    async def _on_pick(self, interaction: discord.Interaction):
        self.pending_selections -= self._page_fids
        self.pending_selections |= {int(value) for value in interaction.data["values"]}
        await self.refresh(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _search(self, interaction: discord.Interaction):
        await interaction.response.send_modal(PlayerFilterModal(self))

    async def _clear_search(self, interaction: discord.Interaction):
        await self.search(interaction, "")

    async def _unpick(self, interaction: discord.Interaction):
        self.pending_selections.clear()
        await self.refresh(interaction)

    async def _present(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BulkAttendanceModal(self))

    async def _absent(self, interaction: discord.Interaction):
        await self.mark(interaction, "absent", 0)

    async def mark(self, interaction: discord.Interaction, status: str, points: int):
        """Gives every picked player the same status and points."""
        names = {p[0]: p[1] for p in self.players}
        for fid in self.pending_selections:
            self.selected_players[fid] = {'nickname': names[fid], 'attendance_type': status, 'points': points,
                                          'last_event_attendance': None}
        notice = f"{theme.verifiedIcon} {count_text(len(self.pending_selections), 'player')} marked {status}"
        self.pending_selections.clear()
        await self.refresh(interaction, notice + (f" with {points:,} points." if points else "."))

    async def _edit(self, interaction: discord.Interaction):
        await EditSessionView(self).display(interaction)

    async def _preview(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("AttendanceReport").show_attendance_report(
            interaction, self.alliance_id, self.session_name, session_id=self.session_id, is_preview=True,
            selected_players=self.selected_players, marking_view=self)

    async def _save(self, interaction: discord.Interaction):
        await interaction.response.defer()
        await self.cog.process_attendance_results(interaction, self)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_session_selection_for_marking(interaction, self.alliance_id)


class BulkAttendanceModal(discord.ui.Modal):
    def __init__(self, parent_view: PlayerSelectView):
        super().__init__(title=f"Mark {count_text(len(parent_view.pending_selections), 'Player')} Present")
        self.parent_view = parent_view
        self.points_input = discord.ui.TextInput(
            label="Points for each of them", placeholder="100, 4.3K or 2.5M. Empty = 0.",
            required=False, max_length=15)
        self.add_item(self.points_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            points = parse_points(self.points_input.value) if self.points_input.value.strip() else 0
        except ValueError:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Write the points like 100, 4.3K or 2.5M.")
            return
        await self.parent_view.mark(interaction, "present", points)


class Attendance(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.setup_database()

    def _get_status_emoji(self, status):
        """Helper to get status emoji"""
        return {"present": f"{theme.verifiedIcon}", "absent": f"{theme.deniedIcon}", "not_recorded": "⚪"}.get(status, "❓")

    async def _get_alliance_name(self, alliance_id):
        """Helper to get alliance name"""
        with sqlite3.connect('db/alliance.sqlite') as db:
            cursor = db.cursor()
            cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
            result = cursor.fetchone()
            return result[0] if result else "Unknown Alliance"

    def _get_alliances_with_counts(self, alliances):
        """Get alliance member counts with optimized single query"""
        alliance_ids = [aid for aid, _ in alliances]
        alliances_with_counts = []

        # Validate that all alliance IDs are integers to prevent SQL injection
        if alliance_ids and not all(isinstance(aid, int) for aid in alliance_ids):
            raise ValueError("Invalid alliance IDs detected - all IDs must be integers")

        if alliance_ids:
            with sqlite3.connect('db/users.sqlite') as db:
                cursor = db.cursor()
                placeholders = ','.join('?' * len(alliance_ids))
                cursor.execute(f"""
                    SELECT alliance, COUNT(*)
                    FROM users
                    WHERE alliance IN ({placeholders})
                    GROUP BY alliance
                """, [str(aid) for aid in alliance_ids])
                counts = dict(cursor.fetchall())

            alliances_with_counts = [
                (aid, name, counts.get(str(aid), 0))
                for aid, name in alliances
            ]

        return alliances_with_counts

    def get_report_preferences(self, user_id) -> tuple[str, str]:
        """The user's (report type, sort order)."""
        with sqlite3.connect('db/attendance.sqlite') as db:
            row = db.execute("SELECT report_type, sort_preference FROM user_preferences WHERE user_id = ?",
                             (user_id,)).fetchone()
        report_type, sort_order = row or (None, None)
        return report_type or "text", sort_order if sort_order in SORT_ORDERS else "points_desc"

    def set_report_preference(self, user_id, name: str, value: str):
        """`name` is report_type or sort_preference."""
        with sqlite3.connect('db/attendance.sqlite') as db:
            db.execute(f"INSERT INTO user_preferences (user_id, {name}) VALUES (?, ?) "
                       f"ON CONFLICT(user_id) DO UPDATE SET {name} = excluded.{name}", (user_id, value))

    def setup_database(self):
        """Set up simplified attendance database with single table"""
        try:
            # Create attendance database if it doesn't exist
            if not os.path.exists("db/attendance.sqlite"):
                os.makedirs("db", exist_ok=True)
                sqlite3.connect("db/attendance.sqlite").close()
            
            with sqlite3.connect('db/attendance.sqlite') as attendance_db:
                cursor = attendance_db.cursor()
                
                # Create unified attendance records table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS attendance_records (
                        record_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        session_id TEXT NOT NULL,
                        session_name TEXT NOT NULL,
                        event_type TEXT NOT NULL DEFAULT 'Other',
                        event_date TIMESTAMP,
                        player_id TEXT NOT NULL,
                        player_name TEXT NOT NULL,
                        alliance_id TEXT NOT NULL,
                        alliance_name TEXT NOT NULL,
                        status TEXT NOT NULL,
                        points INTEGER DEFAULT 0,
                        marked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        marked_by TEXT,
                        marked_by_username TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(session_id, player_id)
                    )
                """)
                
                # Create indices for performance
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_session ON attendance_records(session_id)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_alliance ON attendance_records(alliance_id)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_created ON attendance_records(created_at)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_player ON attendance_records(player_id)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_event_type ON attendance_records(event_type)")

                # Migration: Add event_subtype column for legion tracking (Legion 1, Legion 2), NULL is unset
                try:
                    cursor.execute("SELECT event_subtype FROM attendance_records LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_records ADD COLUMN event_subtype TEXT DEFAULT NULL")
                    cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_event_subtype ON attendance_records(event_subtype)")

                try:
                    cursor.execute("SELECT was_walk_in FROM attendance_records LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_records ADD COLUMN was_walk_in INTEGER DEFAULT 0")

                try:
                    cursor.execute("SELECT alliance_rank FROM attendance_records LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_records ADD COLUMN alliance_rank INTEGER")

                # No-Shows: per-incident excuse flag + optional reason.
                try:
                    cursor.execute("SELECT excused FROM attendance_records LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_records ADD COLUMN excused INTEGER DEFAULT 0")
                    cursor.execute("ALTER TABLE attendance_records ADD COLUMN excused_reason TEXT")

                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS attendance_sessions (
                        session_id TEXT PRIMARY KEY,
                        event_type TEXT NOT NULL,
                        event_date TEXT,
                        event_date_confidence TEXT,
                        event_subtype TEXT,
                        alliance_id INTEGER NOT NULL,
                        awaiting_result INTEGER DEFAULT 1,
                        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                        closed_at TEXT
                    )
                """)
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_sessions_alliance "
                               "ON attendance_sessions(alliance_id)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_sessions_open "
                               "ON attendance_sessions(awaiting_result, event_type, event_date)")
                # Matches the OCR session-matching lookups (_find_open_session /
                # _find_closed_session / _would_be_absent_count) which filter on
                # alliance + event_type + awaiting_result together.
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_attendance_sessions_lookup "
                               "ON attendance_sessions(alliance_id, event_type, awaiting_result, event_date)")

                # Scoreboard cards from result mails: each row = one alliance card.
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS attendance_session_scoreboard (
                        session_id TEXT NOT NULL,
                        rank INTEGER NOT NULL,
                        legion TEXT,
                        tag TEXT,
                        name TEXT,
                        score INTEGER,
                        is_own_alliance INTEGER DEFAULT 0,
                        PRIMARY KEY (session_id, rank)
                    )
                """)
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_session_scoreboard_session "
                               "ON attendance_session_scoreboard(session_id)")

                # Battle stats from result mails (Total Fuel Used, etc.).
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS attendance_session_stats (
                        session_id TEXT NOT NULL,
                        stat_key TEXT NOT NULL,
                        stat_value INTEGER,
                        PRIMARY KEY (session_id, stat_key)
                    )
                """)
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_session_stats_session "
                               "ON attendance_session_stats(session_id)")

                # MVPs per stat — one row per (session, stat). mvp_fid is the
                # roster fid when fuzzy match succeeds, NULL otherwise.
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS attendance_session_mvps (
                        session_id TEXT NOT NULL,
                        stat_key TEXT NOT NULL,
                        mvp_name TEXT,
                        mvp_value INTEGER,
                        mvp_fid TEXT,
                        PRIMARY KEY (session_id, stat_key)
                    )
                """)
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_session_mvps_session "
                               "ON attendance_session_mvps(session_id)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_session_mvps_fid "
                               "ON attendance_session_mvps(mvp_fid)")

                # alliance_rank column on attendance_sessions (the alliance's own
                # standing in the event, separate from rows in the scoreboard).
                try:
                    cursor.execute("SELECT alliance_rank FROM attendance_sessions LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_sessions ADD COLUMN alliance_rank INTEGER")

                # event_time column on attendance_sessions (HH:MM UTC; the
                # specific time slot the event ran at, separate from event_date).
                try:
                    cursor.execute("SELECT event_time FROM attendance_sessions LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_sessions ADD COLUMN event_time TEXT")

                # origin column: NULL for legacy manually-marked sessions,
                # 'ocr' for sessions created via Screenshot Upload. The legacy
                # Mark Attendance UI redirects 'ocr' sessions to re-upload
                # instead of trying to edit fields it doesn't understand.
                try:
                    cursor.execute("SELECT origin FROM attendance_sessions LIMIT 1")
                except sqlite3.OperationalError:
                    cursor.execute("ALTER TABLE attendance_sessions ADD COLUMN origin TEXT")

                # Create user preferences table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS user_preferences (
                        user_id INTEGER PRIMARY KEY,
                        report_type TEXT DEFAULT 'text',
                        sort_preference TEXT DEFAULT 'points_desc'
                    )
                """)

                # Migration: Add sort_preference column if it doesn't exist
                try:
                    cursor.execute("SELECT sort_preference FROM user_preferences LIMIT 1")
                except sqlite3.OperationalError:
                    # Column doesn't exist, add it
                    cursor.execute("ALTER TABLE user_preferences ADD COLUMN sort_preference TEXT DEFAULT 'points_desc'")
                    logger.info("Added sort_preference column to user_preferences table")

                attendance_db.commit()
                
        except Exception as e:
            pass

    async def show_attendance_menu(self, interaction: discord.Interaction):
        """Opens the menu. With several alliances the user picks one first."""
        if interaction.guild is None:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} This works in a server, not in DMs.")
            return
        if not PermissionManager.is_admin(interaction.user.id)[0]:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Only bot admins can open Attendance.")
            return
        alliances, _ = PermissionManager.get_admin_alliances(interaction.user.id, interaction.guild.id)
        await self.show_attendance_hub(interaction, alliances[0][0] if len(alliances) == 1 else None)

    async def show_attendance_hub(self, interaction: discord.Interaction, alliance_id=None):
        alliances, _ = PermissionManager.get_admin_alliances(interaction.user.id, interaction.guild.id)
        await AttendanceHubView(self, interaction.user.id, alliance_id,
                                self._get_alliances_with_counts(alliances)).display(interaction)

    async def show_player_history_for(self, interaction: discord.Interaction, alliance_id: int):
        from .attendance_history import history_players, HistoryPlayerSelectView
        alliance_name = await self._get_alliance_name(alliance_id)
        players = await asyncio.to_thread(history_players, alliance_id)
        await HistoryPlayerSelectView(self, interaction.user.id, alliance_id, alliance_name,
                                      players).display(interaction)

    async def show_no_shows_for(self, interaction: discord.Interaction, alliance_id: int):
        from .attendance_no_shows import NoShowsView
        alliance_ids, is_global = PermissionManager.get_admin_alliance_ids(
            interaction.user.id, interaction.guild.id)
        if not is_global and alliance_id not in alliance_ids:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} You don't manage this alliance.")
            return
        view = NoShowsView(self, interaction.user.id, alliance_id, await self._get_alliance_name(alliance_id))
        await view.reload(interaction)

    async def show_session_selection_for_marking(self, interaction: discord.Interaction, alliance_id: int,
                                                 notice: str = ""):
        await SessionSelectView(self, interaction.user.id, alliance_id, await self._get_alliance_name(alliance_id),
                                list_sessions(alliance_id), notice=notice).display(interaction)

    def _session_origin(self, session_id) -> tuple[str | None, str | None]:
        """('ocr', 'bear' or None for sessions marked by hand, the OCR event type)"""
        with sqlite3.connect('db/attendance.sqlite') as db:
            return db.execute("SELECT origin, event_type FROM attendance_sessions WHERE session_id = ?",
                              (session_id,)).fetchone() or (None, None)

    async def show_attendance_marking(self, interaction: discord.Interaction, alliance_id: int, alliance_name: str,
                                      session_name: str, session_id: str = None, is_edit: bool = False,
                                      event_type: str = "Other", event_date: datetime = None,
                                      event_subtype: str = None):
        """The player list of a new session, or of a saved one. Sessions the bot read from screenshots open in
        their own editor, and bear hunts are changed in Bear Tracking."""
        async def back(i: discord.Interaction):
            await self.show_session_selection_for_marking(i, alliance_id)

        async def explain(title: str, content: str):
            await ui_v2.back_page(title, content, back, user_id=interaction.user.id,
                                  color=theme.emColor2).display(interaction)

        records = {}
        if is_edit and session_id:
            origin, ocr_event_type = self._session_origin(session_id)
            if origin == 'bear':
                await explain(f"{theme.bearTrapIcon} Managed by Bear Tracking",
                              "This event comes from a bear hunt. Change the hunt's players or damage in "
                              "**Bear Tracking** and it updates here.")
                return
            if origin == 'ocr':
                ocr_cog = self.bot.get_cog("AttendanceOCR")
                if ocr_cog and await ocr_cog.open_existing_session_editor(
                        interaction, session_id=session_id, event_type=ocr_event_type, alliance_id=alliance_id):
                    return
                await explain(f"{theme.warnIcon} Edit With a Screenshot",
                              "This event was read from screenshots. Upload one of them again in the Screenshot "
                              "Upload channel to change it.")
                return
            with sqlite3.connect('db/attendance.sqlite') as db:
                rows = db.execute("SELECT player_id, status, points, event_type, event_date, event_subtype "
                                  "FROM attendance_records WHERE session_id = ?", (session_id,)).fetchall()
            for player_id, status, points, _, _, _ in rows:
                if player_id.lstrip('-').isdigit():
                    records[int(player_id)] = (status, points)
            if rows:
                event_type, event_subtype = rows[0][3], rows[0][5]
                try:
                    event_date = event_date or datetime.fromisoformat(rows[0][4])
                except (TypeError, ValueError):
                    pass

        with sqlite3.connect('db/users.sqlite') as db:
            members = db.execute("SELECT fid, nickname, furnace_lv FROM users WHERE alliance = ? "
                                 "ORDER BY furnace_lv DESC, nickname", (alliance_id,)).fetchall()
        if not members:
            await explain(f"{theme.warnIcon} No Members",
                          f"**{alliance_name}** has no members to mark yet.")
            return
        players = [(fid, nickname, level, *records.get(fid, ('not_recorded', 0))) for fid, nickname, level in members]
        await PlayerSelectView(players, alliance_name, session_name, self, interaction.user.id, alliance_id,
                               session_id, is_edit, event_type=event_type, event_date=event_date,
                               event_subtype=event_subtype).display(interaction)

    async def process_attendance_results(self, interaction: discord.Interaction, marking: PlayerSelectView):
        """Saves what was marked and shows the result. The interaction is already deferred."""
        selected_players, session_id, is_edit = marking.selected_players, marking.session_id, marking.is_edit
        session_name, alliance_id, alliance_name = marking.session_name, marking.alliance_id, marking.alliance_name
        event_type, event_subtype, event_date = marking.event_type, marking.event_subtype, marking.event_date
        try:
            # Count attendance types
            present_count = sum(1 for p in selected_players.values() if p['attendance_type'] == 'present')
            absent_count = sum(1 for p in selected_players.values() if p['attendance_type'] == 'absent')

            # Create new session ID if not editing
            if not is_edit:
                # Create new session
                session_id = str(uuid.uuid4())

            # Save attendance records
            with sqlite3.connect('db/attendance.sqlite') as db:
                cursor = db.cursor()
                
                # First, if creating new session, insert all players as not_recorded
                if not is_edit:
                    # Get all alliance members
                    with sqlite3.connect('db/users.sqlite') as users_db:
                        users_cursor = users_db.cursor()
                        users_cursor.execute("""
                            SELECT fid, nickname, furnace_lv 
                            FROM users 
                            WHERE alliance = ? 
                            ORDER BY nickname
                        """, (alliance_id,))
                        all_members = users_cursor.fetchall()
                    
                    # Insert all members as not_recorded initially
                    for member in all_members:
                        member_fid, member_nickname, member_furnace_lv = member
                        cursor.execute("""
                            INSERT INTO attendance_records
                            (player_id, player_name, session_id, session_name, alliance_id, alliance_name,
                             status, points, event_type, event_subtype, event_date,
                             marked_at, marked_by, marked_by_username)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """, (
                            str(member_fid), member_nickname, session_id, session_name,
                            str(alliance_id), alliance_name,
                            'not_recorded', 0,
                            event_type, event_subtype,
                            event_date.isoformat() if event_date else datetime.utcnow().isoformat(),
                            datetime.utcnow().isoformat(),
                            str(interaction.user.id), interaction.user.name
                        ))
                
                # Now update with actual attendance data
                for fid, player_data in selected_players.items():
                    if player_data['attendance_type'] != 'not_recorded':
                        # First check if the player exists in attendance_records
                        cursor.execute("""
                            SELECT COUNT(*) FROM attendance_records
                            WHERE player_id = ? AND session_id = ?
                        """, (str(fid), session_id))
                        
                        exists = cursor.fetchone()[0] > 0
                        
                        if exists:
                            # Update the record with actual attendance
                            cursor.execute("""
                                UPDATE attendance_records 
                                SET status = ?, points = ?, marked_at = ?
                                WHERE player_id = ? AND session_id = ?
                            """, (
                                player_data['attendance_type'], 
                                player_data['points'],
                                datetime.utcnow().isoformat(),
                                str(fid), 
                                session_id
                            ))
                        else:
                            # Player doesn't exist (newly added to alliance), insert them
                            cursor.execute("""
                                INSERT INTO attendance_records 
                                (player_id, player_name, session_id, session_name, alliance_id, alliance_name,
                                 status, points, event_type, event_date, 
                                 marked_at, marked_by, marked_by_username)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """, (
                                str(fid), player_data['nickname'], session_id, session_name, 
                                str(alliance_id), alliance_name,
                                player_data['attendance_type'], player_data['points'], 
                                event_type, 
                                event_date.isoformat() if event_date else datetime.utcnow().isoformat(),
                                datetime.utcnow().isoformat(), 
                                str(interaction.user.id), interaction.user.name
                            ))
                
                db.commit()
            
            # Calculate total players
            if not is_edit:
                total_players = len(all_members)
            else:
                # For edit mode, get total count from the database
                with sqlite3.connect('db/users.sqlite') as users_db:
                    users_cursor = users_db.cursor()
                    users_cursor.execute("""
                        SELECT COUNT(*) FROM users WHERE alliance = ?
                    """, (alliance_id,))
                    total_players = users_cursor.fetchone()[0]
            
            actual_not_recorded = total_players - present_count - absent_count
            
            async def back(i: discord.Interaction):
                await self.show_session_selection_for_marking(i, alliance_id)

            await ui_v2.back_page(
                f"{theme.verifiedIcon} Attendance Saved",
                f"**{session_name}** · {alliance_name}\n"
                f"{event_text(event_type, event_subtype)} · {date_text(event_date) if event_date else 'Today'}\n\n"
                f"{theme.verifiedIcon} **Present:** {present_count}\n"
                f"{theme.deniedIcon} **Absent:** {absent_count}\n"
                f"⚪ **Not marked:** {actual_not_recorded}",
                back, user_id=interaction.user.id, color=theme.emColor3).display(interaction)

        except Exception as e:
            logger.exception(f"Saving attendance failed: {e}")
            print(f"[ERROR] Saving attendance failed: {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The attendance wasn't saved. "
                                          "The bot's log has the details.")


def list_sessions(alliance_id: int) -> list[dict]:
    """The alliance's sessions, newest first."""
    with sqlite3.connect('db/attendance.sqlite') as db:
        rows = db.execute("""
            SELECT session_id, session_name, event_type, event_subtype, MIN(event_date) AS session_date,
                   COUNT(DISTINCT player_id), SUM(CASE WHEN status != 'not_recorded' THEN 1 ELSE 0 END)
            FROM attendance_records
            WHERE alliance_id = ?
            GROUP BY session_id
            ORDER BY session_date DESC
        """, (str(alliance_id),)).fetchall()
    return [{'session_id': row[0], 'name': row[1], 'event_type': row[2], 'event_subtype': row[3],
             'date': re.split('[T ]', row[4])[0] if row[4] else "No date", 'player_count': row[5],
             'marked_count': row[6]} for row in rows]


class SessionSelectView(ui_v2.MenuLayout):
    """An alliance's sessions, newest first, to mark (Attendance) or to view (AttendanceReport)."""

    def __init__(self, cog, user_id, alliance_id, alliance_name, sessions, is_viewing=False, notice=""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.sessions = sessions
        self.is_viewing = is_viewing
        self.page = 0
        self._build(notice)

    def _build(self, notice: str = ""):
        icon, name = ((theme.eyesIcon, "View Attendance") if self.is_viewing
                      else (theme.editListIcon, "Mark Attendance"))
        options = []
        for session in self.sessions:
            label, event_icon = event_type_display(session['event_type'])
            legion = f" · {session['event_subtype']}" if session['event_subtype'] else ""
            options.append(discord.SelectOption(
                label=session['name'][:100], value=session['session_id'], emoji=event_icon,
                description=f"{session['date']} · {label}{legion} · "
                            f"{session['marked_count']}/{session['player_count']} marked"[:100]))
        if self.sessions:
            lead = f"{count_text(len(self.sessions), 'session')}, newest first."
        elif self.is_viewing:
            lead = "No sessions yet. **Mark Attendance** and **Screenshot Upload** create them."
        else:
            lead = "No sessions yet. **New Session** creates the first one."
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if not self.is_viewing:
            buttons.append(ui_v2.button("New Session", self._new, emoji=theme.addIcon,
                                        style=discord.ButtonStyle.primary))
        self.show(
            ui_v2.header(icon, f"{name} · {self.alliance_name}"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.text(lead),
            *(ui_v2.paged_select("Pick a session", options, self._on_select, self.page, self._on_page,
                                 name="Sessions") if options else []),
            ui_v2.separator(),
            ui_v2.row(*buttons))

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _new(self, interaction: discord.Interaction):
        await interaction.response.send_modal(SessionNameModal(self.alliance_id, self.cog))

    async def _on_select(self, interaction: discord.Interaction):
        await interaction.response.defer()
        session_id = interaction.data["values"][0]
        session = next(s for s in self.sessions if s['session_id'] == session_id)
        if self.is_viewing:
            await self.cog.show_attendance_report(interaction, self.alliance_id, session['name'],
                                                  session_id=session_id)
        else:
            await self.cog.show_attendance_marking(
                interaction, self.alliance_id, self.alliance_name, session['name'], session_id=session_id,
                is_edit=True, event_type=session['event_type'], event_subtype=session['event_subtype'])

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("Attendance").show_attendance_hub(interaction, self.alliance_id)


async def setup(bot):
    try:
        cog = Attendance(bot)
        await bot.add_cog(cog)
    except Exception as e:
        logger.error(f"Failed to load Attendance cog: {e}")
        print(f"[ERROR] Failed to load Attendance cog: {e}")