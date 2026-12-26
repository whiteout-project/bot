"""
Attendance report generator. Produces charts and summaries using matplotlib.
"""
import csv
import html
import io
import logging
import re
import sqlite3
import unicodedata
from datetime import datetime

import discord
from discord.ext import commands

from . import ui_v2
from .attendance import (MATPLOTLIB_AVAILABLE, SORT_ORDERS, SessionSelectView, event_text, event_type_display,
                         get_alliance_name, id_text, list_sessions, status_icon)
from .bear_track import _reshape_for_chart
from .pimp_my_bot import theme, menu_timeout

if MATPLOTLIB_AVAILABLE:
    import matplotlib
    matplotlib.use('Agg', force=False)  # like attendance.py, which also sets the fonts
    import matplotlib.pyplot as plt

logger = logging.getLogger('bot')


def split_pages(lines: list[str]) -> list[str]:
    """The lines as texts that each fit in one message."""
    pages = [""]
    for line in lines:
        if pages[-1] and len(pages[-1]) + len(line) > PAGE_TEXT:
            pages.append("")
        pages[-1] += line + "\n"
    return pages


PAGE_TEXT = 3000  # characters of players on one page, below Discord's 4000 per message
IMAGE_NAME = "attendance_report.png"
EXPORT_COLUMNS = ['ID', 'Nickname', 'Status', 'Points', 'Last Event Attendance', 'Marked By']


# A record is (player id, name, status, points, last time, event date, marked by).

def _status_text(status: str) -> str:
    return status.replace('_', ' ').title()


def _sortable_name(record) -> str:
    name = re.sub(r'[༺༻༈◈彡ミ~\{\}:\[\]]+', '', record[1] or "Unknown")
    return unicodedata.normalize('NFC', ' '.join(name.split())).lower()


def _status_rank(record) -> int:
    return {"present": 1, "absent": 2}.get(record[2], 3)


def _last_attended_key(record) -> tuple:
    last = record[4]
    last_rank = 0 if "Present" in last else 1 if "Absent" in last else 2
    return record[2] != "present", last_rank, -(record[3] or 0)


# One key per entry of SORT_ORDERS.
_SORT_KEYS = {
    "points_desc": lambda record: (_status_rank(record), -(record[3] or 0)),
    "name_asc": lambda record: (_status_rank(record), _sortable_name(record)),
    "name_asc_all": _sortable_name,
    "last_attended_first": _last_attended_key,
}


def _short_date(raw) -> str:
    try:
        return datetime.fromisoformat(str(raw).replace('Z', '+00:00')).strftime("%m/%d")
    except ValueError:
        return re.split('[T ]', str(raw))[0]


def _shaped_name(name: str) -> str:
    """Arabic letters joined and in reading order, for the text report."""
    if not re.search(r'[\u0600-\u06FF]', name):
        return name
    try:
        import arabic_reshaper
        from bidi.algorithm import get_display
        # The LEFT-TO-RIGHT MARKs keep the rest of the line in order.
        return f'\u200E{get_display(arabic_reshaper.reshape(name))}\u200E'
    except Exception:
        return name


def _player_line(record) -> str:
    fid, name, status, points, last, _, _ = record
    line = f"{status_icon(status)} **{_shaped_name(name or 'Unknown')}**{id_text(fid)}"
    if points:
        line += f" · {points:,} points"
    last_status, in_brackets, day = last.partition(" (")
    if in_brackets:
        icons = {_status_text(known): status_icon(known) for known in ("present", "absent", "not_recorded")}
        line += f" · last time {icons.get(last_status, last_status)} ({day}"
    elif last != "N/A":
        line += f" · {last.lower()}"
    return line


class AttendanceReportView(ui_v2.MenuLayout):
    """One session's report as pages of text or as a picture. Marking uses it as a preview of unsaved marks."""

    def __init__(self, cog, user_id, report: dict, marking_view=None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = user_id
        self.report = report
        self.marking_view = marking_view
        self.page = 0
        self._build()

    def picture(self) -> discord.File | None:
        return discord.File(io.BytesIO(self.report['image']), IMAGE_NAME) if self.report['image'] else None

    def _build(self):
        report, pages = self.report, self.report['pages']
        name = "Attendance Preview" if self.marking_view else "Attendance Report"
        buttons = [ui_v2.button("Back", self._back, emoji=theme.backIcon)]
        if not self.marking_view:
            buttons.append(ui_v2.button("Edit", self._edit, emoji=theme.editListIcon))
        buttons.append(ui_v2.button("Share", self._share, emoji=theme.exportIcon, style=discord.ButtonStyle.primary))
        self.show(
            ui_v2.header(theme.chartIcon, name),
            ui_v2.text(report['summary']),
            ui_v2.separator(),
            ui_v2.image(IMAGE_NAME) if report['image'] else ui_v2.text(pages[self.page]),
            ui_v2.note(f"Sorted: {SORT_ORDERS[report['sort']][0]}"),
            *([] if report['image'] else ui_v2.pager(
                self.page, len(pages), lambda i: self._go(i, self.page - 1), lambda i: self._go(i, self.page + 1))),
            ui_v2.separator(),
            ui_v2.row(*buttons))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction, self.picture())

    async def _go(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _edit(self, interaction: discord.Interaction):
        report = self.report
        await self.cog.bot.get_cog("Attendance").show_attendance_marking(
            interaction, report['alliance_id'], report['alliance_name'], report['session_name'],
            session_id=report['session_id'], is_edit=True)

    async def _share(self, interaction: discord.Interaction):
        await ShareReportView(self).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        if self.marking_view:
            await self.marking_view.refresh(interaction)
        else:
            await self.cog.show_session_selection(interaction, self.report['alliance_id'])


class ShareReportView(ui_v2.MenuLayout):
    """Sends a report as a file to the user's DMs, or posts it in a channel."""

    def __init__(self, parent: AttendanceReportView):
        super().__init__(timeout=menu_timeout())
        self.parent = parent
        self.original_user_id = parent.original_user_id
        formats = [
            discord.SelectOption(label="CSV", value="csv", description="For Excel or Google Sheets",
                                 emoji=theme.documentIcon),
            discord.SelectOption(label="TSV", value="tsv", description="Columns split by tabs", emoji=theme.listIcon),
            discord.SelectOption(label="HTML", value="html", description="A web page", emoji=theme.globeIcon)]
        blocks = [
            ui_v2.header(theme.exportIcon, "Share Report"),
            ui_v2.text(parent.report['summary']),
            ui_v2.separator(),
            ui_v2.text(f"{theme.documentIcon} **Get a File**\n-# It arrives in your DMs"),
            ui_v2.select("Pick a file type", formats, self._on_format)]
        if not parent.marking_view:
            channels = discord.ui.ChannelSelect(placeholder="Pick a channel",
                                                channel_types=[discord.ChannelType.text])
            channels.callback = self._on_channel
            blocks += [ui_v2.text(f"{theme.announceIcon} **Post to a Channel**\n-# Everyone there can read it"),
                       ui_v2.row(channels)]
        self.show(*blocks, ui_v2.separator(), ui_v2.row(ui_v2.button("Back", parent.refresh, emoji=theme.backIcon)))

    async def _on_format(self, interaction: discord.Interaction):
        report = self.parent.report
        await self.parent.cog.process_export(interaction, interaction.data["values"][0], report)

    async def _on_channel(self, interaction: discord.Interaction):
        await self.parent.cog.post_report_to_channel(interaction, int(interaction.data["values"][0]), self.parent)


def _table_export(report: dict, delimiter: str) -> str:
    def safe(text) -> str:
        """Text that a spreadsheet would run as a formula gets a ' in front."""
        text = str(text)
        return f"'{text}" if text.startswith(('=', '+', '-', '@', '\t', '\r')) else text

    output = io.StringIO()
    writer = csv.writer(output, delimiter=delimiter)
    writer.writerow(['Session Name:', safe(report['session_name'])])
    writer.writerow(['Alliance:', safe(report['alliance_name'])])
    writer.writerow(['Event Type:', event_type_display(report['event_type'])[0]])
    if report['event_date']:
        writer.writerow(['Event Date:', str(report['event_date']).split('T')[0]])
    writer.writerow(['Export Date:', datetime.now().strftime('%Y-%m-%d %H:%M:%S')])
    writer.writerow(['Total Players:', report['total_players']])
    writer.writerow(['Present:', report['present_count'], 'Absent:', report['absent_count']])
    writer.writerow([])
    writer.writerow(EXPORT_COLUMNS)
    for fid, name, status, points, last, _, marked_by in report['records']:
        writer.writerow([fid, safe(name), _status_text(status), points or 0, safe(last), safe(marked_by)])
    return output.getvalue()


def _html_export(report: dict) -> str:
    session_name, alliance_name = html.escape(report['session_name']), html.escape(report['alliance_name'])
    event_date = (f"        <p><strong>Event Date:</strong> {str(report['event_date']).split('T')[0]}</p>\n"
                  if report['event_date'] else "")
    rows = "".join(f"""            <tr>
                <td>{fid}</td>
                <td>{html.escape(str(name))}</td>
                <td class="{status.replace('_', '-')}">{_status_text(status)}</td>
                <td>{points or 0:,}</td>
                <td>{html.escape(str(last))}</td>
                <td>{html.escape(str(marked_by))}</td>
            </tr>
""" for fid, name, status, points, last, _, marked_by in report['records'])
    return f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Attendance Report - {alliance_name} - {session_name}</title>
    <style>
        body {{
            font-family: Arial, sans-serif;
            margin: 20px;
            background-color: #f5f5f5;
        }}
        .header {{
            background-color: #4CAF50;
            color: white;
            padding: 20px;
            border-radius: 5px;
            margin-bottom: 20px;
        }}
        .stats {{
            background-color: white;
            padding: 15px;
            border-radius: 5px;
            margin-bottom: 20px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }}
        table {{
            border-collapse: collapse;
            width: 100%;
            background-color: white;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }}
        th, td {{
            border: 1px solid #ddd;
            padding: 12px;
            text-align: left;
        }}
        th {{
            background-color: #4CAF50;
            color: white;
            font-weight: bold;
        }}
        tr:nth-child(even) {{
            background-color: #f9f9f9;
        }}
        tr:hover {{
            background-color: #f5f5f5;
        }}
        .present {{ color: #4CAF50; font-weight: bold; }}
        .absent {{ color: #f44336; font-weight: bold; }}
        .not-recorded {{ color: #9e9e9e; font-weight: bold; }}
        .footer {{
            text-align: center;
            margin-top: 20px;
            color: #666;
            font-size: 12px;
        }}
    </style>
</head>
<body>
    <div class="header">
        <h1>Attendance Report</h1>
        <h2>{alliance_name} - {session_name}</h2>
    </div>
    
    <div class="stats">
        <h3>Summary</h3>
        <p><strong>Event Type:</strong> {event_type_display(report['event_type'])[0]}</p>
{event_date}        <p><strong>Export Date:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
        <p><strong>Total Players:</strong> {report['total_players']}</p>
        <p>
            <span class="present">Present: {report['present_count']}</span> | 
            <span class="absent">Absent: {report['absent_count']}</span>
        </p>
    </div>
    
    <table>
        <thead>
            <tr>
                <th>ID</th>
                <th>Nickname</th>
                <th>Status</th>
                <th>Points</th>
                <th>Last Event Attendance</th>
                <th>Marked By</th>
            </tr>
        </thead>
        <tbody>
{rows}        </tbody>
    </table>
    
    <div class="footer">
        <p>Generated by Whiteout Discord Bot</p>
    </div>
</body>
</html>"""


def _draw_table(report: dict, is_preview: bool) -> bytes:
    """The report as a PNG table. A preview has fewer columns."""
    def cell(value, width=20):
        text = _reshape_for_chart(value)
        return '\n'.join(text[i:i + width] for i in range(0, len(text), width))

    if is_preview:
        headers = ["Player", "Status", "Points"]
        color, row_height, max_height, width, title_size = '#28a745', 0.5, 20, 10, 14
    else:
        headers = ["Player", "Status", "Last Event", "Points", "Marked By"]
        color, row_height, max_height, width, title_size = '#1f77b4', 0.6, 25, 13, 16
    table_data = []
    for _, name, status, points, last, _, marked_by in report['records']:
        cells = [cell(name or "Unknown"), cell(_status_text(status)), cell(f"{points or 0:,}")]
        if not is_preview:
            cells.insert(2, cell(last, width=40))
            cells.append(cell(marked_by or "Unknown"))
        table_data.append(cells)

    fig, ax = plt.subplots(figsize=(width, min(2 + len(table_data) * row_height, max_height)))
    # Close in finally so an error mid-render (table build / savefig)
    # never leaks the figure — matplotlib figures are process-global.
    try:
        ax.axis('off')
        title = (f"Attendance Report - {report['alliance_name']} | {report['session_name']} "
                 f"[{event_type_display(report['event_type'])[0]}]")
        if report['event_date']:
            title += f" | Date: {str(report['event_date'])[:10]}"
        ax.text(0.5, 0.98, title, transform=ax.transAxes, fontsize=title_size, color=color,
                ha='center', va='top', weight='bold')

        table = ax.table(
            cellText=table_data,
            colLabels=headers,
            cellLoc='left',
            loc='upper center',
            bbox=[0, -0.05, 1, 0.90],  # Move down and reduce height to avoid title
            colColours=[color] * len(headers)
        )
        table.auto_set_font_size(False)
        table.set_fontsize(12)
        table.scale(1, 1.5)
        if not is_preview:
            for row in range(len(table_data) + 1):
                table[(row, 2)].set_width(0.35)
                table[(row, 4)].set_width(0.25)

        picture = io.BytesIO()
        plt.savefig(picture, format='png', bbox_inches='tight')
    finally:
        plt.close(fig)
    return picture.getvalue()


class AttendanceReport(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    @staticmethod
    def _export_file(format_type: str, report: dict) -> discord.File:
        content = _html_export(report) if format_type == "html" else _table_export(
            report, '\t' if format_type == "tsv" else ',')
        name = f"attendance_{report['alliance_name']}_{report['session_name']}".replace(' ', '_')
        return discord.File(io.BytesIO(content.encode('utf-8')),
                            filename=f"{name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.{format_type}")

    async def post_report_to_channel(self, interaction: discord.Interaction, channel_id: int,
                                     view: AttendanceReportView):
        """Posts a report in a channel, as one message per page."""
        await interaction.response.defer(ephemeral=True)
        channel = interaction.guild.get_channel(channel_id)
        if not channel or not channel.permissions_for(interaction.guild.me).send_messages:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The bot can't write in <#{channel_id}>.")
            return
        if not channel.permissions_for(interaction.user).send_messages:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} You can't write in {channel.mention}.")
            return
        report, title = view.report, f"{theme.chartIcon} Attendance Report"
        try:
            if report['image']:
                await ui_v2.send(channel, ui_v2.post(title, report['summary'], ui_v2.image(IMAGE_NAME)),
                                 file=view.picture())
            else:
                pages = report['pages']
                for n, page in enumerate(pages, 1):
                    head = title if len(pages) == 1 else f"{title} {n}/{len(pages)}"
                    await ui_v2.send(channel, ui_v2.post(head, *([report['summary']] if n == 1 else []), page))
        except discord.HTTPException as e:
            logger.error(f"Posting an attendance report failed: {e}")
            print(f"[ERROR] Posting an attendance report failed: {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The report couldn't be posted in {channel.mention}.")
            return
        await ui_v2.tell(interaction, f"{theme.verifiedIcon} Posted in {channel.mention}.")

    async def process_export(self, interaction: discord.Interaction, format_type: str, report: dict):
        """Sends the report as a file to the user's DMs."""
        await interaction.response.defer(ephemeral=True)
        try:
            await interaction.user.send(
                f"{theme.chartIcon} **Attendance Report**\n"
                f"**Session:** {report['session_name']}\n"
                f"**Alliance:** {report['alliance_name']}\n"
                f"**Event:** {event_type_display(report['event_type'])[0]}",
                file=self._export_file(format_type, report))
        except discord.Forbidden:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} Your DMs are closed. Allow DMs from this server "
                                          "and try again.")
            return
        except Exception as e:
            logger.error(f"Attendance export failed: {e}")
            print(f"[ERROR] Attendance export failed: {e}")
            await ui_v2.tell(interaction, f"{theme.deniedIcon} The file couldn't be sent. The bot's log has the details.")
            return
        await ui_v2.tell(interaction, f"{theme.verifiedIcon} The {format_type.upper()} file is in your DMs.")

    @staticmethod
    def _saved_records(session_id):
        """A saved session's (event type, legion, date) and its marked players."""
        with sqlite3.connect('db/attendance.sqlite') as db:
            rows = db.execute("""
                SELECT player_id, player_name, status, points, event_type, event_date, marked_by_username, event_subtype
                FROM attendance_records
                WHERE session_id = ? AND status != 'not_recorded'
                ORDER BY points DESC, marked_at DESC
            """, (session_id,)).fetchall()
            if not rows:
                return None, None, None, []
            event_type, event_date, legion = rows[0][4], rows[0][5], rows[0][7]
            # Every player's latest record of an earlier event of this type.
            last_records = db.execute("""
                SELECT player_id, status, MAX(event_date) FROM attendance_records
                WHERE event_type = ? AND event_date < ? AND session_id != ?
                GROUP BY player_id
            """, (event_type, event_date, session_id))
            earlier = {player_id: f"{_status_text(status)} ({_short_date(day)})"
                       for player_id, status, day in last_records}
        if event_type and event_date:
            without_record = "New Player" if earlier else "First Event"
        else:
            without_record = "N/A"
        records = [(player_id, name, status, points, earlier.get(player_id, without_record), event_date, marked_by)
                   for player_id, name, status, points, _, _, marked_by, _ in rows]
        return event_type, legion, event_date, records

    async def show_attendance_report(self, interaction: discord.Interaction, alliance_id: int, session_name: str,
                                     session_id=None, marking_view=None):
        """A session's report the way the user likes it. With `marking_view` it previews the marks that
        aren't saved yet."""
        if not interaction.response.is_done():
            await interaction.response.defer()
        alliance_name = get_alliance_name(alliance_id)
        if marking_view:
            event_type, legion, event_date = (marking_view.event_type, marking_view.event_subtype,
                                              marking_view.event_date)
            records = [(fid, data['nickname'], data['attendance_type'], data['points'],
                        "N/A", event_date, None)
                       for fid, data in marking_view.selected_players.items() if data['attendance_type'] != 'not_recorded']
        else:
            event_type, legion, event_date, records = self._saved_records(session_id)

        if not records:
            async def back(i: discord.Interaction):
                await self.show_session_selection(i, alliance_id)

            await ui_v2.back_page(f"{theme.chartIcon} Attendance Report", f"Nobody is marked in **{session_name}** yet.",
                                  back, user_id=interaction.user.id).display(interaction)
            return

        report_type, sort = self.bot.get_cog("Attendance").get_report_preferences(interaction.user.id)
        records.sort(key=_SORT_KEYS[sort])
        present = sum(1 for r in records if r[2] == 'present')
        absent = sum(1 for r in records if r[2] == 'absent')
        report = {
            'alliance_id': alliance_id, 'alliance_name': alliance_name, 'session_id': session_id,
            'session_name': session_name, 'event_type': event_type or 'Other', 'event_date': event_date,
            'total_players': len(records), 'present_count': present, 'absent_count': absent,
            'records': records, 'sort': sort, 'image': None,
            'pages': split_pages([_player_line(r) for r in records]),
            'summary': (f"**{session_name}** · {alliance_name}\n"
                        f"{event_text(event_type, legion)}"
                        + (f" · {str(event_date)[:10]}" if event_date else "") + "\n"
                        f"{theme.verifiedIcon} {present} present · {theme.deniedIcon} {absent} absent"),
        }
        if report_type == "matplotlib" and MATPLOTLIB_AVAILABLE:
            try:
                report['image'] = _draw_table(report, is_preview=marking_view is not None)
            except Exception as e:
                logger.error(f"Attendance report picture failed, showing text: {e}")
                print(f"[ERROR] Attendance report picture failed, showing text: {e}")
        view = AttendanceReportView(self, interaction.user.id, report, marking_view)
        await view.display(interaction, view.picture())

    async def show_session_selection(self, interaction: discord.Interaction, alliance_id: int):
        await SessionSelectView(self, interaction.user.id, alliance_id, get_alliance_name(alliance_id),
                                list_sessions(alliance_id), is_viewing=True).display(interaction)


async def setup(bot):
    try:
        cog = AttendanceReport(bot)
        await bot.add_cog(cog)
    except Exception as e:
        logger.error(f"Failed to load AttendanceReport cog: {e}")
        print(f"[ERROR] Failed to load AttendanceReport cog: {e}")