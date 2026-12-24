"""
Attendance report generator. Produces charts and summaries using matplotlib.
"""
import discord
from discord.ext import commands
import sqlite3
import logging
from datetime import datetime
import re
import csv
import io
from io import BytesIO
import os
from . import ui_v2
from .attendance import SORT_ORDERS, SessionSelectView, event_text, event_type_display, id_text, list_sessions
from .bear_track import _reshape_for_chart
from .pimp_my_bot import theme, menu_timeout

logger = logging.getLogger('bot')

try:
    import matplotlib
    matplotlib.use('Agg', force=False)  # non-interactive backend; avoids Tkinter (fatal off the main thread on Windows)
    import matplotlib.pyplot as plt
    import matplotlib.font_manager as fm
    import arabic_reshaper
    from bidi.algorithm import get_display
    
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
    logger.info("Matplotlib not available - using text attendance reports only")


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
        return discord.File(BytesIO(self.report['image']), IMAGE_NAME) if self.report['image'] else None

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
            *([] if report['image'] else ui_v2.pager(self.page, len(pages), self._prev, self._next)),
            ui_v2.separator(),
            ui_v2.row(*buttons))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction, self.picture())

    async def _prev(self, interaction: discord.Interaction):
        self.page -= 1
        await self.refresh(interaction)

    async def _next(self, interaction: discord.Interaction):
        self.page += 1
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
        self.show(*blocks, ui_v2.separator(), ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _on_format(self, interaction: discord.Interaction):
        report = self.parent.report
        await self.parent.cog.process_export(interaction, interaction.data["values"][0], report['records'], report)

    async def _on_channel(self, interaction: discord.Interaction):
        await self.parent.cog.post_report_to_channel(interaction, int(interaction.data["values"][0]), self.parent)

    async def _back(self, interaction: discord.Interaction):
        await self.parent.refresh(interaction)


class AttendanceReport(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    def _get_status_emoji(self, status):
        """Helper to get status emoji. 'registered' is the transient pre-result
        state used by OCR sessions before their result mail is uploaded."""
        return {
            "present": f"{theme.verifiedIcon}",
            "absent": f"{theme.deniedIcon}",
            "not_recorded": "⚪",
            "registered": f"{theme.timeIcon}",
        }.get(status, "❓")

    def _format_last_attendance(self, last_attendance):
        """Helper to format last attendance with emojis"""
        if last_attendance == "N/A" or "(" not in last_attendance:
            return last_attendance

        replacements = [
            ("present", f"{theme.verifiedIcon}"), ("Present", f"{theme.verifiedIcon}"),
            ("absent", f"{theme.deniedIcon}"), ("Absent", f"{theme.deniedIcon}"),
            ("not_recorded", "⚪"), ("Not Recorded", "⚪"), ("not recorded", "⚪")
        ]

        for old, new in replacements:
            last_attendance = last_attendance.replace(old, new)
        return last_attendance

    def _fix_arabic_text(self, text):
        """Fix Arabic text for proper display in text reports"""
        if not text:
            return text
        if re.search(r'[\u0600-\u06FF]', text):
            try:
                import arabic_reshaper
                from bidi.algorithm import get_display
                reshaped = arabic_reshaper.reshape(text)
                display_text = get_display(reshaped)
                # Use LEFT-TO-RIGHT MARK to force LTR context
                return f'\u200E{display_text}\u200E'
            except Exception:
                return text
        return text

    async def _get_alliance_name(self, alliance_id):
        """Helper to get alliance name"""
        with sqlite3.connect('db/alliance.sqlite') as db:
            cursor = db.cursor()
            cursor.execute("SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,))
            result = cursor.fetchone()
            return result[0] if result else "Unknown Alliance"

    def _resolve_session_id(self, alliance_id, session_name):
        """Session id for this alliance's session by name, or None."""
        try:
            with sqlite3.connect('db/attendance.sqlite') as db:
                row = db.execute(
                    "SELECT session_id FROM attendance_records "
                    "WHERE session_name = ? AND alliance_id = ? LIMIT 1",
                    (session_name, str(alliance_id))).fetchone()
            return row[0] if row else None
        except Exception:
            return None

    def _get_sort_function(self, sort_preference):
        """Get sorting function based on user preference"""
        if sort_preference == "name_asc":
            def sort_key(record):
                attendance_type = record[2]
                nickname = record[1] or "Unknown"

                import unicodedata
                import re

                sortable_name = re.sub(r'[༺༻༈◈彡ミ~\{\}:\[\]]+', '', nickname)
                sortable_name = ' '.join(sortable_name.split())
                sortable_name = unicodedata.normalize('NFC', sortable_name).lower()

                type_priority = {"present": 1, "absent": 2}.get(attendance_type, 3)
                return (type_priority, sortable_name)
            return sort_key

        elif sort_preference == "name_asc_all":
            def sort_key(record):
                nickname = record[1] or "Unknown"

                import unicodedata
                import re

                sortable_name = re.sub(r'[༺༻༈◈彡ミ~\{\}:\[\]]+', '', nickname)
                sortable_name = ' '.join(sortable_name.split())
                sortable_name = unicodedata.normalize('NFC', sortable_name).lower()

                return sortable_name
            return sort_key

        elif sort_preference == "last_attended_first":
            def sort_key(record):
                attendance_type = record[2]
                last_attendance = record[4] or "N/A"
                points = record[3] or 0

                current_present = (attendance_type == "present")

                # Determine last attendance status
                if "Present" in last_attendance:
                    last_status = "present"
                elif "Absent" in last_attendance:
                    last_status = "absent"
                else:
                    last_status = "not_recorded"

                # Priority groups
                if current_present:
                    if last_status == "present":
                        priority = 1
                    elif last_status == "absent":
                        priority = 2
                    else:
                        priority = 3
                else:
                    if last_status == "present":
                        priority = 4
                    elif last_status == "absent":
                        priority = 5
                    else:
                        priority = 6

                return (priority, -points)
            return sort_key

        else:
            def sort_key(record):
                attendance_type = record[2]
                points = record[3] or 0
                type_priority = {"present": 1, "absent": 2}.get(attendance_type, 3)
                return (type_priority, -points)
            return sort_key

    async def generate_csv_export(self, records, session_info):
        """Generate CSV export file"""
        output = io.StringIO()
        writer = csv.writer(output)
        
        # Write metadata
        writer.writerow(['Session Name:', session_info['session_name']])
        writer.writerow(['Alliance:', session_info['alliance_name']])
        writer.writerow(['Event Type:', event_type_display(session_info.get('event_type') or 'Other')[0]])
        if session_info.get('event_date'):
            writer.writerow(['Event Date:', session_info['event_date'].split('T')[0] if isinstance(session_info['event_date'], str) else session_info['event_date']])
        writer.writerow(['Export Date:', datetime.now().strftime('%Y-%m-%d %H:%M:%S')])
        writer.writerow(['Total Players:', session_info['total_players']])
        writer.writerow(['Present:', session_info['present_count'], 'Absent:', session_info['absent_count']])
        writer.writerow([])
        
        # Write headers
        writer.writerow(['ID', 'Nickname', 'Status', 'Points', 'Last Event Attendance', 'Marked By'])
        
        # Write data
        for record in records:
            writer.writerow([
                record[0],  # ID
                record[1],  # Nickname
                record[2].replace('_', ' ').title(),  # Status
                record[3] if record[3] else 0,  # Points
                record[4] if record[4] else 'N/A',  # Last Event
                record[6]   # Marked By
            ])
        
        output.seek(0)
        filename = f"attendance_{session_info['alliance_name'].replace(' ', '_')}_{session_info['session_name'].replace(' ', '_')}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        return discord.File(io.BytesIO(output.getvalue().encode('utf-8')), filename=filename)

    async def generate_tsv_export(self, records, session_info):
        """Generate TSV export file"""
        output = io.StringIO()
        writer = csv.writer(output, delimiter='\t')
        
        # Write metadata
        writer.writerow(['Session Name:', session_info['session_name']])
        writer.writerow(['Alliance:', session_info['alliance_name']])
        writer.writerow(['Event Type:', event_type_display(session_info.get('event_type') or 'Other')[0]])
        if session_info.get('event_date'):
            writer.writerow(['Event Date:', session_info['event_date'].split('T')[0] if isinstance(session_info['event_date'], str) else session_info['event_date']])
        writer.writerow(['Export Date:', datetime.now().strftime('%Y-%m-%d %H:%M:%S')])
        writer.writerow(['Total Players:', session_info['total_players']])
        writer.writerow(['Present:', session_info['present_count'], 'Absent:', session_info['absent_count']])
        writer.writerow([])  # Empty row
        
        # Write headers
        writer.writerow(['ID', 'Nickname', 'Status', 'Points', 'Last Event Attendance', 'Marked By'])
        
        # Write data
        for record in records:
            writer.writerow([
                record[0],  # ID
                record[1],  # Nickname
                record[2].replace('_', ' ').title(),  # Status
                record[3] if record[3] else 0,  # Points
                record[4] if record[4] else 'N/A',  # Last Event
                record[6]   # Marked By
            ])
        
        output.seek(0)
        filename = f"attendance_{session_info['alliance_name'].replace(' ', '_')}_{session_info['session_name'].replace(' ', '_')}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.tsv"
        return discord.File(io.BytesIO(output.getvalue().encode('utf-8')), filename=filename)

    async def generate_html_export(self, records, session_info):
        """Generate HTML export file"""
        html_content = f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Attendance Report - {session_info['alliance_name']} - {session_info['session_name']}</title>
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
        <h2>{session_info['alliance_name']} - {session_info['session_name']}</h2>
    </div>
    
    <div class="stats">
        <h3>Summary</h3>
        <p><strong>Event Type:</strong> {event_type_display(session_info.get('event_type') or 'Other')[0]}</p>
        {'<p><strong>Event Date:</strong> ' + (session_info['event_date'].split('T')[0] if isinstance(session_info.get('event_date'), str) else str(session_info.get('event_date', ''))) + '</p>' if session_info.get('event_date') else ''}
        <p><strong>Export Date:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
        <p><strong>Total Players:</strong> {session_info['total_players']}</p>
        <p>
            <span class="present">Present: {session_info['present_count']}</span> | 
            <span class="absent">Absent: {session_info['absent_count']}</span>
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
"""
        
        # Add data rows
        for record in records:
            status = record[2]
            status_class = status.replace('_', '-')
            status_display = status.replace('_', ' ').title()
            
            html_content += f"""            <tr>
                <td>{record[0]}</td>
                <td>{record[1]}</td>
                <td class="{status_class}">{status_display}</td>
                <td>{record[3] if record[3] else 0:,}</td>
                <td>{record[4] if record[4] else 'N/A'}</td>
                <td>{record[6]}</td>
            </tr>
"""
        
        html_content += """        </tbody>
    </table>
    
    <div class="footer">
        <p>Generated by Whiteout Discord Bot</p>
    </div>
</body>
</html>"""
        
        filename = f"attendance_{session_info['alliance_name'].replace(' ', '_')}_{session_info['session_name'].replace(' ', '_')}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.html"
        return discord.File(io.BytesIO(html_content.encode('utf-8')), filename=filename)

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

    async def process_export(self, interaction: discord.Interaction, format_type: str, records, session_info):
        """Sends the report as a file to the user's DMs."""
        await interaction.response.defer(ephemeral=True)
        make_file = {"csv": self.generate_csv_export, "tsv": self.generate_tsv_export,
                     "html": self.generate_html_export}[format_type]
        try:
            await interaction.user.send(
                f"{theme.chartIcon} **Attendance Report**\n"
                f"**Session:** {session_info['session_name']}\n"
                f"**Alliance:** {session_info['alliance_name']}\n"
                f"**Event:** {event_type_display(session_info['event_type'])[0]}",
                file=await make_file(records, session_info))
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

    async def _saved_records(self, session_id):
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
        records = []
        for player_id, name, status, points, _, _, marked_by, _ in rows:
            last = await self.fetch_last_event_attendance(
                player_id, event_type, event_date, session_id) if event_type and event_date else "N/A"
            records.append((player_id, name, status, points, last, event_date, marked_by))
        return event_type, legion, event_date, records

    def _player_line(self, record) -> str:
        fid, name, status, points, last, _, _ = record
        line = f"{self._get_status_emoji(status)} **{self._fix_arabic_text(name or 'Unknown')}**{id_text(fid)}"
        if points:
            line += f" · {points:,} points"
        if last and last != "N/A":
            line += f" · last time {self._format_last_attendance(last)}" if "(" in last else f" · {last.lower()}"
        return line

    async def show_attendance_report(self, interaction: discord.Interaction, alliance_id: int, session_name: str,
                                     is_preview=False, selected_players=None, session_id=None, marking_view=None):
        """A session's report the way the user likes it. A preview shows the marks that aren't saved yet."""
        if not interaction.response.is_done():
            await interaction.response.defer()
        alliance_name = await self._get_alliance_name(alliance_id)
        if is_preview:
            event_type, legion, event_date = (marking_view.event_type, marking_view.event_subtype,
                                              marking_view.event_date)
            records = [(fid, data['nickname'], data['attendance_type'], data['points'],
                        data.get('last_event_attendance') or "N/A", event_date, None)
                       for fid, data in selected_players.items() if data['attendance_type'] != 'not_recorded']
        else:
            session_id = session_id or self._resolve_session_id(alliance_id, session_name)
            event_type, legion, event_date, records = await self._saved_records(session_id)

        if not records:
            async def back(i: discord.Interaction):
                await self.show_session_selection(i, alliance_id)

            await ui_v2.back_page(f"{theme.chartIcon} Attendance Report", f"Nobody is marked in **{session_name}** yet.",
                                  back, user_id=interaction.user.id).display(interaction)
            return

        report_type, sort = self.bot.get_cog("Attendance").get_report_preferences(interaction.user.id)
        records.sort(key=self._get_sort_function(sort))
        present = sum(1 for r in records if r[2] == 'present')
        absent = sum(1 for r in records if r[2] == 'absent')
        report = {
            'alliance_id': alliance_id, 'alliance_name': alliance_name, 'session_id': session_id,
            'session_name': session_name, 'event_type': event_type or 'Other', 'event_date': event_date,
            'total_players': len(records), 'present_count': present, 'absent_count': absent,
            'records': records, 'sort': sort, 'image': None,
            'pages': split_pages([self._player_line(r) for r in records]),
            'summary': (f"**{session_name}** · {alliance_name}\n"
                        f"{event_text(event_type, legion)}"
                        + (f" · {str(event_date)[:10]}" if event_date else "") + "\n"
                        f"{theme.verifiedIcon} {present} present · {theme.deniedIcon} {absent} absent"),
        }
        if report_type == "matplotlib" and MATPLOTLIB_AVAILABLE:
            try:
                report['image'] = self._draw_table(report, is_preview)
            except Exception as e:
                logger.error(f"Attendance report picture failed, showing text: {e}")
                print(f"[ERROR] Attendance report picture failed, showing text: {e}")
        view = AttendanceReportView(self, interaction.user.id, report, marking_view)
        await view.display(interaction, view.picture())

    def _draw_table(self, report: dict, is_preview: bool) -> bytes:
        """The report as a PNG table."""
        # Generate Matplotlib table image - different headers for preview vs full
        if is_preview:
            headers = ["Player", "Status", "Points"]
            table_color = '#28a745'  # Green for preview
        else:
            headers = ["Player", "Status", "Last Event", "Points", "Marked By"]
            table_color = '#1f77b4'  # Blue for full report
        table_data = []

        fix_arabic = _reshape_for_chart  # version-gated: matplotlib 3.11+ shapes RTL itself

        def wrap_text(text, width=20):
            if not text:
                return ""
            lines = []
            for part in str(text).split('\n'):
                while len(part) > width:
                    lines.append(part[:width])
                    part = part[width:]
                lines.append(part)
            return '\n'.join(lines)

        for row in report['records']:
            if is_preview:
                # Preview mode - 3 columns
                status_display = {
                    "present": "Present",
                    "absent": "Absent"
                }.get(row[2], row[2])

                table_data.append([
                    wrap_text(fix_arabic(row[1] or "Unknown")),
                    wrap_text(fix_arabic(status_display)),
                    wrap_text(f"{row[3]:,}" if row[3] else "0")
                ])
            else:
                # Full report - 5 columns (Date column removed)
                table_data.append([
                    wrap_text(fix_arabic(row[1] or "Unknown")),
                    wrap_text(fix_arabic(row[2].replace('_', ' ').title())),
                    wrap_text(fix_arabic(row[4] if row[4] else "N/A"), width=40),
                    wrap_text(f"{row[3]:,}" if row[3] else "0"),
                    wrap_text(fix_arabic(row[6] or "Unknown"))
                ])

        # Calculate figure height based on number of rows
        row_height = 0.6 if not is_preview else 0.5
        header_height = 2
        fig_height = min(header_height + len(table_data) * row_height, 25 if not is_preview else 20)

        # Adjust figure width for preview mode
        fig_width = 10 if is_preview else 13

        fig, ax = plt.subplots(figsize=(fig_width, fig_height))
        # Close in finally so an error mid-render (table build / savefig)
        # never leaks the figure — matplotlib figures are process-global.
        try:
            ax.axis('off')

            title_text = (f"Attendance Report - {report['alliance_name']} | {report['session_name']} "
                          f"[{event_type_display(report['event_type'])[0]}]")
            if report['event_date']:
                title_text += f" | Date: {str(report['event_date'])[:10]}"

            ax.text(0.5, 0.98, title_text,
                   transform=ax.transAxes, fontsize=16 if not is_preview else 14, color=table_color,
                   ha='center', va='top', weight='bold')

            # Create table with adjusted position to avoid title overlap
            table = ax.table(
                cellText=table_data,
                colLabels=headers,
                cellLoc='left',
                loc='upper center',
                bbox=[0, -0.05, 1, 0.90],  # Move down and reduce height to avoid title
                colColours=[table_color]*len(headers)
            )
            table.auto_set_font_size(False)
            table.set_fontsize(12)
            table.scale(1, 1.5)

            # Set larger width for columns - only for full report
            if not is_preview:
                nrows = len(table_data) + 1
                for row in range(nrows):
                    cell = table[(row, 2)]
                    cell.set_width(0.35)
                    cell = table[(row, 4)]
                    cell.set_width(0.25)

            img_buffer = BytesIO()
            plt.savefig(img_buffer, format='png', bbox_inches='tight')
        finally:
            plt.close(fig)
        return img_buffer.getvalue()

    async def fetch_last_event_attendance(self, player_id: str, event_type: str, event_date: str, session_id: str):
        """Fetch the last attendance for a player of the same event type before the current event date"""
        try:
            with sqlite3.connect('db/attendance.sqlite') as db:
                cursor = db.cursor()
                # Get the last attendance of the same event type before the current event date
                cursor.execute("""
                    SELECT status, event_date 
                    FROM attendance_records 
                    WHERE player_id = ? 
                    AND event_type = ? 
                    AND event_date < ?
                    AND session_id != ?
                    ORDER BY event_date DESC 
                    LIMIT 1
                """, (player_id, event_type, event_date, session_id))
                
                result = cursor.fetchone()
                if result:
                    status, last_date = result
                    # Format the date
                    try:
                        if isinstance(last_date, str):
                            last_date_obj = datetime.fromisoformat(last_date.replace('Z', '+00:00'))
                        else:
                            last_date_obj = last_date
                        date_str = last_date_obj.strftime("%m/%d")
                    except Exception:
                        # Fallback for unparseable dates
                        if isinstance(last_date, str):
                            date_str = last_date.split('T')[0] if 'T' in last_date else last_date.split()[0] if ' ' in last_date else last_date
                        else:
                            date_str = str(last_date)
                    
                    status_display = status.replace('_', ' ').title()
                    return f"{status_display} ({date_str})"
                else:
                    # No record found - check if there are ANY previous events of this type
                    cursor.execute("""
                        SELECT COUNT(DISTINCT session_id) 
                        FROM attendance_records 
                        WHERE event_type = ? 
                        AND event_date < ?
                        AND session_id != ?
                    """, (event_type, event_date, session_id))
                    
                    event_count = cursor.fetchone()
                    if event_count and event_count[0] > 0:
                        # There were previous events of this type, but player wasn't in them
                        # This could mean they're new to the alliance
                        return "New Player"
                    else:
                        # This is the first event of this type
                        return "First Event"
        except Exception as e:
            logger.error(f"Error fetching last attendance: {e}")
            print(f"Error fetching last attendance: {e}")
            return "N/A"

    async def show_session_selection(self, interaction: discord.Interaction, alliance_id: int):
        await SessionSelectView(self, interaction.user.id, alliance_id, await self._get_alliance_name(alliance_id),
                                list_sessions(alliance_id), is_viewing=True).display(interaction)


async def setup(bot):
    try:
        cog = AttendanceReport(bot)
        await bot.add_cog(cog)
    except Exception as e:
        logger.error(f"Failed to load AttendanceReport cog: {e}")
        print(f"[ERROR] Failed to load AttendanceReport cog: {e}")