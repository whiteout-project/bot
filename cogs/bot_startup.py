"""
Startup DM and orphan detection. Sends status reports to admins and detects orphaned users.
"""
import discord
from discord.ext import commands
from discord import app_commands
import sqlite3
import logging
from contextlib import closing
from . import ui_v2
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, theme, menu_timeout

logger = logging.getLogger('bot')

REPO = "https://github.com/whiteout-project/bot"
DISCORD = "https://discord.gg/apYByj6K2m"
ALLIANCES_PER_MESSAGE = 15


class OrphanView(ui_v2.MenuLayout):
    """Sent to the Global Admins when members are linked to alliances that no longer exist."""

    def __init__(self, cog, orphans: dict):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.orphans = orphans  # {alliance id: [(fid, name), ...]}, shared by every admin's message
        self.group = "all"
        self.page = self.alliance_page = 0
        self._build()

    def _members(self) -> list[tuple]:
        if self.group in self.orphans:
            return self.orphans[self.group]
        return [member for members in self.orphans.values() for member in members]

    def _build(self, notice: str = ""):
        if self.group not in self.orphans:
            self.group = "all"
        members = self._members()
        total = sum(map(len, self.orphans.values()))
        groups = [discord.SelectOption(label=f"All {count_text(total, 'member')}", value="all")]
        groups += [discord.SelectOption(label=f"Alliance ID {aid}"[:100], value=str(aid),
                                        description=count_text(len(names), "member"))
                   for aid, names in self.orphans.items()]
        for option in groups:
            option.default = option.value == self.group
        alliances = [discord.SelectOption(label=name[:100], value=str(aid))
                     for aid, name in PermissionManager.list_alliances()]
        self.show(
            ui_v2.header(theme.warnIcon, "Members Without an Alliance"),
            ui_v2.text(f"{notice}\n" * bool(notice) + f"{count_text(total, 'member')} belonged to alliances that no "
                       f"longer exist. They can't join another alliance until you move or delete them."),
            ui_v2.separator(),
            *ui_v2.paged_select("Pick who to handle", groups, self._on_group, self.page, self._on_page),
            ui_v2.listing([f"{discord.utils.escape_markdown(str(name))} · `{fid}`" for fid, name in members],
                          "members", 800),
            ui_v2.separator(),
            *ui_v2.paged_select(f"Move {count_text(len(members), 'member')} to", alliances, self._on_move,
                                self.alliance_page, self._on_alliance_page, name="Alliances", empty="No alliances yet"),
            ui_v2.row(ui_v2.button("Leave as Is", self._dismiss),
                      ui_v2.button(f"Delete {count_text(len(members), 'Member')}", self._ask_delete,
                                   emoji=theme.trashIcon, style=discord.ButtonStyle.danger)),
            color=theme.emColor2)

    async def refresh(self, interaction: discord.Interaction, notice: str = ""):
        self._build(notice)
        await self.display(interaction)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        done = self.cog.orphan_resolution
        if done is None:
            return True
        await ui_v2.notice(f"**{done['by']}** already handled this: {done['action']}",
                           title=f"{theme.verifiedIcon} Already Done", color=theme.emColor3).display(interaction)
        return False

    async def _on_group(self, interaction: discord.Interaction):
        self.group = interaction.data["values"][0]
        await self.refresh(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _on_alliance_page(self, interaction: discord.Interaction, page: int):
        self.alliance_page = page
        await self.refresh(interaction)

    async def _handle(self, interaction: discord.Interaction, sql: str, args: tuple, action: str):
        """Runs `sql` for every member of the picked group, and takes the group off the list."""
        with closing(sqlite3.connect('db/users.sqlite', timeout=30.0)) as conn, conn:
            conn.executemany(sql, [(*args, fid) for fid, _ in self._members()])
        if self.group in self.orphans:
            del self.orphans[self.group]
        else:
            self.orphans.clear()
        if self.orphans:
            await self.refresh(interaction, f"{theme.verifiedIcon} {action}")
        else:
            await self._finish(interaction, action)

    async def _finish(self, interaction: discord.Interaction, action: str):
        self.cog.orphan_resolution = {"by": interaction.user.display_name, "action": action}
        await ui_v2.notice(action, title=f"{theme.verifiedIcon} Done", color=theme.emColor3).display(interaction)

    async def _on_move(self, interaction: discord.Interaction):
        alliance_id = interaction.data["values"][0]
        name = next((name for aid, name in PermissionManager.list_alliances() if str(aid) == alliance_id), None)
        if name is None:
            await self.refresh(interaction, f"{theme.deniedIcon} That alliance is gone.")
            return
        await self._handle(interaction, "UPDATE users SET alliance = ? WHERE fid = ?", (alliance_id,),
                           f"Moved {count_text(len(self._members()), 'member')} to {name}.")

    async def _ask_delete(self, interaction: discord.Interaction):
        who = count_text(len(self._members()), "member")

        async def delete(clicked: discord.Interaction):
            if await self.interaction_check(clicked):
                await self._handle(clicked, "DELETE FROM users WHERE fid = ?", (), f"Deleted {who}.")

        await ui_v2.ConfirmPage("Delete Members", f"{who} will be deleted from the bot.", "Delete", delete,
                                self.refresh).display(interaction)

    async def _dismiss(self, interaction: discord.Interaction):
        await self._finish(interaction, "The members stay in the database. The bot asks again after its next start.")


class BotStartup(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.orphan_resolution = None  # who handled the members without an alliance, and how

    def get_orphaned_users(self) -> dict:
        """Returns {alliance_id: [(fid, nickname), ...]} for orphaned users"""
        with sqlite3.connect('db/users.sqlite') as conn_users:
            with sqlite3.connect('db/alliance.sqlite') as conn_alliance:
                cursor_alliance = conn_alliance.cursor()
                cursor_alliance.execute("SELECT alliance_id FROM alliance_list")
                valid_alliances = {str(row[0]) for row in cursor_alliance.fetchall()}

                cursor_users = conn_users.cursor()
                cursor_users.execute(
                    "SELECT fid, nickname, alliance FROM users "
                    "WHERE alliance IS NOT NULL AND alliance != ''"
                )

                orphaned = {}
                for fid, nickname, alliance in cursor_users.fetchall():
                    if alliance not in valid_alliances:
                        if alliance not in orphaned:
                            orphaned[alliance] = []
                        orphaned[alliance].append((fid, nickname or "Unknown"))

                return orphaned

    def _alliance_lines(self, alliances: list[tuple]) -> list[str]:
        """Each alliance with its size, server, sync log and gift codes."""
        with closing(sqlite3.connect('db/users.sqlite')) as users_db, \
             closing(sqlite3.connect('db/alliance.sqlite')) as alliance_db, \
             closing(sqlite3.connect('db/giftcode.sqlite')) as gift_db:

            def value(db, sql, alliance_id):
                row = db.execute(sql, (alliance_id,)).fetchone()
                return row[0] if row else None

            lines = []
            for alliance_id, name in alliances:
                members = value(users_db, "SELECT COUNT(*) FROM users WHERE alliance = ?", alliance_id)
                facts = [count_text(members, "member")]
                server = value(alliance_db, "SELECT discord_server_id FROM alliance_list WHERE alliance_id = ?", alliance_id)
                if server:
                    guild = self.bot.get_guild(server)
                    facts.append(guild.name if guild else f"Server ID {server}")
                sync_log = value(alliance_db, "SELECT channel_id FROM alliancesettings WHERE alliance_id = ?", alliance_id)
                if sync_log:
                    facts.append(f"Sync log <#{sync_log}>")
                redeems = value(gift_db, "SELECT status FROM giftcodecontrol WHERE alliance_id = ?", alliance_id) == 1
                gift_channel = value(gift_db, "SELECT channel_id FROM giftcode_channel WHERE alliance_id = ?", alliance_id)
                facts.append(f"Auto redeem {'on' if redeems else 'off'}"
                             + (f", codes in <#{gift_channel}>" if gift_channel else ""))
                lines.append(f"**{name}**\n-# {' · '.join(facts)}")
            return lines

    async def check_and_notify_orphans(self):
        """Check for orphaned users and notify global admins if found"""
        orphaned = self.get_orphaned_users()
        if not orphaned:
            return

        total_count = sum(len(users) for users in orphaned.values())

        with sqlite3.connect('db/settings.sqlite') as db:
            cursor = db.cursor()
            cursor.execute("SELECT id FROM admin WHERE is_initial = 1")
            admins = cursor.fetchall()

        if not admins:
            logger.warning(f"Found {total_count} orphaned users but no global admin to notify")
            return

        for (admin_id,) in admins:
            try:
                user = await self.bot.fetch_user(admin_id)
                if user:
                    await ui_v2.send(user, OrphanView(self, orphaned))
                    logger.info(f"Notified admin {user.name} about {total_count} orphaned users")
            except Exception as e:
                logger.error(f"Failed to notify admin {admin_id} about orphaned users: {e}")

    @commands.Cog.listener()
    async def on_ready(self):
        if getattr(self.bot, 'no_dm', False):
            return
        # on_ready re-fires on every reconnect; run the startup DMs/orphan scan
        # once per process (flag set before any await to avoid races).
        if getattr(self.bot, 'startup_dm_sent', False):
            return
        self.bot.startup_dm_sent = True

        try:
            with sqlite3.connect('db/settings.sqlite') as settings_db:
                cursor = settings_db.cursor()
                cursor.execute("SELECT id FROM admin WHERE is_initial = 1 LIMIT 1")
                result = cursor.fetchone()
            
            if result:
                admin_id = result[0]
                admin_user = await self.bot.fetch_user(admin_id)
                
                if admin_user:
                    await ui_v2.send(admin_user, ui_v2.post(
                        f"{theme.robotIcon} Bot Started",
                        f"{theme.verifiedIcon} The bot is online and ready to use.",
                        f"{theme.documentIcon} **Documentation:** [Wiki]({REPO}/wiki)\n"
                        f"{theme.linkIcon} **Code:** [GitHub]({REPO}) · [Report a bug]({REPO}/issues)\n"
                        f"{theme.chatIcon} **Community:** [Discord]({DISCORD})\n"
                        f"☕ **Like the bot?** [Buy me a coffee](https://buymeacoffee.com/justncodes)",
                        ui_v2.note("Thanks for using the bot! Maintained with ❤️ by the WOSLand Bot Team."),
                        color=theme.emColor3))

                    with sqlite3.connect('db/alliance.sqlite') as alliance_db:
                        cursor = alliance_db.cursor()
                        cursor.execute("SELECT alliance_id, name FROM alliance_list")
                        alliances = cursor.fetchall()

                    lines = self._alliance_lines(alliances) or ["No alliances yet."]
                    pages = [lines[i:i + ALLIANCES_PER_MESSAGE] for i in range(0, len(lines), ALLIANCES_PER_MESSAGE)]
                    for number, page in enumerate(pages, 1):
                        part = f" ({number}/{len(pages)})" if len(pages) > 1 else ""
                        await ui_v2.send(admin_user, ui_v2.post(f"{theme.allianceIcon} Your Alliances{part}",
                                                                "\n".join(page)))

                    logger.info("Activation messages sent to admin user.")
                else:
                    logger.warning(f"User with Admin ID {admin_id} not found.")
            else:
                logger.warning("No record found in the admin table.")

            # Check for orphaned users and notify global admins
            await self.check_and_notify_orphans()

        except Exception as e:
            logger.error(f"An error occurred during startup: {e}")

    @app_commands.command(name="channel", description="Learn the ID of a channel.")
    @app_commands.describe(channel="The channel you want to learn the ID of")
    async def channel(self, interaction: discord.Interaction, channel: discord.TextChannel):
        await interaction.response.send_message(
            f"The ID of the selected channel is: {channel.id}",
            ephemeral=True
        )

async def setup(bot):
    await bot.add_cog(BotStartup(bot))
