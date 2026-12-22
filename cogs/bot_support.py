"""
Support ticket system. Allows users to create and manage support requests.
"""
import discord
from discord.ext import commands
import logging
import os
import sys
import platform
import zipfile
import io
import asyncio
from datetime import datetime, timezone, timedelta
from . import ui_v2
from .pimp_my_bot import theme, menu_timeout
from .permission_handler import PermissionManager

logger = logging.getLogger('bot')

REPO = "https://github.com/whiteout-project/bot"
DISCORD = "https://discord.gg/apYByj6K2m"


class SupportOperations(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.log_path = "log"
        self.version_path = "version"

    async def _to_maintenance(self, interaction: discord.Interaction):
        await self.bot.get_cog("MainMenu").show_maintenance(interaction)

    async def show_about_menu(self, interaction: discord.Interaction):
        """Display the About Project information."""
        view = ui_v2.MenuLayout(timeout=menu_timeout())
        view.show(
            ui_v2.header(theme.infoIcon, "About Whiteout Project"),
            ui_v2.text("An open source Discord bot for Whiteout Survival, made by its community and free for everyone."),
            ui_v2.text(f"{theme.documentIcon} **Documentation:** [Wiki]({REPO}/wiki)\n"
                       f"{theme.linkIcon} **Code:** [GitHub]({REPO})\n"
                       f"{theme.chatIcon} **Community:** [Discord]({DISCORD})\n"
                       f"☕ **Like the bot?** [Buy me a coffee](https://buymeacoffee.com/justncodes)"),
            ui_v2.separator(),
            ui_v2.text("**Contributing**\nReport issues, suggest features or send pull requests on GitHub."),
            ui_v2.note(f"Made with {theme.heartIcon} by the WOSLand Bot Team."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_maintenance, emoji=theme.backIcon)))
        await view.display(interaction)

    async def show_support_info(self, interaction: discord.Interaction):
        view = ui_v2.MenuLayout(timeout=menu_timeout())
        view.show(
            ui_v2.header(theme.supportIcon, "Request Support"),
            ui_v2.text(f"Ask for help on our [Discord]({DISCORD}), or report a bug on [GitHub]({REPO}/issues).\n"
                       f"Describe the problem in detail and add the log file."),
            ui_v2.separator(),
            ui_v2.setting_row(theme.documentIcon, "Gather Logs", "The bot sends you its recent logs as a file",
                              ui_v2.button("Gather", self.gather_support_logs, style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_maintenance, emoji=theme.backIcon)))
        await view.display(interaction)

    async def gather_support_logs(self, interaction: discord.Interaction):
        """Gather recent logs and bot info into a zip file"""
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)

        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only admins can gather support logs.",
                ephemeral=True
            )
            return

        await interaction.response.defer(ephemeral=True)

        try:
            # Build the zip off the event loop — compression + log reads block.
            cutoff_time = datetime.now(timezone.utc) - timedelta(hours=24)

            def _build_support_zip():
                buffer = io.BytesIO()
                with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as zf:
                    zf.writestr('bot_info.txt', self._generate_bot_info())
                    logs_added = 0
                    if os.path.exists(self.log_path):
                        for filename in os.listdir(self.log_path):
                            filepath = os.path.join(self.log_path, filename)
                            if os.path.isfile(filepath) and filename != 'archive':
                                try:
                                    mtime = datetime.fromtimestamp(os.path.getmtime(filepath), timezone.utc)
                                    if mtime >= cutoff_time:
                                        zf.write(filepath, f"logs/{filename}")
                                        logs_added += 1
                                except Exception as e:
                                    logger.warning(f"Could not add log file {filename}: {e}")
                    if logs_added == 0:
                        zf.writestr('logs/no_recent_logs.txt', 'No log files modified in the last 24 hours.')
                return buffer, logs_added

            zip_buffer, logs_added = await asyncio.to_thread(_build_support_zip)

            # Check size
            zip_buffer.seek(0)
            zip_size = len(zip_buffer.getvalue())
            zip_size_mb = zip_size / (1024 * 1024)

            if zip_size > 8 * 1024 * 1024:  # 8 MB Discord limit
                await interaction.followup.send(
                    f"{theme.warnIcon} Support logs are too large ({zip_size_mb:.1f} MB). "
                    f"Please contact support directly and share specific log files.",
                    ephemeral=True
                )
                return

            # Create discord file
            zip_buffer.seek(0)
            timestamp = datetime.now().strftime('%Y%m%d-%H%M%S')
            filename = f"support-logs-{timestamp}.zip"
            file = discord.File(zip_buffer, filename=filename)

            # Try to send via DM first
            try:
                await interaction.user.send(
                    f"{theme.documentIcon} **Support Logs**\n\n"
                    f"Here are your bot's recent logs and system information.\n"
                    f"Share this file when requesting support.",
                    file=file
                )
                await interaction.followup.send(
                    f"{theme.verifiedIcon} Support logs sent to your DMs! ({zip_size_mb:.2f} MB, {logs_added} log files)",
                    ephemeral=True,
                )
            except discord.Forbidden:
                # DMs closed, send in channel as ephemeral
                zip_buffer.seek(0)
                file = discord.File(zip_buffer, filename=filename)
                await interaction.followup.send(
                    f"{theme.documentIcon} **Support Logs** ({zip_size_mb:.2f} MB, {logs_added} log files)\n\n"
                    f"Could not send via DM. Download this file and share it when requesting support.",
                    file=file,
                    ephemeral=True,
                )

        except Exception as e:
            logger.error(f"Error gathering support logs: {e}")
            print(f"Error gathering support logs: {e}")
            await interaction.followup.send(
                f"{theme.deniedIcon} Failed to gather support logs: {e}",
                ephemeral=True,
            )

    def _generate_bot_info(self) -> str:
        """Generate bot information text"""
        lines = [
            "=" * 50,
            "BOT SUPPORT INFORMATION",
            "=" * 50,
            f"Generated: {datetime.now(timezone.utc).isoformat()}",
            "",
            "--- Environment ---",
            f"Python Version: {sys.version}",
            f"Platform: {platform.system()} {platform.release()}",
            f"Architecture: {platform.machine()}",
            f"Discord.py Version: {discord.__version__}",
        ]

        # Docker detection
        in_docker = os.path.exists('/.dockerenv') or os.environ.get('DOCKER', False)
        lines.append(f"Running in Docker: {'Yes' if in_docker else 'No'}")

        # Bot version
        lines.append("")
        lines.append("--- Bot Version ---")
        try:
            if os.path.isfile(self.version_path):
                with open(self.version_path, 'r') as f:
                    lines.append(f"Version: {f.read().strip()}")
            else:
                lines.append("Version file not found")
        except Exception as e:
            lines.append(f"Error reading version: {e}")

        # Health snapshot
        lines.append("")
        lines.append("--- Health Snapshot ---")
        try:
            health_cog = self.bot.get_cog("BotHealth")
            if health_cog:
                db_health = health_cog.get_database_health()
                log_health = health_cog.get_log_health()
                system_health = health_cog.get_system_health()

                lines.append(f"Uptime: {system_health['uptime']}")
                lines.append(f"Latency: {system_health['latency_ms']}ms")
                lines.append(f"Loaded Cogs: {system_health['loaded_cogs']}")
                lines.append(f"Database Size: {db_health['total_mb']:.1f} MB")
                lines.append(f"Log Folder Size: {log_health['total_mb']:.1f} MB")
                lines.append(f"Orphaned Logs: {log_health['orphaned_count']}")

                # Requirements check
                requirements = health_cog.get_requirements_health()
                lines.append("")
                lines.append("--- Dependencies ---")
                if requirements.get('error'):
                    lines.append(f"Error: {requirements['error']}")
                else:
                    lines.append(f"Status: {requirements['ok_count']}/{requirements['total']} packages OK")
                    if requirements['missing']:
                        lines.append(f"Missing packages: {', '.join(requirements['missing'])}")
                    if requirements['outdated']:
                        lines.append("Outdated packages:")
                        for pkg in requirements['outdated']:
                            lines.append(f"  - {pkg['package']}: installed {pkg['installed']}, requires {pkg['required']}")
            else:
                lines.append("Health cog not available")
        except Exception as e:
            lines.append(f"Error getting health info: {e}")

        # Loaded cogs
        lines.append("")
        lines.append("--- Loaded Cogs ---")
        for cog_name in sorted(self.bot.cogs.keys()):
            lines.append(f"  - {cog_name}")

        lines.append("")
        lines.append("=" * 50)

        return "\n".join(lines)


async def setup(bot):
    await bot.add_cog(SupportOperations(bot))
