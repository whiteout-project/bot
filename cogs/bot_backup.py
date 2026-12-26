"""
Database backup and restore system. Manages scheduled and manual backups.
"""
import discord
from discord.ext import commands, tasks
import sqlite3
from contextlib import closing
import os
import zipfile
import datetime
import tempfile
import pyzipper
import shutil
import traceback
import logging
import asyncio
from .permission_handler import PermissionManager
from . import ui_v2
from .pimp_my_bot import count_text, theme, menu_timeout
from .bot_backup_import import NOT_ALLOWED, ImportSourceView

logger = logging.getLogger('bot')

MAX_DM_MB = 10  # Discord's limit for a file from a bot

class BackupOperations(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db_path = "db/backup.sqlite"
        self.backup_dir = "backups"
        self.log_path = "log/backuplog.txt"
        os.makedirs("log", exist_ok=True)
        os.makedirs(self.backup_dir, exist_ok=True)
        self.setup_database()
        self.automatic_backup_loop.start()

    def setup_database(self):
        os.makedirs("db", exist_ok=True)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS backup_passwords (
                    discord_id TEXT PRIMARY KEY,
                    backup_password TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
            conn.execute('''
                CREATE TABLE IF NOT EXISTS backup_settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    auto_enabled INTEGER NOT NULL DEFAULT 1,
                    auto_interval_hours INTEGER NOT NULL DEFAULT 3,
                    keep_automatic INTEGER NOT NULL DEFAULT 2,
                    keep_manual INTEGER NOT NULL DEFAULT 5,
                    last_auto_backup_at TEXT
                )
            ''')
            conn.execute("INSERT OR IGNORE INTO backup_settings (id) VALUES (1)")

    def get_settings(self) -> dict:
        with closing(sqlite3.connect(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            return dict(conn.execute("SELECT * FROM backup_settings WHERE id = 1").fetchone())

    def update_settings(self, **settings) -> None:
        columns = ", ".join(f"{name} = ?" for name in settings)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(f"UPDATE backup_settings SET {columns} WHERE id = 1", list(settings.values()))

    async def cog_unload(self):
        self.automatic_backup_loop.cancel()

    def free_disk_mb(self) -> float | None:
        try:
            return shutil.disk_usage(".").free / (1024 * 1024)
        except Exception as e:
            logger.error(f"Error getting disk space: {e}")
            print(f"Error getting disk space: {e}")
            return None

    def estimate_backup_size(self):
        """Estimate the size of a backup in MB"""
        try:
            total_size = sum(os.path.getsize(os.path.join("db", file)) for file in os.listdir("db")
                             if file.endswith(".sqlite"))
            return total_size * 1.2 / (1024 * 1024)  # 20% overhead for compression and packaging
        except Exception as e:
            logger.error(f"Error estimating backup size: {e}")
            print(f"Error estimating backup size: {e}")
            return 50  # Conservative default of 50MB

    def can_create_backup(self, save_locally=True):
        """Check if we have enough space to create a backup"""
        free_mb = self.free_disk_mb()
        if free_mb is None:
            return False, "Cannot determine disk space"

        estimated_size = self.estimate_backup_size()
        required_space = estimated_size + (50 if save_locally else 10)  # a DM backup is deleted after sending
        if free_mb < required_space:
            return False, f"Insufficient disk space. Need {required_space:.1f}MB, have {free_mb:.1f}MB"
        return True, "OK"

    def log_backup(self, admin_id: str, success: bool, backup_type: str, method: str, filename: str = None, error_message: str = None):
        try:
            timestamp = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            status = f"{theme.verifiedIcon} Success" if success else f"{theme.deniedIcon} Failed"
            line = f"[{timestamp}] Type: {backup_type} | Method: {method} | Admin ID: {admin_id} | Status: {status}"
            if filename:
                line += f" | File: {filename}"
            if error_message:
                line += f" | Error: {error_message}"
            with open(self.log_path, 'a', encoding='utf-8') as log_file:
                log_file.write(f"{line}\n{theme.upperDivider}\n")
        except Exception as e:
            logger.error(f"Logging error: {e}")
            print(f"Logging error: {e}")

    @tasks.loop(minutes=5)
    async def automatic_backup_loop(self):
        try:
            settings = self.get_settings()
            if not settings['auto_enabled']:
                return

            if settings['last_auto_backup_at']:
                try:
                    last_dt = datetime.datetime.fromisoformat(settings['last_auto_backup_at'])
                    interval = datetime.timedelta(hours=max(1, settings['auto_interval_hours']))
                    if datetime.datetime.utcnow() - last_dt < interval:
                        return
                except ValueError:
                    pass

            with closing(sqlite3.connect("db/settings.sqlite")) as conn, conn:
                global_admins = [str(row[0]) for row in conn.execute("SELECT id FROM admin WHERE is_initial = 1")]

            can_backup, reason = self.can_create_backup(save_locally=True)
            if not can_backup:
                logger.info(f"Automatic backup skipped: {reason}")
                for admin_id in global_admins:
                    self.log_backup(admin_id, False, "Automatic Backup", "Local", None, reason)
                return

            # One backup per cycle, attributed to the first global admin (for their password).
            owner_id = global_admins[0] if global_admins else "system"
            try:
                filename = await self.create_backup(owner_id, "Automatic", save_locally=True)
                if filename:
                    self.log_backup(owner_id, True, "Automatic Backup", "Local", filename)
                    await self.cleanup_old_backups("automatic", keep=max(1, settings['keep_automatic']))
                else:
                    self.log_backup(owner_id, False, "Automatic Backup", "Local", None, "Backup creation failed")
            except Exception as e:
                self.log_backup(owner_id, False, "Automatic Backup", "Local", None, str(e))

            self.update_settings(last_auto_backup_at=datetime.datetime.utcnow().isoformat())

        except Exception as e:
            logger.error(f"Automatic backup error: {e}")
            print(f"Automatic backup error: {e}")

    @automatic_backup_loop.before_loop
    async def before_automatic_backup(self):
        await self.bot.wait_until_ready()

    async def show_backup_menu(self, interaction: discord.Interaction, notice: str = ""):
        if PermissionManager.is_admin(interaction.user.id)[1]:
            await BackupView(self, notice, interaction.user.id).display(interaction)
        else:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {NOT_ALLOWED}")

    def has_password(self, user_id) -> bool:
        with closing(sqlite3.connect(self.db_path)) as conn:
            return conn.execute("SELECT 1 FROM backup_passwords WHERE discord_id = ?", (str(user_id),)).fetchone() is not None

    def get_backup_files(self):
        """Paths of all local backups, newest first"""
        try:
            names = os.listdir(self.backup_dir)
        except OSError:
            return []
        paths = [os.path.join(self.backup_dir, name) for name in names if name.endswith('.zip')]
        return sorted(paths, key=os.path.getmtime, reverse=True)

    def _snapshot_dbs(self, dest_dir):
        """Snapshot every db/*.sqlite into dest_dir via SQLite's online backup API (WAL-safe)."""
        for f in os.listdir("db"):
            if f.endswith(".sqlite"):
                with (closing(sqlite3.connect(os.path.join("db", f), timeout=30.0)) as src,
                      closing(sqlite3.connect(os.path.join(dest_dir, f))) as dst):
                    src.backup(dst)

    def _write_db_zip(self, filepath, password, readme_content):
        """Zip snapshots of all db/*.sqlite + README (AES-LZMA if password, else DEFLATED). Sync — use to_thread."""
        with tempfile.TemporaryDirectory() as snap_dir:
            self._snapshot_dbs(snap_dir)
            if password:
                archive = pyzipper.AESZipFile(filepath, 'w', compression=pyzipper.ZIP_LZMA, encryption=pyzipper.WZ_AES)
                archive.setpassword(password.encode())
            else:
                archive = zipfile.ZipFile(filepath, 'w', zipfile.ZIP_DEFLATED)
            with archive as zf:
                for f in sorted(os.listdir(snap_dir)):
                    if f.endswith(".sqlite"):
                        zf.write(os.path.join(snap_dir, f), f)
                zf.writestr("README.txt", readme_content)

    async def create_backup(self, user_id: str, backup_type: str = "Manual", save_locally: bool = True):
        """Saves a backup in the backups folder or sends it by DM. Returns its file name, None when it failed."""
        try:
            with closing(sqlite3.connect(self.db_path)) as conn:
                row = conn.execute("SELECT backup_password FROM backup_passwords WHERE discord_id = ?",
                                   (user_id,)).fetchone()
            password = row[0] if row else None

            created = datetime.datetime.now()
            filename = (f"{backup_type.lower()}_{created.strftime('%Y%m%d_%H%M%S')}"
                        f"{'_encrypted' if password else ''}.zip")
            line = "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
            readme_content = (
                f"{'Local' if save_locally else 'Discord'} Backup\n"
                f"{line}\n"
                f"Created: {created.strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"User ID: {user_id}\n"
                f"Type: {backup_type}\n"
                "Contains: All SQLite database files\n"
                + ("Encryption: AES (Password Protected)\n" if password else "")
                + f"{line}\n\n"
                "To restore:\n"
                f"1. Extract this ZIP file{' using your backup password' if password else ''}\n"
                "2. Replace your db/ folder contents with these files\n"
                "3. Restart the bot\n\n"
                + ("" if save_locally else "⚠️ This backup expires in 30 days from Discord\n\n")
                + f"{theme.robotIcon} WOS Discord Bot Backup System\n"
            )
            if save_locally:
                await asyncio.to_thread(self._write_db_zip, os.path.join(self.backup_dir, filename), password,
                                        readme_content)
                return filename

            with tempfile.TemporaryDirectory() as temp_dir:
                path = os.path.join(temp_dir, filename)
                await asyncio.to_thread(self._write_db_zip, path, password, readme_content)
                return filename if await self._send_backup(user_id, path, created, bool(password)) else None

        except Exception as e:
            logger.error(f"Backup creation error: {e}")
            print(f"Backup creation error: {e}")
            traceback.print_exc()
            return None

    async def _send_backup(self, user_id: str, path: str, created: datetime.datetime, has_password: bool) -> bool:
        """Sends a backup by DM. False when it's too large or the user can't be reached."""
        file_size = os.path.getsize(path)
        if file_size > MAX_DM_MB * 1024 * 1024:
            logger.error(f"Backup is too large for a DM: {file_size / 1024 / 1024:.1f} MB, Discord allows {MAX_DM_MB} MB")
            return False
        filename = os.path.basename(path)
        details = [
            f"**Made:** {created.strftime('%Y-%m-%d %H:%M:%S')}",
            f"**Size:** {file_size / 1024 / 1024:.2f} MB",
            "Open it with your backup password." if has_password
            else f"{theme.warnIcon} It has no password, so keep it somewhere safe.",
        ]
        try:
            user = await self.bot.fetch_user(int(user_id))
            dm_channel = user.dm_channel or await user.create_dm()
            await dm_channel.send(
                view=ui_v2.post(f"{theme.saveIcon} Database Backup", "\n".join(details),
                                discord.ui.File(f"attachment://{filename}"), color=theme.emColor3),
                file=discord.File(path, filename=filename))
            return True
        except Exception as e:
            logger.error(f"Error sending backup via DM: {e}")
            print(f"Error sending backup via DM: {e}")
            return False

    async def cleanup_old_backups(self, backup_type: str, keep: int):
        """Removes all but the newest local backups of a type. Returns how many it removed."""
        backups = [path for path in self.get_backup_files() if os.path.basename(path).startswith(backup_type)]
        removed_count = 0
        for path in backups[keep:]:
            try:
                os.remove(path)
                removed_count += 1
            except Exception as e:
                logger.error(f"Error removing {path}: {e}")
                print(f"Error removing {path}: {e}")
        return removed_count


def _megabytes(path: str) -> str:
    return f"{os.path.getsize(path) / (1024 * 1024):.2f} MB"


class BackupScreen(ui_v2.GlobalAdminLayout):
    denial_text = NOT_ALLOWED

    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog

    async def _to_backups(self, interaction: discord.Interaction):
        await self.cog.show_backup_menu(interaction)


class BackupView(BackupScreen):
    """Maintenance -> Backup System."""

    def __init__(self, cog, notice: str, user_id: int):
        super().__init__(cog)
        free_mb, settings = cog.free_disk_mb(), cog.get_settings()
        has_password = cog.has_password(user_id)
        files = cog.get_backup_files()
        free = f"{free_mb:,.0f} MB free on the bot's disk" if free_mb is not None else "Free disk space unknown"
        lines = [notice] * bool(notice) + [f"{theme.chartIcon} A backup is at most {cog.estimate_backup_size():.1f} MB. {free}."]
        if free_mb is not None and free_mb < 100:
            lines.append(f"{theme.warnIcon} **The disk is almost full.** Clean up old backups.")
        primary = discord.ButtonStyle.primary
        self.show(
            ui_v2.header(theme.saveIcon, "Backup System"),
            ui_v2.text("\n".join(lines)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.saveIcon, "Save a Backup", "In the bot's backups folder",
                              ui_v2.button("Save", self._save, style=discord.ButtonStyle.success)),
            ui_v2.setting_row(theme.messageIcon, "Send Me a Backup", f"By direct message, up to {MAX_DM_MB} MB",
                              ui_v2.button("Send", self._send, style=discord.ButtonStyle.success)),
            ui_v2.setting_row(theme.lockIcon, "Password",
                              "Locks the backups you make" if has_password else "None. New backups open without one",
                              ui_v2.button("Change" if has_password else "Set", self._password, style=primary)),
            ui_v2.separator(),
            ui_v2.open_row(theme.alarmClockIcon, "Auto Backup", f"Every {count_text(settings['auto_interval_hours'], 'hour')}"
                           if settings['auto_enabled'] else "Off", self._settings),
            ui_v2.open_row(theme.listIcon, "Saved Backups", count_text(len(files), "file"), self._files),
            ui_v2.open_row(theme.importIcon, "Import from JS Bot", "Alliances, members and gift codes of the old bot",
                           self._import),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def _make(self, interaction: discord.Interaction, save_locally: bool):
        await interaction.response.defer()
        user_id, method = str(interaction.user.id), "Local" if save_locally else "DM"
        can_backup, reason = self.cog.can_create_backup(save_locally=save_locally)
        if not can_backup:
            await self.cog.show_backup_menu(interaction, f"{theme.deniedIcon} {reason}")
            return
        filename = await self.cog.create_backup(user_id, "Manual", save_locally=save_locally)
        self.cog.log_backup(user_id, bool(filename), "Manual Backup", method, filename,
                            None if filename else "Creation failed")
        if not filename:
            notice = f"{theme.deniedIcon} " + ("The backup couldn't be made. Check the disk space." if save_locally else
                                               f"The backup couldn't be sent. It can be {MAX_DM_MB} MB at most, and you must accept direct messages.")
        elif save_locally:
            path = os.path.join(self.cog.backup_dir, filename)
            notice = f"{theme.verifiedIcon} **Backup saved** ({_megabytes(path)})\n-# `{os.path.abspath(path)}`"
        else:
            notice = f"{theme.verifiedIcon} **Backup sent** to your direct messages"
        await self.cog.show_backup_menu(interaction, notice)

    async def _save(self, interaction: discord.Interaction):
        await self._make(interaction, save_locally=True)

    async def _send(self, interaction: discord.Interaction):
        await self._make(interaction, save_locally=False)

    async def _password(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BackupPasswordModal(self.cog))

    async def _settings(self, interaction: discord.Interaction):
        await BackupSettingsView(self.cog).display(interaction)

    async def _files(self, interaction: discord.Interaction):
        await BackupManageView(self.cog).display(interaction)

    async def _import(self, interaction: discord.Interaction):
        await ImportSourceView(self.cog).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class BackupManageView(BackupScreen):
    """The backups in the bot's folder, and a cleanup down to the number to keep."""

    def __init__(self, cog, notice: str = ""):
        super().__init__(cog)
        files, settings = cog.get_backup_files(), cog.get_settings()
        self.keep = {"manual": max(1, settings['keep_manual']), "automatic": max(1, settings['keep_automatic'])}
        lines = [f"{theme.documentIcon} `{os.path.basename(path)}`\n-# {_megabytes(path)} · "
                 f"<t:{int(os.path.getmtime(path))}:f>" for path in files]
        self.show(
            ui_v2.header(theme.listIcon, "Saved Backups"),
            *([ui_v2.text(notice)] if notice else []),
            ui_v2.listing(lines or ["No backups yet."], "backups", 2500),
            ui_v2.separator(),
            ui_v2.setting_row(theme.cleanIcon, "Clean Up", f"Keeps the newest {self.keep['manual']} manual and "
                              f"{self.keep['automatic']} automatic backups",
                              ui_v2.button("Clean", self._clean, disabled=not files, style=discord.ButtonStyle.danger)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_backups, emoji=theme.backIcon)))

    async def _clean(self, interaction: discord.Interaction):
        removed = [await self.cog.cleanup_old_backups(kind, keep=keep) for kind, keep in self.keep.items()]
        await BackupManageView(self.cog, f"{theme.verifiedIcon} " + (
            f"Removed {count_text(sum(removed), 'backup')}." if any(removed) else "Nothing to remove.")
        ).display(interaction)


class BackupSettingsView(BackupScreen):
    """Automatic backups: on or off, how often, and how many backups to keep."""

    def __init__(self, cog):
        super().__init__(cog)
        self._build()

    def _build(self):
        s = self.cog.get_settings()
        last = s.get('last_auto_backup_at')
        try:  # stored in UTC without a time zone
            last = datetime.datetime.fromisoformat(last).replace(tzinfo=datetime.timezone.utc)
            last = f"<t:{int(last.timestamp())}:R>"
        except (TypeError, ValueError):
            last = "never"
        self.show(
            ui_v2.header(theme.alarmClockIcon, "Auto Backup"),
            ui_v2.text(f"The bot saves its data in the backups folder by itself.\n**Last one:** {last}"),
            ui_v2.separator(),
            ui_v2.setting_row(theme.alarmClockIcon, "Auto Backup", "Save backups on a schedule",
                              ui_v2.toggle_button(bool(s['auto_enabled']), self._toggle)),
            ui_v2.setting_row(theme.timeIcon, "Interval", "Time between two backups",
                              ui_v2.button(count_text(s['auto_interval_hours'], "hour"), self._edit_interval)),
            ui_v2.setting_row(theme.saveIcon, "Backups to Keep", "The oldest ones are removed",
                              ui_v2.button(f"{s['keep_automatic']} automatic, {s['keep_manual']} manual",
                                           self._edit_retention)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_backups, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction):
        self._build()
        await self.display(interaction)

    async def _toggle(self, interaction: discord.Interaction):
        self.cog.update_settings(auto_enabled=0 if self.cog.get_settings()['auto_enabled'] else 1)
        await self.refresh(interaction)

    async def _edit_interval(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BackupNumbersModal(self, "Auto Backup Interval", {
            'auto_interval_hours': ("Hours between backups (1-168)", 168)}))

    async def _edit_retention(self, interaction: discord.Interaction):
        await interaction.response.send_modal(BackupNumbersModal(self, "Backups to Keep", {
            'keep_automatic': ("Automatic backups to keep (1-30)", 30),
            'keep_manual': ("Manual backups to keep (1-30)", 30)}))


class BackupNumbersModal(discord.ui.Modal):
    """Asks for whole numbers and saves them together. `fields` is {setting: (label, highest value)}."""

    def __init__(self, menu: BackupSettingsView, title: str, fields: dict[str, tuple[str, int]]):
        super().__init__(title=title)
        self.menu = menu
        self.fields = fields
        settings = menu.cog.get_settings()
        self.inputs = {name: discord.ui.TextInput(label=label, default=str(settings[name]), max_length=5)
                       for name, (label, _) in fields.items()}
        for item in self.inputs.values():
            self.add_item(item)

    async def on_submit(self, interaction: discord.Interaction):
        values = {}
        for name, (_, highest) in self.fields.items():
            raw = self.inputs[name].value.strip()
            if not raw.isdecimal() or not 1 <= int(raw) <= highest:
                await ui_v2.tell(interaction, f"{theme.deniedIcon} Enter a whole number from 1 to {highest}.")
                return
            values[name] = int(raw)
        self.menu.cog.update_settings(**values)
        await self.menu.refresh(interaction)


class BackupPasswordModal(discord.ui.Modal, title="Backup Password"):
    password = discord.ui.TextInput(label="Password", placeholder="Leave empty to remove your password",
                                    max_length=50, required=False)

    def __init__(self, cog):
        super().__init__()
        self.cog = cog

    async def on_submit(self, interaction: discord.Interaction):
        password, user_id = self.password.value.strip(), str(interaction.user.id)
        with closing(sqlite3.connect(self.cog.db_path)) as conn, conn:
            if password:
                conn.execute("INSERT OR REPLACE INTO backup_passwords (discord_id, backup_password) VALUES (?, ?)",
                             (user_id, password))
            else:
                conn.execute("DELETE FROM backup_passwords WHERE discord_id = ?", (user_id,))
        await self.cog.show_backup_menu(interaction, f"{theme.verifiedIcon} " + (
            "Your backup password is set." if password else "Password removed. New backups open without one."))


async def setup(bot):
    await bot.add_cog(BackupOperations(bot))