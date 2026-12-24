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
from .bot_backup_import import ImportSourceView

logger = logging.getLogger('bot')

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

    DEFAULT_SETTINGS = {
        'auto_enabled': 1,
        'auto_interval_hours': 3,
        'keep_automatic': 2,
        'keep_manual': 5,
    }

    def setup_database(self):
        os.makedirs("db", exist_ok=True)
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS backup_passwords (
                discord_id TEXT PRIMARY KEY,
                backup_password TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS backup_settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                auto_enabled INTEGER NOT NULL DEFAULT 1,
                auto_interval_hours INTEGER NOT NULL DEFAULT 3,
                keep_automatic INTEGER NOT NULL DEFAULT 2,
                keep_manual INTEGER NOT NULL DEFAULT 5,
                last_auto_backup_at TEXT
            )
        ''')
        cursor.execute('''
            INSERT OR IGNORE INTO backup_settings (id) VALUES (1)
        ''')

        conn.commit()
        conn.close()

    def get_settings(self) -> dict:
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM backup_settings WHERE id = 1").fetchone()
        if not row:
            return dict(self.DEFAULT_SETTINGS, last_auto_backup_at=None)
        return dict(row)

    def update_settings(self, **kwargs) -> None:
        if not kwargs:
            return
        cols = ", ".join(f"{k} = ?" for k in kwargs)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                f"UPDATE backup_settings SET {cols} WHERE id = 1",
                list(kwargs.values()),
            )
            conn.commit()

    async def cog_unload(self):
        self.automatic_backup_loop.cancel()

    def get_disk_space_info(self):
        """Get disk space information in MB"""
        try:
            # Get disk usage for the current directory
            total, used, free = shutil.disk_usage(".")
            return {
                'total_mb': total / (1024 * 1024),
                'used_mb': used / (1024 * 1024),
                'free_mb': free / (1024 * 1024)
            }
        except Exception as e:
            logger.error(f"Error getting disk space: {e}")
            print(f"Error getting disk space: {e}")
            return None

    def estimate_backup_size(self):
        """Estimate the size of a backup in MB"""
        try:
            total_size = 0
            for file in os.listdir("db"):
                if file.endswith(".sqlite"):
                    file_path = os.path.join("db", file)
                    total_size += os.path.getsize(file_path)
            
            estimated_compressed = total_size * 1.2 # 20% overhead for compression and packaging
            return estimated_compressed / (1024 * 1024)
        except Exception as e:
            logger.error(f"Error estimating backup size: {e}")
            print(f"Error estimating backup size: {e}")
            return 50  # Conservative default of 50MB

    def can_create_backup(self, save_locally=True):
        """Check if we have enough space to create a backup"""
        space_info = self.get_disk_space_info()
        if not space_info:
            return False, "Cannot determine disk space"
        
        estimated_size = self.estimate_backup_size()
        
        if save_locally:
            required_space = estimated_size + 50  # 50MB buffer for local saves
        else:
            required_space = estimated_size + 10  # 10MB buffer for DM sends (backup deleted after send)
        
        if space_info['free_mb'] < required_space:
            return False, f"Insufficient disk space. Need {required_space:.1f}MB, have {space_info['free_mb']:.1f}MB"
        
        if not save_locally and estimated_size > 24: # Check if backup would exceed Discord's 25MB limit for DM
            return False, f"Backup too large for Discord ({estimated_size:.1f}MB > 24MB limit)"
        
        return True, "OK"

    def log_backup(self, admin_id: str, success: bool, backup_type: str, method: str, filename: str = None, error_message: str = None):
        try:
            timestamp = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            log_message = f"[{timestamp}] "
            log_message += f"Type: {backup_type} | Method: {method} | "
            log_message += f"Admin ID: {admin_id} | "
            log_message += f"Status: {theme.verifiedIcon + ' Success' if success else theme.deniedIcon + ' Failed'}"
            if filename:
                log_message += f" | File: {filename}"
            if error_message:
                log_message += f" | Error: {error_message}"
            log_message += "\n"
            log_message += f"{theme.upperDivider}\n"

            with open(self.log_path, 'a', encoding='utf-8') as log_file:
                log_file.write(log_message)
        except Exception as e:
            logger.error(f"Logging error: {e}")
            print(f"Logging error: {e}")

    @tasks.loop(minutes=5)
    async def automatic_backup_loop(self):
        try:
            settings = self.get_settings()
            if not settings.get('auto_enabled'):
                return

            interval_hours = max(1, int(settings.get('auto_interval_hours') or 3))
            last_at = settings.get('last_auto_backup_at')
            if last_at:
                try:
                    last_dt = datetime.datetime.fromisoformat(last_at)
                    if datetime.datetime.utcnow() - last_dt < datetime.timedelta(hours=interval_hours):
                        return
                except ValueError:
                    pass

            with closing(sqlite3.connect("db/settings.sqlite")) as conn, conn:
                global_admins = conn.execute(
                    "SELECT id FROM admin WHERE is_initial = 1"
                ).fetchall()

            can_backup, reason = self.can_create_backup(save_locally=True)
            if not can_backup:
                logger.info(f"Automatic backup skipped: {reason}")
                for admin_id in global_admins:
                    self.log_backup(str(admin_id[0]), False, "Automatic Backup", "Local", None, reason)
                return

            keep = max(1, int(settings.get('keep_automatic') or 2))
            # One backup per cycle, attributed to the first global admin (for their password).
            owner_id = str(global_admins[0][0]) if global_admins else "system"
            try:
                filename = await self.create_backup(owner_id, "Automatic", save_locally=True)
                if filename:
                    self.log_backup(owner_id, True, "Automatic Backup", "Local", filename)
                    await self.cleanup_old_backups("automatic", keep=keep)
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
        if await _global_admin_check(interaction):
            await BackupView(self, notice, interaction.user.id).display(interaction)

    def has_password(self, user_id) -> bool:
        with closing(sqlite3.connect(self.db_path)) as conn:
            return conn.execute("SELECT 1 FROM backup_passwords WHERE discord_id = ?", (str(user_id),)).fetchone() is not None

    def get_backup_files(self):
        """Get list of all local backup files"""
        backup_files = []
        try:
            for file in os.listdir(self.backup_dir):
                if file.endswith('.zip'):
                    backup_files.append(os.path.join(self.backup_dir, file))
        except Exception:
            pass
        return sorted(backup_files, key=os.path.getmtime, reverse=True)

    def _snapshot_dbs(self, dest_dir):
        """Snapshot every db/*.sqlite into dest_dir via SQLite's online backup API (WAL-safe)."""
        for f in os.listdir("db"):
            if f.endswith(".sqlite"):
                src = sqlite3.connect(os.path.join("db", f), timeout=30.0)
                try:
                    dst = sqlite3.connect(os.path.join(dest_dir, f))
                    try:
                        src.backup(dst)
                    finally:
                        dst.close()
                finally:
                    src.close()

    def _write_db_zip(self, filepath, password, readme_content):
        """Zip snapshots of all db/*.sqlite + README (AES-LZMA if password, else DEFLATED). Sync — use to_thread."""
        with tempfile.TemporaryDirectory() as snap_dir:
            self._snapshot_dbs(snap_dir)
            names = sorted(f for f in os.listdir(snap_dir) if f.endswith(".sqlite"))
            if password:
                with pyzipper.AESZipFile(filepath, 'w', compression=pyzipper.ZIP_LZMA, encryption=pyzipper.WZ_AES) as zf:
                    zf.setpassword(password.encode())
                    for f in names:
                        zf.write(os.path.join(snap_dir, f), f)
                    zf.writestr("README.txt", readme_content)
            else:
                with zipfile.ZipFile(filepath, 'w', zipfile.ZIP_DEFLATED) as zf:
                    for f in names:
                        zf.write(os.path.join(snap_dir, f), f)
                    zf.writestr("README.txt", readme_content)

    async def create_backup(self, user_id: str, backup_type: str = "Manual", save_locally: bool = True):
        try:
            # Get password
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute("SELECT backup_password FROM backup_passwords WHERE discord_id = ?", (user_id,))
            password_result = cursor.fetchone()
            conn.close()

            backup_password = password_result[0] if password_result else None

            timestamp = datetime.datetime.now()
            backup_name = f"{backup_type.lower()}_{timestamp.strftime('%Y%m%d_%H%M%S')}"

            if save_locally:
                # Save to local backups folder
                filename = f"{backup_name}_encrypted.zip" if backup_password else f"{backup_name}.zip"
                filepath = os.path.join(self.backup_dir, filename)
                enc_line = "Encryption: AES (Password Protected)\n" if backup_password else ""
                extract_pw = " using your backup password" if backup_password else ""
                readme_content = (
                    "Local Backup\n"
                    "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"Created: {timestamp.strftime('%Y-%m-%d %H:%M:%S')}\n"
                    f"User ID: {user_id}\n"
                    f"Type: {backup_type}\n"
                    "Contains: All SQLite database files\n"
                    f"{enc_line}"
                    "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
                    "To restore:\n"
                    f"1. Extract this ZIP file{extract_pw}\n"
                    "2. Replace your db/ folder contents with these files\n"
                    "3. Restart the bot\n\n"
                    f"{theme.robotIcon} WOS Discord Bot Backup System\n"
                )
                await asyncio.to_thread(self._write_db_zip, filepath, backup_password, readme_content)
                return filename
            
            else:
                # Send via DM - create temporary file
                with tempfile.TemporaryDirectory() as temp_dir:
                    filename = f"{backup_name}_encrypted.zip" if backup_password else f"{backup_name}.zip"
                    temp_filepath = os.path.join(temp_dir, filename)
                    enc_line = "Encryption: AES (Password Protected)\n" if backup_password else ""
                    extract_pw = " using your backup password" if backup_password else ""
                    readme_content = (
                        "Discord Backup\n"
                        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"Created: {timestamp.strftime('%Y-%m-%d %H:%M:%S')}\n"
                        f"User ID: {user_id}\n"
                        f"Type: {backup_type}\n"
                        "Contains: All SQLite database files\n"
                        f"{enc_line}"
                        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
                        "To restore:\n"
                        f"1. Extract this ZIP file{extract_pw}\n"
                        "2. Replace your db/ folder contents with these files\n"
                        "3. Restart the bot\n\n"
                        "⚠️ This backup expires in 30 days from Discord\n\n"
                        f"{theme.robotIcon} WOS Discord Bot Backup System\n"
                    )
                    await asyncio.to_thread(self._write_db_zip, temp_filepath, backup_password, readme_content)
                    
                    # Check file size before sending
                    file_size = os.path.getsize(temp_filepath)
                    if file_size > 24 * 1024 * 1024:
                        return None
                    
                    try: # Send to user via DM
                        user = await self.bot.fetch_user(int(user_id))
                        dm_channel = user.dm_channel or await user.create_dm()
                        
                        details = [
                            f"**Made:** {timestamp.strftime('%Y-%m-%d %H:%M:%S')}",
                            f"**Size:** {file_size / 1024 / 1024:.2f} MB",
                            "Open it with your backup password." if backup_password
                            else f"{theme.warnIcon} It has no password, so keep it somewhere safe.",
                        ]
                        await dm_channel.send(
                            view=ui_v2.post(f"{theme.saveIcon} Database Backup", "\n".join(details),
                                            discord.ui.File(f"attachment://{filename}"), color=theme.emColor3),
                            file=discord.File(temp_filepath, filename=filename))

                        return filename

                    except Exception as e:
                        logger.error(f"Error sending backup via DM: {e}")
                        print(f"Error sending backup via DM: {e}")
                        return None

        except Exception as e:
            logger.error(f"Backup creation error: {e}")
            print(f"Backup creation error: {e}")
            traceback.print_exc()
            return None

    async def cleanup_old_backups(self, backup_type: str, keep: int = 2):
        """Clean up old local backups, keeping only the most recent ones"""
        try:
            backup_files = []
            for file in os.listdir(self.backup_dir):
                if file.startswith(backup_type.lower()) and file.endswith('.zip'):
                    filepath = os.path.join(self.backup_dir, file)
                    backup_files.append((filepath, os.path.getmtime(filepath)))
            
            # Sort by modification time (newest first)
            backup_files.sort(key=lambda x: x[1], reverse=True)
            
            # Remove old files
            removed_count = 0
            for filepath, _ in backup_files[keep:]:
                try:
                    os.remove(filepath)
                    removed_count += 1
                except Exception as e:
                    logger.error(f"Error removing {filepath}: {e}")
                    print(f"Error removing {filepath}: {e}")
            
            return removed_count
        except Exception as e:
            logger.error(f"Cleanup error: {e}")
            print(f"Cleanup error: {e}")
            return 0

async def _global_admin_check(interaction: discord.Interaction) -> bool:
    """Checked again on every click, the person may have lost access since the menu was opened."""
    if PermissionManager.is_admin(interaction.user.id)[1]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can use this menu.")
    return False


def _megabytes(path: str) -> str:
    return f"{os.path.getsize(path) / (1024 * 1024):.2f} MB"


class BackupScreen(ui_v2.MenuLayout):
    def __init__(self, cog):
        super().__init__(timeout=menu_timeout())
        self.cog = cog

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_admin_check(interaction)

    async def _to_backups(self, interaction: discord.Interaction):
        await self.cog.show_backup_menu(interaction)


class BackupView(BackupScreen):
    """Maintenance -> Backup System."""

    def __init__(self, cog, notice: str = "", user_id: int | None = None):
        super().__init__(cog)
        space, settings = cog.get_disk_space_info(), cog.get_settings()
        has_password = cog.has_password(user_id)
        files = cog.get_backup_files()
        free = f"{space['free_mb']:,.0f} MB free on the bot's disk" if space else "Free disk space unknown"
        lines = [notice] * bool(notice) + [f"{theme.chartIcon} A backup is at most {cog.estimate_backup_size():.1f} MB. {free}."]
        if space and space['free_mb'] < 100:
            lines.append(f"{theme.warnIcon} **The disk is almost full.** Clean up old backups.")
        primary = discord.ButtonStyle.primary
        self.show(
            ui_v2.header(theme.saveIcon, "Backup System"),
            ui_v2.text("\n".join(lines)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.saveIcon, "Save a Backup", "In the bot's backups folder",
                              ui_v2.button("Save", self._save, style=discord.ButtonStyle.success)),
            ui_v2.setting_row(theme.messageIcon, "Send Me a Backup", "By direct message, up to 24 MB",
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
                                               "The backup couldn't be sent. Check that you accept direct messages.")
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