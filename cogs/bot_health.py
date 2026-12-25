"""
Bot health dashboard. Shows API status, database health, system info, and cleanup tools.
"""
import discord
from discord.ext import commands, tasks
import sqlite3
import os
import sys
import platform
import asyncio
import subprocess
import hashlib
import aiohttp
import zipfile
import shutil
from contextlib import closing
from datetime import datetime, timezone, timedelta
import logging
from importlib.metadata import version as get_package_version, PackageNotFoundError
from packaging.version import parse as parse_version
import re
from .permission_handler import PermissionManager
from .pimp_my_bot import (theme, menu_timeout, MenuView, ConfirmView,
                          get_menu_timeout_minutes, set_menu_timeout_minutes,
                          MENU_TIMEOUT_MAX_MINUTES, get_confirm_timeout_seconds,
                          set_confirm_timeout_seconds, CONFIRM_TIMEOUT_MAX_SECONDS, confirm_timeout)
from .bot_restart import is_container, restart_process
from .browser_headers import get_headers
from . import process_queue
from . import gift_state_resolver


# Health status constants
STATUS_HEALTHY = "healthy"
STATUS_WARNING = "warning"
STATUS_ERROR = "error"

# Thresholds
DB_SIZE_WARNING_MB = 100
DB_SIZE_ERROR_MB = 500
WAL_SIZE_WARNING_MB = 1
WAL_SIZE_ERROR_MB = 10
LOG_SIZE_WARNING_MB = 50
LOG_SIZE_ERROR_MB = 100
ORPHANED_LOGS_WARNING = 1
ORPHANED_LOGS_ERROR = 5
LATENCY_WARNING_MS = 250
LATENCY_ERROR_MS = 800
# Bot's actual disk needs: ~500 MB for backups + logs + update downloads.
# Tuned for small VPS hosts where 1 GB total is common.
DISK_FREE_WARNING_MB = 500
DISK_FREE_ERROR_MB = 100
DISK_USED_PCT_WARNING = 90
DISK_USED_PCT_ERROR = 95

# Container RAM usage thresholds (percent of the cgroup limit).
MEM_USED_PCT_WARNING = 85
MEM_USED_PCT_ERROR = 95

# Logged errors per 24h before the count shows a warning. Healthy installs log 0-1 a day.
ERROR_COUNT_WARNING = 20
ERROR_COUNT_HOURS = 24
# Category logs with a level field (redemption.txt has none); rotated .1 copies are read too.
ERROR_COUNT_LOGS = ('bot.txt', 'gift.txt', 'alliance.txt', 'notification.txt')
ERROR_LINE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d+ - \S+ - (?:ERROR|CRITICAL) - ")

# Active log file names (files that should not be archived)
ACTIVE_LOG_NAMES = [
    # Category logs written by the RotatingFileHandlers in main.setup_logging —
    # never archive these; Windows will WinError 32 on the open handle.
    'alliance.txt', 'bot.txt', 'gift.txt', 'notification.txt', 'redemption.txt',
    'rapidocr.txt',
    # Per-feature logs written directly by cogs
    'alliance_control.txt', 'alliance_memberlog.txt',
    'backuplog.txt', 'bear_trap.txt', 'db_maintenance.txt', 'gift_ops.txt',
    'gift_solver.txt', 'giftlog.txt', 'id_channel_log.txt',
    'notifications.txt', 'verification.txt', 'add_memberlog.txt',
]

# Helper/utility files in cogs folder that are NOT loaded as cogs directly
# These are imported by other cogs and should not be flagged as unused
HELPER_FILES = [
    'permission_handler',      # Permission checking utilities
    'gift_operationsapi',      # Gift code API class
    'notification_event_types', # Notification constants/types
    'pimp_my_bot_editor',      # Theme editor utilities
    'pimp_my_bot_preview',     # Theme preview utilities
    'onnx_lifecycle',          # OCR model lazy-load + eviction (explicit safelist)
    'bot_restart',             # Shared platform-aware restart helper
    '__init__',                # Package init file
]

# Packages from older bot versions (v1-v3) that may linger in user venvs.
# Detected during cleanup and pip-uninstalled if still installed.
LEGACY_PACKAGES_TO_REMOVE = [
    'ddddocr', 'easyocr', 'torch', 'torchvision', 'torchaudio',
]

# Filesystem leftovers from older versions or aborted updates.
LEGACY_DIRS = ['V1oldbot', 'V2Old', 'pictures']
LEGACY_FILES = ['autoupdateinfo.txt']

# Update-flow artifacts: removed if present at cleanup time. The update flow
# itself cleans these on success, so finding them means an aborted run.
UPDATE_ARTIFACTS_DIRS = ['update', 'cogs.bak', '.pip-tmp']
UPDATE_ARTIFACTS_FILES = ['package.zip', 'main.py.bak', 'requirements.old']


def _recent_error_lines(path: str, cutoff: datetime) -> int:
    if not os.path.isfile(path) or datetime.fromtimestamp(os.path.getmtime(path)) < cutoff:
        return 0
    count = 0
    with open(path, encoding='utf-8', errors='replace') as f:
        for line in f:
            match = ERROR_LINE_RE.match(line)
            if match and datetime.strptime(match.group(1), '%Y-%m-%d %H:%M:%S') >= cutoff:
                count += 1
    return count


def count_recent_errors(log_dir: str, now: datetime | None = None) -> tuple[int, dict]:
    """ERROR/CRITICAL lines in the category logs over the last ERROR_COUNT_HOURS, as
    (total, {log name: count}). Log timestamps are local time, like datetime.now()."""
    cutoff = (now or datetime.now()) - timedelta(hours=ERROR_COUNT_HOURS)
    by_file = {}
    for name in ERROR_COUNT_LOGS:
        count = sum(_recent_error_lines(os.path.join(log_dir, f), cutoff) for f in (name, f"{name}.1"))
        if count:
            by_file[name] = count
    return sum(by_file.values()), by_file


def error_count_status(count: int) -> str:
    return STATUS_WARNING if count >= ERROR_COUNT_WARNING else STATUS_HEALTHY


def error_count_message(count: int, by_file: dict) -> str:
    if not count:
        return f"0 in the last {ERROR_COUNT_HOURS} hours"
    busiest = max(by_file, key=by_file.get)
    return f"{count} in the last {ERROR_COUNT_HOURS} hours, mostly in {busiest}"


def _active_work_summary(bot) -> str | None:
    """Describe in-flight work that would be disrupted by reload/restart, or None if idle."""
    parts = []
    pq = bot.get_cog("ProcessQueue")
    if pq is not None:
        try:
            info = pq.get_queue_info()
            # The kingdom scan saves its place and resumes after a reload, so it never blocks one.
            current = pq.running_info() or {}
            if info.get('is_processing') and current.get('action') != 'state_resolve':
                parts.append("a process queue operation is running")
            queue_size = info.get('queue_size', 0) - len(pq.get_queued_processes_by_action('state_resolve'))
            if queue_size > 0:
                parts.append(f"{queue_size} queued operation(s) waiting")
        except Exception:
            pass
    try:
        from cogs import onnx_lifecycle
        ocr_active = onnx_lifecycle.models_in_use()
        if ocr_active:
            parts.append(f"{ocr_active} OCR session(s) in flight")
    except Exception:
        pass
    return " and ".join(parts) if parts else None


class BotHealth(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db_path = "db"
        self.log_path = "log"
        self.archive_path = "log/archive"
        self.settings_db_path = "db/settings.sqlite"
        self.gift_api_url = "http://gift-code-api.whiteout-bot.com/giftcode_api.php"
        self.gift_api_key = "super_secret_bot_token_nobody_will_ever_find"

        self.logger = logging.getLogger('bot')
        self.start_time = datetime.now(timezone.utc)
        # Cached bot directory size in MB; refreshed every 15 minutes by
        # update_bot_footprint_loop so dashboard renders stay instant.
        self._bot_footprint_mb: float | None = None
        # Cached API status. Refreshed hourly by api_status_loop and lazily in
        # the background when the dashboard is opened. Renders always serve the
        # cache, so they never wait on a live HTTP call (Discord's 3 s limit).
        self._cached_wos_api: dict | None = None
        self._cached_gift_api: dict | None = None
        self._api_cache_at: datetime | None = None
        self._api_refresh_task: asyncio.Task | None = None

        self._setup_database()
        self.maintenance_loop.start()
        self.update_bot_footprint_loop.start()
        self.api_status_loop.start()
        self.logger.info("[HEALTH] Bot Health cog initialized")

    def _db(self, path: str, timeout: float = 30.0) -> sqlite3.Connection:
        """Open a sqlite connection with project-standard pragmas (WAL + thread-safe)."""
        conn = sqlite3.connect(path, timeout=timeout, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _setup_database(self):
        """Create/update health_config and restart_marker tables."""
        os.makedirs('db', exist_ok=True)
        os.makedirs(self.archive_path, exist_ok=True)

        conn = self._db(self.settings_db_path)
        cursor = conn.cursor()

        # Check if old table exists and migrate
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='maintenance_config'")
        old_table_exists = cursor.fetchone() is not None

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS health_config (
                id INTEGER PRIMARY KEY DEFAULT 1,
                cleanup_hour INTEGER DEFAULT 3,
                cleanup_minute INTEGER DEFAULT 0,
                monthly_optimization_day INTEGER DEFAULT 0,
                notify_user_id INTEGER,
                last_cleanup_date TEXT,
                last_optimization_date TEXT,
                custom_helper_files TEXT DEFAULT ''
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS restart_marker (
                id INTEGER PRIMARY KEY,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                initiated_at REAL NOT NULL
            )
        """)

        # Add custom_helper_files column if it doesn't exist (migration)
        cursor.execute("PRAGMA table_info(health_config)")
        columns = [col[1] for col in cursor.fetchall()]
        if 'custom_helper_files' not in columns:
            cursor.execute("ALTER TABLE health_config ADD COLUMN custom_helper_files TEXT DEFAULT ''")

        # Insert default row if table is empty
        cursor.execute("SELECT COUNT(*) FROM health_config")
        if cursor.fetchone()[0] == 0:
            # Try to migrate from old config
            if old_table_exists:
                cursor.execute("""
                    INSERT INTO health_config (
                        cleanup_hour, cleanup_minute, monthly_optimization_day,
                        notify_user_id, last_cleanup_date, last_optimization_date
                    )
                    SELECT
                        maintenance_hour, maintenance_minute,
                        CASE WHEN auto_vacuum_enabled = 1 THEN auto_vacuum_day ELSE 0 END,
                        admin_user_id, last_checkpoint_date, last_vacuum_date
                    FROM maintenance_config WHERE id = 1
                """)
            else:
                cursor.execute("INSERT INTO health_config (id) VALUES (1)")

        conn.commit()
        conn.close()

    def get_config(self) -> dict:
        """Retrieve current health configuration"""
        conn = self._db(self.settings_db_path)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM health_config WHERE id = 1")
        row = cursor.fetchone()
        conn.close()

        if row:
            return dict(row)
        return {
            'cleanup_hour': 3,
            'cleanup_minute': 0,
            'monthly_optimization_day': 0,
            'notify_user_id': None,
            'last_cleanup_date': None,
            'last_optimization_date': None,
            'custom_helper_files': ''
        }

    def get_custom_helper_files(self) -> list:
        """Get list of custom helper files that should be excluded from cleanup"""
        config = self.get_config()
        custom_files = config.get('custom_helper_files', '')
        if not custom_files:
            return []
        # Split by comma or newline, strip whitespace, remove empty strings and .py extension
        files = []
        for f in custom_files.replace('\n', ',').split(','):
            f = f.strip()
            if f:
                # Remove .py extension if present
                if f.endswith('.py'):
                    f = f[:-3]
                files.append(f)
        return files

    def set_custom_helper_files(self, files: list):
        """Set list of custom helper files"""
        # Store as comma-separated, without .py extension
        clean_files = []
        for f in files:
            f = f.strip()
            if f:
                if f.endswith('.py'):
                    f = f[:-3]
                clean_files.append(f)
        self.update_config(custom_helper_files=','.join(clean_files))

    def update_config(self, **kwargs):
        """Update configuration values"""
        if not kwargs:
            return

        conn = self._db(self.settings_db_path)
        cursor = conn.cursor()

        set_clauses = ", ".join([f"{k} = ?" for k in kwargs.keys()])
        values = list(kwargs.values())

        cursor.execute(f"UPDATE health_config SET {set_clauses} WHERE id = 1", values)
        conn.commit()
        conn.close()

    API_CACHE_STALE_SECONDS = 300  # opening the dashboard kicks a background refresh once the cache is older than this

    async def check_wos_api_status(self) -> dict:
        """Cached Gift Redemption API status. Serves the cache and never blocks a
        render on live HTTP; a stale cache triggers a background refresh instead.
        Only the very first call (before the hourly loop has populated the cache)
        probes inline."""
        self._maybe_lazy_refresh()
        if self._cached_wos_api is not None:
            return self._cached_wos_api
        result = await self._probe_wos_api()
        self._cached_wos_api = result
        self._api_cache_at = datetime.now(timezone.utc)
        return result

    async def _probe_wos_api(self) -> dict:
        """Live probe of the Gift Redemption API via a signed gift_code_config call."""
        try:
            gift = self.bot.get_cog("GiftOperations")
            if gift is None:
                return {'status': STATUS_WARNING, 'message': 'Gift Code cog not loaded'}

            url = gift.wos_giftcode_url.rsplit("/", 1)[0] + "/gift_code_config"
            t = str(int(datetime.now(timezone.utc).timestamp()))
            sign = hashlib.md5(f"time={t}{gift.wos_encrypt_key}".encode()).hexdigest()

            timeout = aiohttp.ClientTimeout(total=5)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(url, data={"sign": sign, "time": t}, headers=get_headers()) as response:
                    if response.status == 200:
                        return {'status': STATUS_HEALTHY, 'message': 'Online'}
                    if response.status in (429, 1015, 502, 503, 504):
                        return {'status': STATUS_WARNING, 'message': f'Reachable, rate-limited (HTTP {response.status})'}
                    return {'status': STATUS_ERROR, 'message': f'Error (HTTP {response.status})'}
        except asyncio.TimeoutError:
            return {'status': STATUS_ERROR, 'message': 'Timeout (>5s)'}
        except aiohttp.ClientError:
            return {'status': STATUS_ERROR, 'message': 'Connection failed'}
        except Exception as e:
            self.logger.error(f"Error checking Redemption API status: {e}")
            return {'status': STATUS_ERROR, 'message': f'Check failed: {str(e)[:30]}'}

    async def check_gift_distribution_api(self) -> dict:
        """Cached Gift Distribution API status. See check_wos_api_status."""
        self._maybe_lazy_refresh()
        if self._cached_gift_api is not None:
            return self._cached_gift_api
        result = await self._probe_gift_distribution_api()
        self._cached_gift_api = result
        self._api_cache_at = datetime.now(timezone.utc)
        return result

    def _maybe_lazy_refresh(self) -> None:
        """Kick a background probe of both APIs when the cache is missing or
        older than API_CACHE_STALE_SECONDS. Never blocks the caller, and never
        runs two refreshes at once."""
        if self._api_cache_at is not None:
            age = (datetime.now(timezone.utc) - self._api_cache_at).total_seconds()
            if age < self.API_CACHE_STALE_SECONDS:
                return
        if self._api_refresh_task and not self._api_refresh_task.done():
            return
        self._api_refresh_task = asyncio.create_task(self._refresh_api_cache())

    async def _refresh_api_cache(self) -> None:
        """Probe both APIs once and store the results in the cache."""
        try:
            wos_result, gift_result = await asyncio.gather(
                self._probe_wos_api(), self._probe_gift_distribution_api(),
                return_exceptions=True,
            )
            if isinstance(wos_result, dict):
                self._cached_wos_api = wos_result
            if isinstance(gift_result, dict):
                self._cached_gift_api = gift_result
            self._api_cache_at = datetime.now(timezone.utc)
        except Exception as e:
            self.logger.warning(f"API status refresh failed: {e}")

    async def _probe_gift_distribution_api(self) -> dict:
        """Actual live probe — only called by the cached wrapper or the
        background refresh loop."""
        try:
            timeout = aiohttp.ClientTimeout(total=5)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                start = datetime.now()
                headers = get_headers()
                headers['X-API-Key'] = self.gift_api_key
                async with session.get(self.gift_api_url, headers=headers) as response:
                    elapsed = (datetime.now() - start).total_seconds()

                    if response.status == 200:
                        if elapsed > 3:
                            return {'status': STATUS_WARNING, 'message': f'Online (slow: {elapsed:.1f}s)'}
                        return {'status': STATUS_HEALTHY, 'message': 'Online'}
                    # 429/1015/5xx = reachable but throttled, not a hard error.
                    elif response.status in (429, 1015, 502, 503, 504):
                        return {'status': STATUS_WARNING, 'message': f'Reachable, rate-limited (HTTP {response.status})'}
                    else:
                        return {'status': STATUS_ERROR, 'message': f'Error (HTTP {response.status})'}
        except asyncio.TimeoutError:
            return {'status': STATUS_ERROR, 'message': 'Timeout (>5s)'}
        except aiohttp.ClientError:
            return {'status': STATUS_ERROR, 'message': 'Connection failed'}
        except Exception as e:
            self.logger.error(f"Error checking Gift API status: {e}")
            return {'status': STATUS_ERROR, 'message': 'Check failed'}

    def get_database_health(self) -> dict:
        """Get database health status"""
        if not os.path.exists(self.db_path):
            return {'status': STATUS_ERROR, 'total_mb': 0, 'wal_mb': 0, 'message': 'DB folder missing'}

        total_size = 0
        wal_size = 0

        for filename in os.listdir(self.db_path):
            filepath = os.path.join(self.db_path, filename)
            if os.path.isfile(filepath):
                size = os.path.getsize(filepath)
                total_size += size
                if filename.endswith('-wal'):
                    wal_size += size

        total_mb = total_size / (1024 * 1024)
        wal_mb = wal_size / (1024 * 1024)

        config = self.get_config()
        last_cleanup = config.get('last_cleanup_date') or 'Never'

        # Determine status
        if total_mb > DB_SIZE_ERROR_MB or wal_mb > WAL_SIZE_ERROR_MB:
            status = STATUS_ERROR
        elif total_mb > DB_SIZE_WARNING_MB or wal_mb > WAL_SIZE_WARNING_MB:
            status = STATUS_WARNING
        else:
            status = STATUS_HEALTHY

        return {
            'status': status,
            'total_mb': total_mb,
            'wal_mb': wal_mb,
            'last_cleanup': last_cleanup,
            'message': f'{total_mb:.1f} MB'
        }

    @staticmethod
    def _fmt_storage(mb: float) -> str:
        return f"{mb / 1024:.0f} GB" if mb >= 1024 else f"{mb:.0f} MB"

    @staticmethod
    def _server_disk_quota_mb() -> float | None:
        """Container disk quota in MiB from the host-injected SERVER_DISK var
        (pterodactyl/wings sets it automatically). 0 means unlimited."""
        raw = os.environ.get('SERVER_DISK')
        try:
            mb = float(raw)
            return mb if mb > 0 else None
        except (TypeError, ValueError):
            return None

    def get_disk_health(self) -> dict:
        """Disk usage with a warn/error as space runs low. On a container the
        host filesystem isn't ours to measure, so report the bot directory (the
        server's disk) against its quota; on bare hosts, the real filesystem."""
        container = is_container()
        if container:
            used_mb = self._bot_footprint_mb
            if used_mb is None:
                return {'status': STATUS_HEALTHY, 'free_mb': 0, 'total_mb': 0,
                        'used_pct': 0, 'message': 'Calculating...'}
            quota_mb = self._server_disk_quota_mb()
            if not quota_mb:
                return {'status': STATUS_HEALTHY, 'free_mb': 0, 'total_mb': used_mb,
                        'used_pct': 0, 'message': f"{self._fmt_storage(used_mb)} used"}
            free_mb = max(0, quota_mb - used_mb)
            used_pct = (used_mb / quota_mb) * 100
        else:
            try:
                total, used, free = shutil.disk_usage(".")
            except Exception:
                return {'status': STATUS_WARNING, 'free_mb': 0, 'total_mb': 0,
                        'used_pct': 0, 'message': 'Disk usage unavailable'}
            quota_mb = total / (1024 * 1024)
            free_mb = free / (1024 * 1024)
            used_pct = (used / total) * 100 if total else 0

        # Container quotas use percent thresholds; the absolute-MB floors are
        # tuned for bare VPS disks and too twitchy for a small container quota.
        if used_pct >= DISK_USED_PCT_ERROR or (not container and free_mb < DISK_FREE_ERROR_MB):
            status = STATUS_ERROR
        elif used_pct >= DISK_USED_PCT_WARNING or (not container and free_mb < DISK_FREE_WARNING_MB):
            status = STATUS_WARNING
        else:
            status = STATUS_HEALTHY

        return {
            'status': status,
            'free_mb': free_mb,
            'total_mb': quota_mb,
            'used_pct': used_pct,
            'message': f"{self._fmt_storage(quota_mb - free_mb)} / {self._fmt_storage(quota_mb)} · {used_pct:.0f}% used",
        }

    def get_log_health(self) -> dict:
        """Get log folder health status"""
        if not os.path.exists(self.log_path):
            return {'status': STATUS_HEALTHY, 'total_mb': 0, 'orphaned_count': 0, 'message': 'No logs'}

        total_size = 0
        orphaned_files = []

        for filename in os.listdir(self.log_path):
            filepath = os.path.join(self.log_path, filename)
            if os.path.isfile(filepath):
                total_size += os.path.getsize(filepath)

                # Check if orphaned
                if self._is_orphaned_log(filename):
                    orphaned_files.append(filename)

        total_mb = total_size / (1024 * 1024)
        orphaned_count = len(orphaned_files)

        # Determine status
        if total_mb > LOG_SIZE_ERROR_MB or orphaned_count > ORPHANED_LOGS_ERROR:
            status = STATUS_ERROR
        elif total_mb > LOG_SIZE_WARNING_MB or orphaned_count >= ORPHANED_LOGS_WARNING:
            status = STATUS_WARNING
        else:
            status = STATUS_HEALTHY

        return {
            'status': status,
            'total_mb': total_mb,
            'orphaned_count': orphaned_count,
            'orphaned_files': orphaned_files,
            'message': f'{total_mb:.1f} MB' + (f' ({orphaned_count} old files)' if orphaned_count else '')
        }

    def _is_orphaned_log(self, filename: str) -> bool:
        """Check if a log file is orphaned (rotated or old)"""
        # Skip archive folder
        if filename == 'archive':
            return False

        # Check for rotation patterns: .1, .2, -HOSTNAME.1, etc.
        if any(filename.endswith(f'.{i}') for i in range(1, 10)):
            return True
        if '-' in filename and any(f'.{i}' in filename for i in range(1, 10)):
            return True

        # Check if it's an active log name
        if filename in ACTIVE_LOG_NAMES:
            return False

        # Check file age (older than 7 days and not active)
        try:
            filepath = os.path.join(self.log_path, filename)
            mtime = datetime.fromtimestamp(os.path.getmtime(filepath), timezone.utc)
            if datetime.now(timezone.utc) - mtime > timedelta(days=7):
                if filename not in ACTIVE_LOG_NAMES:
                    return True
        except Exception:
            pass

        return False

    def _scan_imported_module_names(self) -> set:
        """Scan main.py and every cog file for sibling imports, return the set
        of cogs/ module names referenced anywhere in the project. Catches
        helpers that aren't registered as extensions but are still in use."""
        import re

        single_patterns = (
            re.compile(r'^\s*from\s+\.(\w+)\s+import', re.MULTILINE),
            re.compile(r'^\s*from\s+cogs\.(\w+)\s+import', re.MULTILINE),
            re.compile(r'^\s*import\s+cogs\.(\w+)', re.MULTILINE),
        )
        list_patterns = (
            re.compile(r'^\s*from\s+cogs\s+import\s+(.+)$', re.MULTILINE),
            re.compile(r'^\s*from\s+\.\s+import\s+(.+)$', re.MULTILINE),
        )

        files_to_scan = []
        if os.path.isfile('main.py'):
            files_to_scan.append('main.py')
        cogs_path = 'cogs'
        if os.path.isdir(cogs_path):
            for fn in os.listdir(cogs_path):
                if fn.endswith('.py'):
                    files_to_scan.append(os.path.join(cogs_path, fn))

        imported = set()
        for filepath in files_to_scan:
            try:
                with open(filepath, 'r', encoding='utf-8') as f:
                    content = f.read()
            except Exception:
                continue
            for pat in single_patterns:
                for m in pat.finditer(content):
                    imported.add(m.group(1))
            for pat in list_patterns:
                for m in pat.finditer(content):
                    payload = m.group(1).split('#', 1)[0]
                    for piece in payload.split(','):
                        tokens = piece.strip().split()
                        if tokens and tokens[0].replace('_', '').isalnum():
                            imported.add(tokens[0])
        return imported

    def get_unused_cog_files(self) -> list:
        """Detect cog files that are neither loaded as extensions nor imported
        by any other module in the project. Custom-helper exceptions still
        apply on top of the import scan."""
        cogs_path = "cogs"
        if not os.path.exists(cogs_path):
            return []

        loaded_module_names = {
            ext[5:] for ext in self.bot.extensions.keys()
            if ext.startswith("cogs.")
        }
        all_helper_files = set(HELPER_FILES) | set(self.get_custom_helper_files())
        imported_names = self._scan_imported_module_names()

        unused_files = []
        for filename in os.listdir(cogs_path):
            if not filename.endswith('.py'):
                continue
            if filename.startswith('__') and filename != '__init__.py':
                continue

            module_name = filename[:-3]
            if module_name in all_helper_files:
                continue
            if module_name in loaded_module_names:
                continue
            if module_name in imported_names:
                continue

            unused_files.append(filename)

        return sorted(unused_files)

    async def archive_unused_cogs(self, files_to_archive: list) -> dict:
        """
        Archive unused cog files to cogs/archive folder.
        Returns dict with results.
        """
        results = {
            'archived': 0,
            'errors': [],
            'archived_files': []
        }

        if not files_to_archive:
            return results

        cogs_path = "cogs"
        archive_path = os.path.join(cogs_path, "old_cogs_archive")
        os.makedirs(archive_path, exist_ok=True)

        for filename in files_to_archive:
            src_path = os.path.join(cogs_path, filename)
            if not os.path.exists(src_path):
                continue

            try:
                # Add timestamp to avoid overwriting
                timestamp = datetime.now().strftime('%Y%m%d')
                archive_name = f"{filename[:-3]}_{timestamp}.py"
                dst_path = os.path.join(archive_path, archive_name)

                # If file already exists in archive, add counter
                counter = 1
                while os.path.exists(dst_path):
                    archive_name = f"{filename[:-3]}_{timestamp}_{counter}.py"
                    dst_path = os.path.join(archive_path, archive_name)
                    counter += 1

                shutil.move(src_path, dst_path)
                results['archived'] += 1
                results['archived_files'].append(filename)
                self.logger.info(f"Archived unused cog: {filename} -> {archive_name}")

            except Exception as e:
                results['errors'].append(f"{filename}: {e}")
                self.logger.error(f"Failed to archive cog {filename}: {e}")

        return results

    @staticmethod
    def _read_container_memory() -> tuple | None:
        """Container RAM (used_mb, limit_mb) from cgroup, or None off-container.
        'Used' is the working set (usage minus inactive file cache) to match what
        Docker/pterodactyl report; limit_mb is None when the cgroup is unlimited."""
        def _read_int(path):
            with open(path) as f:
                return int(f.read().strip())

        def _stat_value(path, key):
            with open(path) as f:
                for line in f:
                    if line.startswith(key + ' '):
                        return int(line.split()[1])
            return 0

        try:
            if os.path.exists('/sys/fs/cgroup/memory.current'):  # cgroup v2
                usage = _read_int('/sys/fs/cgroup/memory.current')
                inactive = _stat_value('/sys/fs/cgroup/memory.stat', 'inactive_file')
                raw = open('/sys/fs/cgroup/memory.max').read().strip()
                limit = None if raw == 'max' else int(raw)
            elif os.path.exists('/sys/fs/cgroup/memory/memory.usage_in_bytes'):  # cgroup v1
                usage = _read_int('/sys/fs/cgroup/memory/memory.usage_in_bytes')
                inactive = _stat_value('/sys/fs/cgroup/memory/memory.stat', 'total_inactive_file')
                limit = _read_int('/sys/fs/cgroup/memory/memory.limit_in_bytes')
                if limit > (1 << 62):  # v1 unlimited sentinel
                    limit = None
            else:
                return None
        except (OSError, ValueError):
            return None

        used_mb = max(0, usage - inactive) / (1024 * 1024)
        limit_mb = (limit / (1024 * 1024)) if limit else None
        return used_mb, limit_mb

    def get_system_health(self) -> dict:
        """Get system health info"""
        # Uptime
        uptime = datetime.now(timezone.utc) - self.start_time
        days = uptime.days
        hours, remainder = divmod(uptime.seconds, 3600)
        minutes = remainder // 60
        uptime_str = f"{days}d {hours}h {minutes}m" if days else f"{hours}h {minutes}m"

        # Latency
        latency_ms = round(self.bot.latency * 1000)
        if latency_ms > LATENCY_ERROR_MS:
            latency_status = STATUS_ERROR
        elif latency_ms > LATENCY_WARNING_MS:
            latency_status = STATUS_WARNING
        else:
            latency_status = STATUS_HEALTHY

        # Cogs
        loaded_cogs = len(self.bot.cogs)

        # Python/Platform info
        python_version = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
        platform_name = platform.system()

        # Container detection (Docker, Kubernetes, Podman, LXC, etc.)
        if is_container():
            platform_name = "Container"

        # Memory (containers only — cgroup gives both usage and the limit)
        mem = self._read_container_memory()
        memory_msg = None
        memory_status = STATUS_HEALTHY
        if mem:
            used_mb, limit_mb = mem
            if limit_mb:
                mem_pct = (used_mb / limit_mb) * 100
                if mem_pct >= MEM_USED_PCT_ERROR:
                    memory_status = STATUS_ERROR
                elif mem_pct >= MEM_USED_PCT_WARNING:
                    memory_status = STATUS_WARNING
                memory_msg = f"{used_mb:.0f} / {limit_mb:.0f} MiB · {mem_pct:.0f}%"
            else:
                memory_msg = f"{used_mb:.0f} MiB"

        return {
            'uptime': uptime_str,
            'latency_ms': latency_ms,
            'latency_status': latency_status,
            'loaded_cogs': loaded_cogs,
            'python_version': python_version,
            'platform': platform_name,
            'memory_msg': memory_msg,
            'memory_status': memory_status,
        }

    def get_requirements_health(self) -> dict:
        """Check installed packages against requirements.txt"""
        requirements_file = "requirements.txt"
        missing = []
        outdated = []
        ok_count = 0

        try:
            if not os.path.isfile(requirements_file):
                return {
                    'status': STATUS_WARNING,
                    'missing': [],
                    'outdated': [],
                    'ok_count': 0,
                    'total': 0,
                    'error': 'requirements.txt not found'
                }

            with open(requirements_file, 'r') as f:
                lines = f.readlines()

            for line in lines:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue

                # Parse requirement (e.g., "discord.py>=2.5.2" or "aiohttp>=3.11.18")
                match = re.match(r'^([a-zA-Z0-9_.-]+)\s*([<>=!]+)?\s*([0-9a-zA-Z.*]+)?', line)
                if not match:
                    continue

                package_name = match.group(1)
                operator = match.group(2)
                required_version = match.group(3)

                # Normalize package name for lookup (e.g., discord.py -> discord-py)
                lookup_name = package_name.replace('_', '-').lower()

                try:
                    installed_version = get_package_version(lookup_name)

                    # Check version if specified
                    if operator and required_version:
                        installed_v = parse_version(installed_version)
                        required_v = parse_version(required_version)

                        version_ok = True
                        if '>=' in operator:
                            version_ok = installed_v >= required_v
                        elif '==' in operator:
                            version_ok = installed_v == required_v
                        elif '>' in operator:
                            version_ok = installed_v > required_v

                        if not version_ok:
                            outdated.append({
                                'package': package_name,
                                'required': f"{operator}{required_version}",
                                'installed': installed_version
                            })
                        else:
                            ok_count += 1
                    else:
                        ok_count += 1

                except PackageNotFoundError:
                    missing.append(package_name)

            total = ok_count + len(missing) + len(outdated)

            # Determine status
            if missing:
                status = STATUS_ERROR
            elif outdated:
                status = STATUS_WARNING
            else:
                status = STATUS_HEALTHY

            return {
                'status': status,
                'missing': missing,
                'outdated': outdated,
                'ok_count': ok_count,
                'total': total,
                'error': None
            }

        except Exception as e:
            return {
                'status': STATUS_ERROR,
                'missing': [],
                'outdated': [],
                'ok_count': 0,
                'total': 0,
                'error': str(e)
            }

    def get_overall_status(self, db_health: dict, log_health: dict, system_health: dict,
                           wos_api: dict | None = None, gift_api: dict | None = None,
                           requirements: dict | None = None) -> str:
        """Determine overall health status"""
        statuses = [
            db_health['status'], log_health['status'], system_health['latency_status'],
            system_health.get('memory_status', STATUS_HEALTHY),
            self.get_disk_health()['status'],
        ]

        if wos_api:
            statuses.append(wos_api['status'])
        if gift_api:
            statuses.append(gift_api['status'])
        if requirements:
            statuses.append(requirements['status'])

        if STATUS_ERROR in statuses:
            return STATUS_ERROR
        elif STATUS_WARNING in statuses:
            return STATUS_WARNING
        return STATUS_HEALTHY

    def _status_icon(self, status: str) -> str:
        """Get status icon"""
        if status == STATUS_HEALTHY:
            return theme.verifiedIcon
        elif status == STATUS_WARNING:
            return theme.warnIcon
        return theme.deniedIcon

    def _status_color(self, status: str) -> int:
        """Get embed color for status"""
        if status == STATUS_HEALTHY:
            return theme.emColor3  # Green
        elif status == STATUS_WARNING:
            return theme.emColor2  # Yellow/Orange
        return 0xFF0000  # Red

    async def run_cleanup(self) -> dict:
        """Routine unattended cleanup: WAL checkpoints, log archival, legacy
        artifacts, and stale update files. Cog archival is intentionally NOT
        done here — it requires admin confirmation via the manual Run Cleanup
        flow, since misdetection can archive in-use helpers."""
        results = {
            'db_cleaned_mb': 0,
            'logs_archived': 0,
            'legacy_artifacts_removed': [],
            'legacy_packages_removed': [],
            'requirements_cleaned': [],
            'errors': []
        }

        try:
            checkpoint_results = await self._checkpoint_all_databases()
            for r in checkpoint_results:
                if r.get('success') and not r.get('skipped'):
                    results['db_cleaned_mb'] += (r['wal_size_before'] - r['wal_size_after']) / (1024 * 1024)
        except Exception as e:
            results['errors'].append(f"DB cleanup: {e}")
            self.logger.error(f"Cleanup DB error: {e}")

        try:
            archived = await self._archive_orphaned_logs()
            results['logs_archived'] = archived
        except Exception as e:
            results['errors'].append(f"Log archival: {e}")
            self.logger.error(f"Cleanup log error: {e}")

        try:
            results['legacy_artifacts_removed'] = self._remove_legacy_artifacts()
        except Exception as e:
            results['errors'].append(f"Legacy artifacts: {e}")
            self.logger.error(f"Cleanup legacy artifacts error: {e}")

        try:
            results['legacy_packages_removed'] = await self._remove_legacy_packages()
        except Exception as e:
            results['errors'].append(f"Legacy packages: {e}")
            self.logger.error(f"Cleanup legacy packages error: {e}")

        try:
            results['requirements_cleaned'] = self._strip_obsolete_requirements()
        except Exception as e:
            results['errors'].append(f"Requirements cleanup: {e}")
            self.logger.error(f"Cleanup requirements error: {e}")

        self.update_config(last_cleanup_date=datetime.now(timezone.utc).date().isoformat())

        return results

    def _remove_legacy_artifacts(self) -> list:
        """Remove leftover directories and files from older bot versions and
        aborted updates. Returns the list of paths that were removed."""
        removed = []

        for dirname in LEGACY_DIRS + UPDATE_ARTIFACTS_DIRS:
            if os.path.isdir(dirname) and not os.path.islink(dirname):
                try:
                    shutil.rmtree(dirname, onerror=self._on_rmtree_error)
                    removed.append(dirname)
                except Exception as e:
                    self.logger.warning(f"Could not remove dir {dirname}: {e}")

        for filename in LEGACY_FILES + UPDATE_ARTIFACTS_FILES:
            if os.path.isfile(filename):
                try:
                    os.remove(filename)
                    removed.append(filename)
                except Exception as e:
                    self.logger.warning(f"Could not remove file {filename}: {e}")

        # Stale db.bak / db.bak_<timestamp> created by the update flow.
        # Only remove if older than 7 days so a recent backup is still recoverable.
        # Skip symlinks — `db.bak → ../something_important` would otherwise be followed.
        cutoff = datetime.now(timezone.utc).timestamp() - 7 * 86400
        for entry in os.listdir('.'):
            if entry == 'db.bak' or entry.startswith('db.bak_'):
                full = os.path.abspath(entry)
                try:
                    if os.path.islink(full):
                        continue
                    if os.path.getmtime(full) < cutoff and os.path.isdir(full):
                        shutil.rmtree(full, onerror=self._on_rmtree_error)
                        removed.append(entry)
                except Exception as e:
                    self.logger.warning(f"Could not remove {entry}: {e}")

        # Developer-only `tests/` dir: export-ignored from releases, so it should
        # never be in a production install. Remove it there, but leave it alone
        # in a git checkout (presence of `.git`) so developers keep their tests.
        if os.path.isdir("tests") and not os.path.isdir(".git"):
            try:
                shutil.rmtree("tests", onerror=self._on_rmtree_error)
                removed.append("tests")
            except Exception as e:
                self.logger.warning(f"Could not remove tests dir: {e}")

        return removed

    @staticmethod
    def _on_rmtree_error(func, path, _):
        """rmtree onerror hook: clear read-only bit (Windows) and retry."""
        try:
            import stat
            os.chmod(path, stat.S_IWRITE)
            func(path)
        except Exception:
            pass

    async def _remove_legacy_packages(self) -> list:
        """Pip-uninstall legacy packages from old bot versions if installed.
        Runs pip in a thread so the event loop isn't blocked."""
        installed_legacy = []
        for pkg in LEGACY_PACKAGES_TO_REMOVE:
            try:
                get_package_version(pkg)
                installed_legacy.append(pkg)
            except PackageNotFoundError:
                continue
            except Exception:
                continue

        removed = []
        for pkg in installed_legacy:
            try:
                proc = await asyncio.to_thread(
                    subprocess.run,
                    [sys.executable, "-m", "pip", "uninstall", "-y", pkg],
                    capture_output=True, timeout=300,
                )
                if proc.returncode == 0:
                    removed.append(pkg)
                else:
                    self.logger.warning(f"pip uninstall {pkg} returned {proc.returncode}")
            except Exception as e:
                self.logger.warning(f"Could not uninstall {pkg}: {e}")

        return removed

    def _strip_obsolete_requirements(self) -> list:
        """Remove any LEGACY_PACKAGES_TO_REMOVE entries from requirements.txt so
        a later reinstall won't pull them back. Rewrites the file only when it
        actually changes. Returns the package names that were stripped."""
        path = "requirements.txt"
        if not os.path.isfile(path):
            return []

        with open(path, "r", encoding="utf-8") as f:
            lines = f.readlines()

        legacy = {p.lower() for p in LEGACY_PACKAGES_TO_REMOVE}
        kept, stripped = [], []
        for line in lines:
            bare = line.strip()
            if bare and not bare.startswith("#"):
                name = bare
                for sep in ("==", ">=", "<=", "~=", "!="):
                    name = name.split(sep)[0]
                if name.strip().lower() in legacy:
                    stripped.append(name.strip().lower())
                    continue
            kept.append(line)

        if stripped:
            with open(path, "w", encoding="utf-8") as f:
                f.writelines(kept)

        return stripped

    async def _checkpoint_all_databases(self) -> list:
        """Checkpoint all databases"""
        results = []
        if not os.path.exists(self.db_path):
            return results

        db_files = [f for f in os.listdir(self.db_path) if f.endswith('.sqlite')]

        for db_file in db_files:
            db_path = os.path.join(self.db_path, db_file)
            result = await self._checkpoint_database(db_path)
            results.append(result)

        return results

    async def _checkpoint_database(self, db_path: str) -> dict:
        """Run WAL checkpoint on a single database"""
        result = {
            'database': os.path.basename(db_path),
            'success': False,
            'wal_size_before': 0,
            'wal_size_after': 0,
            'skipped': False,
            'error': None
        }

        wal_path = f"{db_path}-wal"

        try:
            if os.path.exists(wal_path):
                result['wal_size_before'] = os.path.getsize(wal_path)

            # Skip if WAL < 1KB
            if result['wal_size_before'] < 1024:
                result['success'] = True
                result['skipped'] = True
                return result

            def do_checkpoint():
                with closing(sqlite3.connect(db_path, timeout=30.0)) as conn:
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, do_checkpoint)

            if os.path.exists(wal_path):
                result['wal_size_after'] = os.path.getsize(wal_path)

            result['success'] = True

        except Exception as e:
            result['error'] = str(e)
            self.logger.error(f"Checkpoint failed for {db_path}: {e}")

        return result

    async def _archive_orphaned_logs(self) -> int:
        """Archive orphaned log files and return count"""
        if not os.path.exists(self.log_path):
            return 0

        orphaned = []
        for filename in os.listdir(self.log_path):
            filepath = os.path.join(self.log_path, filename)
            if os.path.isfile(filepath) and self._is_orphaned_log(filename):
                orphaned.append(filepath)

        if not orphaned:
            return 0

        # Create archive
        os.makedirs(self.archive_path, exist_ok=True)
        archive_name = f"{datetime.now().strftime('%Y-%m-%d')}-cleanup.zip"
        archive_path = os.path.join(self.archive_path, archive_name)

        # If archive already exists today, append number
        counter = 1
        while os.path.exists(archive_path):
            archive_name = f"{datetime.now().strftime('%Y-%m-%d')}-cleanup-{counter}.zip"
            archive_path = os.path.join(self.archive_path, archive_name)
            counter += 1

        try:
            with zipfile.ZipFile(archive_path, 'w', zipfile.ZIP_DEFLATED) as zf:
                for filepath in orphaned:
                    zf.write(filepath, os.path.basename(filepath))

            # Delete originals after successful archive
            for filepath in orphaned:
                os.remove(filepath)

            self.logger.info(f"Archived {len(orphaned)} log files to {archive_name}")
            return len(orphaned)

        except Exception as e:
            self.logger.error(f"Failed to archive logs: {e}")
            raise

    async def run_optimization(self) -> dict:
        """Run deep optimization (VACUUM) on all databases"""
        results = {
            'space_recovered_mb': 0,
            'databases_optimized': 0,
            'errors': []
        }

        if not os.path.exists(self.db_path):
            return results

        db_files = [f for f in os.listdir(self.db_path) if f.endswith('.sqlite')]

        for db_file in db_files:
            db_path = os.path.join(self.db_path, db_file)
            try:
                size_before = os.path.getsize(db_path)

                def do_vacuum():
                    with closing(sqlite3.connect(db_path, timeout=60.0)) as conn:
                        conn.execute("VACUUM")

                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, do_vacuum)

                size_after = os.path.getsize(db_path)
                results['space_recovered_mb'] += (size_before - size_after) / (1024 * 1024)
                results['databases_optimized'] += 1

            except Exception as e:
                results['errors'].append(f"{db_file}: {e}")
                self.logger.error(f"VACUUM failed for {db_path}: {e}")

        self.update_config(last_optimization_date=datetime.now(timezone.utc).date().isoformat())
        return results

    async def cleanup_old_archives(self, days: int = 30):
        """Delete archives older than specified days"""
        if not os.path.exists(self.archive_path):
            return

        cutoff = datetime.now(timezone.utc) - timedelta(days=days)

        for filename in os.listdir(self.archive_path):
            filepath = os.path.join(self.archive_path, filename)
            if os.path.isfile(filepath):
                try:
                    mtime = datetime.fromtimestamp(os.path.getmtime(filepath), timezone.utc)
                    if mtime < cutoff:
                        os.remove(filepath)
                        self.logger.info(f"Deleted old archive: {filename}")
                except Exception as e:
                    self.logger.error(f"Failed to delete old archive {filename}: {e}")

    @tasks.loop(minutes=1)
    async def maintenance_loop(self):
        """Check if it's time to run maintenance"""
        try:
            config = self.get_config()
            now = datetime.now(timezone.utc)

            # Fire at/after the scheduled time (not an exact-minute match) so a
            # missed tick still runs later the same day.
            last_cleanup = config.get('last_cleanup_date')
            scheduled_passed = (now.hour, now.minute) >= (config['cleanup_hour'], config['cleanup_minute'])
            if scheduled_passed and last_cleanup != now.date().isoformat():
                self.logger.info("Starting scheduled cleanup")
                results = await self.run_cleanup()

                # Cleanup old archives
                await self.cleanup_old_archives(30)

            # Check if monthly optimization is due
            opt_day = config.get('monthly_optimization_day', 0)
            if scheduled_passed and opt_day > 0 and now.day == opt_day:
                last_opt = config.get('last_optimization_date')
                if last_opt != now.date().isoformat():
                    self.logger.info("Starting monthly optimization")
                    opt_results = await self.run_optimization()

                    # Notify admin
                    notify_id = config.get('notify_user_id')
                    if notify_id:
                        await self._notify_user(
                            notify_id,
                            f"{theme.verifiedIcon} **Monthly Optimization Complete**\n\n"
                            f"Recovered {opt_results['space_recovered_mb']:.1f} MB from "
                            f"{opt_results['databases_optimized']} databases."
                        )

        except Exception as e:
            self.logger.error(f"Error in maintenance loop: {e}")
            print(f"Error in maintenance loop: {e}")

    @maintenance_loop.before_loop
    async def before_maintenance_loop(self):
        await self.bot.wait_until_ready()

    @tasks.loop(hours=1)
    async def api_status_loop(self):
        """Refresh the cached API status once an hour so the dashboard has a
        warm value to show without a live probe. Runs once on startup, then
        hourly; opening the dashboard also refreshes lazily in between."""
        await self._refresh_api_cache()

    @api_status_loop.before_loop
    async def before_api_status_loop(self):
        await self.bot.wait_until_ready()

    @tasks.loop(minutes=15)
    async def update_bot_footprint_loop(self):
        """Recompute the bot's directory size in a background thread so the Health
        dashboard's container Disk reads stay instant. Only containers consume it;
        bare hosts read the real filesystem, so skip the (venv-inclusive) walk."""
        if not is_container():
            return
        try:
            mb = await asyncio.to_thread(self._compute_bot_footprint_mb)
            self._bot_footprint_mb = mb
        except Exception as e:
            self.logger.warning(f"Bot footprint walk failed: {e}")

    @update_bot_footprint_loop.before_loop
    async def before_update_bot_footprint_loop(self):
        await self.bot.wait_until_ready()

    @staticmethod
    def _compute_bot_footprint_mb() -> float:
        """Total on-disk size of the bot dir (in a thread). Includes the venv and
        caches so it matches the container's real disk usage / quota."""
        bot_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        total = 0
        for root, dirs, files in os.walk(bot_dir):
            for f in files:
                try:
                    total += os.path.getsize(os.path.join(root, f))
                except (OSError, FileNotFoundError):
                    pass
        return total / (1024 * 1024)

    async def _notify_user(self, user_id: int, message: str):
        """Send DM to user"""
        try:
            user = await self.bot.fetch_user(user_id)
            if user:
                await user.send(message)
        except Exception as e:
            self.logger.error(f"Failed to notify user {user_id}: {e}")

    async def cog_unload(self):
        """Cleanup when cog is unloaded"""
        self.maintenance_loop.cancel()
        if self.update_bot_footprint_loop.is_running():
            self.update_bot_footprint_loop.cancel()
        if self.api_status_loop.is_running():
            self.api_status_loop.cancel()
        if self._api_refresh_task and not self._api_refresh_task.done():
            self._api_refresh_task.cancel()
        self.logger.info("[HEALTH] Bot Health cog unloaded")

    def get_loaded_cogs(self) -> list:
        """Get list of loaded cog module names (without 'cogs.' prefix)"""
        cogs = []
        for ext in self.bot.extensions.keys():
            if ext.startswith("cogs."):
                cogs.append(ext[5:])  # Remove "cogs." prefix
        return sorted(cogs)

    async def reload_cogs(self, cog_names: list) -> dict:
        """
        Reload specified cogs.
        Returns dict with 'success', 'failed', and 'errors' lists.
        """
        results = {
            'success': [],
            'failed': [],
            'errors': {}
        }

        for cog_name in cog_names:
            ext_name = f"cogs.{cog_name}"

            # Skip bot_health - can't reload ourselves mid-operation
            if cog_name == "bot_health":
                results['failed'].append(cog_name)
                results['errors'][cog_name] = "Cannot reload bot_health while in use"
                continue
            # Importers keep the old module, so a reload would split the OCR model registry in two.
            if cog_name == "onnx_lifecycle":
                results['failed'].append(cog_name)
                results['errors'][cog_name] = "Restart the bot to apply onnx_lifecycle changes"
                continue

            try:
                # Check if extension is loaded
                if ext_name in self.bot.extensions:
                    await self.bot.reload_extension(ext_name)
                    results['success'].append(cog_name)
                    self.logger.info(f"Reloaded cog: {cog_name}")
                else:
                    # Try to load if not loaded
                    await self.bot.load_extension(ext_name)
                    results['success'].append(cog_name)
                    self.logger.info(f"Loaded cog: {cog_name}")

            except Exception as e:
                results['failed'].append(cog_name)
                results['errors'][cog_name] = str(e)[:100]
                self.logger.error(f"Failed to reload cog {cog_name}: {e}")
                print(f"Failed to reload cog {cog_name}: {e}")

        # Special handling: if pimp_my_bot was reloaded, refresh theme
        if "pimp_my_bot" in results['success']:
            try:
                from .pimp_my_bot import theme
                theme.load()
            except Exception as e:
                self.logger.warning(f"Could not refresh theme after reload: {e}")

        return results

    async def perform_restart(self, interaction: discord.Interaction,
                              allow_update: bool = False, major: int | None = None):
        """
        Perform a bot restart through restart_process, which has the per-platform behaviour.

        When allow_update=True, the --no-update flag is filtered out of the
        relaunch args so the bot's startup updater can pick up a pending
        release. `major` switches to bot v2 or v3.
        """
        self.logger.info(
            f"Bot restart initiated by user (allow_update={allow_update}, major={major})"
        )
        is_windows_host = sys.platform == 'win32' and not is_container()
        if is_windows_host:
            title = f"{theme.refreshIcon} Stopping the bot..."
            description = (
                "The bot is stopping. On Windows the bot does not auto-restart. "
                f"Start it again on the host (`python main.py{f' --v{major}' if major else ''}`) and this "
                "message will refresh once it's back online."
            )
        elif allow_update:
            title = f"{theme.refreshIcon} Restarting & Updating..."
            description = (
                "The bot is restarting and will install the pending update on "
                "startup. This may take a minute."
            )
        else:
            title = f"{theme.refreshIcon} Restarting..."
            description = "The bot is restarting. Please wait a moment."
        self.logger.info(title.replace(chr(10), ' '))

        # Send confirmation message before restart
        try:
            embed = discord.Embed(
                title=title, description=description, color=theme.emColor1,
            )
            await interaction.followup.edit_message(
                message_id=interaction.message.id,
                embed=embed,
                view=None
            )
        except Exception:
            pass

        # Persist where to update the message once the new bot is ready
        try:
            with self._db(self.settings_db_path) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "REPLACE INTO restart_marker (id, channel_id, message_id, initiated_at) "
                    "VALUES (1, ?, ?, ?)",
                    (interaction.channel_id, interaction.message.id,
                     datetime.now(timezone.utc).timestamp()),
                )
                conn.commit()
        except Exception as e:
            self.logger.warning(f"Could not persist restart marker: {e}")

        # Give Discord a moment to send the message
        await asyncio.sleep(1)

        self.logger.info("Self-restarting...")
        restart_process(allow_update=allow_update, major=major)

    @commands.Cog.listener()
    async def on_ready(self):
        """Update the restart confirmation embed once the new bot is ready."""
        if getattr(self, "_restart_marker_checked", False):
            return
        self._restart_marker_checked = True
        await self._consume_restart_marker()

    async def _consume_restart_marker(self):
        """Read and clear the restart marker, then update the original embed."""
        try:
            with self._db(self.settings_db_path) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT channel_id, message_id, initiated_at FROM restart_marker WHERE id = 1"
                )
                row = cursor.fetchone()
                if not row:
                    return
                cursor.execute("DELETE FROM restart_marker WHERE id = 1")
                conn.commit()
        except Exception as e:
            self.logger.error(f"Error reading restart marker: {e}")
            return

        channel_id, message_id, initiated_at = row
        elapsed = datetime.now(timezone.utc).timestamp() - initiated_at

        # Stale marker — bot was offline long enough that the user has likely moved on
        if elapsed > 300:
            self.logger.info(f"Restart marker is stale ({int(elapsed)}s), discarding")
            return

        channel = self.bot.get_channel(channel_id)
        if channel is None:
            self.logger.warning(f"Channel {channel_id} not found for restart message update")
            return
        try:
            message = await channel.fetch_message(message_id)
        except discord.NotFound:
            self.logger.info("Restart message no longer exists, skipping update")
            return
        except discord.Forbidden:
            self.logger.warning(f"No permission to fetch restart message in channel {channel_id}")
            return
        except Exception as e:
            self.logger.error(f"Failed to fetch restart message: {e}")
            return

        embed = discord.Embed(
            title=f"{theme.verifiedIcon} Restart Complete",
            description=(
                f"The bot is back online. Took **{int(elapsed)}s**.\n\n"
                f"_Run `/settings` to continue managing the bot._"
            ),
            color=theme.emColor3,
        )
        try:
            if message.flags.components_v2:  # posted by bot v3, which can't be edited into an embed
                view = discord.ui.LayoutView()
                view.add_item(discord.ui.TextDisplay(f"## {embed.title}\n{embed.description}"))
                await message.edit(view=view)
            else:
                await message.edit(embed=embed, view=None)
        except Exception as e:
            self.logger.error(f"Failed to update restart message: {e}")

    async def show_health_menu(self, interaction: discord.Interaction):
        """Show the main health dashboard"""
        try:
            is_admin, is_global = PermissionManager.is_admin(interaction.user.id)

            if not is_admin or not is_global:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Only Global Admins can access Bot Health.",
                    ephemeral=True
                )
                return

            # Show loading state
            await interaction.response.defer()

            # Gather health data (API checks are async)
            wos_api = await self.check_wos_api_status()
            gift_api = await self.check_gift_distribution_api()
            db_health = self.get_database_health()
            log_health = self.get_log_health()
            system_health = self.get_system_health()
            requirements = self.get_requirements_health()

            overall = self.get_overall_status(db_health, log_health, system_health, wos_api, gift_api, requirements)

            embed = await self._build_health_embed(overall, wos_api, gift_api, db_health, log_health, system_health, requirements)
            view = HealthMenuView(self)

            await interaction.followup.edit_message(
                message_id=interaction.message.id,
                embed=embed,
                view=view
            )

        except Exception as e:
            self.logger.error(f"Error showing health menu: {e}")
            print(f"Error showing health menu: {e}")
            try:
                await interaction.followup.send(
                    f"{theme.deniedIcon} An error occurred loading health status.",
                    ephemeral=True
                )
            except Exception:
                pass

    async def show_servers(self, interaction: discord.Interaction):
        if not await _bot_owner_only(interaction):
            return
        view = ServersView(self, interaction.guild_id)
        await interaction.response.edit_message(embed=await view.build_embed(), view=view, content=None)

    async def _build_health_embed(self, overall: str, wos_api: dict, gift_api: dict,
                            db_health: dict, log_health: dict, system_health: dict,
                            requirements: dict | None = None) -> discord.Embed:
        """Build the health dashboard embed."""
        from . import onnx_lifecycle

        overall_text = (
            "Healthy" if overall == STATUS_HEALTHY
            else "Attention Needed" if overall == STATUS_WARNING
            else "Issues Detected"
        )

        # When healthy, drop the redundant green check; only show warn/error
        # icons so degraded items pop. Topic icons (clock, gear, etc) always show.
        def status_prefix(status: str) -> str:
            if status == STATUS_HEALTHY:
                return ""
            return f"{self._status_icon(status)} "

        deps_prefix = ""
        deps_text = None
        if requirements:
            if requirements.get('error'):
                deps_prefix = status_prefix(STATUS_ERROR)
                deps_text = requirements['error']
            else:
                issues = len(requirements['missing']) + len(requirements['outdated'])
                if issues == 0:
                    deps_text = f"{requirements['total']}/{requirements['total']} OK"
                else:
                    parts = []
                    if requirements['missing']:
                        parts.append(f"{len(requirements['missing'])} missing")
                    if requirements['outdated']:
                        parts.append(f"{len(requirements['outdated'])} outdated")
                    deps_prefix = status_prefix(requirements['status'])
                    deps_text = (
                        f"{requirements['ok_count']}/{requirements['total']} OK "
                        f"({', '.join(parts)})"
                    )

        ocr_status, ocr_summary = self._build_ocr_summary(
            onnx_lifecycle.get_status_lines()
        )
        disk_health = self.get_disk_health()
        disk_msg = disk_health['message']
        error_count, errors_by_file = await asyncio.to_thread(count_recent_errors, self.log_path)

        uptime = system_health['uptime']
        if uptime.startswith('0h '):
            uptime = uptime[3:]

        embed = discord.Embed(
            title=f"{theme.heartIcon} Bot Health",
            description="Status of services, system resources, and storage.",
            color=self._status_color(overall),
        )

        embed.add_field(
            name="Health",
            value=(
                f"{status_prefix(overall)}**Overall:** {overall_text}\n"
                f"{theme.ticketIcon} {status_prefix(wos_api['status'])}**Redemption API:** {wos_api['message']}\n"
                f"{theme.giftIcon} {status_prefix(gift_api['status'])}**Distribution API:** {gift_api['message']}\n"
                f"{theme.globeIcon} {status_prefix(ocr_status)}**OCR Engines:** {ocr_summary}"
            ),
            inline=True,
        )

        system_lines = [
            f"{theme.timeIcon} **Uptime:** {uptime}",
            f"{theme.boltIcon} {status_prefix(system_health['latency_status'])}**Latency:** {system_health['latency_ms']}ms",
            f"{theme.settingsIcon} **Cogs:** {system_health['loaded_cogs']}",
            f"{theme.infoIcon} **Python:** {system_health['python_version']} on {system_health['platform']}",
        ]
        if system_health.get('memory_msg'):
            system_lines.append(
                f"{theme.chartIcon} {status_prefix(system_health['memory_status'])}**Memory:** {system_health['memory_msg']}"
            )
        pq = self.bot.get_cog("ProcessQueue")
        if pq is not None:
            qc = pq.queue_counts()
            system_lines.append(
                f"{theme.boltIcon} **Queue:** {qc['queued']} queued, "
                f"{qc['active']} active, {qc['failed']} failed"
            )
        embed.add_field(name="System", value="\n".join(system_lines), inline=True)

        storage_lines = [
            f"{theme.saveIcon} {status_prefix(disk_health['status'])}**Disk:** {disk_msg}",
            f"{theme.archiveIcon} {status_prefix(db_health['status'])}**Databases:** {db_health['message']}",
            f"{theme.documentIcon} {status_prefix(log_health['status'])}**Logs:** {log_health['message']}",
        ]
        embed.add_field(name="Storage", value="\n".join(storage_lines), inline=True)

        # Full width: these messages are too long for a narrow column.
        check_lines = [
            f"{theme.documentIcon} {status_prefix(error_count_status(error_count))}**Logged Errors:** "
            f"{error_count_message(error_count, errors_by_file)}",
        ]
        if deps_text:
            check_lines.append(f"{theme.packageIcon} {deps_prefix}**Dependencies:** {deps_text}")
        embed.add_field(name="Errors and Dependencies", value="\n".join(check_lines), inline=False)

        embed.add_field(
            name="Actions",
            value=(
                f"{theme.upperDivider}\n"
                f"{theme.cleanIcon} **Run Cleanup**\n"
                f"└ Reclaim DB space, archive old logs, sweep stale legacy files\n"
                f"{theme.refreshIcon} **Reload Cogs**\n"
                f"└ Reload code from disk without restarting the whole bot\n"
                f"{theme.refreshIcon} **Restart Bot**\n"
                f"└ Full restart: stops the bot and relaunches it\n"
                f"{theme.boltIcon} **Running Now**\n"
                f"└ See long-running work like redemptions and scans, and stop it\n"
                f"{theme.settingsIcon} **Settings**\n"
                f"└ Cleanup schedule, issue alerts, and how long menus and confirmations stay open\n"
                f"{theme.lowerDivider}"
            ),
            inline=False,
        )

        return embed

    def _build_ocr_summary(self, status_lines: list[dict]) -> tuple[str, str]:
        """Compact OCR engines summary for the Health section.

        Returns (status, message) — status uses STATUS_* constants and is fed
        into status_prefix so degraded states get a warn/error icon. Pinned
        engines (e.g. captcha) and unloaded-but-ready engines all count as
        'configured'; engines currently held by an active session count as
        'in use'."""
        if not status_lines:
            return STATUS_HEALTHY, "Not configured"
        total = len(status_lines)
        in_use = sum(1 for s in status_lines if s.get('refcount', 0) > 0)
        if in_use:
            msg = f"{total} configured · {in_use} in use"
        else:
            msg = f"{total} configured"
        return STATUS_HEALTHY, msg

class HealthMenuView(discord.ui.View):
    """Main Bot Health menu — flat layout with inline restart confirmation."""

    def __init__(self, cog: BotHealth):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self._confirming_restart = False
        self._force_restart = False
        self._build_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        # Re-check per interaction: the menu-open gate doesn't cover button clicks.
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if not (is_admin and is_global):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only global admins can use the Bot Health menu.",
                ephemeral=True,
            )
            return False
        return True

    def _build_components(self):
        self.clear_items()
        if self._confirming_restart:
            confirm_btn = discord.ui.Button(
                label="Restart Anyway" if self._force_restart else "Confirm Restart",
                emoji=theme.warnIcon,
                style=discord.ButtonStyle.danger,
                row=0,
            )
            confirm_btn.callback = self._on_confirm_restart
            self.add_item(confirm_btn)

            cancel_btn = discord.ui.Button(
                label="Cancel",
                emoji=theme.deniedIcon,
                style=discord.ButtonStyle.secondary,
                row=0,
            )
            cancel_btn.callback = self._on_cancel_restart
            self.add_item(cancel_btn)
            return

        cleanup_btn = discord.ui.Button(
            label="Run Cleanup",
            emoji=theme.cleanIcon,
            style=discord.ButtonStyle.success,
            row=0,
        )
        cleanup_btn.callback = self._on_cleanup
        self.add_item(cleanup_btn)

        reload_btn = discord.ui.Button(
            label="Reload Cogs",
            emoji=theme.refreshIcon,
            style=discord.ButtonStyle.success,
            row=0,
        )
        reload_btn.callback = self._on_reload_cogs
        self.add_item(reload_btn)

        restart_btn = discord.ui.Button(
            label="Restart Bot",
            emoji=theme.refreshIcon,
            style=discord.ButtonStyle.danger,
            row=0,
        )
        restart_btn.callback = self._on_restart_request
        self.add_item(restart_btn)

        running_btn = discord.ui.Button(
            label="Running Now",
            emoji=theme.boltIcon,
            style=discord.ButtonStyle.primary,
            row=1,
        )
        running_btn.callback = self._on_running_now
        self.add_item(running_btn)

        settings_btn = discord.ui.Button(
            label="Settings",
            emoji=theme.settingsIcon,
            style=discord.ButtonStyle.secondary,
            row=1,
        )
        settings_btn.callback = self._on_settings
        self.add_item(settings_btn)

        back_btn = discord.ui.Button(
            label="Back",
            emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary,
            row=1,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    def _build_restart_confirm_embed(self, busy: str | None = None) -> discord.Embed:
        is_windows_host = sys.platform == 'win32' and not is_container()
        if is_windows_host:
            tail = (
                f"\n{theme.warnIcon} **Windows host detected.** The bot will "
                f"stop here. It does **not** auto-restart. Someone with "
                f"access to the host needs to start it again with "
                f"`python main.py`."
            )
        else:
            tail = "The bot will reconnect automatically."
        busy_note = (
            f"\n\n{theme.warnIcon} **{busy}.** Restarting interrupts it; "
            f"interrupted queue work is re-queued and resumes on next start "
            f"(re-run it if it was stuck)."
            if busy else ""
        )
        return discord.Embed(
            title=f"{theme.warnIcon} Restart Bot",
            description=(
                f"Are you sure you want to restart the bot?\n\n"
                f"**What will happen:**\n"
                f"• Active sessions and menus will stop working\n"
                f"• Running tasks will be cancelled\n"
                f"• Bot will be offline briefly during restart\n"
                f"• All data is saved — nothing will be lost\n\n"
                f"{tail}{busy_note}"
            ),
            color=0xFF0000,
        )

    async def _on_cleanup(self, interaction: discord.Interaction):
        await interaction.response.defer()

        progress_embed = discord.Embed(
            title=f"{theme.refreshIcon} Running Cleanup…",
            description=(
                "Optimizing databases, archiving old logs, and "
                "archiving any unused cog files. This may take a moment."
            ),
            color=theme.emColor1,
        )
        await interaction.followup.edit_message(
            message_id=interaction.message.id, embed=progress_embed, view=None
        )

        results = await self.cog.run_cleanup()

        result_parts = []
        if results['db_cleaned_mb'] > 0:
            result_parts.append(f"Recovered {results['db_cleaned_mb']:.1f} MB from databases")
        else:
            result_parts.append("Databases already optimized")

        if results['logs_archived'] > 0:
            result_parts.append(f"Archived {results['logs_archived']} old log files")
        else:
            result_parts.append("No old logs to archive")

        legacy = results.get('legacy_artifacts_removed') or []
        if legacy:
            result_parts.append(f"Removed {len(legacy)} legacy item(s): {', '.join(legacy[:5])}")

        pkgs = results.get('legacy_packages_removed') or []
        if pkgs:
            result_parts.append(f"Uninstalled legacy package(s): {', '.join(pkgs)}")

        reqs = results.get('requirements_cleaned') or []
        if reqs:
            result_parts.append(f"Removed obsolete requirements entries: {', '.join(reqs)}")

        if results['errors']:
            result_parts.append(f"\n{theme.warnIcon} Some issues: {', '.join(results['errors'][:2])}")

        unused_cogs = self.cog.get_unused_cog_files()

        if unused_cogs:
            file_list = "\n".join(f"• `{f}`" for f in unused_cogs[:15])
            if len(unused_cogs) > 15:
                file_list += f"\n*…and {len(unused_cogs) - 15} more*"
            embed = discord.Embed(
                title=f"{theme.warnIcon} Review Unused Cog Files",
                description=(
                    f"**Database & log cleanup**\n"
                    f"{theme.upperDivider}\n"
                    + "\n".join(f"• {p}" for p in result_parts) + "\n"
                    f"{theme.lowerDivider}\n\n"
                    f"**{len(unused_cogs)}** file(s) in `cogs/` look unused. They're "
                    f"not loaded as cogs and aren't imported anywhere we could detect.\n\n"
                    f"{file_list}\n\n"
                    f"{theme.warnIcon} Files would be moved to `cogs/old_cogs_archive/` "
                    f"(recoverable, not deleted). Review carefully before confirming. "
                    f"Any false positives can be added to **Manage Exceptions** first."
                ),
                color=theme.emColor2,
            )
            await interaction.followup.edit_message(
                message_id=interaction.message.id, embed=embed,
                view=CleanCogsConfirmView(self.cog, unused_cogs, self),
            )
            return

        wos_api = await self.cog.check_wos_api_status()
        gift_api = await self.cog.check_gift_distribution_api()
        db_health = self.cog.get_database_health()
        log_health = self.cog.get_log_health()
        system_health = self.cog.get_system_health()
        requirements = self.cog.get_requirements_health()
        overall = self.cog.get_overall_status(
            db_health, log_health, system_health, wos_api, gift_api, requirements
        )
        embed = await self.cog._build_health_embed(
            overall, wos_api, gift_api, db_health, log_health, system_health, requirements
        )
        embed.add_field(
            name=f"{theme.verifiedIcon} Cleanup Complete",
            value="\n".join(result_parts) + "\nNo unused cog files detected.",
            inline=False,
        )
        await interaction.followup.edit_message(
            message_id=interaction.message.id, embed=embed, view=self
        )

    async def _on_settings(self, interaction: discord.Interaction):
        config = self.cog.get_config()
        await interaction.response.send_modal(HealthSettingsModal(self.cog, config))

    async def _on_reload_cogs(self, interaction: discord.Interaction):
        loaded = self.cog.get_loaded_cogs()
        embed = discord.Embed(
            title=f"{theme.refreshIcon} Reload Cogs",
            description=(
                f"Select cogs to reload from the dropdown below.\n\n"
                f"**{len(loaded)}** cogs currently loaded.\n\n"
                f"{theme.warnIcon} *Reloading a cog will reset any in-memory state "
                f"(cached data, running tasks). Database data is preserved.*"
            ),
            color=theme.emColor1,
        )
        await interaction.response.edit_message(
            embed=embed,
            view=ReloadCogsView(self.cog, loaded, self),
        )

    async def _on_restart_request(self, interaction: discord.Interaction):
        busy = _active_work_summary(self.cog.bot)
        self._confirming_restart = True
        self._force_restart = bool(busy)
        self._build_components()
        await interaction.response.edit_message(
            embed=self._build_restart_confirm_embed(busy), view=self
        )

    async def _on_confirm_restart(self, interaction: discord.Interaction):
        await interaction.response.defer()
        await self.cog.perform_restart(interaction)

    async def _on_cancel_restart(self, interaction: discord.Interaction):
        self._confirming_restart = False
        self._force_restart = False
        self._build_components()
        # Re-fetch and re-render the dashboard
        wos_api = await self.cog.check_wos_api_status()
        gift_api = await self.cog.check_gift_distribution_api()
        db_health = self.cog.get_database_health()
        log_health = self.cog.get_log_health()
        system_health = self.cog.get_system_health()
        requirements = self.cog.get_requirements_health()
        overall = self.cog.get_overall_status(
            db_health, log_health, system_health, wos_api, gift_api, requirements
        )
        embed = await self.cog._build_health_embed(
            overall, wos_api, gift_api, db_health, log_health, system_health, requirements
        )
        await interaction.response.edit_message(embed=embed, view=self)

    async def _dashboard_embed(self) -> discord.Embed:
        wos_api = await self.cog.check_wos_api_status()
        gift_api = await self.cog.check_gift_distribution_api()
        db_health = self.cog.get_database_health()
        log_health = self.cog.get_log_health()
        system_health = self.cog.get_system_health()
        requirements = self.cog.get_requirements_health()
        overall = self.cog.get_overall_status(
            db_health, log_health, system_health, wos_api, gift_api, requirements
        )
        return await self.cog._build_health_embed(
            overall, wos_api, gift_api, db_health, log_health, system_health, requirements
        )

    async def _on_running_now(self, interaction: discord.Interaction):
        view = RunningNowView(self.cog)
        await interaction.response.edit_message(embed=await view.build_embed(), view=view, content=None)

    async def _on_back(self, interaction: discord.Interaction):
        try:
            main_menu_cog = self.cog.bot.get_cog("MainMenu")
            if main_menu_cog:
                await main_menu_cog.show_maintenance(interaction)
        except Exception as e:
            self.cog.logger.error(f"Error returning to maintenance menu: {e}")
            print(f"Error returning to maintenance menu: {e}")


def describe_job(process: dict, alliance_names: dict) -> str:
    """One plain-language line for a queue job."""
    action, details = process['action'], process.get('details') or {}
    alliance = alliance_names.get(process.get('alliance_id')) or details.get('alliance_name') or "an alliance"
    if action == 'gift_validate':
        return f"Checking gift code `{details.get('giftcode', '?')}`"
    if action == 'gift_redeem':
        return f"Redeeming gift code `{details.get('giftcode', '?')}` for {alliance}"
    if action == 'gift_redeem_member':
        who = details.get('nickname') or details.get('fid', '?')
        count = len(details.get('codes') or [])
        return f"Redeeming {count} missed {'code' if count == 1 else 'codes'} for {who}"
    if action == 'member_add':
        return f"Adding members to {details.get('alliance_name') or alliance}"
    if action == 'state_resolve':
        total = details.get('total', 0)
        checked = total - len(details.get('remaining') or [])
        name = "State auto-scan" if details.get('mode') == 'auto' else "State scan"
        return f"{name} ({checked}/{total} members)"
    if action == 'api_sync':
        if details.get('troops'):
            return f"Troop tier check for {alliance}" if details.get('alliance_id') else "Troop tier check"
        return f"Player sync for {alliance}" if details.get('alliance_id') else "Player sync, all alliances"
    return action


def _alliance_names() -> dict:
    try:
        return dict(PermissionManager.list_alliances())
    except sqlite3.Error:
        return {}


async def _global_admin_only(interaction: discord.Interaction) -> bool:
    # Re-check per interaction: the menu-open gate doesn't cover button clicks.
    is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
    if not (is_admin and is_global):
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only global admins can use the Bot Health menu.", ephemeral=True)
        return False
    return True


class RunningNowView(MenuView):
    """Bot Health -> Running Now: long-running work, with Stop and Clear Queue."""

    MAX_LISTED = 10

    def __init__(self, cog):
        super().__init__()
        self.cog = cog
        self.last_result = None
        self.jobs = {}
        self.names = {}

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_admin_only(interaction)

    def _queue(self):
        return self.cog.bot.get_cog("ProcessQueue")

    def _button(self, label, emoji, style, row, callback):
        button = discord.ui.Button(label=label, emoji=emoji, style=style, row=row)
        button.callback = callback
        self.add_item(button)

    async def build_embed(self) -> discord.Embed:
        pq = self._queue()
        self.names = names = await asyncio.to_thread(_alliance_names)
        running = pq.running_info() if pq else None
        queued = pq.queued_processes() if pq else []
        self.jobs = {p['id']: p for p in ([running] if running else []) + queued}
        self.clear_items()

        lines = [
            "Work that takes a while, like gift code redemptions, member adds and state scans. "
            "You can stop anything that's stuck or no longer needed.\n",
            f"{theme.upperDivider}",
        ]
        if running:
            minutes = int((datetime.now() - running['started']).total_seconds() // 60) if running.get('started') else 0
            lines.append(f"{theme.boltIcon} **Running:** {describe_job(running, names)}")
            if running.get('stopping'):
                lines.append("└ Stopping at its next safe point...")
            elif running['action'] in process_queue.STOPPABLE_ACTIONS:
                lines.append(f"└ Running for {minutes} min.")
            else:
                lines.append(f"└ Running for {minutes} min. This one can't be stopped and finishes on its own.")
        else:
            lines.append(f"{theme.boltIcon} **Running:** nothing.")
        lines.append(f"{theme.hourglassIcon} **Waiting in the queue:** `{len(queued)}`")
        lines += [f"└ {describe_job(p, names)}" for p in queued[:self.MAX_LISTED]]
        if len(queued) > self.MAX_LISTED:
            lines.append(f"└ ...and {len(queued) - self.MAX_LISTED} more")
        from . import gift_redemption, onnx_lifecycle
        ocr = onnx_lifecycle.models_in_use()
        if ocr:
            lines.append(f"{theme.globeIcon} **Screenshot reading (OCR):** {ocr} {'reader' if ocr == 1 else 'readers'} busy. "
                         f"This finishes on its own.")
        gift_cog = self.cog.bot.get_cog("GiftOperations")
        pause = gift_redemption.rate_limit_wait(gift_cog) if gift_cog else 0
        if pause:
            lines.append(f"{theme.timeIcon} **Gift code API limit:** redemptions are paused for another {int(pause)}s.")
        lines.append(f"{theme.lowerDivider}")
        lines += [
            f"{theme.deniedIcon} **Pick a job**",
            "└ Stop a job from the list. A running job stops at its next safe point.",
            f"{theme.refreshIcon} **Refresh**",
            "└ Check progress again.",
            f"{theme.cleanIcon} **Clear Queue**",
            "└ Remove every waiting and failed job at once.",
        ]
        if self.last_result:
            lines.append(f"\n{theme.verifiedIcon} {self.last_result}")

        options = []
        if running and running['action'] in process_queue.STOPPABLE_ACTIONS and not running.get('stopping'):
            options.append(discord.SelectOption(label=describe_job(running, names)[:100],
                                                value=str(running['id']), description="Running now"))
        options += [discord.SelectOption(label=describe_job(p, names)[:100], value=str(p['id']),
                                         description="Waiting in the queue") for p in queued[:25 - len(options)]]
        if options:
            select = discord.ui.Select(placeholder="Pick a job to stop", options=options, row=0)
            select.callback = self._on_pick
            self.add_item(select)
        self._button("Refresh", theme.refreshIcon, discord.ButtonStyle.primary, 1, self._on_refresh)
        self._button("Clear Queue", theme.cleanIcon, discord.ButtonStyle.secondary, 1, self._on_clear_request)
        self._button("Back", theme.backIcon, discord.ButtonStyle.secondary, 1, self._on_back)
        return discord.Embed(title=f"{theme.boltIcon} Running Now", description="\n".join(lines),
                             color=theme.emColor1)

    def confirm_embed(self, pid) -> discord.Embed:
        """The 'are you sure?' text for stopping job `pid`, or for Clear Queue when pid is None."""
        if pid is None:
            pq = self._queue()
            counts = pq.queue_counts() if pq else {'queued': 0, 'failed': 0, 'active': 0}
            text = (f"Remove every waiting and failed job?\n\n**Waiting:** {counts['queued']}\n"
                    f"**Failed:** {counts['failed']}\n**Running (kept):** {counts['active']}\n\n"
                    f"This can't be undone.")
            return discord.Embed(title=f"{theme.warnIcon} Clear Queue", description=text, color=theme.emColor4)
        job = self.jobs.get(pid)
        what = describe_job(job, self.names) if job else "This job"
        text = (f"**{what}**\n\n"
                + ("It stops at its next safe point. Work it already finished is kept."
                   if job and job.get('started') else "It's removed from the queue and won't run."))
        return discord.Embed(title=f"{theme.warnIcon} Stop This Job?", description=text, color=theme.emColor4)

    async def _show(self, interaction: discord.Interaction):
        await interaction.response.edit_message(embed=await self.build_embed(), view=self, content=None)

    async def _ask(self, interaction: discord.Interaction, pid):
        if pid is None:
            await _ask_confirm(interaction, self, "Clear Queue", self.clear_queue, self.confirm_embed(pid))
        else:
            await _ask_confirm(interaction, self, "Stop", lambda: self.stop_job(pid), self.confirm_embed(pid))

    async def _on_pick(self, interaction: discord.Interaction):
        await self._ask(interaction, int(interaction.data["values"][0]))

    async def _on_refresh(self, interaction: discord.Interaction):
        self.last_result = None
        await self._show(interaction)

    async def _on_clear_request(self, interaction: discord.Interaction):
        await self._ask(interaction, None)

    async def stop_job(self, pid):
        pq = self._queue()
        job = self.jobs.get(pid) or {}
        outcome = pq.cancel_process(pid) if pq else 'gone'
        self.cog.logger.info(f"Bot Health: admin stopped process id={pid} ({outcome})")
        self.last_result = {
            'removed': "Removed it from the queue.",
            'stopping': "Stopping it. It finishes up at its next safe point.",
            'unstoppable': "That job can't be stopped mid-run. It finishes on its own.",
        }.get(outcome, "That job had already finished.")
        is_auto_scan = job.get('action') == 'state_resolve' and (job.get('details') or {}).get('mode') == 'auto'
        if is_auto_scan and outcome in ('removed', 'stopping'):
            await asyncio.to_thread(gift_state_resolver.set_scan_enabled, False)
            self.last_result += (" Auto-scan is switched off too, so it doesn't start again. "
                                 "Turn it back on under Alliances -> Member States -> State Scan.")

    async def clear_queue(self):
        pq = self._queue()
        removed = pq.clear_processes(("queued", "failed")) if pq else 0
        self.cog.logger.info(f"Bot Health: admin cleared {removed} queued/failed process(es)")
        self.last_result = f"Cleared {removed} waiting or failed {'job' if removed == 1 else 'jobs'}."

    async def _on_back(self, interaction: discord.Interaction):
        view = HealthMenuView(self.cog)
        await interaction.response.edit_message(embed=await view._dashboard_embed(), view=view, content=None)



async def _ask_confirm(interaction: discord.Interaction, parent, label: str, action, embed: discord.Embed):
    confirm = _HealthConfirmView(parent, interaction.message, label, action)
    await interaction.response.send_message(embed=embed, view=confirm, ephemeral=True)
    confirm.message = await interaction.original_response()


class _HealthConfirmView(ConfirmView):
    """Ephemeral 'are you sure?'; Confirm runs `action` and refreshes the parent menu message."""

    def __init__(self, parent, parent_message: discord.Message, label: str, action):
        super().__init__(f"{label.lower()} confirmation")
        self.parent, self.parent_message, self.action = parent, parent_message, action
        for text, emoji, style, callback in (
                (label, theme.warnIcon, discord.ButtonStyle.danger, self._confirm),
                ("Cancel", theme.deniedIcon, discord.ButtonStyle.secondary, self._cancel)):
            button = discord.ui.Button(label=text, emoji=emoji, style=style)
            button.callback = callback
            self.add_item(button)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await self.parent.interaction_check(interaction)

    async def _confirm(self, interaction: discord.Interaction):
        self.stop()
        await interaction.response.defer()
        await self.action()
        await self.parent_message.edit(embed=await self.parent.build_embed(), view=self.parent, content=None)
        await interaction.delete_original_response()

    async def _cancel(self, interaction: discord.Interaction):
        self.stop()
        await interaction.response.defer()
        await interaction.delete_original_response()


async def _bot_owner_only(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_owner(interaction.user.id):
        return True
    await interaction.response.send_message(
        f"{theme.deniedIcon} Only the bot owner can manage the servers the bot is in.", ephemeral=True)
    return False


def _alliances_per_server() -> dict:
    try:
        with closing(sqlite3.connect(PermissionManager.ALLIANCE_DB)) as db:
            return dict(db.execute(
                "SELECT discord_server_id, COUNT(*) FROM alliance_list GROUP BY discord_server_id").fetchall())
    except sqlite3.Error:
        return {}


def _plural(count: int, word: str) -> str:
    return f"{count} {word}{'' if count == 1 else 's'}"


class ServersView(MenuView):
    """Maintenance -> Leave a Server: every server the bot is in; the bot owner can make it leave one."""

    MAX_LISTED = 25

    def __init__(self, cog, current_guild_id: int | None):
        super().__init__()
        self.cog = cog
        self.current_guild_id = current_guild_id
        self.last_result = None

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _bot_owner_only(interaction)

    def _describe(self, guild: discord.Guild, alliances: dict) -> str:
        return (f"{_plural(guild.member_count or 0, 'member')}, "
                f"{_plural(alliances.get(guild.id, 0), 'alliance')}")

    async def build_embed(self) -> discord.Embed:
        alliances = await asyncio.to_thread(_alliances_per_server)
        guilds = sorted(self.cog.bot.guilds, key=lambda g: g.name.lower())
        others = [g for g in guilds if g.id != self.current_guild_id]
        self.clear_items()

        lines = [
            "Every Discord server this bot is in. You can make the bot leave a server here, "
            "even one you're no longer a member of.\n",
            f"{theme.upperDivider}",
        ]
        for guild in guilds[:self.MAX_LISTED]:
            here = " (this server)" if guild.id == self.current_guild_id else ""
            lines.append(f"{theme.globeIcon} **{discord.utils.escape_markdown(guild.name)}**{here}")
            lines.append(f"└ {self._describe(guild, alliances)}")
        if len(guilds) > self.MAX_LISTED:
            lines.append(f"└ ...and {len(guilds) - self.MAX_LISTED} more")
        lines += [
            f"{theme.lowerDivider}",
            f"{theme.deniedIcon} **Pick a server**",
            "└ Make the bot leave it. You're asked to confirm first.",
            "To remove the bot from this server, kick it from the member list here.",
        ]
        if self.last_result:
            lines.append(f"\n{theme.verifiedIcon} {self.last_result}")

        if others:
            options = [discord.SelectOption(label=g.name[:100], value=str(g.id),
                                            description=self._describe(g, alliances)[:100])
                       for g in others[:25]]
            select = discord.ui.Select(placeholder="Pick a server to leave", options=options, row=0)
            select.callback = self._on_pick
            self.add_item(select)
        back = discord.ui.Button(label="Back", emoji=theme.backIcon, style=discord.ButtonStyle.secondary, row=1)
        back.callback = self._on_back
        self.add_item(back)
        return discord.Embed(title=f"{theme.shutdownDoorIcon} Leave a Server", description="\n".join(lines),
                             color=theme.emColor1)

    def confirm_embed(self, guild: discord.Guild) -> discord.Embed:
        text = (f"The bot leaves **{discord.utils.escape_markdown(guild.name)}**.\n\n"
                f"Its alliances and member data stay in the bot's database. Scheduled notifications "
                f"for that server are paused. To bring the bot back, someone with Manage Server "
                f"permission there has to invite it again.")
        return discord.Embed(title=f"{theme.warnIcon} Leave This Server?", description=text, color=theme.emColor4)

    async def leave(self, guild_id: int):
        guild = self.cog.bot.get_guild(guild_id)
        if guild is None:
            self.last_result = "The bot had already left that server."
            return
        await guild.leave()
        self.cog.logger.info(f"Bot Health: owner made the bot leave server {guild.name} ({guild.id})")
        self.last_result = f"The bot left **{discord.utils.escape_markdown(guild.name)}**."

    async def _on_pick(self, interaction: discord.Interaction):
        guild_id = int(interaction.data["values"][0])
        guild = self.cog.bot.get_guild(guild_id)
        if guild is None:
            self.last_result = "The bot had already left that server."
            await interaction.response.edit_message(embed=await self.build_embed(), view=self, content=None)
            return
        await _ask_confirm(interaction, self, "Leave Server", lambda: self.leave(guild_id),
                           self.confirm_embed(guild))

    async def _on_back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class CleanCogsConfirmView(discord.ui.View):
    """Confirmation view for cleaning unused cog files"""
    def __init__(self, cog: BotHealth, unused_files: list, parent_view: HealthMenuView):
        super().__init__(timeout=confirm_timeout())
        self.cog = cog
        self.unused_files = unused_files
        self.parent_view = parent_view

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if not (is_admin and is_global):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only global admins can confirm this action.",
                ephemeral=True,
            )
            return False
        return True

    @discord.ui.button(
        label="Archive Files",
        emoji=theme.verifiedIcon,
        style=discord.ButtonStyle.danger,
        custom_id="confirm_clean_cogs"
    )
    async def confirm_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()

        # Show progress
        progress_embed = discord.Embed(
            title=f"{theme.refreshIcon} Archiving Files...",
            description="Moving unused files to archive folder.",
            color=theme.emColor1
        )
        await interaction.followup.edit_message(message_id=interaction.message.id, embed=progress_embed, view=None)

        # Archive the files
        results = await self.cog.archive_unused_cogs(self.unused_files)

        # Build result embed
        if results['archived'] > 0:
            description = (
                f"Successfully archived **{results['archived']}** file(s) to `cogs/old_cogs_archive/`\n\n"
                f"**Archived files:**\n"
                + "\n".join([f"• `{f}`" for f in results['archived_files'][:10]])
                + (f"\n*...and {len(results['archived_files']) - 10} more*" if len(results['archived_files']) > 10 else "")
            )
            if results['errors']:
                description += f"\n\n{theme.warnIcon} **Some errors:**\n" + "\n".join(results['errors'][:3])

            embed = discord.Embed(
                title=f"{theme.verifiedIcon} Cleanup Complete",
                description=description,
                color=theme.emColor3
            )
        else:
            embed = discord.Embed(
                title=f"{theme.warnIcon} No Files Archived",
                description="Could not archive any files." + (f"\n\nErrors: {', '.join(results['errors'][:3])}" if results['errors'] else ""),
                color=theme.emColor2
            )

        await interaction.followup.edit_message(message_id=interaction.message.id, embed=embed, view=self.parent_view)

    @discord.ui.button(
        label="Manage Exceptions",
        emoji=theme.settingsIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="manage_exceptions"
    )
    async def exceptions_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        """Open modal to manage custom helper file exceptions"""
        custom_files = self.cog.get_custom_helper_files()
        modal = CustomHelperFilesModal(self.cog, custom_files, self.unused_files, self.parent_view)
        await interaction.response.send_modal(modal)

    @discord.ui.button(
        label="Cancel",
        emoji=theme.backIcon,
        style=discord.ButtonStyle.secondary,
        custom_id="cancel_clean_cogs"
    )
    async def cancel_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        # Return to health dashboard
        await interaction.response.defer()

        wos_api = await self.cog.check_wos_api_status()
        gift_api = await self.cog.check_gift_distribution_api()
        db_health = self.cog.get_database_health()
        log_health = self.cog.get_log_health()
        system_health = self.cog.get_system_health()

        overall = self.cog.get_overall_status(db_health, log_health, system_health, wos_api, gift_api)
        embed = await self.cog._build_health_embed(overall, wos_api, gift_api, db_health, log_health, system_health)

        await interaction.followup.edit_message(message_id=interaction.message.id, embed=embed, view=self.parent_view)


class ReloadCogsView(discord.ui.View):
    """Paginated cog selector: selections persist across pages."""

    PAGE_SIZE = 25

    def __init__(self, cog: BotHealth, loaded_cogs: list, parent_view: HealthMenuView):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.loaded_cogs = loaded_cogs
        self.parent_view = parent_view
        self.selected_cogs: set[str] = set()
        self.page = 0
        self.max_page = max(0, (len(loaded_cogs) - 1) // self.PAGE_SIZE)
        self._build_components()

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if not (is_admin and is_global):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only global admins can reload cogs.",
                ephemeral=True,
            )
            return False
        return True

    def _page_slice(self) -> list:
        start = self.page * self.PAGE_SIZE
        return self.loaded_cogs[start:start + self.PAGE_SIZE]

    def _build_components(self):
        self.clear_items()
        page_cogs = self._page_slice()

        options = []
        for cog_name in page_cogs:
            is_selected = cog_name in self.selected_cogs
            if cog_name in ("bot_health", "onnx_lifecycle"):
                options.append(discord.SelectOption(
                    label=cog_name, value=cog_name,
                    description="Cannot reload (in use)",
                    emoji=theme.deniedIcon, default=is_selected,
                ))
            else:
                options.append(discord.SelectOption(
                    label=cog_name, value=cog_name,
                    emoji=theme.settingsIcon, default=is_selected,
                ))

        if options:
            placeholder = (
                f"Select cogs (page {self.page + 1}/{self.max_page + 1})…"
                if self.max_page > 0 else "Select cogs to reload…"
            )
            if self.selected_cogs:
                placeholder = f"{len(self.selected_cogs)} selected · {placeholder}"
            select = discord.ui.Select(
                placeholder=placeholder,
                min_values=0,
                max_values=len(options),
                options=options,
                row=0,
            )
            select.callback = self.on_cog_select
            self.add_item(select)

        if self.max_page > 0:
            prev_btn = discord.ui.Button(
                label="", emoji=theme.prevIcon,
                style=discord.ButtonStyle.secondary, row=1,
                disabled=self.page == 0,
            )
            prev_btn.callback = self._prev_page
            self.add_item(prev_btn)

            next_btn = discord.ui.Button(
                label="", emoji=theme.nextIcon,
                style=discord.ButtonStyle.secondary, row=1,
                disabled=self.page >= self.max_page,
            )
            next_btn.callback = self._next_page
            self.add_item(next_btn)

        reload_selected = discord.ui.Button(
            label="Reload Selected", emoji=theme.refreshIcon,
            style=discord.ButtonStyle.primary, row=2,
        )
        reload_selected.callback = self._on_reload_selected
        self.add_item(reload_selected)

        reload_all = discord.ui.Button(
            label="Reload All", emoji=theme.refreshIcon,
            style=discord.ButtonStyle.danger, row=2,
        )
        reload_all.callback = self._on_reload_all
        self.add_item(reload_all)

        cancel = discord.ui.Button(
            label="Cancel", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        cancel.callback = self._on_cancel
        self.add_item(cancel)

    async def on_cog_select(self, interaction: discord.Interaction):
        page_set = set(self._page_slice())
        chosen = set(interaction.data.get('values', []))
        self.selected_cogs = (self.selected_cogs - page_set) | chosen
        self._build_components()
        await interaction.response.edit_message(view=self)

    async def _prev_page(self, interaction: discord.Interaction):
        self.page = max(0, self.page - 1)
        self._build_components()
        await interaction.response.edit_message(view=self)

    async def _next_page(self, interaction: discord.Interaction):
        self.page = min(self.max_page, self.page + 1)
        self._build_components()
        await interaction.response.edit_message(view=self)

    async def _on_reload_selected(self, interaction: discord.Interaction):
        if not self.selected_cogs:
            await interaction.response.send_message(
                f"{theme.warnIcon} Please select at least one cog to reload.",
                ephemeral=True,
            )
            return
        await self._perform_reload(interaction, sorted(self.selected_cogs))

    async def _on_reload_all(self, interaction: discord.Interaction):
        await self._perform_reload(interaction, self.loaded_cogs)

    async def _on_cancel(self, interaction: discord.Interaction):
        await interaction.response.defer()

        wos_api = await self.cog.check_wos_api_status()
        gift_api = await self.cog.check_gift_distribution_api()
        db_health = self.cog.get_database_health()
        log_health = self.cog.get_log_health()
        system_health = self.cog.get_system_health()

        overall = self.cog.get_overall_status(db_health, log_health, system_health, wos_api, gift_api)
        embed = await self.cog._build_health_embed(overall, wos_api, gift_api, db_health, log_health, system_health)

        await interaction.followup.edit_message(
            message_id=interaction.message.id,
            embed=embed, view=self.parent_view,
        )

    async def _perform_reload(self, interaction: discord.Interaction, cogs_to_reload: list):
        """Perform the actual reload operation"""
        busy = _active_work_summary(self.cog.bot)
        if busy:
            await interaction.response.send_message(
                f"{theme.warnIcon} Reload blocked: {busy}. Wait for it to finish, then try again.",
                ephemeral=True,
            )
            return
        await interaction.response.defer()

        # Show progress
        progress_embed = discord.Embed(
            title=f"{theme.refreshIcon} Reloading Cogs...",
            description=f"Reloading {len(cogs_to_reload)} cog(s)...",
            color=theme.emColor1
        )
        await interaction.followup.edit_message(
            message_id=interaction.message.id,
            embed=progress_embed,
            view=None
        )

        # Perform reload
        results = await self.cog.reload_cogs(cogs_to_reload)

        # Build results embed
        if results['success'] and not results['failed']:
            embed = discord.Embed(
                title=f"{theme.verifiedIcon} Reload Complete",
                description=f"Successfully reloaded **{len(results['success'])}** cog(s).",
                color=theme.emColor3
            )
            if len(results['success']) <= 10:
                embed.add_field(
                    name="Reloaded",
                    value="\n".join([f"• {c}" for c in results['success']]),
                    inline=False
                )
        elif results['failed'] and not results['success']:
            embed = discord.Embed(
                title=f"{theme.deniedIcon} Reload Failed",
                description=f"Failed to reload **{len(results['failed'])}** cog(s).",
                color=0xFF0000
            )
            error_text = "\n".join([f"• **{c}**: {results['errors'].get(c, 'Unknown error')}" for c in results['failed'][:5]])
            embed.add_field(name="Errors", value=error_text, inline=False)
        else:
            embed = discord.Embed(
                title=f"{theme.warnIcon} Partial Reload",
                description=f"Reloaded **{len(results['success'])}** cog(s), **{len(results['failed'])}** failed.",
                color=theme.emColor2
            )
            if results['success']:
                embed.add_field(
                    name="Succeeded",
                    value="\n".join([f"• {c}" for c in results['success'][:5]]),
                    inline=True
                )
            if results['failed']:
                error_text = "\n".join([f"• **{c}**: {results['errors'].get(c, '?')[:30]}" for c in results['failed'][:5]])
                embed.add_field(name="Failed", value=error_text, inline=True)

        await interaction.followup.edit_message(
            message_id=interaction.message.id,
            embed=embed,
            view=self.parent_view
        )



class CustomHelperFilesModal(discord.ui.Modal, title="Manage Exceptions"):
    """Modal for managing custom helper files that should be excluded from cleanup"""
    def __init__(self, cog: BotHealth, current_files: list, unused_files: list, parent_view: HealthMenuView):
        super().__init__()
        self.cog = cog
        self.unused_files = unused_files
        self.parent_view = parent_view

        # Show current custom files
        current_value = '\n'.join(current_files) if current_files else ''

        self.helper_files = discord.ui.TextInput(
            label="Custom Exception Files (one per line)",
            style=discord.TextStyle.paragraph,
            placeholder="my_custom_helper\nmy_other_cog\n(without .py extension)",
            default=current_value,
            max_length=1000,
            required=False
        )
        self.add_item(self.helper_files)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            # Parse the input - split by newlines, clean up
            raw_input = self.helper_files.value.strip()
            if raw_input:
                files = [f.strip() for f in raw_input.split('\n') if f.strip()]
            else:
                files = []

            # Save to database
            self.cog.set_custom_helper_files(files)

            # Show confirmation and refresh the unused files list
            unused_cogs = self.cog.get_unused_cog_files()

            if not unused_cogs:
                embed = discord.Embed(
                    title=f"{theme.verifiedIcon} Exceptions Updated",
                    description=(
                        f"Saved **{len(files)}** custom exception(s).\n\n"
                        f"No unused files remain after applying exceptions."
                    ),
                    color=theme.emColor3
                )
                await interaction.response.edit_message(embed=embed, view=self.parent_view)
            else:
                embed = discord.Embed(
                    title=f"{theme.trashIcon} Exceptions Updated",
                    description=(
                        f"Saved **{len(files)}** custom exception(s).\n\n"
                        f"**{len(unused_cogs)}** file(s) still flagged as unused:\n"
                        + "\n".join([f"• `{f}`" for f in unused_cogs[:15]])
                        + (f"\n*...and {len(unused_cogs) - 15} more*" if len(unused_cogs) > 15 else "")
                    ),
                    color=theme.emColor2
                )
                embed.set_footer(text="Files will be moved to cogs/old_cogs_archive/ (not deleted)")

                view = CleanCogsConfirmView(self.cog, unused_cogs, self.parent_view)
                await interaction.response.edit_message(embed=embed, view=view)

        except Exception as e:
            embed = discord.Embed(
                title=f"{theme.deniedIcon} Error",
                description=f"Failed to update exceptions: {e}",
                color=theme.emColor2
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)


class HealthSettingsModal(discord.ui.Modal, title="Health Settings"):
    """Simplified settings modal"""
    def __init__(self, cog: BotHealth, config: dict):
        super().__init__()
        self.cog = cog

        self.cleanup_time = discord.ui.TextInput(
            label="Daily Cleanup Time (HH:MM UTC)",
            placeholder="03:00",
            default=f"{config['cleanup_hour']:02d}:{config['cleanup_minute']:02d}",
            max_length=5,
            required=True
        )
        self.add_item(self.cleanup_time)

        self.monthly_day = discord.ui.TextInput(
            label="Monthly Deep Cleanup Day (1-28, 0=off)",
            placeholder="0",
            default=str(config.get('monthly_optimization_day', 0)),
            max_length=2,
            required=True
        )
        self.add_item(self.monthly_day)

        self.notify_id = discord.ui.TextInput(
            label="Notify User ID (for issue alerts)",
            placeholder="Leave empty to disable notifications",
            default=str(config['notify_user_id']) if config.get('notify_user_id') else "",
            max_length=20,
            required=False
        )
        self.add_item(self.notify_id)

        self.menu_timeout = discord.ui.TextInput(
            label="Menu timeout (minutes, 0 = never)",
            placeholder="120",
            default=str(get_menu_timeout_minutes()),
            max_length=4,
            required=True
        )
        self.add_item(self.menu_timeout)

        self.confirm_timeout = discord.ui.TextInput(
            label="Confirm dialog timeout (seconds, 0 = never)",
            placeholder="60",
            default=str(get_confirm_timeout_seconds()),
            max_length=4,
            required=True
        )
        self.add_item(self.confirm_timeout)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            # Parse cleanup time
            time_parts = self.cleanup_time.value.strip().split(':')
            if len(time_parts) != 2:
                raise ValueError("Invalid time format. Use HH:MM")
            hour = int(time_parts[0])
            minute = int(time_parts[1])
            if not (0 <= hour <= 23 and 0 <= minute <= 59):
                raise ValueError("Invalid time. Hour must be 0-23, minute 0-59")

            # Parse monthly day
            monthly_day = int(self.monthly_day.value.strip())
            if not (0 <= monthly_day <= 28):
                raise ValueError("Monthly day must be 0-28 (0 to disable)")

            # Parse notify ID
            notify_id = None
            if self.notify_id.value.strip():
                notify_id = int(self.notify_id.value.strip())

            try:
                menu_minutes = int(self.menu_timeout.value.strip())
            except ValueError:
                menu_minutes = -1
            if not 0 <= menu_minutes <= MENU_TIMEOUT_MAX_MINUTES:
                raise ValueError(f"Menu timeout must be 0-{MENU_TIMEOUT_MAX_MINUTES} minutes (0 = never)")
            try:
                confirm_seconds = int(self.confirm_timeout.value.strip())
            except ValueError:
                confirm_seconds = -1
            if not 0 <= confirm_seconds <= CONFIRM_TIMEOUT_MAX_SECONDS:
                raise ValueError(f"Confirm dialog timeout must be 0-{CONFIRM_TIMEOUT_MAX_SECONDS} "
                                 f"seconds (0 = never)")

            # Update config
            self.cog.update_config(
                cleanup_hour=hour,
                cleanup_minute=minute,
                monthly_optimization_day=monthly_day,
                notify_user_id=notify_id
            )

            set_menu_timeout_minutes(menu_minutes)
            set_confirm_timeout_seconds(confirm_seconds)
            menu_text = (f"{menu_minutes} {'minute' if menu_minutes == 1 else 'minutes'}" if menu_minutes
                         else "Never (menus stay usable until the bot restarts)")
            confirm_text = (f"{confirm_seconds} {'second' if confirm_seconds == 1 else 'seconds'}"
                            if confirm_seconds else "Never")

            embed = discord.Embed(
                title=f"{theme.verifiedIcon} Settings Updated",
                description=(
                    f"**Daily Cleanup:** {hour:02d}:{minute:02d} UTC\n"
                    f"**Monthly Deep Cleanup:** {'Day ' + str(monthly_day) if monthly_day else 'Disabled'}\n"
                    f"**Notifications:** {f'<@{notify_id}>' if notify_id else 'Disabled'}\n"
                    f"**Menu Timeout:** {menu_text}. Menus you open from now on use this.\n"
                    f"**Confirm Dialog Timeout:** {confirm_text}"
                ),
                color=theme.emColor3
            )

            view = HealthMenuView(self.cog)
            await interaction.response.edit_message(embed=embed, view=view)

        except ValueError as e:
            embed = discord.Embed(
                title=f"{theme.deniedIcon} Invalid Input",
                description=str(e),
                color=theme.emColor2
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)
        except Exception as e:
            embed = discord.Embed(
                title=f"{theme.deniedIcon} Error",
                description=f"Failed to update settings: {e}",
                color=theme.emColor2
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)


async def setup(bot):
    await bot.add_cog(BotHealth(bot))