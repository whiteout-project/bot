"""
Bot health dashboard. Shows API status, database health, system info, and cleanup tools.
"""
import discord
from discord.ext import commands, tasks
import sqlite3
import operator
import os
import stat
import sys
import platform
import asyncio
import contextlib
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
from . import ui_v2
from .pimp_my_bot import (theme, menu_timeout, plural, count_text, report_failed_click,
                          get_menu_timeout_minutes, set_menu_timeout_minutes,
                          MENU_TIMEOUT_MAX_MINUTES, get_confirm_timeout_seconds,
                          set_confirm_timeout_seconds, CONFIRM_TIMEOUT_MAX_SECONDS)
from .bot_restart import is_container, restart_process
from .browser_headers import get_headers
from .db_helpers import add_missing_columns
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
    'ui_v2',                   # Building blocks of every menu
    'alliance_menu',           # Alliances menu
    'alliance_members',        # Member list, transfers, exports and rankings
    'permissions_menu',        # Permissions menu
    'maintenance_menu',        # Maintenance menu
    'pimp_my_bot_menu',        # Themes menu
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


CANT_RELOAD = {
    "bot_health": "Cannot reload bot_health while in use",
    # Importers keep the old module, so a reload would split the OCR model registry in two.
    "onnx_lifecycle": "Restart the bot to apply onnx_lifecycle changes",
}

MB = 1024 * 1024
RATE_LIMITED_STATUSES = (429, 1015, 502, 503, 504)  # reachable but throttled, not a hard error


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
    from cogs import onnx_lifecycle
    ocr_active = onnx_lifecycle.models_in_use()
    if ocr_active:
        parts.append(f"{ocr_active} OCR session(s) in flight")
    return " and ".join(parts) or None


def _module_names(names: list[str]) -> list[str]:
    """File names typed by a person, without spaces, .py and empty ones."""
    stripped = (name.strip() for name in names)
    return [name.removesuffix('.py') for name in stripped if name]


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
        # Cached API status, {"wos": ..., "gift": ...}. Refreshed hourly by
        # api_status_loop and lazily in the background when the dashboard is
        # opened. Renders always serve the cache, so they never wait on a live
        # HTTP call (Discord's 3 s limit).
        self._api_cache: dict[str, dict] = {}
        self._api_cache_at: datetime | None = None
        self._api_refresh_task: asyncio.Task | None = None

        self._setup_database()
        self.maintenance_loop.start()
        self.update_bot_footprint_loop.start()
        self.api_status_loop.start()
        self.logger.info("[HEALTH] Bot Health cog initialized")

    def _db(self, path: str) -> sqlite3.Connection:
        """Open a sqlite connection with project-standard pragmas (WAL + thread-safe)."""
        conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _setup_database(self):
        """Create/update health_config and restart_marker tables."""
        os.makedirs('db', exist_ok=True)
        os.makedirs(self.archive_path, exist_ok=True)

        with closing(self._db(self.settings_db_path)) as conn, conn:
            conn.execute("""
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

            conn.execute("""
                CREATE TABLE IF NOT EXISTS restart_marker (
                    id INTEGER PRIMARY KEY,
                    channel_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    initiated_at REAL NOT NULL
                )
            """)

            # Add custom_helper_files column if it doesn't exist (migration)
            add_missing_columns(conn, "health_config", {"custom_helper_files": "TEXT DEFAULT ''"})

            # The first start takes over the settings of the older maintenance_config table
            is_empty = conn.execute("SELECT COUNT(*) FROM health_config").fetchone()[0] == 0
            old_table_exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='maintenance_config'").fetchone()
            if is_empty and old_table_exists:
                conn.execute("""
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
            conn.execute("INSERT OR IGNORE INTO health_config (id) VALUES (1)")

    def get_config(self) -> dict:
        """Retrieve current health configuration"""
        with closing(self._db(self.settings_db_path)) as conn:
            conn.row_factory = sqlite3.Row
            return dict(conn.execute("SELECT * FROM health_config WHERE id = 1").fetchone())

    def get_custom_helper_files(self) -> list:
        """Get list of custom helper files that should be excluded from cleanup"""
        return _module_names((self.get_config()['custom_helper_files'] or '').replace('\n', ',').split(','))

    def set_custom_helper_files(self, files: list):
        """Set list of custom helper files"""
        self.update_config(custom_helper_files=','.join(_module_names(files)))

    def update_config(self, **kwargs):
        """Update configuration values"""
        set_clauses = ", ".join(f"{k} = ?" for k in kwargs)
        with closing(self._db(self.settings_db_path)) as conn, conn:
            conn.execute(f"UPDATE health_config SET {set_clauses} WHERE id = 1", list(kwargs.values()))

    API_CACHE_STALE_SECONDS = 300  # opening the dashboard kicks a background refresh once the cache is older than this

    async def _cached_api_status(self, name: str, probe) -> dict:
        """Serves the cache and never blocks a render on live HTTP; a stale
        cache triggers a background refresh instead. Only the very first call
        (before the hourly loop has populated the cache) probes inline."""
        self._maybe_lazy_refresh()
        if name not in self._api_cache:
            self._api_cache[name] = await probe()
            self._api_cache_at = datetime.now(timezone.utc)
        return self._api_cache[name]

    async def check_wos_api_status(self) -> dict:
        """Cached Gift Redemption API status."""
        return await self._cached_api_status("wos", self._probe_wos_api)

    async def check_gift_distribution_api(self) -> dict:
        """Cached Gift Distribution API status."""
        return await self._cached_api_status("gift", self._probe_gift_distribution_api)

    async def _probe(self, method: str, url: str, **request) -> dict:
        """Live request to one API, as its status and a message."""
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session, \
                    session.request(method, url, **request) as response:
                if response.status == 200:
                    return {'status': STATUS_HEALTHY, 'message': 'Online'}
                if response.status in RATE_LIMITED_STATUSES:
                    return {'status': STATUS_WARNING, 'message': f'Reachable, rate-limited (HTTP {response.status})'}
                return {'status': STATUS_ERROR, 'message': f'Error (HTTP {response.status})'}
        except asyncio.TimeoutError:
            return {'status': STATUS_ERROR, 'message': 'Timeout (>5s)'}
        except aiohttp.ClientError:
            return {'status': STATUS_ERROR, 'message': 'Connection failed'}

    async def _probe_wos_api(self) -> dict:
        """Live probe of the Gift Redemption API via a signed gift_code_config call."""
        try:
            gift = self.bot.get_cog("GiftOperations")
            if gift is None:
                return {'status': STATUS_WARNING, 'message': 'Gift Code cog not loaded'}

            url = gift.wos_giftcode_url.rsplit("/", 1)[0] + "/gift_code_config"
            t = str(int(datetime.now(timezone.utc).timestamp()))
            sign = hashlib.md5(f"time={t}{gift.wos_encrypt_key}".encode()).hexdigest()
            return await self._probe("POST", url, data={"sign": sign, "time": t}, headers=get_headers())
        except Exception as e:
            self.logger.error(f"Error checking Redemption API status: {e}")
            return {'status': STATUS_ERROR, 'message': f'Check failed: {str(e)[:30]}'}

    async def _probe_gift_distribution_api(self) -> dict:
        """Live probe of the Gift Distribution API."""
        try:
            start = datetime.now()
            result = await self._probe("GET", self.gift_api_url,
                                       headers={**get_headers(), 'X-API-Key': self.gift_api_key})
            elapsed = (datetime.now() - start).total_seconds()
            if result['status'] == STATUS_HEALTHY and elapsed > 3:
                return {'status': STATUS_WARNING, 'message': f'Online (slow: {elapsed:.1f}s)'}
            return result
        except Exception as e:
            self.logger.error(f"Error checking Gift API status: {e}")
            return {'status': STATUS_ERROR, 'message': 'Check failed'}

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
        wos, gift = await asyncio.gather(self._probe_wos_api(), self._probe_gift_distribution_api())
        self._api_cache = {"wos": wos, "gift": gift}
        self._api_cache_at = datetime.now(timezone.utc)

    def get_database_health(self) -> dict:
        """Get database health status"""
        if not os.path.exists(self.db_path):
            return {'status': STATUS_ERROR, 'total_mb': 0, 'message': 'DB folder missing'}

        sizes = {f.name: os.path.getsize(f) for f in os.scandir(self.db_path) if f.is_file()}
        total_mb = sum(sizes.values()) / MB
        wal_mb = sum(size for name, size in sizes.items() if name.endswith('-wal')) / MB

        if total_mb > DB_SIZE_ERROR_MB or wal_mb > WAL_SIZE_ERROR_MB:
            status = STATUS_ERROR
        elif total_mb > DB_SIZE_WARNING_MB or wal_mb > WAL_SIZE_WARNING_MB:
            status = STATUS_WARNING
        else:
            status = STATUS_HEALTHY

        return {
            'status': status,
            'total_mb': total_mb,
            'message': f'{total_mb:.1f} MB' + ('' if status == STATUS_HEALTHY else '. Run Cleanup can shrink them')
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
                return {'status': STATUS_HEALTHY, 'message': 'Calculating...'}
            quota_mb = self._server_disk_quota_mb()
            if not quota_mb:
                return {'status': STATUS_HEALTHY, 'message': f"{self._fmt_storage(used_mb)} used"}
            free_mb = max(0, quota_mb - used_mb)
            used_pct = (used_mb / quota_mb) * 100
        else:
            try:
                total, used, free = shutil.disk_usage(".")
            except Exception:
                return {'status': STATUS_WARNING, 'message': 'Disk usage unavailable'}
            quota_mb = total / MB
            free_mb = free / MB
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
            'message': f"{self._fmt_storage(quota_mb - free_mb)} / {self._fmt_storage(quota_mb)} · {used_pct:.0f}% used",
        }

    def get_log_health(self) -> dict:
        """Get log folder health status"""
        if not os.path.exists(self.log_path):
            return {'status': STATUS_HEALTHY, 'total_mb': 0, 'orphaned_count': 0, 'message': 'No logs'}

        files = [f for f in os.scandir(self.log_path) if f.is_file()]
        total_mb = sum(map(os.path.getsize, files)) / MB
        orphaned_count = sum(self._is_orphaned_log(f.name) for f in files)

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
            'message': f'{total_mb:.1f} MB' + (f' ({orphaned_count} old files)' if orphaned_count else '')
        }

    def _is_orphaned_log(self, filename: str) -> bool:
        """Check if a file in the log folder is orphaned (rotated or old)"""
        # Rotation patterns: .1, .2, -HOSTNAME.1, etc.
        if re.search(r'\.[1-9]$', filename) or ('-' in filename and re.search(r'\.[1-9]', filename)):
            return True
        if filename in ACTIVE_LOG_NAMES:
            return False
        try:
            modified = datetime.fromtimestamp(os.path.getmtime(os.path.join(self.log_path, filename)), timezone.utc)
        except OSError:
            return False
        return datetime.now(timezone.utc) - modified > timedelta(days=7)

    def _scan_imported_module_names(self) -> set:
        """Scan main.py and every cog file for sibling imports, return the set
        of cogs/ module names referenced anywhere in the project. Catches
        helpers that aren't registered as extensions but are still in use."""
        single_patterns = (
            re.compile(r'^\s*from\s+\.(\w+)\s+import', re.MULTILINE),
            re.compile(r'^\s*from\s+cogs\.(\w+)\s+import', re.MULTILINE),
            re.compile(r'^\s*import\s+cogs\.(\w+)', re.MULTILINE),
        )
        list_patterns = (
            re.compile(r'^\s*from\s+cogs\s+import\s+(.+)$', re.MULTILINE),
            re.compile(r'^\s*from\s+\.\s+import\s+(.+)$', re.MULTILINE),
        )

        files_to_scan = ['main.py', *(os.path.join('cogs', fn) for fn in os.listdir('cogs') if fn.endswith('.py'))]
        imported = set()
        for filepath in files_to_scan:
            try:
                with open(filepath, 'r', encoding='utf-8') as f:
                    content = f.read()
            except Exception:
                continue
            for pat in single_patterns:
                imported.update(pat.findall(content))
            for pat in list_patterns:
                for payload in pat.findall(content):
                    for piece in payload.split('#', 1)[0].split(','):
                        tokens = piece.split()
                        if tokens and tokens[0].replace('_', '').isalnum():
                            imported.add(tokens[0])
        return imported

    def get_unused_cog_files(self) -> list:
        """Detect cog files that are neither loaded as extensions nor imported
        by any other module in the project. Custom-helper exceptions still
        apply on top of the import scan."""
        if not os.path.isdir("cogs"):  # not started from the bot's folder
            return []
        in_use = {*HELPER_FILES, *self.get_custom_helper_files(), *self.get_loaded_cogs(),
                  *self._scan_imported_module_names()}
        return sorted(filename for filename in os.listdir("cogs")
                      if filename.endswith('.py') and not filename.startswith('__') and filename[:-3] not in in_use)

    async def archive_unused_cogs(self, files_to_archive: list) -> dict:
        """
        Archive unused cog files to cogs/old_cogs_archive.
        Returns how many were archived, and the errors.
        """
        archived, errors = 0, []
        archive_path = os.path.join("cogs", "old_cogs_archive")
        os.makedirs(archive_path, exist_ok=True)

        for filename in files_to_archive:
            src_path = os.path.join("cogs", filename)
            if not os.path.exists(src_path):
                continue

            try:
                dated_name = os.path.join(archive_path, f"{filename[:-3]}_{datetime.now().strftime('%Y%m%d')}")
                dst_path = self._free_path(dated_name, ".py", "_")
                shutil.move(src_path, dst_path)
                archived += 1
                self.logger.info(f"Archived unused cog: {filename} -> {os.path.basename(dst_path)}")

            except Exception as e:
                errors.append(f"{filename}: {e}")
                self.logger.error(f"Failed to archive cog {filename}: {e}")

        return {'archived': archived, 'errors': errors}

    @staticmethod
    def _free_path(base: str, extension: str, counter_mark: str) -> str:
        """base + extension, with a counter in between when that file already exists."""
        path = base + extension
        counter = 1
        while os.path.exists(path):
            path = f"{base}{counter_mark}{counter}{extension}"
            counter += 1
        return path

    @staticmethod
    def _read_container_memory() -> tuple | None:
        """Container RAM (used_mb, limit_mb) from cgroup, or None off-container.
        'Used' is the working set (usage minus inactive file cache) to match what
        Docker/pterodactyl report; limit_mb is None when the cgroup is unlimited."""
        def _read_int(path):
            """None for the cgroup v2 word for unlimited."""
            with open(path) as f:
                raw = f.read().strip()
            return None if raw == 'max' else int(raw)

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
                limit = _read_int('/sys/fs/cgroup/memory.max')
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

        return max(0, usage - inactive) / MB, limit / MB if limit else None

    def get_system_health(self) -> dict:
        """Get system health info"""
        uptime = datetime.now(timezone.utc) - self.start_time
        days = uptime.days
        hours, remainder = divmod(uptime.seconds, 3600)
        minutes = remainder // 60
        uptime_str = f"{days}d {hours}h {minutes}m" if days else f"{hours}h {minutes}m"

        latency_ms = round(self.bot.latency * 1000)
        if latency_ms > LATENCY_ERROR_MS:
            latency_status = STATUS_ERROR
        elif latency_ms > LATENCY_WARNING_MS:
            latency_status = STATUS_WARNING
        else:
            latency_status = STATUS_HEALTHY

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
            'loaded_cogs': len(self.bot.cogs),
            'python_version': f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
            'platform': "Container" if is_container() else platform.system(),
            'memory_msg': memory_msg,
            'memory_status': memory_status,
        }

    def get_requirements_health(self) -> dict:
        """Check installed packages against requirements.txt"""
        missing = []
        outdated = []
        ok_count = 0
        status, error = STATUS_HEALTHY, None

        try:
            with open("requirements.txt", 'r') as f:
                lines = [line.strip() for line in f]

            for line in lines:
                # Parse requirement (e.g., "discord.py>=2.5.2" or "aiohttp>=3.11.18"); comments don't match
                match = re.match(r'^([a-zA-Z0-9_.-]+)\s*([<>=!]+)?\s*([0-9a-zA-Z.*]+)?', line)
                if not match:
                    continue

                package_name, sign, required_version = match.groups()
                try:
                    installed_version = get_package_version(package_name.replace('_', '-').lower())
                except PackageNotFoundError:
                    missing.append(package_name)
                    continue

                compare = next((check for symbol, check in ((">=", operator.ge), ("==", operator.eq), (">", operator.gt))
                                if symbol in (sign or "")), None)
                if (compare and required_version
                        and not compare(parse_version(installed_version), parse_version(required_version))):
                    outdated.append({
                        'package': package_name,
                        'required': f"{sign}{required_version}",
                        'installed': installed_version
                    })
                else:
                    ok_count += 1

            if missing:
                status = STATUS_ERROR
            elif outdated:
                status = STATUS_WARNING

        except FileNotFoundError:
            status, error = STATUS_WARNING, 'requirements.txt not found'
        except Exception as e:
            missing, outdated, ok_count = [], [], 0
            status, error = STATUS_ERROR, str(e)

        return {
            'status': status,
            'missing': missing,
            'outdated': outdated,
            'ok_count': ok_count,
            'total': ok_count + len(missing) + len(outdated),
            'error': error
        }

    def _status_icon(self, status: str) -> str:
        """Get status icon"""
        if status == STATUS_HEALTHY:
            return theme.verifiedIcon
        if status == STATUS_WARNING:
            return theme.warnIcon
        return theme.deniedIcon

    def _status_color(self, status: str) -> int:
        """Get embed color for status"""
        if status == STATUS_HEALTHY:
            return theme.emColor3  # Green
        if status == STATUS_WARNING:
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

        for key, label, step in (
                ('db_cleaned_mb', "DB cleanup", self._checkpoint_all_databases),
                ('logs_archived', "Log archival", self._archive_orphaned_logs),
                ('legacy_artifacts_removed', "Legacy artifacts", self._remove_legacy_artifacts),
                ('legacy_packages_removed', "Legacy packages", self._remove_legacy_packages),
                ('requirements_cleaned', "Requirements cleanup", self._strip_obsolete_requirements)):
            try:
                results[key] = await step()
            except Exception as e:
                results['errors'].append(f"{label}: {e}")
                self.logger.error(f"Cleanup error, {label}: {e}")

        self.update_config(last_cleanup_date=datetime.now(timezone.utc).date().isoformat())
        return results

    async def _remove_legacy_artifacts(self) -> list:
        """Remove leftover directories and files from older bot versions and
        aborted updates. Returns the list of paths that were removed."""
        leftovers = [d for d in LEGACY_DIRS + UPDATE_ARTIFACTS_DIRS if os.path.isdir(d) and not os.path.islink(d)]
        leftovers += [f for f in LEGACY_FILES + UPDATE_ARTIFACTS_FILES if os.path.isfile(f)]

        # Stale db.bak / db.bak_<timestamp> created by the update flow.
        # Only remove if older than 7 days so a recent backup is still recoverable.
        # Skip symlinks — `db.bak → ../something_important` would otherwise be followed.
        cutoff = datetime.now(timezone.utc).timestamp() - 7 * 86400
        leftovers += [entry for entry in os.listdir('.')
                      if (entry == 'db.bak' or entry.startswith('db.bak_'))
                      and os.path.isdir(entry) and not os.path.islink(entry) and os.path.getmtime(entry) < cutoff]

        # Developer-only `tests/` dir: export-ignored from releases, so it should
        # never be in a production install. Remove it there, but leave it alone
        # in a git checkout (presence of `.git`) so developers keep their tests.
        if os.path.isdir("tests") and not os.path.exists(".git"):  # a file in a git worktree
            leftovers.append("tests")

        removed = []
        for path in leftovers:
            try:
                if os.path.isdir(path):
                    shutil.rmtree(path, onerror=self._on_rmtree_error)
                else:
                    os.remove(path)
                removed.append(path)
            except Exception as e:
                self.logger.warning(f"Could not remove {path}: {e}")
        return removed

    @staticmethod
    def _on_rmtree_error(func, path, _):
        """rmtree onerror hook: clear read-only bit (Windows) and retry."""
        try:
            os.chmod(path, stat.S_IWRITE)
            func(path)
        except Exception:
            pass

    async def _remove_legacy_packages(self) -> list:
        """Pip-uninstall legacy packages from old bot versions if installed.
        Runs pip in a thread so the event loop isn't blocked."""
        removed = []
        for pkg in LEGACY_PACKAGES_TO_REMOVE:
            try:
                get_package_version(pkg)
            except Exception:
                continue  # not installed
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

    async def _strip_obsolete_requirements(self) -> list:
        """Remove any LEGACY_PACKAGES_TO_REMOVE entries from requirements.txt so
        a later reinstall won't pull them back. Rewrites the file only when it
        actually changes. Returns the package names that were stripped."""
        path = "requirements.txt"
        if not os.path.isfile(path):
            return []

        with open(path, "r", encoding="utf-8") as f:
            lines = f.readlines()

        kept, stripped = [], []
        for line in lines:
            name = re.split("==|>=|<=|~=|!=", line)[0].strip().lower()
            if name in LEGACY_PACKAGES_TO_REMOVE:
                stripped.append(name)
            else:
                kept.append(line)

        if stripped:
            with open(path, "w", encoding="utf-8") as f:
                f.writelines(kept)

        return stripped

    def _database_files(self) -> list[str]:
        return [os.path.join(self.db_path, f) for f in os.listdir(self.db_path) if f.endswith('.sqlite')]

    @staticmethod
    def _execute(db_path: str, sql: str, timeout: float):
        with closing(sqlite3.connect(db_path, timeout=timeout)) as conn:
            conn.execute(sql)

    async def _checkpoint_all_databases(self) -> float:
        """Write the WAL file of every database back into it. Returns the MB that freed."""
        freed = 0
        for db_path in self._database_files():
            wal_path = f"{db_path}-wal"
            try:
                size_before = os.path.getsize(wal_path) if os.path.exists(wal_path) else 0
                if size_before < 1024:
                    continue
                await asyncio.to_thread(self._execute, db_path, "PRAGMA wal_checkpoint(TRUNCATE)", 30.0)
                size_after = os.path.getsize(wal_path) if os.path.exists(wal_path) else 0
                freed += (size_before - size_after) / MB
            except Exception as e:
                self.logger.error(f"Checkpoint failed for {db_path}: {e}")
        return freed

    async def _archive_orphaned_logs(self) -> int:
        """Archive orphaned log files and return count"""
        orphaned = [f.path for f in os.scandir(self.log_path) if f.is_file() and self._is_orphaned_log(f.name)]
        if not orphaned:
            return 0

        os.makedirs(self.archive_path, exist_ok=True)
        archive_path = self._free_path(
            os.path.join(self.archive_path, f"{datetime.now().strftime('%Y-%m-%d')}-cleanup"), ".zip", "-")
        with zipfile.ZipFile(archive_path, 'w', zipfile.ZIP_DEFLATED) as zf:
            for filepath in orphaned:
                zf.write(filepath, os.path.basename(filepath))

        # Delete originals after successful archive
        for filepath in orphaned:
            os.remove(filepath)

        self.logger.info(f"Archived {len(orphaned)} log files to {os.path.basename(archive_path)}")
        return len(orphaned)

    async def run_optimization(self) -> dict:
        """Run deep optimization (VACUUM) on all databases"""
        results = {
            'space_recovered_mb': 0,
            'databases_optimized': 0,
        }

        for db_path in self._database_files():
            try:
                size_before = os.path.getsize(db_path)
                await asyncio.to_thread(self._execute, db_path, "VACUUM", 60.0)
                results['space_recovered_mb'] += (size_before - os.path.getsize(db_path)) / MB
                results['databases_optimized'] += 1
            except Exception as e:
                self.logger.error(f"VACUUM failed for {db_path}: {e}")

        self.update_config(last_optimization_date=datetime.now(timezone.utc).date().isoformat())
        return results

    async def cleanup_old_archives(self, days: int):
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
            today = now.date().isoformat()

            # Fire at/after the scheduled time (not an exact-minute match) so a
            # missed tick still runs later the same day.
            if (now.hour, now.minute) < (config['cleanup_hour'], config['cleanup_minute']):
                return
            if config['last_cleanup_date'] != today:
                self.logger.info("Starting scheduled cleanup")
                await self.run_cleanup()
                await self.cleanup_old_archives(30)

            if now.day == config['monthly_optimization_day'] and config['last_optimization_date'] != today:
                self.logger.info("Starting monthly optimization")
                opt_results = await self.run_optimization()

                if config['notify_user_id']:
                    await self._notify_user(
                        config['notify_user_id'],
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
            self._bot_footprint_mb = await asyncio.to_thread(self._compute_bot_footprint_mb)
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
        for root, _, files in os.walk(bot_dir):
            for f in files:
                with contextlib.suppress(OSError):
                    total += os.path.getsize(os.path.join(root, f))
        return total / MB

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
        for loop in (self.maintenance_loop, self.update_bot_footprint_loop, self.api_status_loop):
            loop.cancel()
        if self._api_refresh_task and not self._api_refresh_task.done():
            self._api_refresh_task.cancel()
        self.logger.info("[HEALTH] Bot Health cog unloaded")

    def get_loaded_cogs(self) -> list:
        """Get list of loaded cog module names (without 'cogs.' prefix)"""
        return sorted(ext.removeprefix("cogs.") for ext in self.bot.extensions if ext.startswith("cogs."))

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

            if cog_name in CANT_RELOAD:
                results['failed'].append(cog_name)
                results['errors'][cog_name] = CANT_RELOAD[cog_name]
                continue

            try:
                if ext_name in self.bot.extensions:
                    await self.bot.reload_extension(ext_name)
                    self.logger.info(f"Reloaded cog: {cog_name}")
                else:
                    await self.bot.load_extension(ext_name)
                    self.logger.info(f"Loaded cog: {cog_name}")
                results['success'].append(cog_name)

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
        if sys.platform == 'win32' and not is_container():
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
        self.logger.info(title)
        with contextlib.suppress(discord.HTTPException):
            await ui_v2.notice(description, title=title, color=theme.emColor1).display(interaction)

        # Persist where to update the message once the new bot is ready
        try:
            with closing(self._db(self.settings_db_path)) as conn, conn:
                conn.execute(
                    "REPLACE INTO restart_marker (id, channel_id, message_id, initiated_at) "
                    "VALUES (1, ?, ?, ?)",
                    (interaction.channel_id, interaction.message.id,
                     datetime.now(timezone.utc).timestamp()),
                )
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
            with closing(self._db(self.settings_db_path)) as conn, conn:
                row = conn.execute(
                    "SELECT channel_id, message_id, initiated_at FROM restart_marker WHERE id = 1"
                ).fetchone()
                if not row:
                    return
                conn.execute("DELETE FROM restart_marker WHERE id = 1")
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

        done = ui_v2.notice(f"The bot is back online. It took **{int(elapsed)}s**. Run `/settings` to continue.",
                            title=f"{theme.verifiedIcon} Restart Complete", color=theme.emColor3)
        try:
            await ui_v2.change(message, done)
        except Exception as e:
            self.logger.error(f"Failed to update restart message: {e}")

    async def show_health_menu(self, interaction: discord.Interaction, notice: str = ""):
        """Show the main health dashboard"""
        try:
            if not await _global_admin_only(interaction):
                return
            if not interaction.response.is_done():
                await interaction.response.defer()  # the API checks can take a while
            await HealthMenuView(self, *await self._health_report(), notice).display(interaction)
        except Exception as e:
            await report_failed_click(interaction, "show_health_menu", e, "Bot Health couldn't be loaded. The error was "
                                                                          "written to the bot log.")

    async def show_servers(self, interaction: discord.Interaction):
        if await _bot_owner_only(interaction):
            await ServersView(self, interaction.guild_id).refresh(interaction)

    async def _health_report(self) -> tuple[str, list[tuple[str, list[str]]]]:
        """The overall status, and the facts of the dashboard as (section, lines)."""
        from . import onnx_lifecycle

        wos_api = await self.check_wos_api_status()
        gift_api = await self.check_gift_distribution_api()
        db_health = self.get_database_health()
        log_health = self.get_log_health()
        system = self.get_system_health()
        requirements = self.get_requirements_health()
        disk = self.get_disk_health()
        errors, errors_by_file = await asyncio.to_thread(count_recent_errors, self.log_path)
        engines = onnx_lifecycle.get_status_lines()
        in_use = sum(engine['refcount'] > 0 for engine in engines)
        ocr_summary = (f"{len(engines)} configured" if engines else "Not configured") + (f" · {in_use} in use" if in_use else "")

        def fact(icon: str, name: str, value, status: str = STATUS_HEALTHY) -> str:
            alarm = "" if status == STATUS_HEALTHY else f"{self._status_icon(status)} "
            return f"{icon} {alarm}**{name}:** {value}"

        services = [
            fact(theme.ticketIcon, "Redemption API", wos_api['message'], wos_api['status']),
            fact(theme.giftIcon, "Distribution API", gift_api['message'], gift_api['status']),
            fact(theme.globeIcon, "OCR Engines", ocr_summary),
        ]
        machine = [
            fact(theme.timeIcon, "Uptime", system['uptime'].removeprefix("0h ")),
            fact(theme.boltIcon, "Latency", f"{system['latency_ms']}ms", system['latency_status']),
            fact(theme.infoIcon, "Python", f"{system['python_version']} on {system['platform']}, "
                                           f"{system['loaded_cogs']} cogs"),
        ]
        if system['memory_msg']:
            machine.append(fact(theme.chartIcon, "Memory", system['memory_msg'], system['memory_status']))
        queue = self.bot.get_cog("ProcessQueue")
        if queue is not None:
            counts = queue.queue_counts()
            machine.append(fact(theme.hourglassIcon, "Queue", f"{counts['queued']} queued, {counts['active']} active, "
                                                              f"{counts['failed']} failed"))
        storage = [
            fact(theme.saveIcon, "Disk", disk['message'], disk['status']),
            fact(theme.archiveIcon, "Databases", db_health['message'], db_health['status']),
            fact(theme.documentIcon, "Logs", log_health['message'], log_health['status']),
        ]
        if requirements['error']:
            packages, packages_status = requirements['error'], STATUS_ERROR
        else:
            problems = [f"{len(requirements[kind])} {kind}" for kind in ('missing', 'outdated') if requirements[kind]]
            packages = f"{requirements['ok_count']}/{requirements['total']} OK" + (
                f" ({', '.join(problems)})" if problems else "")
            packages_status = requirements['status']
        checks = [
            fact(theme.documentIcon, "Logged Errors", error_count_message(errors, errors_by_file),
                 error_count_status(errors)),
            fact(theme.packageIcon, "Dependencies", packages, packages_status),
        ]
        statuses = [
            db_health['status'], log_health['status'], system['latency_status'], system['memory_status'],
            disk['status'], wos_api['status'], gift_api['status'], requirements['status'],
        ]
        overall = next((status for status in (STATUS_ERROR, STATUS_WARNING) if status in statuses), STATUS_HEALTHY)
        return overall, [("Services", services), ("System", machine), ("Storage", storage), ("Checks", checks)]


async def _global_admin_only(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_admin(interaction.user.id)[1]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can use the Bot Health menu.")
    return False


async def _bot_owner_only(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_owner(interaction.user.id):
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only the bot owner can manage the servers the bot is in.")
    return False


class HealthScreen(ui_v2.MenuLayout):
    """Every click is checked again, the person may have lost access since the menu was opened."""

    def __init__(self, cog, *, timeout: float | None):
        super().__init__(timeout=timeout)
        self.cog = cog

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_admin_only(interaction)

    async def _to_health(self, interaction: discord.Interaction):
        await self.cog.show_health_menu(interaction)


class HealthMenuView(HealthScreen):
    """Main Bot Health menu: the dashboard and its actions."""

    def __init__(self, cog: BotHealth, overall: str, sections: list, notice: str = ""):
        super().__init__(cog, timeout=menu_timeout())
        verdict = {STATUS_HEALTHY: "Everything works", STATUS_WARNING: "Needs attention"}.get(overall, "Has problems")
        self.show(
            ui_v2.header(theme.heartIcon, "Bot Health"),
            ui_v2.text(f"{notice}\n" * bool(notice) + f"{cog._status_icon(overall)} **{verdict}**"),
            ui_v2.separator(),
            ui_v2.text("\n\n".join("\n".join([f"**{name}**", *lines]) for name, lines in sections)),
            ui_v2.separator(),
            ui_v2.setting_row(theme.cleanIcon, "Run Cleanup", "Shrink databases, archive old logs, remove leftovers",
                              ui_v2.button("Run", self._cleanup, style=discord.ButtonStyle.success)),
            ui_v2.open_row(theme.boltIcon, "Running Now", "Long jobs like redemptions and scans, and stop them",
                           self._running_now),
            ui_v2.open_row(theme.settingsIcon, "Settings", "Cleanup schedule, alerts and menu timeouts",
                           self._settings),
            ui_v2.open_row(theme.refreshIcon, "Reload Cogs", "Load changed code without a restart",
                           self._reload_cogs),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Refresh", self._to_health, emoji=theme.refreshIcon),
                      ui_v2.button("Restart Bot", self._ask_restart, emoji=theme.refreshIcon,
                                   style=discord.ButtonStyle.danger)),
            color=cog._status_color(overall))

    async def _cleanup(self, interaction: discord.Interaction):
        await ui_v2.notice("Shrinking databases, archiving old logs and looking for unused files.",
                           title=f"{theme.cleanIcon} Running Cleanup", color=theme.emColor1).display(interaction)
        results = await self.cog.run_cleanup()
        unused = self.cog.get_unused_cog_files()
        if unused:
            await UnusedFilesView(self.cog, unused, _cleanup_report(results)).display(interaction)
        else:
            await self.cog.show_health_menu(interaction, _cleanup_report(results))

    async def _settings(self, interaction: discord.Interaction):
        await interaction.response.send_modal(HealthSettingsModal(self.cog, self.cog.get_config()))

    async def _reload_cogs(self, interaction: discord.Interaction):
        await ReloadCogsView(self.cog).display(interaction)

    async def _running_now(self, interaction: discord.Interaction):
        await RunningNowView(self.cog).refresh(interaction)

    async def _ask_restart(self, interaction: discord.Interaction):
        busy = _active_work_summary(self.cog.bot)
        lines = ["Open menus stop working and the bot is offline for a moment. All data is saved."]
        if sys.platform == 'win32' and not is_container():
            lines.append(f"{theme.warnIcon} The bot runs on Windows, so it stops here. Someone has to start it again "
                         f"with `python main.py`.")
        if busy:
            lines.append(f"{theme.warnIcon} **{busy}.** A restart interrupts it. Queued work continues after the "
                         f"restart.")
        await HealthConfirmPage("Restart Bot", "\n\n".join(lines), "Restart Anyway" if busy else "Restart",
                                self.cog.perform_restart, self._to_health, icon=theme.refreshIcon).display(interaction)

    async def _back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class HealthConfirmPage(ui_v2.ConfirmPage):
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _global_admin_only(interaction)


def _cleanup_report(results: dict) -> str:
    lines = [f"{theme.verifiedIcon} **Cleanup done**",
             f"Freed {results['db_cleaned_mb']:.1f} MB in the databases" if results['db_cleaned_mb'] > 0
             else "The databases had nothing to free",
             f"Archived {count_text(results['logs_archived'], 'old log file')}" if results['logs_archived'] > 0
             else "No old logs to archive"]
    for key, label in (('legacy_artifacts_removed', "Removed leftovers"),
                       ('legacy_packages_removed', "Uninstalled old packages"),
                       ('requirements_cleaned', "Removed old requirements")):
        if results.get(key):
            lines.append(f"{label}: {', '.join(results[key][:5])}")
    if results['errors']:
        lines.append(f"{theme.warnIcon} Problems: {', '.join(results['errors'][:2])}")
    return "\n".join(lines)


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
        return f"Redeeming {count} missed {plural(count, 'code')} for {who}"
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


class RunningNowView(HealthScreen):
    """Bot Health -> Running Now: long-running work, with Stop and Clear Queue."""

    MAX_LISTED = 10

    def __init__(self, cog):
        super().__init__(cog, timeout=menu_timeout())
        self.last_result = None
        self.jobs = {}
        self.names = {}
        self.page = 0

    def _queue(self):
        return self.cog.bot.get_cog("ProcessQueue")

    async def load(self):
        pq = self._queue()
        self.names = names = await asyncio.to_thread(_alliance_names)
        running = pq.running_info() if pq else None
        queued = pq.queued_processes() if pq else []
        self.jobs = {p['id']: p for p in ([running] if running else []) + queued}

        lines = []
        if running:
            minutes = int((datetime.now() - running['started']).total_seconds() // 60) if running.get('started') else 0
            lines.append(f"{theme.boltIcon} **Running:** {describe_job(running, names)}")
            if running.get('stopping'):
                lines.append("-# Stopping at its next safe point")
            elif running['action'] in process_queue.STOPPABLE_ACTIONS:
                lines.append(f"-# For {minutes} min")
            else:
                lines.append(f"-# For {minutes} min. This one can't be stopped and finishes on its own.")
        else:
            lines.append(f"{theme.boltIcon} **Running:** nothing")
        lines.append(f"{theme.hourglassIcon} **Waiting:** {len(queued) or 'nothing'}")
        lines += [f"-# {describe_job(p, names)}" for p in queued[:self.MAX_LISTED]]
        if len(queued) > self.MAX_LISTED:
            lines.append(f"-# …and {len(queued) - self.MAX_LISTED} more")
        from . import gift_redemption, onnx_lifecycle
        ocr = onnx_lifecycle.models_in_use()
        if ocr:
            lines.append(f"{theme.globeIcon} **Screenshot reading (OCR):** {count_text(ocr, 'reader')} busy, "
                         f"finishes on its own")
        gift_cog = self.cog.bot.get_cog("GiftOperations")
        pause = gift_redemption.rate_limit_wait(gift_cog) if gift_cog else 0
        if pause:
            lines.append(f"{theme.timeIcon} **Gift code API limit:** redemptions are paused for another {int(pause)}s")

        options = []
        if running and running['action'] in process_queue.STOPPABLE_ACTIONS and not running.get('stopping'):
            options.append(discord.SelectOption(label=describe_job(running, names)[:100],
                                                value=str(running['id']), description="Running"))
        options += [discord.SelectOption(label=describe_job(p, names)[:100], value=str(p['id']),
                                         description="Waiting in the queue") for p in queued]
        self.show(
            ui_v2.header(theme.boltIcon, "Running Now"),
            ui_v2.note("Work that takes a while, like redemptions, member adds and state scans."),
            *([ui_v2.text(f"{theme.verifiedIcon} {self.last_result}")] if self.last_result else []),
            ui_v2.text("\n".join(lines)),
            *ui_v2.paged_select("Pick a job to stop", options, self._on_pick, self.page, self._on_page,
                                empty="No job to stop"),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_health, emoji=theme.backIcon),
                      ui_v2.button("Refresh", self._on_refresh, emoji=theme.refreshIcon),
                      ui_v2.button("Clear Queue", self._ask_clear, emoji=theme.cleanIcon,
                                   style=discord.ButtonStyle.danger)))

    async def refresh(self, interaction: discord.Interaction):
        await self.load()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

    async def _on_refresh(self, interaction: discord.Interaction):
        self.last_result = None
        await self.refresh(interaction)

    async def _confirm(self, interaction: discord.Interaction, title: str, content: str, label: str, action):
        async def run(clicked: discord.Interaction):
            await action()
            await self.refresh(clicked)

        await HealthConfirmPage(title, content, label, run, self.refresh, icon=theme.deniedIcon).display(interaction)

    async def _on_pick(self, interaction: discord.Interaction):
        pid = int(interaction.data["values"][0])
        job = self.jobs.get(pid)
        what = describe_job(job, self.names) if job else "This job"
        await self._confirm(interaction, "Stop This Job", f"**{what}**\n" + (
            "It stops at its next safe point. Work it already finished is kept." if job and job.get('started')
            else "It's removed from the queue and won't run."), "Stop", lambda: self.stop_job(pid))

    async def _ask_clear(self, interaction: discord.Interaction):
        pq = self._queue()
        counts = pq.queue_counts() if pq else {'queued': 0, 'failed': 0}
        await self._confirm(interaction, "Clear Queue", f"This removes {count_text(counts['queued'], 'waiting job')} and "
                            f"{count_text(counts['failed'], 'failed job')}. A running job keeps going.", "Clear",
                            self.clear_queue)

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
        self.last_result = f"Cleared {removed} waiting or failed {plural(removed, 'job')}."


def _alliances_per_server() -> dict:
    try:
        with closing(sqlite3.connect(PermissionManager.ALLIANCE_DB)) as db:
            return dict(db.execute(
                "SELECT discord_server_id, COUNT(*) FROM alliance_list GROUP BY discord_server_id").fetchall())
    except sqlite3.Error:
        return {}


class ServersView(ui_v2.MenuLayout):
    """Maintenance -> Leave a Server: every server the bot is in; the bot owner can make it leave one."""

    MAX_LISTED = 25

    def __init__(self, cog, current_guild_id: int | None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.current_guild_id = current_guild_id
        self.last_result = None
        self.page = 0

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _bot_owner_only(interaction)

    async def load(self):
        alliances = await asyncio.to_thread(_alliances_per_server)
        guilds = sorted(self.cog.bot.guilds, key=lambda g: g.name.lower())

        def describe(guild: discord.Guild) -> str:
            return f"{count_text(guild.member_count or 0, 'member')}, {count_text(alliances.get(guild.id, 0), 'alliance')}"

        lines = [f"{theme.globeIcon} **{discord.utils.escape_markdown(guild.name)}**"
                 f"{' (this server)' if guild.id == self.current_guild_id else ''} · {describe(guild)}"
                 for guild in guilds]
        if len(lines) > self.MAX_LISTED:
            lines = [*lines[:self.MAX_LISTED], f"-# …and {len(guilds) - self.MAX_LISTED} more"]
        options = [discord.SelectOption(label=g.name[:100], value=str(g.id), description=describe(g)[:100])
                   for g in guilds if g.id != self.current_guild_id]
        self.show(
            ui_v2.header(theme.shutdownDoorIcon, "Leave a Server"),
            ui_v2.note("The bot can leave any of these servers, even one you're no longer in. To remove it from this "
                       "server, kick it from the member list."),
            *([ui_v2.text(f"{theme.verifiedIcon} {self.last_result}")] if self.last_result else []),
            ui_v2.text("\n".join(lines) or "The bot isn't in any server."),
            *ui_v2.paged_select("Pick a server to leave", options, self._on_pick, self.page, self._on_page,
                                name="Servers", empty="No other servers"),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._on_back, emoji=theme.backIcon)))

    async def refresh(self, interaction: discord.Interaction):
        await self.load()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        await self.refresh(interaction)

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
        name = discord.utils.escape_markdown(guild.name) if guild else "that server"

        async def leave(clicked: discord.Interaction):
            if await _bot_owner_only(clicked):
                await self.leave(guild_id)
                await self.refresh(clicked)

        await ui_v2.ConfirmPage(
            "Leave This Server", f"The bot leaves **{name}**. Its alliances and members stay saved, and its "
            f"notifications are paused.\n\nSomeone with Manage Server there has to invite the bot to bring it back.",
            "Leave Server", leave, self.refresh, user_id=interaction.user.id,
            icon=theme.shutdownDoorIcon).display(interaction)

    async def _on_back(self, interaction: discord.Interaction):
        await self.cog.bot.get_cog("MainMenu").show_maintenance(interaction)


class UnusedFilesView(HealthScreen):
    """After a cleanup: files in cogs/ that nothing uses, which can be moved to the archive."""

    def __init__(self, cog: BotHealth, files: list[str], report: str):
        super().__init__(cog, timeout=menu_timeout())
        self.files, self.report = files, report
        self.show(
            ui_v2.header(theme.warnIcon, "Unused Files"),
            ui_v2.text(report),
            ui_v2.separator(),
            ui_v2.text(f"Nothing uses {count_text(len(files), 'file')} in `cogs/`. Archiving moves "
                       f"{'it' if len(files) == 1 else 'them'} to `cogs/old_cogs_archive/`."),
            ui_v2.listing([f"• `{name}`" for name in files], "files", 1500),
            ui_v2.setting_row(theme.settingsIcon, "Files to Keep", "Your own files that a cleanup should leave alone",
                              ui_v2.button("Edit", self._edit_kept, style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_health, emoji=theme.backIcon),
                      ui_v2.button("Archive Files", self._archive, emoji=theme.archiveIcon,
                                   style=discord.ButtonStyle.danger)),
            color=theme.emColor2)

    async def _archive(self, interaction: discord.Interaction):
        await interaction.response.defer()
        results = await self.cog.archive_unused_cogs(self.files)
        lines = [f"{theme.verifiedIcon} Archived {count_text(results['archived'], 'file')}."]
        if results['errors']:
            lines.append(f"{theme.warnIcon} {', '.join(results['errors'][:3])}")
        await self.cog.show_health_menu(interaction, "\n".join(lines))

    async def _edit_kept(self, interaction: discord.Interaction):
        await interaction.response.send_modal(CustomHelperFilesModal(self))


class ReloadCogsView(HealthScreen):
    """Pick cogs to load again from disk."""

    def __init__(self, cog: BotHealth):
        super().__init__(cog, timeout=menu_timeout())
        self.loaded = cog.get_loaded_cogs()
        self.options = [discord.SelectOption(label=name, value=name) for name in self.loaded
                        if name not in CANT_RELOAD]
        self.picked: list[str] = []
        self.page = 0
        self._build()

    def _build(self):
        for option in self.options:
            option.default = option.value in self.picked
        self.show(
            ui_v2.header(theme.refreshIcon, "Reload Cogs"),
            ui_v2.text(f"{count_text(len(self.loaded), 'cog')} loaded"
                       + (f"\n**Picked:** {', '.join(self.picked)}" if self.picked else "")),
            ui_v2.note("A cog forgets its cached data and running tasks. The databases are kept."),
            *ui_v2.paged_select("Pick cogs", self.options, self._on_pick, self.page, self._on_page, multi=True),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._to_health, emoji=theme.backIcon),
                      ui_v2.button("Reload Picked", self._reload_picked, emoji=theme.refreshIcon,
                                   disabled=not self.picked, style=discord.ButtonStyle.primary),
                      ui_v2.button("Reload All", self._reload_all, emoji=theme.refreshIcon,
                                   style=discord.ButtonStyle.danger)))

    async def _on_pick(self, interaction: discord.Interaction):
        self.picked = ui_v2.repick(self.options, self.page, interaction.data["values"], self.picked)
        self._build()
        await self.display(interaction)

    async def _on_page(self, interaction: discord.Interaction, page: int):
        self.page = page
        self._build()
        await self.display(interaction)

    async def _reload_picked(self, interaction: discord.Interaction):
        await self._reload(interaction, sorted(self.picked))

    async def _reload_all(self, interaction: discord.Interaction):
        await self._reload(interaction, self.loaded)

    async def _reload(self, interaction: discord.Interaction, names: list[str]):
        busy = _active_work_summary(self.cog.bot)
        if busy:
            await ui_v2.tell(interaction, f"{theme.warnIcon} {busy}. Wait for it to finish, then reload.")
            return
        await interaction.response.defer()
        results = await self.cog.reload_cogs(names)
        lines = []
        if results['success']:
            lines.append(f"{theme.verifiedIcon} Reloaded {count_text(len(results['success']), 'cog')}.")
        if results['failed']:
            lines.append(f"{theme.deniedIcon} {count_text(len(results['failed']), 'cog')} couldn't be reloaded:")
            lines += [f"-# {name}: {str(results['errors'].get(name, 'unknown error'))[:150]}"
                      for name in results['failed'][:5]]
        await self.cog.show_health_menu(interaction, "\n".join(lines))


class CustomHelperFilesModal(discord.ui.Modal, title="Files to Keep"):
    """The files in cogs/ that a cleanup leaves alone."""

    def __init__(self, menu: UnusedFilesView):
        super().__init__()
        self.menu = menu
        self.helper_files = discord.ui.TextInput(
            label="File names, one per line, without .py", style=discord.TextStyle.paragraph,
            placeholder="my_custom_helper\nmy_other_cog", default="\n".join(menu.cog.get_custom_helper_files()),
            max_length=1000, required=False)
        self.add_item(self.helper_files)

    async def on_submit(self, interaction: discord.Interaction):
        cog = self.menu.cog
        cog.set_custom_helper_files(self.helper_files.value.split("\n"))
        unused = cog.get_unused_cog_files()
        if unused:
            await UnusedFilesView(cog, unused, self.menu.report).display(interaction)
        else:
            await cog.show_health_menu(interaction, f"{theme.verifiedIcon} Saved. There are no other unused files.")


class HealthSettingsModal(discord.ui.Modal, title="Health Settings"):
    """Simplified settings modal"""
    def __init__(self, cog: BotHealth, config: dict):
        super().__init__()
        self.cog = cog

        def field(label: str, placeholder: str, default: str, max_length: int, required: bool = True):
            text_input = discord.ui.TextInput(label=label, placeholder=placeholder, default=default,
                                              max_length=max_length, required=required)
            self.add_item(text_input)
            return text_input

        self.cleanup_time = field("Daily Cleanup Time (HH:MM UTC)", "03:00",
                                  f"{config['cleanup_hour']:02d}:{config['cleanup_minute']:02d}", 5)
        self.monthly_day = field("Monthly Deep Cleanup Day (1-28, 0=off)", "0",
                                 str(config.get('monthly_optimization_day', 0)), 2)
        self.notify_id = field("Notify User ID (for issue alerts)", "Leave empty to disable notifications",
                               str(config.get('notify_user_id') or ""), 20, required=False)
        self.menu_timeout = field("Menu timeout (minutes, 0 = never)", "120", str(get_menu_timeout_minutes()), 4)
        self.confirm_timeout = field("Confirm dialog timeout (seconds, 0 = never)", "60",
                                     str(get_confirm_timeout_seconds()), 4)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            try:
                time = datetime.strptime(self.cleanup_time.value.strip(), "%H:%M")
            except ValueError:
                raise ValueError("Enter the cleanup time as HH:MM, like 03:00") from None
            monthly_day = self._number(self.monthly_day, 28, "The monthly cleanup day must be 0 to 28 (0 = off)")

            notify_id = self.notify_id.value.strip()
            if notify_id and not notify_id.isdecimal():
                raise ValueError("The user ID to notify must be a number")

            menu_minutes = self._number(self.menu_timeout, MENU_TIMEOUT_MAX_MINUTES,
                                        f"Menu timeout must be 0-{MENU_TIMEOUT_MAX_MINUTES} minutes (0 = never)")
            confirm_seconds = self._number(
                self.confirm_timeout, CONFIRM_TIMEOUT_MAX_SECONDS,
                f"Confirm dialog timeout must be 0-{CONFIRM_TIMEOUT_MAX_SECONDS} seconds (0 = never)")

            self.cog.update_config(
                cleanup_hour=time.hour,
                cleanup_minute=time.minute,
                monthly_optimization_day=monthly_day,
                notify_user_id=int(notify_id) if notify_id else None
            )
            set_menu_timeout_minutes(menu_minutes)
            set_confirm_timeout_seconds(confirm_seconds)
            await self.cog.show_health_menu(interaction, f"{theme.verifiedIcon} Settings saved.")
        except ValueError as e:
            await ui_v2.tell(interaction, f"{theme.deniedIcon} {e}")

    @staticmethod
    def _number(text_input: discord.ui.TextInput, maximum: int, problem: str) -> int:
        """The typed whole number from 0 to `maximum`. Raises ValueError with `problem` for anything else."""
        value = text_input.value.strip()
        if not value.isdecimal() or int(value) > maximum:
            raise ValueError(problem)
        return int(value)


async def setup(bot):
    await bot.add_cog(BotHealth(bot))