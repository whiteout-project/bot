"""
Gift code orchestrator cog. Delegates to gift_redemption, gift_channels,
gift_settings, gift_views, and gift_operationsapi for the heavy lifting.
"""

import discord
from discord.ext import commands
import sqlite3
from discord.ext import tasks
import asyncio
import functools
import os
import logging
import traceback
import unicodedata
from urllib3.util.retry import Retry
from .db_helpers import add_missing_columns
from .gift_operationsapi import GiftCodeAPI
from .pimp_my_bot import theme
from . import alliance_api_sync
from . import gift_redemption
from . import gift_state_resolver
from . import onnx_lifecycle
from . import ui_v2
from . import alliance_member_states
from . import process_queue
from . import gift_channels
from . import gift_settings
from . import gift_views

# raise_on_status=False: the final 5xx comes back as a response so callers can retry it later.
API_RETRY = Retry(
    total=3,
    backoff_factor=0.3,
    status_forcelist=[500, 502, 503, 504],
    allowed_methods=["POST", "GET"],
    raise_on_status=False,
)


class GiftOperations(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

        # Use centralized loggers
        self.logger = logging.getLogger('gift')  # Operations log -> gift.log
        self.giftlog = logging.getLogger('redemption')  # Redemption summaries -> redemption.log

        self.logger.info("GiftOperations Cog initializing...")

        os.makedirs('db', exist_ok=True)

        self.conn = sqlite3.connect('db/giftcode.sqlite', timeout=30.0)
        self.cursor = self.conn.cursor()
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA cache_size=10000")
        self.conn.execute("PRAGMA temp_store=MEMORY")
        self.conn.commit()

        self.api = GiftCodeAPI(bot)

        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS giftcodecontrol (
                alliance_id INTEGER PRIMARY KEY,
                status INTEGER DEFAULT 0
            )
        """)
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS giftcode_channel (
                alliance_id INTEGER,
                channel_id INTEGER,
                PRIMARY KEY (alliance_id)
            )
        """)
        self.conn.commit()

        # Columns that databases of older versions don't have yet
        add_missing_columns(self.cursor, "giftcode_channel", {"scan_history": "INTEGER DEFAULT 0"})
        add_missing_columns(self.cursor, "gift_codes", {"validation_status": "TEXT DEFAULT 'pending'"})
        add_missing_columns(self.cursor, "giftcodecontrol", {"priority": "INTEGER DEFAULT 0"})
        self.conn.commit()

        self.settings_conn = sqlite3.connect('db/settings.sqlite', timeout=30.0, check_same_thread=False)
        self.settings_cursor = self.settings_conn.cursor()

        self.alliance_conn = sqlite3.connect('db/alliance.sqlite', timeout=30.0, check_same_thread=False)
        self.alliance_cursor = self.alliance_conn.cursor()

        # WOS API URLs and key
        self.wos_giftcode_url = "https://wos-giftcode-api.centurygame.com/api/gift_code"
        self.wos_giftcode_redemption_url = "https://wos-giftcode.centurygame.com"
        self.wos_encrypt_key = "tB87#kPtkxqOS2"

        self.retry_config = API_RETRY

        # Validation pacing (per-FID spacing so validation bursts don't hammer one FID).
        self._validation_lock = asyncio.Lock()
        self._last_validation_claim_by_fid = {}  # fid -> monotonic ts of its last validation probe
        self._priority_validation_pending = 0  # in-flight new-code validations; periodic loop yields while > 0
        self._last_cleanup_date = None
        self._state_nudge_sent = False  # one-time boot nudge about member states

        # Batch redemption tracking (in-memory only, for live progress messages)
        self.redemption_batches = {}

        # Near-term gift-code re-validation: in-flight backoff tasks per code,
        # and codes whose auto-redemption has already been started (dedup).
        self._revalidation_tasks = {}
        self._auto_redeem_started = set()

        self.processing_stats = {
            "redemption_submissions": 0,
            "server_validation_success": 0,
            "server_validation_failure": 0,
            "total_fids_processed": 0,
            "total_processing_time": 0.0
        }

        # Test ID Settings Table
        try:
            self.settings_cursor.execute("""
                CREATE TABLE IF NOT EXISTS test_fid_settings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    test_fid TEXT NOT NULL
                )
            """)
            cols = [r[1] for r in self.settings_cursor.execute("PRAGMA table_info(test_fid_settings)")]
            if "kid" not in cols:
                self.settings_cursor.execute("ALTER TABLE test_fid_settings ADD COLUMN kid INTEGER")
                self.settings_cursor.execute(
                    "UPDATE test_fid_settings SET kid = 312 WHERE test_fid = '45379845'")
            if not self.settings_cursor.execute("SELECT 1 FROM test_fid_settings").fetchone():
                self.settings_cursor.execute(
                    "INSERT INTO test_fid_settings (test_fid, kid) VALUES (?, ?)", ("45379845", 312))
                self.logger.info("Initialized default test ID (45379845) in database")
            self.settings_conn.commit()
        except Exception as e:
            self.logger.exception(f"Error setting up test ID table: {e}")

    # ── Utility methods ─────────────────────────────────────────────────

    async def cog_unload(self):
        # GiftCodeAPI is not a cog - shut it down here or every reload leaks its sync loop.
        try:
            await self.api.cog_unload()
        except Exception as e:
            self.logger.error(f"Error shutting down GiftCodeAPI client: {e}")
            print(f"Error shutting down GiftCodeAPI client: {e}")
        self.periodic_validation_loop.cancel()
        self.auto_kingdom_scan_loop.cancel()
        for task in list(self._revalidation_tasks.values()):
            task.cancel()
        for conn in (self.conn, self.settings_conn, self.alliance_conn):
            conn.close()

    def clean_gift_code(self, giftcode):
        return ''.join(char for char in giftcode if unicodedata.category(char)[0] != 'C').strip()

    # ── Event listeners ─────────────────────────────────────────────────

    def register_queue_handlers(self, process_queue_cog):
        for action, handler in (('gift_validate', gift_redemption.handle_gift_validate_process),
                                ('gift_redeem', gift_redemption.handle_gift_redeem_process),
                                ('gift_redeem_member', gift_redemption.handle_member_redeem_process),
                                ('state_resolve', gift_redemption.handle_state_resolve_process)):
            process_queue_cog.register_handler(action, functools.partial(handler, self))
        self.logger.info(
            "GiftOps: Registered gift_validate, gift_redeem, gift_redeem_member "
            "and state_resolve handlers with ProcessQueue")

    def _start_background_work(self):
        if not self.periodic_validation_loop.is_running():
            self.periodic_validation_loop.start()
        if not self.auto_kingdom_scan_loop.is_running():
            self.auto_kingdom_scan_loop.start()
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if process_queue_cog:
            self.register_queue_handlers(process_queue_cog)
        else:
            self.logger.error("GiftOps: ProcessQueue cog not found, gift code operations will not work")

    async def cog_load(self):
        # A reload never re-fires on_ready, so restart loops and handlers here when already connected.
        if self.bot.is_ready():
            self._start_background_work()

    async def _channel_is_gone(self, channel_id) -> bool:
        # Only a NotFound proves deletion; an outage or lost access must not wipe the config.
        try:
            await self.bot.fetch_channel(channel_id)
        except discord.NotFound:
            return True
        except discord.HTTPException as e:
            self.logger.warning(f"Gift code channel {channel_id} not reachable ({e}); keeping its config.")
        return False

    async def _prune_deleted_gift_channels(self):
        self.logger.info("Validating gift code channels...")
        self.cursor.execute("SELECT DISTINCT channel_id FROM giftcode_channel")
        invalid_channels = set()
        for (channel_id,) in self.cursor.fetchall():
            channel = self.bot.get_channel(channel_id)
            if not channel:
                if await self._channel_is_gone(channel_id):
                    invalid_channels.add(channel_id)
            elif not isinstance(channel, discord.TextChannel):
                invalid_channels.add(channel_id)
            elif not channel.permissions_for(channel.guild.me).send_messages:
                self.logger.warning(f"Missing send message permissions in channel {channel_id}.")

        if invalid_channels:
            try:
                self.cursor.executemany("DELETE FROM giftcode_channel WHERE channel_id = ?",
                                        [(channel_id,) for channel_id in invalid_channels])
                self.conn.commit()
            except sqlite3.Error as db_err:
                self.logger.exception(f"DATABASE ERROR removing invalid channels: {db_err}")

    @commands.Cog.listener()
    async def on_ready(self):
        self.logger.info("GiftOps Cog: on_ready triggered.")
        try:
            self._start_background_work()

            # One-time nudge to global admins if member states need attention.
            if not self._state_nudge_sent:
                self._state_nudge_sent = True
                asyncio.create_task(self._notify_state_migration())

            await self._prune_deleted_gift_channels()

            self.logger.info("GiftOps Cog: on_ready setup finished successfully.")

        except sqlite3.Error as db_err:
            self.logger.exception(f"DATABASE ERROR during on_ready setup: {db_err}")
        except Exception as e:
            self.logger.exception(f"UNEXPECTED ERROR during on_ready setup: {e}")

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        try:
            # Crossposts from a followed announcement channel arrive bot-authored;
            # they carry official codes and must be processed. Other bots stay ignored.
            if (message.author.bot and not message.flags.is_crossposted) or not message.guild:
                return

            self.cursor.execute("SELECT alliance_id FROM giftcode_channel WHERE channel_id = ?", (message.channel.id,))
            if not self.cursor.fetchone():
                return

            for giftcode in gift_redemption.codes_in_message(self, message):
                self.logger.info(f"GiftOps: [on_message] Detected potential code '{giftcode}' in channel {message.channel.id}")
                await gift_redemption.enqueue_validation(self, giftcode, "channel", message)

        except Exception as e:
            self.logger.exception(f"GiftOps: UNEXPECTED Error in on_message handler: {str(e)}")
            traceback.print_exc()
            self.giftlog.info(f"on_message error: {e}\n{traceback.format_exc()}")

    # ── Background task ─────────────────────────────────────────────────

    @tasks.loop(seconds=7200)
    async def periodic_validation_loop(self):
        await gift_redemption.periodic_validation_loop_body(self)

    @periodic_validation_loop.before_loop
    async def before_periodic_validation_loop(self):
        await self.bot.wait_until_ready()

    @tasks.loop(minutes=5)
    async def auto_kingdom_scan_loop(self):
        try:
            self.auto_kingdom_scan_tick()  # on the loop: ProcessQueue's cursor isn't thread-safe
        except Exception as e:
            self.logger.error(f"GiftOps: auto state scan check failed: {e}")
            print(f"GiftOps: auto state scan check failed: {e}")

    @auto_kingdom_scan_loop.before_loop
    async def before_auto_kingdom_scan_loop(self):
        await self.bot.wait_until_ready()

    # ── Menu entry point ──────────────────────────────────────────────

    async def show_gift_menu(self, interaction: discord.Interaction):
        await gift_views.GiftView(self, interaction.user.id).display(interaction)

    # ── Delegation to gift_redemption ─────────────────────────────────

    async def validate_gift_code_immediately(self, giftcode, source="unknown", force=False):
        return await gift_redemption.validate_gift_code_immediately(self, giftcode, source, force)

    def bind_alliance_states(self):
        """Bind clear-majority alliances to a state and auto-flag genuinely-mixed ones as
        multistate. Returns {'bound': [...], 'multistate': [...]}."""
        bound = gift_state_resolver.bind_all_alliances()
        flagged = gift_state_resolver.auto_flag_multistate()
        return {"bound": bound, "multistate": flagged}

    def assign_alliance_state_to_missing(self):
        """Fast no-API backfill: NULL-kid members inherit their alliance's bound state,
        then catch up on the codes they missed while stateless. Returns (assigned, caught_up)."""
        fids = gift_state_resolver.assign_alliance_kid_to_missing()
        caught = 0
        for fid in fids:
            try:
                if gift_redemption.enqueue_member_redemption(self, fid):
                    caught += 1
            except Exception as e:
                self.logger.warning(f"GiftOps: could not queue catch-up for FID {fid}: {e}")
        return len(fids), caught

    def queue_kingdom_scan(self, mode):
        """Queue the state scan ('now' or 'auto'). Returns members queued, 0 when nobody
        needs one, or None when a scan is already queued or running.

        Never run this inline - a single member can take hours. On the queue it sits below
        every other job and yields between probes, so an incoming gift code always redeems first."""
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if not process_queue_cog:
            self.logger.error("GiftOps: ProcessQueue cog not found; cannot queue a state scan")
            return None
        existing = self.kingdom_scan_status()
        if existing is not None and (mode == 'auto' or existing['mode'] == 'now'):
            return None
        targets = gift_state_resolver.scan_targets(auto=(mode == 'auto'))
        if not targets:
            return 0
        # One step above auto, so an admin's scan preempts a slow auto-scan instead of waiting days.
        priority = process_queue.STATE_RESOLVE - 1 if mode == 'now' else process_queue.STATE_RESOLVE
        process_queue_cog.enqueue(
            'state_resolve', priority,
            details={'mode': mode, 'remaining': targets, 'total': len(targets),
                     'resolved': 0, 'unresolved': 0},
        )
        self.logger.info(f"GiftOps: queued state scan ({mode}) for {len(targets)} member(s)")
        return len(targets)

    def kingdom_scan_status(self):
        """The queued or running scan's progress, or None when no scan is queued."""
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if not process_queue_cog:
            return None
        for job in process_queue_cog.get_queued_processes_by_action(
                'state_resolve', statuses=('queued', 'active')):
            return {**job['details'], 'mode': job['details'].get('mode', 'now'), 'status': job['status']}
        return None

    def auto_kingdom_scan_tick(self):
        """Queue an auto-scan when it's switched on and the bot has nothing else to do."""
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if not process_queue_cog or not gift_state_resolver.scan_enabled():
            return False
        counts = process_queue_cog.queue_counts()
        if (counts['queued'] or counts['active'] or onnx_lifecycle.any_model_in_use()
                or alliance_api_sync.budget_spent()):
            return False
        return bool(self.queue_kingdom_scan('auto'))

    def member_catchup_status(self):
        """Pending code catch-ups: {'members': n, 'codes': n, 'done': n} or None when idle."""
        process_queue_cog = self.bot.get_cog('ProcessQueue')
        if not process_queue_cog:
            return None
        jobs = process_queue_cog.get_queued_processes_by_action(
            'gift_redeem_member', statuses=('queued', 'active'))
        if not jobs:
            return None
        return {
            'members': len(jobs),
            'codes': sum(len(j['details'].get('codes') or []) for j in jobs),
            'done': sum(j['details'].get('done', 0) for j in jobs),
        }

    async def _notify_state_migration(self):
        """Once per boot, DM global admins if member states need attention"""
        try:
            missing = await asyncio.to_thread(gift_state_resolver.fids_missing_state)
            survey = await asyncio.to_thread(gift_state_resolver.survey_alliance_bindings)
            unbound = [r for r in survey if r["current_kid"] is None and not r["multistate"]]
            if not missing and not unbound:
                return
            bindable = sum(1 for r in unbound if r["proposed_kid"] is not None)
            await gift_redemption._dm_global_admins(self, ui_v2.post(
                f"{theme.warnIcon} Member States Need Attention",
                "Gift codes can only be redeemed for members whose state is known.",
                f"{theme.membersIcon} **Members missing a state:** `{len(missing)}`\n"
                f"{theme.allianceIcon} **Alliances without a state:** `{len(unbound)}` ({bindable} can be set automatically)",
                ui_v2.separator(),
                "Open **Alliances** and then **Member States**. Set alliances under **Alliance States**, "
                "then fix members under **Members to Fix**.", color=theme.emColor4))
        except Exception as e:
            self.logger.exception(f"Error sending state-migration nudge: {e}")

    async def scan_historical_messages(self, channel, alliance_id):
        return await gift_redemption.scan_historical_messages(self, channel, alliance_id)

    async def _process_auto_use(self, giftcode):
        return await gift_redemption._process_auto_use(self, giftcode)

    def schedule_revalidation(self, giftcode, source="unknown"):
        return gift_redemption.schedule_revalidation(self, giftcode, source)

    async def add_manual_redemption_to_queue(self, giftcodes, alliance_ids, interaction):
        return await gift_redemption.add_manual_redemption_to_queue(self, giftcodes, alliance_ids, interaction)

    async def get_queue_status(self):
        return await gift_redemption.get_queue_status(self)

    # ── Delegation to gift_channels ───────────────────────────────────

    async def show_alliance_settings(self, interaction):
        return await gift_channels.show_alliance_settings(self, interaction)

    # ── Delegation to gift_settings ───────────────────────────────────

    async def update_test_fid(self, new_fid, kid=None):
        return await gift_settings.update_test_fid(self, new_fid, kid)

    def get_test_fid(self):
        return gift_settings.get_test_fid(self)

    def clear_test_fid(self):
        return gift_settings.clear_test_fid(self)

    async def get_validation_fid(self):
        return await gift_settings.get_validation_fid(self)

    async def show_redemption_priority(self, interaction):
        return await gift_settings.show_redemption_priority(self, interaction)

    async def show_state_management(self, interaction):
        return await alliance_member_states.show_state_management(self, interaction)

    # ── Delegation to gift_views ──────────────────────────────────────

    async def create_gift_code(self, interaction):
        return await gift_views.create_gift_code(self, interaction)

    async def list_gift_codes(self, interaction):
        return await gift_views.list_gift_codes(self, interaction)

    async def show_settings_menu(self, interaction):
        return await gift_settings.show_settings_menu(self, interaction)

    async def show_redeem_results(self, interaction):
        from .gift_redemption_results import show_redeem_results as _show
        return await _show(self, interaction)

    async def get_available_alliances(self, interaction):
        return await gift_views.get_available_alliances(interaction)


async def setup(bot):
    await bot.add_cog(GiftOperations(bot))
