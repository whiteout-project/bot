"""Import alliances, members, and gift data from the JS bot's Database.db."""
import asyncio
import json
import logging
import os
import shutil
import sqlite3
import tempfile
from contextlib import closing
from datetime import datetime

import discord

from .alliance_member_edit import new_member_name
from .permission_handler import PermissionManager
from . import ui_v2
from .pimp_my_bot import count_text, theme, menu_timeout, confirm_timeout

logger = logging.getLogger('bot')

GAME_TYPE = "wos"

JS_REQUIRED_TABLES = {
    "alliance", "players", "admins", "gift_codes", "giftcode_usage",
    "id_channels", "furnace_changes", "nickname_changes", "test_ids",
}

TARGET_DB_FILES = ["users.sqlite", "alliance.sqlite", "settings.sqlite",
                   "giftcode.sqlite", "id_channel.sqlite", "changes.sqlite"]

STAT_KEYS = ["alliances_matched", "alliances_new", "players_imported",
             "players_skipped_existing", "players_skipped_orphan",
             "admins_imported", "gift_codes_imported", "redemptions_imported",
             "id_channels_imported", "furnace_changes_imported",
             "nickname_changes_imported", "test_fids_imported"]


def _int(v):
    # Discord snowflakes are TEXT in the JS bot but INTEGER here. None-safe.
    if v is None or v == "":
        return None
    try:
        return int(v)
    except (ValueError, TypeError):
        return None


def _iso_to_pydate(v):
    # JS stores ISO 8601 ('...T...Z'); this bot uses 'YYYY-MM-DD HH:MM:SS'.
    if not v:
        return None
    s = str(v).strip()
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return s


def _validation_status(js_status):
    s = (js_status or "").strip().lower()
    if s in ("valid", "validated", "active", "success"):
        return "validated"
    if s in ("invalid", "expired", "used", "error"):
        return "invalid"
    return "pending"  # unknown -> let the periodic validator decide


def _usage_status(js_status):
    # Must map to a 'done' value for the player to be skipped on future redeems;
    # unknown values pass through so the player is retried.
    s = (js_status or "").strip().lower()
    mapping = {
        "success": "SUCCESS", "redeemed": "SUCCESS", "ok": "SUCCESS",
        "received": "RECEIVED", "already": "RECEIVED", "already_received": "RECEIVED",
        "same type exchange": "RECEIVED",
        "expired": "TIME_ERROR", "time_error": "TIME_ERROR",
        "used": "USAGE_LIMIT", "usage_limit": "USAGE_LIMIT",
        "cdk_not_found": "CDK_NOT_FOUND", "not_found": "CDK_NOT_FOUND",
    }
    return mapping.get(s, js_status)


def find_local_js_dbs(search_dirs=(".", "backups")):
    """Paths of files named Database.db (case-insensitive) in the bot root and backups/."""
    found = []
    for d in search_dirs:
        if not os.path.isdir(d):
            continue
        for f in sorted(os.listdir(d)):
            if f.lower() == "database.db":
                found.append(os.path.normpath(os.path.join(d, f)))
    return found


def extract_js_db_from_zip(zip_path, dest_dir):
    """Extract the first Database.db entry from a zip. Returns its path, or None.

    Entries resolving outside dest_dir (path traversal) are rejected.
    """
    import zipfile
    os.makedirs(dest_dir, exist_ok=True)
    dest_root = os.path.realpath(dest_dir)
    try:
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                if os.path.basename(info.filename).lower() != "database.db":
                    continue
                resolved = os.path.realpath(os.path.join(dest_root, info.filename))
                if not resolved.startswith(dest_root + os.sep):
                    continue  # path traversal - reject the entry
                target = os.path.join(dest_root, os.path.basename(info.filename))
                with zf.open(info) as src, open(target, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                return target
    except zipfile.BadZipFile:
        return None
    return None


def validate_js_db(path):
    """Return (ok, reason). Checks the file is a SQLite DB with the JS bot's tables."""
    if not os.path.isfile(path):
        return False, "File not found."
    try:
        with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as conn:
            tables = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'")}
            missing = JS_REQUIRED_TABLES - tables
            if missing:
                return False, "Not a JS bot database - missing tables: " + ", ".join(sorted(missing))
            cols = {r[1] for r in conn.execute("PRAGMA table_info(alliance)")}
            if "game_type" not in cols:
                return False, "This JS bot database is too old (no game_type column)."
    except sqlite3.DatabaseError:
        return False, "Not a valid SQLite database file."
    return True, "OK"


def _import_alliances(js, alliance_db, gift_db, gt, stats):
    """Map JS alliance IDs to local ones: match by name, else insert with a fresh ID."""
    local_by_name = {name: aid for aid, name in
                     alliance_db.execute("SELECT alliance_id, name FROM alliance_list")}
    mapping = {}
    for a in js.execute("SELECT * FROM alliance WHERE game_type = ?", (gt,)):
        if a["name"] in local_by_name:
            local_id = local_by_name[a["name"]]
            stats["alliances_matched"] += 1
        else:
            cur = alliance_db.execute(
                "INSERT INTO alliance_list (name, discord_server_id, kid) VALUES (?,?,?)",
                (a["name"], _int(a["guide_id"]), a["state"]))
            local_id = cur.lastrowid
            local_by_name[a["name"]] = local_id  # a duplicate JS name merges into this one
            stats["alliances_new"] += 1
        mapping[a["id"]] = local_id
        alliance_db.execute(
            "INSERT OR IGNORE INTO alliancesettings (alliance_id, channel_id, interval) VALUES (?,?,?)",
            (local_id, _int(a["channel_id"]), _int(a["interval"])))
        gift_db.execute(
            "INSERT OR IGNORE INTO giftcodecontrol (alliance_id, status, priority) VALUES (?,?,?)",
            (local_id, 1 if a["auto_redeem"] else 0, a["priority"] or 0))
    return mapping


def _import_players(js, users_db, gt, mapping, stats):
    for p in js.execute("SELECT * FROM players WHERE game_type = ?", (gt,)):
        local_alliance = mapping.get(p["alliance_id"])
        if local_alliance is None:
            stats["players_skipped_orphan"] += 1
            continue
        if users_db.execute("SELECT 1 FROM users WHERE fid = ?", (p["fid"],)).fetchone():
            stats["players_skipped_existing"] += 1
            continue
        nickname = new_member_name(p["nickname"], p["fid"])
        users_db.execute(
            "INSERT INTO users (fid, nickname, furnace_lv, kid, alliance, discord_id) VALUES (?,?,?,?,?,?)",
            (p["fid"], nickname, p["furnace_level"] or 0, p["state"], local_alliance, _int(p["user_id"])))
        stats["players_imported"] += 1


def _import_admins(js, settings_db, mapping, stats):
    # JS admins are not game-scoped; alliance scoping remaps through the ID map.
    for ad in js.execute("SELECT * FROM admins"):
        uid = _int(ad["user_id"])
        if uid is None:
            continue
        # JS owners become Global Admins, never Bot Owner - the local install keeps its single owner.
        is_initial = 1 if ad["is_owner"] else 0
        cur = settings_db.execute(
            "INSERT OR IGNORE INTO admin (id, is_initial, is_owner) VALUES (?,?,0)",
            (uid, is_initial))
        stats["admins_imported"] += cur.rowcount
        try:
            scoped = json.loads(ad["alliances"] or "[]")
        except (ValueError, TypeError):
            scoped = []
        for a_id in scoped:
            if a_id in mapping:
                settings_db.execute(
                    "INSERT OR IGNORE INTO adminserver (admin, alliances_id) VALUES (?,?)",
                    (uid, mapping[a_id]))


def _import_gift_data(js, gift_db, gt, stats):
    for gc in js.execute("SELECT * FROM gift_codes WHERE game_type = ?", (gt,)):
        cur = gift_db.execute(
            "INSERT OR IGNORE INTO gift_codes (giftcode, date, validation_status) VALUES (?,?,?)",
            (gc["gift_code"], gc["date"], _validation_status(gc["status"])))
        stats["gift_codes_imported"] += cur.rowcount
    known = {r[0] for r in gift_db.execute("SELECT giftcode FROM gift_codes")}
    for u in js.execute("SELECT * FROM giftcode_usage WHERE game_type = ?", (gt,)):
        if u["gift_code"] not in known:
            continue
        cur = gift_db.execute(
            "INSERT OR IGNORE INTO user_giftcodes (fid, giftcode, status, last_attempt_at) VALUES (?,?,?,NULL)",
            (u["fid"], u["gift_code"], _usage_status(u["status"])))
        stats["redemptions_imported"] += cur.rowcount


def _import_id_channels(js, idch_db, gt, mapping, stats):
    for ic in js.execute("SELECT * FROM id_channels WHERE game_type = ?", (gt,)):
        if ic["alliance_id"] not in mapping:
            continue
        cur = idch_db.execute(
            "INSERT OR IGNORE INTO id_channels (guild_id, alliance_id, channel_id, created_by) VALUES (?,?,?,?)",
            (_int(ic["guide_id"]), mapping[ic["alliance_id"]], _int(ic["channel_id"]), _int(ic["linked_by"])))
        stats["id_channels_imported"] += cur.rowcount


def _import_changes(js, changes_db, gt, stats):
    # No unique constraint on the target tables - dedupe by exact-row existence.
    for fc in js.execute("SELECT * FROM furnace_changes WHERE game_type = ?", (gt,)):
        row = (fc["fid"], fc["old_furnace_lv"], fc["new_furnace_lv"], _iso_to_pydate(fc["change_date"]))
        cur = changes_db.execute(
            "INSERT INTO furnace_changes (fid, old_furnace_lv, new_furnace_lv, change_date) "
            "SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM furnace_changes "
            "WHERE fid IS ? AND old_furnace_lv IS ? AND new_furnace_lv IS ? AND change_date IS ?)",
            row + row)
        stats["furnace_changes_imported"] += cur.rowcount
    for nc in js.execute("SELECT * FROM nickname_changes WHERE game_type = ?", (gt,)):
        row = (nc["fid"], nc["old_nickname"], nc["new_nickname"], _iso_to_pydate(nc["change_date"]))
        cur = changes_db.execute(
            "INSERT INTO nickname_changes (fid, old_nickname, new_nickname, change_date) "
            "SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM nickname_changes "
            "WHERE fid IS ? AND old_nickname IS ? AND new_nickname IS ? AND change_date IS ?)",
            row + row)
        stats["nickname_changes_imported"] += cur.rowcount


def _import_test_fids(js, settings_db, gt, stats):
    for t in js.execute("SELECT * FROM test_ids WHERE game_type = ?", (gt,)):
        fid = str(t["fid"])
        if settings_db.execute("SELECT 1 FROM test_fid_settings WHERE test_fid = ?", (fid,)).fetchone():
            continue
        settings_db.execute("INSERT INTO test_fid_settings (test_fid, kid) VALUES (?,?)", (fid, t["state"]))
        stats["test_fids_imported"] += 1


def target_summary(db_dir):
    """(existing user count, existing alliance count) - for the pre-import warning."""
    with closing(sqlite3.connect(os.path.join(db_dir, "users.sqlite"), timeout=30.0)) as conn:
        n_users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    with closing(sqlite3.connect(os.path.join(db_dir, "alliance.sqlite"), timeout=30.0)) as conn:
        n_alliances = conn.execute("SELECT COUNT(*) FROM alliance_list").fetchone()[0]
    return n_users, n_alliances


def run_import(js_db_path, db_dir, game_type=GAME_TYPE, dry_run=False):
    """Merge one game's data from the JS Database.db into this bot's db/ files.

    Existing rows always win; JS alliance IDs are remapped (match by name,
    else fresh AUTOINCREMENT ID). Returns a stats dict. Sync - call via
    asyncio.to_thread from the bot.
    """
    missing = [f for f in TARGET_DB_FILES if not os.path.isfile(os.path.join(db_dir, f))]
    if missing:
        raise FileNotFoundError("Target database files are missing: " + ", ".join(missing))

    stats = dict.fromkeys(STAT_KEYS, 0)
    js = sqlite3.connect(f"file:{js_db_path}?mode=ro", uri=True)
    js.row_factory = sqlite3.Row
    conns = {f: sqlite3.connect(os.path.join(db_dir, f), timeout=30.0) for f in TARGET_DB_FILES}
    try:
        mapping = _import_alliances(js, conns["alliance.sqlite"], conns["giftcode.sqlite"], game_type, stats)
        _import_players(js, conns["users.sqlite"], game_type, mapping, stats)
        _import_admins(js, conns["settings.sqlite"], mapping, stats)
        _import_gift_data(js, conns["giftcode.sqlite"], game_type, stats)
        _import_id_channels(js, conns["id_channel.sqlite"], game_type, mapping, stats)
        _import_changes(js, conns["changes.sqlite"], game_type, stats)
        _import_test_fids(js, conns["settings.sqlite"], game_type, stats)
        for c in conns.values():
            c.rollback() if dry_run else c.commit()
    finally:
        js.close()
        for c in conns.values():
            c.close()
    return stats


# --------------------------------------------------------------- Discord UI

MAX_UPLOAD_MB = 200

STAT_LABELS = [
    ("alliances_new", "New alliances"),
    ("alliances_matched", "Alliances matched by name"),
    ("players_imported", "Members"),
    ("players_skipped_existing", "Members already here (skipped)"),
    ("admins_imported", "Admins"),
    ("gift_codes_imported", "Gift codes"),
    ("redemptions_imported", "Redemption records"),
    ("id_channels_imported", "ID channels"),
    ("furnace_changes_imported", "Furnace history entries"),
    ("nickname_changes_imported", "Nickname history entries"),
    ("test_fids_imported", "Test IDs"),
]


async def _check_global_admin(interaction: discord.Interaction) -> bool:
    if PermissionManager.is_admin(interaction.user.id)[1]:
        return True
    await ui_v2.tell(interaction, f"{theme.deniedIcon} Only Global Admins can use this menu.")
    return False


def _stats_lines(stats: dict) -> str:
    lines = []
    for key, label in STAT_LABELS:
        if stats.get(key, 0):
            lines.append(f"**{label}:** {stats[key]}")
    return "\n".join(lines) if lines else "Nothing to import for this game."


def _cleanup_dir(path):
    if path and os.path.isdir(path):
        shutil.rmtree(path, ignore_errors=True)


class ImportSourceView(ui_v2.MenuLayout):
    """Pick where the JS bot's Database.db comes from: a file in the bot's folder, or an upload."""

    def __init__(self, cog, notice: str = ""):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        found = find_local_js_dbs()
        options = [discord.SelectOption(label=str(path)[-100:], value=str(n)) for n, path in enumerate(found[:25])]
        self.found = found
        self.show(
            ui_v2.header(theme.importIcon, "Import from JS Bot"),
            *([ui_v2.text(f"{theme.warnIcon} {notice}")] if notice else []),
            ui_v2.text("Adds the alliances, members, admins and gift code history of the JS bot. Only Whiteout Survival data is "
                       "imported."),
            ui_v2.note("Everything in this bot is kept. Alliances with the same name are treated as one."),
            ui_v2.separator(),
            ui_v2.select("Use a file from the bot's folder", options, self._use_file,
                         empty="No Database.db in the bot's folder"),
            ui_v2.setting_row(theme.importIcon, "Upload", "The Database.db from the JS bot's folder, or a zip with it",
                              ui_v2.button("Upload", self._upload, style=discord.ButtonStyle.primary)),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon)))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _check_global_admin(interaction)

    async def _use_file(self, interaction: discord.Interaction):
        await interaction.response.defer()
        await _check_file(self.cog, interaction, self.found[int(interaction.data["values"][0])], cleanup_dir=None)

    async def _upload(self, interaction: discord.Interaction):
        await interaction.response.send_modal(UploadModal(self.cog))

    async def _back(self, interaction: discord.Interaction):
        await self.cog.show_backup_menu(interaction)


class UploadModal(discord.ui.Modal, title="Upload Database.db"):
    file = discord.ui.Label(text="Database file", description="Database.db, or a zip with it",
                            component=discord.ui.FileUpload(max_values=1))

    def __init__(self, cog):
        super().__init__()
        self.cog = cog

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer()
        attachment = self.file.component.values[0]
        folder = tempfile.mkdtemp(prefix="js_import_")
        try:
            if attachment.size > MAX_UPLOAD_MB * 1024 * 1024:
                raise ValueError(f"The file is too large ({attachment.size / 1024 / 1024:.0f} MB).")
            path = os.path.join(folder, os.path.basename(attachment.filename))
            await attachment.save(path)
            if path.lower().endswith(".zip"):
                path = extract_js_db_from_zip(path, os.path.join(folder, "unzipped"))
                if not path:
                    raise ValueError("The zip has no Database.db in it.")
        except Exception as e:
            _cleanup_dir(folder)
            if not isinstance(e, ValueError):
                logger.error(f"JS import upload failed: {e}")
                print(f"[ERROR] JS import upload failed: {e}")
            await ImportSourceView(self.cog, str(e) if isinstance(e, ValueError) else
                                   "The file couldn't be read. Try again.").display(interaction)
            return
        await _check_file(self.cog, interaction, path, cleanup_dir=folder)


async def _check_file(cog, interaction: discord.Interaction, js_db_path, cleanup_dir):
    """Tries the import without writing anything, and shows what it would add. The click is already answered."""
    ok, problem = validate_js_db(js_db_path)
    if ok:
        try:
            stats = await asyncio.to_thread(run_import, js_db_path, "db", GAME_TYPE, True)
            members, alliances = await asyncio.to_thread(target_summary, "db")
        except Exception as e:
            logger.error(f"JS import dry run failed: {e}")
            print(f"[ERROR] JS import dry run failed: {e}")
            ok, problem = False, "The database couldn't be read. The error was written to the bot log."
    if not ok:
        _cleanup_dir(cleanup_dir)
        await ImportSourceView(cog, problem).display(interaction)
        return
    await ConfirmImportView(cog, js_db_path, cleanup_dir, stats, members, alliances).display(interaction)


class ConfirmImportView(ui_v2.MenuLayout):
    def __init__(self, cog, js_db_path, cleanup_dir, stats: dict, members: int, alliances: int):
        super().__init__(timeout=confirm_timeout())
        self.cog = cog
        self.js_db_path = js_db_path
        self.cleanup_dir = cleanup_dir
        kept = (f"The {count_text(alliances, 'alliance')} and {count_text(members, 'member')} already in this bot are "
                f"kept.\n" if alliances or members else "")
        self.show(
            ui_v2.header(theme.importIcon, "Confirm Import"),
            ui_v2.text(f"**This will be added**\n{_stats_lines(stats)}"),
            ui_v2.separator(),
            ui_v2.text(f"{kept}{theme.saveIcon} The bot saves a backup first."),
            ui_v2.separator(),
            ui_v2.row(ui_v2.button("Back", self._back, emoji=theme.backIcon),
                      ui_v2.button("Start Import", self._start, emoji=theme.importIcon,
                                   style=discord.ButtonStyle.success)))

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        return await _check_global_admin(interaction)

    async def on_timeout(self):
        _cleanup_dir(self.cleanup_dir)

    async def _start(self, interaction: discord.Interaction):
        self.stop()
        await ui_v2.notice("Saving a backup and copying the data. This can take a moment.",
                           title=f"{theme.processingIcon} Importing", color=theme.emColor1).display(interaction)
        try:
            backup_file = await self.cog.create_backup(str(interaction.user.id), "Preimport", save_locally=True)
            if not backup_file:
                await ImportSourceView(self.cog, "Nothing was imported, because the backup before it couldn't be saved. "
                                                 "Check the disk space.").display(interaction)
                return
            stats = await asyncio.to_thread(run_import, self.js_db_path, "db", GAME_TYPE, False)
            logger.info(f"JS bot import finished: {stats}")
            await ui_v2.back_page(
                f"{theme.verifiedIcon} Import Complete",
                f"{_stats_lines(stats)}\n\nThe data is ready to use. Backup from before the import: `{backup_file}`",
                self.cog.show_backup_menu, user_id=interaction.user.id, color=theme.emColor3).display(interaction)
        except Exception as e:
            logger.error(f"JS bot import failed: {e}")
            print(f"[ERROR] JS bot import failed: {e}")
            await ImportSourceView(self.cog, "The import failed. The error was written to the bot log, and the backup "
                                             "from before the import is in the backups folder.").display(interaction)
        finally:
            _cleanup_dir(self.cleanup_dir)

    async def _back(self, interaction: discord.Interaction):
        self.stop()
        _cleanup_dir(self.cleanup_dir)
        await ImportSourceView(self.cog).display(interaction)
