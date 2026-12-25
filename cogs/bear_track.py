"""
Bear damage tracking. Records, views, and charts bear hunt damage per alliance.
"""
import discord
from discord.ext import commands
from discord import app_commands
import asyncio
import aiohttp
import gc
import importlib.util
import io
import re
import os
import sqlite3
import time
import unicodedata
import logging
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, date, timedelta, timezone
from cogs.attendance import MATPLOTLIB_AVAILABLE
from .pimp_my_bot import theme, safe_edit_message, check_interaction_user, menu_timeout, confirm_timeout
from .permission_handler import PermissionManager, can_edit_upload, editor_mode_label, next_editor_mode
from .alliance_member_edit import (
    ALLIANCE_TAG_RE as _ALLIANCE_TAG_RE, is_placeholder_name, new_member_name_input,
    unknown_fid_refusal,
)
from .alliance_api_sync import look_up_new_member, store_new_member
from .bot_level_mapping import format_furnace_level
import numpy as np

logger = logging.getLogger('bot')

try:
    from PIL import Image
    PIL_AVAILABLE = True
except ImportError:
    Image = None
    PIL_AVAILABLE = False

try:
    from rapidfuzz import process as _rf_process, fuzz as _rf_fuzz, utils as _rf_utils
    RAPIDFUZZ_AVAILABLE = True
except ImportError:
    _rf_process = None
    _rf_fuzz = None
    _rf_utils = None
    RAPIDFUZZ_AVAILABLE = False
    logger.warning("rapidfuzz not installed — player-name resolution will fall back to manual entry only.")

from . import onnx_lifecycle

# RapidOCR setup. Engines are lazy-loaded per language via onnx_lifecycle and
# unloaded ~2 min after the last bear session finalises.
OCR_AVAILABLE = False
OCR_IMPORT_ERROR = None  # real reason OCR is off (e.g. missing libGL.so.1), for admin diagnostics

# Above ~1800px ONNXRuntime hits 'bad allocation' on the 2nd-3rd image. The
# inference arena scales with image area, so low-memory boxes shrink further to
# fit alongside the captcha model in ~512 MB.
MAX_OCR_DIM = 1280 if onnx_lifecycle.LOW_MEM_MODE else 1600

# onnxruntime threads per engine. -1 (its default) grabs one thread per core the
# host reports; small VPS plans over-report cores, so it spawns too many threads
# and OOMs / pegs CPU at 100%. 1 keeps low-RAM boxes alive; raise it for speed.
OCR_NUM_THREADS = 1

# Low-memory boxes are usually CPU-throttled too. Pause this long after each OCR
# pass so the event loop can send Discord heartbeats and breathe between the
# CPU-heavy passes (e.g. a multi-language fallback run), instead of starving them.
_LOW_MEM_OCR_PAUSE = 1.0

DEFAULT_OCR_LANG = "en"

# External OCR service. The bot can POST screenshots to a shared OCR box instead
# of running engines locally (any remote failure falls back to local for that
# image). The URL resolves as: bot config (UI modal) > OCR_REMOTE_URL env > local.
# OCR_REMOTE_URL_DEFAULT is the free shared service, offered as the modal's
# pre-filled suggestion.
OCR_REMOTE_URL_DEFAULT = "https://ocr.whiteout-bot.com"
OCR_REMOTE_URL_ENV = os.environ.get("OCR_REMOTE_URL", "").strip().rstrip("/")
# Shared key (X-API-Key), baked in like the gift-code API key; OCR_REMOTE_TOKEN
# env overrides it for a private instance.
OCR_REMOTE_TOKEN = os.environ.get("OCR_REMOTE_TOKEN", "").strip() or "wos_ks_ocr_shared_key"
try:
    OCR_REMOTE_TIMEOUT = float(os.environ.get("OCR_REMOTE_TIMEOUT", "60"))
except ValueError:
    OCR_REMOTE_TIMEOUT = 60.0

_SETTINGS_DB = "db/settings.sqlite"
_remote_ocr_cache = (0.0, None)  # (monotonic expiry, URL string | "" | None)


def remote_ocr_setting():
    """Cached UI value for the external OCR URL: a URL string, '' (explicitly
    disabled), or None (not configured -> defer to env)."""
    global _remote_ocr_cache
    now = time.monotonic()
    exp, val = _remote_ocr_cache
    if now < exp:
        return val
    val = None
    try:
        with sqlite3.connect(_SETTINGS_DB, timeout=30.0) as conn:
            row = conn.execute(
                "SELECT setting_value FROM bot_global_settings WHERE setting_key=?",
                ("remote_ocr_url",),
            ).fetchone()
            if row:
                val = row[0]
    except Exception:
        val = None
    _remote_ocr_cache = (now + 10.0, val)
    return val


def remote_ocr_url():
    """External OCR base URL to use, or None for local OCR.
    Precedence: bot config (UI modal) > OCR_REMOTE_URL env > local."""
    val = remote_ocr_setting()
    if val is not None:
        return val or None  # '' = disabled (local); otherwise the configured URL
    return OCR_REMOTE_URL_ENV or None


def invalidate_remote_ocr_cache():
    """Drop the cached value so a UI change takes effect immediately."""
    global _remote_ocr_cache
    _remote_ocr_cache = (0.0, None)

if PIL_AVAILABLE:
    try:
        from rapidocr import RapidOCR, LangRec
        # rapidocr doesn't declare onnxruntime as a dep and only imports it when an
        # engine is built, so check now rather than failing on the first screenshot.
        if importlib.util.find_spec("onnxruntime") is None:
            raise ImportError("onnxruntime is not installed (RapidOCR's inference backend)")
        try:
            from rapidocr.utils.download_file import DownloadFile
            DownloadFile.check_is_atty = staticmethod(lambda: False)
        except Exception:
            pass
        OCR_AVAILABLE = True
        logger.info("Bear track OCR ready (engines load on demand per language).")
    except Exception as e:
        # log the real cause (e.g. OpenCV's missing libGL.so.1), not "not installed"
        OCR_IMPORT_ERROR = f"{type(e).__name__}: {e}"
        logger.warning(f"OCR disabled — could not import rapidocr: {OCR_IMPORT_ERROR}")
        print(f"[WARNING] OCR disabled — could not import rapidocr: {OCR_IMPORT_ERROR}")
    except Exception as e:
        logger.error(f"Failed to initialize RapidOCR: {e}")
        print(f"[ERROR] Failed to initialize RapidOCR: {e}")

os.makedirs("db", exist_ok=True)

BEAR_DB_PATH = "db/bear_data.sqlite"


def _ensure_bear_hunts_event_time(conn):
    """Idempotently add the optional event_time column to bear_hunts."""
    cols = [r[1] for r in conn.execute("PRAGMA table_info(bear_hunts)")]
    if "event_time" not in cols:
        conn.execute("ALTER TABLE bear_hunts ADD COLUMN event_time TEXT")
        conn.commit()


def init_bear_database():
    """Initialize bear_hunts + bear_player_damage tables."""
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_hunts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                alliance_id INTEGER NOT NULL,
                date TEXT NOT NULL,
                hunting_trap INTEGER NOT NULL,
                rallies INTEGER,
                total_damage INTEGER,
                UNIQUE (alliance_id, date, hunting_trap)
            )
        """)
        _ensure_bear_hunts_event_time(conn)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_player_damage (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                hunt_id INTEGER NOT NULL REFERENCES bear_hunts(id) ON DELETE CASCADE,
                fid INTEGER,
                raw_name TEXT,
                resolved_nickname TEXT,
                damage INTEGER NOT NULL,
                rank INTEGER,
                match_score INTEGER
            )
        """)
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_bpd_fid ON bear_player_damage(fid)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_bpd_hunt ON bear_player_damage(hunt_id)")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_ocr_lang_stats (
                alliance_id INTEGER NOT NULL,
                lang        TEXT    NOT NULL,
                role        TEXT    NOT NULL,
                runs        INTEGER NOT NULL DEFAULT 0,
                rows_filled INTEGER NOT NULL DEFAULT 0,
                last_run_at TEXT,
                PRIMARY KEY (alliance_id, lang, role)
            )
        """)
        # Learned OCR→player aliases: maps the normalized OCR text of a name the
        # bot can't read (decorated/homoglyph gamertags) to the player it belongs to,
        # so an admin only has to resolve it once.
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_name_alias (
                alliance_id INTEGER NOT NULL,
                ocr_key     TEXT    NOT NULL,
                fid         INTEGER NOT NULL,
                raw_name    TEXT,
                updated_at  TEXT,
                PRIMARY KEY (alliance_id, ocr_key)
            )
        """)
        # Optional farm/academy alliance whose roster is a fallback match pool for
        # the main alliance's bear OCR (farm-time trap accounts roll up to main).
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS bear_farm_link (
                main_alliance_id INTEGER PRIMARY KEY,
                farm_alliance_id INTEGER NOT NULL
            )
        """)
        conn.commit()


init_bear_database()


def alliance_trap_slots(alliance_id: int) -> list[int]:
    """Distinct trap slots that have saved hunts for this alliance, ascending."""
    if not alliance_id:
        return []
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn:
        rows = conn.execute(
            "SELECT DISTINCT hunting_trap FROM bear_hunts WHERE alliance_id=? ORDER BY hunting_trap",
            (alliance_id,),
        ).fetchall()
    return [r[0] for r in rows]


def player_trap_slots(alliance_id: int, fid: int) -> list[int]:
    """Distinct trap slots this player has damage rows in, ascending."""
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn:
        rows = conn.execute(
            "SELECT DISTINCT h.hunting_trap FROM bear_hunts h "
            "JOIN bear_player_damage bpd ON bpd.hunt_id=h.id "
            "WHERE h.alliance_id=? AND bpd.fid=? ORDER BY h.hunting_trap",
            (alliance_id, fid),
        ).fetchall()
    return [r[0] for r in rows]


def get_farm_link(main_alliance_id: int) -> int | None:
    """The farm alliance linked to this main alliance for bear matching, or None.
    A dangling link (farm since deleted) simply yields an empty fallback roster."""
    if not main_alliance_id:
        return None
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn:
        row = conn.execute(
            "SELECT farm_alliance_id FROM bear_farm_link WHERE main_alliance_id=?",
            (main_alliance_id,),
        ).fetchone()
    return row[0] if row else None


def set_farm_link(main_alliance_id: int, farm_alliance_id: int) -> None:
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn, conn:
        conn.execute(
            "INSERT INTO bear_farm_link (main_alliance_id, farm_alliance_id) VALUES (?, ?) "
            "ON CONFLICT(main_alliance_id) DO UPDATE SET farm_alliance_id=excluded.farm_alliance_id",
            (main_alliance_id, farm_alliance_id),
        )


def clear_farm_link(main_alliance_id: int) -> None:
    with closing(sqlite3.connect(BEAR_DB_PATH, timeout=30.0)) as conn, conn:
        conn.execute("DELETE FROM bear_farm_link WHERE main_alliance_id=?", (main_alliance_id,))


_OCR_DIGIT_MAP = {
    'O': '0', 'o': '0', 'Q': '0',
    'I': '1', 'l': '1', '|': '1', '!': '1',
    'Z': '2',
    'S': '5',
    'B': '8',
    'g': '9',
}

_OCR_DIGIT_RUN = re.compile(
    rf"[\d,\.{re.escape(''.join(_OCR_DIGIT_MAP.keys()))}]{{3,}}"
)

# Chinese OCR sometimes emits full-width punctuation inside number runs.
_FULLWIDTH_PUNCT = str.maketrans({
    '，': ',', '．': '.', '：': ':', '；': ';',
})

# Korean OCR omits thousand separators; reinsert them on 9-12 digit runs
# (damage range; sidesteps 8-digit FIDs and date/time fragments).
_BARE_DAMAGE_RUN_RE = re.compile(r'(?<!\d)(\d{9,12})(?!\d)')


def _rejoin_spaced_thousands(m) -> str:
    s = m.group(0)
    sep = ',' if ',' in s else '.'
    return re.sub(r'[ \t]+', sep, s)


def repair_ocr_digits(text: str) -> str:
    text = text.translate(_FULLWIDTH_PUNCT)
    # OCR often reads a thousands separator as a space ('663,240 667'), which
    # truncates the value ~1000x at parse. Rejoin trailing 3-digit groups onto a
    # number that already has a real separator (so a leading rank isn't merged);
    # same-line only so a value never absorbs the next row.
    text = _SPACED_THOUSANDS_RE.sub(_rejoin_spaced_thousands, text)
    text = _BARE_DAMAGE_RUN_RE.sub(lambda m: f'{int(m.group(1)):,}', text)
    def _fix(match):
        run = match.group(0)
        digits = sum(c.isdigit() for c in run)
        if digits == 0 or (len(run) >= 6 and digits <= 1):
            return run
        return ''.join(_OCR_DIGIT_MAP.get(c, c) for c in run)
    return _OCR_DIGIT_RUN.sub(_fix, text)


_FORMATTED_NUMBER_RE = re.compile(r'\d{1,3}(?:[,\.]\d{3})+')
# A grouped number whose later separators OCR'd as spaces: '663,240 667'.
_SPACED_THOUSANDS_RE = re.compile(r'\d{1,3}(?:[,\.]\d{3})+(?:[ \t]+\d{3})+(?!\d)')
# Two capture groups: digit-at-end (`[Hunting Trap 1]`) or digit-at-start
# (Arabic visual-order: `[1 فخ الصيد]` → OCR `[1 ...]`).
_BRACKETED_TRAP_RE = re.compile(r'\[(?:[^\]\d][^\]]*?(\d+)|(\d+)[^\]]*?)\]')
# Headerless fallback for engines that drop `[`/`]` (japan, chinese_cht).
# Single digit only — keeps merged-rank junk like `狩獵陷阱21` from matching.
_HEADERLESS_TRAP_RE = re.compile(
    r'(?:Hunting\s*Trap|狩獵陷阱|狩猎陷阱|同盟罠|사냥\s*함정|사냥함정|Охота)\s*(\d)',
    re.IGNORECASE,
)
# Backup summary marker for when OCR ate the brackets (no `]` to rfind on).
_PERSONAL_REWARDS_RE = re.compile(
    r'Personal\s+Damage\s+Rewards|個人ダメージ報酬|个人伤害奖励|個人傷害獎勵|개인\s*피해\s*보상',
    re.IGNORECASE,
)
# Localized "Rallies: N" markers — preferred extraction when present.
_RALLIES_MARKER_RE = re.compile(
    r'(?:Rallies|Rally|集結回数|集結次數|集结次数|집결\s*횟수|الحشود|Сборы)'
    r'\s*[:：]?\s*(\d+)',
    re.IGNORECASE,
)
_BARE_SMALL_INT_RE = re.compile(r'(?<![\d,\.])\b\d{1,3}\b(?![\d,\.])')
# Ranking-page title, e.g. "Trap 2 Damage Rewards".
_REWARDS_TRAP_RE = re.compile(r'Trap\s*(\d)\s*Damage', re.IGNORECASE)
# Trailing "Damage Points" label (\s* also catches a glued "DamagePoints").
_ROW_LABEL_SUFFIX_RE = re.compile(r'(?i)\s*(?:damage\s*points|damage|points)\s*:?\s*$')
# Leading <=3-char tokens (a bracket-less alliance tag or label leak) before a real 4+ char name.
_LEADING_SHORT_TOKEN_RE = re.compile(r'^(?:\S{1,3}\s+)+(?=\S{4,})')
_HUNT_DATE_RE = re.compile(r'\b(\d{4})-(\d{2})-(\d{2})')
_EXPIRES_MARKER_RE = re.compile(
    r'Expire[sd]?|期限|有効期限|만료|تنتهي|Истекает',
    re.IGNORECASE,
)


def is_readable_name(name: str) -> bool:
    """3+ letters, or one 3+ char letters-and-digits token such as `6m3`."""
    return sum(c.isalpha() for c in name) >= 3 or any(
        sum(c.isalnum() for c in token) >= 3 and any(c.isalpha() for c in token)
        for token in name.split())


def extract_hunt_date(text: str) -> str | None:
    """Earliest valid YYYY-MM-DD that appears before any expiry marker.
    Returns None when only expiry-side dates exist."""
    expiry = _EXPIRES_MARKER_RE.search(text)
    scan_text = text[:expiry.start()] if expiry else text
    dates = []
    for y, m, d in _HUNT_DATE_RE.findall(scan_text):
        try:
            yi, mi, di = int(y), int(m), int(d)
        except ValueError:
            continue
        if 2020 <= yi <= 2099 and 1 <= mi <= 12 and 1 <= di <= 31:
            dates.append((yi, mi, di))
    if not dates:
        return None
    yi, mi, di = min(dates)
    return f"{yi:04d}-{mi:02d}-{di:02d}"


def extract_bear_hunt_stats(text: str):
    """Returns (hunting_trap_str, rallies_str, total_damage_int)."""
    # Ranking-page title first: won't match a "[Hunting Trap 1]" header.
    title_match = _REWARDS_TRAP_RE.search(text)
    trap_match = _BRACKETED_TRAP_RE.search(text)
    if title_match:
        hunting_trap = title_match.group(1)
    elif trap_match:
        hunting_trap = trap_match.group(1) or trap_match.group(2)
    else:
        m = _HEADERLESS_TRAP_RE.search(text)
        hunting_trap = m.group(1) if m else ""

    # Ranking pages have no alliance-total/rallies line — don't let max() take
    # the top player's damage as the total.
    if len(_ALLIANCE_TAG_RE.findall(text)) >= 3:
        return hunting_trap, "", 0

    # Total damage dwarfs any per-player damage, so max() works.
    number_runs = list(_FORMATTED_NUMBER_RE.finditer(text))
    if number_runs:
        total_damage = max(int(re.sub(r'[^\d]', '', m.group(0))) for m in number_runs)
    else:
        total_damage = 0

    marker = _RALLIES_MARKER_RE.search(text)
    if marker and marker.group(1) != "0":
        rallies = marker.group(1)
    else:
        pre_damage = text[:number_runs[0].start()] if number_runs else text
        candidates = [
            c for c in _BARE_SMALL_INT_RE.findall(pre_damage)
            if len(c) >= 2 and int(c) > 0
        ]
        rallies = candidates[-1] if candidates else ""

    return hunting_trap, rallies, total_damage


def find_ranking_section_start(text: str):
    """Index where the rank list starts, or None when the image is a
    summary (no rank list to parse — caller must skip row extraction)."""
    ranking_kw = re.search(r'(?i)\b(?:damage\s+ranking|ranking)\b', text)
    # Ranking pages carry a tag per row, breaking the "after the last ]"
    # heuristic. Fallback engines often drop the brackets, so also detect the
    # page by its "Damage Ranking" title and start at the ranking header.
    if ranking_kw and (len(_ALLIANCE_TAG_RE.findall(text)) >= 3 or _REWARDS_TRAP_RE.search(text)):
        return ranking_kw.end()
    last_bracket = text.rfind(']')
    if last_bracket != -1:
        tail = text[last_bracket + 1:]
        if len(_FORMATTED_NUMBER_RE.findall(tail)) >= 3:
            return last_bracket + 1
        return None
    # A personal-rewards-only summary has no list; a ranking page shows that tab
    # label too, so only skip when no ranking list is present.
    if _PERSONAL_REWARDS_RE.search(text) and not ranking_kw:
        return None
    if ranking_kw:
        return ranking_kw.end()
    return 0


def _leading_rank(chunk: str):
    """The bare 1-2 digit rank badge at the start of a row chunk, or None."""
    m = re.match(r'\s*(\d{1,2})(?!\d)', chunk)
    return int(m.group(1)) if m else None


def parse_player_rows(text: str, after_pos: int = None):
    """Parse the damage-ranking section into [(name, damage, rank), ...].
    Names keep OCR noise — fuzzy resolution happens in the UI layer."""
    if after_pos is None:
        after_pos = find_ranking_section_start(text)
    if after_pos is None:
        return []
    tail = text[after_pos:]
    matches = list(_FORMATTED_NUMBER_RE.finditer(tail))
    if not matches:
        return []

    chunks, damages = [], []
    prev_end = 0
    for m in matches:
        chunks.append(tail[prev_end:m.start()])
        damages.append(int(re.sub(r'[^\d]', '', m.group(0))))
        prev_end = m.end()

    # Drop the "[Hunting Trap N]" section header from the first chunk.
    chunks[0] = re.sub(r'^.*\][^A-Za-z]*', '', chunks[0], count=1)
    # Strip the "Damage Points" suffix; \s* also catches a glued "DamagePoints".
    for i, c in enumerate(chunks):
        chunks[i] = _ROW_LABEL_SUFFIX_RE.sub('', c).rstrip()

    # Strip the per-row alliance tag so rows aren't dropped by the bracket filter.
    for i, c in enumerate(chunks):
        c = _ALLIANCE_TAG_RE.sub(' ', c)
        # Fallback OCR garbles the ']' into a letter, gluing the 3-char tag onto a
        # non-Latin name ("[CATI旭東興業"). Strip [ + 3 tag chars + the garbled ].
        c = re.sub(r'^\s*\[[A-Za-z0-9]{3}[A-Za-z]?(?=[^\x00-\x7F])', '', c)
        chunks[i] = c

    # Ranking panels pin the viewer's own row at the bottom out of rank order;
    # drop it when its rank confirms the break (unreadable rank stays).
    is_ranking = len(_ALLIANCE_TAG_RE.findall(text)) >= 3 or bool(_REWARDS_TRAP_RE.search(text))
    if is_ranking and len(chunks) >= 2:
        last_rank, prev_rank = _leading_rank(chunks[-1]), _leading_rank(chunks[-2])
        if last_rank is not None and prev_rank is not None and last_rank <= prev_rank:
            chunks.pop()
            damages.pop()

    valid = [i for i, c in enumerate(chunks) if not re.search(r'[.?\[\]]', c)]
    if 0 in valid and len(chunks[0].split()) > 8:
        valid.remove(0)

    for _ in range(4):
        stripped = _strip_common_trailing_token([chunks[i] for i in valid])
        if stripped == [chunks[i] for i in valid]:
            break
        for idx, new_c in zip(valid, stripped):
            chunks[idx] = new_c

    def _name_token_count(c):
        return sum(1 for t in c.split() if not re.fullmatch(r'\d{1,2}', t))

    # On the mail, chunk[0] still carries header words before the first name;
    # trim leading tokens to match the others. Skip on ranking pages, where the
    # tag strip already isolated the name (trimming would eat a multi-word name
    # like "Numb Little Bug" down to its last token).
    if 0 in valid and len(valid) > 1 and not is_ranking:
        other_counts = [_name_token_count(chunks[i]) for i in valid if i != 0]
        target = max(min(c for c in other_counts if c) if any(other_counts) else 1, 1)
        first_tokens = chunks[0].split()
        while _name_token_count(' '.join(first_tokens)) > target:
            first_tokens.pop(0)
        chunks[0] = ' '.join(first_tokens)

    rows = []
    for i in valid:
        chunk = chunks[i]
        rank = None
        rank_m = re.search(r'(?<!\S)(\d{1,2})(?!\S)', chunk)
        if rank_m:
            rank = int(rank_m.group(1))
            chunk = (chunk[:rank_m.start()] + ' ' + chunk[rank_m.end():])
        name = re.sub(r'\s+', ' ', chunk).strip()
        # Strip leading ≤3-char tokens (label leak from previous row's
        # "Damage Points:") when followed by a real 4+ char name.
        name = _LEADING_SHORT_TOKEN_RE.sub('', name)
        if not is_readable_name(name):  # status-bar leak
            name = ''
        rows.append({'name': name, 'damage': damages[i], 'rank': rank})
    return rows


def _better_row(existing, candidate, roster=None) -> bool:
    """Cross-image merge tiebreaker for rows sharing a damage value.
    Order: name presence > roster score > rank info > name length."""
    e_name = existing.get('name') or ''
    c_name = candidate.get('name') or ''
    if not e_name and c_name:
        return True
    if e_name and not c_name:
        return False

    if roster and e_name and c_name:
        e_cands = match_roster(e_name, roster)
        c_cands = match_roster(c_name, roster)
        e_score = e_cands[0][2] if e_cands else 0
        c_score = c_cands[0][2] if c_cands else 0
        if c_score != e_score:
            return c_score > e_score

    if existing.get('rank') is None and candidate.get('rank') is not None:
        return True
    if existing.get('rank') is not None and candidate.get('rank') is None:
        return False

    if e_name and c_name and len(c_name) > len(e_name) + 2:
        return True
    return False


MATCH_AUTO_CONFIRM = 90
MATCH_LIKELY_MIN = 80
MATCH_AMBIGUOUS_DELTA = 5
MATCH_HISTORY_PENALTY = 15  # subtracted from scores for opt-in historical names
MATCH_ALIAS_SCORE = 100      # confidence given to a learned-alias hit (admin-taught)
MATCH_ALIAS_FUZZY_MIN = 92   # min similarity to reuse a stored alias key when OCR drifts

# Logical trap slots. In-game there are only traps 1-2 (all OCR reads 1 or 2);
# slots 3-4 are admin-assigned for extra/farm-time traps.
MAX_TRAPS = 4


# Default initialised above (DEFAULT_OCR_LANG) before RapidOCR import.
OCR_LANGUAGES = [
    ("en",          "Latin only (default — English/French/German/etc, fastest)"),
    ("ch",          "Multilingual (Latin + Simplified Chinese)"),
    ("japan",       "Japanese"),
    ("korean",      "Korean"),
    ("chinese_cht", "Traditional Chinese"),
    ("latin",       "Latin Extended"),
    ("arabic",      "Arabic"),
    ("cyrillic",    "Cyrillic (Russian, etc.)"),
    ("devanagari",  "Devanagari (Hindi, etc.)"),
]
OCR_LANG_CODES = {code for code, _label in OCR_LANGUAGES}
OCR_LANG_LABEL = dict(OCR_LANGUAGES)

# Useful fallback runs per image — skipped/rejected ones don't count.
MAX_FALLBACK_ATTEMPTS = 4
# Serialize OCR on low-mem boxes so two inference spikes can't overlap.
MAX_CONCURRENT_OCR = 1 if onnx_lifecycle.LOW_MEM_MODE else 2

_ocr_semaphore: asyncio.Semaphore | None = None


def _get_ocr_semaphore() -> asyncio.Semaphore:
    # Lazy: no asyncio loop at import time.
    global _ocr_semaphore
    if _ocr_semaphore is None:
        _ocr_semaphore = asyncio.Semaphore(MAX_CONCURRENT_OCR)
    return _ocr_semaphore

# Latin-only recognition models.
_LATIN_ONLY_LANGS = {"en", "latin"}

# Unicode ranges each language's recognition model is supposed to produce.
_LANG_UNICODE_RANGES = {
    "arabic":      [(0x0600, 0x06FF), (0x0750, 0x077F)],
    "cyrillic":    [(0x0400, 0x04FF), (0x0500, 0x052F)],
    "devanagari":  [(0x0900, 0x097F)],
    "japan":       [(0x3040, 0x309F), (0x30A0, 0x30FF), (0x4E00, 0x9FFF)],
    "korean":      [(0xAC00, 0xD7A3), (0x1100, 0x11FF)],
    "chinese_cht": [(0x4E00, 0x9FFF), (0x3400, 0x4DBF)],
}


def _output_matches_lang_script(text: str, lang: str) -> bool:
    """True when `text` has any char in `lang`'s expected Unicode range.
    Latin/`ch` engines aren't filtered (no range to check against)."""
    ranges = _LANG_UNICODE_RANGES.get(lang)
    if not ranges:
        return True
    return any(any(lo <= ord(c) <= hi for lo, hi in ranges) for c in text)


_RTL_RANGES = [(0x0590, 0x08FF), (0xFB1D, 0xFDFF), (0xFE70, 0xFEFF)]
_RTL_LANGS = {"arabic"}


def _has_rtl(text: str) -> bool:
    return any(any(lo <= ord(c) <= hi for lo, hi in _RTL_RANGES) for c in text)


def _extract_script_substrings_with_pos(text: str, lang: str, *, min_script_chars: int = 2) -> list:
    """Like `_extract_script_substrings` but returns `(substring, start_pos)`
    tuples so callers can position-align substrings to row anchors.
    """
    ranges = _LANG_UNICODE_RANGES.get(lang)
    if not ranges:
        return []

    def _in_script(c):
        return any(lo <= ord(c) <= hi for lo, hi in ranges)

    char_class = ''.join(f'\\u{lo:04X}-\\u{hi:04X}' for lo, hi in ranges)
    pattern = re.compile(f'[{char_class}\\s]+', re.UNICODE)
    out, seen = [], set()
    for m in pattern.finditer(text):
        s = m.group(0).strip()
        if not s:
            continue
        if sum(1 for c in s if _in_script(c)) < min_script_chars:
            continue
        if s in seen:
            continue
        seen.add(s)
        out.append((s, m.start()))
    return out


def _reverse_for_rtl(text: str, lang: str) -> str:
    """Arabic OCR emits chars in visual order, reversing the logical order
    relative to API-stored roster nicknames. Reverse the full string to
    recover logical (and word) order so fuzzy match against the roster
    works. Non-RTL languages pass through unchanged.
    """
    if lang in _RTL_LANGS and text:
        return text[::-1]
    return text


try:
    import arabic_reshaper as _arabic_reshaper
    from bidi.algorithm import get_display as _bidi_get_display
    _RESHAPE_AVAILABLE = True
except ImportError:
    _arabic_reshaper = None
    _bidi_get_display = None
    _RESHAPE_AVAILABLE = False
    logger.warning("arabic-reshaper / python-bidi not installed — RTL names will render in logical order.")


def _ltr_line(text) -> str:
    """Prepend LRM so Discord left-aligns lines containing RTL chars."""
    if not text:
        return text or ""
    return "‎" + text if _has_rtl(text) else text


def _isolate_rtl(text: str) -> str:
    """Wrap RTL chars in FSI…PDI so they can't reorder surrounding tokens."""
    if not text or not _has_rtl(text):
        return text or ""
    return f"⁨{text}⁩"


_MPL_SHAPES_RTL: bool | None = None


def _mpl_shapes_rtl(version_str: str) -> bool:
    """matplotlib 3.11+ shapes and reorders RTL text itself (libraqm)."""
    try:
        major, minor = (int(re.match(r"\d+", part).group()) for part in version_str.split(".")[:2])
        return (major, minor) >= (3, 11)
    except Exception:
        return False


def _installed_mpl_shapes_rtl() -> bool:
    global _MPL_SHAPES_RTL
    if _MPL_SHAPES_RTL is None:
        try:
            from importlib.metadata import version
            _MPL_SHAPES_RTL = _mpl_shapes_rtl(version("matplotlib"))
        except Exception:
            _MPL_SHAPES_RTL = False
    return _MPL_SHAPES_RTL


def _reshape_for_chart(text) -> str:
    """Shape Arabic for matplotlib < 3.11, which doesn't run bidi itself; on
    3.11+ pre-shaping would double-process and reverse the text, so pass through.
    Discord uses `_ltr_line` instead — it shapes Arabic natively."""
    if not text:
        return text or ""
    if not _has_rtl(text) or _installed_mpl_shapes_rtl() or not _RESHAPE_AVAILABLE:
        return text
    try:
        return _bidi_get_display(_arabic_reshaper.reshape(text))
    except Exception:
        return text


# Per-language LazyOnnxModel registry. Engines load on demand and unload after
# the configured grace period (set in onnx_lifecycle).
_OCR_MODELS: dict[str, "onnx_lifecycle.LazyOnnxModel"] = {}

# Short labels shown in the Bot Health dashboard. Kept compact so they fit
# in the narrow column-layout fields without wrapping.
_OCR_LANG_DISPLAY = {
    "en": "EN",
    "ch": "CH",
    "japan": "JA",
    "korean": "KO",
    "chinese_cht": "ZH-Hant",
    "latin": "Latin",
    "arabic": "AR",
    "cyrillic": "CY",
    "devanagari": "DV",
}

# Per-language footprint, measured empirically on Windows with onnxruntime.
# `ram` is resident memory growth when the engine is loaded; `disk` is the
# on-disk model size. Both are approximate.
_OCR_LANG_FOOTPRINT_MB = {
    "en":          {"ram": 35, "disk": 7},
    "ch":          {"ram": 28, "disk": 15},
    "japan":       {"ram": 26, "disk": 9},
    "korean":      {"ram": 47, "disk": 23},
    "chinese_cht": {"ram": 33, "disk": 11},
    "latin":       {"ram": 27, "disk": 9},
    "arabic":      {"ram": 31, "disk": 7},
    "cyrillic":    {"ram": 20, "disk": 9},
    "devanagari": {"ram": 30, "disk": 7},
}


def get_ocr_model(lang: str):
    """Return the LazyOnnxModel for `lang`, falling back to the default if the
    code is unknown. Returns None when RapidOCR isn't available at all."""
    if not OCR_AVAILABLE:
        return None
    if lang not in OCR_LANG_CODES:
        lang = DEFAULT_OCR_LANG
    cached = _OCR_MODELS.get(lang)
    if cached is not None:
        return cached

    label = _OCR_LANG_DISPLAY.get(lang, lang)

    def _factory(lang_code=lang):
        return RapidOCR(params={
            "Rec.lang_type": LangRec(lang_code),
            "EngineConfig.onnxruntime.intra_op_num_threads": OCR_NUM_THREADS,
            "EngineConfig.onnxruntime.inter_op_num_threads": OCR_NUM_THREADS,
        })

    model = onnx_lifecycle.get_or_create(
        name=f'bear_track:{lang}',
        display_name=f'Bear Track ({label})',
        factory=_factory,
    )
    _OCR_MODELS[lang] = model
    return model


def _ocr_image_with_engine(image_bytes: bytes, engine) -> str:
    """Sync OCR call against an already-loaded engine. Returns space-joined
    text or "". Pulled out so async callers can dispatch via to_thread."""
    if engine is None or not image_bytes:
        return ""
    with Image.open(io.BytesIO(image_bytes)) as src:
        image = src.convert('RGB')
    try:
        if max(image.size) > MAX_OCR_DIM:
            image.thumbnail((MAX_OCR_DIM, MAX_OCR_DIM), Image.LANCZOS)
        result = engine(np.array(image))
    finally:
        image.close()
    if not result:
        return ""
    if hasattr(result, 'txts') and result.txts:
        return " ".join(result.txts)
    if hasattr(result, '__iter__'):
        texts = [str(item[1]) for item in result
                 if isinstance(item, (list, tuple)) and len(item) >= 2]
        return " ".join(texts) if texts else str(result)
    return str(result)


async def _maybe_breathe():
    """On low-memory (usually CPU-throttled) boxes, yield briefly so the event
    loop can send Discord heartbeats between CPU-heavy OCR passes."""
    if onnx_lifecycle.LOW_MEM_MODE:
        await asyncio.sleep(_LOW_MEM_OCR_PAUSE)


_remote_ocr_session: "aiohttp.ClientSession | None" = None


def _get_remote_session() -> "aiohttp.ClientSession":
    """Lazily create the shared aiohttp session used for external OCR posts."""
    global _remote_ocr_session
    if _remote_ocr_session is None or _remote_ocr_session.closed:
        _remote_ocr_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=OCR_REMOTE_TIMEOUT)
        )
    return _remote_ocr_session


async def close_remote_ocr_session() -> None:
    """Close the shared external-OCR session. Called from the cog's unload."""
    global _remote_ocr_session
    if _remote_ocr_session is not None and not _remote_ocr_session.closed:
        await _remote_ocr_session.close()
    _remote_ocr_session = None


async def _remote_ocr_post(path: str, image_bytes: bytes, lang: str):
    """POST an image to the external OCR service. Returns parsed JSON, or None on
    any failure so the caller falls back to the local engine."""
    base = remote_ocr_url()
    if not base:
        return None
    headers = {"X-API-Key": OCR_REMOTE_TOKEN}
    try:
        form = aiohttp.FormData()
        form.add_field("lang", lang)
        form.add_field("image", image_bytes, filename="image",
                       content_type="application/octet-stream")
        async with _get_remote_session().post(f"{base}{path}", data=form, headers=headers) as resp:
            if resp.status != 200:
                logger.warning(f"External OCR {path} HTTP {resp.status}; using local OCR.")
                return None
            return await resp.json()
    except Exception as e:
        logger.warning(f"External OCR {path} failed ({e}); using local OCR.")
        return None


async def _remote_ocr_text(image_bytes: bytes, lang: str):
    """Remote /ocr -> space-joined text, or None to fall back to local."""
    data = await _remote_ocr_post("/ocr", image_bytes, lang)
    if data is None:
        return None
    text = data.get("text")
    return text if isinstance(text, str) else ""


async def _remote_ocr_boxed(image_bytes: bytes, lang: str):
    """Remote /ocr/boxes -> [(text, box), ...], or None to fall back to local."""
    data = await _remote_ocr_post("/ocr/boxes", image_bytes, lang)
    if data is None:
        return None
    results = data.get("results")
    if not isinstance(results, list):
        return []
    return [(item["text"], item.get("box")) for item in results
            if isinstance(item, dict) and isinstance(item.get("text"), str)]


async def ocr_bytes(image_bytes: bytes, lang: str = DEFAULT_OCR_LANG, *, session=None) -> str:
    """OCR `image_bytes` → space-joined text, or "" on failure.

    If `session` is given, the engine is acquired via the session (warm reuse
    across multiple OCR calls in one bear session). Otherwise this falls back
    to a one-shot acquire/release covered by the lifecycle grace period."""
    if not image_bytes:
        return ""
    if remote_ocr_url():
        remote = await _remote_ocr_text(image_bytes, lang)
        if remote is not None:
            return remote
    if not OCR_AVAILABLE:
        return ""
    model = get_ocr_model(lang)
    if model is None:
        return ""
    if session is not None:
        engine = await session._ensure_engine(lang)
        if engine is None:
            return ""
        result = await asyncio.to_thread(_ocr_image_with_engine, image_bytes, engine)
    else:
        async with model.use() as engine:
            result = await asyncio.to_thread(_ocr_image_with_engine, image_bytes, engine)
    await _maybe_breathe()
    return result


def _ocr_image_with_engine_boxed(image_bytes, engine) -> list:
    """Sync OCR call that preserves bounding boxes. Returns [(text, box), ...]
    where box is a list of 4 [x, y] corner coords. Empty list on failure or
    when the engine returned an unrecognised result format."""
    if engine is None or not image_bytes:
        return []
    with Image.open(io.BytesIO(image_bytes)) as src:
        image = src.convert('RGB')
    try:
        if max(image.size) > MAX_OCR_DIM:
            image.thumbnail((MAX_OCR_DIM, MAX_OCR_DIM), Image.LANCZOS)
        result = engine(np.array(image))
    finally:
        image.close()
    if not result:
        return []
    # Newer RapidOCR returns an object with .txts and .boxes parallel lists.
    if hasattr(result, 'txts') and hasattr(result, 'boxes') and result.txts:
        return list(zip([str(t) for t in result.txts], list(result.boxes)))
    # Older iterable API: (box, text) or (box, text, score) per item.
    if hasattr(result, '__iter__'):
        out = []
        for item in result:
            if isinstance(item, (list, tuple)) and len(item) >= 2:
                out.append((str(item[1]), item[0]))
        return out
    return []


def _box_y_bounds(box):
    """(y_top, y_bottom, y_center, x_left) for a 4-corner box, or None."""
    try:
        pts = list(box)
        if len(pts) < 4:
            return None
        ys = [float(p[1]) for p in pts]
        xs = [float(p[0]) for p in pts]
    except (TypeError, ValueError, IndexError):
        return None
    y_top, y_bottom = min(ys), max(ys)
    return y_top, y_bottom, (y_top + y_bottom) / 2.0, min(xs)


def _boxed_rows(boxed_tokens, y_tol_ratio: float = 0.6):
    """Cluster [(text, box), ...] into rows by Y. Each row:
    {'y_center','y_top','y_bottom','tokens':[(text, x_left), ...]}."""
    items = []
    heights = []
    for text, box in boxed_tokens:
        b = _box_y_bounds(box)
        if b is None or not str(text).strip():
            continue
        y_top, y_bottom, y_center, x_left = b
        items.append((y_center, y_top, y_bottom, x_left, str(text)))
        heights.append(y_bottom - y_top)
    if not items:
        return []
    items.sort(key=lambda it: it[0])  # by y_center
    med_h = sorted(heights)[len(heights) // 2] or 1.0
    band = med_h * y_tol_ratio
    rows = []
    cur = None
    for y_center, y_top, y_bottom, x_left, text in items:
        if cur is not None and abs(y_center - cur["y_center"]) <= band:
            cur["_toks"].append((x_left, text))
            cur["y_top"] = min(cur["y_top"], y_top)
            cur["y_bottom"] = max(cur["y_bottom"], y_bottom)
            # running mean keeps the band centered as tokens accrete
            cur["y_center"] = (cur["y_top"] + cur["y_bottom"]) / 2.0
        else:
            cur = {"y_center": y_center, "y_top": y_top, "y_bottom": y_bottom,
                   "_toks": [(x_left, text)]}
            rows.append(cur)
    for r in rows:
        r["tokens"] = [(t, x) for x, t in sorted(r.pop("_toks"))]
    return rows


def _y_overlap(a, b) -> float:
    """Vertical overlap in pixels between two row dicts (0 if disjoint)."""
    return max(0.0, min(a["y_bottom"], b["y_bottom"]) - max(a["y_top"], b["y_top"]))


def _align_rows_by_y(primary_rows, fallback_rows):
    """Pair each primary row to its best Y-overlapping fallback row (each
    fallback used once). Returns [(p_row, fb_row|None), ...] in primary order."""
    used = set()
    pairs = []
    for p in primary_rows:
        best_i, best_ov = None, 0.0
        for i, f in enumerate(fallback_rows):
            if i in used:
                continue
            ov = _y_overlap(p, f)
            if ov > best_ov:
                best_i, best_ov = i, ov
        if best_i is None:
            pairs.append((p, None))
        else:
            used.add(best_i)
            pairs.append((p, fallback_rows[best_i]))
    return pairs


async def ocr_bytes_with_boxes(image_bytes: bytes, lang: str = DEFAULT_OCR_LANG,
                               *, session=None) -> list:
    """OCR returning [(text, box), ...]. Box is 4 corner coords. Empty list on failure."""
    if not image_bytes:
        return []
    if remote_ocr_url():
        remote = await _remote_ocr_boxed(image_bytes, lang)
        if remote is not None:
            return remote
    if not OCR_AVAILABLE:
        return []
    model = get_ocr_model(lang)
    if model is None:
        return []
    if session is not None:
        engine = await session._ensure_engine(lang)
        if engine is None:
            return []
        result = await asyncio.to_thread(_ocr_image_with_engine_boxed, image_bytes, engine)
    else:
        async with model.use() as engine:
            result = await asyncio.to_thread(_ocr_image_with_engine_boxed, image_bytes, engine)
    await _maybe_breathe()
    return result


async def ocr_rows_with_fallback(image_bytes: bytes, *, primary_lang: str,
                                 fallback_langs, parse, is_unfilled, merge,
                                 session=None, primary_text: str | None = None,
                                 progress_callback=None):
    """Generic primary+fallback OCR loop, shared across OCR features.

    Runs the primary engine, then — only if some parsed rows are still unread —
    retries each fallback-language engine, validating the output is actually in
    that script, de-duping identical passes, reversing RTL, and stopping on the
    budget or once everything's filled. The caller supplies the domain bits:
      parse(text) -> rows ; is_unfilled(row) -> bool ;
      merge(primary_rows, fallback_rows, fb_text, lang) -> mutate primary_rows.
    Returns (primary_rows, primary_text). Bear/attendance plug in their own
    parse/match/merge; the orchestration lives here once.
    """
    # Reuse a primary read the caller already has (Foundry/Canyon does a boxed
    # pass for the scoreboard) so the primary engine isn't run twice per image.
    if progress_callback and primary_text is None:
        await progress_callback('ocr', primary_lang)
    primary_boxed = None
    if primary_text is not None:
        text = primary_text
    else:
        primary_boxed = await ocr_bytes_with_boxes(image_bytes, lang=primary_lang, session=session)
        text = ' '.join(t for t, _b in primary_boxed)
    if not text.strip():
        return [], ""
    repaired = repair_ocr_digits(text)
    logger.info(f"OCR [{primary_lang}]: {repaired!r}")
    rows = parse(repaired)
    fallback_langs = [l for l in (fallback_langs or []) if l and l != primary_lang]
    if not fallback_langs or not any(is_unfilled(r) for r in rows):
        return rows, text

    seen = {repaired}
    attempts = 0
    for fb in fallback_langs:
        if attempts >= MAX_FALLBACK_ATTEMPTS or not any(is_unfilled(r) for r in rows):
            break
        if progress_callback:
            await progress_callback('fallback', fb)
        try:
            fb_boxed = await ocr_bytes_with_boxes(image_bytes, lang=fb, session=session)
            fb_text = ' '.join(t for t, _b in fb_boxed)
        except Exception as e:
            logger.warning(f"OCR fallback {fb} failed: {e}")
            continue
        if not fb_text.strip():
            continue
        fb_repaired = repair_ocr_digits(fb_text)
        if fb_repaired in seen:
            continue
        seen.add(fb_repaired)
        if not _output_matches_lang_script(fb_repaired, fb):
            logger.info(f"OCR fallback [{fb}] rejected: no {fb}-script chars")
            continue
        attempts += 1
        logger.info(f"OCR fallback [{fb}]: {fb_repaired!r}")
        fb_rows = parse(fb_repaired)
        if fb in _RTL_LANGS:
            for fr in fb_rows:
                if fr.get("name"):
                    fr["name"] = _reverse_for_rtl(fr["name"], fb)
        merge(rows, fb_rows, fb_repaired, fb, primary_boxed=primary_boxed, fb_boxed=fb_boxed)
    return rows, text


def detect_fallback_langs(names, *, primary: str = "en") -> list[str]:
    """Derive the OCR fallback engines an alliance needs from its member names.
    A member's screenshot name is their synced in-game name, so the roster's
    scripts predict exactly which non-Latin engines OCR will need. Greek and
    plain Latin need nothing (homoglyph folding handles decorated Latin)."""
    needed: set[str] = set()
    has_kana = has_hangul = has_han = False
    for name in names:
        for ch in name or "":
            cp = ord(ch)
            if 0x0400 <= cp <= 0x052F:
                needed.add("cyrillic")
            elif 0x0600 <= cp <= 0x077F:
                needed.add("arabic")
            elif 0x0900 <= cp <= 0x097F:
                needed.add("devanagari")
            elif 0xAC00 <= cp <= 0xD7A3 or 0x1100 <= cp <= 0x11FF:
                has_hangul = True
            elif 0x3040 <= cp <= 0x30FF:
                has_kana = True
            elif 0x4E00 <= cp <= 0x9FFF or 0x3400 <= cp <= 0x4DBF:
                has_han = True
    if has_hangul:
        needed.add("korean")
    if has_kana:
        needed.add("japan")        # japan engine covers kana + han
    elif has_han:
        needed.add("ch")           # han-only → Simplified (+Latin); cht is a manual override
    needed.discard(primary)
    return sorted(needed)


def auto_managed_fallbacks(alliance_id, names, *, primary: str = "en",
                           db_path: str = "db/alliance.sqlite") -> list[str]:
    """Auto-manage on → derive fallback langs from member names, persisting them
    when the set changes (so the UI/dashboard stay accurate without writing every
    upload). Auto-manage off → the admin's manual fallbacks, untouched. Shared by
    bear + attendance so an alliance's languages are managed in one place."""
    try:
        with sqlite3.connect(db_path, timeout=30.0) as conn:
            row = conn.execute(
                "SELECT bear_ocr_auto_manage, bear_ocr_fallback_langs "
                "FROM alliancesettings WHERE alliance_id = ?", (alliance_id,)).fetchone()
            if not row:
                return []
            auto_manage = row[0] if row[0] is not None else 1
            stored = [c.strip() for c in (row[1] or "").split(",")
                      if c.strip() in OCR_LANG_CODES and c.strip() != primary]
            if not auto_manage:
                return stored
            detected = detect_fallback_langs(names, primary=primary)
            if set(detected) != set(stored):
                conn.execute(
                    "UPDATE alliancesettings SET bear_ocr_fallback_langs = ? "
                    "WHERE alliance_id = ?", (",".join(detected), alliance_id))
                conn.commit()
            return detected
    except Exception as e:
        logger.warning(f"auto_managed_fallbacks failed (alliance {alliance_id}): {e}")
        return []


_SCRIPT_TAGS = (
    ('LATIN',       'latin'),
    ('ARABIC',      'arabic'),
    ('HEBREW',      'arabic'),
    ('CJK',         'cjk'),
    ('HIRAGANA',    'cjk'),
    ('KATAKANA',    'cjk'),
    ('HANGUL',      'cjk'),
    ('CYRILLIC',    'cyrillic'),
    ('GREEK',       'greek'),
    ('DEVANAGARI',  'devanagari'),
    ('THAI',        'thai'),
)


def _script_of(c: str) -> str | None:
    if not c.isalpha():
        return None
    if ord(c) < 0x80:
        return 'latin'
    name = unicodedata.name(c, '')
    for marker, tag in _SCRIPT_TAGS:
        if marker in name:
            return tag
    return 'other'


def _strip_minority_script(name: str, threshold: float = 0.85) -> str:
    """Drop alpha chars from non-dominant scripts when one script holds
    ≥threshold of the alpha mass. Preserves names that are pure or
    legitimately mixed."""
    if not name:
        return name
    counts: dict[str, int] = {}
    for c in name:
        s = _script_of(c)
        if s and s != 'other':
            counts[s] = counts.get(s, 0) + 1
    if len(counts) < 2:
        return name
    total = sum(counts.values())
    dom = max(counts, key=counts.get)
    if counts[dom] / total < threshold:
        return name
    return ''.join(c for c in name if _script_of(c) in (None, dom, 'other'))


# Homoglyph folding. Decorated gamertags swap Latin letters for Greek/Cyrillic
# lookalikes (ROγAL, ĎƐΔΗ). NFKD already handles accents/superscripts/fullwidth;
# this table covers cross-script lookalikes NFKD leaves alone. Comparison only —
# never shown to users.
_CONFUSABLES = {
    # Greek → Latin
    'Α': 'A', 'Β': 'B', 'Ε': 'E', 'Ζ': 'Z', 'Η': 'H', 'Ι': 'I', 'Κ': 'K',
    'Μ': 'M', 'Ν': 'N', 'Ο': 'O', 'Ρ': 'P', 'Τ': 'T', 'Υ': 'Y', 'Χ': 'X',
    'Δ': 'A', 'Θ': 'O', 'Φ': 'O', 'Ɛ': 'E',
    'α': 'a', 'β': 'b', 'γ': 'y', 'ε': 'e', 'ζ': 'z', 'η': 'n', 'ι': 'i',
    'κ': 'k', 'μ': 'u', 'ν': 'v', 'ο': 'o', 'π': 'n', 'ρ': 'p', 'σ': 'o',
    'τ': 't', 'υ': 'u', 'χ': 'x',
    # Cyrillic → Latin
    'А': 'A', 'В': 'B', 'Е': 'E', 'Ѕ': 'S', 'І': 'I', 'Ј': 'J', 'К': 'K',
    'М': 'M', 'Н': 'H', 'О': 'O', 'Р': 'P', 'С': 'C', 'Т': 'T', 'У': 'Y',
    'Ү': 'Y', 'Х': 'X', 'Ԛ': 'Q', 'Ԝ': 'W',
    'а': 'a', 'в': 'b', 'е': 'e', 'к': 'k', 'м': 'm', 'н': 'h', 'о': 'o',
    'р': 'p', 'с': 'c', 'т': 't', 'у': 'y', 'х': 'x', 'ѕ': 's', 'і': 'i',
    'ј': 'j',
}
_CONFUSABLE_TABLE = {ord(k): v for k, v in _CONFUSABLES.items()}


def _skeleton(s: str) -> str:
    """Fold a name to a Latin-ish skeleton: decompose (NFKD), drop combining
    marks, then map Greek/Cyrillic lookalikes to Latin. For matching only."""
    if not s:
        return s or ""
    decomposed = unicodedata.normalize('NFKD', s)
    no_marks = ''.join(c for c in decomposed if not unicodedata.combining(c))
    return no_marks.translate(_CONFUSABLE_TABLE)


def _fold(s: str) -> str:
    """Canonical comparison/alias-key form: skeleton, lowercased, alnum-only,
    whitespace-collapsed. Doubles as the fuzzy-match processor and the alias key."""
    sk = _skeleton(s or "")
    if RAPIDFUZZ_AVAILABLE:
        return _rf_utils.default_process(sk)
    return re.sub(r'[^a-z0-9]+', ' ', sk.lower()).strip()


def _name_at_date(changes, date_str, current_nick):
    """The name a player had on `date_str`, from their ascending
    (old, new, change_date) history. Falls back to current_nick."""
    if not changes:
        return current_nick
    d = (date_str or "")[:10]
    active = None
    for _old_n, new_n, change_date in changes:
        if (change_date or "")[:10] <= d:
            active = new_n  # name became new_n at/before the date
        else:
            break
    if active is not None:
        return active
    return changes[0][0] or current_nick  # all changes after date → earliest old name


def _roster_parts(entry):
    """A roster entry as (fid, match_name, penalty, display). Accepts the plain
    (fid, nick) 2-tuple or the date-aware (fid, match_name, penalty, display)."""
    fid, match_name = entry[0], entry[1]
    penalty = entry[2] if len(entry) > 2 else 0
    display = entry[3] if len(entry) > 3 else entry[1]
    return fid, match_name, penalty, display


def match_roster(detected_name: str, roster):
    """Top fuzzy matches as [(fid, display_nick, score_0_100), ...], best per fid.

    Roster entries are `(fid, name)` or `(fid, match_name, penalty, display)`;
    the 4-tuple matches against `match_name`, subtracts `penalty`, and returns
    `display` — so historical/date-aware aliases can participate without
    outranking current names. Names with fewer than 3 alpha chars require
    case-insensitive exact equality (else WRatio's partial-ratio lets "G" hit
    100% on anything).
    """
    if not detected_name or not roster or not RAPIDFUZZ_AVAILABLE:
        return []

    best: dict = {}
    if sum(c.isalpha() for c in detected_name) < 3:
        normalized = _fold(detected_name)
        for entry in roster:
            fid, match_name, penalty, display = _roster_parts(entry)
            if _fold(match_name or '') == normalized:
                score = 100 - penalty
                if fid not in best or score > best[fid][2]:
                    best[fid] = (fid, display, score)
        return sorted(best.values(), key=lambda c: -c[2])[:5]

    cleaned = _strip_minority_script(detected_name)
    names = [(_roster_parts(e)[1] or "") for e in roster]
    results = _rf_process.extract(
        cleaned, names,
        scorer=_rf_fuzz.WRatio,
        processor=_fold,
        limit=None, score_cutoff=MATCH_LIKELY_MIN,
    )
    detected_fold = _fold(detected_name)
    for _match_str, score, idx in results:
        fid, match_name, penalty, display = _roster_parts(roster[idx])
        # A 1-2 char roster nickname needs exact equality to match
        if sum(c.isalpha() for c in (match_name or '')) < 3 and _fold(match_name or '') != detected_fold:
            continue
        adj = int(score) - penalty
        if adj < MATCH_LIKELY_MIN:
            continue
        if fid not in best or adj > best[fid][2]:
            best[fid] = (fid, display, adj)
    return sorted(best.values(), key=lambda c: -c[2])[:5]


def classify_match(candidates):
    """Given the output of match_roster, return a status tag for the row.

    'auto'      — best score ≥ AUTO_CONFIRM and not ambiguous
    'likely'    — best score ≥ LIKELY_MIN but below AUTO_CONFIRM
    'ambiguous' — two or more candidates within AMBIGUOUS_DELTA points
    'none'      — no candidates above LIKELY_MIN
    """
    if not candidates:
        return 'none'
    best = candidates[0][2]
    if len(candidates) > 1 and best - candidates[1][2] < MATCH_AMBIGUOUS_DELTA:
        return 'ambiguous'
    return 'auto' if best >= MATCH_AUTO_CONFIRM else 'likely'


def name_match_score(name: str, roster) -> int:
    """Best fuzzy-match score 0-100. Empty name → 0; empty roster → 100."""
    if not name:
        return 0
    if not roster:
        return 100
    cands = match_roster(name, roster)
    return cands[0][2] if cands else 0


def is_row_unfilled(row, roster) -> bool:
    """True when no roster fuzzy-match >= MATCH_LIKELY_MIN."""
    return name_match_score(row.get('name') or '', roster) < MATCH_LIKELY_MIN


def learn_alias(alliance_id, raw_name, fid) -> None:
    """Remember that this alliance's OCR text `raw_name` resolves to `fid`, so a
    decorated name only has to be matched by hand once. No-op for blank/short keys."""
    if not alliance_id or not fid or not raw_name:
        return
    key = _fold(raw_name)
    if len(key) < 2:  # too little signal to key on reliably
        return
    try:
        with sqlite3.connect(BEAR_DB_PATH, timeout=30.0) as conn:
            conn.execute("""
                INSERT INTO bear_name_alias (alliance_id, ocr_key, fid, raw_name, updated_at)
                VALUES (?, ?, ?, ?, datetime('now'))
                ON CONFLICT(alliance_id, ocr_key) DO UPDATE SET
                    fid = excluded.fid,
                    raw_name = excluded.raw_name,
                    updated_at = excluded.updated_at
            """, (int(alliance_id), key, int(fid), raw_name))
    except Exception as e:
        logger.warning(f"Bear OCR: could not learn alias for {raw_name!r}: {e}")


def alias_lookup(alliance_id, detected_name, roster):
    """A learned alias for `detected_name` → (fid, display), or None.
    Exact key first, then a fuzzy pass over this alliance's keys (OCR can drift
    slightly between screenshots). Only returns members still on the roster."""
    if not alliance_id or not detected_name:
        return None
    key = _fold(detected_name)
    if len(key) < 2:
        return None
    roster_fids = {e[0]: e[-1] for e in roster}
    try:
        with sqlite3.connect(BEAR_DB_PATH, timeout=30.0) as conn:
            rows = conn.execute(
                "SELECT ocr_key, fid FROM bear_name_alias WHERE alliance_id = ?",
                (int(alliance_id),)).fetchall()
    except Exception as e:
        logger.warning(f"Bear OCR: alias lookup failed: {e}")
        return None
    for ocr_key, fid in rows:
        if ocr_key == key and fid in roster_fids:
            return fid, roster_fids[fid]
    if RAPIDFUZZ_AVAILABLE and rows:
        keys = [r[0] for r in rows]
        m = _rf_process.extractOne(
            key, keys, scorer=_rf_fuzz.WRatio, score_cutoff=MATCH_ALIAS_FUZZY_MIN)
        if m:
            fid = rows[m[2]][1]
            if fid in roster_fids:
                return fid, roster_fids[fid]
    return None


def resolve_against_roster(detected_name, roster, alliance_id=None):
    """match_roster, plus a learned-alias fallback. A strong unique direct match
    always wins (collision guard); the alias only fills in when the read alone
    isn't confident. Returns match_roster-shaped candidates."""
    candidates = match_roster(detected_name, roster)
    if alliance_id is None or classify_match(candidates) == 'auto':
        return candidates
    alias = alias_lookup(alliance_id, detected_name, roster)
    if not alias:
        return candidates
    fid, display = alias
    return [(fid, display, MATCH_ALIAS_SCORE)]


def record_ocr_lang_run(alliance_id: int, lang: str, role: str,
                        rows_filled: int) -> None:
    """Bump the (alliance, lang, role) effectiveness counter."""
    if not alliance_id or not lang:
        return
    try:
        with sqlite3.connect(BEAR_DB_PATH, timeout=30.0) as conn:
            conn.execute("""
                INSERT INTO bear_ocr_lang_stats
                    (alliance_id, lang, role, runs, rows_filled, last_run_at)
                VALUES (?, ?, ?, 1, ?, datetime('now'))
                ON CONFLICT(alliance_id, lang, role) DO UPDATE SET
                    runs        = runs + 1,
                    rows_filled = rows_filled + excluded.rows_filled,
                    last_run_at = excluded.last_run_at
            """, (alliance_id, lang, role, rows_filled))
    except Exception as e:
        logger.warning(f"Bear OCR: could not record lang stats ({lang}/{role}): {e}")


def get_ocr_lang_stats(alliance_id: int) -> list[dict]:
    """Per-language effectiveness rows, most-used first."""
    try:
        with sqlite3.connect(BEAR_DB_PATH, timeout=30.0) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("""
                SELECT lang, role, runs, rows_filled, last_run_at
                FROM bear_ocr_lang_stats
                WHERE alliance_id = ?
                ORDER BY runs DESC, lang
            """, (alliance_id,)).fetchall()
            return [dict(r) for r in rows]
    except Exception as e:
        logger.warning(f"Bear OCR: could not read lang stats: {e}")
        return []


def _format_last_used(last_run_at: str | None) -> str:
    """UTC `YYYY-MM-DD HH:MM:SS` → 'today' / 'yesterday' / 'N days ago'."""
    if not last_run_at:
        return "never"
    try:
        last_d = datetime.strptime(last_run_at[:19], "%Y-%m-%d %H:%M:%S").date()
    except (ValueError, TypeError):
        return last_run_at[:10] or "never"
    today = datetime.now(timezone.utc).date()
    delta = (today - last_d).days
    if delta <= 0:
        return "today"
    if delta == 1:
        return "yesterday"
    return f"{delta} days ago"


def _collect_claimed_fids(img_rows: dict, roster: list | None) -> set:
    """Roster fids already auto-confirmed by a row in img_rows."""
    claimed: set = set()
    if roster:
        for r in img_rows.values():
            cands = match_roster(r.get('name') or '', roster)
            if cands and cands[0][2] >= MATCH_AUTO_CONFIRM:
                claimed.add(cands[0][0])
    return claimed


def _row_name_from_tokens(tokens) -> str:
    """Join a row's name tokens, dropping the damage number, its label, and any
    bare number (rank badge or garbled unformatted damage). Keeps OCR noise for
    later fuzzy resolution."""
    parts = []
    for text, _x in tokens:
        t = text.strip()
        if not t:
            continue
        if _FORMATTED_NUMBER_RE.search(t):        # the damage number (+ glued label)
            continue
        if re.fullmatch(r'[\d,\.]+', t):          # bare number: rank badge or garbled damage
            continue
        parts.append(t)
    name = ' '.join(parts)
    name = _ALLIANCE_TAG_RE.sub(' ', name)        # drop clean [xyz] tag if present
    name = re.sub(r'\s+', ' ', name).strip()
    # Match parse_player_rows cleaning: drop the "Damage Points" label and a
    # bracket-less tag leak, so box-align names resolve as well as parser names.
    name = _ROW_LABEL_SUFFIX_RE.sub('', name).rstrip()
    name = _LEADING_SHORT_TOKEN_RE.sub('', name)
    return name.strip()


def _row_damage(tokens):
    """Parse the row's damage from its tokens, or None."""
    for text, _x in tokens:
        m = _FORMATTED_NUMBER_RE.search(text)
        if m:
            return int(re.sub(r'[^\d]', '', m.group(0)))
    return None


def merge_fallback_rows_by_boxes(img_rows, primary_boxed, fb_boxed, roster,
                                 fb_lang: str = "") -> bool:
    """Geometric merge: align primary rows to fallback rows by Y overlap and
    fill each unfilled img_rows[damage] with the aligned fallback name. Never
    uses the fallback's number. Returns True if any row was filled."""
    p_rows = _boxed_rows(primary_boxed)
    f_rows = _boxed_rows(fb_boxed)
    if not p_rows or not f_rows:
        return False
    filled = False
    for p_row, f_row in _align_rows_by_y(p_rows, f_rows):
        if f_row is None:
            continue
        damage = _row_damage(p_row["tokens"])
        existing = img_rows.get(damage) if damage is not None else None
        if not existing or not is_row_unfilled(existing, roster):
            continue
        name = _row_name_from_tokens(f_row["tokens"])
        if fb_lang in _RTL_LANGS and name:
            name = _reverse_for_rtl(name, fb_lang)
        if not name:
            continue
        if name_match_score(name, roster) > name_match_score(existing.get("name") or "", roster):
            existing["name"] = name
            filled = True
            if fb_lang:
                logger.info(f"Bear OCR box-align [{fb_lang}] filled {name!r} for damage {damage}")
    return filled


def merge_fallback_rows_by_damage(img_rows: dict, fb_rows: list,
                                  roster: list | None,
                                  fb_lang: str = "") -> bool:
    """Fill img_rows from fb_rows by matching damage. Skips writes that
    would map a fid already claimed by a different row. Returns True if
    any row was filled."""
    filled = False
    claimed_fids = _collect_claimed_fids(img_rows, roster)
    for fr in fb_rows:
        existing = img_rows.get(fr['damage'])
        if not existing or not fr.get('name'):
            continue
        cands = match_roster(fr['name'], roster) if roster else []
        if cands and cands[0][2] >= MATCH_AUTO_CONFIRM and cands[0][0] in claimed_fids:
            existing_cands = match_roster(existing.get('name') or '', roster) if roster else []
            if not existing_cands or existing_cands[0][0] != cands[0][0]:
                continue
        if name_match_score(fr['name'], roster) > name_match_score(existing.get('name') or '', roster):
            existing['name'] = fr['name']
            filled = True
            if fb_lang:
                logger.info(
                    f"Bear OCR fallback [{fb_lang}] filled "
                    f"{fr['name']!r} for damage {fr['damage']}"
                )
    return filled


def fill_unfilled_by_position(img_rows: dict, fb_text: str,
                              fb_lang: str, filename: str,
                              roster: list | None) -> None:
    """Anchor non-Latin (script) substrings to unfilled rows by their
    position in fb_text relative to the primary's Latin row names. Used
    when damage-keyed merge leaves nothing because the script-only OCR
    doesn't share clean damage values with the primary."""
    sorted_rows = sorted(img_rows.values(), key=lambda r: -r['damage'])

    # Walk in row order so repeated names get distinct anchor positions.
    anchors = []  # [(text_pos, sorted_row_idx)]
    fb_lower = fb_text.lower()
    search_start = 0
    for idx, row in enumerate(sorted_rows):
        name = (row.get('name') or '').strip()
        if not name:
            continue
        ascii_letters = ''.join(c for c in name if c.isalpha() and c.isascii())
        if len(ascii_letters) < 4:
            continue
        anchor_key = ascii_letters[:4].lower()
        pos = fb_lower.find(anchor_key, search_start)
        if pos != -1:
            anchors.append((pos, idx))
            search_start = pos + len(anchor_key)
    if not anchors:
        return
    anchors.sort()

    subs_with_pos = _extract_script_substrings_with_pos(fb_text, fb_lang)
    if not subs_with_pos:
        return

    # Per-substring noise filter (token appears 3+ times → drop it).
    from collections import Counter
    token_counts: Counter = Counter()
    for s, _pos in subs_with_pos:
        for tok in set(s.split()):
            if len(tok) >= 2:
                token_counts[tok] += 1
    noise = sorted(
        (tok for tok, count in token_counts.items() if count >= 3),
        key=len, reverse=True,
    )

    def _strip_noise(s: str) -> str:
        for nt in noise:
            s = s.replace(nt, ' ')
        return ' '.join(s.split()).strip()

    # Build (pos, cleaned_substring) keeping only non-empty post-strip.
    clean_with_pos = []
    for s, p in subs_with_pos:
        cs = _strip_noise(s)
        if cs:
            clean_with_pos.append((p, cs))
    if not clean_with_pos:
        return

    claimed_fids = _collect_claimed_fids(img_rows, roster)

    for row_idx, row in enumerate(sorted_rows):
        if not is_row_unfilled(row, roster):
            continue
        prev_pos = -1
        next_pos = len(fb_text)
        for a_pos, a_idx in anchors:
            if a_idx < row_idx and a_pos > prev_pos:
                prev_pos = a_pos
            elif a_idx > row_idx and a_pos < next_pos:
                next_pos = a_pos
        in_range = [cs for p, cs in clean_with_pos if prev_pos < p < next_pos]
        if not in_range:
            continue
        in_range.sort(key=len, reverse=True)
        best = None
        for cs in in_range:
            display_cs = _reverse_for_rtl(cs, fb_lang) if fb_lang in _RTL_LANGS else cs
            cands = match_roster(display_cs, roster) if roster else []
            if cands and cands[0][2] >= MATCH_AUTO_CONFIRM and cands[0][0] in claimed_fids:
                continue
            best = display_cs
            break
        if best is None:
            continue
        existing_score = name_match_score(row.get('name') or '', roster)
        new_score = name_match_score(best, roster)
        if new_score <= existing_score:
            continue
        row['name'] = best
        new_cands = match_roster(best, roster) if roster else []
        if new_cands and new_cands[0][2] >= MATCH_AUTO_CONFIRM:
            claimed_fids.add(new_cands[0][0])
        logger.info(
            f"Bear OCR fallback [{fb_lang}] filled (by-position) "
            f"{best!r} for damage {row['damage']} ({filename})"
        )


def _strip_common_trailing_token(chunks):
    """If the same whitespace-separated token appears at the end of at
    least two chunks, strip that token from every chunk that ends with it.
    Used to peel off per-row labels without a hardcoded list.
    """
    if len(chunks) < 2:
        return chunks
    last_tokens = [c.split()[-1] for c in chunks if c.split()]
    counts = {}
    for t in last_tokens:
        counts[t] = counts.get(t, 0) + 1
    recurring = {t for t, n in counts.items() if n >= 2}
    if not recurring:
        return chunks
    out = []
    for c in chunks:
        parts = c.split()
        if parts and parts[-1] in recurring:
            parts = parts[:-1]
        out.append(' '.join(parts))
    return out


def bear_damage(raw) -> int:
    """Clean bear score from different language formats."""
    if not raw:
        return 0
    clean = re.sub(r"[^\d]", "", str(raw))
    return int(clean) if clean else 0


def format_damage_for_embed(value) -> str:
    """Formats integer with commas for embed display."""
    try:
        cleaned = re.sub(r"[^\d]", "", str(value))
        if not cleaned:
            return "0"
        return f"{int(cleaned):,}"
    except Exception:
        return "0"


def validate_bear_submission(date_str, hunting_trap, rallies, total_damage):
    """Validate bear submission fields and return list of errors."""
    errors = []

    try:
        datetime.strptime(str(date_str), "%Y-%m-%d")
    except Exception:
        errors.append("Date must be in YYYY-MM-DD format.")

    try:
        hunting_trap = int(hunting_trap)
        if not 1 <= hunting_trap <= MAX_TRAPS:
            errors.append(f"Hunting trap must be 1-{MAX_TRAPS}.")
    except Exception:
        errors.append(f"Hunting trap must be a number (1-{MAX_TRAPS}).")

    try:
        rallies = int(rallies)
        if rallies <= 0:
            errors.append("Rallies must be a number greater than 0.")
    except Exception:
        errors.append("Rallies must be a whole number.")

    try:
        total_damage = int(total_damage)
        if total_damage <= 0:
            errors.append("Total damage must be a number greater than 0.")
    except Exception:
        errors.append("Total damage must be a whole number.")

    return errors


# ---------------------------------------------------------------------------
# Session model — multi-screenshot bear hunt collection
# ---------------------------------------------------------------------------


@dataclass
class ImageResult:
    """Output of OCR'ing a single screenshot, before clustering into events."""
    ok: bool = False
    trap: str = ""
    rallies: str = ""
    total_damage: int = 0
    date: str = ""
    rows: dict = field(default_factory=dict)


@dataclass
class EventGroup:
    """One bear event accumulated from one or more compatible screenshots."""
    trap_value: str = ""
    rallies_value: str = ""
    damage_int: int = 0
    date_value: str = ""
    merged_rows: dict = field(default_factory=dict)
    image_count: int = 0

    def merge(self, result: ImageResult, roster: list | None = None):
        if not self.trap_value and result.trap:
            self.trap_value = result.trap
        if not self.rallies_value and result.rallies:
            self.rallies_value = result.rallies
        if not self.date_value and result.date:
            self.date_value = result.date
        if result.total_damage > self.damage_int:
            self.damage_int = result.total_damage
        for row in result.rows.values():
            key = row['damage']
            existing = self.merged_rows.get(key)
            if existing is None or _better_row(existing, row, roster=roster):
                self.merged_rows[key] = row
        self.image_count += 1

    def is_compatible(self, result: ImageResult, roster: list) -> bool:
        if self.trap_value and result.trap and self.trap_value != result.trap:
            logger.info(
                f"Bear cluster: split — trap conflict "
                f"(event={self.trap_value!r}, new={result.trap!r})"
            )
            return False
        has_agreement = has_conflict = False
        details = []
        for new_dmg, new_row in result.rows.items():
            existing_row = self.merged_rows.get(new_dmg)
            if not existing_row:
                continue
            status = _row_pair_status(existing_row, new_row, roster)
            details.append(
                f"  dmg={new_dmg} existing={existing_row.get('name')!r} "
                f"new={new_row.get('name')!r} → {status}"
            )
            if status == 'same':
                has_agreement = True
            elif status == 'different':
                has_conflict = True
        if has_agreement:
            decision = True
        else:
            decision = not has_conflict
        if details:
            logger.info(
                f"Bear cluster: is_compatible={decision} "
                f"(agree={has_agreement} conflict={has_conflict})\n"
                + "\n".join(details)
            )
        else:
            logger.info(
                f"Bear cluster: is_compatible={decision} (no shared damages)"
            )
        return decision


def _row_pair_status(row_a: dict, row_b: dict, roster: list) -> str:
    """Compare two rows sharing a damage value: 'same' / 'different' /
    'unknown' (when either name lacks a confident roster match)."""
    name_a = (row_a.get('name') or '').strip()
    name_b = (row_b.get('name') or '').strip()
    if not name_a or not name_b or not roster:
        return 'unknown'
    cand_a = match_roster(name_a, roster)
    cand_b = match_roster(name_b, roster)
    if not cand_a or not cand_b:
        return 'unknown'
    fid_a, _, score_a = cand_a[0]
    fid_b, _, score_b = cand_b[0]
    if score_a < MATCH_AUTO_CONFIRM or score_b < MATCH_AUTO_CONFIRM:
        return 'unknown'
    return 'same' if fid_a == fid_b else 'different'


class BearAutoDeleteTracker:
    """Deletes source screenshots after every review is actioned, iff at
    least one was submitted."""
    def __init__(self, source_messages, enabled: bool):
        self.source_messages = list(source_messages)
        self.enabled = enabled
        self.pending = 0
        self.any_submitted = False
        logger.info(
            f"Bear auto-delete tracker: enabled={enabled}, "
            f"source_messages={len(self.source_messages)}"
        )

    def register(self):
        self.pending += 1

    async def on_submit(self):
        self.any_submitted = True
        self.pending -= 1
        await self._maybe_delete()

    async def on_cancel(self):
        self.pending -= 1
        await self._maybe_delete()

    async def _maybe_delete(self):
        if not self.enabled:
            logger.info("Bear auto-delete: skipped (disabled in alliance settings)")
            return
        if self.pending != 0:
            return
        if not self.any_submitted:
            logger.info("Bear auto-delete: skipped (no submissions)")
            return
        deleted = not_found = forbidden = other_failed = 0
        for msg in self.source_messages:
            try:
                await msg.delete()
                deleted += 1
            except discord.NotFound:
                not_found += 1
            except discord.Forbidden:
                forbidden += 1
            except Exception as e:
                other_failed += 1
                logger.warning(
                    f"Bear auto-delete: unexpected failure deleting "
                    f"message {msg.id}: {e}"
                )
        if forbidden:
            logger.warning(
                f"Bear auto-delete: {forbidden} message(s) blocked — "
                f"bot needs **Manage Messages** on the bear channel."
            )
        logger.info(
            f"Bear auto-delete: total={len(self.source_messages)}, "
            f"deleted={deleted}, already_gone={not_found}, "
            f"forbidden={forbidden}, errors={other_failed}"
        )


class BearSession:
    """Per-(channel, user) session: accumulates screenshots within a
    sliding timeout, finalises into one review."""

    def __init__(self, *, cog, channel_id: int, user_id: int, alliance_id: int,
                 alliance_name: str, roster, primary_lang: str, fallback_langs: list,
                 timeout_min: int, auto_delete: bool):
        self.cog = cog
        self.channel_id = channel_id
        self.user_id = user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.roster = roster
        self.primary_lang = primary_lang
        self.fallback_langs = fallback_langs
        self.timeout_min = timeout_min
        self.auto_delete = auto_delete

        self.events: list[EventGroup] = []
        self.source_messages: list[discord.Message] = []
        self.lock = asyncio.Lock()
        # Set without the lock so Cancel lands mid-batch.
        self.cancel_requested = False
        self.timer_task: asyncio.Task | None = None
        self.progress_msg: discord.Message | None = None
        self.session_view: discord.ui.View | None = None
        self.processed_images = 0
        self.known_total_images = 0  # All images uploaded so far, even ones queued behind the lock
        self.any_ocr_success = False
        self.finalized = False
        # In-flight OCR state (None when idle).
        self.current_image_idx: int | None = None
        self.current_image_total: int | None = None
        self.current_phase: str | None = None  # 'ocr' or 'fallback'
        self.current_lang: str | None = None
        # OCR engines acquired by this session (released at finalize/cancel).
        self._engine_handles: dict[str, "onnx_lifecycle.LazyOnnxModel"] = {}
        self._engine_cache: dict[str, object] = {}

    async def _ensure_engine(self, lang: str):
        """Lazy per-session engine acquire. First call for `lang` loads the
        model and keeps it warm for the rest of the session; subsequent calls
        return the cached engine.

        On low-memory boxes only ONE engine stays resident: switching to a new
        language evicts whatever we already hold first. That makes en→cyrillic→ch
        fallbacks reload per language (slower) but keeps peak RAM to a single
        engine plus the pinned captcha model, which a 512 MB container survives."""
        cached = self._engine_cache.get(lang)
        if cached is not None:
            return cached
        if onnx_lifecycle.LOW_MEM_MODE and self._engine_cache:
            await self._release_all_engines()
        model = get_ocr_model(lang)
        if model is None:
            return None
        engine = await model.acquire()
        self._engine_handles[lang] = model
        self._engine_cache[lang] = engine
        return engine

    async def _release_all_engines(self):
        for handle in self._engine_handles.values():
            try:
                await handle.release()
            except Exception as e:
                logger.warning(f"Bear OCR: engine release error: {e}")
        self._engine_handles.clear()
        self._engine_cache.clear()

    # --- Crash resume: snapshot parsed events after each image, restore on restart ---
    def _snapshot_key(self) -> str:
        return f"bear:{self.channel_id}:{self.user_id}"

    def snapshot_payload(self) -> dict:
        return {
            'channel_id': self.channel_id, 'user_id': self.user_id,
            'alliance_id': self.alliance_id, 'alliance_name': self.alliance_name,
            'primary_lang': self.primary_lang, 'fallback_langs': self.fallback_langs,
            'timeout_min': self.timeout_min, 'auto_delete': self.auto_delete,
            'processed_images': self.processed_images,
            'known_total_images': self.known_total_images,
            'any_ocr_success': self.any_ocr_success,
            'events': [{
                'trap_value': e.trap_value, 'rallies_value': e.rallies_value,
                'damage_int': e.damage_int, 'date_value': e.date_value,
                'image_count': e.image_count,
                'merged_rows': {str(k): v for k, v in e.merged_rows.items()},
            } for e in self.events],
        }

    def restore_events(self, payload: dict) -> None:
        self.processed_images = payload.get('processed_images', 0)
        self.known_total_images = payload.get('known_total_images', 0)
        self.any_ocr_success = payload.get('any_ocr_success', False)
        self.events = []
        for ed in payload.get('events', []):
            e = EventGroup()
            e.trap_value = ed.get('trap_value', '')
            e.rallies_value = ed.get('rallies_value', '')
            e.damage_int = ed.get('damage_int', 0)
            e.date_value = ed.get('date_value', '')
            e.image_count = ed.get('image_count', 0)
            mr = {}
            for k, v in (ed.get('merged_rows') or {}).items():
                try:
                    k = int(k)
                except (TypeError, ValueError):
                    pass
                mr[k] = v
            e.merged_rows = mr
            self.events.append(e)

    def save_snapshot(self) -> None:
        if self.finalized:
            # In-flight batches must not re-create a deleted snapshot (phantom recovery).
            return
        from . import ocr_resume
        ocr_resume.save(self._snapshot_key(), 'bear', self.snapshot_payload())

    def delete_snapshot(self) -> None:
        from . import ocr_resume
        ocr_resume.delete(self._snapshot_key())

    async def resume(self) -> None:
        """Re-post the progress message for a bear session recovered after a restart."""
        channel = self.cog.bot.get_channel(self.channel_id)
        if channel is None:
            return
        kept = sum(len(e.merged_rows) for e in self.events)
        embed = discord.Embed(
            title=f"{theme.searchIcon} Recovered your bear upload",
            description=(
                f"{theme.upperDivider}\n"
                f"The bot restarted mid-upload. **{kept}** parsed row(s) kept across "
                f"**{len(self.events)}** event(s).\n"
                f"Click **Done Uploading** to review and submit, or re-upload any screenshots "
                f"that weren't processed yet.\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )
        self.session_view = BearSessionView(self)
        self.progress_msg = await channel.send(embed=embed, view=self.session_view)
        self.restart_timer()

    def cluster(self, result: ImageResult) -> EventGroup:
        for event in self.events:
            if event.is_compatible(result, self.roster):
                event.merge(result, roster=self.roster)
                return event
        new_event = EventGroup()
        new_event.merge(result, roster=self.roster)
        self.events.append(new_event)
        return new_event

    def restart_timer(self):
        if self.timer_task and not self.timer_task.done():
            self.timer_task.cancel()
        self.timer_task = asyncio.create_task(self._timer_run())

    async def _timer_run(self):
        try:
            await asyncio.sleep(self.timeout_min * 60)
        except asyncio.CancelledError:
            return
        if not self.finalized:
            await self.finalize(timed_out=True)

    def stop_timer(self):
        task = self.timer_task
        self.timer_task = None
        # Never self-cancel: the timeout path runs stop_timer from _timer_run and would kill finalize.
        if task and not task.done() and task is not asyncio.current_task():
            task.cancel()

    def build_progress_embed(self) -> discord.Embed:
        title = f"{theme.searchIcon} Bear Hunt — collecting"

        if self.processed_images == 0 and self.current_image_idx is None:
            summary = f"{theme.processingIcon} Processing first screenshot…"
        elif not self.events and self.current_image_idx is None:
            summary = (
                f"{theme.warnIcon} **{self.processed_images}** screenshot(s) processed, "
                f"no readable data extracted yet."
            )
        elif len(self.events) <= 1:
            event = self.events[0] if self.events else None
            if event:
                trap = f"Trap {event.trap_value}" if event.trap_value else "Trap unknown"
                total = format_damage_for_embed(event.damage_int) if event.damage_int else "—"
                n_players = len(event.merged_rows)
                summary = (
                    f"**{self.processed_images}** screenshot{'s' if self.processed_images != 1 else ''} "
                    f"processed · **{n_players}** player{'s' if n_players != 1 else ''} found\n"
                    f"{trap} · {total} total"
                )
            else:
                summary = f"**{self.processed_images}** screenshots processed"
        else:
            lines = [
                f"**{self.processed_images}** screenshots → "
                f"{theme.warnIcon} **{len(self.events)}** events detected:"
            ]
            for i, ev in enumerate(self.events, start=1):
                trap = f"Trap {ev.trap_value}" if ev.trap_value else "Trap ?"
                total = format_damage_for_embed(ev.damage_int) if ev.damage_int else "—"
                lines.append(
                    f"• Event {i}: {trap} · {len(ev.merged_rows)} players · {total}"
                )
            summary = "\n".join(lines)

        if self.current_image_idx is not None:
            bar = self._progress_bar(self.current_image_idx, self.current_image_total or 1)
            phase_label = "fallback OCR" if self.current_phase == 'fallback' else "running OCR"
            lang_label = self._short_lang_label(self.current_lang)
            lang_part = f" ({lang_label})" if lang_label else ""
            status_line = (
                f"\n\n{bar} **{self.current_image_idx}/{self.current_image_total}** · "
                f"{theme.processingIcon} {phase_label}{lang_part}…"
            )
            footer_line = (
                f"\n\n{theme.hourglassIcon} You can click **Done Uploading** anytime. "
                f"It will wait for current screenshots to finish before opening the review."
            )
        else:
            status_line = ""
            footer_line = (
                f"\n\n{theme.hourglassIcon} Waiting up to **{self.timeout_min} min** "
                f"for more screenshots…"
            )

        description = (
            f"{theme.upperDivider}\n"
            f"{summary}"
            f"{status_line}"
            f"{footer_line}\n"
            f"{theme.lowerDivider}"
        )
        embed = discord.Embed(title=title, description=description, color=theme.emColor1)
        if onnx_lifecycle.LOW_MEM_MODE and self.current_image_idx is not None:
            embed.set_footer(text="Please wait, this can take a while...")
        return embed

    @staticmethod
    def _progress_bar(current: int, total: int) -> str:
        width = max(min(total, 12), 6)
        filled = max(0, min(width, round(current / total * width))) if total else 0
        return "▰" * filled + "▱" * (width - filled)

    @staticmethod
    def _short_lang_label(lang: str | None) -> str:
        if not lang:
            return ""
        label = OCR_LANG_LABEL.get(lang, lang)
        return label.split("(")[0].strip().split(" only")[0]

    async def render_progress(self):
        if not self.progress_msg:
            return
        try:
            await self.progress_msg.edit(
                embed=self.build_progress_embed(),
                view=self.session_view,
            )
        except Exception:
            pass

    async def add_message(self, message: discord.Message, image_attachments: list):
        # Bump total before the lock so the progress shows new uploads
        # immediately instead of after the current batch.
        self.known_total_images += len(image_attachments)
        if self.current_image_idx is not None:
            self.current_image_total = self.known_total_images
            await self.render_progress()

        async with self.lock:
            if self.finalized:
                return
            self.source_messages.append(message)

            async def _phase_callback(phase: str, lang: str):
                self.current_phase = phase
                self.current_lang = lang
                await self.render_progress()

            for attachment in image_attachments:
                if self.cancel_requested:
                    logger.info("Bear OCR: batch stopped early, session cancelled by the user")
                    return
                self.current_image_idx = self.processed_images + 1
                self.current_image_total = self.known_total_images
                self.current_phase = 'ocr'
                self.current_lang = self.primary_lang
                await self.render_progress()
                try:
                    image_bytes = await attachment.read()
                except Exception as e:
                    logger.error(f"Bear OCR read error on {attachment.filename}: {e}")
                    continue
                result = await self.cog._ocr_attachment_to_result(
                    image_bytes,
                    self.primary_lang,
                    self.fallback_langs,
                    filename=attachment.filename,
                    roster=self.roster,
                    alliance_id=self.alliance_id,
                    progress_callback=_phase_callback,
                    session=self,
                )
                self.processed_images += 1
                if result.ok:
                    self.any_ocr_success = True
                    self.cluster(result)
                await self.render_progress()
                self.save_snapshot()
                if onnx_lifecycle.LOW_MEM_MODE:
                    # Reclaim the decoded image + OCR buffers before the next
                    # image so peak RSS doesn't ratchet up on a 512 MB box.
                    gc.collect()

            self.current_image_idx = None
            self.current_image_total = None
            self.current_phase = None
            self.current_lang = None
            await self.render_progress()
            self.restart_timer()

    async def finalize(self, *, timed_out: bool = False):
        async with self.lock:
            if self.finalized:
                return
            self.finalized = True
            self.stop_timer()
            _active_sessions.pop((self.channel_id, self.user_id), None)
        try:
            await self.cog._finalize_session(self, timed_out=timed_out)
            # Delete the crash-resume snapshot only on success so a restart can recover after errors.
            self.delete_snapshot()
        finally:
            await self._release_all_engines()

    async def cancel(self):
        self.cancel_requested = True
        async with self.lock:
            if self.finalized:
                return
            self.finalized = True
            self.stop_timer()
            _active_sessions.pop((self.channel_id, self.user_id), None)
            self.delete_snapshot()
        await self._release_all_engines()
        if self.progress_msg:
            embed = discord.Embed(
                description=f"{theme.deniedIcon} Bear hunt collection cancelled.",
                color=theme.emColor2,
            )
            try:
                await self.progress_msg.edit(embed=embed, view=None)
            except Exception:
                pass


_active_sessions: dict = {}


async def _ack_component(interaction: discord.Interaction) -> bool:
    """Defer a component interaction so the click is acknowledged."""
    if interaction.response.is_done():
        return True
    try:
        await interaction.response.defer()
        return True
    except discord.NotFound:
        logger.warning("Bear session button: interaction expired before defer")
        return False
    except Exception as e:
        logger.warning(f"Bear session button: defer failed ({e!r})")
        return False


async def _retire_stale_recovery(interaction: discord.Interaction) -> None:
    """Retire a recovery message whose session is gone so its button isn't left dead."""
    embed = discord.Embed(
        description=f"{theme.hourglassIcon} This bear upload recovery has expired. Nothing to submit.",
        color=theme.emColor2,
    )
    try:
        await interaction.response.edit_message(embed=embed, view=None)
    except Exception:
        try:
            await interaction.response.defer()
        except Exception:
            pass


class BearSessionButton(discord.ui.DynamicItem[discord.ui.Button],
                        template=r'bearsess:(?P<action>done|cancel):(?P<channel>[0-9]+):(?P<user>[0-9]+)'):
    """Done/Cancel button with the session key in its custom_id, so clicks survive a restart."""

    def __init__(self, action: str, channel_id: int, user_id: int):
        self.action = action
        self.channel_id = channel_id
        self.user_id = user_id
        if action == 'done':
            label, emoji, style = "Done Uploading", f"{theme.verifiedIcon}", discord.ButtonStyle.success
        else:
            label, emoji, style = "Cancel", f"{theme.deniedIcon}", discord.ButtonStyle.secondary
        super().__init__(discord.ui.Button(
            label=label, emoji=emoji, style=style,
            custom_id=f"bearsess:{action}:{channel_id}:{user_id}",
        ))

    @classmethod
    async def from_custom_id(cls, interaction, item, match):
        return cls(match['action'], int(match['channel']), int(match['user']))

    async def callback(self, interaction: discord.Interaction):
        session = _active_sessions.get((self.channel_id, self.user_id))
        mode = session.cog.get_bear_settings(session.alliance_id).get("review_editors") if session else None
        if not can_edit_upload(interaction.user.id, self.user_id, mode,
                               session.alliance_id if session else 0, interaction.guild_id):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Only the user who started this session can finalize it.",
                ephemeral=True,
            )
            return
        if session is None:
            await _retire_stale_recovery(interaction)
            return
        if not await _ack_component(interaction):
            return
        if self.action == 'done':
            asyncio.create_task(session.finalize(timed_out=False))
        else:
            asyncio.create_task(session.cancel())


class BearSessionView(discord.ui.View):
    """Done/Cancel buttons; DynamicItem-based so they keep working after a restart."""

    def __init__(self, session: "BearSession"):
        super().__init__(timeout=None)
        self.session = session
        self.add_item(BearSessionButton('done', session.channel_id, session.user_id))
        self.add_item(BearSessionButton('cancel', session.channel_id, session.user_id))


# ---------------------------------------------------------------------------
# bear_data_embed — chart generation
# ---------------------------------------------------------------------------

def bear_data_embed(
    *,
    alliance_id: int,
    alliance_name: str,
    hunting_trap: int,
    dates: list[datetime],
    rallies_list: list[int],
    total_damages: list[int],
    title_suffix: str | None = None,
    damage_range_days: int | None = None
):
    first_date = min(dates)
    last_date = max(dates)

    last_rallies = rallies_list[-1]
    last_damage = total_damages[-1]

    avg_rallies = int(sum(rallies_list) / len(rallies_list))
    avg_damage = int(sum(total_damages) / len(total_damages))

    rallies_diff = last_rallies - avg_rallies
    damage_diff = last_damage - avg_damage

    title = f"{alliance_name} Trap {hunting_trap}"
    if title_suffix:
        title += f" - {title_suffix}"

    embed = discord.Embed(title=title, color=theme.emColor1)

    embed.add_field(
        name="Date Range",
        value=f"{first_date:%Y-%m-%d} → {last_date:%Y-%m-%d}",
        inline=False
    )
    embed.add_field(name="Average Rallies", value=str(avg_rallies), inline=False)
    embed.add_field(name="Average Total Damage", value=f"{avg_damage:,}", inline=False)
    embed.add_field(name="Last Bear Rallies", value=str(last_rallies), inline=True)
    embed.add_field(name="Last Bear Damage", value=f"{last_damage:,}", inline=True)
    embed.add_field(name="Difference in Rallies", value=f"{rallies_diff:+d}", inline=True)
    embed.add_field(name="Difference in Damage", value=f"{damage_diff:+,}", inline=True)

    if damage_range_days and damage_range_days > 0:
        embed.set_footer(text=f"Showing last {damage_range_days} days of damage")
    else:
        embed.set_footer(text="Showing all historical damage records")

    image_file = _render_damage_chart(
        dates, total_damages,
        title=f"{alliance_name} Total Damage Over Time - Trap {hunting_trap}",
        ylabel="Total Damage",
    )
    if image_file is not None:
        embed.set_image(url="attachment://plot.png")
    return embed, image_file


def bear_data_embed_combined(
    *,
    alliance_id: int,
    alliance_name: str,
    trap_series: list[tuple[int, list[datetime], list[int], list[int]]],
    title_suffix: str | None = None,
    damage_range_days: int | None = None,
):
    """Combined-trap embed: `trap_series` is a list of
    `(trap_number, dates, rallies_list, total_damages)` for each trap that
    had data in the range. Renders a 2-line chart with a legend."""
    title = f"{alliance_name} All Traps"
    if title_suffix:
        title += f" - {title_suffix}"

    embed = discord.Embed(title=title, color=theme.emColor1)

    all_dates = [d for _, dates, _, _ in trap_series for d in dates]
    embed.add_field(
        name="Date Range",
        value=f"{min(all_dates):%Y-%m-%d} → {max(all_dates):%Y-%m-%d}",
        inline=False,
    )

    for trap, dates, rallies_list, total_damages in trap_series:
        avg_rallies = int(sum(rallies_list) / len(rallies_list))
        avg_damage = int(sum(total_damages) / len(total_damages))
        embed.add_field(
            name=f"Trap {trap} — {len(dates)} hunt{'s' if len(dates) != 1 else ''}",
            value=(
                f"Avg rallies: **{avg_rallies}**\n"
                f"Avg damage: **{avg_damage:,}**\n"
                f"Last damage: **{total_damages[-1]:,}**"
            ),
            inline=True,
        )

    if damage_range_days and damage_range_days > 0:
        embed.set_footer(text=f"Showing last {damage_range_days} days of damage")
    else:
        embed.set_footer(text="Showing all historical damage records")

    series = [
        (f"Trap {trap}", dates, total_damages)
        for trap, dates, _, total_damages in trap_series
    ]
    image_file = _render_damage_chart(
        None, None,
        title=f"{alliance_name} Total Damage Over Time - All Traps",
        ylabel="Total Damage",
        series=series,
    )
    if image_file is not None:
        embed.set_image(url="attachment://plot.png")
    return embed, image_file


def _format_damage_axis(x, _pos):
    """matplotlib FuncFormatter for damage values: 12,300,000,000 -> '12.3B'."""
    try:
        x = float(x)
    except Exception:
        return str(x)
    for divisor, suffix in ((1e12, "T"), (1e9, "B"), (1e6, "M")):
        if x >= divisor:
            val = x / divisor
            return f"{int(val)}{suffix}" if val.is_integer() else f"{val:.1f}{suffix}"
    return f"{int(x)}"


def _render_damage_chart(dates, values, *, title, ylabel="Damage", series=None):
    """discord.File('plot.png') with the styled line chart, or None on
    failure. Pass `series=[(label, dates, values), ...]` for multi-line;
    legacy single-line callers keep the `dates, values` positional form."""
    if not MATPLOTLIB_AVAILABLE:
        return None
    if series is None:
        if not dates:
            return None
        series = [(None, dates, values)]
    if not any(s[1] for s in series):
        return None
    import matplotlib
    matplotlib.use('Agg', force=False)  # non-interactive backend; avoids Tkinter (fatal off the main thread on Windows)
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    from matplotlib.ticker import MaxNLocator, FuncFormatter
    fig = None
    try:
        plt.style.use("fivethirtyeight")
        fig = plt.figure(figsize=(10, 7), facecolor="#1a1a2d")
        for label, s_dates, s_values in series:
            if not s_dates:
                continue
            plt.plot(s_dates, s_values, marker='o', linewidth=3, label=label)
        ax = plt.gca()
        ax.set_facecolor("#1a1a2d")
        for spine in ax.spines.values():
            spine.set_visible(False)
        plt.title(
            title, color="#99c2ff", fontfamily="sans-serif",
            fontweight="bold", fontsize=16, loc="left", pad=30,
        )
        plt.ylabel(ylabel, color="white", fontsize=12, fontweight="bold", labelpad=15)
        plt.yticks(color="white")
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
        ax.xaxis.set_major_locator(MaxNLocator(nbins=15))
        plt.xticks(rotation=45, color="white")
        ax.yaxis.set_major_formatter(FuncFormatter(_format_damage_axis))
        if len(series) > 1 and any(label for label, _, _ in series):
            legend = plt.legend(loc="upper left", facecolor="#1a1a2d", edgecolor="none")
            for text in legend.get_texts():
                text.set_color("white")
        plt.tight_layout()
        buffer = io.BytesIO()
        plt.savefig(buffer, format="png", dpi=200, transparent=True)
        buffer.seek(0)
        return discord.File(buffer, filename="plot.png")
    except Exception as e:
        logger.error(f"Failed to generate chart: {e}")
        print(f"[ERROR] Failed to generate chart: {e}")
        return None
    finally:
        if fig is not None:
            plt.close(fig)


def _warm_matplotlib():
    """One-time throwaway render at startup so the first real chart click doesn't
    pay matplotlib's import + font-cache cost in-thread (GIL-held), which can stall
    the loop past Discord's 3s ack window and show 'interaction failed'."""
    if not MATPLOTLIB_AVAILABLE:
        return
    try:
        _render_damage_chart([datetime(2020, 1, 1)], [0], title="warmup")
    except Exception as e:
        logger.warning(f"Bear chart warmup failed: {e}")


def bear_player_history_embed(*, alliance_name: str, fid: int, nickname: str,
                               hunting_trap: int | None,
                               rows: list):
    """Build an embed + chart for a single player's bear hunt history.

    `rows` is an iterable of tuples `(date_str, damage, rank)` ordered by
    date ascending. Returns (embed, discord.File|None).
    """
    discord_nick = _ltr_line(nickname)
    chart_nick = _reshape_for_chart(nickname)
    if not rows:
        embed = discord.Embed(
            title=f"{discord_nick} · Bear Hunt History",
            description=f"No damage records for ID `{fid}` in {alliance_name}"
                        + (f" for Trap {hunting_trap}" if hunting_trap else "") + ".",
            color=theme.emColor2,
        )
        return embed, None

    dates = [datetime.strptime(d, "%Y-%m-%d") for d, _, _ in rows]
    damages = [int(dmg) for _, dmg, _ in rows]
    ranks = [int(r) if r is not None else None for _, _, r in rows]

    total_hunts = len(rows)
    total_dmg = sum(damages)
    avg_dmg = int(total_dmg / total_hunts)
    max_dmg = max(damages)
    best_rank = min((r for r in ranks if r is not None), default=None)
    last_date, last_dmg, last_rank = dates[-1], damages[-1], ranks[-1]

    title = f"{discord_nick} · Bear Hunt History"
    if hunting_trap:
        title += f" · Trap {hunting_trap}"

    embed = discord.Embed(title=title, color=theme.emColor1)
    embed.add_field(name="Alliance", value=alliance_name, inline=True)
    embed.add_field(name="ID", value=str(fid), inline=True)
    embed.add_field(name="Hunts Attended", value=str(total_hunts), inline=True)
    embed.add_field(name="Average Damage", value=f"{avg_dmg:,}", inline=True)
    embed.add_field(name="Best Damage", value=f"{max_dmg:,}", inline=True)
    embed.add_field(
        name="Best Rank",
        value=f"#{best_rank}" if best_rank is not None else "—",
        inline=True,
    )
    embed.add_field(
        name="Most Recent",
        value=f"{last_date:%Y-%m-%d} — `{last_dmg:,}`"
              + (f" (#{last_rank})" if last_rank else ""),
        inline=False,
    )

    title = f"{chart_nick} — Damage over time" + (f" · Trap {hunting_trap}" if hunting_trap else "")
    image_file = _render_damage_chart(dates, damages, title=title)
    if image_file is not None:
        embed.set_image(url="attachment://plot.png")
    return embed, image_file


# ---------------------------------------------------------------------------
# Bear channel info message — pinned "what to upload" helper
# ---------------------------------------------------------------------------

# Substrings that identify a bot-authored bear info message across versions.
# Only exact matches count as "ours", so unrelated pins are never touched.
_BEAR_INFO_FINGERPRINTS = (
    "Upload your Bear Hunt results here",
)


def render_bear_info_message() -> str:
    """The pinned helper text for a bear score channel — what to upload."""
    return "\n".join([
        f"{theme.importIcon} **Upload your Bear Hunt results here**",
        "",
        f"{theme.listIcon} **What to upload**",
        f"{theme.upperDivider}",
        "• The **Bear Hunt result mail**, the one headed **\"Battle Overview\"** "
        "with **Rallies** and **Total Alliance Damage**, followed by the "
        "**Damage Ranking** list.",
        "• The **Damage Ranking** reward pages, to add everyone below the mail's "
        "top ranks. Open **Bear Trap → Rewards → Damage Ranking**, or "
        "**Events → Bear Hunt → Damage Rewards → Damage Ranking**.",
        f"{theme.lowerDivider}",
        "",
        f"{theme.infoIcon} **Tips**",
        "• Post the **rewards mail plus a few ranking pages** together to capture every participant.",
        "• We don't track individual rallies, so the individual rally damage list won't work.",
        "• Set your in-game language to **English** for the best results.",
        "• The bot reads each upload automatically and posts the parsed damage here.",
    ])


# ---------------------------------------------------------------------------
# BearTrack cog
# ---------------------------------------------------------------------------

class BearTrack(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self._resume_done = False

        # Pre-register the default English engine so it's visible in the
        # Health dashboard from boot, even before any bear screenshot runs.
        # Other languages still register lazily on first use.
        if OCR_AVAILABLE:
            get_ocr_model(DEFAULT_OCR_LANG)

        # Persistent DB connections with WAL mode
        self.alliance_conn, self.alliance_cursor = self._open_db("db/alliance.sqlite")
        self.bear_conn, self.bear_cursor = self._open_db(BEAR_DB_PATH)
        self.users_conn, self.users_cursor = self._open_db("db/users.sqlite")
        self.changes_conn, self.changes_cursor = self._open_db("db/changes.sqlite")

        # Ensure required columns exist on alliancesettings
        self.alliance_cursor.execute("PRAGMA table_info(alliancesettings)")
        columns = [col[1] for col in self.alliance_cursor.fetchall()]

        new_columns = {
            "bear_score_channel": "INTEGER",
            "bear_keywords": "TEXT",
            "bear_damage_range": "INTEGER DEFAULT 0",
            "bear_admin_only_view": "INTEGER DEFAULT 0",
            "bear_admin_only_add": "INTEGER DEFAULT 0",
            "bear_ocr_lang": "TEXT DEFAULT 'en'",
            "bear_ocr_fallback_langs": "TEXT DEFAULT ''",
            "bear_ocr_autoprune": "INTEGER DEFAULT 0",
            "bear_ocr_auto_manage": "INTEGER DEFAULT 1",
            "bear_session_timeout_min": "INTEGER DEFAULT 15",
            "bear_auto_delete_screenshots": "INTEGER DEFAULT 1",
            "bear_match_all_history": "INTEGER DEFAULT 0",
            "bear_post_info_message": "INTEGER DEFAULT 1",
            "bear_pin_info_message": "INTEGER DEFAULT 1",
            "bear_info_message_id": "INTEGER",
        }
        for col_name, col_type in new_columns.items():
            if col_name not in columns:
                self.alliance_cursor.execute(
                    f"ALTER TABLE alliancesettings ADD COLUMN {col_name} {col_type}"
                )

        self.alliance_conn.commit()

        # Pre-register engines for languages configured by alliances that
        # actually have a bear channel — so the Bot Health dashboard reflects
        # only usable engines (registration is lazy; no weights load here).
        if OCR_AVAILABLE:
            try:
                self.alliance_cursor.execute(
                    "SELECT bear_ocr_lang, bear_ocr_fallback_langs FROM alliancesettings "
                    "WHERE bear_score_channel IS NOT NULL"
                )
                configured = set()
                for primary, fallbacks_raw in self.alliance_cursor.fetchall():
                    if primary and primary in OCR_LANG_CODES:
                        configured.add(primary)
                    if fallbacks_raw:
                        for f in fallbacks_raw.split(','):
                            f = f.strip()
                            if f in OCR_LANG_CODES:
                                configured.add(f)
                for lang in configured:
                    get_ocr_model(lang)
            except Exception as e:
                logger.warning(f"Could not pre-register configured OCR languages: {e}")

        # DataSubmit helper with shared connections
        self.data_submit = DataSubmit(self.alliance_conn, self.bear_conn)

    @staticmethod
    def _open_db(path):
        """Open a SQLite connection with the cog's standard WAL settings.
        Returns (connection, cursor)."""
        conn = sqlite3.connect(path, timeout=30.0, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.commit()
        return conn, conn.cursor()

    async def cog_unload(self):
        for session in list(_active_sessions.values()):
            session.stop_timer()
            session.finalized = True
        _active_sessions.clear()
        for attr in ('alliance_conn', 'bear_conn', 'users_conn', 'changes_conn'):
            conn = getattr(self, attr, None)
            if conn is not None:
                conn.close()
        await close_remote_ocr_session()

    def get_alliance_roster(self, alliance_id):
        """Return [(fid, nickname), ...] for members of the given alliance."""
        self.users_cursor.execute(
            "SELECT fid, nickname FROM users WHERE alliance = ?",
            (str(alliance_id),),
        )
        return [(int(fid), nick or "") for (fid, nick) in self.users_cursor.fetchall()]

    def get_match_roster(self, alliance_id, *, as_of_date=None, include_history=False):
        """Roster for fuzzy matching, as match_roster entries.

        Always includes each member's current name (full weight, the reliable
        fallback when there's no sync/history). When `as_of_date` is given, also
        includes the name the player had on that date (full weight) so a renamed
        player matches their older screenshot. When `include_history`, also adds
        every other past name at a score penalty. Every entry resolves to the
        member's *current* nickname for display/storage."""
        current = {int(fid): (nick or "") for (fid, nick) in
                   [(f, n) for (f, n) in self._fetch_current_members(alliance_id)]}
        if not current:
            return []
        # entries: (fid, match_name, penalty, display=current_nick)
        seen: set = set()  # (fid, lowercased match_name) already added
        entries: list = []

        def _add(fid, name, penalty):
            name = (name or "").strip()
            if not name:
                return
            key = (fid, name.lower())
            if key in seen:
                return
            seen.add(key)
            entries.append((fid, name, penalty, current[fid]))

        for fid, nick in current.items():
            _add(fid, nick, 0)

        if not (as_of_date or include_history):
            return entries

        history = self._fetch_name_history(list(current.keys()))  # {fid: [(old, new, date)]}
        for fid in current:
            changes = history.get(fid) or []
            if as_of_date and changes:
                _add(fid, _name_at_date(changes, as_of_date, current[fid]), 0)
            if include_history:
                for old_n, new_n, _d in changes:
                    _add(fid, old_n, MATCH_HISTORY_PENALTY)
                    _add(fid, new_n, MATCH_HISTORY_PENALTY)
        return entries

    def _fetch_current_members(self, alliance_id):
        self.users_cursor.execute(
            "SELECT fid, nickname FROM users WHERE alliance = ?", (str(alliance_id),))
        return self.users_cursor.fetchall()

    def _fetch_name_history(self, fids) -> dict:
        """{fid: [(old_nickname, new_nickname, change_date), ...] sorted asc}."""
        if not fids:
            return {}
        out: dict = {}
        placeholders = ",".join("?" * len(fids))
        try:
            self.changes_cursor.execute(
                f"SELECT fid, old_nickname, new_nickname, change_date "
                f"FROM nickname_changes WHERE fid IN ({placeholders}) "
                f"ORDER BY change_date ASC",
                [int(f) for f in fids])
            for fid, old_n, new_n, dt in self.changes_cursor.fetchall():
                out.setdefault(int(fid), []).append((old_n or "", new_n or "", dt or ""))
        except Exception as e:
            logger.warning(f"Bear: name-history lookup failed: {e}")
        return out

    def get_ocr_language_settings(self, alliance_id):
        """Return (primary_lang, [fallback_langs]) for the alliance."""
        self.alliance_cursor.execute(
            "SELECT bear_ocr_lang, bear_ocr_fallback_langs FROM alliancesettings "
            "WHERE alliance_id = ?",
            (alliance_id,),
        )
        row = self.alliance_cursor.fetchone()
        if not row:
            return DEFAULT_OCR_LANG, []
        primary = (row[0] or DEFAULT_OCR_LANG).strip()
        if primary not in OCR_LANG_CODES:
            primary = DEFAULT_OCR_LANG
        fb_raw = (row[1] or '').strip()
        fallbacks = [c.strip() for c in fb_raw.split(',') if c.strip() in OCR_LANG_CODES and c.strip() != primary]
        return primary, fallbacks

    def set_ocr_language_settings(self, alliance_id, primary=None, fallbacks=None):
        """Persist new OCR-language settings. None values keep existing."""
        updates = []
        params = []
        if primary is not None:
            if primary not in OCR_LANG_CODES:
                raise ValueError(f"Unknown OCR language code: {primary}")
            updates.append("bear_ocr_lang = ?")
            params.append(primary)
        if fallbacks is not None:
            cleaned = [c for c in fallbacks if c in OCR_LANG_CODES]
            updates.append("bear_ocr_fallback_langs = ?")
            params.append(",".join(cleaned))
        if not updates:
            return
        params.append(alliance_id)
        self.alliance_cursor.execute(
            f"UPDATE alliancesettings SET {', '.join(updates)} WHERE alliance_id = ?",
            params,
        )
        self.alliance_conn.commit()

    def get_ocr_auto_manage(self, alliance_id) -> bool:
        """When on, the bot derives fallback OCR languages from the roster."""
        self.alliance_cursor.execute(
            "SELECT bear_ocr_auto_manage FROM alliancesettings WHERE alliance_id = ?",
            (alliance_id,),
        )
        row = self.alliance_cursor.fetchone()
        # Default on when unset (new system; opt-out via the toggle).
        return bool(row[0]) if row and row[0] is not None else True

    def set_ocr_auto_manage(self, alliance_id, enabled: bool) -> None:
        self.alliance_cursor.execute(
            "UPDATE alliancesettings SET bear_ocr_auto_manage = ? WHERE alliance_id = ?",
            (1 if enabled else 0, alliance_id),
        )
        self.alliance_conn.commit()

    # -------------------------------------------------------------------
    # Settings helpers (column-based, not JSON)
    # -------------------------------------------------------------------

    def get_bear_settings(self, alliance_id: int) -> dict:
        """Return bear settings dict from individual columns."""
        self.alliance_cursor.execute(
            "SELECT bear_score_channel, bear_keywords, bear_damage_range, "
            "bear_admin_only_view, bear_admin_only_add, "
            "bear_session_timeout_min, bear_auto_delete_screenshots, "
            "bear_match_all_history, bear_post_info_message, "
            "bear_pin_info_message, bear_info_message_id, bear_review_editors "
            "FROM alliancesettings WHERE alliance_id = ?",
            (alliance_id,)
        )
        row = self.alliance_cursor.fetchone()
        if not row:
            return {
                "channel_id": None,
                "keywords": [],
                "damage_range": 0,
                "admin_only_view": 0,
                "admin_only_add": 0,
                "session_timeout_min": 15,
                "auto_delete_screenshots": 1,
                "match_all_history": 0,
                "post_info_message": 1,
                "pin_info_message": 1,
                "info_message_id": None,
                "review_editors": "uploader",
            }
        return {
            "channel_id": row[0],
            "keywords": [kw.strip() for kw in row[1].split(",") if kw.strip()] if row[1] else [],
            "damage_range": row[2] or 0,
            "admin_only_view": row[3] or 0,
            "admin_only_add": row[4] or 0,
            "session_timeout_min": row[5] if row[5] is not None else 15,
            "auto_delete_screenshots": row[6] if row[6] is not None else 1,
            "match_all_history": row[7] or 0,
            "post_info_message": row[8] if row[8] is not None else 1,
            "pin_info_message": row[9] if row[9] is not None else 1,
            "info_message_id": row[10],
            "review_editors": row[11] or "uploader",
        }

    def update_bear_setting(self, alliance_id: int, column: str, value):
        """Update a single bear setting column."""
        allowed = {"bear_score_channel", "bear_keywords", "bear_damage_range",
                    "bear_admin_only_view", "bear_admin_only_add",
                    "bear_session_timeout_min", "bear_auto_delete_screenshots",
                    "bear_match_all_history", "bear_post_info_message",
                    "bear_pin_info_message", "bear_info_message_id", "bear_review_editors"}
        if column not in allowed:
            return
        self.alliance_cursor.execute(
            f"INSERT INTO alliancesettings (alliance_id, {column}) VALUES (?, ?) "
            f"ON CONFLICT(alliance_id) DO UPDATE SET {column} = excluded.{column}",
            (alliance_id, value)
        )
        self.alliance_conn.commit()

    # -------------------------------------------------------------------
    # Channel info message ("what to upload" pinned helper)
    # -------------------------------------------------------------------

    def _looks_like_bear_info_message(self, msg: discord.Message) -> bool:
        """True if this is a bot-authored bear info message (any version)."""
        if msg.author.id != self.bot.user.id:
            return False
        content = msg.content or ""
        return any(fp in content for fp in _BEAR_INFO_FINGERPRINTS)

    async def _find_bear_info_messages(self, channel) -> list:
        """Bot-authored info messages sitting pinned in the channel (current or
        stale). Pinned-only, where every version of the message has lived."""
        try:
            pins = await channel.pins()
        except (discord.Forbidden, discord.HTTPException):
            return []
        return [m for m in pins if self._looks_like_bear_info_message(m)]

    async def refresh_bear_info_message(self, alliance_id: int) -> None:
        """Post/edit/pin (or remove) the bear channel's info message to match
        the alliance's post/pin settings. Self-heals duplicates and stale pins."""
        settings = self.get_bear_settings(alliance_id)
        channel_id = settings.get("channel_id")
        if not channel_id:
            return
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            return

        ours = await self._find_bear_info_messages(channel)
        tracked_id = settings.get("info_message_id")
        if tracked_id and not any(m.id == tracked_id for m in ours):
            try:
                tracked_msg = await channel.fetch_message(tracked_id)
                if self._looks_like_bear_info_message(tracked_msg):
                    ours.append(tracked_msg)
            except (discord.NotFound, discord.Forbidden):
                pass

        # Toggled off → remove every one we found and clear the stored id.
        if not settings.get("post_info_message"):
            for m in ours:
                try:
                    await m.delete()
                except (discord.NotFound, discord.Forbidden):
                    pass
            if tracked_id:
                self.update_bear_setting(alliance_id, "bear_info_message_id", None)
            return

        content = render_bear_info_message()

        # Keep exactly one — prefer the tracked one, else the most recent.
        keep = None
        if tracked_id:
            keep = next((m for m in ours if m.id == tracked_id), None)
        if keep is None and ours:
            keep = max(ours, key=lambda m: m.created_at)
        for m in ours:
            if keep is None or m.id != keep.id:
                try:
                    await m.delete()
                except (discord.NotFound, discord.Forbidden):
                    pass

        if keep is None:
            try:
                keep = await channel.send(content)
            except discord.Forbidden:
                logger.warning(f"BearTrack: cannot post info message in channel {channel_id}")
                return
            self.update_bear_setting(alliance_id, "bear_info_message_id", keep.id)
        else:
            try:
                await keep.edit(content=content)
            except discord.Forbidden:
                return
            if keep.id != tracked_id:
                self.update_bear_setting(alliance_id, "bear_info_message_id", keep.id)

        if settings.get("pin_info_message"):
            try:
                if not keep.pinned:
                    await keep.pin(reason="Bear score channel info message")
            except discord.Forbidden:
                pass
        else:
            try:
                if keep.pinned:
                    await keep.unpin(reason="Bear info message pin toggled off")
            except discord.Forbidden:
                pass

    # -------------------------------------------------------------------
    # Permission check
    # -------------------------------------------------------------------

    async def check_bear_permission(self, interaction: discord.Interaction, alliance_id: int, action: str) -> bool:
        """
        Check if user has permission for an action on bear data.
        Actions: "view", "add", "manage"
        """
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)

        if action == "manage":
            if is_global:
                return True
            if is_admin:
                alliance_ids, _ = PermissionManager.get_admin_alliance_ids(
                    interaction.user.id, interaction.guild_id if interaction.guild else 0
                )
                if alliance_id in alliance_ids:
                    return True
            await interaction.response.send_message(
                f"{theme.deniedIcon} You don't have permission to manage settings for this alliance.",
                ephemeral=True
            )
            return False

        settings = self.get_bear_settings(alliance_id)
        key = "admin_only_add" if action == "add" else "admin_only_view"
        only_admin = settings.get(key, 0)

        if not only_admin:
            return True

        if is_global:
            return True
        if is_admin:
            alliance_ids, _ = PermissionManager.get_admin_alliance_ids(
                interaction.user.id, interaction.guild_id if interaction.guild else 0
            )
            if alliance_id in alliance_ids:
                return True

        await interaction.response.send_message(
            f"{theme.deniedIcon} You don't have permission to {action} bear damage for this alliance.",
            ephemeral=True
        )
        return False

    def can_manage_bear(self, interaction: discord.Interaction, alliance_id: int) -> bool:
        """Pure predicate (no message sent) — can this user manage this alliance's
        bear data? Used to gray/hide edit controls instead of denial ephemerals."""
        is_admin, is_global = PermissionManager.is_admin(interaction.user.id)
        if is_global:
            return True
        if is_admin:
            alliance_ids, _ = PermissionManager.get_admin_alliance_ids(
                interaction.user.id, interaction.guild_id if interaction.guild else 0)
            return alliance_id in alliance_ids
        return False

    # -------------------------------------------------------------------
    # Autocomplete helpers
    # -------------------------------------------------------------------

    async def alliance_autocomplete(self, interaction: discord.Interaction, current: str):
        def _query():
            cur = self.alliance_conn.cursor()
            cur.execute(
                "SELECT alliance_id, name FROM alliance_list WHERE name LIKE ? ORDER BY name LIMIT 20",
                (f"%{current}%",)
            )
            return cur.fetchall()
        rows = await asyncio.to_thread(_query)
        return [
            discord.app_commands.Choice(name=row[1], value=str(row[0]))
            for row in rows
        ]

    async def hunting_trap_autocomplete(self, interaction: discord.Interaction, current: str):
        return [
            discord.app_commands.Choice(name=str(n), value=n)
            for n in range(1, MAX_TRAPS + 1)
        ]

    async def player_autocomplete(self, interaction: discord.Interaction, current: str):
        """Suggest player FIDs from the alliance already picked in the
        `alliance` parameter. Returns a choice value of the FID as a string.
        """
        alliance_val = getattr(interaction.namespace, 'alliance', None)
        if not alliance_val:
            return []
        try:
            alliance_id = int(alliance_val)
        except (TypeError, ValueError):
            return []
        def _query():
            cur = self.users_conn.cursor()
            cur.execute(
                "SELECT fid, nickname FROM users WHERE alliance = ? AND nickname LIKE ? "
                "ORDER BY nickname LIMIT 25",
                (str(alliance_id), f"%{current}%"),
            )
            return cur.fetchall()
        rows = await asyncio.to_thread(_query)
        return [
            discord.app_commands.Choice(name=f"{nick} ({fid})", value=str(fid))
            for fid, nick in rows
        ]

    # -------------------------------------------------------------------
    # on_message — OCR processing
    # -------------------------------------------------------------------

    @commands.Cog.listener()
    async def on_ready(self):
        """Restore bear sessions interrupted by a crash/restart, pre-loaded with parsed events."""
        if self._resume_done:
            return
        self._resume_done = True
        # Warm matplotlib off-thread once so the first chart click doesn't stall.
        self._mpl_warmup_task = asyncio.create_task(asyncio.to_thread(_warm_matplotlib))
        from . import ocr_resume
        for key, payload in ocr_resume.load_all('bear'):
            try:
                aid = payload.get('alliance_id')
                channel, gone = await ocr_resume.resolve_channel(self.bot, payload.get('channel_id'))
                if gone or aid is None:
                    ocr_resume.delete(key)
                    continue
                if channel is None:
                    logger.warning(f"BearTrack: channel {payload.get('channel_id')} unreachable; keeping its interrupted session")
                    continue
                _today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                _hist = bool(self.get_bear_settings(aid).get("match_all_history"))
                roster = self.get_match_roster(aid, as_of_date=_today, include_history=_hist)
                session = BearSession(
                    cog=self, channel_id=payload['channel_id'], user_id=payload['user_id'],
                    alliance_id=aid, alliance_name=payload.get('alliance_name', ''),
                    roster=roster, primary_lang=payload.get('primary_lang', 'en'),
                    fallback_langs=payload.get('fallback_langs', []),
                    timeout_min=payload.get('timeout_min', 15),
                    auto_delete=payload.get('auto_delete', True))
                session.restore_events(payload)
                _active_sessions[(payload['channel_id'], payload['user_id'])] = session
                await session.resume()
            except Exception as e:
                logger.error(f"BearTrack: failed to resume session: {e}")
                ocr_resume.delete(key)

    @commands.Cog.listener()
    async def on_message(self, message):
        if message.author.bot:
            return
        if not message.content.strip() and not message.attachments:
            return

        # Check if channel is a bear_score_channel and get keywords + alliance_id
        self.alliance_cursor.execute(
            "SELECT alliance_id, bear_keywords FROM alliancesettings WHERE bear_score_channel = ?",
            (message.channel.id,)
        )
        row = self.alliance_cursor.fetchone()
        if not row:
            return
        alliance_id, keywords_raw = row

        keywords = [kw.strip() for kw in keywords_raw.split(",") if kw.strip()] if keywords_raw else []
        has_session = (message.channel.id, message.author.id) in _active_sessions
        if keywords and not has_session and not any(kw.lower() in message.content.lower() for kw in keywords):
            return

        await self.process_bear_hunt_data(message, alliance_id=int(alliance_id))

    async def process_bear_hunt_data(self, message, *, alliance_id=None):
        """Route a screenshot upload into the per-(channel, user) session."""
        image_attachments = [
            a for a in message.attachments
            if any(a.filename.lower().endswith(ext) for ext in ['.png', '.jpg', '.jpeg'])
        ]
        if not image_attachments:
            return

        key = (message.channel.id, message.author.id)
        session = _active_sessions.get(key)

        if session is None:
            if alliance_id is None:
                self.alliance_cursor.execute(
                    "SELECT alliance_id FROM alliancesettings WHERE bear_score_channel = ?",
                    (message.channel.id,),
                )
                row = self.alliance_cursor.fetchone()
                if not row:
                    return
                alliance_id = int(row[0])

            self.alliance_cursor.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)
            )
            anrow = self.alliance_cursor.fetchone()
            alliance_name = anrow[0] if anrow else f"Alliance {alliance_id}"
            # Fresh upload: the event date isn't known until review, so resolve
            # names as of today (≈ current). The opt-in history flag still applies.
            _today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            _hist = bool(self.get_bear_settings(alliance_id).get("match_all_history"))
            roster = self.get_match_roster(
                alliance_id, as_of_date=_today, include_history=_hist)
            primary_lang, _stored_fb = self.get_ocr_language_settings(alliance_id)
            # Auto-manage on → fallbacks derived from roster names (persist-on-change);
            # off → the stored manual fallbacks. auto_managed_fallbacks handles both.
            roster_names = [e[-1] for e in roster if len(e) >= 2]
            fallback_langs = auto_managed_fallbacks(
                alliance_id, roster_names, primary=primary_lang)
            fallback_langs = sorted(fallback_langs, key=lambda l: l in _LATIN_ONLY_LANGS)
            timeout_min, auto_delete = self.get_session_settings(alliance_id)

            session = BearSession(
                cog=self,
                channel_id=message.channel.id,
                user_id=message.author.id,
                alliance_id=alliance_id,
                alliance_name=alliance_name,
                roster=roster,
                primary_lang=primary_lang,
                fallback_langs=fallback_langs,
                timeout_min=timeout_min,
                auto_delete=auto_delete,
            )
            _active_sessions[key] = session

            try:
                session.session_view = BearSessionView(session)
                session.progress_msg = await message.channel.send(
                    embed=session.build_progress_embed(),
                    view=session.session_view,
                )
            except Exception as e:
                logger.warning(f"Bear hunt: could not post collecting message: {e}")

        await session.add_message(message, image_attachments)

    def get_session_settings(self, alliance_id: int) -> tuple[int, bool]:
        """Return (timeout_min, auto_delete_screenshots) for the alliance."""
        self.alliance_cursor.execute(
            "SELECT bear_session_timeout_min, bear_auto_delete_screenshots "
            "FROM alliancesettings WHERE alliance_id = ?",
            (alliance_id,),
        )
        row = self.alliance_cursor.fetchone()
        if not row:
            return 15, True
        timeout = row[0] if row[0] is not None else 15
        auto_delete = bool(row[1]) if row[1] is not None else True
        return int(timeout), auto_delete

    async def _ocr_attachment_to_result(self, image_bytes: bytes, primary_lang: str,
                                        fallback_langs: list, *, filename: str = "",
                                        roster: list | None = None,
                                        alliance_id: int | None = None,
                                        progress_callback=None,
                                        session=None) -> ImageResult:
        """OCR one screenshot (primary + fallbacks) → ImageResult.
        `progress_callback(phase, lang)` is awaited per OCR phase. When called
        with `session`, OCR engines are reused across all calls for that
        session; otherwise each call uses its own short acquire/release."""
        result = ImageResult()
        if progress_callback:
            await progress_callback('ocr', primary_lang)
        try:
            async with _get_ocr_semaphore():
                primary_boxed = await ocr_bytes_with_boxes(image_bytes, primary_lang, session=session)
            extracted_text = ' '.join(t for t, _b in primary_boxed)
        except Exception as e:
            logger.error(f"Bear OCR error ({primary_lang}) on {filename}: {e}")
            return result
        if not extracted_text.strip():
            return result

        result.ok = True
        repaired = repair_ocr_digits(extracted_text)
        logger.info(
            f"Bear OCR [{primary_lang}] ({filename}): {extracted_text!r} → {repaired!r}"
        )

        trap, rallies, damage = extract_bear_hunt_stats(repaired)
        result.trap = trap
        result.rallies = rallies
        result.total_damage = damage
        result.date = extract_hunt_date(repaired) or ""

        img_rows = {row['damage']: row for row in parse_player_rows(repaired)}

        def _score_snapshot():
            return {dmg: name_match_score(r.get('name') or '', roster)
                    for dmg, r in img_rows.items()}
        primary_filled = sum(1 for r in img_rows.values()
                             if not is_row_unfilled(r, roster))
        record_ocr_lang_run(alliance_id, primary_lang, 'primary', primary_filled)

        # Stale DB rows can list the current primary as a fallback.
        fallback_langs = [lang for lang in fallback_langs if lang != primary_lang]
        if fallback_langs and any(is_row_unfilled(r, roster) for r in img_rows.values()):
            seen_repaired_texts = {repaired}
            attempts = 0
            for fb_lang in fallback_langs:
                if attempts >= MAX_FALLBACK_ATTEMPTS:
                    logger.info(
                        f"Bear OCR: fallback budget hit ({MAX_FALLBACK_ATTEMPTS} "
                        f"useful runs), stopping early on {filename}"
                    )
                    break
                if not any(is_row_unfilled(r, roster) for r in img_rows.values()):
                    break
                if progress_callback:
                    await progress_callback('fallback', fb_lang)
                try:
                    async with _get_ocr_semaphore():
                        fb_boxed = await ocr_bytes_with_boxes(image_bytes, fb_lang, session=session)
                    fb_text = ' '.join(t for t, _b in fb_boxed)
                except Exception as e:
                    logger.warning(f"Bear OCR fallback {fb_lang} failed: {e}")
                    continue
                if not fb_text.strip():
                    continue
                fb_repaired = repair_ocr_digits(fb_text)
                if fb_repaired in seen_repaired_texts:
                    logger.info(
                        f"Bear OCR fallback [{fb_lang}] skipped: identical "
                        f"output to a previous pass"
                    )
                    record_ocr_lang_run(alliance_id, fb_lang, 'fallback', 0)
                    continue
                seen_repaired_texts.add(fb_repaired)
                logger.info(
                    f"Bear OCR fallback [{fb_lang}] ({filename}): {fb_repaired!r}"
                )
                if not _output_matches_lang_script(fb_repaired, fb_lang):
                    logger.info(
                        f"Bear OCR fallback [{fb_lang}] rejected: "
                        f"output contains no {fb_lang}-script characters"
                    )
                    record_ocr_lang_run(alliance_id, fb_lang, 'fallback', 0)
                    continue
                attempts += 1
                pre_scores = _score_snapshot()
                fb_rows = parse_player_rows(fb_repaired)
                if fb_lang in _RTL_LANGS:
                    for fr in fb_rows:
                        if fr.get('name'):
                            fr['name'] = _reverse_for_rtl(fr['name'], fb_lang)
                filled = merge_fallback_rows_by_damage(
                    img_rows, fb_rows, roster, fb_lang
                )
                if not filled:
                    filled = merge_fallback_rows_by_boxes(
                        img_rows, primary_boxed, fb_boxed, roster, fb_lang
                    )
                # Last resort: text-position anchor, only when cheap-merge and box-align both missed.
                if not filled and fb_lang not in _LATIN_ONLY_LANGS:
                    fill_unfilled_by_position(
                        img_rows, fb_repaired, fb_lang, filename, roster
                    )
                rows_improved = sum(
                    1 for dmg, r in img_rows.items()
                    if name_match_score(r.get('name') or '', roster) > pre_scores.get(dmg, 0)
                )
                record_ocr_lang_run(alliance_id, fb_lang, 'fallback', rows_improved)

        result.rows = img_rows
        return result

    async def _finalize_session(self, session: BearSession, *, timed_out: bool):
        """Build the review for the largest detected event in the session."""
        if not session.events:
            if session.progress_msg:
                embed = discord.Embed(
                    title=f"{theme.warnIcon} OCR could not read any screenshot",
                    description="No data was extracted. Please upload clearer screenshots.",
                    color=theme.emColor2,
                )
                try:
                    await session.progress_msg.edit(embed=embed, view=None)
                except Exception:
                    pass
            return

        tracker = BearAutoDeleteTracker(session.source_messages, session.auto_delete)
        today_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        primary_event = max(
            session.events,
            key=lambda ev: (ev.image_count, len(ev.merged_rows)),
        )
        dropped_events = [ev for ev in session.events if ev is not primary_event]
        dropped_screenshots = sum(ev.image_count for ev in dropped_events)

        merged_rows = dict(primary_event.merged_rows)
        merged_rows.pop(primary_event.damage_int, None)
        rows_sum = sum(r['damage'] for r in merged_rows.values())
        damage_int = primary_event.damage_int
        if rows_sum > damage_int:
            damage_int = rows_sum
        for i, row in enumerate(sorted(merged_rows.values(), key=lambda r: -r['damage'])):
            row['rank'] = i + 1

        hunt_meta = {
            'date': primary_event.date_value or today_date,
            'hunting_trap': int(primary_event.trap_value)
                if primary_event.trap_value and primary_event.trap_value.isdigit() else None,
            'rallies': int(primary_event.rallies_value)
                if primary_event.rallies_value and primary_event.rallies_value.isdigit() else None,
            'total_damage': damage_int or 0,
            'event_time': None,
        }
        sorted_rows = sorted(
            merged_rows.values(),
            key=lambda r: (r['rank'] if r['rank'] is not None else 999, -r['damage']),
        )
        existing_hunt_id, existing_rows = self.data_submit._load_existing_hunt(
            session.alliance_id, hunt_meta['date'], hunt_meta['hunting_trap'])
        review = BearHuntReviewView(
            cog=self,
            data_submit=self.data_submit,
            hunt_meta=hunt_meta,
            rows=sorted_rows,
            roster=session.roster,
            alliance_id=session.alliance_id,
            alliance_name=session.alliance_name,
            original_user_id=session.user_id,
            auto_delete_tracker=tracker,
            source_messages=session.source_messages,
            existing_hunt_id=existing_hunt_id,
            existing_rows=existing_rows,
        )
        tracker.register()

        embed = review.build_embed()
        prefixes = []
        if timed_out:
            prefixes.append(
                f"{theme.hourglassIcon} **Session timed out after "
                f"{session.timeout_min} min**. Review and Submit when ready."
            )
        if dropped_screenshots:
            prefixes.append(
                f"{theme.warnIcon} **{dropped_screenshots} screenshot"
                f"{'s' if dropped_screenshots != 1 else ''} didn't fit this "
                f"event and were ignored.** If they were from a different "
                f"hunt (different trap, rallies, or alliance total), upload "
                f"them as a separate batch."
            )
        if prefixes:
            embed.description = "\n".join(prefixes) + "\n\n" + (embed.description or "")
        if not session.any_ocr_success:
            embed.title = f"{theme.warnIcon} OCR could not read the image(s): add rows manually"

        channel = self.bot.get_channel(session.channel_id)
        if session.progress_msg is not None:
            try:
                await session.progress_msg.edit(embed=embed, view=review)
                review.message = session.progress_msg
                return
            except Exception as e:
                logger.warning(f"Bear hunt: could not edit progress into review: {e}")
        if channel:
            try:
                review.message = await channel.send(embed=embed, view=review)
            except Exception as e:
                logger.warning(f"Bear hunt: could not send review: {e}")

    # -------------------------------------------------------------------
    # Slash commands
    # -------------------------------------------------------------------

    @app_commands.command(name="bear_damage_add",
                          description="Create a bear hunt manually and add players in the review editor")
    @app_commands.autocomplete(alliance=alliance_autocomplete, hunting_trap=hunting_trap_autocomplete)
    @app_commands.describe(
        alliance="Alliance name",
        hunting_trap="Trap slot 1-4 (screenshots show 1-2; use 3-4 for extra/farm-time traps)",
        rallies="Number of rallies (optional; can be set in the editor)",
        total_damage="Total alliance damage (optional; can be set in the editor)",
        date="UTC date (YYYY-MM-DD). Defaults to today."
    )
    async def bear_damage_add(self, interaction: discord.Interaction, alliance: str, hunting_trap: int,
                              rallies: int | None = None, total_damage: int | None = None,
                              date: str | None = None):
        try:
            alliance_id = int(alliance)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid alliance selected.", ephemeral=True
            )
            return

        allowed = await self.check_bear_permission(interaction, alliance_id, "add")
        if not allowed:
            return

        if not 1 <= hunting_trap <= MAX_TRAPS:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Trap slot must be 1-{MAX_TRAPS}.", ephemeral=True
            )
            return

        if not date:
            date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

        self.alliance_cursor.execute(
            "SELECT name FROM alliance_list WHERE alliance_id = ?",
            (alliance_id,)
        )
        row = self.alliance_cursor.fetchone()
        alliance_name = row[0] if row else f"Alliance ID: {alliance_id}"

        # Open the same review editor used after a screenshot upload, but with no
        # rows — the admin adds players by ID/name via Add Player, then Submits.
        _hist = bool(self.get_bear_settings(alliance_id).get("match_all_history"))
        roster = self.get_match_roster(
            alliance_id, as_of_date=date, include_history=_hist)

        hunt_meta = {
            'date': date,
            'hunting_trap': int(hunting_trap),
            'rallies': int(rallies) if rallies else None,
            'total_damage': int(total_damage) if total_damage else 0,
            'event_time': None,
        }

        review = BearHuntReviewView(
            cog=self,
            data_submit=self.data_submit,
            hunt_meta=hunt_meta,
            rows=[],
            roster=roster,
            alliance_id=alliance_id,
            alliance_name=alliance_name,
            original_user_id=interaction.user.id,
        )
        await interaction.response.send_message(embed=review.build_embed(), view=review)
        review.message = await interaction.original_response()

    @app_commands.command(name="bear_damage_view", description="View bear damage for an alliance")
    @app_commands.autocomplete(alliance=alliance_autocomplete, hunting_trap=hunting_trap_autocomplete)
    @app_commands.describe(
        alliance="Select an alliance",
        hunting_trap="Hunting trap number",
        from_date="Start date (YYYY-MM-DD)",
        to_date="End date (YYYY-MM-DD)"
    )
    async def bear_damage_view(self, interaction: discord.Interaction, alliance: str, hunting_trap: int,
                               from_date: str | None = None, to_date: str | None = None):
        try:
            alliance_id = int(alliance)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid alliance selected.", ephemeral=True
            )
            return

        allowed = await self.check_bear_permission(interaction, alliance_id, "view")
        if not allowed:
            return

        # Reject bad free-text dates before deferring, or the interaction hangs on "thinking".
        try:
            parsed_from = datetime.strptime(from_date, "%Y-%m-%d").date() if from_date else None
            parsed_to = datetime.strptime(to_date, "%Y-%m-%d").date() if to_date else None
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid date - use YYYY-MM-DD (e.g. 2026-07-13).",
                ephemeral=True
            )
            return

        await interaction.response.defer()

        view = BearDamageView(
            data_submit=self.data_submit,
            cog=self,
            original_user_id=interaction.user.id,
            alliance_id=alliance_id,
            hunting_trap=hunting_trap,
            from_date=parsed_from,
            to_date=parsed_to
        )

        embed, file = await self.data_submit.process_view(
            alliance_id=alliance_id,
            hunting_trap=hunting_trap,
            from_date=from_date,
            to_date=to_date,
        )

        if not embed:
            await interaction.followup.send(
                f"{theme.deniedIcon} No data found for the selected parameters.", ephemeral=True
            )
            return

        # file=None is not discord.py's MISSING sentinel and crashes the send.
        if file:
            await interaction.followup.send(embed=embed, file=file, view=view)
        else:
            await interaction.followup.send(embed=embed, view=view)

    @app_commands.command(name="bear_player_history", description="Show a player's bear hunt damage history")
    @app_commands.autocomplete(alliance=alliance_autocomplete,
                               player=player_autocomplete,
                               hunting_trap=hunting_trap_autocomplete)
    @app_commands.describe(
        alliance="Alliance the player belongs to",
        player="Player (pick from the suggestions or enter an ID)",
        hunting_trap="Filter by trap (optional; both traps combined if omitted)",
    )
    async def bear_player_history(self, interaction: discord.Interaction,
                                  alliance: str, player: str,
                                  hunting_trap: int | None = None):
        try:
            alliance_id = int(alliance)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid alliance.", ephemeral=True
            )
            return

        allowed = await self.check_bear_permission(interaction, alliance_id, "view")
        if not allowed:
            return

        try:
            fid = int(player)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid player — must be an ID.", ephemeral=True
            )
            return

        await interaction.response.defer()

        self.users_cursor.execute(
            "SELECT nickname FROM users WHERE fid = ?", (fid,)
        )
        nick_row = self.users_cursor.fetchone()
        nickname = nick_row[0] if nick_row else f"ID {fid}"

        self.alliance_cursor.execute(
            "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)
        )
        an_row = self.alliance_cursor.fetchone()
        alliance_name = an_row[0] if an_row else f"Alliance {alliance_id}"

        query = (
            "SELECT h.date, bpd.damage, bpd.rank "
            "FROM bear_player_damage bpd "
            "JOIN bear_hunts h ON h.id = bpd.hunt_id "
            "WHERE h.alliance_id = ? AND bpd.fid = ?"
        )
        params = [alliance_id, fid]
        if hunting_trap:
            query += " AND h.hunting_trap = ?"
            params.append(hunting_trap)
        query += " ORDER BY h.date ASC"
        rows = self.bear_cursor.execute(query, params).fetchall()

        embed, image_file = bear_player_history_embed(
            alliance_name=alliance_name, fid=fid, nickname=nickname,
            hunting_trap=hunting_trap, rows=rows,
        )
        # file=None is not discord.py's MISSING sentinel and crashes the send.
        if image_file:
            await interaction.followup.send(embed=embed, file=image_file)
        else:
            await interaction.followup.send(embed=embed)

    # -------------------------------------------------------------------
    # Main menu entry point
    # -------------------------------------------------------------------

    def _needs_bear_setup_hint(self, user_id: int, guild_id: int) -> bool:
        """True iff none of the user's accessible alliances has a bear channel
        configured yet. Used to hide the 'new here?' hint once any in-scope
        alliance is set up — see show_bear_track_menu."""
        is_admin, is_global = PermissionManager.is_admin(user_id)
        if not is_admin:
            return False
        try:
            if is_global:
                row = self.alliance_cursor.execute(
                    "SELECT 1 FROM alliancesettings "
                    "WHERE bear_score_channel IS NOT NULL LIMIT 1"
                ).fetchone()
                return row is None

            alliance_ids, _ = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
            if not alliance_ids:
                return True
            placeholders = ','.join('?' * len(alliance_ids))
            row = self.alliance_cursor.execute(
                f"SELECT 1 FROM alliancesettings "
                f"WHERE alliance_id IN ({placeholders}) "
                f"AND bear_score_channel IS NOT NULL LIMIT 1",
                alliance_ids,
            ).fetchone()
            return row is None
        except Exception as e:
            logger.warning(f"Bear setup hint check failed: {e}")
            return False

    async def show_bear_track_menu(self, interaction: discord.Interaction):
        """Display the bear damage tracking main menu."""
        try:
            view = BearMenuView(cog=self, original_user_id=interaction.user.id)

            setup_hint = ""
            if self._needs_bear_setup_hint(
                interaction.user.id,
                interaction.guild_id if interaction.guild else 0,
            ):
                setup_hint = (
                    f"{theme.warnIcon} **New here?** Click **Bear Channel "
                    f"Setup** below to pick a channel for an ally. Until "
                    f"that's done, the bot won't process any screenshots.\n\n"
                )

            embed = discord.Embed(
                title=f"{theme.chartIcon} Bear Damage Tracking",
                description=(
                    f"Track your alliance's bear hunt damage by uploading in-game screenshots.\n\n"
                    f"{setup_hint}"
                    f"**Available Operations**\n"
                    f"{theme.upperDivider}\n"
                    f"{theme.chartIcon} **Bear Damage**\n"
                    f"└ Damage charts, top players, and per-hunt player breakdowns\n\n"
                    f"{theme.editListIcon} **Bear Channel Setup**\n"
                    f"└ Pick the channel, keywords, OCR engines and chart range\n\n"
                    f"{theme.membersIcon} **Farm Alliance**\n"
                    f"└ Link a farm/academy ally so its accounts match and roll up to the main ally\n\n"
                    f"{theme.settingsIcon} **Settings**\n"
                    f"└ Session timeout, auto-delete, and permissions\n"
                    f"{theme.lowerDivider}"
                ),
                color=theme.emColor1
            )

            await safe_edit_message(interaction, embed=embed, view=view, content=None, clear_attachments=True)

        except Exception as e:
            logger.error(f"Error in show_bear_track_menu: {e}")
            print(f"[ERROR] Error in show_bear_track_menu: {e}")
            try:
                if not interaction.response.is_done():
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} Failed to load Bear Tracking menu.", ephemeral=True
                    )
            except Exception:
                pass


# ---------------------------------------------------------------------------
# BearHuntReviewView — paginated per-row review with roster matching
# ---------------------------------------------------------------------------

_STATUS_ICONS = {
    'auto': '✅',
    'likely': '🟡',
    'ambiguous': '⚠',
    'none': '❌',
    'manual': '✏',
}

_STATUS_LABELS = {
    'auto': 'auto match',
    'likely': 'likely match',
    'ambiguous': 'ambiguous match',
    'none': 'no match',
    'manual': 'manual entry',
}


class RetryOcrLanguagePicker(discord.ui.View):
    """Ephemeral one-shot language selector shown when an admin clicks
    'Retry OCR' on a review. Picking a language drives the parent
    review's `_run_retry_ocr`."""

    def __init__(self, parent_review, current_primary):
        super().__init__(timeout=menu_timeout())
        self.parent_review = parent_review

        # Offer every configured engine except the one already in use as
        # primary — there's no point retrying with the same model.
        opts = [
            discord.SelectOption(label=label, value=code)
            for code, label in OCR_LANGUAGES if code != current_primary
        ]
        select = discord.ui.Select(placeholder="Pick an OCR engine…", options=opts)
        select.callback = self._on_pick
        self.add_item(select)

    async def _on_pick(self, interaction: discord.Interaction):
        new_primary = interaction.data['values'][0]
        await interaction.response.edit_message(
            content=(
                f"{theme.hourglassIcon} Re-running OCR with `{new_primary}`… "
                f"this can take a few seconds per screenshot."
            ),
            view=None,
        )
        await self.parent_review._run_retry_ocr(interaction, new_primary)


class RetryOcrPreviewView(discord.ui.View):
    def __init__(self, parent_review, new_primary_lang: str, proposal: dict):
        super().__init__(timeout=menu_timeout())
        self.parent_review = parent_review
        self.new_primary_lang = new_primary_lang
        self.proposal = proposal

    @discord.ui.button(label="Apply Changes", style=discord.ButtonStyle.success,
                       emoji=theme.verifiedIcon)
    async def apply(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self.parent_review._can_edit(interaction):
            return
        applied = self.parent_review._apply_retry_proposal(self.proposal)
        if self.parent_review.message is not None:
            try:
                await self.parent_review.message.edit(
                    embed=self.parent_review.build_embed(),
                    view=self.parent_review,
                )
            except Exception as e:
                logger.warning(f"Bear retry OCR apply: refresh failed: {e}")
        parts = []
        if applied['rows_added']:
            parts.append(
                f"**{applied['rows_added']}** new row"
                f"{'s' if applied['rows_added'] != 1 else ''}"
            )
        if applied['rows_upgraded']:
            parts.append(
                f"**{applied['rows_upgraded']}** match"
                f"{'es' if applied['rows_upgraded'] != 1 else ''} upgraded"
            )
        summary = " · ".join(parts) or "no rows changed"
        await interaction.response.edit_message(
            content=(
                f"{theme.verifiedIcon} Applied Re-OCR with "
                f"`{self.new_primary_lang}`: {summary}. Existing confirmed "
                f"rows left untouched."
            ),
            view=None,
        )

    @discord.ui.button(label="Discard", style=discord.ButtonStyle.danger,
                       emoji=theme.deniedIcon)
    async def discard(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await self.parent_review._can_edit(interaction):
            return
        await interaction.response.edit_message(
            content=(
                f"{theme.infoIcon} Re-OCR with `{self.new_primary_lang}` "
                f"discarded. The review below is unchanged."
            ),
            view=None,
        )


class BearHuntReviewView(discord.ui.View):
    """Review/edit OCR-extracted hunt data; submit persists to DB."""

    ROWS_PER_PAGE = 25

    def __init__(self, cog, data_submit, *, hunt_meta, rows, roster,
                 alliance_id, alliance_name, original_user_id,
                 auto_delete_tracker=None, source_messages=None,
                 existing_hunt_id=None, existing_rows=None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.data_submit = data_submit
        self.hunt_meta = hunt_meta
        self.roster = roster
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.original_user_id = original_user_id
        self.auto_delete_tracker = auto_delete_tracker
        # Used by Retry OCR to re-download attachments.
        self.source_messages = source_messages or []
        # Set when re-uploading a trap+date already on record (edit in place).
        self.existing_hunt_id = existing_hunt_id
        self.message = None
        self.page = 0
        self._tracker_resolved = False

        # Optional farm/academy roster: a fallback match pool for names the main
        # roster misses (main always wins). Empty when no farm is linked.
        self.farm_alliance_id = get_farm_link(alliance_id)
        self.farm_roster = (self.cog.get_match_roster(self.farm_alliance_id)
                            if self.farm_alliance_id else [])

        # Keep the raw OCR rows so re-targeting the slot can re-derive cleanly
        # (a bumped slot must not carry the other slot's merged-in players).
        self._ocr_rows = list(rows)
        self.rows = [self._enrich_row(r)
                     for r in self._merge_existing_rows(rows, existing_rows or [])]
        self._resolve_unique_assignments()
        self._sort_rows()
        self._build_components()

    async def _can_edit(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id == self.original_user_id:
            return True
        mode = self.cog.get_bear_settings(self.alliance_id).get("review_editors", "uploader")
        if can_edit_upload(interaction.user.id, self.original_user_id, mode,
                           self.alliance_id, interaction.guild_id):
            return True
        await interaction.response.send_message(
            f"{theme.deniedIcon} Only the person who uploaded these screenshots can edit this hunt. "
            f"Admins can change who may edit under Bear Settings.", ephemeral=True)
        return False

    def _recheck_existing(self):
        """Refresh the edit-in-place target for the current date+slot (banner + save)."""
        self.existing_hunt_id, _ = self.data_submit._load_existing_hunt(
            self.alliance_id, self.hunt_meta['date'], self.hunt_meta['hunting_trap'])

    def _apply_slot_change(self, new_slot):
        """Re-target to a different logical slot: re-check the existing hunt for
        the new slot and re-derive rows from the raw OCR rows, so bumping an
        OCR-default of 1 to a farm slot 3 can't overwrite trap 1 or drag its
        players along."""
        self.hunt_meta['hunting_trap'] = new_slot
        existing_hunt_id, existing_rows = self.data_submit._load_existing_hunt(
            self.alliance_id, self.hunt_meta['date'], new_slot)
        self.existing_hunt_id = existing_hunt_id
        self.rows = [self._enrich_row(r)
                     for r in self._merge_existing_rows(self._ocr_rows, existing_rows or [])]
        self.page = 0

    async def _notify_tracker_submit(self):
        # Cleanup must never break submit UX.
        if self.auto_delete_tracker and not self._tracker_resolved:
            self._tracker_resolved = True
            try:
                await self.auto_delete_tracker.on_submit()
            except Exception as e:
                logger.warning(f"Bear auto-delete tracker (on_submit) raised: {e}")

    async def _notify_tracker_cancel(self):
        if self.auto_delete_tracker and not self._tracker_resolved:
            self._tracker_resolved = True
            try:
                await self.auto_delete_tracker.on_cancel()
            except Exception as e:
                logger.warning(f"Bear auto-delete tracker (on_cancel) raised: {e}")

    def _enrich_row(self, raw_row):
        candidates = resolve_against_roster(
            raw_row.get('name') or '', self.roster, self.alliance_id)
        status = classify_match(candidates)
        fid = nickname = None
        if status == 'auto':
            fid, nickname, _ = candidates[0]
        return {
            'name': raw_row.get('name') or '',
            'damage': int(raw_row.get('damage') or 0),
            'rank': raw_row.get('rank'),
            'fid': fid,
            'nickname': nickname,
            'candidates': candidates,
            'status': status,
            'matched_source': None,
        }

    def _merge_existing_rows(self, new_rows, old_rows):
        """Keep the better-matching name per row when re-uploading an existing trap+date."""
        if not old_rows:
            return list(new_rows)
        used = set()
        by_dmg, by_rank = {}, {}
        for o in old_rows:
            by_dmg.setdefault(int(o['damage']), []).append(o)
            if o.get('rank') is not None:
                by_rank.setdefault(o['rank'], []).append(o)

        def take(pool):
            for o in pool:
                if id(o) not in used:
                    used.add(id(o))
                    return o
            return None

        def score(name):
            cands = resolve_against_roster(name or '', self.roster, self.alliance_id)
            return cands[0][2] if cands else 0

        merged = []
        for n in new_rows:
            # Pair by exact damage first, then by rank so one misread digit doesn't add a row.
            old = take(by_dmg.get(int(n.get('damage') or 0), []))
            if old is None and n.get('rank') is not None:
                old = take(by_rank.get(n['rank'], []))
            row = dict(n)
            if old is not None and score(old['name']) > score(n.get('name')):
                row['name'] = old['name']
            merged.append(row)
        # Players only the previous submission had (the new upload missed them).
        for o in old_rows:
            if id(o) not in used:
                merged.append({'name': o['name'], 'damage': o['damage'], 'rank': o.get('rank')})
        return merged

    def _resolve_unique_assignments(self):
        """Greedy unique-fid assignment across rows. Manual entries
        reserve their fid first, then highest-score wins."""
        assigned_fids: set = set()
        for row in self.rows:
            if row.get('status') == 'manual' and row.get('fid'):
                assigned_fids.add(row['fid'])
            else:
                row['fid'] = None
                row['nickname'] = None
                row['status'] = 'none'
                row['match_score'] = None
                row['matched_source'] = None

        candidates = []
        for row_idx, row in enumerate(self.rows):
            if row.get('status') == 'manual':
                continue
            for fid, nick, score in row.get('candidates') or []:
                candidates.append((score, row_idx, fid, nick))
        candidates.sort(key=lambda c: (-c[0], c[1]))

        for score, row_idx, fid, nick in candidates:
            row = self.rows[row_idx]
            if row.get('fid') is not None or fid in assigned_fids:
                continue
            row['fid'] = fid
            row['nickname'] = nick
            row['status'] = 'auto' if score >= MATCH_AUTO_CONFIRM else 'likely'
            row['match_score'] = score
            assigned_fids.add(fid)

        # Second chance: a row whose every candidate fid was already claimed
        # re-matches against the unassigned roster, so duplicate-name rows each
        # land on a distinct id instead of going unmatched.
        for row in self.rows:
            if row.get('status') == 'manual' or row.get('fid') is not None:
                continue
            if not row.get('candidates'):
                continue  # never matched anything — leave as a genuine no-match
            remaining = [e for e in self.roster if e[0] not in assigned_fids]
            alt = match_roster(row.get('name') or '', remaining)
            if not alt:
                continue
            fid, nick, score = alt[0]
            row['fid'] = fid
            row['nickname'] = nick
            row['status'] = 'auto' if score >= MATCH_AUTO_CONFIRM else 'likely'
            row['match_score'] = score
            assigned_fids.add(fid)

        self._resolve_farm_fallback(assigned_fids)

    def _resolve_farm_fallback(self, assigned_fids):
        """Second matching tier: rows the main roster left unmatched get one pass
        over the linked farm roster. Main always wins (only fid-less rows are
        eligible); farm fids are disjoint from main so there's no cross-pool
        conflict. Matches are tagged 'farm' and roll up to the main hunt."""
        if not self.farm_roster:
            return
        pending = []
        for idx, row in enumerate(self.rows):
            if row.get('fid') is not None or row.get('status') == 'manual':
                continue
            cands = resolve_against_roster(
                row.get('name') or '', self.farm_roster, self.farm_alliance_id)
            for fid, nick, score in cands:
                if score >= MATCH_LIKELY_MIN:
                    pending.append((score, idx, fid, nick))
        pending.sort(key=lambda c: (-c[0], c[1]))
        for score, idx, fid, nick in pending:
            row = self.rows[idx]
            if row.get('fid') is not None or fid in assigned_fids:
                continue
            row['fid'] = fid
            row['nickname'] = nick
            row['status'] = 'auto' if score >= MATCH_AUTO_CONFIRM else 'likely'
            row['match_score'] = score
            row['matched_source'] = 'farm'
            assigned_fids.add(fid)

    def _sort_rows(self):
        self.rows.sort(
            key=lambda r: (r['rank'] if r['rank'] is not None else 999, -r['damage'])
        )

    def _lookup_nickname(self, fid):
        for entry in self.roster:
            f, _match_name, _penalty, display = _roster_parts(entry)
            if f == fid:
                return display
        return None

    def _total_pages(self):
        return max(1, -(-len(self.rows) // self.ROWS_PER_PAGE))

    def build_embed(self):
        # Warnings above, button descriptors below — mirrors the post-submit
        # hunt editor's layout. `none`-with-name = roster gap and `likely` =
        # OCR captured well enough; neither counts as "unreadable".
        parts = []
        if self.existing_hunt_id is not None:
            parts.append(
                f"{theme.warnIcon} **Editing this alliance's existing Trap "
                f"{self.hunt_meta.get('hunting_trap')} hunt for {self.hunt_meta.get('date')}.** "
                f"Submitting overwrites that record; matches from the previous "
                f"submission are kept where the new screenshots came up blank. "
                f"If this is a different (e.g. farm-time) trap, change the trap slot above first."
            )
        unreadable_rows = sum(
            1 for r in self.rows
            if not is_readable_name(r.get('name') or '')
        )
        if self.rows and unreadable_rows / len(self.rows) >= 0.25:
            parts.append(
                f"{theme.warnIcon} *Many rows didn't match cleanly. "
                f"If this happens often, your OCR language may not fit your "
                f"alliance's player names. Adjust under "
                f"**Settings → Bear Tracking → OCR Languages**.*"
            )
        parts.append(
            "*Select a player to edit in the drop-down; "
            "clear the name to delete the row.*"
        )
        action_lines = [
            f"{theme.addIcon} **Add Player**\n"
            f"└ Add a missed player row manually.",
            f"{theme.editListIcon} **Edit Hunt**\n"
            f"└ Update date, trap, rallies, or total damage.",
        ]
        if self.source_messages:
            action_lines.append(
                f"{theme.globeIcon} **Retry OCR**\n"
                f"└ Re-run OCR with a different engine to catch missed rows."
            )
        action_lines.append(
            f"{theme.verifiedIcon} **Submit**\n"
            f"└ Save this hunt, including unmatched rows you can fix later."
        )
        parts.append("\n".join(action_lines))
        embed = discord.Embed(
            title=(f"{theme.editListIcon} Edit Bear Hunt"
                   if self.existing_hunt_id is not None
                   else f"{theme.chartIcon} Review Bear Hunt"),
            description="\n\n".join(parts),
            color=theme.emColor1,
        )
        embed.add_field(name="Alliance", value=self.alliance_name or f"ID {self.alliance_id}", inline=False)
        embed.add_field(name="Date", value=self.hunt_meta['date'], inline=True)
        embed.add_field(
            name="Hunting Trap",
            value=str(self.hunt_meta['hunting_trap']) if self.hunt_meta['hunting_trap'] is not None else "-",
            inline=True,
        )
        embed.add_field(
            name="Rallies",
            value=str(self.hunt_meta['rallies']) if self.hunt_meta['rallies'] is not None else "-",
            inline=True,
        )
        # Time (when set) sits under Date; Total Alliance Damage sits to its right.
        if self.hunt_meta.get('event_time'):
            embed.add_field(name="Time (UTC)", value=self.hunt_meta['event_time'], inline=True)
        embed.add_field(
            name="Total Alliance Damage",
            value=format_damage_for_embed(self.hunt_meta['total_damage']) if self.hunt_meta['total_damage'] is not None else "-",
            inline=True,
        )

        if not self.rows:
            embed.add_field(name="Players", value="*No player rows detected. Use Add Player to add manually.*", inline=False)
            return embed

        start = self.page * self.ROWS_PER_PAGE
        end = min(start + self.ROWS_PER_PAGE, len(self.rows))
        lines = []
        for i, r in enumerate(self.rows[start:end], start=start):
            rank_str = f"**#{r['rank']}**" if r['rank'] is not None else "**?**"
            icon = _STATUS_ICONS.get(r['status'], '')
            status = r['status']
            if status == 'auto':
                player = f"`{_isolate_rtl(r['nickname'])}` · `{r['fid']}`"
            elif status == 'likely':
                # Show the actually-assigned id/nick (greedy may pick a non-top
                # candidate for duplicate names) so the embed matches the dropdown.
                score = r.get('match_score')
                score_str = f" ({score}%)" if score is not None else ""
                player = f"`{_isolate_rtl(r['nickname'])}`{score_str} · `{r['fid']}`"
            elif status == 'ambiguous':
                tops = " / ".join(
                    f"`{_isolate_rtl(c[1])}` (`{c[0]}`, {c[2]}%)"
                    for c in r['candidates'][:2]
                )
                player = f"{tops}"
            elif status == 'manual':
                player = f"`{_isolate_rtl(r['nickname'])}` · `{r['fid']}`"
            else:
                cands = r.get('candidates') or []
                if cands:
                    top_fid, top_nick, score = cands[0]
                    player = f"`{_isolate_rtl(top_nick)}` ({score}%) · taken by another row"
                else:
                    name = r['name'] or "unreadable"
                    player = f"`{_isolate_rtl(name)}` — no match"
            if r.get('matched_source') == 'farm' and r.get('fid'):
                player += " · farm"
            lines.append(_ltr_line(f"{rank_str} {icon} {player} — `{format_damage_for_embed(r['damage'])}`"))

        total_pages = self._total_pages()
        header = (
            f"Players {start + 1}-{end} of {len(self.rows)}"
            if total_pages > 1 else f"Players ({len(self.rows)})"
        )
        # Discord field value limit 1024 chars; truncate and paginate if needed.
        value = "\n".join(lines)
        if len(value) > 1024:
            value = value[:1010] + "\n…(truncated)"
        embed.add_field(name=header, value=value, inline=False)

        unresolved = sum(1 for r in self.rows if r['status'] in ('none', 'ambiguous'))
        if unresolved:
            embed.set_footer(
                text=f"{unresolved} row(s) without a confirmed player will be saved "
                     f"as unmatched. Resolve them now or later from Bear Damage Records."
            )
        return embed

    def _build_components(self):
        self.clear_items()

        # Prominent trap-slot selector (row 0). Screenshots only read 1-2; the
        # admin files a farm/alt-time trap into slot 3-4 here.
        cur_slot = self.hunt_meta.get('hunting_trap')
        slot_options = []
        for s in range(1, MAX_TRAPS + 1):
            tail = "" if s <= 2 else " (farm)"
            slot_options.append(discord.SelectOption(
                label=f"Trap {s}{tail}", value=str(s), default=(s == cur_slot)))
        slot_select = discord.ui.Select(
            placeholder="Trap slot…", options=slot_options, row=0)
        slot_select.callback = self._on_slot_selected
        self.add_item(slot_select)

        if self.rows:
            start = self.page * self.ROWS_PER_PAGE
            end = min(start + self.ROWS_PER_PAGE, len(self.rows))
            options = []
            for i, r in enumerate(self.rows[start:end], start=start):
                rank_part = f"#{r['rank']}" if r['rank'] is not None else "?"
                name_part = r['nickname'] or r['name'] or "(unreadable)"
                fid_part = f" · {r['fid']}" if r.get('fid') else ""
                label = _ltr_line(f"{rank_part} {name_part}{fid_part}")[:100]
                status_label = _STATUS_LABELS.get(r['status'], r['status'])
                if r.get('matched_source') == 'farm' and r.get('fid'):
                    status_label += " · farm"
                desc = f"{format_damage_for_embed(r['damage'])} · {status_label}"[:100]
                options.append(discord.SelectOption(label=label, value=str(i), description=desc))
            select = discord.ui.Select(
                placeholder="Edit a row…",
                options=options,
                row=1,
            )
            select.callback = self._on_row_selected
            self.add_item(select)

        # Retry OCR needs source_messages to re-download attachments.
        row1 = [
            ("Add Player", theme.addIcon, discord.ButtonStyle.success, self._on_add_row, False),
            ("Edit Hunt", theme.editListIcon, discord.ButtonStyle.primary, self._on_edit_header, False),
            ("Retry OCR", theme.globeIcon, discord.ButtonStyle.secondary, self._on_retry_ocr,
             not self.source_messages),
        ]
        for label, emoji, style, cb, disabled in row1:
            btn = discord.ui.Button(label=label, emoji=emoji, style=style, row=2, disabled=disabled)
            btn.callback = cb
            self.add_item(btn)

        row2 = [
            ("Submit", theme.verifiedIcon, discord.ButtonStyle.success, self._on_submit),
            ("Cancel", theme.deniedIcon, discord.ButtonStyle.secondary, self._on_cancel),
        ]
        for label, emoji, style, cb in row2:
            btn = discord.ui.Button(label=label, emoji=emoji, style=style, row=3)
            btn.callback = cb
            self.add_item(btn)

        total_pages = self._total_pages()
        if total_pages > 1:
            prev_btn = discord.ui.Button(
                label="Prev", emoji=theme.prevIcon,
                style=discord.ButtonStyle.secondary,
                row=4, disabled=(self.page == 0),
            )
            prev_btn.callback = self._on_prev
            self.add_item(prev_btn)
            page_label = discord.ui.Button(
                label=f"Page {self.page + 1}/{total_pages}",
                style=discord.ButtonStyle.secondary,
                row=4, disabled=True,
            )
            self.add_item(page_label)
            next_btn = discord.ui.Button(
                label="Next", emoji=theme.nextIcon,
                style=discord.ButtonStyle.secondary,
                row=4, disabled=(self.page >= total_pages - 1),
            )
            next_btn.callback = self._on_next
            self.add_item(next_btn)

    async def refresh(self, interaction):
        self._resolve_unique_assignments()
        self._sort_rows()
        # Clamp page after deletions
        total_pages = self._total_pages()
        if self.page >= total_pages:
            self.page = total_pages - 1
        self._build_components()
        embed = self.build_embed()
        if interaction.response.is_done():
            await interaction.edit_original_response(embed=embed, view=self)
        else:
            await interaction.response.edit_message(embed=embed, view=self)

    async def reapply_to_message(self, message):
        """Re-render the review on its own message (for the ephemeral add-confirm)."""
        self._resolve_unique_assignments()
        self._sort_rows()
        total_pages = self._total_pages()
        if self.page >= total_pages:
            self.page = total_pages - 1
        self._build_components()
        try:
            await message.edit(embed=self.build_embed(), view=self)
        except discord.HTTPException:
            pass

    # ---------- button callbacks ----------

    async def _on_row_selected(self, interaction):
        if not await self._can_edit(interaction):
            return
        idx = int(interaction.data['values'][0])
        if idx >= len(self.rows):
            await interaction.response.send_message(
                f"{theme.deniedIcon} That row no longer exists. Please try again.",
                ephemeral=True,
            )
            return
        await interaction.response.send_modal(EditRowModal(self, idx))

    async def _on_slot_selected(self, interaction):
        if not await self._can_edit(interaction):
            return
        new_slot = int(interaction.data['values'][0])
        if new_slot != self.hunt_meta.get('hunting_trap'):
            self._apply_slot_change(new_slot)
        await self.refresh(interaction)

    async def _on_edit_header(self, interaction):
        if not await self._can_edit(interaction):
            return
        await interaction.response.send_modal(EditHeaderModal(self))

    async def _on_add_row(self, interaction):
        if not await self._can_edit(interaction):
            return
        await interaction.response.send_modal(AddRowModal(self))

    async def _on_submit(self, interaction):
        if not await self._can_edit(interaction):
            return
        errors = validate_bear_submission(
            self.hunt_meta['date'], self.hunt_meta['hunting_trap'],
            self.hunt_meta['rallies'], self.hunt_meta['total_damage'],
        )
        if errors:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Cannot submit: " + "; ".join(errors),
                ephemeral=True,
            )
            return
        seen_fids = set()
        for r in self.rows:
            if r['fid'] is None:
                continue
            if r['fid'] in seen_fids:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} ID `{r['fid']}` is assigned to more than one row. "
                    f"Resolve the duplicate before submitting.",
                    ephemeral=True,
                )
                return
            seen_fids.add(r['fid'])

        try:
            submitted = await self.data_submit.process_full_submission(
                interaction,
                hunt_meta=self.hunt_meta,
                player_rows=self.rows,
                alliance_id=self.alliance_id,
                alliance_name=self.alliance_name,
                existing_hunt_id=self.existing_hunt_id,
            )
            if submitted:
                await self._notify_tracker_submit()
                self.stop()  # resolve so a stale timeout can't deface the posted hunt
        except Exception as e:
            logger.error(f"Error in bear review submit: {e}")
            print(f"[ERROR] Error in bear review submit: {e}")
            try:
                await interaction.followup.send(
                    f"{theme.deniedIcon} Error during submission: {e}", ephemeral=True
                )
            except Exception:
                pass
            self.stop()  # resolve so a stale timeout can't later deface the message

    async def _on_cancel(self, interaction):
        if not await self._can_edit(interaction):
            return
        embed = discord.Embed(
            description=f"{theme.deniedIcon} Bear hunt review canceled.",
            color=theme.emColor2,
        )
        await interaction.response.edit_message(content=None, embed=embed, view=None)
        await self._notify_tracker_cancel()
        self.stop()

    async def on_timeout(self):
        for item in self.children:
            item.disabled = True
        if self.message is not None:
            embed = discord.Embed(
                title=f"{theme.hourglassIcon} Bear Hunt Review Expired",
                description=(
                    f"This review timed out after 2 hours of inactivity and "
                    f"can no longer be submitted. Upload the screenshots again "
                    f"to start a new review."
                ),
                color=theme.emColor2,
            )
            try:
                await self.message.edit(content=None, embed=embed, view=None)
            except Exception as e:
                logger.warning(f"Bear hunt: could not edit timed-out review message: {e}")
        await self._notify_tracker_cancel()

    async def _on_retry_ocr(self, interaction):
        """Send a single ephemeral with a language picker. The picked
        language drives `_run_retry_ocr`, which merges the new engine's
        results into the existing review (additive — never destructive)."""
        if not await self._can_edit(interaction):
            return
        if not self.source_messages:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Original screenshots aren't available for "
                f"this review (auto-deleted or external upload). Upload them "
                f"again to retry.",
                ephemeral=True,
            )
            return
        current_primary, _ = self.cog.get_ocr_language_settings(self.alliance_id)
        picker = RetryOcrLanguagePicker(self, current_primary)
        await interaction.response.send_message(
            content=(
                f"Pick an OCR engine to retry with. New rows the chosen "
                f"engine finds are **added or used to upgrade weak matches** "
                f"in the review below. Your existing confirmed rows stay "
                f"intact.\n"
                f"Your alliance's permanent OCR setting is not changed; "
                f"adjust it under **Settings → Bear Tracking → OCR Languages** "
                f"if a different engine works better."
            ),
            view=picker,
            ephemeral=True,
        )

    async def _run_retry_ocr(self, interaction, new_primary_lang: str):
        """Re-OCR all sources with `new_primary_lang` and merge results
        additively. `auto`/`manual` rows untouched; weaker rows upgraded
        only if new score > existing AND >= MATCH_LIKELY_MIN."""
        attachments = []
        for msg in self.source_messages:
            try:
                refreshed = await msg.channel.fetch_message(msg.id)
            except Exception as e:
                logger.warning(f"Bear retry OCR: source message {msg.id} unavailable: {e}")
                continue
            for att in refreshed.attachments:
                if att.filename and any(att.filename.lower().endswith(ext)
                                        for ext in ('.png', '.jpg', '.jpeg', '.webp')):
                    attachments.append(att)
        if not attachments:
            await interaction.edit_original_response(
                content=(
                    f"{theme.deniedIcon} No screenshots could be re-fetched "
                    f"from the original messages (likely deleted). Upload "
                    f"them again to retry."
                ),
                view=None,
            )
            return

        _, fallbacks = self.cog.get_ocr_language_settings(self.alliance_id)
        new_rows_by_damage: dict[int, dict] = {}
        new_trap = ""
        new_rallies = ""
        new_total = 0
        ok_count = 0
        for att in attachments:
            try:
                image_bytes = await att.read()
            except Exception as e:
                logger.warning(f"Bear retry OCR: read failed on {att.filename}: {e}")
                continue
            result = await self.cog._ocr_attachment_to_result(
                image_bytes,
                new_primary_lang,
                fallbacks,
                filename=att.filename,
                roster=self.roster,
                alliance_id=self.alliance_id,
            )
            if not result.ok:
                continue
            ok_count += 1
            if result.trap and not new_trap:
                new_trap = result.trap
            if result.rallies and not new_rallies:
                new_rallies = result.rallies
            if result.total_damage > new_total:
                new_total = result.total_damage
            for dmg, row in result.rows.items():
                existing = new_rows_by_damage.get(dmg)
                if existing is None or _better_row(existing, row, roster=self.roster):
                    new_rows_by_damage[dmg] = row

        if ok_count == 0:
            await interaction.edit_original_response(
                content=(
                    f"{theme.deniedIcon} The `{new_primary_lang}` engine "
                    f"couldn't read any of the {len(attachments)} screenshot"
                    f"{'s' if len(attachments) != 1 else ''}. Existing "
                    f"review left unchanged. Try a different engine."
                ),
                view=None,
            )
            return

        # Strip the alliance-total damage so it doesn't merge as a row.
        new_rows_by_damage.pop(new_total, None)

        proposal = self._build_retry_proposal(
            new_rows_by_damage, new_trap, new_rallies, new_total,
        )
        if not (proposal['rows_to_add']
                or proposal['rows_to_upgrade']
                or proposal['hunt_meta_updates']):
            await interaction.edit_original_response(
                content=(
                    f"{theme.warnIcon} Re-OCR with `{new_primary_lang}` "
                    f"didn't add or improve any rows. Try a different engine "
                    f"or edit unmatched rows manually."
                ),
                view=None,
            )
            return
        preview = self._format_retry_proposal_preview(new_primary_lang, proposal)
        view = RetryOcrPreviewView(self, new_primary_lang, proposal)
        await interaction.edit_original_response(content=preview, view=view)

    def _build_retry_proposal(self, new_rows_by_damage, new_trap, new_rallies, new_total):
        strong_statuses = {'auto', 'manual'}
        existing_by_damage = {r['damage']: r for r in self.rows}
        rows_to_add = []
        rows_to_upgrade = []  # (idx_in_self_rows, new_row, existing_row)
        for dmg, new_row in new_rows_by_damage.items():
            existing = existing_by_damage.get(dmg)
            if existing is None:
                rows_to_add.append(new_row)
                continue
            if existing['status'] in strong_statuses:
                continue
            existing_score = name_match_score(existing.get('name') or '', self.roster)
            new_score = name_match_score(new_row.get('name') or '', self.roster)
            if new_score > existing_score and new_score >= MATCH_LIKELY_MIN:
                idx = self.rows.index(existing)
                rows_to_upgrade.append((idx, new_row, existing))
        hunt_meta_updates = {}
        if not self.hunt_meta.get('hunting_trap') and new_trap and new_trap.isdigit():
            hunt_meta_updates['hunting_trap'] = int(new_trap)
        if not self.hunt_meta.get('rallies') and new_rallies and new_rallies.isdigit():
            hunt_meta_updates['rallies'] = int(new_rallies)
        if not self.hunt_meta.get('total_damage') and new_total:
            hunt_meta_updates['total_damage'] = new_total
        return {
            'rows_to_add': rows_to_add,
            'rows_to_upgrade': rows_to_upgrade,
            'hunt_meta_updates': hunt_meta_updates,
        }

    def _apply_retry_proposal(self, proposal):
        # Upgrades first — captured indices into self.rows must still be valid.
        rows_upgraded = 0
        for idx, new_row, _existing in proposal['rows_to_upgrade']:
            existing = self.rows[idx]
            self.rows[idx] = self._enrich_row({
                **new_row,
                'rank': existing.get('rank'),
            })
            rows_upgraded += 1
        # Then append new rows.
        rows_added = 0
        for new_row in proposal['rows_to_add']:
            self.rows.append(self._enrich_row({**new_row, 'rank': None}))
            rows_added += 1
        # Hunt meta is additive (only fills empty fields).
        for key, value in proposal['hunt_meta_updates'].items():
            self.hunt_meta[key] = value
        for i, row in enumerate(sorted(self.rows, key=lambda r: -r['damage']), start=1):
            if row.get('rank') is None:
                row['rank'] = i
        self.page = 0
        self._resolve_unique_assignments()
        self._sort_rows()
        self._build_components()
        return {'rows_added': rows_added, 'rows_upgraded': rows_upgraded}

    def _format_retry_proposal_preview(self, new_primary_lang, proposal):
        n_add = len(proposal['rows_to_add'])
        n_up = len(proposal['rows_to_upgrade'])
        meta = proposal['hunt_meta_updates']
        lines = [
            f"{theme.infoIcon} **Re-OCR with `{new_primary_lang}` — preview**",
            "",
        ]
        if n_add:
            lines.append(
                f"{theme.addIcon} **{n_add}** new row"
                f"{'s' if n_add != 1 else ''}:"
            )
            for r in proposal['rows_to_add'][:5]:
                name = (r.get('name') or '').strip() or '(unreadable)'
                dmg = format_damage_for_embed(r.get('damage', 0))
                lines.append(f"  • `{name}` — `{dmg}`")
            if n_add > 5:
                lines.append(f"  …and {n_add - 5} more")
        if n_up:
            lines.append(
                f"{theme.refreshIcon} **{n_up}** match"
                f"{'es' if n_up != 1 else ''} upgraded:"
            )
            for _idx, new_row, old in proposal['rows_to_upgrade'][:3]:
                old_name = (old.get('name') or '').strip() or '(unreadable)'
                new_name = (new_row.get('name') or '').strip() or '(unreadable)'
                lines.append(f"  • `{old_name}` → `{new_name}`")
            if n_up > 3:
                lines.append(f"  …and {n_up - 3} more")
        if meta:
            bits = [f"{k}={v}" for k, v in meta.items()]
            lines.append(f"{theme.editListIcon} Hunt info: {', '.join(bits)}")
        lines.append("")
        lines.append("**Apply** these changes, or **Discard**?")
        return "\n".join(lines)

    async def _on_prev(self, interaction):
        if not await self._can_edit(interaction):
            return
        if self.page > 0:
            self.page -= 1
        await self.refresh(interaction)

    async def _on_next(self, interaction):
        if not await self._can_edit(interaction):
            return
        if self.page < self._total_pages() - 1:
            self.page += 1
        await self.refresh(interaction)


def _normalize_event_time(raw):
    """Blank -> None; a valid H:MM/HH:MM -> zero-padded 'HH:MM'; else ValueError."""
    s = (raw or "").strip()
    if not s:
        return None
    m = re.fullmatch(r'(\d{1,2}):(\d{2})', s)
    if not m:
        raise ValueError("time must be HH:MM")
    hh, mm = int(m.group(1)), int(m.group(2))
    if hh > 23 or mm > 59:
        raise ValueError("time out of range")
    return f"{hh:02d}:{mm:02d}"


def _sync_hunt_attendance(cog, hunt_id, alliance_name=None):
    """Mirrors a saved hunt and its matched players into an attendance event.
    Best-effort: a failure must never undo the saved hunt."""
    try:
        from .attendance_ocr_parsers import sync_bear_attendance_event
        alliance_id, date, hunting_trap, event_time = cog.bear_cursor.execute(
            "SELECT alliance_id, date, hunting_trap, event_time FROM bear_hunts WHERE id = ?", (hunt_id,)).fetchone()
        players = cog.bear_cursor.execute(
            "SELECT fid, COALESCE(resolved_nickname, raw_name, ''), damage FROM bear_player_damage "
            "WHERE hunt_id = ? AND fid IS NOT NULL", (hunt_id,)).fetchall()
        if alliance_name is None:
            row = cog.alliance_conn.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()
            alliance_name = row[0] if row else ""
        sync_bear_attendance_event(
            alliance_id=alliance_id, hunt_id=hunt_id, date=date, hunting_trap=hunting_trap, event_time=event_time,
            alliance_name=alliance_name,
            participants=[{'fid': fid, 'name': name, 'damage': damage} for fid, name, damage in players])
    except Exception as e:
        logger.error(f"Bear attendance sync failed for hunt {hunt_id}: {e}")
        print(f"[ERROR] Bear attendance sync failed for hunt {hunt_id}: {e}")


class EditHeaderModal(discord.ui.Modal):
    """Edit the hunt-level header fields (date / trap / rallies / total / time)."""

    def __init__(self, review_view: BearHuntReviewView):
        super().__init__(title="Edit Bear Hunt Info")
        self.review_view = review_view
        meta = review_view.hunt_meta
        self.date_input = discord.ui.TextInput(
            label="Date (YYYY-MM-DD)", default=meta['date'] or "", max_length=10,
        )
        self.trap_input = discord.ui.TextInput(
            label=f"Trap slot (1-{MAX_TRAPS})",
            placeholder="1-2 = main; 3-4 = extra/farm-time traps",
            default=str(meta['hunting_trap']) if meta['hunting_trap'] else "",
            max_length=2,
        )
        self.rallies_input = discord.ui.TextInput(
            label="Rallies",
            default=str(meta['rallies']) if meta['rallies'] else "",
            required=False, max_length=4,
        )
        self.total_input = discord.ui.TextInput(
            label="Total Damage",
            default=format_damage_for_embed(meta['total_damage']) if meta['total_damage'] else "",
            max_length=30,
        )
        self.time_input = discord.ui.TextInput(
            label="Time (UTC, optional) - HH:MM",
            default=meta.get('event_time') or "",
            required=False, max_length=5,
        )
        for item in (self.date_input, self.trap_input, self.rallies_input,
                     self.total_input, self.time_input):
            self.add_item(item)

    async def on_submit(self, interaction):
        try:
            dt = datetime.strptime(self.date_input.value.strip(), "%Y-%m-%d")
            date_norm = dt.strftime("%Y-%m-%d")
        except Exception:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Date must be YYYY-MM-DD.", ephemeral=True,
            )
            return
        try:
            trap = int(self.trap_input.value)
            if not 1 <= trap <= MAX_TRAPS:
                raise ValueError
        except Exception:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Trap slot must be 1-{MAX_TRAPS}.", ephemeral=True,
            )
            return
        rallies = None
        if self.rallies_input.value.strip():
            try:
                rallies = int(self.rallies_input.value)
            except Exception:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Rallies must be a whole number.", ephemeral=True,
                )
                return
        try:
            event_time = _normalize_event_time(self.time_input.value)
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Time must be HH:MM (24-hour UTC), or blank.",
                ephemeral=True,
            )
            return
        old_trap = self.review_view.hunt_meta.get('hunting_trap')
        old_date = self.review_view.hunt_meta.get('date')
        self.review_view.hunt_meta = {
            'date': date_norm,
            'hunting_trap': trap,
            'rallies': rallies,
            'total_damage': bear_damage(self.total_input.value),
            'event_time': event_time,
        }
        # Keep the edit-in-place target and rows honest when the slot/date move.
        if trap != old_trap:
            self.review_view._apply_slot_change(trap)
        elif date_norm != old_date:
            self.review_view._recheck_existing()
        await self.review_view.refresh(interaction)


class EditRowModal(discord.ui.Modal):
    """Edit a single player row. Blank player field deletes the row."""

    def __init__(self, review_view: BearHuntReviewView, row_idx: int):
        row = review_view.rows[row_idx]
        title = f"Edit Row {row_idx + 1}"
        if row.get('fid'):
            title += f" · ID {row['fid']}"
        super().__init__(title=title[:45])
        self.review_view = review_view
        self.row_idx = row_idx
        current_player = row['nickname'] or row['name'] or ''
        self.player_input = discord.ui.TextInput(
            label="Player (ID or name — blank to delete)",
            default=current_player, required=False, max_length=80,
        )
        self.damage_input = discord.ui.TextInput(
            label="Damage", default=format_damage_for_embed(row['damage']),
            required=True, max_length=30,
        )
        self.rank_input = discord.ui.TextInput(
            label="Rank (optional)",
            default=str(row['rank']) if row['rank'] is not None else "",
            required=False, max_length=3,
        )
        self.name_input = new_member_name_input(row.get('name'), row.get('fid'))
        self.add_item(self.player_input)
        self.add_item(self.damage_input)
        self.add_item(self.rank_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction):
        if self.row_idx >= len(self.review_view.rows):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Row no longer exists.", ephemeral=True,
            )
            return
        # Edit-only behaviour: blank player field deletes the row.
        if not self.player_input.value.strip():
            del self.review_view.rows[self.row_idx]
            await self.review_view.refresh(interaction)
            return
        damage, rank, err = _parse_damage_rank(self.damage_input.value, self.rank_input.value)
        if err:
            await interaction.response.send_message(f"{theme.deniedIcon} {err}", ephemeral=True)
            return
        # Shared resolver: roster match, or state-confirm + add-to-alliance for an unknown ID.
        edit_row = self.review_view.rows[self.row_idx]
        await _resolve_and_apply(
            interaction, self.review_view, row_id=self.row_idx,
            text=self.player_input.value, damage=damage, rank=rank,
            raw_name=edit_row.get('name'),
            current_fid=edit_row.get('fid'),
            current_name=edit_row.get('nickname') or edit_row.get('name'),
            new_name=self.name_input.value,
        )


class AddRowModal(discord.ui.Modal):
    """Add a new player row manually (e.g. for rows OCR missed entirely)."""

    def __init__(self, review_view: BearHuntReviewView):
        super().__init__(title="Add Player Row")
        self.review_view = review_view
        self.player_input = discord.ui.TextInput(
            label="Player (ID or name)", required=True, max_length=80,
        )
        self.damage_input = discord.ui.TextInput(
            label="Damage", required=True, max_length=30,
        )
        self.rank_input = discord.ui.TextInput(
            label="Rank (optional)", required=False, max_length=3,
        )
        self.name_input = new_member_name_input()
        self.add_item(self.player_input)
        self.add_item(self.damage_input)
        self.add_item(self.rank_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction):
        text = self.player_input.value.strip()
        if not text:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Player is required.", ephemeral=True)
            return
        damage, rank, err = _parse_damage_rank(self.damage_input.value, self.rank_input.value)
        if err:
            await interaction.response.send_message(f"{theme.deniedIcon} {err}", ephemeral=True)
            return
        # Shared resolver: roster match, or state-confirm + add-to-alliance for an unknown ID.
        await _resolve_and_apply(
            interaction, self.review_view, row_id=None,
            text=text, damage=damage, rank=rank, raw_name=text,
            new_name=self.name_input.value,
        )


_QUOTE_PAIRS = (('"', '"'), ("'", "'"), ('“', '”'), ('‘', '’'))


def _strip_name_quotes(text):
    """(clean_text, forced_name). Quotes force name-not-ID resolution, so a
    digit-only username like "517" can be entered as a name."""
    t = (text or "").strip()
    for lo, hi in _QUOTE_PAIRS:
        if len(t) >= 2 and t[0] == lo and t[-1] == hi:
            return t[1:-1].strip(), True
    return t, False


def _resolve_player(text, roster, force_name=False):
    """Resolve `text` (FID-digits or a name) to (fid, nickname, candidates)
    against the roster. `force_name` resolves an all-digit string as a name.
    """
    if text.isdigit() and not force_name:
        fid = int(text)
        # roster entries may be (fid, nick) or (fid, match_name, penalty, display)
        for entry in roster:
            if entry[0] == fid:
                nick = entry[-1]
                return fid, nick, [(fid, nick, 100)]
        return None, None, []
    matches = match_roster(text, roster)
    if not matches:
        return None, None, []
    fid, nick, _ = matches[0]
    return fid, nick, matches


def _parse_damage_rank(damage_text, rank_text):
    """(damage, rank, error) — error is None on success. Player resolution is
    handled separately by `_resolve_and_apply` (roster + game-API add)."""
    try:
        damage = bear_damage(damage_text)
        if damage <= 0:
            raise ValueError()
    except Exception:
        return None, None, "Invalid damage value."
    rank = None
    rank_clean = (rank_text or '').strip()
    if rank_clean:
        try:
            rank = int(rank_clean)
        except ValueError:
            return None, None, "Rank must be a whole number."
    return damage, rank, None


# ---------------------------------------------------------------------------
# BearMenuView — main navigation
# ---------------------------------------------------------------------------

def _bear_viewer_embed() -> discord.Embed:
    """The Bear Damage Viewer landing embed — shown until an alliance is picked.
    Lists each control with a one-line description, matching the bot's menu style."""
    return discord.Embed(
        title=f"{theme.chartIcon} Bear Damage Viewer",
        description=(
            f"Pick an alliance to load its damage chart.\n\n"
            f"**Controls**\n"
            f"{theme.upperDivider}\n"
            f"{theme.bearTrapIcon} **Trap slots / All Traps**\n"
            f"└ Choose which trap to chart (slots 3-4 are extra/farm-time traps)\n\n"
            f"{theme.calendarIcon} **Time Range**\n"
            f"└ Set the chart date window (default: last 3 months)\n\n"
            f"{theme.medalIcon} **Top Players**\n"
            f"└ Leaderboard by total, hunts, or average damage\n\n"
            f"{theme.documentIcon} **Hunts**\n"
            f"└ Browse and manage individual hunts and their players\n"
            f"{theme.lowerDivider}"
        ),
        color=theme.emColor1,
    )


class BearMenuView(discord.ui.View):
    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id

    @discord.ui.button(label="Bear Damage", style=discord.ButtonStyle.primary, emoji=theme.chartIcon, row=1)
    async def view_bear_damage(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_interaction_user(interaction, self.original_user_id):
            return

        view = BearDamageView(
            data_submit=self.cog.data_submit,
            cog=self.cog,
            original_user_id=self.original_user_id,
        )

        embed = _bear_viewer_embed()

        await safe_edit_message(interaction, embed=embed, view=view, content=None, clear_attachments=True)

    @discord.ui.button(label="Bear Channel Setup", style=discord.ButtonStyle.success, emoji=theme.editListIcon, row=1)
    async def bear_channel_setup(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You need admin permissions to set the bear channel.",
                ephemeral=True
            )
            return
        view = BearChannelSetupView(cog=self.cog, original_user_id=self.original_user_id)
        await safe_edit_message(
            interaction, embed=view._build_embed(), view=view, content=None,
        )

    @discord.ui.button(label="Farm Alliance", style=discord.ButtonStyle.success, emoji=theme.membersIcon, row=1)
    async def farm_alliance(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You need admin permissions to link a farm alliance.",
                ephemeral=True
            )
            return
        view = BearFarmLinkView(cog=self.cog, original_user_id=self.original_user_id)
        await safe_edit_message(interaction, embed=view._build_embed(), view=view, content=None)

    @discord.ui.button(label="Settings", style=discord.ButtonStyle.secondary, emoji=theme.settingsIcon, row=2)
    async def settings(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_interaction_user(interaction, self.original_user_id):
            return

        is_admin, _ = PermissionManager.is_admin(interaction.user.id)
        if not is_admin:
            await interaction.response.send_message(
                f"{theme.deniedIcon} You need admin permissions to access bear settings.",
                ephemeral=True
            )
            return

        view = BearSettingsView(cog=self.cog, original_user_id=self.original_user_id)
        embed = view._build_embed()
        await safe_edit_message(interaction, embed=embed, view=view, content=None)

    @discord.ui.button(label="Main Menu", style=discord.ButtonStyle.secondary, emoji=theme.homeIcon, row=2)
    async def main_menu(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        main_menu_cog = self.cog.bot.get_cog("MainMenu")
        if main_menu_cog:
            await main_menu_cog.show_main_menu(interaction)
        else:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Main menu not available.", ephemeral=True
            )


# ---------------------------------------------------------------------------
# AllianceSelect — reusable alliance dropdown
# ---------------------------------------------------------------------------

class AllianceSelect(discord.ui.Select):
    def __init__(self, parent_view, options: list[discord.SelectOption], action: str):
        self.parent_view = parent_view
        self.action = action
        for opt in options:
            opt.default = (parent_view.alliance_id is not None and int(opt.value) == parent_view.alliance_id)

        super().__init__(
            placeholder="Select an alliance",
            min_values=1,
            max_values=1,
            options=options if options else [discord.SelectOption(label="No alliances", value="__none__")]
        )

    async def callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.parent_view.original_user_id):
            return
        try:
            new_alliance_id = int(self.values[0])

            allowed = await self.parent_view.cog.check_bear_permission(
                interaction, new_alliance_id, self.action
            )
            if not allowed:
                return

            self.parent_view.alliance_id = new_alliance_id

            for opt in self.options:
                opt.default = (int(opt.value) == self.parent_view.alliance_id)

            if hasattr(self.parent_view, "on_alliance_selected"):
                await self.parent_view.on_alliance_selected(interaction)
            elif hasattr(self.parent_view, "try_redraw"):
                await self.parent_view.try_redraw(interaction)

        except Exception as e:
            logger.error(f"Error in AllianceSelect callback: {e}")
            print(f"[ERROR] Error in AllianceSelect callback: {e}")
            try:
                reply = (interaction.followup.send if interaction.response.is_done()
                         else interaction.response.send_message)
                await reply(f"{theme.deniedIcon} This alliance couldn't be shown. The bot's log has the details.",
                            ephemeral=True)
            except Exception:
                pass


def build_alliance_options(alliance_conn) -> list[discord.SelectOption]:
    """Build alliance select options from DB."""
    cursor = alliance_conn.cursor()
    cursor.execute("SELECT alliance_id, name FROM alliance_list ORDER BY name ASC LIMIT 25")
    rows = cursor.fetchall()
    return [discord.SelectOption(label=name, value=str(aid)) for aid, name in rows]


class BearFarmLinkView(discord.ui.View):
    """Link an optional farm/academy alliance to a main alliance so the farm's
    roster becomes a fallback match pool for the main alliance's bear OCR. Damage
    still rolls up to the main alliance."""

    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.main_alliance_id = None
        self._build_components()

    def _alliance_name(self, alliance_id):
        row = self.cog.alliance_cursor.execute(
            "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)).fetchone()
        return row[0] if row else f"ID {alliance_id}"

    def _build_embed(self):
        lines = [
            "Match extra farm/alt-time trap accounts against a second alliance so "
            "their bear damage still counts for the main alliance. The main roster "
            "is always matched first; the farm roster only fills in names it misses.",
            "",
        ]
        if self.main_alliance_id is None:
            lines.append("Pick a **main alliance** to see or set its farm link.")
        else:
            farm_id = get_farm_link(self.main_alliance_id)
            farm_txt = self._alliance_name(farm_id) if farm_id else "*none*"
            lines.append(f"**Main:** {self._alliance_name(self.main_alliance_id)}")
            lines.append(f"**Farm:** {farm_txt}")
            lines.append("")
            lines.append("Pick a **farm alliance** to link, or **Clear link** to remove it.")
        return discord.Embed(
            title=f"{theme.membersIcon} Bear Farm Alliance",
            description="\n".join(lines),
            color=theme.emColor1,
        )

    def _build_components(self):
        self.clear_items()
        options = build_alliance_options(self.cog.alliance_conn)

        main_opts = [discord.SelectOption(
            label=o.label, value=o.value,
            default=(self.main_alliance_id is not None and int(o.value) == self.main_alliance_id))
            for o in options]
        main_select = discord.ui.Select(
            placeholder="Main alliance…",
            options=main_opts or [discord.SelectOption(label="No alliances", value="__none__")],
            row=0)
        main_select.callback = self._on_main
        self.add_item(main_select)

        if self.main_alliance_id is not None:
            cur_farm = get_farm_link(self.main_alliance_id)
            farm_opts = [discord.SelectOption(
                label=o.label, value=o.value,
                default=(cur_farm is not None and int(o.value) == cur_farm))
                for o in options if int(o.value) != self.main_alliance_id]
            farm_select = discord.ui.Select(
                placeholder="Farm alliance…",
                options=farm_opts or [discord.SelectOption(label="No other alliances", value="__none__")],
                row=1, disabled=not farm_opts)
            farm_select.callback = self._on_farm
            self.add_item(farm_select)

            clear_btn = discord.ui.Button(
                label="Clear link", emoji=theme.trashIcon,
                style=discord.ButtonStyle.danger, row=2, disabled=(cur_farm is None))
            clear_btn.callback = self._on_clear
            self.add_item(clear_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon, style=discord.ButtonStyle.secondary, row=2)
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    async def _refresh(self, interaction):
        self._build_components()
        await safe_edit_message(interaction, embed=self._build_embed(), view=self, content=None)

    async def _on_main(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        val = interaction.data['values'][0]
        if val == "__none__":
            return
        mid = int(val)
        if not await self.cog.check_bear_permission(interaction, mid, "manage"):
            return
        self.main_alliance_id = mid
        await self._refresh(interaction)

    async def _on_farm(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        val = interaction.data['values'][0]
        if val == "__none__":
            return
        set_farm_link(self.main_alliance_id, int(val))
        await self._refresh(interaction)

    async def _on_clear(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        clear_farm_link(self.main_alliance_id)
        await self._refresh(interaction)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await self.cog.show_bear_track_menu(interaction)


# ---------------------------------------------------------------------------
# BearDamageView — view damage graph with filters
# ---------------------------------------------------------------------------

class BearDamageView(discord.ui.View):
    PRESET_LABELS = {
        'this_month': 'This Month',
        'last_month': 'Last Month',
        '3m':         '3 Months',
        '1y':         '1 Year',
        'all':        'All Time',
    }

    def __init__(self, data_submit, *, cog, original_user_id,
                 alliance_id: int | None = None, hunting_trap: int | None = None,
                 from_date: date | None = None, to_date: date | None = None):
        super().__init__(timeout=menu_timeout())
        self.data_submit = data_submit
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliance_id = alliance_id
        self.hunting_trap = hunting_trap or 1
        self.from_date = from_date
        self.to_date = to_date
        # `preset = None` means custom range from the modal.
        if from_date is None and to_date is None:
            self.preset: str | None = '3m'
            self._apply_preset(self.preset)
        else:
            self.preset = None
        self._build_components()

    def _apply_preset(self, preset_name: str):
        today = datetime.now(timezone.utc).date()
        if preset_name == 'this_month':
            self.from_date = today.replace(day=1)
            self.to_date = today
        elif preset_name == 'last_month':
            first_of_this = today.replace(day=1)
            last_month_end = first_of_this - timedelta(days=1)
            self.from_date = last_month_end.replace(day=1)
            self.to_date = last_month_end
        elif preset_name == '3m':
            self.from_date = today - timedelta(days=90)
            self.to_date = today
        elif preset_name == '1y':
            self.from_date = today - timedelta(days=365)
            self.to_date = today
        elif preset_name == 'all':
            # process_view treats None as 'first/last record for this
            # alliance+trap'.
            self.from_date = None
            self.to_date = None
        self.preset = preset_name

    def _build_components(self):
        self.clear_items()
        options = build_alliance_options(self.cog.alliance_conn)
        for opt in options:
            opt.default = (int(opt.value) == (self.alliance_id or 0))
        self.add_item(AllianceSelect(self, options, action="view"))

        # Only show a button per trap slot that actually has data; a lone slot
        # needs no "All Traps" toggle. Snap the selection to a real slot so the
        # default (1) doesn't render an empty chart for an alliance with no trap 1.
        real_slots = alliance_trap_slots(self.alliance_id)
        slots = real_slots or [1, 2]
        if isinstance(self.hunting_trap, int) and real_slots and self.hunting_trap not in real_slots:
            self.hunting_trap = real_slots[0]
        trap_buttons = [(s, f"Trap {s}", theme.bearTrapIcon) for s in slots]
        if len(slots) > 1:
            trap_buttons.append(('both', "All Traps", theme.chartIcon))
        for trap, label, emoji in trap_buttons:
            btn = discord.ui.Button(
                label=label,
                emoji=emoji,
                style=(discord.ButtonStyle.success if self.hunting_trap == trap
                       else discord.ButtonStyle.secondary),
                row=1,
            )
            btn.callback = self._make_trap_cb(trap)
            self.add_item(btn)

        # Time Range moves to row 2: up to 4 traps + All Traps fill row 1.
        has_alliance = self.alliance_id is not None
        range_btn = discord.ui.Button(
            label=f"Time Range: {self._range_label()}",
            emoji=theme.calendarIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        range_btn.callback = self._on_time_range
        self.add_item(range_btn)

        leaderboard_btn = discord.ui.Button(
            label="Top Players", emoji=theme.medalIcon,
            style=discord.ButtonStyle.primary, row=2,
            disabled=not has_alliance,
        )
        leaderboard_btn.callback = self._on_leaderboard
        self.add_item(leaderboard_btn)

        hunts_btn = discord.ui.Button(
            label="Hunts", emoji=theme.documentIcon,
            style=discord.ButtonStyle.primary, row=2,
            disabled=not has_alliance,
        )
        hunts_btn.callback = self._on_hunts
        self.add_item(hunts_btn)

        back_btn = discord.ui.Button(
            label="Back", emoji=theme.backIcon,
            style=discord.ButtonStyle.secondary, row=2,
        )
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    def _range_label(self) -> str:
        if self.preset and self.preset in self.PRESET_LABELS:
            return self.PRESET_LABELS[self.preset]
        return "Custom"

    async def _on_time_range(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        view = BearTimeRangeView(self)
        await safe_edit_message(interaction, embed=view.build_embed(), view=view,
                                content=None, clear_attachments=True)

    async def _on_hunts(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not self.alliance_id:
            return
        view = BearDamageEditView(
            cog=self.cog, original_user_id=self.original_user_id,
            alliance_id=self.alliance_id, chart_view=self)
        await view.open(interaction)

    async def _on_leaderboard(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not self.alliance_id:
            await interaction.response.send_message(
                f"{theme.warnIcon} Pick an alliance first.", ephemeral=True)
            return
        if not await self.cog.check_bear_permission(interaction, self.alliance_id, "view"):
            return
        self.cog.alliance_cursor.execute(
            "SELECT name FROM alliance_list WHERE alliance_id = ?", (self.alliance_id,))
        arow = self.cog.alliance_cursor.fetchone()
        alliance_name = arow[0] if arow else f"Alliance ID: {self.alliance_id}"
        from_str = self.from_date.strftime("%Y-%m-%d") if self.from_date else None
        to_str = self.to_date.strftime("%Y-%m-%d") if self.to_date else None
        view = BearLeaderboardView(
            cog=self.cog, original_user_id=self.original_user_id,
            alliance_id=self.alliance_id, alliance_name=alliance_name,
            hunting_trap=self.hunting_trap, from_date=from_str, to_date=to_str,
            chart_view=self)
        await interaction.response.edit_message(
            embed=view.build_embed(), view=view, attachments=[])

    def _make_trap_cb(self, trap: int):
        async def _cb(interaction: discord.Interaction):
            if not await check_interaction_user(interaction, self.original_user_id):
                return
            if self.hunting_trap == trap:
                await interaction.response.defer()
                return
            self.hunting_trap = trap
            await self.try_redraw(interaction)
        return _cb

    async def _on_back(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await self.cog.show_bear_track_menu(interaction)

    async def try_redraw(self, interaction: discord.Interaction):
        # Chart render (matplotlib) can exceed the 3s ack window — defer first.
        if not interaction.response.is_done():
            await interaction.response.defer()
        self._build_components()
        if not self.alliance_id:
            await interaction.edit_original_response(
                embed=_bear_viewer_embed(), attachments=[], view=self,
            )
            return
        from_str = self.from_date.strftime("%Y-%m-%d") if self.from_date else None
        to_str = self.to_date.strftime("%Y-%m-%d") if self.to_date else None
        embed, file = await self.data_submit.process_view(
            alliance_id=self.alliance_id,
            hunting_trap=self.hunting_trap,
            from_date=from_str,
            to_date=to_str,
        )
        if not embed:
            trap_label = "All Traps" if self.hunting_trap == 'both' else f"Trap {self.hunting_trap}"
            empty = discord.Embed(
                title=f"{theme.warnIcon} No data for this range",
                description=(
                    f"There are no recorded hunts for {trap_label} in the selected time range.\n"
                    f"Try a different preset or change the **Time Range**."
                ),
                color=theme.emColor2,
            )
            await interaction.edit_original_response(
                embed=empty, attachments=[], view=self,
            )
            return
        await interaction.edit_original_response(
            embed=embed, attachments=[file] if file else [], view=self,
        )


# ---------------------------------------------------------------------------
# BearTimeRangeView — time-range picker subview for the chart
# ---------------------------------------------------------------------------

class BearTimeRangeView(discord.ui.View):
    """Preset/custom range picker. Applies to the chart view and returns to it."""

    PRESETS = [('this_month', 'This Month'), ('last_month', 'Last Month'),
               ('3m', '3 Months'), ('1y', '1 Year'), ('all', 'All Time')]

    def __init__(self, chart_view: 'BearDamageView'):
        super().__init__(timeout=menu_timeout())
        self.chart = chart_view
        self.original_user_id = chart_view.original_user_id
        self._build_components()

    def build_embed(self) -> discord.Embed:
        return discord.Embed(
            title=f"{theme.calendarIcon} Time Range",
            description=(
                "Pick the range for the damage chart (default is last 3 months).\n"
                f"{theme.upperDivider}\n"
                f"Choose a preset, or **Custom** for an exact date range.\n"
                f"{theme.lowerDivider}"),
            color=theme.emColor1)

    def _build_components(self):
        self.clear_items()
        for i, (preset, label) in enumerate(self.PRESETS):
            btn = discord.ui.Button(
                label=label, row=0 if i < 3 else 1,
                style=(discord.ButtonStyle.success if self.chart.preset == preset
                       else discord.ButtonStyle.secondary))
            btn.callback = self._make_preset_cb(preset)
            self.add_item(btn)
        custom_btn = discord.ui.Button(
            label="Custom", emoji=theme.editListIcon, row=1,
            style=(discord.ButtonStyle.success if self.chart.preset is None
                   else discord.ButtonStyle.secondary))
        custom_btn.callback = self._on_custom
        self.add_item(custom_btn)
        back_btn = discord.ui.Button(label="Back", emoji=theme.backIcon,
                                     style=discord.ButtonStyle.secondary, row=2)
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    def _make_preset_cb(self, preset):
        async def _cb(interaction: discord.Interaction):
            if not await check_interaction_user(interaction, self.original_user_id):
                return
            self.chart._apply_preset(preset)
            self.chart._build_components()
            await self.chart.try_redraw(interaction)
        return _cb

    async def _on_custom(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await interaction.response.send_modal(DateRangeModal(self.chart))

    async def _on_back(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.chart._build_components()
        await self.chart.try_redraw(interaction)


# ---------------------------------------------------------------------------
# BearDamageEditView — edit/delete records
# ---------------------------------------------------------------------------

class BearDamageEditView(discord.ui.View):
    """Unified Hunts view, entered from the chart with an alliance pre-selected.
    Pick a hunt → its players show inline with a row-edit dropdown + Add Player.
    Edit controls appear only when the user can manage this alliance; otherwise
    it's a read-only browser."""

    PLAYER_PAGE = 20  # < 25 so the row-edit select never exceeds Discord's cap

    def __init__(self, cog, original_user_id, alliance_id=None, chart_view=None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.chart_view = chart_view
        self.alliance_id: int | None = alliance_id
        self.alliance_name: str | None = None
        self.can_manage = False
        self.roster: list = []
        self._records: list = []
        self.selected_record_id: int | None = None
        self.date: str | None = None
        self.hunting_trap: int | None = None
        self.rallies: int | None = None
        self.total_damage: int | None = None
        self.players: list = []
        self.page = 0
        self._note: str | None = None  # transient one-shot banner (e.g. re-match result)

    @property
    def hunt_id(self):
        return self.selected_record_id

    async def open(self, interaction: discord.Interaction):
        """Entry point from the chart view: load the alliance's hunts and show."""
        if self.alliance_id is not None:
            self.can_manage = self.cog.can_manage_bear(interaction, self.alliance_id)
            self.roster = self.cog.get_alliance_roster(self.alliance_id)
            try:
                self.cog.alliance_cursor.execute(
                    "SELECT name FROM alliance_list WHERE alliance_id = ?",
                    (self.alliance_id,))
                arow = self.cog.alliance_cursor.fetchone()
                self.alliance_name = arow[0] if arow else None
            except Exception as e:
                logger.warning(f"Bear edit view: could not resolve alliance name: {e}")
                self.alliance_name = None
            self._load_records()
        self._build_components()
        await safe_edit_message(
            interaction, embed=self.build_record_embed(), view=self,
            content=None, clear_attachments=True)

    def _load_records(self):
        try:
            self._records = self.cog.bear_cursor.execute(
                "SELECT id, hunting_trap, date FROM bear_hunts WHERE alliance_id = ? "
                "ORDER BY date DESC LIMIT 25",
                (self.alliance_id,)).fetchall()
        except Exception as e:
            logger.error(f"Failed to fetch records: {e}")
            print(f"[ERROR] Failed to fetch records: {e}")
            self._records = []

    def _load_players(self):
        if not self.selected_record_id:
            self.players = []
            return
        try:
            rows = self.cog.bear_cursor.execute(
                "SELECT id, fid, raw_name, resolved_nickname, damage, rank "
                "FROM bear_player_damage WHERE hunt_id = ? "
                "ORDER BY CASE WHEN rank IS NULL THEN 1 ELSE 0 END, rank ASC, damage DESC",
                (self.selected_record_id,)).fetchall()
        except Exception as e:
            logger.error(f"Failed to load players: {e}")
            print(f"[ERROR] Failed to load players: {e}")
            rows = []
        self.players = [
            {'id': r[0], 'fid': r[1], 'raw_name': r[2] or '', 'nickname': r[3],
             'damage': int(r[4]), 'rank': r[5]}
            for r in rows]
        self.page = min(self.page, max(0, (len(self.players) - 1) // self.PLAYER_PAGE))

    def _select_record(self, rid: int):
        self.selected_record_id = rid
        row = self.cog.bear_cursor.execute(
            "SELECT date, hunting_trap, rallies, total_damage FROM bear_hunts WHERE id = ?",
            (rid,)).fetchone()
        if row:
            self.date, self.hunting_trap, self.rallies, self.total_damage = row
        self.page = 0
        self._load_players()

    def _player_counts(self) -> tuple[int, int]:
        matched = sum(1 for p in self.players if p['fid'])
        return matched, len(self.players) - matched

    def _total_player_pages(self) -> int:
        return max(1, -(-len(self.players) // self.PLAYER_PAGE))

    def build_record_embed(self) -> discord.Embed:
        if not self.selected_record_id:
            return discord.Embed(
                title=f"{theme.documentIcon} Hunts",
                description=(
                    "Pick a hunt from the dropdown to view its players."
                    if self._records else
                    ("*No hunts recorded for this alliance yet.*" if self.alliance_id
                     else "Pick an alliance first.")),
                color=theme.emColor1)

        parts = []
        if self._note:
            parts.append(self._note)
            self._note = None  # one-shot
        if self.can_manage and self.players:
            parts.append(
                "*Select a player to edit in the drop-down; "
                "clear the name to delete the row.*"
            )
        if self.can_manage:
            _, unmatched = self._player_counts()
            bits = [
                f"{theme.addIcon} **Add Player**\n"
                f"└ Manually add a player row to this hunt.",
                f"{theme.editListIcon} **Edit Hunt**\n"
                f"└ Update date, trap, rallies, or total damage.",
            ]
            if unmatched:
                bits.append(
                    f"{theme.refreshIcon} **Re-match**\n"
                    f"└ Re-match against the current roster after adding new members."
                )
            bits.append(
                f"{theme.trashIcon} **Delete Hunt**\n"
                f"└ Permanently delete this hunt and all its rows."
            )
            parts.append("\n".join(bits))

        embed = discord.Embed(
            title=f"{theme.documentIcon} Bear Hunt",
            description="\n\n".join(parts) if parts else None,
            color=theme.emColor1,
        )
        embed.add_field(
            name="Alliance",
            value=self.alliance_name or f"ID {self.alliance_id}",
            inline=False,
        )
        embed.add_field(name="Date", value=self.date or "-", inline=True)
        embed.add_field(
            name="Hunting Trap",
            value=str(self.hunting_trap) if self.hunting_trap is not None else "-",
            inline=True,
        )
        embed.add_field(
            name="Rallies",
            value=str(self.rallies) if self.rallies is not None else "-",
            inline=True,
        )
        embed.add_field(
            name="Total Alliance Damage",
            value=format_damage_for_embed(self.total_damage) if self.total_damage else "-",
            inline=False,
        )

        if not self.players:
            embed.add_field(name="Players", value="*No player rows on this hunt.*", inline=False)
            return embed

        start = self.page * self.PLAYER_PAGE
        end = min(start + self.PLAYER_PAGE, len(self.players))
        lines = []
        for p in self.players[start:end]:
            rank_str = f"**#{p['rank']}**" if p['rank'] is not None else "**?**"
            if p['fid']:
                who = f"`{_isolate_rtl(p['nickname'] or str(p['fid']))}` · `{p['fid']}`"
            else:
                who = f"{theme.warnIcon} `{_isolate_rtl(p['raw_name'] or '(unreadable)')}` — unmatched"
            lines.append(_ltr_line(f"{rank_str} {who} — `{format_damage_for_embed(p['damage'])}`"))

        total_pages = self._total_player_pages()
        field_name = (
            f"Players {start + 1}-{end} of {len(self.players)}"
            if total_pages > 1 else f"Players ({len(self.players)})"
        )
        value = "\n".join(lines)
        if len(value) > 1024:
            value = value[:1010] + "\n…(truncated)"
        embed.add_field(name=field_name, value=value, inline=False)

        matched, unmatched = self._player_counts()
        foot_bits = [f"{matched} matched"]
        if unmatched:
            foot_bits.append(f"{unmatched} unmatched")
        if total_pages > 1:
            foot_bits.append(f"page {self.page + 1}/{total_pages}")
        embed.set_footer(text=" · ".join(foot_bits))
        return embed

    def _build_components(self):
        self.clear_items()
        # Row 0: hunt picker (alliance is fixed from the chart — no alliance dropdown).
        if self._records:
            self.date_trap_select = discord.ui.Select(
                placeholder="Select a hunt", row=0,
                options=[discord.SelectOption(
                    label=f"{dt} - Trap {trap}", value=str(rid),
                    default=(self.selected_record_id == rid))
                    for rid, trap, dt in self._records])
        else:
            self.date_trap_select = discord.ui.Select(
                placeholder=("No hunts for this alliance" if self.alliance_id else "No alliance selected"),
                disabled=True, row=0,
                options=[discord.SelectOption(label="—", value="__placeholder__")])
        self.date_trap_select.callback = self.date_trap_selected
        self.add_item(self.date_trap_select)

        has_hunt = bool(self.selected_record_id)
        # Row 1: row-edit dropdown (managers only).
        if has_hunt and self.players and self.can_manage:
            start = self.page * self.PLAYER_PAGE
            end = min(start + self.PLAYER_PAGE, len(self.players))
            opts = []
            for i, p in enumerate(self.players[start:end], start=start):
                rank_part = f"#{p['rank']}" if p['rank'] is not None else "#?"
                who = p['nickname'] or p['raw_name'] or "(unreadable)"
                opts.append(discord.SelectOption(
                    label=_ltr_line(f"{rank_part} {who}")[:100], value=str(i),
                    description=format_damage_for_embed(p['damage'])[:100]))
            sel = discord.ui.Select(placeholder="Edit a player row…", options=opts, row=1)
            sel.callback = self._on_row_selected
            self.add_item(sel)

        # Row 2: manage actions.
        if has_hunt and self.can_manage:
            add_btn = discord.ui.Button(label="Add Player", emoji=theme.addIcon,
                                        style=discord.ButtonStyle.success, row=2)
            add_btn.callback = self._on_add
            self.add_item(add_btn)
            edit_btn = discord.ui.Button(label="Edit Hunt", emoji=theme.editListIcon,
                                         style=discord.ButtonStyle.primary, row=2)
            edit_btn.callback = self._on_edit_hunt
            self.add_item(edit_btn)
            _, unmatched = self._player_counts()
            if unmatched:
                rematch_btn = discord.ui.Button(label="Re-match", emoji=theme.refreshIcon,
                                                style=discord.ButtonStyle.secondary, row=2)
                rematch_btn.callback = self._on_rematch
                self.add_item(rematch_btn)

        # Row 3: delete + back.
        if has_hunt and self.can_manage:
            delete_btn = discord.ui.Button(label="Delete Hunt", emoji=theme.trashIcon,
                                           style=discord.ButtonStyle.danger, row=3)
            delete_btn.callback = self._on_delete
            self.add_item(delete_btn)
        back_btn = discord.ui.Button(label="Back", emoji=theme.backIcon,
                                     style=discord.ButtonStyle.secondary, row=3)
        back_btn.callback = self._on_back
        self.add_item(back_btn)

        # Row 4: player-list pagination.
        if has_hunt and self._total_player_pages() > 1:
            prev_btn = discord.ui.Button(label="Prev", emoji=theme.prevIcon,
                style=discord.ButtonStyle.secondary, row=4, disabled=(self.page == 0))
            prev_btn.callback = self._on_prev
            next_btn = discord.ui.Button(label="Next", emoji=theme.nextIcon,
                style=discord.ButtonStyle.secondary, row=4,
                disabled=(self.page >= self._total_player_pages() - 1))
            next_btn.callback = self._on_next
            self.add_item(prev_btn)
            self.add_item(next_btn)

    async def date_trap_selected(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        selected_value = self.date_trap_select.values[0]
        if selected_value in ("__placeholder__", "__none__"):
            return
        self._select_record(int(selected_value))
        self._build_components()
        await interaction.response.edit_message(content=None, view=self, embed=self.build_record_embed())

    async def refresh(self, interaction: discord.Interaction):
        """Reload players for the current hunt and re-render (used by edit modals)."""
        self._load_players()
        self._build_components()
        await safe_edit_message(interaction, embed=self.build_record_embed(), view=self, content=None)

    async def rerender(self, interaction: discord.Interaction):
        """Re-show this view (used by child views returning via Back)."""
        self._load_players()
        self._build_components()
        await safe_edit_message(interaction, embed=self.build_record_embed(), view=self, content=None)

    async def reapply_to_message(self, message):
        """Re-render this view on its own message (for the ephemeral add-confirm)."""
        self._load_players()
        self._build_components()
        try:
            await message.edit(embed=self.build_record_embed(), view=self)
        except discord.HTTPException:
            pass

    async def _on_row_selected(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        idx = int(interaction.data['values'][0])
        if idx >= len(self.players):
            await interaction.response.send_message(
                f"{theme.deniedIcon} That row no longer exists.", ephemeral=True)
            return
        await interaction.response.send_modal(EditSavedPlayerModal(self, self.players[idx]))

    async def _on_add(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not (self.selected_record_id and self.can_manage):
            return
        await interaction.response.send_modal(AddSavedPlayerModal(self))

    async def _on_prev(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.page = max(0, self.page - 1)
        self._build_components()
        await interaction.response.edit_message(view=self, embed=self.build_record_embed())

    async def _on_next(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.page = min(self._total_player_pages() - 1, self.page + 1)
        self._build_components()
        await interaction.response.edit_message(view=self, embed=self.build_record_embed())

    async def _on_edit_hunt(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not (self.alliance_id and self.selected_record_id and self.can_manage):
            return
        await interaction.response.send_modal(RecordEditModal(self))

    def _do_rematch(self) -> int:
        """Re-run the auto-matcher on this hunt's unmatched rows. Matches against
        the date-aware roster (names as of the hunt date) plus, if the alliance
        opted in, all historical names at a penalty. Persists only confident
        (>=MATCH_AUTO_CONFIRM) unique matches. Returns how many rows resolved."""
        _hist = bool(self.cog.get_bear_settings(self.alliance_id).get("match_all_history"))
        self.roster = self.cog.get_match_roster(
            self.alliance_id, as_of_date=self.date, include_history=_hist)
        cur = self.cog.bear_cursor
        cur.execute(
            "SELECT id, raw_name FROM bear_player_damage WHERE hunt_id = ? AND fid IS NULL",
            (self.selected_record_id,))
        unmatched_rows = [{'id': r[0], 'raw_name': r[1] or ''} for r in cur.fetchall()]
        if not unmatched_rows:
            return 0
        cur.execute(
            "SELECT fid FROM bear_player_damage WHERE hunt_id = ? AND fid IS NOT NULL",
            (self.selected_record_id,))
        assigned_fids = {row[0] for row in cur.fetchall()}

        candidates = []
        for idx, row in enumerate(unmatched_rows):
            for fid, nick, score in resolve_against_roster(
                    row['raw_name'], self.roster, self.alliance_id):
                candidates.append((score, idx, fid, nick))
        candidates.sort(key=lambda c: (-c[0], c[1]))

        assignments: dict = {}
        for score, idx, fid, nick in candidates:
            if score < MATCH_AUTO_CONFIRM or idx in assignments or fid in assigned_fids:
                continue
            assignments[idx] = (fid, nick, score)
            assigned_fids.add(fid)
        if not assignments:
            return 0
        for idx, (fid, nick, score) in assignments.items():
            cur.execute(
                "UPDATE bear_player_damage SET fid = ?, resolved_nickname = ?, match_score = ? WHERE id = ?",
                (fid, nick, score, unmatched_rows[idx]['id']))
        self.cog.bear_conn.commit()
        _sync_hunt_attendance(self.cog, self.selected_record_id)
        return len(assignments)

    async def _on_rematch(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not (self.alliance_id and self.selected_record_id and self.can_manage):
            return
        resolved = self._do_rematch()
        if resolved:
            self._note = f"{theme.verifiedIcon} Re-matched {resolved} row(s) against the roster."
        else:
            self._note = f"{theme.warnIcon} No new confident matches. Edit unmatched rows individually."
        await self.refresh(interaction)

    async def _on_delete(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not (self.alliance_id and self.selected_record_id and self.can_manage):
            return
        try:
            # FK cascade is off (pragma never set), so clear child rows explicitly.
            self.cog.bear_cursor.execute(
                "DELETE FROM bear_player_damage WHERE hunt_id = ?", (self.selected_record_id,))
            self.cog.bear_cursor.execute(
                "DELETE FROM bear_hunts WHERE id = ?", (self.selected_record_id,))
            self.cog.bear_conn.commit()
        except Exception as e:
            logger.error(f"Failed to delete record: {e}")
            print(f"[ERROR] Failed to delete record: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to delete hunt.", ephemeral=True)
            return
        try:
            from .attendance_ocr_parsers import delete_bear_attendance_event
            delete_bear_attendance_event(hunt_id=self.selected_record_id)
        except Exception as e:
            logger.error(f"Bear attendance delete failed: {e}")
            print(f"[ERROR] Bear attendance delete failed: {e}")
        self.selected_record_id = None
        self.date = self.hunting_trap = self.rallies = self.total_damage = None
        self.players = []
        self._load_records()
        self._build_components()
        await interaction.response.edit_message(content=None, view=self, embed=self.build_record_embed())

    async def _on_back(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if self.chart_view is not None:
            self.chart_view.alliance_id = self.alliance_id
            self.chart_view._build_components()
            await self.chart_view.try_redraw(interaction)
        else:
            await self.cog.show_bear_track_menu(interaction)


class RecordEditModal(discord.ui.Modal):
    """Modal for editing an existing bear damage record in the database."""

    def __init__(self, parent_view: BearDamageEditView):
        super().__init__(title="Edit Bear Record")
        self.parent_view = parent_view

        self.date_input = discord.ui.TextInput(
            label="Date", default=parent_view.date or ""
        )
        self.hunting_trap_input = discord.ui.TextInput(
            label=f"Trap slot (1-{MAX_TRAPS})",
            placeholder="1-2 = main; 3-4 = extra/farm-time traps",
            default=str(parent_view.hunting_trap or ""),
        )
        self.rallies_input = discord.ui.TextInput(
            label="Rallies", default=str(parent_view.rallies or "")
        )
        self.total_damage_input = discord.ui.TextInput(
            label="Total Damage",
            default=format_damage_for_embed(parent_view.total_damage) if parent_view.total_damage else ""
        )
        self.add_item(self.date_input)
        self.add_item(self.hunting_trap_input)
        self.add_item(self.rallies_input)
        self.add_item(self.total_damage_input)

    async def on_submit(self, interaction: discord.Interaction):
        # Validate
        try:
            dt = datetime.strptime(self.date_input.value, "%Y-%m-%d")
            new_date = dt.strftime("%Y-%m-%d")
        except Exception:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Date must be in YYYY-MM-DD format.", ephemeral=True
            )
            return

        try:
            new_trap = int(self.hunting_trap_input.value)
            if not 1 <= new_trap <= MAX_TRAPS:
                raise ValueError
        except Exception:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Trap slot must be 1-{MAX_TRAPS}.", ephemeral=True
            )
            return

        try:
            new_rallies = int(self.rallies_input.value)
            if new_rallies <= 0:
                raise ValueError
        except Exception:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Rallies must be a whole number greater than 0.", ephemeral=True
            )
            return

        new_damage = bear_damage(self.total_damage_input.value)
        if new_damage <= 0:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Total Damage must be greater than 0.", ephemeral=True
            )
            return

        # Save to DB
        try:
            self.parent_view.cog.bear_cursor.execute(
                "UPDATE bear_hunts SET date = ?, hunting_trap = ?, rallies = ?, total_damage = ? WHERE id = ?",
                (new_date, new_trap, new_rallies, new_damage, self.parent_view.selected_record_id)
            )
            self.parent_view.cog.bear_conn.commit()
        except sqlite3.IntegrityError:
            self.parent_view.cog.bear_conn.rollback()
            await interaction.response.send_message(
                f"{theme.deniedIcon} There is already a hunt for Trap {new_trap} on {new_date}.", ephemeral=True)
            return
        except Exception as e:
            logger.error(f"Failed to update record: {e}")
            print(f"[ERROR] Failed to update record: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to save record.", ephemeral=True
            )
            return

        _sync_hunt_attendance(self.parent_view.cog, self.parent_view.selected_record_id)
        self.parent_view.date = new_date
        self.parent_view.hunting_trap = new_trap
        self.parent_view.rallies = new_rallies
        self.parent_view.total_damage = new_damage
        # Reload so the hunt dropdown label reflects an edited date/trap.
        self.parent_view._load_records()
        self.parent_view._build_components()

        embed = self.parent_view.build_record_embed()

        await interaction.response.edit_message(embed=embed, view=self.parent_view)


# ---------------------------------------------------------------------------
# Player-damage helpers: per-hunt breakdown, same-trap deltas, aggregates
# ---------------------------------------------------------------------------

def _previous_same_trap_hunt_id(cur, alliance_id, hunting_trap, date):
    """ID of the most recent prior hunt of the SAME trap for this alliance, or
    None. The UNIQUE(alliance_id, date, trap) constraint means `date <` is
    enough — there's never a same-trap tie on the same date."""
    cur.execute(
        "SELECT id FROM bear_hunts "
        "WHERE alliance_id = ? AND hunting_trap = ? AND date < ? "
        "ORDER BY date DESC LIMIT 1",
        (alliance_id, hunting_trap, date),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _compute_player_deltas(cur, *, alliance_id, hunt_id, hunting_trap, date):
    """Matched players of `hunt_id`, each with a %-change vs their damage in
    the most recent prior SAME-trap hunt. Players absent from that baseline get
    pct=None (new/returning) — we never compare across traps or reach further
    back than the immediately-previous same-trap hunt. Returns (players, prev_id)."""
    cur.execute(
        "SELECT fid, resolved_nickname, damage, rank FROM bear_player_damage "
        "WHERE hunt_id = ? AND fid IS NOT NULL",
        (hunt_id,),
    )
    players = [
        {'fid': r[0], 'nickname': r[1] or str(r[0]), 'damage': int(r[2]), 'rank': r[3]}
        for r in cur.fetchall()
    ]
    prev_id = _previous_same_trap_hunt_id(cur, alliance_id, hunting_trap, date)
    prev_by_fid = {}
    if prev_id is not None:
        cur.execute(
            "SELECT fid, damage FROM bear_player_damage "
            "WHERE hunt_id = ? AND fid IS NOT NULL",
            (prev_id,),
        )
        prev_by_fid = {r[0]: int(r[1]) for r in cur.fetchall()}
    for p in players:
        base = prev_by_fid.get(p['fid'])
        p['prev_damage'] = base
        p['pct'] = ((p['damage'] - base) / base * 100.0) if base else None
    players.sort(key=lambda p: (p['rank'] if p['rank'] is not None else 1 << 30, -p['damage']))
    return players, prev_id


def _format_delta_pct(pct) -> str:
    """Render a same-trap %-change badge, or a new/returning marker."""
    if pct is None:
        return f"{theme.newIcon}"
    if pct > 0:
        return f"{theme.upIcon} +{pct:.0f}%"
    if pct < 0:
        return f"{theme.downIcon} {pct:.0f}%"
    return f"{theme.forwardIcon} 0%"


def _build_player_breakdown_embed(*, alliance_name, hunting_trap, players, has_baseline):
    """Channel-post embed listing each matched player's damage + same-trap delta."""
    embed = discord.Embed(
        title=f"{theme.membersIcon} {alliance_name} · Trap {hunting_trap} · Player Damage",
        color=theme.emColor1,
    )
    lines = []
    for p in players:
        rank_str = f"`#{p['rank']}`" if p['rank'] is not None else "`#?`"
        nick = _isolate_rtl(p['nickname'])
        dmg = format_damage_for_embed(p['damage'])
        line = f"{rank_str} {nick} — `{dmg}`"
        if has_baseline:
            line += f"  {_format_delta_pct(p['pct'])}"
        lines.append(_ltr_line(line))
    desc = "\n".join(lines)
    if len(desc) > 4000:
        desc = desc[:3990] + "\n…(truncated)"
    embed.description = desc or "*No matched players in this hunt.*"
    if has_baseline:
        embed.set_footer(text=f"Change vs the previous Trap {hunting_trap} bear · {theme.newIcon} = new/returning this trap")
    else:
        embed.set_footer(text=f"No earlier Trap {hunting_trap} bear to compare against yet.")
    return embed


def _aggregate_leaderboard(cur, *, alliance_id, hunting_trap, from_date, to_date):
    """Sum/avg damage per matched player over a window. `hunting_trap` may be
    1, 2, or 'both'. Returns rows: (fid, nickname, hunts, total, avg)."""
    sql = (
        "SELECT bpd.fid, MAX(bpd.resolved_nickname), COUNT(*), "
        "SUM(bpd.damage), AVG(bpd.damage) "
        "FROM bear_player_damage bpd JOIN bear_hunts bh ON bh.id = bpd.hunt_id "
        "WHERE bh.alliance_id = ? AND bpd.fid IS NOT NULL"
    )
    params: list = [alliance_id]
    if hunting_trap != 'both':
        sql += " AND bh.hunting_trap = ?"
        params.append(int(hunting_trap))
    if from_date:
        sql += " AND bh.date >= ?"
        params.append(from_date)
    if to_date:
        sql += " AND bh.date <= ?"
        params.append(to_date)
    sql += " GROUP BY bpd.fid ORDER BY SUM(bpd.damage) DESC"
    cur.execute(sql, params)
    return [
        {'fid': r[0], 'nickname': r[1] or str(r[0]), 'hunts': int(r[2]),
         'total': int(r[3]), 'avg': int(r[4])}
        for r in cur.fetchall()
    ]

# ---------------------------------------------------------------------------
# Shared player-entry resolution: match to roster, swap an existing match,
# or confirm an unknown ID against the alliance's state and offer to add them.
# ---------------------------------------------------------------------------

def _write_match_to_row(view, *, row_id, fid, nick, damage, rank, raw_name=None,
                        matched_source=None):
    """Persist a player match. If another row in the hunt already holds this fid,
    that row is freed back to unmatched first (the match 'moves' to this row).
    row_id=None inserts a new row instead of updating. When `raw_name` is given,
    the OCR text → fid mapping is learned so it auto-matches next time.
    The live pre-save review (no hunt_id) applies the match in-memory, not the DB."""
    if getattr(view, "hunt_id", None) is None:
        rows = view.rows
        for i, r in enumerate(rows):  # free any other row holding this fid
            if i != row_id and r.get("fid") == fid:
                r.update({"fid": None, "nickname": None, "status": "none"})
        match = {"fid": fid, "nickname": nick, "damage": damage, "rank": rank,
                 "candidates": [(fid, nick, 100)], "status": "manual",
                 "matched_source": matched_source}
        if row_id is not None and row_id < len(rows):
            rows[row_id].update(match)
        else:
            rows.append({"name": nick, **match})
        if raw_name:
            learn_alias(view.alliance_id, raw_name, fid)
        return True

    cur = view.cog.bear_cursor
    conn = view.cog.bear_conn
    try:
        # Free any other row in this hunt currently holding the fid.
        cur.execute(
            "UPDATE bear_player_damage SET fid=NULL, resolved_nickname=NULL, match_score=NULL "
            "WHERE hunt_id=? AND fid=? AND id != ?",
            (view.hunt_id, fid, row_id if row_id is not None else -1))
        if row_id is not None:
            cur.execute(
                "UPDATE bear_player_damage SET fid=?, resolved_nickname=?, damage=?, rank=?, match_score=? "
                "WHERE id=?",
                (fid, nick, damage, rank, 100, row_id))
        else:
            cur.execute(
                "INSERT INTO bear_player_damage "
                "(hunt_id, fid, raw_name, resolved_nickname, damage, rank, match_score) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (view.hunt_id, fid, nick, nick, damage, rank, 100))
        conn.commit()
        _sync_hunt_attendance(view.cog, view.hunt_id)
        if raw_name:
            learn_alias(view.alliance_id, raw_name, fid)
        return True
    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to write player match: {e}")
        print(f"[ERROR] Failed to write player match: {e}")
        return False


def _fid_in_hunt(view, fid) -> bool:
    """True if any row of the current hunt already holds this fid."""
    if getattr(view, "hunt_id", None) is None:  # live pre-save review — in-memory rows
        return any(r.get("fid") == fid for r in getattr(view, "rows", []))
    row = view.cog.bear_cursor.execute(
        "SELECT 1 FROM bear_player_damage WHERE hunt_id=? AND fid=? LIMIT 1",
        (view.hunt_id, fid)).fetchone()
    return row is not None


async def _resolve_and_apply(interaction, view, *, row_id, text, damage, rank, raw_name,
                             current_fid=None, current_name=None, new_name=None):
    """Resolve `text` (a roster name or an ID) and apply it to the target row.
    Known members match immediately (moving the match off any other row). An
    unknown ID is confirmed against the alliance's state and offered for
    confirmation + add-to-alliance. `view` must expose cog, alliance_id, hunt_id,
    roster, original_user_id, and an async refresh()."""
    raw = (text or "").strip()
    # Unchanged edit of a matched row: keep the player, just update damage/rank.
    if row_id is not None and current_fid is not None and raw == (current_name or "").strip():
        if _write_match_to_row(view, row_id=row_id, fid=current_fid, nick=current_name,
                               damage=damage, rank=rank):
            await view.refresh(interaction)
        else:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to update row.", ephemeral=True)
        return

    text, forced_name = _strip_name_quotes(raw)
    if not text:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Enter an ID or name.", ephemeral=True)
        return

    if text.isdigit() and not forced_name:
        fid = int(text)
        # Adding a brand-new row for someone already in the hunt would orphan
        # their existing row — reject it (editing an existing row swaps instead).
        if row_id is None and _fid_in_hunt(view, fid):
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID `{fid}` is already in this hunt.", ephemeral=True)
            return
        # roster entries may be 2- or 4-tuples; fid first, display nick last
        roster_nick = next((e[-1] for e in view.roster if e[0] == fid), None)
        if roster_nick is not None:
            if _write_match_to_row(view, row_id=row_id, fid=fid, nick=roster_nick,
                                   damage=damage, rank=rank, raw_name=raw_name):
                await view.refresh(interaction)
            else:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Failed to update row.", ephemeral=True)
            return
        # Not a current member of this alliance — is the ID known elsewhere?
        other = view.cog.users_cursor.execute(
            "SELECT nickname, alliance FROM users WHERE fid = ?", (fid,)).fetchone()
        if other and other[1] and str(other[1]) != str(view.alliance_id):
            # A member of the linked farm alliance is allowed here (rolls up to main).
            if str(other[1]) == str(get_farm_link(view.alliance_id)):
                if _write_match_to_row(view, row_id=row_id, fid=fid, nick=other[0],
                                       damage=damage, rank=rank, raw_name=raw_name,
                                       matched_source='farm'):
                    await view.refresh(interaction)
                else:
                    await interaction.response.send_message(
                        f"{theme.deniedIcon} Failed to update row.", ephemeral=True)
                return
            arow = view.cog.alliance_cursor.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (other[1],)).fetchone()
            other_alliance = f"**{arow[0]}**" if arow else f"ID `{other[1]}`"
            await interaction.response.send_message(
                f"{theme.deniedIcon} ID `{fid}` (`{other[0]}`) is already in alliance {other_alliance}. "
                f"Move them here first via Manage Members → Transfer.",
                ephemeral=True)
            return
        await _offer_add_by_id(interaction, view, row_id=row_id, fid=fid,
                               damage=damage, rank=rank, raw_name=raw_name, new_name=new_name)
        return

    # Name entered — fuzzy-match the roster only (can't API-lookup by name).
    fid, nick, _ = _resolve_player(text, view.roster, force_name=forced_name)
    if fid is None:
        await interaction.response.send_message(
            f"{theme.deniedIcon} No roster match for `{text}`. Enter the player's **ID** "
            f"to look them up and add them.", ephemeral=True)
        return
    if row_id is None and _fid_in_hunt(view, fid):
        await interaction.response.send_message(
            f"{theme.deniedIcon} `{nick}` (ID {fid}) is already in this hunt.", ephemeral=True)
        return
    if _write_match_to_row(view, row_id=row_id, fid=fid, nick=nick, damage=damage,
                           rank=rank, raw_name=raw_name):
        await view.refresh(interaction)
    else:
        await interaction.response.send_message(
            f"{theme.deniedIcon} Failed to update row.", ephemeral=True)


async def _offer_add_by_id(interaction, view, *, row_id, fid, damage, rank, raw_name, new_name=None):
    """Confirm an unknown fid is in the alliance's state (API state, else one probe), then show the add confirm card."""
    await interaction.response.defer()
    member = await look_up_new_member(view.cog.bot, fid, view.alliance_id, new_name)
    refusal = await unknown_fid_refusal(view.cog.bot, view.alliance_id, fid, member)
    if refusal:
        await interaction.followup.send(refusal, ephemeral=True)
        return
    parent_message = await interaction.original_response()  # the review/editor message to refresh on confirm
    confirm = PlayerAddConfirmView(
        view=view, parent_message=parent_message, row_id=row_id, fid=fid, kid=member.kid,
        damage=damage, rank=rank, raw_name=raw_name, member=member)
    await interaction.followup.send(embed=confirm.build_embed(), view=confirm, ephemeral=True)


class PlayerAddConfirmView(discord.ui.View):
    """Confirm adding a state-checked fid to the alliance under the typed name, and matching the row."""

    def __init__(self, *, view, parent_message, row_id, fid, kid, damage, rank, raw_name, member):
        super().__init__(timeout=confirm_timeout())
        self.parent = view
        self.parent_message = parent_message
        self.original_user_id = view.original_user_id
        self.row_id = row_id
        self.fid = fid
        self.kid = kid
        self.damage = damage
        self.rank = rank
        self.raw_name = raw_name or ""
        self.member = member
        self.nickname = self.member.nickname
        confirm_btn = discord.ui.Button(label="Confirm & Add", emoji=theme.verifiedIcon,
                                        style=discord.ButtonStyle.success)
        confirm_btn.callback = self._on_confirm
        cancel_btn = discord.ui.Button(label="Cancel", emoji=theme.deniedIcon,
                                       style=discord.ButtonStyle.secondary)
        cancel_btn.callback = self._on_cancel
        self.add_item(confirm_btn)
        self.add_item(cancel_btn)

    def build_embed(self) -> discord.Embed:
        name_line = f"`{_isolate_rtl(self.nickname)}`"
        if is_placeholder_name(self.nickname, self.fid):
            name_line += "\nNo name yet. You can rename them from the member list."
        level_line = (f"**{theme.levelIcon} Level:** `{format_furnace_level(self.member.furnace_lv)}`\n"
                      if self.member.furnace_lv else "")
        return discord.Embed(
            title=f"{theme.userIcon} Add Player to Alliance?",
            description=(
                f"{theme.upperDivider}\n"
                f"**{theme.fidIcon} ID:** `{self.fid}`\n"
                f"**{theme.globeIcon} State:** `{self.kid}` (confirmed)\n"
                f"**{theme.userIcon} Name:** {name_line}\n"
                f"{level_line}"
                f"{theme.lowerDivider}\n"
                f"This will add them to **this alliance** and match the bear row."),
            color=theme.emColor1)

    async def _on_confirm(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        cog = self.parent.cog
        nick = self.nickname
        try:
            cog.users_conn.execute(
                "INSERT OR REPLACE INTO users (fid, nickname, furnace_lv, kid, stove_lv_content, alliance) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (self.fid, nick, self.member.furnace_lv, str(self.kid), '', str(self.parent.alliance_id)))
            cog.users_conn.commit()
        except Exception as e:
            cog.users_conn.rollback()
            logger.error(f"Failed to add user {self.fid}: {e}")
            print(f"[ERROR] Failed to add user {self.fid}: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to add the player to the alliance.", ephemeral=True)
            return
        await store_new_member(self.member, self.fid)
        # Refresh the roster cache so the new member resolves immediately.
        self.parent.roster = cog.get_alliance_roster(self.parent.alliance_id)
        if not _write_match_to_row(self.parent, row_id=self.row_id, fid=self.fid,
                                   nick=nick, damage=self.damage, rank=self.rank,
                                   raw_name=self.raw_name):
            await interaction.response.send_message(
                f"{theme.deniedIcon} Player added, but matching the row failed.", ephemeral=True)
            return
        await self.parent.reapply_to_message(self.parent_message)  # refresh review in place
        await interaction.response.edit_message(
            embed=discord.Embed(
                description=f"{theme.verifiedIcon} Added **{_isolate_rtl(nick)}** and matched the row.",
                color=theme.emColor3),
            view=None)

    async def _on_cancel(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await interaction.response.edit_message(
            embed=discord.Embed(description=f"{theme.deniedIcon} Cancelled. No player added.",
                                color=theme.emColor2),
            view=None)


class EditSavedPlayerModal(discord.ui.Modal):
    """Edit a saved player row (player / damage / rank). Blank player deletes it."""

    def __init__(self, parent_view: 'BearDamageEditView', row: dict):
        super().__init__(title=f"Edit Player · {format_damage_for_embed(row['damage'])}"[:45])
        self.parent_view = parent_view
        self.row = row
        self.player_input = discord.ui.TextInput(
            label="Player (ID or name — blank to delete)",
            default=(row['nickname'] or row['raw_name'] or ''), required=False, max_length=80)
        self.damage_input = discord.ui.TextInput(
            label="Damage", default=format_damage_for_embed(row['damage']),
            required=True, max_length=30)
        self.rank_input = discord.ui.TextInput(
            label="Rank (optional)",
            default=str(row['rank']) if row['rank'] is not None else "",
            required=False, max_length=3)
        self.name_input = new_member_name_input(row.get('raw_name'), row.get('fid'))
        self.add_item(self.player_input)
        self.add_item(self.damage_input)
        self.add_item(self.rank_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        cur = self.parent_view.cog.bear_cursor
        conn = self.parent_view.cog.bear_conn
        if not self.player_input.value.strip():
            try:
                cur.execute("DELETE FROM bear_player_damage WHERE id = ?", (self.row['id'],))
                conn.commit()
                _sync_hunt_attendance(self.parent_view.cog, self.parent_view.hunt_id)
            except Exception as e:
                conn.rollback()
                logger.error(f"Failed to delete player row {self.row['id']}: {e}")
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Failed to delete row.", ephemeral=True)
                return
            await self.parent_view.refresh(interaction)
            return
        damage = bear_damage(self.damage_input.value)
        if damage <= 0:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid damage value.", ephemeral=True)
            return
        rank = None
        rc = self.rank_input.value.strip()
        if rc:
            try:
                rank = int(rc)
            except ValueError:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Rank must be a whole number.", ephemeral=True)
                return
        await _resolve_and_apply(
            interaction, self.parent_view, row_id=self.row['id'],
            text=self.player_input.value, damage=damage, rank=rank,
            raw_name=self.row.get('raw_name'),
            current_fid=self.row.get('fid'),
            current_name=self.row.get('nickname') or self.row.get('raw_name'),
            new_name=self.name_input.value)


class AddSavedPlayerModal(discord.ui.Modal):
    """Add a player row to a saved hunt (for players OCR missed entirely)."""

    def __init__(self, parent_view: 'BearDamageEditView'):
        super().__init__(title="Add Player")
        self.parent_view = parent_view
        self.player_input = discord.ui.TextInput(label="Player (ID or name)", required=True, max_length=80)
        self.damage_input = discord.ui.TextInput(label="Damage", required=True, max_length=30)
        self.rank_input = discord.ui.TextInput(label="Rank (optional)", required=False, max_length=3)
        self.name_input = new_member_name_input()
        self.add_item(self.player_input)
        self.add_item(self.damage_input)
        self.add_item(self.rank_input)
        self.add_item(self.name_input)

    async def on_submit(self, interaction: discord.Interaction):
        text = self.player_input.value.strip()
        if not text:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Player is required.", ephemeral=True)
            return
        damage = bear_damage(self.damage_input.value)
        if damage <= 0:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid damage value.", ephemeral=True)
            return
        rank = None
        rc = self.rank_input.value.strip()
        if rc:
            try:
                rank = int(rc)
            except ValueError:
                await interaction.response.send_message(
                    f"{theme.deniedIcon} Rank must be a whole number.", ephemeral=True)
                return
        await _resolve_and_apply(
            interaction, self.parent_view, row_id=None,
            text=text, damage=damage, rank=rank, raw_name=text,
            new_name=self.name_input.value)


# ---------------------------------------------------------------------------
# BearLeaderboardView — top players by summed damage over a window
# ---------------------------------------------------------------------------

class BearLeaderboardView(discord.ui.View):
    PAGE_SIZE = 15
    SORT_LABELS = {'total': 'Total Damage', 'hunts': 'Hunts Attended', 'avg': 'Average Damage'}

    def __init__(self, *, cog, original_user_id, alliance_id, alliance_name,
                 hunting_trap, from_date, to_date, chart_view=None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.hunting_trap = hunting_trap
        self.from_date = from_date
        self.to_date = to_date
        self.chart_view = chart_view
        self.page = 0
        self.sort_mode = 'total'
        self.entries = _aggregate_leaderboard(
            cog.bear_cursor, alliance_id=alliance_id, hunting_trap=hunting_trap,
            from_date=from_date, to_date=to_date)
        self._apply_sort()
        self._build_components()

    def _apply_sort(self):
        key = {'total': lambda e: e['total'], 'hunts': lambda e: e['hunts'],
               'avg': lambda e: e['avg']}[self.sort_mode]
        self.entries.sort(key=key, reverse=True)

    def _total_pages(self) -> int:
        return max(1, -(-len(self.entries) // self.PAGE_SIZE))

    def build_embed(self) -> discord.Embed:
        trap_label = "All Traps" if self.hunting_trap == 'both' else f"Trap {self.hunting_trap}"
        rng = f"{self.from_date} → {self.to_date}" if (self.from_date and self.to_date) else "All time"
        embed = discord.Embed(
            title=f"{theme.medalIcon} Top Players · {self.alliance_name} · {trap_label}",
            color=theme.emColor1)
        if not self.entries:
            embed.description = "*No matched player damage in this range.*"
            embed.set_footer(text=rng)
            return embed
        start = self.page * self.PAGE_SIZE
        end = min(start + self.PAGE_SIZE, len(self.entries))
        lines = []
        for i, e in enumerate(self.entries[start:end], start=start + 1):
            lines.append(_ltr_line(
                f"`#{i}` {_isolate_rtl(e['nickname'])} — `{format_damage_for_embed(e['total'])}` "
                f"· {e['hunts']} hunt(s) · avg `{format_damage_for_embed(e['avg'])}`"))
        embed.description = "\n".join(lines)
        foot = f"Sorted by {self.SORT_LABELS[self.sort_mode]} · {rng}"
        if self._total_pages() > 1:
            foot += f" · page {self.page + 1}/{self._total_pages()}"
        embed.set_footer(text=foot)
        return embed

    def _build_components(self):
        self.clear_items()
        if self.entries:
            start = self.page * self.PAGE_SIZE
            end = min(start + self.PAGE_SIZE, len(self.entries))
            opts = []
            for e in self.entries[start:end]:
                # IDs live here (not in the main list) so duplicate-name players
                # are still distinguishable when drilling into history.
                opts.append(discord.SelectOption(
                    label=_ltr_line(e['nickname'])[:100], value=str(e['fid']),
                    description=f"ID {e['fid']} · {format_damage_for_embed(e['total'])} total · {e['hunts']} hunts"[:100]))
            sel = discord.ui.Select(placeholder="View a player's history…", options=opts, row=0)
            sel.callback = self._on_player_selected
            self.add_item(sel)
        # Row 1: pagination right below the dropdown (Prev · Page X/Y · Next).
        total_pages = self._total_pages()
        if total_pages > 1:
            prev_btn = discord.ui.Button(label="Prev", emoji=theme.prevIcon,
                style=discord.ButtonStyle.secondary, row=1, disabled=(self.page == 0))
            prev_btn.callback = self._on_prev
            page_lbl = discord.ui.Button(label=f"Page {self.page + 1}/{total_pages}",
                style=discord.ButtonStyle.secondary, row=1, disabled=True)
            next_btn = discord.ui.Button(label="Next", emoji=theme.nextIcon,
                style=discord.ButtonStyle.secondary, row=1,
                disabled=(self.page >= total_pages - 1))
            next_btn.callback = self._on_next
            self.add_item(prev_btn)
            self.add_item(page_lbl)
            self.add_item(next_btn)
        # Row 2: sort toggles — active mode highlighted.
        for mode, label in (('total', "Sort: Total"), ('hunts', "Sort: Hunts"), ('avg', "Sort: Average")):
            btn = discord.ui.Button(
                label=label, row=2,
                style=(discord.ButtonStyle.success if self.sort_mode == mode
                       else discord.ButtonStyle.secondary))
            btn.callback = self._make_sort_cb(mode)
            self.add_item(btn)
        # Row 3: Back (kept apart from pagination to avoid confusion).
        back_btn = discord.ui.Button(label="Back", emoji=theme.backIcon,
                                     style=discord.ButtonStyle.secondary, row=3)
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    def _make_sort_cb(self, mode):
        async def _cb(interaction: discord.Interaction):
            if not await check_interaction_user(interaction, self.original_user_id):
                return
            if self.sort_mode == mode:
                await interaction.response.defer()
                return
            self.sort_mode = mode
            self.page = 0
            self._apply_sort()
            self._build_components()
            await interaction.response.edit_message(embed=self.build_embed(), view=self)
        return _cb

    async def _on_player_selected(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        fid = int(interaction.data['values'][0])
        view = PlayerHistoryView(
            cog=self.cog, original_user_id=self.original_user_id,
            alliance_id=self.alliance_id, alliance_name=self.alliance_name,
            fid=fid, hunting_trap=self.hunting_trap, parent_view=self)
        await view.render(interaction)

    async def _on_prev(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.page = max(0, self.page - 1)
        self._build_components()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_next(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.page = min(self._total_pages() - 1, self.page + 1)
        self._build_components()
        await interaction.response.edit_message(embed=self.build_embed(), view=self)

    async def _on_back(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        # Return to the exact chart view we came from (preserves trap + range,
        # including All Time, which a rebuilt view would otherwise reset to 3m).
        if self.chart_view is not None:
            await self.chart_view.try_redraw(interaction)
        else:
            await self.cog.show_bear_track_menu(interaction)


# ---------------------------------------------------------------------------
# PlayerHistoryView — one player's damage history + personal chart
# ---------------------------------------------------------------------------

class PlayerHistoryView(discord.ui.View):
    def __init__(self, *, cog, original_user_id, alliance_id, alliance_name, fid,
                 hunting_trap, parent_view):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliance_id = alliance_id
        self.alliance_name = alliance_name
        self.fid = fid
        # History defaults to a single trap; 'both' overlays every series. Snap the
        # requested slot to one the player actually has data in.
        self._trap_slots = player_trap_slots(alliance_id, fid)
        try:
            ht = int(hunting_trap)
            ht = ht if 1 <= ht <= MAX_TRAPS else None
        except (TypeError, ValueError):
            ht = None
        if ht is None or (self._trap_slots and ht not in self._trap_slots):
            ht = 'both' if len(self._trap_slots) > 1 else (self._trap_slots[0] if self._trap_slots else 1)
        self.hunting_trap = ht
        self.parent_view = parent_view
        self.nickname = str(fid)
        self.records: list = []
        self._load()
        self._build_components()

    def _load(self):
        cur = self.cog.bear_cursor
        sql = ("SELECT bh.date, bh.hunting_trap, bpd.damage, bpd.rank, bpd.resolved_nickname "
               "FROM bear_player_damage bpd JOIN bear_hunts bh ON bh.id = bpd.hunt_id "
               "WHERE bpd.fid = ? AND bh.alliance_id = ?")
        params: list = [self.fid, self.alliance_id]
        if self.hunting_trap != 'both':
            sql += " AND bh.hunting_trap = ?"
            params.append(int(self.hunting_trap))
        sql += " ORDER BY bh.date ASC"
        cur.execute(sql, params)
        self.records = cur.fetchall()
        if self.records:
            self.nickname = self.records[-1][4] or str(self.fid)

    def _build_components(self):
        self.clear_items()
        trap_buttons = [(s, f"Trap {s}") for s in self._trap_slots]
        if len(self._trap_slots) > 1:
            trap_buttons.append(('both', "All Traps"))
        for trap, label in trap_buttons:
            btn = discord.ui.Button(
                label=label, row=0,
                style=(discord.ButtonStyle.success if self.hunting_trap == trap
                       else discord.ButtonStyle.secondary))
            btn.callback = self._make_trap_cb(trap)
            self.add_item(btn)
        back_btn = discord.ui.Button(label="Back", emoji=theme.backIcon,
                                     style=discord.ButtonStyle.secondary, row=1)
        back_btn.callback = self._on_back
        self.add_item(back_btn)

    def build(self):
        trap_label = "All Traps" if self.hunting_trap == 'both' else f"Trap {self.hunting_trap}"
        embed = discord.Embed(
            title=f"{theme.chartIcon} {_isolate_rtl(self.nickname)} · {trap_label} History",
            color=theme.emColor1)
        if not self.records:
            embed.description = "*No recorded hunts for this player in this filter.*"
            return embed, None
        # Same-trap delta within the listing.
        lines = []
        last_by_trap: dict = {}
        for dt, trap, dmg, rank, _ in self.records:
            rank_str = f"#{rank}" if rank is not None else "#?"
            prev = last_by_trap.get(trap)
            delta = ""
            if prev:
                pct = (dmg - prev) / prev * 100.0 if prev else 0
                delta = f"  {_format_delta_pct(pct)}"
            last_by_trap[trap] = dmg
            lines.append(_ltr_line(
                f"`{dt}` · Trap {trap} - {rank_str} — `{format_damage_for_embed(dmg)}`{delta}"))
        embed.description = "\n".join(lines[-25:])
        values = [int(r[2]) for r in self.records]
        total = sum(values)
        avg = total // len(values)
        embed.set_footer(
            text=f"{len(self.records)} hunt(s) · total {format_damage_for_embed(total)} "
                 f"· avg {format_damage_for_embed(avg)}")
        # Chart: one series per trap when 'both', else a single line.
        if self.hunting_trap == 'both':
            series = []
            for t in self._trap_slots:
                pts = [(datetime.strptime(r[0], "%Y-%m-%d"), int(r[2]))
                       for r in self.records if r[1] == t]
                if pts:
                    series.append((f"Trap {t}", [p[0] for p in pts], [p[1] for p in pts]))
            file = _render_damage_chart(
                None, None, series=series,
                title=f"{self.nickname} Damage Over Time", ylabel="Damage")
        else:
            dates = [datetime.strptime(r[0], "%Y-%m-%d") for r in self.records]
            file = _render_damage_chart(
                dates, values, title=f"{self.nickname} Damage Over Time", ylabel="Damage")
        if file is not None:
            embed.set_image(url="attachment://plot.png")
        return embed, file

    def _make_trap_cb(self, trap):
        async def _cb(interaction: discord.Interaction):
            if not await check_interaction_user(interaction, self.original_user_id):
                return
            if self.hunting_trap == trap:
                await interaction.response.defer()
                return
            self.hunting_trap = trap
            self._load()
            self._build_components()
            await self.render(interaction)
        return _cb

    async def render(self, interaction: discord.Interaction):
        # Chart render can exceed the 3s ack window and blocks the loop — defer + off-thread.
        if not interaction.response.is_done():
            await interaction.response.defer()
        embed, file = await asyncio.to_thread(self.build)
        await interaction.edit_original_response(
            embed=embed, view=self, attachments=[file] if file else [])

    async def _on_back(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.parent_view._build_components()
        await interaction.response.edit_message(
            embed=self.parent_view.build_embed(), view=self.parent_view, attachments=[])


# ---------------------------------------------------------------------------
# BearSettingsView — settings management
# ---------------------------------------------------------------------------

class BearSettingsView(discord.ui.View):
    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliance_id: int | None = None
        self._build_components()

    def _build_components(self):
        self.clear_items()
        options = build_alliance_options(self.cog.alliance_conn)
        self.add_item(AllianceSelect(self, options, action="manage"))

        has_alliance = self.alliance_id is not None
        settings = self.cog.get_bear_settings(self.alliance_id) if has_alliance else {}

        def access(key):
            return "Admins only" if settings.get(key) else "Everyone"

        # Rows: session behaviour, permissions, info message, then Back.
        timeout_btn = discord.ui.Button(label="Session Timeout", style=discord.ButtonStyle.primary, emoji=theme.hourglassIcon, row=1, disabled=not has_alliance)
        timeout_btn.callback = self._session_timeout_callback
        self.add_item(timeout_btn)
        self._add_setting_button("Auto-Delete", settings.get("auto_delete_screenshots"), theme.trashIcon, self._toggle_auto_delete_callback, 1)
        self._add_setting_button("Name History", settings.get("match_all_history"), theme.listIcon, self._toggle_history_callback, 1)

        self._add_setting_button("Uploaders", settings.get("admin_only_add"), theme.lockIcon, self._toggle_add_callback, 2,
                                 state=access("admin_only_add"))
        self._add_setting_button("Viewers", settings.get("admin_only_view"), theme.eyeIcon, self._toggle_view_callback, 2,
                                 state=access("admin_only_view"))
        editors = settings.get("review_editors", "uploader")
        self._add_setting_button("Editors", editors != "uploader", theme.editListIcon, self._toggle_edit_callback, 2,
                                 state=editor_mode_label(editors))

        self._add_setting_button("Info Message", settings.get("post_info_message"), theme.documentIcon, self._toggle_info_message_callback, 3)
        self._add_setting_button("Pin Info", settings.get("pin_info_message"), theme.pinIcon, self._toggle_pin_info_callback, 3)

        back_btn = discord.ui.Button(label="Back", style=discord.ButtonStyle.secondary, emoji=theme.backIcon, row=4)
        back_btn.callback = self._back_callback
        self.add_item(back_btn)

    def _add_setting_button(self, name, highlighted, emoji, callback, row, state=None):
        """A setting shows its value ("Auto-Delete: On") and turns green when on or restricted."""
        if self.alliance_id is None:
            label, style = name, discord.ButtonStyle.secondary
        else:
            label = f"{name}: {state or ('On' if highlighted else 'Off')}"
            style = discord.ButtonStyle.success if highlighted else discord.ButtonStyle.secondary
        button = discord.ui.Button(label=label, style=style, emoji=emoji, row=row,
                                   disabled=self.alliance_id is None)
        button.callback = callback
        self.add_item(button)

    def _build_embed(self) -> discord.Embed:
        embed = discord.Embed(
            title=f"{theme.settingsIcon} Bear Settings",
            description=(
                f"Operational settings: session pacing, cleanup, who "
                f"can interact with the system and more. \n\n"
                f"**Available Settings**\n"
                f"{theme.upperDivider}\n"
                f"{theme.hourglassIcon} **Session Timeout**\n"
                f"└ Minutes to wait for more screenshots before finalising the event (1-60)\n\n"
                f"{theme.trashIcon} **Auto-Delete**\n"
                f"└ Delete uploaded screenshots after event submission\n\n"
                f"{theme.listIcon} **Name History**\n"
                f"└ Whether to match players by all their past names\n"
                f"└ Their current & event-date names are always matched\n\n"
                f"{theme.lockIcon} **Uploaders / Viewers**\n"
                f"└ Whether everyone or only admins can add hunts and see saved data\n\n"
                f"{theme.editListIcon} **Editors**\n"
                f"└ Who can fix an uploaded hunt before it's saved: just the uploader, admins too, or anyone\n\n"
                f"{theme.documentIcon} **Info Message / Pin Info**\n"
                f"└ Pinned helper in the bear channel explaining which mail to upload\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1
        )

        if self.alliance_id:
            settings = self.cog.get_bear_settings(self.alliance_id)
            view_text = "Admins only" if settings["admin_only_view"] else "Everyone"
            add_text = "Admins only" if settings["admin_only_add"] else "Everyone"
            timeout_min = settings["session_timeout_min"]
            auto_delete_text = "On" if settings["auto_delete_screenshots"] else "Off"
            history_text = "On" if settings["match_all_history"] else "Off"
            if settings["post_info_message"] and settings["pin_info_message"]:
                info_text = "On (Pinned)"
            elif settings["post_info_message"]:
                info_text = "On"
            else:
                info_text = "Off"

            current_settings = (
                f"{theme.upperDivider}\n"
                f"**Session Timeout:** {timeout_min} min\n"
                f"**Auto-Delete Screenshots:** {auto_delete_text}\n"
                f"**Name History:** {history_text}\n"
                f"**Info Message:** {info_text}\n"
                f"**Uploaders:** {add_text}\n"
                f"**Viewers:** {view_text}\n"
                f"**Editors:** {editor_mode_label(settings['review_editors'])}\n"
                f"{theme.lowerDivider}"
            )
            embed.add_field(name="Current Settings", value=current_settings, inline=False)

        return embed

    async def on_alliance_selected(self, interaction: discord.Interaction):
        """Called by AllianceSelect when an alliance is picked."""
        if not self.alliance_id:
            return
        self._build_components()
        embed = self._build_embed()
        await interaction.response.edit_message(content=None, view=self, embed=embed)

    async def _session_timeout_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        await interaction.response.send_modal(
            SessionTimeoutModal(self.cog, self.alliance_id, settings["session_timeout_min"], self)
        )

    async def _toggle_auto_delete_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        new_value = 0 if settings["auto_delete_screenshots"] else 1
        self.cog.update_bear_setting(self.alliance_id, "bear_auto_delete_screenshots", new_value)
        self._build_components()
        embed = self._build_embed()
        on_off = "On" if new_value else "Off"
        embed.description += f"\n{theme.verifiedIcon} Auto-delete is now **{on_off}**."
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _toggle_history_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        new_value = 0 if settings["match_all_history"] else 1
        self.cog.update_bear_setting(self.alliance_id, "bear_match_all_history", new_value)
        self._build_components()
        embed = self._build_embed()
        on_off = "On" if new_value else "Off"
        embed.description += f"\n{theme.verifiedIcon} Name History is now **{on_off}**."
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _toggle_info_message_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not await self.cog.check_bear_permission(interaction, self.alliance_id, "manage"):
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        new_value = 0 if settings["post_info_message"] else 1
        self.cog.update_bear_setting(self.alliance_id, "bear_post_info_message", new_value)
        note = await self._apply_info_refresh(settings["channel_id"])
        self._build_components()
        embed = self._build_embed()
        on_off = "On" if new_value else "Off"
        embed.description += f"\n{theme.verifiedIcon} Info message is now **{on_off}**.{note}"
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _toggle_pin_info_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        if not await self.cog.check_bear_permission(interaction, self.alliance_id, "manage"):
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        new_value = 0 if settings["pin_info_message"] else 1
        self.cog.update_bear_setting(self.alliance_id, "bear_pin_info_message", new_value)
        note = await self._apply_info_refresh(settings["channel_id"])
        self._build_components()
        embed = self._build_embed()
        on_off = "On" if new_value else "Off"
        embed.description += f"\n{theme.verifiedIcon} Pin info is now **{on_off}**.{note}"
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _apply_info_refresh(self, channel_id) -> str:
        """Refresh the channel's info message; return a short note if no channel
        is configured yet (so the toggle still saves but the admin knows why
        nothing was posted)."""
        if not channel_id:
            return " (set a bear channel first to post it)"
        try:
            await self.cog.refresh_bear_info_message(self.alliance_id)
        except Exception as e:
            logger.warning(f"Could not refresh bear info message: {e}")
        return ""

    async def _toggle_add_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        await self._toggle_permission(interaction, "add")

    async def _toggle_view_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        await self._toggle_permission(interaction, "view")

    async def _toggle_edit_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        new_mode = next_editor_mode(settings["review_editors"])
        self.cog.update_bear_setting(self.alliance_id, "bear_review_editors", new_mode)
        self._build_components()
        embed = self._build_embed()
        embed.description += f"\n{theme.verifiedIcon} Editors set to **{editor_mode_label(new_mode)}**."
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _toggle_permission(self, interaction: discord.Interaction, mode: str):
        settings = self.cog.get_bear_settings(self.alliance_id)
        key = f"admin_only_{mode}"
        current = settings.get(key, 0)
        new_value = 0 if current else 1

        column = f"bear_admin_only_{mode}"
        self.cog.update_bear_setting(self.alliance_id, column, new_value)

        self._build_components()
        embed = self._build_embed()
        who = "Uploaders" if mode == "add" else "Viewers"
        embed.description += f"\n{theme.verifiedIcon} {who} set to **{'Admins only' if new_value else 'Everyone'}**."
        await safe_edit_message(interaction, embed=embed, view=self, content=None)

    async def _back_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await self.cog.show_bear_track_menu(interaction)


# ---------------------------------------------------------------------------
# OCR language configuration
# ---------------------------------------------------------------------------

class BearOcrLanguagesView(discord.ui.View):
    """Per-alliance OCR language picker — a single primary engine plus
    any number of fallback engines to retry with when a row's name came
    back unreadable from the primary pass. Settings persist as soon as
    the admin changes a dropdown.
    """

    def __init__(self, cog, alliance_id, original_user_id, parent_view):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.alliance_id = alliance_id
        self.original_user_id = original_user_id
        self.parent = parent_view
        self._build()

    def _build(self):
        self.clear_items()
        primary, fallbacks = self.cog.get_ocr_language_settings(self.alliance_id)
        auto_manage = self.cog.get_ocr_auto_manage(self.alliance_id)

        def _cost_description(code: str) -> str:
            fp = _OCR_LANG_FOOTPRINT_MB.get(code)
            if not fp:
                return None
            return f"~{fp['ram']} MB RAM · ~{fp['disk']} MB disk"

        primary_opts = [
            discord.SelectOption(
                label=label, value=code,
                description=_cost_description(code),
                default=(code == primary),
            )
            for code, label in OCR_LANGUAGES
        ]
        primary_select = discord.ui.Select(
            placeholder="Primary OCR language",
            options=primary_opts, min_values=1, max_values=1, row=0,
        )
        primary_select.callback = self._on_primary_change
        self.add_item(primary_select)

        fb_opts = [
            discord.SelectOption(
                label=label, value=code,
                description=_cost_description(code),
                default=(code in fallbacks),
            )
            for code, label in OCR_LANGUAGES if code != primary
        ]
        if fb_opts:
            fb_select = discord.ui.Select(
                placeholder=("Fallbacks auto-managed from your roster"
                             if auto_manage
                             else "Fallback languages (optional, pick any number)"),
                options=fb_opts,
                min_values=0, max_values=len(fb_opts), row=1,
                disabled=auto_manage,  # bot-managed → read-only; toggle off to edit
            )
            fb_select.callback = self._on_fallbacks_change
            self.add_item(fb_select)

        manage_btn = discord.ui.Button(
            label=f"Auto-manage: {'On' if auto_manage else 'Off'}",
            emoji=theme.cleanIcon,
            style=discord.ButtonStyle.success if auto_manage else discord.ButtonStyle.secondary,
            row=2,
        )
        manage_btn.callback = self._on_auto_manage_toggle
        self.add_item(manage_btn)

        back = discord.ui.Button(
            label="Back", style=discord.ButtonStyle.secondary,
            emoji=theme.backIcon, row=2,
        )
        back.callback = self._on_back
        self.add_item(back)

    def _build_embed(self):
        primary, fallbacks = self.cog.get_ocr_language_settings(self.alliance_id)
        primary_label = OCR_LANG_LABEL.get(primary, primary)
        fb_labels = [OCR_LANG_LABEL.get(c, c) for c in fallbacks]

        description = (
            f"Pick which OCR models read player names off screenshots. Each "
            f"model handles a specific script. Memory and disk cost per "
            f"language are shown in the dropdowns.\n\n"
            f"{theme.upperDivider}\n"
            f"**Primary:** {primary_label}\n"
            f"└ Runs first on every screenshot.\n\n"
            f"**Fallbacks:** {', '.join(fb_labels) if fb_labels else '*(none)*'}\n"
            f"└ Re-OCR rows the primary couldn't read (mixed-script alliances).\n\n"
            f"{theme.cleanIcon} **Auto-manage**\n"
            f"└ On: the bot picks fallback engines automatically from your "
            f"members' name scripts. Cyrillic, Arabic, etc. are enabled only when a "
            f"member actually uses them, and dropped when they leave. Turn off to "
            f"choose fallbacks manually.\n"
            f"{theme.lowerDivider}\n"
        )
        description += self._build_effectiveness_section(primary, fallbacks)
        return discord.Embed(
            title=f"{theme.globeIcon} Character Recognition",
            description=description,
            color=theme.emColor1,
        )

    def _build_effectiveness_section(self, primary: str, fallbacks: list) -> str:
        """Per-language stats grouped into Primary / Fallback sections."""
        stats = get_ocr_lang_stats(self.alliance_id)
        if not stats:
            return (
                f"\n{theme.upperDivider}\n"
                f"**Effectiveness**: *no OCR runs recorded yet for this "
                f"alliance. Stats appear here after a few hunts.*\n"
                f"{theme.lowerDivider}"
            )

        configured = {primary, *fallbacks}
        primary_stats = sorted(
            (s for s in stats if s['role'] == 'primary'),
            key=lambda s: -s['runs'],
        )
        fallback_stats = sorted(
            (s for s in stats if s['role'] == 'fallback'),
            key=lambda s: -s['runs'],
        )

        def _fmt_row(s, is_fallback: bool) -> str:
            runs = s['runs']
            filled = s['rows_filled']
            in_use = s['lang'] in configured
            if is_fallback and in_use and runs >= 5 and filled == 0:
                marker = theme.warnIcon
            elif filled > 0:
                marker = theme.verifiedIcon
            else:
                marker = "  "  # two-space pad keeps columns aligned
            last_used = _format_last_used(s.get('last_run_at'))
            return (
                f"{marker} `{s['lang']:<11}` "
                f"runs `{runs:>3}` · filled `{filled:>3}` · "
                f"last used {last_used}"
            )

        lines = [f"\n{theme.upperDivider}"]
        if primary_stats:
            lines.append("**Primary engines** *(run on every screenshot)*")
            for s in primary_stats:
                lines.append(_fmt_row(s, is_fallback=False))
        if fallback_stats:
            if primary_stats:
                lines.append("")  # visual separator
            lines.append("**Fallback engines**")
            for s in fallback_stats:
                lines.append(_fmt_row(s, is_fallback=True))
            stale = [s for s in fallback_stats
                     if s['lang'] in configured
                     and s['runs'] >= 5 and s['rows_filled'] == 0]
            # Only actionable in manual mode — auto-manage already drops langs no
            # member uses.
            if stale and not self.cog.get_ocr_auto_manage(self.alliance_id):
                names = ", ".join(f"`{s['lang']}`" for s in stale)
                lines.append(
                    f"\n{theme.warnIcon} *Consider removing: {names} — "
                    f"5+ runs without filling a row.*"
                )

        # Engines configured but not yet recorded (fresh install / new fallback).
        recorded_keys = {(s['lang'], s['role']) for s in stats}
        pending = []
        if (primary, 'primary') not in recorded_keys:
            pending.append(primary)
        for fb in fallbacks:
            if (fb, 'fallback') not in recorded_keys and fb != primary:
                pending.append(fb)
        if pending:
            labels = ", ".join(f"`{c}`" for c in pending)
            lines.append(f"\n*(configured but no runs yet: {labels})*")

        lines.append(theme.lowerDivider)
        return "\n".join(lines)

    async def _on_primary_change(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        new_primary = interaction.data['values'][0]
        try:
            self.cog.set_ocr_language_settings(self.alliance_id, primary=new_primary)
        except ValueError as e:
            await interaction.response.send_message(
                f"{theme.deniedIcon} {e}", ephemeral=True
            )
            return
        self._build()
        await interaction.response.edit_message(embed=self._build_embed(), view=self)

    async def _on_fallbacks_change(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        selected = list(interaction.data.get('values') or [])
        self.cog.set_ocr_language_settings(self.alliance_id, fallbacks=selected)
        self._build()
        await interaction.response.edit_message(embed=self._build_embed(), view=self)

    async def _on_auto_manage_toggle(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        new_value = not self.cog.get_ocr_auto_manage(self.alliance_id)
        self.cog.set_ocr_auto_manage(self.alliance_id, new_value)
        self._build()
        await interaction.response.edit_message(embed=self._build_embed(), view=self)

    async def _on_back(self, interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        self.parent._build_components()
        await interaction.response.edit_message(
            embed=self.parent._build_embed(), view=self.parent,
        )


# ---------------------------------------------------------------------------
# Supporting views and modals
# ---------------------------------------------------------------------------

class DateRangeModal(discord.ui.Modal, title="Select Date Range"):
    from_date = discord.ui.TextInput(
        label="From Date (YYYY-MM-DD)", required=False, placeholder="2026-01-01"
    )
    to_date = discord.ui.TextInput(
        label="To Date (YYYY-MM-DD)", required=False, placeholder="2026-01-31"
    )

    def __init__(self, parent_view: BearDamageView):
        super().__init__()
        self.parent_view = parent_view
        if self.parent_view.from_date:
            self.from_date.default = self.parent_view.from_date.strftime("%Y-%m-%d")
        if self.parent_view.to_date:
            self.to_date.default = self.parent_view.to_date.strftime("%Y-%m-%d")

    async def on_submit(self, interaction: discord.Interaction):
        try:
            if self.from_date.value:
                self.parent_view.from_date = datetime.strptime(self.from_date.value, "%Y-%m-%d").date()
            if self.to_date.value:
                self.parent_view.to_date = datetime.strptime(self.to_date.value, "%Y-%m-%d").date()
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Invalid date format. Use YYYY-MM-DD.", ephemeral=True
            )
            return

        # User chose dates manually — drop the active preset so no button
        # is highlighted as 'current'.
        self.parent_view.preset = None
        await self.parent_view.try_redraw(interaction)


class BearChannelSetupView(discord.ui.View):
    """Per-alliance bear setup: where to listen, what to listen for, and
    how to read the screenshots. Operational settings live in
    `BearSettingsView`."""

    def __init__(self, cog, original_user_id):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.original_user_id = original_user_id
        self.alliance_id: int | None = None
        self._build_components()

    def _build_components(self):
        self.clear_items()
        opts = build_alliance_options(self.cog.alliance_conn)
        for opt in opts:
            opt.default = (int(opt.value) == (self.alliance_id or 0))
        self.add_item(AllianceSelect(self, opts, action="manage"))

        has_alliance = self.alliance_id is not None

        channel_btn = discord.ui.Button(label="Change Channel", style=discord.ButtonStyle.primary, emoji=theme.announceIcon, row=2, disabled=not has_alliance)
        channel_btn.callback = self._change_channel_callback
        self.add_item(channel_btn)

        ocr_btn = discord.ui.Button(label="Character Recognition", style=discord.ButtonStyle.primary, emoji=theme.globeIcon, row=2, disabled=not has_alliance)
        ocr_btn.callback = self._ocr_languages_callback
        self.add_item(ocr_btn)

        keywords_btn = discord.ui.Button(label="Keywords", style=discord.ButtonStyle.primary, emoji=theme.editListIcon, row=2, disabled=not has_alliance)
        keywords_btn.callback = self._manage_keywords_callback
        self.add_item(keywords_btn)

        range_btn = discord.ui.Button(label="Damage Range", style=discord.ButtonStyle.primary, emoji=theme.chartIcon, row=2, disabled=not has_alliance)
        range_btn.callback = self._set_range_callback
        self.add_item(range_btn)

        back_btn = discord.ui.Button(label="Back", style=discord.ButtonStyle.secondary, emoji=theme.backIcon, row=3)
        back_btn.callback = self._back_callback
        self.add_item(back_btn)

    def _build_embed(self) -> discord.Embed:
        embed = discord.Embed(
            title=f"{theme.editListIcon} Bear Channel Setup",
            description=(
                f"Per-alliance setup for screenshot collection: which "
                f"channel to watch, which messages to process, and how to "
                f"read them.\n\n"
                f"**Available Operations**\n"
                f"{theme.upperDivider}\n"
                f"{theme.announceIcon} **Change Channel**\n"
                f"└ Which channel the bot watches for Bear screenshot uploads "
                f"(**required**)\n\n"
                f"{theme.globeIcon} **Character Recognition**\n"
                f"└ Pick the characters the bot should recognize in player "
                f"names; adjust based on what your names use\n\n"
                f"{theme.editListIcon} **Keywords**\n"
                f"└ Words required in the message text to trigger processing; "
                f"use this if folks upload other images in the same channel; "
                f"blank = accept all (default)\n\n"
                f"{theme.chartIcon} **Damage Range**\n"
                f"└ Default lookback for the auto-posted summary chart "
                f"after each hunt; `0` = full history (default)\n"
                f"{theme.lowerDivider}"
            ),
            color=theme.emColor1,
        )

        if self.alliance_id is not None:
            settings = self.cog.get_bear_settings(self.alliance_id)
            channel = (
                f"<#{settings['channel_id']}>" if settings.get('channel_id')
                else "**Not set** — required"
            )
            keywords = ", ".join(settings["keywords"]) if settings["keywords"] else "None"
            damage_range = settings["damage_range"]
            primary, fallbacks = self.cog.get_ocr_language_settings(self.alliance_id)
            primary_label = OCR_LANG_LABEL.get(primary, primary)
            fb_labels = [OCR_LANG_LABEL.get(c, c) for c in fallbacks]
            ocr_summary = primary_label + (
                f" · fallbacks: {', '.join(fb_labels)}" if fb_labels else ""
            )
            embed.add_field(
                name="Current Setup",
                value=(
                    f"{theme.upperDivider}\n"
                    f"**Channel:** {channel}\n"
                    f"**Keywords:** {keywords}\n"
                    f"**Damage Range:** {damage_range} day(s)"
                    f"{' (full history)' if damage_range == 0 else ''}\n"
                    f"**OCR:** {ocr_summary}\n"
                    f"{theme.lowerDivider}"
                ),
                inline=False,
            )
        return embed

    async def on_alliance_selected(self, interaction: discord.Interaction):
        self._build_components()
        await interaction.response.edit_message(embed=self._build_embed(), view=self)

    async def _change_channel_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        view = BearChannelSelectView(
            cog=self.cog, alliance_id=self.alliance_id,
            parent_view=self, parent_message=interaction.message,
        )
        await interaction.response.send_message(
            "Select the bear score channel for this alliance:",
            view=view, ephemeral=True,
        )

    async def _manage_keywords_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        current_keywords = ", ".join(settings["keywords"])
        await interaction.response.send_modal(
            KeywordsModal(current_keywords, self.cog, self.alliance_id, self)
        )

    async def _set_range_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        settings = self.cog.get_bear_settings(self.alliance_id)
        await interaction.response.send_modal(
            DamageRangeModal(self.cog, self.alliance_id, settings["damage_range"], self)
        )

    async def _ocr_languages_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        allowed = await self.cog.check_bear_permission(interaction, self.alliance_id, "manage")
        if not allowed:
            return
        view = BearOcrLanguagesView(self.cog, self.alliance_id, self.original_user_id, self)
        await interaction.response.edit_message(embed=view._build_embed(), view=view)

    async def _back_callback(self, interaction: discord.Interaction):
        if not await check_interaction_user(interaction, self.original_user_id):
            return
        await self.cog.show_bear_track_menu(interaction)


class BearChannelSelectView(discord.ui.View):
    def __init__(self, cog, alliance_id: int, parent_view, parent_message: discord.Message = None):
        super().__init__(timeout=menu_timeout())
        self.cog = cog
        self.alliance_id = alliance_id
        self.parent_view = parent_view
        self.parent_message = parent_message
        self.add_item(BearChannelSelect(self))


class BearChannelSelect(discord.ui.ChannelSelect):
    def __init__(self, parent_view: BearChannelSelectView):
        super().__init__(
            placeholder="Select a channel...",
            min_values=1,
            max_values=1,
            channel_types=[discord.ChannelType.text, discord.ChannelType.news]
        )
        self.parent_view = parent_view

    async def callback(self, interaction: discord.Interaction):
        try:
            selected_channel = self.values[0]
            channel_id = selected_channel.id

            # Reservation check: refuse if this channel already serves another
            # alliance for Bear or Screenshot Upload.
            from .attendance_ocr_setup import (
                find_conflicting_channel_owner, format_channel_conflict,
            )
            conflict = find_conflicting_channel_owner(
                channel_id, self.parent_view.alliance_id
            )
            if conflict is not None:
                await interaction.response.edit_message(
                    content=f"{theme.deniedIcon} " + format_channel_conflict(
                        conflict, selected_channel.mention
                    ),
                    view=None,
                )
                return

            self.parent_view.cog.update_bear_setting(
                self.parent_view.alliance_id,
                "bear_score_channel",
                channel_id
            )

            # Post/refresh the "what to upload" info message in the new channel.
            try:
                await self.parent_view.cog.refresh_bear_info_message(self.parent_view.alliance_id)
            except Exception as e:
                logger.warning(f"Could not refresh bear info message: {e}")

            await interaction.response.edit_message(
                content=f"{theme.verifiedIcon} Bear score channel set to {selected_channel.mention}",
                view=None
            )

            # Refresh parent settings embed on the original message
            try:
                parent_msg = self.parent_view.parent_message
                if parent_msg:
                    settings_view = self.parent_view.parent_view
                    embed = settings_view._build_embed()
                    await parent_msg.edit(embed=embed, view=settings_view)
            except Exception as e:
                logger.warning(f"Could not refresh parent settings embed: {e}")

        except Exception as e:
            logger.error(f"BearChannelSelect callback error: {e}")
            print(f"[ERROR] BearChannelSelect callback error: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to save channel.", ephemeral=True
            )


class KeywordsModal(discord.ui.Modal):
    def __init__(self, current_keywords: str, cog, alliance_id: int,
                 parent_view):
        super().__init__(title="Manage Bear Keywords")
        self.cog = cog
        self.alliance_id = alliance_id
        self.parent_view = parent_view

        self.keywords_input = discord.ui.TextInput(
            label="Required words in the typed message text",
            style=discord.TextStyle.paragraph,
            default=current_keywords or "",
            placeholder="comma-separated, e.g. bear, damage. Blank = accept any upload.",
            required=False,
            max_length=400
        )
        self.add_item(self.keywords_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            keywords = self.keywords_input.value.strip()
            keyword_csv = ", ".join([kw.strip() for kw in keywords.split(",") if kw.strip()]) if keywords else None

            self.cog.update_bear_setting(self.alliance_id, "bear_keywords", keyword_csv)

            embed = self.parent_view._build_embed()
            embed.description += f"\n{theme.verifiedIcon} Keywords updated."
            await safe_edit_message(interaction, embed=embed, view=self.parent_view, content=None)

        except Exception as e:
            logger.error(f"KeywordsModal error: {e}")
            print(f"[ERROR] KeywordsModal error: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to update keywords.", ephemeral=True
            )


class DamageRangeModal(discord.ui.Modal):
    def __init__(self, cog, alliance_id: int, current_range: int,
                 parent_view):
        super().__init__(title="Set Damage History Range")
        self.cog = cog
        self.alliance_id = alliance_id
        self.parent_view = parent_view

        self.range_input = discord.ui.TextInput(
            label="Number of days (0 = full history)",
            placeholder="Enter number of days",
            default=str(current_range),
            required=True,
            max_length=5
        )
        self.add_item(self.range_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            days = int(self.range_input.value.strip())
            if days < 0:
                raise ValueError
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Please enter a non-negative whole number.", ephemeral=True
            )
            return

        try:
            self.cog.update_bear_setting(self.alliance_id, "bear_damage_range", days)
        except Exception as e:
            logger.error(f"Failed to update damage range: {e}")
            print(f"[ERROR] Failed to update damage range: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to save damage range.", ephemeral=True
            )
            return

        embed = self.parent_view._build_embed()
        embed.description += f"\n{theme.verifiedIcon} Damage range set to {days} days."
        await safe_edit_message(interaction, embed=embed, view=self.parent_view, content=None)


class SessionTimeoutModal(discord.ui.Modal):
    def __init__(self, cog, alliance_id: int, current_timeout: int,
                 parent_view):
        super().__init__(title="Set Session Timeout")
        self.cog = cog
        self.alliance_id = alliance_id
        self.parent_view = parent_view

        self.timeout_input = discord.ui.TextInput(
            label="Minutes to wait for more screenshots (1-60)",
            placeholder="e.g. 15",
            default=str(current_timeout),
            required=True,
            max_length=3,
        )
        self.add_item(self.timeout_input)

    async def on_submit(self, interaction: discord.Interaction):
        try:
            minutes = int(self.timeout_input.value.strip())
            if not (1 <= minutes <= 60):
                raise ValueError
        except ValueError:
            await interaction.response.send_message(
                f"{theme.deniedIcon} Please enter a whole number between 1 and 60.",
                ephemeral=True,
            )
            return

        try:
            self.cog.update_bear_setting(self.alliance_id, "bear_session_timeout_min", minutes)
        except Exception as e:
            logger.error(f"Failed to update session timeout: {e}")
            print(f"[ERROR] Failed to update session timeout: {e}")
            await interaction.response.send_message(
                f"{theme.deniedIcon} Failed to save session timeout.", ephemeral=True
            )
            return

        embed = self.parent_view._build_embed()
        embed.description += f"\n{theme.verifiedIcon} Session timeout set to {minutes} min."
        await safe_edit_message(interaction, embed=embed, view=self.parent_view, content=None)


# ---------------------------------------------------------------------------
# DataSubmit — handles data insertion and view generation
# ---------------------------------------------------------------------------

class DataSubmit:
    def __init__(self, alliance_conn, bear_conn):
        self.alliance_conn = alliance_conn
        self.alliance_cursor = alliance_conn.cursor()
        self.bear_conn = bear_conn
        self.bear_cursor = bear_conn.cursor()

    def _load_existing_hunt(self, alliance_id, date, hunting_trap):
        """Return (hunt_id, rows) for a prior submission of this trap+date, else (None, [])."""
        if hunting_trap is None:
            return None, []
        if isinstance(date, datetime):
            date = date.strftime("%Y-%m-%d")
        self.bear_cursor.execute(
            "SELECT id FROM bear_hunts WHERE alliance_id=? AND date=? AND hunting_trap=?",
            (alliance_id, date, int(hunting_trap)),
        )
        row = self.bear_cursor.fetchone()
        if not row:
            return None, []
        self.bear_cursor.execute(
            "SELECT raw_name, resolved_nickname, damage, rank "
            "FROM bear_player_damage WHERE hunt_id=?",
            (row[0],),
        )
        rows = [{'name': r[0] or r[1] or '', 'damage': r[2], 'rank': r[3]}
                for r in self.bear_cursor.fetchall()]
        return row[0], rows

    async def process_full_submission(self, interaction, *, hunt_meta, player_rows,
                                      alliance_id=None, alliance_name=None,
                                      existing_hunt_id=None):
        """Persist a reviewed bear hunt: hunt summary + every player row.
        Rows with `fid is None` are saved with NULL fid so the raw OCR'd
        name and damage are preserved for later resolution from the
        records UI. Returns True once the hunt is persisted."""
        return await self._persist_hunt_and_render(
            interaction,
            date=hunt_meta['date'],
            hunting_trap=hunt_meta['hunting_trap'],
            rallies=hunt_meta.get('rallies'),
            total_damage=hunt_meta.get('total_damage') or 0,
            event_time=hunt_meta.get('event_time'),
            player_rows=player_rows,
            alliance_id=alliance_id, alliance_name=alliance_name,
            existing_hunt_id=existing_hunt_id,
        )

    async def _persist_hunt_and_render(self, interaction, *, date, hunting_trap, rallies,
                                       total_damage, event_time=None, player_rows=None,
                                       alliance_id=None, alliance_name=None,
                                       existing_hunt_id=None):
        """Insert one hunt row (and any provided player rows), then build
        and send the standard per-trap chart embed."""
        if not interaction.response.is_done():
            await interaction.response.defer()

        # Resolve alliance from channel when not passed in.
        if alliance_id is None:
            self.alliance_cursor.execute(
                "SELECT alliance_id FROM alliancesettings WHERE bear_score_channel = ?",
                (interaction.channel.id,),
            )
            row = self.alliance_cursor.fetchone()
            if not row:
                await interaction.followup.send(
                    f"{theme.deniedIcon} This channel is not configured as a bear score channel.",
                    ephemeral=True,
                )
                return False
            alliance_id = int(row[0])
        if alliance_name is None:
            self.alliance_cursor.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?", (alliance_id,)
            )
            arow = self.alliance_cursor.fetchone()
            alliance_name = arow[0] if arow else f"Alliance ID: {alliance_id}"

        if isinstance(date, datetime):
            date = date.strftime("%Y-%m-%d")
        hunting_trap = int(hunting_trap)
        rallies = int(rallies) if rallies is not None else None
        total_damage = int(total_damage)

        # Single transaction so a mid-loop failure rolls the hunt back instead of leaving it orphaned.
        matched = unmatched = 0
        edited = False
        try:
            if existing_hunt_id is not None:
                # Re-resolve by the current header (date/trap may have changed in review).
                self.bear_cursor.execute(
                    "SELECT id FROM bear_hunts WHERE alliance_id=? AND date=? AND hunting_trap=?",
                    (alliance_id, date, hunting_trap),
                )
                existing = self.bear_cursor.fetchone()
                if existing:
                    # Edit in place: keep the hunt record, refresh summary + rows.
                    hunt_id = existing[0]
                    self.bear_cursor.execute(
                        "UPDATE bear_hunts SET rallies=?, total_damage=?, event_time=? WHERE id=?",
                        (rallies, total_damage, event_time, hunt_id),
                    )
                    self.bear_cursor.execute(
                        "DELETE FROM bear_player_damage WHERE hunt_id=?", (hunt_id,)
                    )
                    edited = True
            if not edited:
                try:
                    self.bear_cursor.execute(
                        "INSERT INTO bear_hunts (alliance_id, date, hunting_trap, rallies, total_damage, event_time) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (alliance_id, date, hunting_trap, rallies, total_damage, event_time),
                    )
                    hunt_id = self.bear_cursor.lastrowid
                except sqlite3.IntegrityError:
                    self.bear_conn.rollback()
                    await interaction.followup.send(
                        f"{theme.warnIcon} This alliance already submitted this trap for that date.",
                        ephemeral=True,
                    )
                    return False

            learned: list[tuple] = []  # (name, fid) — learned AFTER commit
            if player_rows:
                for r in player_rows:
                    fid = r.get('fid')
                    # The assigned fid's own score, not the top candidate's —
                    # they differ when greedy picks a non-top match for dupes.
                    score = r.get('match_score')
                    if score is None and r.get('candidates'):
                        score = r['candidates'][0][2]
                    self.bear_cursor.execute(
                        "INSERT INTO bear_player_damage "
                        "(hunt_id, fid, raw_name, resolved_nickname, damage, rank, match_score) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (hunt_id, fid, r.get('name'), r.get('nickname'),
                         int(r['damage']), r.get('rank'), score),
                    )
                    if fid:
                        matched += 1
                        if r.get('name'):
                            learned.append((r['name'], fid))
                    else:
                        unmatched += 1
            self.bear_conn.commit()
        except Exception:
            self.bear_conn.rollback()
            raise

        # Learn aliases only AFTER the hunt is committed.
        for name, fid in learned:
            try:
                learn_alias(alliance_id, name, fid)
            except Exception as e:
                logger.warning(f"Bear OCR: post-commit learn_alias failed for {name!r}: {e}")

        # Mirror the saved hunt into an attendance event. Best-effort: a sync
        # failure must never roll back the saved hunt.
        if player_rows is not None:
            _sync_hunt_attendance(self, hunt_id, alliance_name)

        title_suffix = "Updated Submission" if edited else "Latest Submission"
        if player_rows:
            title_suffix += f" · {matched} player(s)"
            if unmatched:
                title_suffix += f" · {unmatched} unmatched"

        # Pull damage-range setting + per-trap history for the chart.
        self.alliance_cursor.execute(
            "SELECT bear_damage_range FROM alliancesettings WHERE alliance_id = ?",
            (alliance_id,),
        )
        range_row = self.alliance_cursor.fetchone()
        damage_range_days = range_row[0] if range_row and range_row[0] else 0

        self.bear_cursor.execute(
            "SELECT date, rallies, total_damage FROM bear_hunts "
            "WHERE alliance_id = ? AND hunting_trap = ? ORDER BY date ASC",
            (alliance_id, hunting_trap),
        )
        rows = self.bear_cursor.fetchall()
        if damage_range_days > 0:
            today = datetime.now(timezone.utc).date()
            range_start = today - timedelta(days=damage_range_days)
            filtered_rows = [
                r for r in rows
                if datetime.strptime(r[0], "%Y-%m-%d").date() >= range_start
            ] or rows
        else:
            filtered_rows = rows

        dates = [datetime.strptime(r[0], "%Y-%m-%d") for r in filtered_rows]
        rallies_list = [int(r[1]) if r[1] else 0 for r in filtered_rows]
        total_damages = [int(r[2]) if r[2] else 0 for r in filtered_rows]

        try:
            embed, image_file = bear_data_embed(
                alliance_id=alliance_id, alliance_name=alliance_name,
                hunting_trap=hunting_trap, dates=dates,
                rallies_list=rallies_list, total_damages=total_damages,
                title_suffix=title_suffix,
                damage_range_days=damage_range_days,
            )
        except Exception as e:
            logger.error(f"Failed to generate submission embed: {e}")
            print(f"[ERROR] Failed to generate submission embed: {e}")
            saved_total = matched + unmatched
            msg = (f"{theme.deniedIcon} Data saved ({saved_total} player rows) but chart generation failed."
                   if saved_total else f"{theme.deniedIcon} Error generating graph.")
            await interaction.followup.send(msg, ephemeral=True)
            return True  # hunt persisted; resolved even if the chart failed

        if unmatched:
            embed.set_footer(
                text=f"{matched} matched · {unmatched} saved as unmatched. "
                     f"Resolve from Bear Damage Records when ready."
            )

        # Build the per-player breakdown alongside the chart so both ride in a
        # single message (two embeds + the chart attachment). Previously this
        # posted as a separate follow-up, which split the submission across two
        # messages and made the chart-vs-breakdown relationship harder to read.
        breakdown_embed = None
        if matched:
            try:
                players, prev_id = _compute_player_deltas(
                    self.bear_cursor, alliance_id=alliance_id, hunt_id=hunt_id,
                    hunting_trap=hunting_trap, date=date,
                )
                if players:
                    breakdown_embed = _build_player_breakdown_embed(
                        alliance_name=alliance_name, hunting_trap=hunting_trap,
                        players=players, has_baseline=prev_id is not None,
                    )
            except Exception as e:
                logger.error(f"Failed to build player breakdown: {e}")
                print(f"[ERROR] Failed to build player breakdown: {e}")
        embeds = [embed] + ([breakdown_embed] if breakdown_embed else [])

        try:
            await interaction.edit_original_response(
                embeds=embeds,
                attachments=[image_file] if image_file else [], view=None,
            )
        except discord.NotFound:
            # Original response unavailable (e.g. OCR flow used channel.send).
            try:
                if image_file:
                    await interaction.followup.send(embeds=embeds, file=image_file)
                else:
                    await interaction.followup.send(embeds=embeds)
            except Exception as e:
                logger.error(f"Failed to send submission result: {e}")
                print(f"[ERROR] Failed to send submission result: {e}")
        except Exception as e:
            logger.error(f"Failed to edit submission message: {e}")
            print(f"[ERROR] Failed to edit submission message: {e}")
        return True

    async def process_view(self, *, alliance_id: int, hunting_trap,
                           from_date: str | None = None, to_date: str | None = None,
                           alliance_name: str | None = None):
        """Generate a view embed and chart. `hunting_trap` is 1, 2, or 'both'."""
        if alliance_name is None:
            self.alliance_cursor.execute(
                "SELECT name FROM alliance_list WHERE alliance_id = ?",
                (alliance_id,)
            )
            row = self.alliance_cursor.fetchone()
            alliance_name = row[0] if row else f"Alliance ID: {alliance_id}"

        if hunting_trap == 'both':
            return await self._process_view_combined(
                alliance_id=alliance_id, alliance_name=alliance_name,
                from_date=from_date, to_date=to_date,
            )

        self.bear_cursor.execute(
            "SELECT date, rallies, total_damage FROM bear_hunts "
            "WHERE alliance_id = ? AND hunting_trap = ? ORDER BY date ASC",
            (alliance_id, hunting_trap)
        )
        rows = self.bear_cursor.fetchall()

        if not rows:
            return None, None

        if not from_date:
            from_date = rows[0][0]
        if not to_date:
            to_date = rows[-1][0]

        try:
            from_dt = datetime.strptime(from_date, "%Y-%m-%d").date()
            to_dt = datetime.strptime(to_date, "%Y-%m-%d").date()
        except ValueError:
            return None, None

        if from_dt > to_dt:
            return None, None

        filtered_rows = [
            r for r in rows
            if from_dt <= datetime.strptime(r[0], "%Y-%m-%d").date() <= to_dt
        ]
        if not filtered_rows:
            return None, None

        dates = [datetime.strptime(r[0], "%Y-%m-%d") for r in filtered_rows]
        rallies_list = [int(r[1]) if r[1] else 0 for r in filtered_rows]
        total_damages = [int(r[2]) if r[2] else 0 for r in filtered_rows]

        try:
            embed, file = await asyncio.to_thread(
                bear_data_embed,
                alliance_id=alliance_id,
                alliance_name=alliance_name,
                hunting_trap=hunting_trap,
                dates=dates,
                rallies_list=rallies_list,
                total_damages=total_damages,
                title_suffix="View Damage",
                damage_range_days=None
            )
        except Exception as e:
            logger.error(f"bear_data_embed failed: {e}")
            print(f"[ERROR] bear_data_embed failed: {e}")
            return None, None

        return embed, file

    async def _process_view_combined(self, *, alliance_id, alliance_name,
                                     from_date, to_date):
        """All-traps render: pull each trap's series, drop empty ones,
        defer to combined embed builder."""
        try:
            from_dt = datetime.strptime(from_date, "%Y-%m-%d").date() if from_date else None
            to_dt = datetime.strptime(to_date, "%Y-%m-%d").date() if to_date else None
        except ValueError:
            return None, None
        if from_dt and to_dt and from_dt > to_dt:
            return None, None

        trap_series = []
        for trap in alliance_trap_slots(alliance_id):
            self.bear_cursor.execute(
                "SELECT date, rallies, total_damage FROM bear_hunts "
                "WHERE alliance_id = ? AND hunting_trap = ? ORDER BY date ASC",
                (alliance_id, trap),
            )
            rows = self.bear_cursor.fetchall()
            if not rows:
                continue
            filtered = [
                r for r in rows
                if (not from_dt or datetime.strptime(r[0], "%Y-%m-%d").date() >= from_dt)
                and (not to_dt or datetime.strptime(r[0], "%Y-%m-%d").date() <= to_dt)
            ]
            if not filtered:
                continue
            trap_series.append((
                trap,
                [datetime.strptime(r[0], "%Y-%m-%d") for r in filtered],
                [int(r[1]) if r[1] else 0 for r in filtered],
                [int(r[2]) if r[2] else 0 for r in filtered],
            ))

        if not trap_series:
            return None, None

        try:
            embed, file = await asyncio.to_thread(
                bear_data_embed_combined,
                alliance_id=alliance_id,
                alliance_name=alliance_name,
                trap_series=trap_series,
                title_suffix="View Damage",
            )
        except Exception as e:
            logger.error(f"bear_data_embed_combined failed: {e}")
            print(f"[ERROR] bear_data_embed_combined failed: {e}")
            return None, None
        return embed, file


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

async def setup(bot):
    # Route recovery-button clicks after a restart (messages from a prior process).
    try:
        bot.add_dynamic_items(BearSessionButton)
    except Exception as e:
        logger.warning(f"Bear session: could not register dynamic buttons: {e}")
    await bot.add_cog(BearTrack(bot))
