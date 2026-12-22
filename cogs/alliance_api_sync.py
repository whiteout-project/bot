"""Player Sync: keeps member names, levels, kingdoms, power and pictures current from a player-data API."""
import asyncio
import json
import logging
import math
import re
import sqlite3
import threading
import time
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import aiohttp
import discord
from discord.ext import commands, tasks

from .alliance_member_edit import apply_member_edit, enqueue_catchups, new_member_name, parse_power
from .bot_level_mapping import format_furnace_level, parse_furnace_level, parse_state
from .gift_redemption import apply_removals, auto_remove_on, maybe_remove_transferred_member, rate_limit_delay
from . import gift_state_resolver, ui_v2
from .gift_state_resolver import _put_setting, _settings, left_alliance_state
from .permission_handler import PermissionManager
from .pimp_my_bot import count_text, plural, theme
from .process_queue import PLAYER_SYNC, PreemptedException

logger = logging.getLogger('alliance')


# --- Profile: which API to call and where each player field sits in its JSON ----------

TROOPS = ("infantry", "lancer", "marksman")
TROOP_COLUMNS = tuple(f"{troop}_tier" for troop in TROOPS)
FIELDS = {
    "name": "nickname",
    "level": "furnace_lv",
    "kingdom": "kid",
    "power": "power",
    "avatar": "avatar_url",
    **{column: column for column in TROOP_COLUMNS},
}
ROSTER_FIELDS = tuple(name for name in FIELDS if name not in TROOP_COLUMNS)
TROOP_NUMBER_MAX = 99
PER_MINUTE_MAX = 600
PER_DAY_MAX = 1_000_000
PLAYER_ID_PLACEHOLDERS = ("{id}", "{fid}")
LIMIT_LABELS = {"per_minute": "Requests per minute", "per_day": "Requests per day"}
NOT_A_PROFILE = "That doesn't look like a Player Sync setup file. Paste the whole file, from the first { to the last }."

DEFAULT_PROFILE = {
    "base_url": "",
    "player_path": "",
    "auth_header": "Authorization",
    "per_minute": 30,
    "per_day": 1000,
    "fields": {name: "" for name in FIELDS},
    "roster_path": "",
    "roster_list": "",
    "roster_id": "",
    "roster_fields": {name: "" for name in ROSTER_FIELDS},
}
PATH_GROUPS = {"fields": FIELDS, "roster_fields": ROSTER_FIELDS}


def _paths(raw, names) -> dict:
    raw = raw if isinstance(raw, dict) else {}
    return {name: raw.get(name) or "" for name in names}


def normalise(raw) -> dict:
    raw = raw if isinstance(raw, dict) else {}
    profile = {key: raw.get(key, default) for key, default in DEFAULT_PROFILE.items() if key not in PATH_GROUPS}
    for group, names in PATH_GROUPS.items():
        profile[group] = _paths(raw.get(group), names)
    return profile


def problems(profile: dict) -> list[str]:
    found = []
    base_url = profile.get("base_url")
    if not isinstance(base_url, str) or (base_url and not base_url.startswith(("http://", "https://"))):
        found.append("The base URL must start with http:// or https://.")
    player_path = profile.get("player_path")
    if not isinstance(player_path, str) or (player_path and not any(p in player_path for p in PLAYER_ID_PLACEHOLDERS)):
        found.append("Put {id} in the player path where the player ID goes.")
    for key, maximum in (("per_minute", PER_MINUTE_MAX), ("per_day", PER_DAY_MAX)):
        value = profile.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
            found.append(f"{LIMIT_LABELS[key]} must be a whole number from 1 to {maximum}.")
    header = profile.get("auth_header")
    if not isinstance(header, str) or not header.strip() or any(c in header for c in ": \t\r\n"):
        found.append("The header name needs to be a single word, without spaces or colons.")
    roster_path = profile.get("roster_path", "")
    if not isinstance(roster_path, str) or (roster_path and "{tag}" not in roster_path):
        found.append("Put {tag} in the roster path where the alliance tag goes.")
    for group, names in PATH_GROUPS.items():
        paths = profile.get(group)
        if not isinstance(paths, dict) or any(not isinstance(paths.get(name, ""), str) for name in names):
            found.append("Each field path must be text, like player.nick_name.")
    if any(not isinstance(profile.get(key, ""), str) for key in ("roster_list", "roster_id")):
        found.append("The member list and player ID paths must be text, like members.")
    return found


def roster_ready(profile: dict) -> bool:
    return not missing_for_roster(profile)


def missing_for_roster(profile: dict) -> list[str]:
    missing = [label for key, label in (("roster_path", "the roster path"), ("roster_list", "the member list path"),
                                        ("roster_id", "the player ID path")) if not profile[key]]
    if not any(profile["roster_fields"].values()):
        missing.append("at least one member field")
    return missing


def missing_for_sync(profile: dict) -> list[str]:
    missing = []
    if not profile["base_url"]:
        missing.append("the base URL")
    if not profile["player_path"]:
        missing.append("the player path")
    if not any(profile["fields"].values()):
        missing.append("at least one field")
    return missing


def and_list(items) -> str:
    return items[0] if len(items) == 1 else f"{', '.join(items[:-1])} and {items[-1]}"


def extract(payload, path: str):
    if not path:
        return None
    node = payload
    for part in path.split("."):
        if isinstance(node, dict):
            node = node.get(part)
        elif isinstance(node, list) and part.isdigit() and int(part) < len(node):
            node = node[int(part)]
        elif isinstance(node, list) and "=" in part:
            node = _matching(node, *part.split("=", 1))
        else:
            return None
        if node is None:
            return None
    return node


def _matching(items: list, key: str, value: str):
    return next((item for item in items if isinstance(item, dict) and _whole(item.get(key)) == value), None)


def _whole(value) -> str:
    return str(int(value)) if isinstance(value, float) and value.is_integer() else str(value)


def _troop_number(value):
    try:
        number = float(value)
    except ValueError:
        return None
    return int(number) if number.is_integer() and 0 <= number <= TROOP_NUMBER_MAX else None


def convert(field: str, value):
    if value is None or isinstance(value, (dict, list, bool)):
        return None
    if field in TROOP_COLUMNS:
        return _troop_number(value)
    if field == "name":
        return str(value).strip() or None
    if field == "level":
        return parse_furnace_level(_whole(value))
    if field == "kingdom":
        return parse_state(_whole(value))
    if field == "power":
        return parse_power(_whole(value))
    url = str(value).strip()
    return url if url.startswith(("http://", "https://")) else None


def read_values(payload, paths: dict) -> dict:
    values = {}
    for name, column in FIELDS.items():
        value = convert(name, extract(payload, paths.get(name, "")))
        if value is not None:
            values[column] = value
    return values


def read_player(payload, profile: dict) -> dict:
    return read_values(payload, profile["fields"])


def _player_id(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return int(value) if isinstance(value, str) and value.strip().isdigit() else None


def read_roster(payload, profile: dict) -> dict:
    """{player ID: values} for every member in a roster answer."""
    members = extract(payload, profile["roster_list"])
    found = {}
    for member in members if isinstance(members, list) else []:
        fid = _player_id(extract(member, profile["roster_id"]))
        if fid is not None:
            found[fid] = read_values(member, profile["roster_fields"])
    return found


def export_profile(profile: dict) -> str:
    return json.dumps(normalise(profile), indent=2)


def import_profile(text: str):
    try:
        raw = json.loads(text)
    except ValueError:
        return None, NOT_A_PROFILE
    if not isinstance(raw, dict):
        return None, NOT_A_PROFILE
    profile = normalise(raw)
    found = problems(profile)
    if found:
        return None, " ".join(found)
    return profile, None


# Some APIs hold a request up to 90 seconds while they refresh stale player data.
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=100)


@dataclass
class FetchResult:
    status: int
    payload: object = None
    retry_after: float | None = None


def _api_url(profile: dict, path: str) -> str:
    return f"{profile['base_url'].rstrip('/')}/{path.lstrip('/')}"


def player_url(profile: dict, fid) -> str:
    path = profile["player_path"]
    for placeholder in PLAYER_ID_PLACEHOLDERS:
        path = path.replace(placeholder, str(int(fid)))
    return _api_url(profile, path)


def roster_url(profile: dict, kid, tag: str) -> str:
    path = profile["roster_path"].replace("{kingdom}", str(int(kid))).replace("{tag}", quote(tag.strip(), safe=""))
    return _api_url(profile, path)


async def fetch_player(session: aiohttp.ClientSession, profile: dict, key: str, fid) -> FetchResult:
    return await fetch_json(session, profile, key, player_url(profile, fid))


async def fetch_roster(session: aiohttp.ClientSession, profile: dict, key: str, kid, tag) -> FetchResult:
    return await fetch_json(session, profile, key, roster_url(profile, kid, tag))


async def fetch_json(session: aiohttp.ClientSession, profile: dict, key: str, url: str) -> FetchResult:
    headers = {"Accept": "application/json"}
    if key:
        headers[profile["auth_header"]] = key
    try:
        async with session.get(url, headers=headers, timeout=REQUEST_TIMEOUT) as response:
            if response.status in (202, 429):
                return FetchResult(response.status, retry_after=rate_limit_delay(response))
            if response.status != 200:
                return FetchResult(response.status)
            try:
                return FetchResult(200, await response.json(content_type=None))
            except ValueError:
                return FetchResult(200)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return FetchResult(0)


# --- Storage: settings, the daily request count and when members last synced ----------

USERS_DB = 'db/users.sqlite'
SETTINGS_DB = 'db/settings.sqlite'
INTERVAL_DEFAULT_HOURS = 24
INTERVAL_MIN_HOURS = 1
INTERVAL_MAX_HOURS = 720
TROOP_INTERVAL_DEFAULT_HOURS = 168
KEEP_MINUTES_DEFAULT = 5
KEEP_MINUTES_MIN = 1
KEEP_MINUTES_MAX = 1440


def _json_dict(value) -> dict:
    try:
        value = json.loads(value or "")
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def _json_list(value) -> list:
    try:
        value = json.loads(value or "")
    except ValueError:
        return []
    return [str(item) for item in value] if isinstance(value, list) else []


def _float_or_none(value):
    try:
        return float(value) if value else None
    except ValueError:
        return None


def _datetime(value):
    try:
        return datetime.fromisoformat(value) if value else None
    except ValueError:
        return None


def _int_or(default):
    def parse(value) -> int:
        try:
            return int(value or default)
        except ValueError:
            return default
    return parse


def _int_within(low, high, unit):
    def check(value: int) -> int:
        if not low <= value <= high:
            raise ValueError(f"must be {low}-{high} {unit}")
        return value
    return check


def _flag(on: bool) -> str:
    return '1' if on else '0'


KEEP_ALL, KEEP_CHANGES, KEEP_NONE = "all", "changes", "none"
# '0' and '1' keep their Auto-Delete Off/On meaning
KEEP_STORED = {KEEP_ALL: '0', KEEP_CHANGES: '1', KEEP_NONE: '2'}


def _keep_mode(value) -> str:
    return next((mode for mode, text in KEEP_STORED.items() if text == value), KEEP_CHANGES)


# name: (settings key, read the stored text, value to store)
SETTINGS = {
    "profile": ('api_sync_profile', lambda value: normalise(_json_dict(value)),
                lambda profile: json.dumps(normalise(profile))),
    "key": ('api_sync_key', lambda value: value or "", str.strip),
    "enabled": ('api_sync_enabled', lambda value: value == '1', _flag),
    "interval": ('api_sync_interval_hours', _int_or(INTERVAL_DEFAULT_HOURS),
                 _int_within(INTERVAL_MIN_HOURS, INTERVAL_MAX_HOURS, "hours")),
    "last_run": ('api_sync_last_run', _json_dict, json.dumps),
    "last_queued": ('api_sync_last_queued', _datetime, datetime.isoformat),
    "budget": ('api_sync_budget', _json_dict, json.dumps),
    "keep": ('api_sync_autodelete', _keep_mode, KEEP_STORED.__getitem__),
    "keep_minutes": ('api_sync_keep_minutes', _int_or(KEEP_MINUTES_DEFAULT),
                     _int_within(KEEP_MINUTES_MIN, KEEP_MINUTES_MAX, "minutes")),
    "tags": ('api_sync_tags', _json_dict, json.dumps),
    "troop_interval": ('api_sync_troop_interval_hours', _int_or(TROOP_INTERVAL_DEFAULT_HOURS),
                       _int_within(0, INTERVAL_MAX_HOURS, "hours")),
    "troop_alliances": ('api_sync_troop_alliances', _json_list, json.dumps),
    "troop_queued": ('api_sync_troop_queued', _datetime, datetime.isoformat),
    "troop_last": ('api_sync_troop_last', _json_dict, json.dumps),
    "troops_checked": ('api_sync_full_pass', _datetime, datetime.isoformat),
    "pace": ('api_sync_pace', _float_or_none, str),
}


def load_settings(*names) -> dict:
    stored = _settings(*(SETTINGS[name][0] for name in names))
    return {name: SETTINGS[name][1](stored.get(SETTINGS[name][0])) for name in names}


def load_setting(name):
    return load_settings(name)[name]


def save_setting(name, value) -> None:
    key, _, to_text = SETTINGS[name]
    _put_setting(key, to_text(value))


def load_connection():
    settings = load_settings("profile", "key")
    return settings["profile"], settings["key"]


def mask_key(key: str) -> str:
    if not key:
        return "not set"
    return f"••••{key[-4:]}" if len(key) > 8 else "set"


def syncs_names() -> bool:
    """True when Auto Sync is on and keeps names up to date."""
    settings = load_settings("enabled", "profile")
    profile = settings["profile"]
    return settings["enabled"] and not missing_for_sync(profile) and bool(profile["fields"]["name"])


def used_today(budget: dict, today: str) -> int:
    return int(budget.get('used', 0)) if budget.get('date') == today else 0


_BUDGET_LOCK = threading.Lock()


def take_request(today: str, per_day=None) -> bool:
    """Counts one request on one settings connection; False, uncounted, once `per_day` are used today."""
    key = SETTINGS["budget"][0]
    with _BUDGET_LOCK, closing(sqlite3.connect(SETTINGS_DB, timeout=30.0)) as conn:
        row = conn.execute("SELECT setting_value FROM bot_global_settings WHERE setting_key = ?", (key,)).fetchone()
        used = used_today(_json_dict(row[0] if row else None), today)
        if per_day is not None and used >= per_day:
            return False
        conn.execute("INSERT OR REPLACE INTO bot_global_settings (setting_key, setting_value) VALUES (?, ?)",
                     (key, json.dumps({'date': today, 'used': used + 1})))
        conn.commit()
        return True


def budget_spent() -> bool:
    """True when the API is set up and today's request limit is used up; a failed read counts as not."""
    try:
        settings = load_settings("profile", "budget")
        profile = settings["profile"]
        return api_available(profile) and used_today(settings["budget"], utc_today()) >= profile["per_day"]
    except Exception as e:
        logger.warning(f"Player Sync: could not read the API request count: {e}")
        return False


def members_to_sync(alliance_ids=None, before=None) -> list:
    where, params = "alliance IS NOT NULL AND alliance != ''", ()
    if alliance_ids is not None:
        if not alliance_ids:
            return []
        where, params = f"alliance IN ({', '.join('?' * len(alliance_ids))})", tuple(map(str, alliance_ids))
    if before is not None:
        where, params = f"{where} AND (api_synced_at IS NULL OR api_synced_at < ?)", params + (before,)
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as conn:
        return conn.execute(
            f"SELECT fid, alliance FROM users WHERE {where} "
            f"ORDER BY api_synced_at IS NOT NULL, api_synced_at, fid", params).fetchall()


@contextmanager
def _users(conn=None):
    """`conn`, or a users.sqlite connection of its own that commits and closes."""
    if conn is not None:
        yield conn
        return
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as own:
        yield own
        own.commit()


def mark_synced(fid, when: str, conn=None) -> None:
    with _users(conn) as users:
        users.execute("UPDATE users SET api_synced_at = ? WHERE fid = ?", (when, fid))


_SNAPSHOT = ("nickname", "furnace_lv", "kid", "power", "avatar_url", *TROOP_COLUMNS)


def member_snapshot(fid, conn=None):
    with _users(conn) as users:
        row = users.execute(f"SELECT {', '.join(_SNAPSHOT)} FROM users WHERE fid = ?", (fid,)).fetchone()
    return dict(zip(_SNAPSHOT, row)) if row else None


def save_avatar(fid, url: str, conn=None) -> None:
    with _users(conn) as users:
        users.execute("UPDATE users SET avatar_url = ? WHERE fid = ?", (url, fid))


def save_troops(fid, values: dict, conn=None) -> None:
    troops = {column: values[column] for column in TROOP_COLUMNS if column in values}
    if not troops:
        return
    assignments = ", ".join(f"{column} = ?" for column in troops)
    with _users(conn) as users:
        users.execute(f"UPDATE users SET {assignments} WHERE fid = ?", (*troops.values(), fid))


ALLIANCE_DB = 'db/alliance.sqlite'


def sync_channels() -> dict:
    with closing(sqlite3.connect(ALLIANCE_DB, timeout=30.0)) as conn:
        rows = conn.execute("SELECT alliance_id, channel_id FROM alliancesettings "
                            "WHERE channel_id IS NOT NULL AND channel_id != 0").fetchall()
    return {str(alliance_id): int(channel_id) for alliance_id, channel_id in rows}


def set_sync_channel(alliance_id, channel_id: int) -> None:
    with closing(sqlite3.connect(ALLIANCE_DB, timeout=30.0)) as conn:
        conn.execute("INSERT INTO alliancesettings (alliance_id, channel_id) VALUES (?, ?) "
                     "ON CONFLICT(alliance_id) DO UPDATE SET channel_id = excluded.channel_id",
                     (int(alliance_id), int(channel_id)))
        conn.commit()


def alliance_kingdoms() -> dict:
    with closing(sqlite3.connect(ALLIANCE_DB, timeout=30.0)) as conn:
        return {str(alliance_id): kid for alliance_id, kid in conn.execute("SELECT alliance_id, kid FROM alliance_list")}


def roster_targets() -> dict:
    """{alliance: (kingdom, tag)} for alliances with both set."""
    kingdoms = alliance_kingdoms()
    return {alliance: (kingdoms[alliance], tag) for alliance, tag in load_setting("tags").items()
            if tag and kingdoms.get(alliance) is not None}


def save_tag(alliance_id, tag: str) -> None:
    tags = load_setting("tags")
    tags[str(alliance_id)] = tag.strip()
    save_setting("tags", {alliance: value for alliance, value in tags.items() if value})


def tracks_troops(profile: dict) -> bool:
    return any(profile["fields"][column] for column in TROOP_COLUMNS)


def troop_checks_needed(profile: dict) -> bool:
    """Rosters carry no troop tiers, so alliances read by roster need their own one-by-one checks."""
    return roster_ready(profile) and tracks_troops(profile)


def _chosen_targets(rosters, chosen) -> list:
    return [alliance for alliance in rosters if not chosen or alliance in chosen]


def troop_targets() -> list:
    """Alliances a troop check looks up: the chosen ones read by roster; none chosen means all."""
    return _chosen_targets(roster_targets(), set(load_setting("troop_alliances")))


def troop_last_queued(state: dict):
    return state["troop_queued"] or state["troops_checked"]


def troop_due(state: dict, now) -> bool:
    return (troop_checks_needed(state["profile"]) and state["troop_interval"] > 0
            and is_due(now, troop_last_queued(state), state["troop_interval"]))


def member_counts() -> dict:
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as conn:
        rows = conn.execute("SELECT alliance, COUNT(*) FROM users "
                            "WHERE alliance IS NOT NULL AND alliance != '' GROUP BY alliance").fetchall()
    return {str(alliance): count for alliance, count in rows}


# --- Schedules: typed intervals and what they cost --------------------------------------

_DURATION_PART = re.compile(r"(\d+)([wdh])")
_UNIT_HOURS = {"w": 168, "d": 24, "h": 1}


def parse_hours(text):
    """Hours in `24`, `12h`, `3d`, `1w` or `2d5h`; None when the text is none of those."""
    text = (text or "").lower().replace(" ", "")
    if text.isdigit():
        return int(text)
    parts = _DURATION_PART.findall(text)
    if not parts or "".join(number + unit for number, unit in parts) != text:
        return None
    return sum(int(number) * _UNIT_HOURS[unit] for number, unit in parts)


def short_hours(hours: int) -> str:
    days, rest = divmod(hours, 24)
    return "".join(f"{number}{unit}" for number, unit in ((days, "d"), (rest, "h")) if number) or "0h"


def hours_text(hours: int) -> str:
    days, rest = divmod(hours, 24)
    return " and ".join(count_text(number, unit) for number, unit in ((days, "day"), (rest, "hour")) if number)


def every_text(hours: int) -> str:
    return {1: "every hour", 24: "every day", 168: "every week"}.get(hours) or f"every {hours_text(hours)}"


def duration_text(seconds: float) -> str:
    minutes = math.ceil(seconds / 60)
    if minutes <= 1:
        return "a minute"
    return f"{minutes} minutes" if minutes < 120 else f"{round(minutes / 60)} hours"


SYNC, TROOP_CHECK = "sync", "troops"
_OTHER_RUNS = {SYNC: "troop checks", TROOP_CHECK: "Auto Sync"}
PACE_SAMPLE_MIN = 10


@dataclass
class Usage:
    """Requests each scheduled run makes and how often it runs; hours 0 means it doesn't run."""
    sync_requests: int
    sync_hours: int
    troop_requests: int
    troop_hours: int
    per_day: int
    seconds_per_request: float

    def cost(self, kind) -> tuple:
        return (self.sync_requests, self.sync_hours) if kind == SYNC else (self.troop_requests, self.troop_hours)

    def daily(self, kind) -> int:
        requests, hours = self.cost(kind)
        return math.ceil(requests * 24 / hours) if hours else 0

    def seconds(self, kind) -> float:
        return self.cost(kind)[0] * self.seconds_per_request

    def with_hours(self, kind, hours) -> "Usage":
        return replace(self, **{"sync_hours" if kind == SYNC else "troop_hours": hours})

    def warnings(self, kind) -> list:
        requests, hours = self.cost(kind)
        if not hours or not requests:
            return []
        daily, other = self.daily(kind), self.daily(TROOP_CHECK if kind == SYNC else SYNC)
        together = f"Together with {_OTHER_RUNS[kind]}, that's" if other else "That's"
        found = []
        if daily + other > self.per_day:
            found.append(f"{together} {daily + other:,} requests a day, more than your daily limit of "
                         f"{self.per_day:,}. Once the limit is reached, the rest waits for the next day.")
        elif daily > self.per_day / 2:
            found.append(f"That's {round(daily * 100 / self.per_day)}% of your daily limit, which leaves "
                         f"{self.per_day - daily - other:,} requests for everything else, like new members.")
        if self.seconds(kind) > hours * 3600 / 2:
            found.append(f"Each run takes about {duration_text(self.seconds(kind))}, "
                         f"more than half the time between runs.")
        return found


def load_usage() -> Usage:
    state = load_settings("profile", "enabled", "interval", "troop_interval", "troop_alliances", "pace")
    profile = state["profile"]
    counts = member_counts()
    rosters = roster_targets() if roster_ready(profile) else {}
    troops = troop_checks_needed(profile)
    return Usage(
        sync_requests=sum(1 if alliance in rosters else count for alliance, count in counts.items()),
        sync_hours=state["interval"] if state["enabled"] else 0,
        troop_requests=sum(counts.get(alliance, 0)
                           for alliance in _chosen_targets(rosters, set(state["troop_alliances"]))) if troops else 0,
        troop_hours=state["troop_interval"] if troops else 0,
        per_day=profile["per_day"],
        seconds_per_request=state["pace"] or 60 / profile["per_minute"])


def clear_sync_channel(alliance_id) -> None:
    with closing(sqlite3.connect(ALLIANCE_DB, timeout=30.0)) as conn:
        conn.execute("UPDATE alliancesettings SET channel_id = NULL WHERE alliance_id = ?", (int(alliance_id),))
        conn.commit()


# --- One run: fetch each member, write what changed, collect change lines -------------

STOPPED = "Stopped by an admin."
SERVER_ATTEMPTS = 3
RATE_LIMIT_RETRIES = 5
RATE_LIMIT_MAX_WAIT = 300.0
PENDING_MAX_WAIT = 60.0
KEY_REJECTED = "The API didn't accept your key. Check it under API Key."
KEY_ERRORS = {
    401: KEY_REJECTED,
    403: KEY_REJECTED,
    402: "Your API plan doesn't cover this request. Check your account with the provider.",
}
NOT_JSON = "The API answered, but not with player data. Check the base URL and player path."
BUDGET_USED = "Today's request limit was reached. The next sync picks up where this one left off."
RATE_LIMITED = "The API asked the bot to wait too long. The next sync picks up where this one left off."
NAME_LENGTH = 40
_CHANGE_COLUMNS = {"name": "nickname", "level": "furnace_lv", "state": "kid", "power": "power"}


@dataclass
class Transfer:
    alliance: str
    fid: int
    name: str
    kid: int
    removed: bool = False
    pending: bool = False   # new state not written yet: Auto-remove decides first
    old_kid: int | None = None


@dataclass
class Change:
    label: str
    fid: int
    name: str
    old: object
    new: object


@dataclass
class RunResult:
    checked: int = 0
    requests: int = 0
    changes: dict = field(default_factory=dict)
    kingdom_changed: list = field(default_factory=list)
    transfers: list = field(default_factory=list)
    no_data: dict = field(default_factory=dict)
    pending: list = field(default_factory=list)
    pending_wait: float = 0.0
    roster_missed: list = field(default_factory=list)
    error: str | None = None
    stopped: str | None = None
    preempted: bool = False


def utc_today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class _LookupGate:
    """Spaces API requests by the profile's per-minute limit, across syncs and every lookup."""
    def __init__(self, sleep=asyncio.sleep, clock=time.monotonic):
        self.sleep, self.clock = sleep, clock
        self.last = None
        self._lock, self._loop = None, None

    async def wait(self, per_minute):
        loop = asyncio.get_running_loop()
        if self._loop is not loop:
            self._lock, self._loop = asyncio.Lock(), loop
        async with self._lock:
            if self.last is not None:
                wait = 60.0 / per_minute - (self.clock() - self.last)
                if wait > 0:
                    await self.sleep(wait)
            self.last = self.clock()


_LOOKUP_GATE = _LookupGate()


async def _take_slot(profile, today=utc_today) -> bool:
    """Counts one request and waits its turn; False when today's limit is used up."""
    if not await asyncio.to_thread(take_request, today(), profile["per_day"]):
        return False
    await _LOOKUP_GATE.wait(profile["per_minute"])
    return True


def _should_stop(queue, result) -> bool:
    if queue and queue.stop_requested():
        result.stopped = STOPPED
    elif queue and queue.should_preempt():
        result.preempted = True
    return bool(result.stopped or result.preempted)


async def _fetch(request, take_slot, sleep, result, queue):
    """The answer after retries, or None when the run has to end."""
    server_failures = rate_limited = 0
    while True:
        if not await take_slot():
            result.stopped = BUDGET_USED
            return None
        result.requests += 1
        answer = await request()
        if answer.status == 429 and rate_limited < RATE_LIMIT_RETRIES:
            rate_limited += 1
            wait = 60.0 if answer.retry_after is None else answer.retry_after
            if wait > RATE_LIMIT_MAX_WAIT:
                logger.warning(f"Player Sync: API asked for a {wait:.0f}s wait, run stopped")
                result.stopped = RATE_LIMITED
                return None
            if _should_stop(queue, result):
                return None
            logger.warning(f"Player Sync: rate limited by the API, waiting {wait:.0f}s")
            await sleep(wait)
            continue
        if (answer.status == 0 or answer.status >= 500) and server_failures < SERVER_ATTEMPTS - 1:
            server_failures += 1
            await sleep(2.0 ** server_failures)
            continue
        if answer.status in KEY_ERRORS:
            result.error = KEY_ERRORS[answer.status]
            logger.error(f"Player Sync: API answered HTTP {answer.status}, run stopped")
            return None
        return answer


def _show(column, value):
    if value is None:
        return "-"
    if column == "furnace_lv":
        return format_furnace_level(value)
    if column == "power":
        return f"{value:,}"
    return str(value)[:NAME_LENGTH]


def _transfer_to(alliance, before, values):
    kid = values.get("kid")
    if kid is None or kid == before["kid"] or not left_alliance_state(alliance, kid):
        return None
    return kid


def _write_member(conn, fid, alliance, before, values, result):
    avatar = values.pop("avatar_url", None)
    if avatar and avatar != before["avatar_url"]:
        save_avatar(fid, avatar, conn)
    save_troops(fid, values, conn)
    transfer_kid = _transfer_to(alliance, before, values)
    pending = transfer_kid is not None and auto_remove_on(alliance)
    changed = apply_member_edit(fid, nickname=values.get("nickname"), furnace_lv=values.get("furnace_lv"),
                                kid=None if pending else values.get("kid"), power=values.get("power"), conn=conn)
    name = str(before["nickname"] or fid)[:NAME_LENGTH]
    _note_troop_changes(fid, name, alliance, before, values, result)
    if transfer_kid is not None:
        result.transfers.append(Transfer(str(alliance), fid, name, transfer_kid, pending=pending,
                                         old_kid=before["kid"]))
    if "state" in changed:
        result.kingdom_changed.append(fid)
        if transfer_kid is not None:
            changed.remove("state")
    for label in changed:
        column = _CHANGE_COLUMNS[label]
        result.changes.setdefault(alliance, []).append(Change(label, fid, name, before[column], values[column]))


def _note_troop_changes(fid, name, alliance, before, values, result):
    """Tier changes go to the Sync Log; a first tier isn't a change, so a first check stays quiet."""
    for column in TROOP_COLUMNS:
        old, new = before[column], values.get(column)
        if old is not None and new is not None and new != old:
            result.changes.setdefault(alliance, []).append(Change(column, fid, name, old, new))


def _no_data(fid, alliance, result):
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as conn:
        before = member_snapshot(fid, conn)
        mark_synced(fid, utc_now(), conn)
        conn.commit()
    name = str((before and before["nickname"]) or fid)[:NAME_LENGTH]
    result.no_data.setdefault(alliance, []).append((fid, name))


def _apply_all(found: dict, alliance, result):
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as conn:
        for fid, values in found.items():
            before = member_snapshot(fid, conn)
            if before is not None:
                _write_member(conn, fid, alliance, before, values, result)
            mark_synced(fid, utc_now(), conn)
        conn.commit()


def _apply(fid, alliance, values, result):
    _apply_all({fid: values}, alliance, result)


async def _sync_member(fetch, profile, fid, alliance, take_slot, sleep, result, queue) -> bool:
    """False when the run has to end."""
    answer = await _fetch(lambda: fetch(fid), take_slot, sleep, result, queue)
    if answer is None:
        return False
    if answer.status == 200 and answer.payload is None:
        result.error = NOT_JSON
        logger.error("Player Sync: API answered without JSON, run stopped")
        return False
    if answer.status == 0 or answer.status >= 429:
        logger.warning(f"Player Sync: no usable answer for {fid} (HTTP {answer.status}), skipped")
        return True
    if answer.status == 202:
        logger.info(f"Player Sync: API is still looking up {fid}, asking again later")
        result.pending.append((fid, alliance))
        result.pending_wait = max(result.pending_wait, answer.retry_after or 0.0)
        return True
    if answer.status == 200:
        await asyncio.to_thread(_apply, fid, alliance, read_player(answer.payload, profile), result)
    else:
        logger.info(f"Player Sync: API has no data for {fid} (HTTP {answer.status})")
        await asyncio.to_thread(_no_data, fid, alliance, result)
    result.checked += 1
    return True


def _ended(result) -> bool:
    return bool(result.error or result.stopped or result.preempted)


async def run_sync(fetch, profile, *, alliance_ids=None, queue=None, started_at=None, reporter=None,
                   sleep=asyncio.sleep, today=utc_today, fetch_roster=None) -> RunResult:
    result = RunResult()
    missing = missing_for_sync(profile)
    if missing:
        result.error = f"Player Sync still needs {and_list(missing)} before it can run."
        return result
    members = await asyncio.to_thread(members_to_sync, alliance_ids, started_at)
    if reporter:
        await reporter.start(Counter(str(alliance) for _, alliance in members))
    take_slot = lambda: _take_slot(profile, today)

    async def sync_roster(alliance, kid, tag, fids) -> set:
        """Writes every member the alliance's roster lists; returns their IDs."""
        answer = await _fetch(lambda: fetch_roster(kid, tag), take_slot, sleep, result, queue)
        if answer is None:
            return set()
        found = read_roster(answer.payload, profile) if answer.status == 200 else {}
        covered = {fid: found[fid] for fid in fids if fid in found}
        if not covered:
            logger.warning(f"Player Sync: roster for {tag} in kingdom {kid} listed none of the members "
                           f"(HTTP {answer.status}), checking them one by one")
            result.roster_missed.append(alliance)
            return set()
        await asyncio.to_thread(_apply_all, covered, alliance, result)
        result.checked += len(covered)
        if reporter:
            for _ in covered:
                await reporter.advance(alliance)
        logger.info(f"Player Sync: roster for {tag} covered {len(covered)} of {len(fids)} members")
        return set(covered)

    async def sync_rosters() -> list:
        """Reads each alliance's roster in one request; returns the members still to look up one by one."""
        by_alliance = {}
        for fid, alliance in members:
            by_alliance.setdefault(str(alliance), []).append(fid)
        covered = set()
        for alliance, (kid, tag) in (await asyncio.to_thread(roster_targets)).items():
            if alliance not in by_alliance:
                continue
            if _should_stop(queue, result):
                break
            try:
                covered |= await sync_roster(alliance, kid, tag, by_alliance[alliance])
            except Exception as e:
                logger.warning(f"Player Sync: roster for {tag} failed, checking its members one by one: {e}")
            if _ended(result):
                break
        return [(fid, alliance) for fid, alliance in members if fid not in covered]

    async def sync_members(batch, progress=True):
        for fid, alliance in batch:
            if _should_stop(queue, result):
                return
            checked_before = result.checked
            try:
                if not await _sync_member(fetch, profile, fid, alliance, take_slot, sleep, result, queue):
                    return
            except Exception as e:
                logger.warning(f"Player Sync: {fid} failed, skipped: {e}")
            if reporter and progress:
                await reporter.advance(str(alliance), checked=result.checked > checked_before)

    if fetch_roster is not None:
        members = await sync_rosters()
    if not _ended(result):
        await sync_members(members)
    if result.pending and not _ended(result):
        pending, result.pending = result.pending, []
        await sleep(min(result.pending_wait, PENDING_MAX_WAIT))
        await sync_members(pending, progress=False)
    return result


def _write_state(fid, kid) -> bool:
    return "state" in apply_member_edit(fid, kid=kid)


async def remove_transfers(cog, result: RunResult) -> set:
    """Hands transfers to gift redemption's Auto-remove Transfers path; returns the IDs removed.
    A held-back removal keeps the old state, flagged; a pending transfer that isn't a candidate
    after all gets its new state now."""
    candidates = []
    for transfer in result.transfers:
        if not await maybe_remove_transferred_member(cog, transfer.fid, candidates) and transfer.pending:
            if await asyncio.to_thread(_write_state, transfer.fid, transfer.kid):
                result.kingdom_changed.append(transfer.fid)
    if not candidates:
        return set()
    removed = {fid for _, fid, _ in await apply_removals(cog, candidates, api_confirmed=True)}
    for transfer in result.transfers:
        transfer.removed = transfer.fid in removed
    return removed


# --- One-off lookups for other cogs: one player, counted against the daily budget -----

def api_available(profile=None) -> bool:
    return not missing_for_sync(profile if profile is not None else load_setting("profile"))


async def api_available_async() -> bool:
    """Whether the API is set up; a failed check counts as not."""
    try:
        return await asyncio.to_thread(api_available)
    except Exception as e:
        logger.warning(f"Player Sync: could not check whether the API is set up: {e}")
        return False


NOT_SET_UP = "not_set_up"
BUDGET_SPENT = "budget_spent"
PENDING = "pending"
FAILED = "failed"


@dataclass(frozen=True)
class Lookup:
    """`values` when the API knew the player, else `reason`: None for unknown (404), PENDING while the API
    is still looking them up, or why it wasn't asked or failed."""
    values: dict | None = None
    reason: str | None = None

    @property
    def failed(self) -> bool:
        return self.reason == FAILED

    @property
    def kid(self):
        return (self.values or {}).get("kid")


async def lookup_player(session, fid) -> Lookup:
    try:
        profile, key = await asyncio.to_thread(load_connection)
        if not api_available(profile):
            return Lookup(reason=NOT_SET_UP)
        if not await _take_slot(profile):
            return Lookup(reason=BUDGET_SPENT)
        answer = await fetch_player(session, profile, key, fid)
        if answer.status == 200 and answer.payload is not None:
            return Lookup(read_player(answer.payload, profile))
        if answer.status == 404:
            return Lookup()
        if answer.status == 202:
            return Lookup(reason=PENDING)
        logger.warning(f"Player Sync: lookup of {fid} gave no usable answer (HTTP {answer.status})")
    except Exception as e:
        logger.warning(f"Player Sync: lookup of {fid} failed: {e}")
    return Lookup(reason=FAILED)


async def lookup_via_bot(bot, fid) -> Lookup:
    """One player's lookup, NOT_SET_UP when Player Sync isn't loaded. Never raises."""
    cog = bot.get_cog("AllianceApiSync")
    return await cog.lookup(fid) if cog is not None else Lookup(reason=NOT_SET_UP)


class LookupBatch:
    """Lookups for a batch of adds: after the first failure the rest skip the API and `note` is logged."""
    def __init__(self, note):
        self.note, self.failed = note, False

    def record(self, lookup: Lookup):
        if lookup.failed and not self.failed:
            self.failed = True
            logger.warning(self.note)


@dataclass
class NewMember:
    nickname: str
    furnace_lv: int
    kid: int | None
    power: int | None = None
    avatar_url: str | None = None
    from_api: bool = False
    verified: bool = False
    troops: dict = field(default_factory=dict)


async def probe_state(bot, fid, alliance_id):
    """(kid, verified) from one probe in the alliance's state; (None, False) without Gift Codes."""
    gift_cog = bot.get_cog("GiftOperations")
    if gift_cog is None:
        return None, False
    return await gift_state_resolver.verify_add_state(gift_cog, fid, alliance_id)


async def look_up_new_member(bot, fid, alliance_id, name=None, level=None, *, probe=True, batch=None) -> NewMember:
    """A new member's name, level and state from the API, else the typed values (a typed name wins);
    without an API state, `probe` asks the game once whether they're in the alliance's state."""
    skip_api = batch is not None and batch.failed
    lookup = Lookup(reason=FAILED) if skip_api else await lookup_via_bot(bot, fid)
    if batch is not None:
        batch.record(lookup)
    api = lookup.values or {}
    member = NewMember(new_member_name((name or "").strip() or api.get("nickname"), fid),
                       api.get("furnace_lv") or level or 0, api.get("kid"),
                       api.get("power"), api.get("avatar_url"), lookup.values is not None,
                       troops={column: api[column] for column in TROOP_COLUMNS if column in api})
    if member.kid is None and probe:
        member.kid, member.verified = await probe_state(bot, fid, alliance_id)
    return member


def _store_api_values(member: NewMember, fid):
    with closing(sqlite3.connect(USERS_DB, timeout=30.0)) as conn:
        if member.avatar_url:
            save_avatar(fid, member.avatar_url, conn)
        save_troops(fid, member.troops, conn)
        apply_member_edit(fid, power=member.power, conn=conn)
        mark_synced(fid, utc_now(), conn)
        conn.commit()


async def store_new_member(member: NewMember, fid) -> None:
    """Writes the API's power and picture for a member just inserted, and marks them synced."""
    if not member.from_api:
        return
    try:
        await asyncio.to_thread(_store_api_values, member, fid)
    except Exception as e:
        logger.warning(f"Player Sync: could not store the API values for new member {fid}: {e}")


def summary(result: RunResult, scope: str) -> dict:
    return {"finished_at": utc_now(), "scope": scope, "checked": result.checked,
            "changes": sum(len(lines) for lines in result.changes.values()) + len(result.transfers),
            "requests": result.requests, "error": result.error, "stopped": result.stopped}


# --- Sync Log: one message per alliance, progress while the run goes, then the results --

PAGE_LENGTH = 3700  # leaves room for the title and the removal note
PROGRESS_EDIT_SECONDS = 15.0
NO_CHANGES = "Everyone checked is already up to date."
REMOVED_NOTE = ", removed from the alliance"
HISTORY_SECTIONS = (("level", "Furnace", "stoveIcon"), ("name", "Names", "editListIcon"),
                    ("state", "State", "stateIcon"))


def sync_log_post(name, *parts, color=None) -> ui_v2.MenuLayout:
    return ui_v2.post(f"{theme.retryIcon} Player Sync: {name}", *parts, color=color)


def progress_post(name, done, total) -> ui_v2.MenuLayout:
    return sync_log_post(name, f"{_out_of(done, total)} checked so far.")


def _out_of(done, total) -> str:
    return f"`{done}/{total}` {plural(total, 'member')}"


def _isolated(text) -> str:
    """Keeps a right-to-left name from flipping the rest of the line."""
    return f"\u2068{text}\u2069"


def _member(fid, name, detail="", joiner=" · ") -> str:
    head = joiner.join(part for part in (f"**{_isolated(name)}**", detail) if part)
    return f"\u200e{head} · `{fid}`"


def change_entry(change: Change) -> str:
    if change.label in TROOP_COLUMNS:
        troop = change.label.removesuffix("_tier").title()
        return _member(change.fid, change.name, f"{troop} T{change.old} {theme.forwardIcon} T{change.new}")
    column = _CHANGE_COLUMNS[change.label]
    new = _show(column, change.new)
    if change.old is None:
        return _member(change.fid, change.name, f"set to {new}")
    if column == "nickname":
        return _member(change.fid, _show(column, change.old), f"renamed to **{_isolated(new)}**", " ")
    return _member(change.fid, change.name, f"{_show(column, change.old)} {theme.forwardIcon} {new}")


def transfer_entry(transfer: Transfer) -> str:
    if transfer.old_kid is None:
        return _member(transfer.fid, transfer.name, f"moved to State {transfer.kid}")
    return _member(transfer.fid, transfer.name, f"State {transfer.old_kid} {theme.forwardIcon} {transfer.kid}")


def _section(icon, title, entries, note="") -> list:
    return [f"{icon} **{title} ({len(entries)})**{note}"] + entries


def history_sections(result: RunResult, alliance) -> list:
    """The changes kept in the Sync Log, one section per kind; power is only counted."""
    sections = []
    transfers = [t for t in result.transfers if t.alliance == alliance]
    if transfers:
        note = REMOVED_NOTE if all(t.removed for t in transfers) else ""
        sections.append(_section(theme.transferIcon, "Transfers", [transfer_entry(t) for t in transfers], note))
    changes = result.changes.get(alliance, [])
    for label, title, icon in HISTORY_SECTIONS:
        entries = [change_entry(c) for c in changes if c.label == label]
        if entries:
            sections.append(_section(getattr(theme, icon), title, entries))
    troops = [change_entry(c) for c in changes if c.label in TROOP_COLUMNS]
    if troops:
        sections.append(_section(theme.trainingIcon, "Troops", troops))
    return sections


def no_data_sections(result: RunResult, alliance) -> list:
    missing = result.no_data.get(alliance, [])
    return [_section(theme.warnIcon, "No Data from the API", [_member(fid, name) for fid, name in missing])] \
        if missing else []


def power_line(result: RunResult, alliance) -> str | None:
    count = sum(1 for c in result.changes.get(alliance, []) if c.label == "power")
    return f"{theme.upIcon} Power updated for {count_text(count, 'member')}." if count else None


def _body(sections, power) -> list:
    lines = []
    for section in sections:
        lines += [""] + section
    if power:
        lines += ["", power]
    return lines


def pages(lines, limit=PAGE_LENGTH) -> list:
    """Splits the lines into message-sized pages, never mid-line."""
    split, current = [], ""
    for line in lines:
        if current and len(current) + len(line) + 1 > limit:
            split.append(current)
            current = line
        else:
            current = f"{current}\n{line}" if current else line
    return split + [current]


def paused_lines(done, total, sections, power) -> list:
    return [f"Paused after {_out_of(done, total)} so the bot can finish other work first. "
            f"The sync continues on its own and posts a new message."] + _body(sections, power)


def not_checked_text(count) -> str:
    return (f"{count_text(count, 'member')} couldn't be checked, usually because the API didn't answer. "
            f"Nothing changed for them, and the next sync tries again.")


ROSTER_MISSED = ("The alliance roster didn't list any of these members, so they were checked one by one. "
                 "Check the alliance's tag under Player Sync, then API Setup and Roster.")


def results_lines(done, total, sections, power, result: RunResult, skipped=0, roster_missed=False) -> list:
    lines = [f"Checked {_out_of(done, total)}."] + _body(sections, power)
    if roster_missed:
        lines += ["", f"{theme.infoIcon} {ROSTER_MISSED}"]
    if not sections and not power and done and not result.error:
        lines += ["", NO_CHANGES]
    if skipped:
        lines += ["", f"{theme.warnIcon} {not_checked_text(skipped)}"]
    reason = result.error or result.stopped
    if reason:
        lines += ["", f"{theme.warnIcon} {reason}"]
    return lines


def removal_note(keep_minutes) -> str:
    return f"This message removes itself after {count_text(keep_minutes, 'minute')}."


def _titled(name, page, count) -> str:
    return f"{name} ({page}/{count})" if count > 1 else name


@dataclass
class _Post:
    message: object
    channel: object
    name: str
    total: int
    edited_at: float
    done: int = 0
    skipped: int = 0


class SyncLogReporter:
    """Keeps one message per alliance with a Sync Log channel up to date during a run.
    Results are deleted after keep_minutes, except ones that list history when keep_history is set."""

    def __init__(self, get_channel, channels: dict, names: dict, keep_minutes=None, keep_history=True,
                 clock=time.monotonic):
        self.get_channel, self.channels, self.names = get_channel, channels, names
        self.keep_minutes, self.keep_history, self.clock = keep_minutes, keep_history, clock
        self.posts = {}

    async def start(self, totals: dict):
        for alliance, total in totals.items():
            channel_id = self.channels.get(alliance)
            if channel_id:
                await self._post(alliance, channel_id, total)

    async def _post(self, alliance, channel_id, total):
        name = self.names.get(int(alliance), f"Alliance {alliance}")
        try:
            channel = self.get_channel(channel_id)
            if channel is None:
                logger.warning(f"Player Sync: Sync Log channel {channel_id} for {name} wasn't found, "
                               f"no message posted")
                return
            message = await ui_v2.send(channel, progress_post(name, 0, total))
        except Exception as e:
            logger.warning(f"Player Sync: couldn't post in the Sync Log channel for {name}: {e}")
            return
        self.posts[alliance] = _Post(message, channel, name, total, self.clock())

    async def advance(self, alliance, checked=True):
        post = self.posts.get(alliance)
        if post is None:
            return
        if checked:
            post.done += 1
        else:
            post.skipped += 1
        if self.clock() - post.edited_at >= PROGRESS_EDIT_SECONDS:
            post.edited_at = self.clock()
            await self._edit(alliance, progress_post(post.name, post.done, post.total))

    async def finish(self, result: RunResult):
        for alliance, post in list(self.posts.items()):
            sections = history_sections(result, alliance)
            shown = sections + no_data_sections(result, alliance)
            power = power_line(result, alliance)
            if result.preempted:
                lines, color = paused_lines(post.done, post.total, shown, power), theme.emColor1
            else:
                lines = results_lines(post.done, post.total, shown, power, result, post.skipped,
                                      alliance in result.roster_missed)
                nobody_checked = post.skipped and not post.done
                color = theme.emColor2 if result.error or nobody_checked else theme.emColor3
            keep_minutes = None if sections and self.keep_history else self.keep_minutes
            await self._publish(alliance, post, pages(lines), color, keep_minutes)

    async def _publish(self, alliance, post, texts, color, keep_minutes):
        layouts = []
        for i, text in enumerate(texts, 1):
            last = [ui_v2.note(removal_note(keep_minutes))] if keep_minutes and i == len(texts) else []
            layouts.append(sync_log_post(_titled(post.name, i, len(texts)), text, *last, color=color))
        if not await self._edit(alliance, layouts[0]):
            return
        messages = [post.message]
        for layout in layouts[1:]:
            try:
                messages.append(await ui_v2.send(post.channel, layout))
            except Exception as e:
                logger.warning(f"Player Sync: couldn't post the rest of the results for {post.name}: {e}")
                break
        if keep_minutes:
            for message in messages:
                await self._delete_later(message, post.name, keep_minutes)

    async def _delete_later(self, message, name, keep_minutes):
        try:
            await message.delete(delay=keep_minutes * 60)
        except Exception as e:
            logger.warning(f"Player Sync: couldn't schedule removal of the Sync Log message for {name}: {e}")

    async def _edit(self, alliance, layout) -> bool:
        post = self.posts[alliance]
        try:
            await ui_v2.change(post.message, layout)
            return True
        except Exception as e:
            logger.warning(f"Player Sync: couldn't update the Sync Log message for {post.name}: {e}")
            del self.posts[alliance]
            return False


# --- Cog: schedule and queue handler ---------------------------------------------------

def is_due(now, last_queued, interval_hours) -> bool:
    return last_queued is None or now - last_queued >= timedelta(hours=interval_hours)


def save_run(result: RunResult, scope, troops: bool, every_target: bool, seconds: float) -> None:
    save_setting("troop_last" if troops else "last_run", summary(result, scope))
    if every_target and not _ended(result):
        save_setting("troops_checked", datetime.now(timezone.utc))
    if result.requests >= PACE_SAMPLE_MIN:
        save_setting("pace", seconds / result.requests)


def _started_at(process, queue) -> str:
    details = process.get('details') or {}
    if details.get('started_at'):
        return details['started_at']
    started_at = utc_now()
    if queue:
        queue.update_details(process['id'], {**details, 'started_at': started_at})
    return started_at


class AllianceApiSync(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.logger = logger
        self._session = None

    def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def lookup(self, fid) -> Lookup:
        return await lookup_player(self.session(), fid)

    async def show_player_sync(self, interaction: discord.Interaction):
        from . import alliance_api_menu
        await alliance_api_menu.open_player_sync(self, interaction)

    async def cog_load(self):
        if self.bot.is_ready():
            self._start()

    @commands.Cog.listener()
    async def on_ready(self):
        self._start()

    def _start(self):
        if not self.schedule_loop.is_running():
            self.schedule_loop.start()
        queue = self.bot.get_cog('ProcessQueue')
        if queue:
            self.register_queue_handlers(queue)
        else:
            logger.error("Player Sync: ProcessQueue cog not found, syncs can't run")

    async def cog_unload(self):
        self.schedule_loop.cancel()
        if self._session and not self._session.closed:
            await self._session.close()

    def register_queue_handlers(self, queue):
        queue.register_handler('api_sync', self.handle_api_sync)

    def sync_job(self):
        queue = self.bot.get_cog('ProcessQueue')
        if not queue:
            return None
        jobs = queue.get_queued_processes_by_action('api_sync', statuses=('queued', 'active'))
        return jobs[0] if jobs else None

    def _enqueue(self, alliance_id, details) -> str:
        queue = self.bot.get_cog('ProcessQueue')
        if not queue:
            logger.warning("Player Sync: ProcessQueue cog not found, sync not queued")
            return 'unavailable'
        if self.sync_job():
            return 'busy'
        queue.enqueue('api_sync', PLAYER_SYNC, alliance_id=alliance_id, details=details)
        return 'queued'

    def queue_sync(self, alliance_id=None) -> str:
        status = self._enqueue(alliance_id, {'alliance_id': alliance_id})
        if status == 'queued':
            save_setting("last_queued", datetime.now(timezone.utc))
        return status

    def queue_troop_check(self, alliance_id=None) -> str:
        status = self._enqueue(alliance_id, {'alliance_id': alliance_id, 'troops': True})
        if status == 'queued' and alliance_id is None:
            save_setting("troop_queued", datetime.now(timezone.utc))
        return status

    @tasks.loop(minutes=5)
    async def schedule_loop(self):
        try:
            state = await asyncio.to_thread(load_settings, "enabled", "profile", "last_queued", "interval",
                                            "troop_interval", "troop_queued", "troops_checked")
            if missing_for_sync(state["profile"]):
                return
            now = datetime.now(timezone.utc)
            if state["enabled"] and is_due(now, state["last_queued"], state["interval"]):
                self.queue_sync()
            elif troop_due(state, now) and await asyncio.to_thread(troop_targets):
                self.queue_troop_check()
        except Exception as e:
            logger.warning(f"Player Sync: schedule check failed: {e}")

    async def handle_api_sync(self, process):
        details = process.get('details') or {}
        alliance_id, troops = details.get('alliance_id'), bool(details.get('troops'))
        queue = self.bot.get_cog('ProcessQueue')
        started_at = _started_at(process, queue)
        began = time.monotonic()
        profile, key = await asyncio.to_thread(load_connection)
        names = dict(await asyncio.to_thread(PermissionManager.list_alliances))
        reporter = await asyncio.to_thread(self._sync_log_reporter, names)
        session = self.session()
        alliance_ids = [alliance_id] if alliance_id else None
        roster_fetch = None
        if troops and not alliance_id:
            alliance_ids = await asyncio.to_thread(troop_targets)
        elif not troops and roster_ready(profile):
            roster_fetch = lambda kid, tag: fetch_roster(session, profile, key, kid, tag)
        result = await run_sync(lambda fid: fetch_player(session, profile, key, fid), profile,
                                alliance_ids=alliance_ids, queue=queue, started_at=started_at, reporter=reporter,
                                fetch_roster=roster_fetch)
        scope = names.get(alliance_id, f"Alliance {alliance_id}") if alliance_id else "All alliances"
        await asyncio.to_thread(save_run, result, scope, troops, troops and not alliance_id,
                                time.monotonic() - began)
        removed = await self._remove_transfers(result)
        catchups = [fid for fid in result.kingdom_changed if fid not in removed]
        if catchups:
            enqueue_catchups(self.bot, catchups)
        try:
            await reporter.finish(result)
        except Exception as e:
            logger.warning(f"Player Sync: couldn't finish the Sync Log messages: {e}")
        logger.info(f"Player Sync: {'troop check' if troops else 'sync'} for {scope}, {result.checked} checked, "
                    f"{result.requests} requests, stopped={result.stopped}, error={result.error}")
        if result.preempted:
            raise PreemptedException()

    async def _remove_transfers(self, result) -> set:
        try:
            return await remove_transfers(self, result)
        except Exception as e:
            logger.error(f"Player Sync: couldn't auto-remove transferred members: {e}")
            return set()

    def _sync_log_reporter(self, names) -> SyncLogReporter:
        settings = load_settings("keep", "keep_minutes")
        minutes = None if settings["keep"] == KEEP_ALL else settings["keep_minutes"]
        return SyncLogReporter(self._channel, sync_channels(), names, minutes, settings["keep"] == KEEP_CHANGES)

    def _channel(self, channel_id):
        return self.bot.get_channel(channel_id)


async def setup(bot):
    await bot.add_cog(AllianceApiSync(bot))
