"""
Centralized permission handler. Manages three admin tiers plus the
Bot Owner anchor:
- Bot Owner (is_owner=1, also is_initial=1): exactly one; recovery anchor,
  can't be removed except via explicit Transfer Owner.
- Global Admin (is_initial=1): all alliances, admin management, bot settings.
  Multiple allowed; not the same as the Owner.
- Server Admin (is_initial=0, no adminserver rows): all alliances on their
  Discord server.
- Alliance Admin (is_initial=0, has adminserver rows): only assigned
  alliance(s).
"""

import sqlite3
import time
import logging
from contextlib import closing
from datetime import datetime, timezone
from typing import Tuple, List, Optional

logger = logging.getLogger('bot')


TIER_OWNER = 'owner'
TIER_GLOBAL = 'global'
TIER_SERVER = 'server'
TIER_ALLIANCE = 'alliance'
TIER_NONE = 'none'
TIER_NAMES = {TIER_OWNER: "Bot Owner", TIER_GLOBAL: "Global Admin", TIER_SERVER: "Server Admin",
              TIER_ALLIANCE: "Alliance Admin", TIER_NONE: "No access"}


def _tier_of(is_initial, is_owner, alliance_count) -> str:
    if is_owner:
        return TIER_OWNER
    if is_initial:
        return TIER_GLOBAL
    return TIER_ALLIANCE if alliance_count else TIER_SERVER


def _check_tier(tier: str, alliance_ids, unknown_text: str):
    if tier not in (TIER_GLOBAL, TIER_SERVER, TIER_ALLIANCE):
        raise ValueError(f"{unknown_text}: {tier}")
    if tier == TIER_ALLIANCE and not alliance_ids:
        raise ValueError("Alliance tier requires at least one alliance_id")


def _alliance_count_text(count: int) -> str:
    return f"{count} alliance{'s' if count != 1 else ''}"


def tier_text(grant: dict) -> str:
    """'Global Admin' or 'Alliance Admin (2 alliances)' for a grant of list_admins() or list_role_grants()."""
    scope = f" ({_alliance_count_text(grant['alliance_count'])})" if grant['tier'] == TIER_ALLIANCE else ""
    return TIER_NAMES[grant['tier']] + scope


class PermissionManager:
    """Centralized permission handler"""

    SETTINGS_DB = 'db/settings.sqlite'
    ALLIANCE_DB = 'db/alliance.sqlite'
    USERS_DB = 'db/users.sqlite'

    # Short-TTL cache of the admin table ({id: is_initial}). is_admin is the
    # hottest permission primitive (per-keystroke autocompletes, per-click gates);
    # caching avoids opening a connection on every call. Staleness is bounded to
    # the TTL, so an added/removed admin takes effect within a few seconds.
    _ADMIN_CACHE_TTL = 5.0
    _admin_cache = None
    _admin_cache_at = 0.0

    @classmethod
    def _admin_map(cls) -> dict:
        now = time.monotonic()
        if cls._admin_cache is None or (now - cls._admin_cache_at) > cls._ADMIN_CACHE_TTL:
            with sqlite3.connect(cls.SETTINGS_DB) as db:
                rows = db.execute("SELECT id, is_initial FROM admin").fetchall()
            cls._admin_cache = {int(r[0]): r[1] for r in rows}
            cls._admin_cache_at = now
        return cls._admin_cache

    @staticmethod
    def is_admin(user_id: int) -> Tuple[bool, bool]:
        """
        Check if user is admin and their level, merging any cached role grant.
        Guild-blind by design; alliance scope is enforced (guild-aware) in get_admin_alliance_ids.

        Returns:
            (is_admin, is_global) - is_global True means access to all alliances
        """
        return PermissionManager._merge_grants(user_id, PermissionManager._cached_role_grant(user_id) or {})

    @staticmethod
    def _merge_grants(user_id: int, role_grant: dict) -> Tuple[bool, bool]:
        """(is_admin, is_global) from the user's own permission and their roles."""
        admin_map = PermissionManager._admin_map()
        return (user_id in admin_map or role_grant.get("is_admin", False),
                admin_map.get(user_id) == 1 or role_grant.get("is_global", False))

    @staticmethod
    def get_admin_alliance_ids(user_id: int, guild_id: int) -> Tuple[List[int], bool]:
        """
        Get alliance IDs the admin can access, merging any cached role grant.

        Returns:
            (alliance_ids, is_global)
            - If global: ([], True) - empty list means "all"
            - If server admin: (list of IDs, False)
        """
        is_admin, is_global = PermissionManager.is_admin(user_id)
        if not is_admin:
            return [], False
        if is_global:
            return [], True

        rg = PermissionManager._cached_role_grant(user_id) or {"server": False, "alliance_ids": [], "guild_id": None}
        user_assigned = PermissionManager.get_admin_alliance_assignments(user_id)
        user_is_server_tier = (user_id in PermissionManager._admin_map()) and not user_assigned
        # Role server-tier is guild-scoped: only when the cached grant came from this guild.
        role_server = rg["server"] and rg["guild_id"] == guild_id
        alliance_ids = set(user_assigned) | set(rg["alliance_ids"])
        if role_server or user_is_server_tier:
            with closing(sqlite3.connect(PermissionManager.ALLIANCE_DB)) as adb:
                alliance_ids.update(r[0] for r in adb.execute(
                    "SELECT alliance_id FROM alliance_list WHERE discord_server_id = ?", (guild_id,)))
        return sorted(alliance_ids), False

    @staticmethod
    def get_admin_alliances(user_id: int, guild_id: int) -> Tuple[List[Tuple], bool]:
        """
        Get alliance tuples (id, name) for admin, merging any cached role grant.
        Used by most cogs for alliance selection dropdowns.

        Returns:
            (alliances, is_global)
        """
        is_admin, is_global = PermissionManager.is_admin(user_id)
        if not is_admin:
            return [], False

        if is_global:
            with closing(sqlite3.connect(PermissionManager.ALLIANCE_DB)) as db:
                return db.execute("SELECT DISTINCT alliance_id, name FROM alliance_list ORDER BY name").fetchall(), True

        ids, _ = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
        if not ids:
            return [], False
        with closing(sqlite3.connect(PermissionManager.ALLIANCE_DB)) as db:
            ph = ','.join('?' * len(ids))
            return db.execute(
                f"SELECT DISTINCT alliance_id, name FROM alliance_list WHERE alliance_id IN ({ph}) ORDER BY name", ids
            ).fetchall(), False

    @staticmethod
    def get_admin_users(user_id: int, guild_id: int = None) -> List[Tuple]:
        """
        Get users the admin can see based on their permissions.

        Returns:
            list of (fid, nickname, alliance) tuples
        """
        alliance_ids, is_global = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
        if not is_global and not alliance_ids:
            return []
        scope = "" if is_global else f"WHERE alliance IN ({','.join('?' * len(alliance_ids))}) "
        with sqlite3.connect(PermissionManager.USERS_DB) as db:
            return db.execute(f"SELECT fid, nickname, alliance FROM users {scope}ORDER BY LOWER(nickname)",
                              alliance_ids).fetchall()

    # ---------------------------------------------------------------
    # Owner / tier helpers
    # ---------------------------------------------------------------

    @staticmethod
    def list_alliances() -> List[Tuple[int, str]]:
        """Return [(alliance_id, name), ...] sorted by name."""
        with sqlite3.connect(PermissionManager.ALLIANCE_DB) as db:
            return db.execute("SELECT alliance_id, name FROM alliance_list ORDER BY LOWER(name)").fetchall()

    @staticmethod
    def get_admin_alliance_assignments(user_id: int) -> List[int]:
        """Return [alliance_id, ...] for the rows in `adminserver` belonging
        to this admin. Empty list when the admin has no specific assignments
        (Server-tier or Global)."""
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            return [int(row[0]) for row in db.execute(
                "SELECT alliances_id FROM adminserver WHERE admin = ?", (user_id,))]

    @staticmethod
    def is_owner(user_id: int) -> bool:
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            row = db.execute("SELECT is_owner FROM admin WHERE id = ?", (user_id,)).fetchone()
        return bool(row and row[0])

    @staticmethod
    def count_globals() -> int:
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            return db.execute("SELECT COUNT(*) FROM admin WHERE is_initial = 1").fetchone()[0]

    @staticmethod
    def list_admins() -> List[dict]:
        """Return every admin row enriched with tier + alliance count.

        Tier is derived: 'owner' overrides 'global', otherwise the presence
        or absence of `adminserver` rows distinguishes 'alliance' from 'server'.
        """
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            rows = db.execute("""
                SELECT a.id, a.is_initial, a.is_owner,
                       (SELECT COUNT(*) FROM adminserver s WHERE s.admin = a.id) AS alliance_count
                FROM admin a
                ORDER BY a.is_owner DESC, a.is_initial DESC, a.id
            """).fetchall()
        return [{'id': int(uid), 'tier': _tier_of(is_initial, is_owner, alliance_count),
                 'alliance_count': alliance_count} for uid, is_initial, is_owner, alliance_count in rows]

    @staticmethod
    def _find_admin(user_id: int) -> Optional[dict]:
        return next((admin for admin in PermissionManager.list_admins() if admin['id'] == user_id), None)

    @staticmethod
    def get_tier(user_id: int) -> str:
        admin = PermissionManager._find_admin(user_id)
        return admin['tier'] if admin else TIER_NONE

    @staticmethod
    def tier_with_roles(user_id: int, guild_id: int | None) -> str:
        """The highest tier from the user's own permission and the admin roles they have on this server."""
        role = PermissionManager._cached_role_grant(user_id) or {}
        own = PermissionManager.get_tier(user_id)
        if own in (TIER_OWNER, TIER_GLOBAL):
            return own
        if role.get("is_global"):
            return TIER_GLOBAL
        if own == TIER_SERVER or (role.get("server") and role["guild_id"] == guild_id):
            return TIER_SERVER
        return TIER_ALLIANCE if role.get("alliance_ids") else own

    @staticmethod
    def _assign_alliances(db: sqlite3.Connection, user_id: int, tier: str, alliance_ids) -> None:
        if tier == TIER_ALLIANCE:
            db.executemany("INSERT OR IGNORE INTO adminserver (admin, alliances_id) VALUES (?, ?)",
                           [(user_id, aid) for aid in alliance_ids])

    @staticmethod
    def add_admin(user_id: int, *, tier: str, alliance_ids: Optional[List[int]] = None) -> None:
        """Insert a new admin at the given tier. If no owner exists yet
        (brand-new install), the first admin gets is_owner=1 automatically."""
        if tier != TIER_OWNER:
            _check_tier(tier, alliance_ids, "Unknown tier")
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            total_admins = db.execute("SELECT COUNT(*) FROM admin").fetchone()[0]
            # Brand-new install: the very first admin added auto-becomes
            # owner (and Global) regardless of the tier the caller picked,
            # because the bot can't be useful without an owner.
            # If admins already exist but ownership is unclaimed (the
            # multi-global migration case), the new admin does NOT become
            # owner — Claim Owner is the only path for those installs.
            is_owner = tier == TIER_OWNER or total_admins == 0
            is_initial = is_owner or tier == TIER_GLOBAL
            db.execute(
                "INSERT OR REPLACE INTO admin (id, is_initial, is_owner) VALUES (?, ?, ?)",
                (user_id, int(is_initial), int(is_owner)),
            )
            PermissionManager._assign_alliances(db, user_id, tier, alliance_ids)

    @staticmethod
    def set_tier(user_id: int, tier: str, *, alliance_ids: Optional[List[int]] = None) -> None:
        """Change an existing admin's tier. Owner tier is never settable
        through this method — use `transfer_owner` instead."""
        if tier == TIER_OWNER:
            raise ValueError("Use transfer_owner() to change the bot owner")
        _check_tier(tier, alliance_ids, "Unknown tier")
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            row = db.execute("SELECT is_owner FROM admin WHERE id = ?", (user_id,)).fetchone()
            if not row:
                raise ValueError(f"User {user_id} is not an admin")
            if row[0]:
                raise ValueError("Cannot demote the bot owner; transfer ownership first")
            db.execute("UPDATE admin SET is_initial = ? WHERE id = ?", (int(tier == TIER_GLOBAL), user_id))
            # Replace alliance assignments wholesale to match the new tier.
            db.execute("DELETE FROM adminserver WHERE admin = ?", (user_id,))
            PermissionManager._assign_alliances(db, user_id, tier, alliance_ids)

    @staticmethod
    def remove_admin(user_id: int) -> None:
        """Delete an admin and all their alliance assignments. Owner is
        guarded — caller must ensure the target isn't the owner."""
        if PermissionManager.is_owner(user_id):
            raise ValueError("Cannot remove the bot owner; transfer ownership first")
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            db.execute("DELETE FROM adminserver WHERE admin = ?", (user_id,))
            db.execute("DELETE FROM admin WHERE id = ?", (user_id,))

    @staticmethod
    def forget_alliance(alliance_id: int) -> None:
        """Takes a deleted alliance off every admin and role. Whoever managed nothing else loses access,
        because an admin without an assigned alliance counts as a Server Admin."""
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB, timeout=30.0)) as db, db:
            for admins, key, assigned, owner in (("admin", "id", "adminserver", "admin"),
                                                 ("admin_role", "role_id", "adminserver_role", "role_id")):
                holders = db.execute(f"SELECT {owner} FROM {assigned} WHERE alliances_id = ?", (alliance_id,)).fetchall()
                db.execute(f"DELETE FROM {assigned} WHERE alliances_id = ?", (alliance_id,))
                db.executemany(f"DELETE FROM {admins} WHERE {key} = ? AND is_initial = 0 "
                               f"AND {key} NOT IN (SELECT {owner} FROM {assigned})", holders)
        PermissionManager._admin_cache = None
        PermissionManager._bust_role_cache()

    @staticmethod
    def claim_owner(user_id: int) -> bool:
        """Atomic 'first global admin to claim wins' flow. Used when the
        bot starts with multiple existing globals and no owner. Returns
        True if this user just became the owner, False if someone else
        already had it."""
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            if db.execute("SELECT 1 FROM admin WHERE is_owner = 1 LIMIT 1").fetchone():
                return False
            return db.execute(
                "UPDATE admin SET is_owner = 1, is_initial = 1 WHERE id = ? AND is_initial = 1",
                (user_id,),
            ).rowcount > 0

    @staticmethod
    def transfer_owner(from_user_id: int, to_user_id: int) -> None:
        """Move the is_owner flag atomically. Both must be admins; the
        recipient must already be Global tier (caller guards this in UI)."""
        if not PermissionManager.is_owner(from_user_id):
            raise ValueError("Source user is not the current owner")
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            row = db.execute("SELECT is_initial FROM admin WHERE id = ?", (to_user_id,)).fetchone()
            if not row:
                raise ValueError("Target user is not an admin")
            if not row[0]:
                raise ValueError("Target user must be Global tier before receiving ownership")
            db.execute("UPDATE admin SET is_owner = 0 WHERE id = ?", (from_user_id,))
            db.execute("UPDATE admin SET is_owner = 1 WHERE id = ?", (to_user_id,))

    @staticmethod
    def describe_state(user_id: int) -> str:
        """Human-readable admin state for the audit log (e.g. 'Alliance Admin (2 alliances)')."""
        admin = PermissionManager._find_admin(user_id)
        return tier_text(admin) if admin else "Not an admin"

    @staticmethod
    def log_change(actor_id: int, action: str, target_id: int,
                   before_state: Optional[str], after_state: Optional[str]) -> None:
        """Append a row to permission_audit_log. Called by the UI after every admin mutation."""
        try:
            with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
                db.execute(
                    "INSERT INTO permission_audit_log "
                    "(actor_id, action, target_id, before_state, after_state, timestamp) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (actor_id, action, target_id, before_state, after_state,
                     datetime.now(timezone.utc).isoformat()),
                )
        except Exception as e:
            logger.error(f"Failed to write permission audit log: {e}")
            print(f"Failed to write permission audit log: {e}")

    @staticmethod
    def get_audit_log_page(offset: int = 0, limit: int = 10) -> Tuple[List[dict], int]:
        """Return (rows, total_count) for the audit log, newest first."""
        with sqlite3.connect(PermissionManager.SETTINGS_DB) as db:
            db.row_factory = sqlite3.Row
            total = db.execute("SELECT COUNT(*) FROM permission_audit_log").fetchone()[0]
            rows = db.execute(
                "SELECT actor_id, action, target_id, before_state, after_state, timestamp "
                "FROM permission_audit_log ORDER BY id DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [dict(row) for row in rows], total

    # ---------------------------------------------------------------
    # Role-grant CRUD (a Discord role holding a tier, mirroring admin/adminserver)
    # ---------------------------------------------------------------

    @staticmethod
    def add_role_grant(role_id: int, guild_id: int, *, tier: str, alliance_ids: Optional[List[int]] = None) -> None:
        _check_tier(tier, alliance_ids, "Roles cannot be granted tier")
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB)) as db, db:
            db.execute("INSERT OR REPLACE INTO admin_role (role_id, guild_id, is_initial) VALUES (?, ?, ?)",
                       (role_id, guild_id, int(tier == TIER_GLOBAL)))
            db.execute("DELETE FROM adminserver_role WHERE role_id = ?", (role_id,))
            if tier == TIER_ALLIANCE:
                db.executemany("INSERT OR IGNORE INTO adminserver_role (role_id, alliances_id) VALUES (?, ?)",
                               [(role_id, aid) for aid in alliance_ids])
        PermissionManager._bust_role_cache()

    @staticmethod
    def set_role_tier(role_id: int, tier: str, *, alliance_ids: Optional[List[int]] = None) -> None:
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB)) as db:
            row = db.execute("SELECT guild_id FROM admin_role WHERE role_id = ?", (role_id,)).fetchone()
        if not row:
            raise ValueError(f"Role {role_id} is not granted")
        PermissionManager.add_role_grant(role_id, row[0], tier=tier, alliance_ids=alliance_ids)

    @staticmethod
    def remove_role_grant(role_id: int) -> None:
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB)) as db, db:
            db.execute("DELETE FROM adminserver_role WHERE role_id = ?", (role_id,))
            db.execute("DELETE FROM admin_role WHERE role_id = ?", (role_id,))
        PermissionManager._bust_role_cache()

    @staticmethod
    def get_role_alliance_assignments(role_id: int) -> List[int]:
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB)) as db:
            return [int(r[0]) for r in db.execute(
                "SELECT alliances_id FROM adminserver_role WHERE role_id = ?", (role_id,)).fetchall()]

    @staticmethod
    def _find_role_grant(role_id: int) -> Optional[dict]:
        return next((grant for grant in PermissionManager.list_role_grants() if grant['role_id'] == role_id), None)

    @staticmethod
    def get_role_tier(role_id: int) -> str:
        grant = PermissionManager._find_role_grant(role_id)
        return grant['tier'] if grant else TIER_NONE

    @staticmethod
    def list_role_grants() -> List[dict]:
        with closing(sqlite3.connect(PermissionManager.SETTINGS_DB)) as db:
            rows = db.execute(
                "SELECT r.role_id, r.guild_id, r.is_initial, "
                "(SELECT COUNT(*) FROM adminserver_role s WHERE s.role_id = r.role_id) "
                "FROM admin_role r ORDER BY r.is_initial DESC, r.role_id").fetchall()
        return [{'role_id': int(role_id), 'guild_id': guild_id, 'tier': _tier_of(is_initial, False, count),
                 'alliance_count': count} for role_id, guild_id, is_initial, count in rows]

    @staticmethod
    def describe_role_state(role_id: int) -> str:
        grant = PermissionManager._find_role_grant(role_id)
        if not grant:
            return "Not a granted role"
        scope = f", {_alliance_count_text(grant['alliance_count'])}" if grant['tier'] == TIER_ALLIANCE else ""
        return f"{TIER_NAMES[grant['tier']]} (role{scope})"

    # 5s TTL cache of the role-grant tables ({role_id: (tier, [alliance_ids])}).
    _role_map_cache = None
    _role_map_cache_at = 0.0
    _ROLE_MAP_TTL = 5.0

    @classmethod
    def _role_admin_map(cls) -> dict:
        now = time.monotonic()
        if cls._role_map_cache is None or (now - cls._role_map_cache_at) > cls._ROLE_MAP_TTL:
            assigned = {}
            with closing(sqlite3.connect(cls.SETTINGS_DB)) as db:
                roles = db.execute("SELECT role_id, is_initial FROM admin_role").fetchall()
                for role_id, aid in db.execute("SELECT role_id, alliances_id FROM adminserver_role"):
                    assigned.setdefault(role_id, []).append(int(aid))
            cls._role_map_cache = {
                int(role_id): (_tier_of(is_initial, False, role_id in assigned), assigned.get(role_id, []))
                for role_id, is_initial in roles}
            cls._role_map_cache_at = now
        return cls._role_map_cache

    @staticmethod
    def resolve_member_roles(role_ids: List[int]) -> dict:
        """Resolve a member's Discord role ids to their effective role-only grant."""
        role_map = PermissionManager._role_admin_map()
        grants = [role_map[int(rid)] for rid in role_ids if int(rid) in role_map]
        tiers = {tier for tier, _ in grants}
        return {"is_admin": bool(grants), "is_global": TIER_GLOBAL in tiers, "server": TIER_SERVER in tiers,
                "alliance_ids": sorted({aid for tier, aids in grants if tier == TIER_ALLIANCE for aid in aids})}

    # Per-user cache of the resolved role grant, populated by the interaction boundary hook so `is_admin` et al. don't re-resolve roles every call.
    _role_grant_by_user = {}   # {user_id: (grant, expiry_monotonic)}
    _ROLE_GRANT_TTL = 30.0

    @classmethod
    def cache_member_role_grant(cls, user_id: int, role_ids: List[int], guild_id: int | None = None) -> None:
        grant = {**cls.resolve_member_roles(role_ids), "guild_id": guild_id}
        cls._role_grant_by_user[int(user_id)] = (grant, time.monotonic() + cls._ROLE_GRANT_TTL)

    @classmethod
    def _cached_role_grant(cls, user_id: int) -> Optional[dict]:
        entry = cls._role_grant_by_user.get(int(user_id))
        if not entry:
            return None
        grant, expiry = entry
        if time.monotonic() > expiry:
            cls._role_grant_by_user.pop(int(user_id), None)
            return None
        return grant

    @staticmethod
    def is_member_admin(user_id: int, role_ids: List[int]) -> Tuple[bool, bool]:
        """Direct merge of a user's personal grant with their role grant, bypassing
        the per-user cache. For the message-path site that has roles inline."""
        return PermissionManager._merge_grants(user_id, PermissionManager.resolve_member_roles(role_ids))

    @classmethod
    def _bust_role_cache(cls):
        cls._role_map_cache = None
        cls._role_grant_by_user.clear()


EDITOR_MODES = ('uploader', 'admins', 'anyone')
_EDITOR_LABELS = {'uploader': "Uploader only", 'admins': "Uploader + admins", 'anyone': "Anyone"}


def editor_mode_label(mode: str) -> str:
    return _EDITOR_LABELS.get(mode, _EDITOR_LABELS['uploader'])


def next_editor_mode(mode: str) -> str:
    index = EDITOR_MODES.index(mode) if mode in EDITOR_MODES else 0
    return EDITOR_MODES[(index + 1) % len(EDITOR_MODES)]


def can_edit_upload(user_id: int, uploader_id: int, mode: str, alliance_id, guild_id) -> bool:
    """Who may edit an uploaded screenshot review: always the uploader; per the alliance's
    setting, also that alliance's admins ('admins') or anyone in the channel ('anyone')."""
    if user_id == uploader_id or mode == 'anyone':
        return True
    if mode != 'admins':
        return False
    alliance_ids, is_global = PermissionManager.get_admin_alliance_ids(user_id, guild_id)
    return is_global or int(alliance_id) in {int(a) for a in alliance_ids}
