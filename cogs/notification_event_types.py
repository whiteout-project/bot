"""
Notification event type definitions. Configures icons, durations, and time slots per event.
"""
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from typing import Optional, Dict, List, Tuple
import pytz

_OVERRIDES_DB = 'db/beartime.sqlite'


def get_reference_override(guild_id: Optional[int], event_type: str) -> Optional[str]:
    """Per-server reference date override (YYYY-MM-DD), or None for the default rotation."""
    if guild_id is None:
        return None
    try:
        with closing(sqlite3.connect(_OVERRIDES_DB, timeout=30.0)) as conn:
            row = conn.execute(
                "SELECT reference_date FROM event_reference_overrides "
                "WHERE guild_id = ? AND event_type = ?",
                (guild_id, event_type),
            ).fetchone()
        return row[0] if row else None
    except sqlite3.Error:
        return None


def set_reference_override(guild_id: int, event_type: str, reference_date: Optional[str]) -> None:
    """Store or clear (None) a server's reference date override for an event."""
    with closing(sqlite3.connect(_OVERRIDES_DB, timeout=30.0)) as conn, conn:
        if reference_date is None:
            conn.execute(
                "DELETE FROM event_reference_overrides WHERE guild_id = ? AND event_type = ?",
                (guild_id, event_type),
            )
        else:
            conn.execute(
                "INSERT INTO event_reference_overrides (guild_id, event_type, reference_date) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(guild_id, event_type) DO UPDATE SET reference_date = excluded.reference_date",
                (guild_id, event_type, reference_date),
            )


def _reference_dt(config: dict, event_type: str, guild_id: Optional[int]) -> datetime:
    date_str = get_reference_override(guild_id, event_type) or config["reference_date"]
    return pytz.UTC.localize(datetime.strptime(date_str, "%Y-%m-%d"))

# Event type configuration metadata
EVENT_CONFIG = {
    "Bear Trap": {
        "emoji": "🐻",
        "duration_minutes": 30,
        "schedule_type": "custom",  # Alliance-defined schedule
        "description": "The %e %n opens in %t. Get your buffs on and prepare your marches for the hunt!",
        "instance_names": {"bt1": "Bear 1", "bt2": "Bear 2"},
        "default_notification_type": 2,  # 10, 5, 0 minutes before
        "time_slots": "5min",  # Can be scheduled in 5-minute increments
        "instances_per_cycle": 2,  # Trap 1 and 2
        "image_url": "",  # Placeholder for event image
        "thumbnail_url": "https://i.imgur.com/tVExgj4.png",
    },
    "Crazy Joe": {
        "emoji": "🤪",
        "duration_minutes": 30,
        "schedule_type": "global_biweekly",
        "fixed_days": "Tuesday and Thursday every 4 weeks",
        "reference_date": "2025-11-18",  # Reference occurrence date
        "cycle_weeks": 4,
        "description": "%n is coming to town in %t. Come online and join the defense!",
        "instance_names": {"tuesday": "Tuesday", "thursday": "Thursday"},
        "default_notification_type": 2,
        "time_slots": "5min",
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/qwNM7Br.png",
    },
    "Foundry Battle": {
        "emoji": "🏭",
        "duration_minutes": 60,
        "schedule_type": "global_biweekly",
        "fixed_days": "Every 2 weeks on Sunday",
        "reference_date": "2025-11-16",
        "cycle_weeks": 2,
        "available_times": ["02:00", "12:00", "14:00", "19:00"],
        "description": "Foundry Battle starts in %t minutes, get ready!",  # Default/fallback
        "descriptions": {
            "legion1": "%n Legion 1 at %e starts in %t. Buff up, heal up, recall your marches and get ready to fight!",
            "legion2": "%n Legion 2 at %e starts in %t. Buff up, heal up, recall your marches and get ready to fight!"
        },
        "instance_names": {"legion1": "Legion 1", "legion2": "Legion 2"},
        "default_notification_type": 2,
        "instances_per_cycle": 2,  # Legion 1 and Legion 2
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/u3pmvW1.png",
    },
    "Canyon Clash": {
        "emoji": "⚔️",
        "duration_minutes": 60,
        "schedule_type": "global_monthly",
        "fixed_days": "Monthly on Saturday",
        "reference_date": "2025-11-29",
        "cycle_weeks": 4,
        "available_times": ["02:00", "12:00", "14:00", "19:00", "21:00"],
        "description": "Canyon Clash starts in %t minutes, get ready!",
        "descriptions": {
            "legion1": "%n Legion 1 at %e starts in %t. Buff up and get ready to fight!",
            "legion2": "%n Legion 2 at %e starts in %t. Buff up and get ready to fight!"
        },
        "instance_names": {"legion1": "Legion 1", "legion2": "Legion 2"},
        "default_notification_type": 2,
        "instances_per_cycle": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/eKiHavB.png",
    },
    "Fortress Battle": {
        "emoji": "🏰",
        "duration_minutes": 120,  # Up to 2 hours
        "schedule_type": "global_weekly",
        "fixed_days": "Every Friday",
        "available_times": ["03:00", "09:00", "13:00", "14:00", "17:00"],
        "description": "%e %n is starting in %t. Prepare to rally and fight for any registered Strongholds and Forts.",
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/ryZW1kF.png",
    },
    "Frostfire Mine": {
        "emoji": "⛏️",
        "duration_minutes": 30,
        "schedule_type": "global_biweekly",
        "fixed_days": "Every 2 weeks on Tuesday",
        "reference_date": "2025-11-18",
        "cycle_weeks": 2,
        "available_times": ["03:00", "05:00", "11:00", "14:00", "16:00", "18:00", "21:00"],
        "description": "The %e %n is opening soon! Come online and recall your troops if you are joining at this time.",
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/gC5S9Rt.png",
    },
    "Castle Battle": {
        "emoji": "☀️",
        "duration_minutes": 360,  # 6 hours (12:00-18:00)
        "schedule_type": "global_4weekly",
        "fixed_days": "Every 4 weeks on Saturday",
        "reference_date": "2025-11-22",
        "cycle_weeks": 4,
        "fixed_time": "12:00",  # UTC
        "description": "%n starts in %t, get ready!",
        "descriptions": {
            "teleport_window": "%n teleport window opens in %t! Get ready to take your places.",
            "battle_start": "%n battle starts in %t. Get ready to fight!"
        },
        "instance_names": {"teleport_window": "Teleport Window", "battle_start": "Battle Start"},
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/NPu9yFh.png",
    },
    "SvS": {
        "emoji": "⚡",
        "duration_minutes": 360,
        "schedule_type": "global_4weekly_alt",
        "fixed_days": "Every 4 weeks on Saturday (alternating with Sunfire)",
        "reference_date": "2025-12-06",  # Reference occurrence date (always 2 weeks after Sunfire)
        "cycle_weeks": 4,
        "fixed_time": "12:00",
        "description": "%n starts in %t, get ready!",
        "descriptions": {
            "borders_open": "State borders open in %t! Shield up or you could get raided!",
            "teleport_window": "%n teleport window opens in %t! Get ready to take your places.",
            "battle_start": "%n battle starts in %t. Get ready to battle and win this for the glory of our state!"
        },
        "instance_names": {
            "borders_open": "Borders Open",
            "teleport_window": "Teleport Window",
            "battle_start": "Battle Start"
        },
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/HUwpmTd.png",
    },
    "Mercenary Prestige": {
        "emoji": "🗡️",
        "duration_minutes": 60,  # Each boss session ~1 hour
        "schedule_type": "global_3weekly_multiday",
        "fixed_days": "Every 3 weeks, 3-day window",
        "reference_date": "2025-12-06",
        "cycle_weeks": 3,
        "event_duration_days": 3,
        "time_slots": "5min",
        "max_instances": 5,  # Up to 5 mercenary bosses
        "description": "%n boss is spawning in %t. Prepare to send only one march as instructed!",
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/zb6y3Dg.png",
    },
    "Daily Reset": {
        "emoji": "🔄",
        "duration_minutes": 0,
        "schedule_type": "daily",
        "fixed_time": "00:00",
        "description": "Daily Reset in %t - make sure you have done your dailies and arena battles!",
        "default_notification_type": 2,
        "image_url": "",
        "thumbnail_url": "https://i.imgur.com/1qeelNq.png",
    },
}

# List of all event types for dropdowns
EVENT_TYPES = list(EVENT_CONFIG)

# Event type icons for quick access
EVENT_TYPE_ICONS = {event: config["emoji"] for event, config in EVENT_CONFIG.items()}

def get_event_config(event_type: str) -> Optional[Dict]:
    """
    Get configuration for a specific event type

    Args:
        event_type: Name of the event type

    Returns:
        Dictionary with event configuration or None if not found
    """
    return EVENT_CONFIG.get(event_type)

def get_event_icon(event_type: str) -> str:
    """
    Get emoji icon for an event type

    Args:
        event_type: Name of the event type

    Returns:
        Emoji string or empty string if not found
    """
    return EVENT_TYPE_ICONS.get(event_type, "📅")

def get_instance_display_name(event_type: str, instance_id: str) -> Optional[str]:
    """
    Get the human-readable label for a phase or legion of a multi-instance event

    Args:
        event_type: Name of the event type
        instance_id: Instance identifier stored on the notification

    Returns:
        Label string, or None if the event has no named instances
    """
    return (get_event_config(event_type) or {}).get("instance_names", {}).get(instance_id)

def get_instance_defaults(event_type: str) -> Dict[str, str]:
    """Default description per sub-event, empty for events that have only one notification"""
    return (get_event_config(event_type) or {}).get("descriptions", {})

def get_instance_labels(event_type: str) -> List[str]:
    """Human-readable names of an event's sub-events, in configured order"""
    return [get_instance_display_name(event_type, key) or key
            for key in get_instance_defaults(event_type)]

def cycle_repeat_minutes(event_type: str) -> Optional[int]:
    """Minutes between occurrences of a fixed-cycle event, or None if it has no cycle."""
    cycle_weeks = (get_event_config(event_type) or {}).get("cycle_weeks")
    return cycle_weeks * 7 * 24 * 60 if cycle_weeks else None


def _cycle_start(event_type: str, config: Dict, from_date: datetime, guild_id: Optional[int]) -> datetime:
    """The first day of the cycle that from_date is in, or of the very first cycle when that is still ahead"""
    reference = _reference_dt(config, event_type, guild_id)
    cycles_passed = max(0, (from_date - reference).days // 7 // config["cycle_weeks"])
    return reference + timedelta(weeks=cycles_passed * config["cycle_weeks"])


def _this_or_next_cycle(day: datetime, config: Dict, from_date: datetime) -> datetime:
    # Midnight-anchored: today's event still counts until the day is over.
    return day + timedelta(weeks=config["cycle_weeks"]) if day.date() < from_date.date() else day


def calculate_next_occurrence(event_type: str, from_date: Optional[datetime] = None,
                              guild_id: Optional[int] = None) -> Optional[datetime]:
    """
    Calculate the next occurrence date for global events

    Args:
        event_type: Name of the event type
        from_date: Calculate from this date (defaults to now)
        guild_id: Apply this server's reference date override, if set

    Returns:
        Datetime of next occurrence or None if event has custom scheduling
    """
    config = get_event_config(event_type)
    if not config:
        return None

    from_date = from_date or datetime.now(pytz.UTC)
    today = from_date.replace(hour=0, minute=0, second=0, microsecond=0)
    schedule_type = config["schedule_type"]

    if schedule_type == "daily":
        return today + timedelta(days=1)

    if schedule_type == "global_weekly":
        days_until_friday = (4 - from_date.weekday()) % 7
        if days_until_friday == 0 and from_date.hour >= 17:  # Past last time slot
            days_until_friday = 7
        return today + timedelta(days=days_until_friday)

    if config.get("cycle_weeks"):
        return _this_or_next_cycle(_cycle_start(event_type, config, from_date, guild_id), config, from_date)

    return None  # Custom schedule (Bear Trap)


def calculate_crazy_joe_dates(from_date: Optional[datetime] = None,
                              guild_id: Optional[int] = None) -> Tuple[Optional[datetime], Optional[datetime]]:
    """
    Calculate next Tuesday and Thursday dates for Crazy Joe event

    Args:
        from_date: Calculate from this date (defaults to now)

    Returns:
        Tuple of (next_tuesday, next_thursday) datetime objects
    """
    config = get_event_config("Crazy Joe")
    if not config:
        return None, None

    from_date = from_date or datetime.now(pytz.UTC)
    tuesday = _cycle_start("Crazy Joe", config, from_date, guild_id)
    return (_this_or_next_cycle(tuesday, config, from_date),
            _this_or_next_cycle(tuesday + timedelta(days=2), config, from_date))


def first_future_occurrence(start: datetime, now: datetime, repeat_days: Optional[int] = None,
                            weekdays: Optional[List[int]] = None) -> datetime:
    if start >= now and (not weekdays or start.weekday() in weekdays):
        return start
    if repeat_days:
        periods = -(-(now - start) // timedelta(days=repeat_days))
        return start + timedelta(days=repeat_days * periods)
    if weekdays:
        occurrence = start
        while occurrence < now or occurrence.weekday() not in weekdays:
            occurrence += timedelta(days=1)
        return occurrence
    return start.replace(year=start.year + 1)


def utc_offset_zone_name(tz_input: str) -> str:
    # 'UTC+3' -> 'Etc/GMT-3', 'UTC+5:30' / 'UTC+5.5' -> 'UTC+05:30'; raises ValueError.
    text = tz_input.strip().upper()
    if text == "UTC":
        return "UTC"
    if not text.startswith(("UTC+", "UTC-")):
        raise ValueError(f"Not a UTC offset: {tz_input}")
    sign = 1 if text[3] == "+" else -1
    offset = text[4:]
    if ":" in offset:
        hours_str, minutes_str = offset.split(":")
        hours, minutes = int(hours_str), int(minutes_str)
    else:
        value = float(offset)
        hours = int(value)
        minutes = round((value - hours) * 60)
    total_minutes = sign * (hours * 60 + minutes)
    if hours < 0 or not 0 <= minutes < 60 or not -12 * 60 <= total_minutes <= 14 * 60:
        raise ValueError(f"Offset out of range: {tz_input}")
    if minutes:
        return f"UTC{text[3]}{hours:02d}:{minutes:02d}"
    return f"Etc/GMT{-sign * hours:+d}" if hours else "UTC"


def get_timezone(tz_name: str):
    # Stored names are pytz zones or fixed offsets like 'UTC+05:30'.
    if tz_name.startswith(("UTC+", "UTC-")):
        hours_str, minutes_str = tz_name[4:].split(":")
        sign = 1 if tz_name[3] == "+" else -1
        return pytz.FixedOffset(sign * (int(hours_str) * 60 + int(minutes_str)))
    return pytz.timezone(tz_name)
