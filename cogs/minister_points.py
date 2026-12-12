"""Training points for the Troops Training Day's advanced scoring.

Base training seconds and points per troop are the same in both games (checked December 2026
against the KvK/SvS Day 4 point lists and kingshot.wiki / fccrazy.app training calculators).
"""
import re

SECONDS_PER_TROOP = {1: 12, 2: 17, 3: 24, 4: 32, 5: 44, 6: 60, 7: 83, 8: 113, 9: 131, 10: 152, 11: 180}
POINTS_PER_TROOP = {1: 3, 2: 4, 3: 5, 4: 8, 5: 12, 6: 18, 7: 25, 8: 35, 9: 45, 10: 60, 11: 75}
# Training speed every slot holder gets on top of their own: the minister seat (+50%) and the
# king's or president's training buff (+30%).
SLOT_BONUS = 80

SPEEDUPS_LABEL = "Training speedups"
TROOPS_LABEL = "Troop tier"
SPEED_LABEL = "Training speed %"
POINTS_LABEL = "Training points"
ADVANCED_FIELDS = [
    {"position": 0, "label": SPEEDUPS_LABEL, "hint": "days", "rank_by": 0},
    {"position": 1, "label": TROOPS_LABEL, "hint": "10 to train T10, 9 to 10 to promote T9 to T10", "rank_by": 0},
    {"position": 2, "label": SPEED_LABEL, "hint": "your troop training speed bonus", "rank_by": 0},
]

TROOPS_PATTERN = re.compile(r"t?(\d{1,2})(?:\s*(?:to|-|>|->)\s*t?(\d{1,2}))?")


def parse_troops(text: str) -> float | None:
    """'10' or 'T10' trains T10 and is stored as 10. '9 to 10' promotes T9 to T10 and is stored as 910."""
    match = TROOPS_PATTERN.fullmatch(text.strip().lower())
    if match is None:
        return None
    first, second = int(match.group(1)), match.group(2) and int(match.group(2))
    if not second:
        return float(first) if first in SECONDS_PER_TROOP else None
    if first < second and first in SECONDS_PER_TROOP and second in SECONDS_PER_TROOP:
        return float(first * 100 + second)
    return None


def _tiers(value: float) -> tuple[int | None, int]:
    value = int(value)
    return (value // 100, value % 100) if value >= 100 else (None, value)


def troops_text(value: float) -> str:
    start, target = _tiers(value)
    return f"T{target}" if start is None else f"T{start} to T{target}"


def training_points(values: dict[str, float]) -> int | None:
    if any(values.get(label) is None for label in (SPEEDUPS_LABEL, TROOPS_LABEL, SPEED_LABEL)):
        return None
    start, target = _tiers(values[TROOPS_LABEL])
    seconds, points = SECONDS_PER_TROOP[target], POINTS_PER_TROOP[target]
    if start is not None:
        seconds, points = seconds - SECONDS_PER_TROOP[start], points - POINTS_PER_TROOP[start]
    time = values[SPEEDUPS_LABEL] * 86_400 * (100 + values[SPEED_LABEL] + SLOT_BONUS) / 100
    return int(time // seconds) * points
