"""Discord timestamp after the UTC clock on a posted minister slot.

Off is the absence of a ``timestamp style`` row. A stored letter outside the
kept styles is Off too. A kept style follows the backticked clock when the
prep day has a date. The day header stays the plain date.
"""
import re
import sqlite3
from datetime import date, datetime, time, timezone

STYLE_KEY = "timestamp style"

# Label, stored value, dropdown description. Off deletes the row. The other
# values are Discord's timestamp style letters. Short Date and Long Date are
# not offered: a date with no time is not a clock.
CHOICES = (
    ("Off", "off", "UTC time only"),
    ("Short Time", "t", "Local short time"),
    ("Long Time", "T", "Local time with seconds"),
    ("Short Date/Time", "f", "Local short date and time"),
    ("Long Date/Time", "F", "Local long date and time"),
    ("Relative", "R", "Local relative time"),
)

OFF_VALUE = CHOICES[0][1]
_LETTERS = {value: label for label, value, _description in CHOICES if value != OFF_VALUE}
_TOKEN = re.compile(r"<t:\d+:[A-Za-z]>")


def choice_name(letter) -> str:
    """The choice's name. ``letter`` is None when the style is off."""
    if letter is None:
        return CHOICES[0][0]
    return _LETTERS[letter]


def read_style(db) -> str | None:
    """The Discord style letter, or None for Off. A miss does not insert a row.

    The letter is text in the integer ``context_id`` column. Do not coerce it
    with ``int``. A stored ``d``, ``D``, or any other letter outside the
    choices is Off.
    """
    row = db.execute("SELECT context_id FROM reference WHERE context=?", (STYLE_KEY,)).fetchone()
    if row is None or row[0] is None:
        return None
    letter = row[0]
    if isinstance(letter, str) and letter in _LETTERS:
        return letter
    return None


def save_style(conn: sqlite3.Connection, value: str) -> str:
    """Store one style. Off removes the row. Returns the choice's label."""
    if value == OFF_VALUE:
        conn.execute("DELETE FROM reference WHERE context=?", (STYLE_KEY,))
        conn.commit()
        return CHOICES[0][0]
    label = _LETTERS.get(value)
    if label is None:
        raise ValueError(value)
    conn.execute("REPLACE INTO reference (context, context_id) VALUES (?, ?)", (STYLE_KEY, value))
    conn.commit()
    return label


def slot_clock(slot: str, letter: str | None, day: date | None) -> str:
    """Backticked HH:MM, then ``<t:UNIX:STYLE>`` when the day has a date and a style."""
    literal = f"`{slot}`"
    if letter is None or day is None:
        return literal
    try:
        hour_text, minute_text = str(slot).split(":")
        moment = datetime.combine(day, time(int(hour_text), int(minute_text)), tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return literal
    return f"{literal} <t:{int(moment.timestamp())}:{letter}>"


def _keep_through(line: str) -> int:
    match = _TOKEN.search(line)
    return match.end() if match else 0


def _fit_slot_line(line: str, limit: int) -> str:
    """Shorten one line that is itself over the field limit.

    Shorten only the text after a ``<t:...>`` token. Never slice through that
    token, and never drop the line.
    """
    if len(line) <= limit:
        return line
    keep = _keep_through(line)
    if keep == 0 or keep >= len(line):
        return line
    trimmed = line[:limit].rstrip()
    if len(trimmed) < keep:
        return line[:keep]
    return trimmed


def fit_slot_field(text: str, limit: int) -> str:
    """Shorten slot lines that are themselves over the field limit.

    A block that does not fit is packed into continued fields, so this does not
    drop lines or squeeze a whole block into one field. Shorten only the text
    after a ``<t:...>`` token. Never slice through that token.
    """
    return "\n".join(_fit_slot_line(line, limit) for line in text.split("\n"))
