"""
Startup display module.
Provides clean, formatted console output during bot startup.
No external dependencies — pure stdlib.
"""

import os
import sys
import random

# Detect if we can use Unicode box-drawing characters
try:
    '╔═╗║╚╝✓✗◦└·'.encode(sys.stdout.encoding)
    _can_unicode = True
except (UnicodeEncodeError, LookupError, AttributeError, TypeError):  # the last two: no console, or no encoding
    _can_unicode = False

# Character sets
if _can_unicode:
    _TL, _TR, _BL, _BR = '╔', '╗', '╚', '╝'
    _H, _V = '═', '║'
    _OK, _FAIL, _PROGRESS = '✅', '❌', '⏳'
    _SUB = '      └ '
    _DOT = '·'
else:
    _TL, _TR, _BL, _BR = '+', '+', '+', '+'
    _H, _V = '=', '|'
    _OK, _FAIL, _PROGRESS = '[+]', '[x]', '[.]'
    _SUB = '      - '
    _DOT = '-'

_IS_TTY = hasattr(sys.stdout, 'isatty') and sys.stdout.isatty()
_BOX_WIDTH = 46

DISCORD_LINK = "discord.gg/apYByj6K2m"

# (theme icon, icon when the theme can't be loaded, message)
_READY_MESSAGES = [
    ("startupGiftIcon", "🎁", "Ready to redeem those codes faster than all the other bots!"),
    ("startupBoxingIcon", "🥊", "Ready to rumble like Discord isn't rate limiting us again!"),
    ("startupRocketIcon", "🚀", "Systems nominal. Ethics optional. Proceeding anyway."),
    ("startupLockIcon", "🔒", "Locked and loaded. Confidence high, accuracy pending."),
    ("startupSwordsIcon", "⚔️", "Standing by for duty and looking busy, Chief. That's half the job."),
    ("startupIceIcon", "🧊", "Warmed up and ready to suppress any errors like they never happened."),
    ("startupCashIcon", "💸", "Morally bankrupt, but rich in redeemable codes. Let's do this!"),
]
_SHUTDOWN_MESSAGES = [
    ("shutdownStopIcon", "🛑", "Ctrl+C detected! The bot is powering down... beep boop!"),
    ("shutdownHandIcon", "👋", "Caught Ctrl+C! Time for the bot to take a nap. Sweet dreams!"),
    ("shutdownPlugIcon", "🔌", "Ctrl+C pressed! Unplugging the bot. See you next time!"),
    ("shutdownDoorIcon", "🚪", "Exit signal received! The bot has left the building..."),
    ("shutdownZzzIcon", "💤", "Ctrl+C! The bot is going to sleep. Wake me up when you need me!"),
    ("shutdownClapperIcon", "🎬", "And that's a wrap! Bot shutting down gracefully."),
    ("shutdownMoonIcon", "🌙", "Trying to turn the bot off and not on again. Ctrl+C ya later!"),
    ("shutdownSparkleIcon", "✨", "Ctrl+C and poof! The bot vanishes into thin air..."),
]


def _icon(name, fallback):
    """A theme icon. The theme needs the installed packages, so it can't be loaded early in the startup."""
    try:
        from cogs.pimp_my_bot import theme
        return getattr(theme, name)
    except Exception:
        return fallback


def _random_message(messages):
    name, fallback, message = random.choice(messages)
    return f"{_icon(name, fallback)} {message}"


def _center(text, width):
    """Center text within a given width."""
    padding = width - len(text)
    left = padding // 2
    right = padding - left
    return ' ' * left + text + ' ' * right


def header(version, python_version, flags=None):
    """Display the startup header box. flags is an optional list of active CLI flags."""
    inner = _BOX_WIDTH - 2  # inside the borders
    title = "Whiteout Survival Bot (Python)"
    ver_line = f"{version} {_DOT} Python {python_version}"
    help_line = f"Need help? {DISCORD_LINK}"

    print()
    print(f"  {_TL}{_H * inner}{_TR}")
    print(f"  {_V}{_center(title, inner)}{_V}")
    print(f"  {_V}{_center(ver_line, inner)}{_V}")
    if flags:
        flags_line = f"Flags: {', '.join(flags)}"
        print(f"  {_V}{_center(flags_line, inner)}{_V}")
    print(f"  {_V}{_center(help_line, inner)}{_V}")
    print(f"  {_BL}{_H * inner}{_BR}")
    print()


_last_phase_len = 0


def phase_ok(message):
    """Display a successful phase completion."""
    global _last_phase_len
    if _IS_TTY:
        # Overwrite the in-progress line, padding enough to clear a longer one.
        line = f"  {_OK} {message}"
        pad = max(10, _last_phase_len - len(line))
        sys.stdout.write("\r" + line + " " * pad + "\n")
        sys.stdout.flush()
        _last_phase_len = 0
    else:
        print(f"  {_OK} {message}")


def phase_start(message):
    """Display an in-progress phase (TTY only, overwritten by phase_ok)."""
    global _last_phase_len
    if _IS_TTY:
        line = f"  {_PROGRESS} {message}..."
        _last_phase_len = len(line)
        sys.stdout.write("\r" + line)
        sys.stdout.flush()


def phase_fail(message, details=None, fix=None):
    """Display a failed phase with optional details and fix suggestion."""
    print(f"  {_FAIL} {message}")
    for detail in details or ():
        print(f"{_SUB}{detail}")
    if fix:
        print(f"      Run: {fix}")


def error_box(title, message, fix=None):
    """Display a fatal error."""
    print(f"\n  {_FAIL} {title}")
    for line in message.split('\n'):
        print(f"      {line}")
    if fix:
        print(f"      {fix}")
    print()


def connection_retry(attempt, reason, wait):
    """Display a connection retry status (single-line update on TTY)."""
    msg = f"  {_PROGRESS} Connecting to Discord... (attempt {attempt}, {reason}, retrying in {wait}s)"
    if _IS_TTY:
        sys.stdout.write(f"\r{msg}   ")
        sys.stdout.flush()
    else:
        print(msg)


def venv_instructions(venv_python, platform):
    """Display clear venv re-run instructions."""
    print(f"\n  {_OK} Virtual environment created")
    print()
    if platform == "win32":
        print("  To continue, run the bot with the venv Python:")
        print(f"    {venv_python} {sys.argv[0] if sys.argv else 'main.py'}")
    else:
        print("  Restarting in virtual environment...")
    print()


def venv_exists_instructions(venv_python, platform):
    """Display instructions when venv exists but user isn't in it."""
    print("\n  A virtual environment exists but you're not using it.")
    print("  Run the bot with:")
    print(f"    {venv_python} {sys.argv[0] if sys.argv else 'main.py'}")
    print()


def summary(servers, alliances, members, alliance_details=None):
    """Display the summary line with optional per-alliance breakdown."""
    print(f"\n  {_icon('chartIcon', '📊')} Servers: {servers} {_DOT} Alliances: {alliances} {_DOT} Members: {members}")
    for name, count in alliance_details or ():
        print(f"      {name}: {count} members")


def api_status(name, status, detail=None):
    """Display API connection status. Overwrites a preceding phase_start line
    on TTY so a 'Checking …' hourglass becomes the result in place."""
    is_ok = status in ('ok', 'healthy')
    symbol = _OK if is_ok else _FAIL
    verb = "Connected to" if is_ok else "Could not reach"
    detail_str = f" ({detail})" if detail else ""
    line = f"  {symbol} {verb} {name}{detail_str}"
    if _IS_TTY:
        sys.stdout.write(f"\r{line}          \n")
        sys.stdout.flush()
    else:
        print(line)


def info(message):
    """Display an informational line (no status symbol)."""
    print(f"\n  {_icon('chatIcon', '💬')} {message}")


def warn(message):
    """Display a warning line."""
    print(f"  {_icon('warnIcon', '⚠️')} {message}")


def ready():
    """Display the final ready message and usage hint."""
    print(f"\n  {_random_message(_READY_MESSAGES)}")
    print("   ↳ Run /settings in Discord to configure the bot.")


def shutdown():
    """Return a random shutdown message."""
    return _random_message(_SHUTDOWN_MESSAGES)


def python_too_old(required, current):
    """Display Python version error."""
    print(f"\n  {_FAIL} Python {required}+ is required (running {current})")
    print()
    if sys.platform == "win32":
        print("  To upgrade:")
        print("    1. Download Python 3.13+ from python.org/downloads")
        print("    2. Run installer (check 'Add Python to PATH')")
        print("    3. Delete the 'bot_venv' folder")
        print("    4. Run the bot again")
    elif os.path.exists("/.dockerenv"):
        print("  Update your Dockerfile base image:")
        print("    FROM python:3.13-slim-bookworm")
    else:
        print("  To upgrade:")
        print("    pyenv install 3.13 && pyenv local 3.13")
        print("    rm -rf bot_venv && python main.py")
    print()


def update_available(new_version, source_name):
    """Display that an update is being installed."""
    phase_ok(f"Updating to {new_version} (via {source_name})")


def up_to_date(version, source_name):
    """Display that the bot is up to date."""
    phase_ok(f"Up to date ({version} via {source_name})")
