"""
Bot v2 and v3 are both kept up to date for now, and each bot stays on its own one.
`--v2` or `--v3` on the start command switches, the same as the button in Check for Updates.
"""
import re
import sys

MAJOR = 3
OTHER_MAJOR = 2


def parse_version(tag):
    """(major, minor, patch) for a vX.Y.Z tag, else None."""
    try:
        parts = [int(n) for n in (tag or "").strip().lstrip("vV").split(".")[:3]]
    except ValueError:
        return None
    return tuple(parts + [0] * (3 - len(parts)))


def is_newer_version(candidate, current):
    """True if candidate is a strictly newer vX.Y.Z than current; unparseable -> True so odd tags aren't blocked."""
    c, cur = parse_version(candidate), parse_version(current)
    return c is None or cur is None or c > cur


def is_version_flag(arg):
    return re.fullmatch(r"--v[23]", arg) is not None


def chosen_major():
    """The version asked for with --v2 or --v3 on the start command, or None."""
    return next((int(arg[3:]) for arg in sys.argv if is_version_flag(arg)), None)


def newest_release(releases, major):
    """The newest finished release of v2 or v3 from GitHub's or GitLab's list, or None."""
    found = [release for release in releases
             if (parse_version(release["tag_name"]) or (0,))[0] == major
             and not (release.get("draft") or release.get("prerelease") or release.get("upcoming_release"))]
    return max(found, key=lambda release: parse_version(release["tag_name"]), default=None)
