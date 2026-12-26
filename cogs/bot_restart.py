"""Shared, platform-aware process restart.

Used by both the startup updater (main.py) and the in-app Restart button
(cogs/bot_health.py) so there is a single source of truth for how the bot
relaunches itself. Stdlib-only and side-effect-free so it is safe to import
during main.py's early bootstrap and from a cog. Not a cog itself (no setup()).
"""
import os
import sys

from .bot_version import is_version_flag

UPDATE_NOW = "BOT_UPDATE_NOW"  # set for one start: install a pending update without asking


def _read(path: str) -> str:
    """The text of a file, empty when it can't be read."""
    try:
        with open(path, "r") as f:
            return f.read()
    except OSError:
        return ""


def is_container() -> bool:
    """Check if running in a container (Docker, Kubernetes, Podman, LXC, systemd-nspawn)."""
    # Docker, Kubernetes, Podman - simple marker file checks
    marker_files = ["/.dockerenv", "/var/run/secrets/kubernetes.io", "/run/.containerenv"]
    return (any(os.path.exists(path) for path in marker_files)
            or "container=lxc" in _read("/proc/1/environ")
            or _read("/run/systemd/container").strip() == "systemd-nspawn")


def restart_process(allow_update: bool = False, major: int | None = None):
    """Restart the current bot process in a platform-aware way.

    - Windows host: print the run command and exit. Windows can't reliably
      relaunch itself (a spawned child races the parent shell for stdin).
    - Linux/Mac, containers included: os.execl() for in-place replacement. The
      process never exits, so Docker, k8s and hosting panels (Pterodactyl) keep
      the bot running whatever their restart or crash-detection settings.

    One-shot flags (--repair, --no-venv) are filtered from the relaunch args
    to avoid loops. --no-update is filtered only when allow_update is True, so
    the startup updater installs a pending release on relaunch. `major` is
    the bot version (2 or 3) to switch to.
    """
    drop = {"--repair", "--no-venv"}
    if allow_update:
        drop.add("--no-update")
        os.environ[UPDATE_NOW] = "1"
    relaunch_args = [arg for arg in sys.argv if arg not in drop]
    if major:
        if is_container():
            # docker/bootstrap.sh reads this, so the choice stays until BOT_VERSION is changed
            with open(os.path.join("db", "bot_version"), "w") as f:
                f.write(f"{major} {os.environ.get('BOT_VERSION', '')}\n")
        relaunch_args = [arg for arg in relaunch_args if arg != "--beta" and not is_version_flag(arg)] + [f"--v{major}"]

    if sys.platform == "win32":
        venv_python = os.path.join("bot_venv", "Scripts", "python.exe")
        python = venv_python if os.path.exists(venv_python) else "python"
        print()
        print("=" * 60)
        print("  Bot stopped. To restart, run:")
        print(f"    {python} {' '.join(relaunch_args)}")
        print("=" * 60)
        print()
        sys.exit(0)

    print("  Restarting bot...")
    os.execl(sys.executable, sys.executable, *relaunch_args)
