import subprocess
import sys
import os
import shutil
import stat
import time
import contextlib
import filecmp

# Cap glibc malloc arenas before anything allocates: glibc keeps a per-thread
# arena and never frees it, so OCR across many to_thread workers grows RSS until
# a 512MB container OOM-kills the bot. Must be set before glibc inits, so re-exec
# once if unset (same PID). Pre-set it to override.
if sys.platform.startswith("linux") and "MALLOC_ARENA_MAX" not in os.environ and __name__ == "__main__":
    os.environ["MALLOC_ARENA_MAX"] = "2"
    os.environ.setdefault("MALLOC_TRIM_THRESHOLD_", "131072")
    try:
        from cogs import bot_startup_display as _startup
        _startup.phase_ok("Optimized memory allocation")
    except Exception:
        print("  Optimized memory allocation", flush=True)
    os.execv(sys.executable, [sys.executable, *sys.argv])


def _bootstrap_from_main_branch(zip_url):
    """Self-heal: download source zip, extract atomically via staging dir, guard against path traversal."""
    import urllib.request, zipfile, io
    print("Bot files missing — downloading latest source...")
    try:
        with urllib.request.urlopen(zip_url, timeout=600) as r:
            buf = io.BytesIO(r.read())
    except Exception as e:
        print(f"Download failed: {e}")
        print(f"Please download the source manually from:\n  {zip_url}")
        print("Extract everything into this folder and run main.py again.")
        sys.exit(1)

    staging = "bot-bootstrap-tmp"
    shutil.rmtree(staging, ignore_errors=True)
    os.makedirs(staging)
    staging_root = os.path.realpath(staging)

    try:
        with zipfile.ZipFile(buf) as zf:
            for m in zf.namelist():
                parts = m.split("/", 1)
                if len(parts) < 2 or not parts[1]:
                    continue
                target = os.path.realpath(os.path.join(staging, parts[1]))
                if target != staging_root and not target.startswith(staging_root + os.sep):
                    raise RuntimeError(f"zip entry escapes staging dir: {m}")
                if m.endswith("/"):
                    os.makedirs(target, exist_ok=True)
                else:
                    os.makedirs(os.path.dirname(target), exist_ok=True)
                    with zf.open(m) as src, open(target, "wb") as dst:
                        shutil.copyfileobj(src, dst)
        # Extraction succeeded — flip staged tree into cwd
        for item in os.listdir(staging):
            src = os.path.join(staging, item)
            if os.path.isdir(src):
                shutil.copytree(src, item, dirs_exist_ok=True)
            else:
                shutil.copy2(src, item)
    except Exception as e:
        print(f"Extraction failed: {e}")
        print("Your existing files were not modified. Re-run main.py to retry.")
        sys.exit(1)
    finally:
        shutil.rmtree(staging, ignore_errors=True)

try:
    from cogs import bot_startup_display as startup
    from cogs.bot_restart import is_container, restart_process
except ImportError:
    # cogs/ is missing (likely a bare main.py drop). Fetch the full source for this branch and restart.
    _bootstrap_from_main_branch(os.environ.get(
        "BOT_BOOTSTRAP_URL",
        "https://github.com/whiteout-project/bot/archive/refs/heads/main.zip",
    ))
    print("Download complete. Restarting...")
    if sys.platform == "win32":
        sys.exit(0)  # .bat / user re-runs; os.execv on Windows can race with the launcher
    os.execv(sys.executable, [sys.executable] + sys.argv)

# Python version check
MIN_PYTHON = (3, 11)

if sys.version_info < MIN_PYTHON:
    startup.python_too_old(f"{MIN_PYTHON[0]}.{MIN_PYTHON[1]}", f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}")
    sys.exit(1)

def is_ci_environment() -> bool:
    """Check if running in a CI environment"""
    ci_indicators = [
        'CI', 'CONTINUOUS_INTEGRATION', 'GITHUB_ACTIONS', 
        'JENKINS_URL', 'TRAVIS', 'CIRCLECI', 'GITLAB_CI'
    ]
    return any(os.getenv(indicator) for indicator in ci_indicators)

def break_system_packages() -> bool:
    """Check if the user is certain about breaking system packages"""
    return "--break-system-packages" in sys.argv

def _pip_command(*args):
    """A pip command line for this Python, with --break-system-packages when the user asked for it and it's needed."""
    command = [sys.executable, "-m", "pip", *args]
    if break_system_packages() and not should_skip_venv():
        command.append("--break-system-packages")
    return command

def _pip_env():
    """Env for pip subprocesses that puts pip's download/unpack temp on the
    working volume. Containers (e.g. Pterodactyl) often give /tmp a tiny tmpfs
    separate from the disk quota, so big wheels (opencv ~73MB) fail with
    'No space left on device' even when the real disk has room. --no-cache-dir
    only moves the cache, not this temp."""
    env = os.environ.copy()
    tmp = os.path.join(os.getcwd(), ".pip-tmp")
    try:
        os.makedirs(tmp, exist_ok=True)
        env.update(TMPDIR=tmp, TEMP=tmp, TMP=tmp)  # POSIX reads the first, Windows the others
    except Exception:
        pass  # fall back to the default temp dir
    return env

def should_skip_venv() -> bool:
    """Check if venv should be skipped"""
    if "--no-venv" in sys.argv and sys.platform.startswith("linux") and not (is_container() or is_ci_environment() or break_system_packages()):
        startup.error_box(
            "Virtual Environment Required",
            "On Linux, running without a virtual environment won't work unless you break system packages.",
            "Add --break-system-packages to confirm you understand the risks."
        )
        sys.exit(1)

    return '--no-venv' in sys.argv or is_container() or is_ci_environment()

# Handle venv setup
if sys.prefix == sys.base_prefix and not should_skip_venv():
    venv_path = "bot_venv"

    # Determine the python executable path in the venv
    if sys.platform == "win32":
        venv_python = os.path.join(venv_path, "Scripts", "python.exe")
    else:
        venv_python = os.path.join(venv_path, "bin", "python")

    if not os.path.exists(venv_path):
        try:
            startup.phase_start("Setting up virtual environment")
            subprocess.check_call([sys.executable, "-m", "venv", venv_path], timeout=300)

            # 3.12+ venvs seed only pip; source builds need setuptools.
            with contextlib.suppress(Exception):
                subprocess.run([venv_python, "-m", "pip", "install", "--upgrade",
                                "setuptools", "wheel"], timeout=300,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            startup.venv_instructions(venv_python, sys.platform)
            if sys.platform == "win32":
                sys.exit(0)
            os.execv(venv_python, [venv_python] + sys.argv)

        except Exception as e:
            startup.error_box("Virtual Environment Failed", str(e), "python -m venv bot_venv")
            sys.exit(1)
    elif sys.platform == "win32":
        startup.venv_exists_instructions(venv_python, sys.platform)
        sys.exit(0)
    elif os.path.exists(venv_python):
        os.execv(venv_python, [venv_python] + sys.argv)
    else:
        startup.error_box("Virtual Environment Corrupted", "Please delete bot_venv and run again.")
        sys.exit(1)

try: # Import or install requests so we can get the requirements
    import requests
except ImportError:
    try:
        subprocess.check_call(_pip_command("install", "requests"), timeout=300,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        import requests
    except Exception as e:
        startup.error_box("Dependency Error", f"Failed to install requests: {e}", "pip install requests")
        sys.exit(1)

def remove_readonly(func, path, _):
    """Clear the readonly bit and reattempt the removal"""
    os.chmod(path, stat.S_IWRITE)
    func(path)

def safe_remove(path):
    """Remove a file or folder, read-only ones on Windows too. Returns False (and prints why) when it's still there."""
    if not os.path.exists(path):
        return True

    is_dir = os.path.isdir(path)
    try:
        if is_dir:
            if sys.platform != "win32":
                shutil.rmtree(path)
            elif sys.version_info >= (3, 12):
                shutil.rmtree(path, onexc=remove_readonly)
            else:
                shutil.rmtree(path, onerror=remove_readonly)
        else:
            try:
                os.remove(path)
            except PermissionError:
                if sys.platform != "win32":
                    raise
                remove_readonly(os.remove, path, None)
        return True

    except PermissionError:
        print(f"Warning: Access Denied. Could not remove '{path}'.\nCheck permissions or if {'directory' if is_dir else 'file'} is in use.")
    except OSError as e:
        print(f"Warning: Could not remove '{path}': {e}")

    return False

def _read_requirements(path):
    """The requirement lines of a requirements file, without comments."""
    with open(path, "r") as f:
        lines = [line.strip() for line in f]
    return [line for line in lines if line and not line.startswith("#")]

def _requirement_name(spec):
    """Extract the bare package name from a requirements.txt line/spec."""
    for sep in ("==", ">=", "<=", "~=", "!="):
        spec = spec.split(sep)[0]
    return spec


# OCR-only: the bot boots fine without these (OCR just switches off) if they won't install.
OPTIONAL_PACKAGES = {"onnxruntime", "rapidocr"}


def _pip_install_one(package):
    """Install one requirement, retrying once for transient failures. Returns (ok, output_tail)."""
    cmd = _pip_command("install", package, "--no-cache-dir")
    tail = []
    for attempt in range(2):
        if attempt:
            time.sleep(3)  # give a transient lock a moment to clear before retrying
        try:
            result = subprocess.run(cmd, timeout=1200, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, env=_pip_env())
            if result.returncode == 0:
                return True, []
            tail = (result.stdout or "").strip().splitlines()[-15:]
        except Exception as e:
            tail = [str(e)]
    return False, tail


def _install_packages(packages, fail_title):
    """Install packages one by one; optional OCR packages degrade to a warning. Returns False only on an essential package."""
    for package in packages:
        ok, tail = _pip_install_one(package)
        if ok:
            continue
        if _requirement_name(package).lower() not in OPTIONAL_PACKAGES:
            startup.phase_fail(fail_title,
                               details=[f"Failed to install {package}:", *tail],
                               fix="pip install -r requirements.txt")
            return False
        startup.warn(f"Could not install {_requirement_name(package)} - screenshot reading (OCR) "
                     f"will be off. Everything else works. "
                     f"Set an External OCR Service under Bear Tracking to re-enable it.")
    return True

def cleanup_removed_packages(debug=False):
    """Uninstall packages that were in requirements.old but not in the new
    requirements.txt, then drop requirements.old. Called by the update flow
    after a successful pip install of the new requirements."""
    def names(path):
        return {_requirement_name(line).strip().lower() for line in _read_requirements(path)}

    try:
        # Never uninstall the build toolchain - removing setuptools wedged updates once.
        removed = names("requirements.old") - names("requirements.txt") - {"setuptools", "pip", "wheel"}
    except Exception:
        removed = set()  # one of the files is missing or unreadable

    if removed:
        print(f"Found {len(removed)} packages to remove from requirements: {', '.join(removed)}")
        output = None if debug else subprocess.DEVNULL
        for package in removed:
            with contextlib.suppress(Exception):
                subprocess.check_call(_pip_command("uninstall", "-y", package), timeout=300, stdout=output, stderr=output)

    safe_remove("requirements.old")

# Configuration for multiple update sources
UPDATE_SOURCES = [
    {
        "name": "GitHub",
        "api_url": "https://api.github.com/repos/whiteout-project/bot/releases/latest",
    },
    {
        "name": "GitLab",
        "api_url": "https://gitlab.whiteout-bot.com/api/v4/projects/1/releases",
    }
]

def _parse_version(tag):
    """(major, minor, patch) for a vX.Y.Z tag, else None."""
    if not tag:
        return None
    try:
        parts = [int(n) for n in tag.strip().lstrip("vV").split(".")[:3]]
    except ValueError:
        return None
    parts += [0] * (3 - len(parts))
    return tuple(parts)

def _is_newer_version(candidate, current):
    """True if candidate is a strictly newer vX.Y.Z than current; unparseable -> True so odd tags aren't blocked."""
    c, cur = _parse_version(candidate), _parse_version(current)
    if c is None or cur is None:
        return True
    return c > cur

def _fetch_release(source, beta_mode):
    """Latest release of one update source, or None. Beta mode follows GitHub's main branch; GitLab only has releases."""
    if source['name'] == "GitLab":
        response = requests.get(source['api_url'], timeout=30)
        releases = response.json() if response.status_code == 200 else []
        if not releases:
            return None
        latest = releases[0]  # GitLab returns array, first is latest
        tag_name = latest['tag_name']
        return {
            "tag_name": tag_name,
            "body": latest.get("description", "No release notes available"),
            "download_url": f"https://gitlab.whiteout-bot.com/whiteout-project/bot/-/archive/{tag_name}/bot-{tag_name}.zip",
            "source": source['name']
        }

    repo_name = source['api_url'].split('/repos/')[1].split('/releases')[0]
    url = f"https://api.github.com/repos/{repo_name}/branches/main" if beta_mode else source['api_url']
    response = requests.get(url, timeout=30)
    if response.status_code != 200:
        return None
    data = response.json()
    if beta_mode:
        commit_sha = data['commit']['sha'][:7]
        return {
            "tag_name": f"beta-{commit_sha}",
            "body": f"Latest development version from main branch (commit: {commit_sha})",
            "download_url": f"https://github.com/{repo_name}/archive/refs/heads/main.zip",
            "source": f"{source['name']} (Beta)"
        }
    return {
        "tag_name": data["tag_name"],
        "body": data["body"],
        "download_url": f"https://github.com/{repo_name}/archive/refs/tags/{data['tag_name']}.zip",
        "source": source['name']
    }

def get_latest_release_info(beta_mode=False):
    """Latest release info from the first update source that answers."""
    for source in UPDATE_SOURCES:
        startup.phase_start(f"Checking for updates ({source['name']})")
        with contextlib.suppress(Exception):
            release = _fetch_release(source, beta_mode)
            if release:
                return release

    startup.phase_fail("Update check failed (all sources unreachable)")
    return None

def download_requirements_from_release(beta_mode=False):
    """
    Download requirements.txt file directly from the latest release or main branch if beta mode.
    """
    release_info = get_latest_release_info(beta_mode=beta_mode)
    if not release_info:
        return False

    tag = release_info["tag_name"]
    if "GitHub" in release_info["source"]:
        ref = "main" if beta_mode else f"refs/tags/{tag}"
        raw_url = f"https://raw.githubusercontent.com/whiteout-project/bot/{ref}/requirements.txt"
    else:
        ref = "main" if beta_mode else tag
        raw_url = f"https://gitlab.whiteout-bot.com/whiteout-project/bot/-/raw/{ref}/requirements.txt"

    try:
        response = requests.get(raw_url, timeout=30)
        if response.status_code != 200:
            return False
        with open("requirements.txt", "w") as f:
            f.write(response.text)
        return True
    except Exception:
        return False

# Packages whose import name isn't their requirements.txt name
IMPORT_NAMES = {
    "discord.py": "discord",
    "aiohttp-socks": "aiohttp_socks",
    "python-dotenv": "dotenv",
    "python-bidi": "bidi",
    "arabic-reshaper": "arabic_reshaper",
    "pillow": "PIL",
}

def check_and_install_requirements():
    """Check each requirement and install missing ones."""
    if not os.path.exists("requirements.txt"):
        return False

    missing_packages = []
    for requirement in _read_requirements("requirements.txt"):
        package_name = _requirement_name(requirement)
        try:
            __import__(IMPORT_NAMES.get(package_name.lower(), package_name))
        except ImportError:
            missing_packages.append(requirement)

    if missing_packages:
        startup.phase_start("Installing missing packages")
        if not _install_packages(missing_packages, "Dependencies failed"):
            return False

    startup.phase_ok("Dependencies satisfied")
    return True

def ensure_opencv_headless():
    """RapidOCR pulls in the full `opencv-python`, whose cv2 needs system GUI
    libs (libGL.so.1) that headless servers lack — which silently disables OCR.
    Swap to `opencv-python-headless`, which the bot's image processing uses fine
    and needs no system libs. No-op once only the headless build is present."""
    try:
        from importlib.metadata import distributions
        installed = {(d.metadata.get("Name") or "").lower().replace("_", "-")
                     for d in distributions()}
    except Exception:
        return
    if not ({"opencv-python", "opencv-contrib-python"} & installed):
        return  # already headless-only (or no opencv) — nothing to do
    startup.phase_start("Switching OpenCV to headless")
    try:
        subprocess.check_call(
            [sys.executable, "-m", "pip", "uninstall", "-y",
             "opencv-python", "opencv-contrib-python", "opencv-python-headless"],
            timeout=600, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        subprocess.check_call(_pip_command("install", "--no-cache-dir", "opencv-python-headless"), timeout=1200,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=_pip_env())
        startup.phase_ok("OpenCV set to headless")
    except Exception as e:
        startup.phase_fail(
            "OpenCV headless switch failed", details=[str(e)],
            fix="pip uninstall -y opencv-python opencv-contrib-python && pip install opencv-python-headless",
        )


def setup_dependencies(beta_mode=False):
    """Main function to set up all dependencies. Failures are shown on the console."""
    startup.phase_start("Checking dependencies")

    if not os.path.exists("requirements.txt") and not download_requirements_from_release(beta_mode=beta_mode):
        startup.phase_fail("Dependencies failed", details=["Could not download requirements.txt"], fix="Download the complete bot package from: https://github.com/whiteout-project/bot/releases")
    elif not check_and_install_requirements():
        startup.phase_fail("Dependencies failed", fix="pip install -r requirements.txt")
    else:
        ensure_opencv_headless()

setup_dependencies(beta_mode="--beta" in sys.argv)

try:
    from colorama import init
    import discord
except ImportError as e:
    startup.error_box("Import Failed", f"Import failed after dependency setup: {e}", "Restart the script or run: pip install -r requirements.txt")
    sys.exit(1)

import warnings
import aiohttp

def check_vcredist():
    """Warn when the Visual C++ Redistributable isn't installed on Windows."""
    if sys.platform != "win32":
        return

    import winreg
    arch = "x64" if sys.maxsize > 2**32 else "x86"
    # Registry key for VC++ 2015-2022 runtime
    key_path = f"SOFTWARE\\Microsoft\\VisualStudio\\14.0\\VC\\Runtimes\\{arch}"
    try:
        winreg.CloseKey(winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path))
    except FileNotFoundError:
        startup.phase_fail(f"Visual C++ Redistributable ({arch}) not found",
            details=["Gift code redemption (captcha solver) will not work until this is installed."],
            fix=f"Download from: https://aka.ms/vc14/vc_redist.{arch}.exe")
    except Exception:
        pass  # If we can't check, we hope it's fine

check_vcredist()

warnings.filterwarnings("ignore", category=DeprecationWarning)

init(autoreset=True)

try:
    import ssl
    import certifi

    def _create_ssl_context_with_certifi():
        return ssl.create_default_context(cafile=certifi.where())

    # Leave it alone when it's already patched elsewhere
    if getattr(ssl, "_create_default_https_context", None) in (None, ssl.create_default_context):
        ssl._create_default_https_context = _create_ssl_context_with_certifi
except Exception:
    pass  # Certifi not found or SSL patch error: continue, SSL verification might fail

def unwrap_markdown_gift_codes(conn):
    """Store gift codes saved with chat markdown (`CODE`) bare; the API answers those with
    Sign Error forever. Returns how many rows were fixed. Their attempts held no real results."""
    wrapped = [row[0] for row in conn.execute("SELECT giftcode FROM gift_codes")
               if any(mark in row[0] for mark in "`*_")]
    # The gift cog adds validation_status after this runs; on a pre-cog DB a missing status already means pending.
    has_status = "validation_status" in {row[1] for row in conn.execute("PRAGMA table_info(gift_codes)")}
    rename = ("UPDATE gift_codes SET giftcode = ?, validation_status = 'pending' WHERE giftcode = ?"
              if has_status else "UPDATE gift_codes SET giftcode = ? WHERE giftcode = ?")
    for code in wrapped:
        clean = code.replace("`", "").replace("*", "").replace("_", "").strip()
        conn.execute("DELETE FROM user_giftcodes WHERE giftcode = ?", (code,))
        clean_exists = conn.execute("SELECT 1 FROM gift_codes WHERE giftcode = ?", (clean,)).fetchone()
        if clean.isalnum() and clean.isascii() and not clean_exists:
            conn.execute(rename, (clean, code))
        else:
            conn.execute("DELETE FROM gift_codes WHERE giftcode = ?", (code,))
    return len(wrapped)

def add_missing_column(conn, table, column, definition):
    """Upgrade path for databases of older versions. Returns True when the column was added."""
    if column in {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}:
        return False
    conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
    return True


def raise_open_file_limit(floor=1024, target=4096):
    """Raise a too-low FD limit (macOS defaults to 256) so SQLite can't fail with 'unable to open database file'. No-op on Windows and on already-healthy limits (>=floor)."""
    try:
        import resource
    except ImportError:
        return  # Windows has no RLIMIT_NOFILE
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    except Exception:
        return
    if soft == resource.RLIM_INFINITY or soft >= floor:
        return  # already comfortable - don't touch healthy limits
    ceiling = target if hard == resource.RLIM_INFINITY else min(target, hard)
    new_soft = soft
    for candidate in (ceiling, 2048, 1024):
        if candidate <= soft:
            break
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (candidate, hard))
            new_soft = candidate
            break
        except (ValueError, OSError):
            continue
    if new_soft > soft:
        startup.info(f"Raised open-file limit {soft} -> {new_soft} (macOS default 256 is too low).")
    if new_soft < floor:
        startup.warn(
            f"Open-file limit is only {new_soft}, which can make the database "
            "intermittently unreadable. Start the bot from a terminal after: ulimit -n 4096"
        )


if __name__ == "__main__":
    # ── Proxy support (--proxy flag) ───────────────────────────────────────────
    # Pass --proxy <url> to route all game API traffic through a proxy server.
    # Example: python main.py --proxy http://192.168.1.10:18080
    # If --proxy is passed without a URL, defaults to http://localhost:18080.
    # This is required when running behind proxysolution-network.
    _proxy_url = None
    if "--proxy" in sys.argv:
        _proxy_idx = sys.argv.index("--proxy")
        _proxy_url = (
            sys.argv[_proxy_idx + 1]
            if _proxy_idx + 1 < len(sys.argv) and not sys.argv[_proxy_idx + 1].startswith("--")
            else "http://localhost:18080"
        )
        for _name in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            os.environ.setdefault(_name, _proxy_url)

    def installed_version(default: str) -> str:
        if not os.path.exists("version"):
            return default
        with open("version", "r") as f:
            return f.read().strip()

    # Display startup header
    _flags = [flag for flag in ('--autoupdate', '--no-update', '--no-venv', '--no-dm', '--repair',
                                '--break-system-packages') if flag in sys.argv]
    if _proxy_url:
        _flags.append('--proxy')
    startup.header(installed_version("unknown"), f"{sys.version_info.major}.{sys.version_info.minor}", _flags or None)
    if _proxy_url:
        startup.info(f"Routing player traffic through proxy: {_proxy_url}")

    # Check for mutually exclusive flags
    active_flags = [flag for flag in ("--autoupdate", "--no-update", "--repair") if flag in sys.argv]
    if len(active_flags) > 1:
        startup.error_box(
            "Invalid Arguments",
            f"{' and '.join(active_flags)} flags are mutually exclusive.\n"
            "--autoupdate: automatically install updates without prompting\n"
            "--no-update: skip all update checks\n"
            "--repair: force reinstall/repair missing or corrupted files"
        )
        sys.exit(1)

    def install_packages(requirements_txt_path: str, debug: bool = False) -> bool:
        """Install packages from requirements.txt file using pip install -r."""
        output = None if debug else subprocess.DEVNULL
        try:
            subprocess.check_call(_pip_command("install", "-r", requirements_txt_path, "--no-cache-dir"),
                                  timeout=1200, stdout=output, stderr=output, env=_pip_env())
            return True
        except Exception:
            pass  # fall through to the per-package retry below

        # Retry each package alone so one locked/unbuildable OCR dep doesn't sink the update.
        startup.warn("Some requirements didn't install in one pass - retrying them individually.")
        try:
            packages = _read_requirements(requirements_txt_path)
        except OSError as e:
            startup.phase_fail("Update failed", details=[f"Could not read requirements: {e}"],
                               fix="pip install -r requirements.txt")
            return False
        return _install_packages(packages, "Update failed")

    def wants_update(repair_mode: bool) -> bool:
        """Whether to install the update that was found. Asks on an interactive terminal."""
        if is_container() or repair_mode or "--autoupdate" in sys.argv:
            return True
        if not sys.stdin or not sys.stdin.isatty():
            # Headless host: input() would raise EOFError and crash-loop startup while an update is pending.
            startup.phase_fail(
                "Update skipped",
                details=["Non-interactive terminal - run with --autoupdate to install updates automatically"],
            )
            return False
        print("  Note: If your terminal is not interactive, you can use the --autoupdate argument to skip this prompt.")
        return input("  Do you want to update? (y/n): ").strip().lower() == "y"

    def back_up_before_update():
        """Keeps requirements.txt (to find removed packages later) and the databases. Goes on when that fails."""
        with contextlib.suppress(Exception):
            shutil.copy2("requirements.txt", "requirements.old")

        if os.path.isdir("db"):
            db_bak_path = "db.bak"
            if os.path.isdir(db_bak_path) and not safe_remove(db_bak_path):
                db_bak_path = f"db.bak_{int(time.time())}"  # never upgrade without a fresh backup
            with contextlib.suppress(Exception):
                shutil.copytree("db", db_bak_path)

    def copy_update_files(update_dir: str):
        """Copies the new files over the bot, except main.py, the token, the version and the databases.
        Changed cogs are kept in cogs.bak."""
        for root, _, files in os.walk(update_dir):
            for file in files:
                src_path = os.path.join(root, file)
                rel_path = os.path.relpath(src_path, update_dir)
                top_folder = rel_path.replace("\\", "/").split("/")[0]
                if file in ("main.py", "bot_token.txt", "version") or top_folder == "db":
                    continue

                dst_path = os.path.join(".", rel_path)
                os.makedirs(os.path.dirname(dst_path), exist_ok=True)

                if top_folder == "cogs" and file.endswith(".py") and os.path.exists(dst_path):
                    with contextlib.suppress(Exception):
                        if not filecmp.cmp(src_path, dst_path, shallow=False):
                            backup_path = os.path.join("cogs.bak", os.path.relpath(dst_path, "cogs"))
                            os.makedirs(os.path.dirname(backup_path), exist_ok=True)
                            safe_remove(backup_path)
                            shutil.copy2(dst_path, backup_path)

                with contextlib.suppress(Exception):
                    shutil.copy2(src_path, dst_path)

    def install_update(release_info: dict):
        """Downloads and installs a release, then restarts the bot. Returns only when it failed."""
        latest_tag, source_name = release_info["tag_name"], release_info["source"]
        back_up_before_update()

        startup.phase_start(f"Downloading update from {source_name}")
        safe_remove("package.zip")
        try:
            download_resp = requests.get(release_info["download_url"], timeout=600)
        except Exception as e:
            # A network blip must skip this update attempt, not kill startup.
            startup.phase_fail("Update failed", details=[f"Download error: {e}"])
            return
        if download_resp.status_code != 200:
            startup.phase_fail("Update failed", details=[f"HTTP {download_resp.status_code} from {source_name}"])
            return

        with open("package.zip", "wb") as f:
            f.write(download_resp.content)

        if os.path.isdir("update") and not safe_remove("update"):
            startup.phase_fail("Update failed", details=["Could not remove previous update directory"])
            return

        try:
            shutil.unpack_archive("package.zip", "update", "zip")
        except Exception as e:
            startup.phase_fail("Update failed", details=[f"Failed to extract update package: {e}"])
            return

        safe_remove("package.zip")

        # GitHub/GitLab archives hold everything in one subdirectory
        update_dir = "update"
        extracted_items = os.listdir(update_dir)
        if len(extracted_items) == 1 and os.path.isdir(os.path.join(update_dir, extracted_items[0])):
            update_dir = os.path.join(update_dir, extracted_items[0])

        main_py_path = os.path.join(update_dir, "main.py")
        if os.path.exists(main_py_path):
            safe_remove("main.py.bak")
            try:
                if os.path.exists("main.py"):
                    os.rename("main.py", "main.py.bak")
            except Exception:
                # If backup fails, just remove the current file
                safe_remove("main.py")

            try:
                shutil.copy2(main_py_path, "main.py")
            except Exception as e:
                startup.phase_fail("Update failed", details=[f"Could not install new main.py: {e}"])
                return

        requirements_path = os.path.join(update_dir, "requirements.txt")
        if os.path.exists(requirements_path):
            debug = "--verbose" in sys.argv or "--debug" in sys.argv
            if not install_packages(requirements_path, debug=debug):
                return  # install_packages already reported pip's real error

            with contextlib.suppress(Exception):
                safe_remove("requirements.txt")
                shutil.copy2(requirements_path, "requirements.txt")
            cleanup_removed_packages(debug=debug)
            safe_remove(requirements_path)

        copy_update_files(update_dir)
        safe_remove("update")

        with open("version", "w") as f:
            f.write(latest_tag)

        startup.phase_ok(f"Update completed ({latest_tag} from {source_name})")
        restart_process()

    def check_and_update_files():
        beta_mode = "--beta" in sys.argv
        repair_mode = "--repair" in sys.argv
        current_version = installed_version("v0.0.0")
        # Auto-detect beta installs (version starts with "beta-") so --repair stays on the same channel.
        if repair_mode and not beta_mode and current_version.startswith("beta-"):
            beta_mode = True
            print("  Repair detected a beta install — repairing from the main branch instead of the latest release.")
        release_info = get_latest_release_info(beta_mode=beta_mode)
        if not release_info:
            startup.phase_fail("Update check failed", details=["Could not fetch release info from any source"])
            return

        latest_tag = release_info["tag_name"]
        source_name = release_info["source"]

        if repair_mode:
            print(f"  Repair mode: Forcing reinstall from {latest_tag}")
            print(f"  Repairing installation using: {latest_tag} (from {source_name})")
            print("  This will overwrite existing files and restore any missing components.")
        elif current_version == latest_tag:
            startup.up_to_date(current_version, source_name)
            return
        elif not beta_mode and not _is_newer_version(latest_tag, current_version):
            # A stale mirror (e.g. GitLab behind GitHub) must never downgrade us.
            startup.phase_ok(f"Ignored older {source_name} release {latest_tag}; staying on {current_version}")
            return
        else:
            startup.update_available(latest_tag, source_name)
            print(f"  Update Notes: {release_info['body']}")
        print()

        if wants_update(repair_mode):
            install_update(release_info)

    import asyncio
            
    # Handle update/repair logic (--repair is detected inside check_and_update_files)
    if "--no-update" in sys.argv:
        startup.phase_ok("Update check skipped")
    else:
        check_and_update_files()

    from discord.ext import commands
    import sqlite3
    import logging
    import logging.handlers

    def rotating_log(filename: str, log_format: str = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'):
        """A handler that writes to a file in log/, with one older file kept."""
        handler = logging.handlers.RotatingFileHandler(
            os.path.join('log', filename), maxBytes=2 * 1024 * 1024, backupCount=1, encoding='utf-8')
        handler.setFormatter(logging.Formatter(log_format))
        handler.setLevel(logging.INFO)
        return handler

    def setup_logging():
        """Configure centralized logging with category-based file handlers."""
        os.makedirs('log', exist_ok=True)

        # One file per logger name prefix
        handlers = {category: rotating_log(f'{category}.txt') for category in ('alliance', 'gift', 'notification', 'bot')}
        handlers['redemption'] = rotating_log('redemption.txt', '%(asctime)s - %(message)s')
        for category, handler in handlers.items():
            logger = logging.getLogger(category)
            logger.setLevel(logging.INFO)
            logger.propagate = False
            logger.addHandler(handler)

        # discord.py's view errors and "heartbeat blocked" warnings, otherwise only on the console
        discord_logger = logging.getLogger('discord')
        discord_logger.setLevel(logging.WARNING)
        discord_logger.addHandler(handlers['bot'])

        logging.getLogger().setLevel(logging.ERROR)  # Only show errors on console

    setup_logging()

    # Silence tqdm progress bars (RapidOCR's model downloads emit them
    # straight to stderr, which logging can't intercept).
    os.environ.setdefault('TQDM_DISABLE', '1')

    # Route RapidOCR / onnxruntime chatter to log/rapidocr.txt instead of
    # the console. Those libraries attach their own StreamHandlers at
    # import time, which bypass propagate/level on the parent logger;
    # we have to clear those handlers explicitly before attaching ours.
    rapidocr_handler = rotating_log('rapidocr.txt')
    for noisy_logger in ['RapidOCR', 'rapidocr', 'rapidocr.main', 'rapidocr.base',
                         'rapidocr.download_file', 'onnxruntime']:
        _noisy = logging.getLogger(noisy_logger)
        _noisy.handlers.clear()
        _noisy.setLevel(logging.INFO)
        _noisy.propagate = False
        _noisy.addHandler(rapidocr_handler)

    # Stdout filter: redirect tagged print() calls from cogs to log files
    class _ConsoleFilter:
        PATTERNS = ('[ERROR]', '[WARNING]', '[INFO]', '[SYNC]', '[ORPHAN CHECK]',
                    '[AUTO-DISABLE]', '[MONITOR]', '[RapidOCR]')

        def __init__(self, original):
            self._original = original
            self._logger = logging.getLogger('bot')
            self._skip_newline = False

        def write(self, text):
            stripped = text.strip()
            if stripped.startswith(self.PATTERNS):
                self._logger.info(stripped)
                self._skip_newline = True  # print() writes its newline separately
            else:
                if not (self._skip_newline and text == '\n'):
                    self._original.write(text)
                self._skip_newline = False

        def flush(self):
            self._original.flush()

        def __getattr__(self, name):
            return getattr(self._original, name)

    sys.stdout = _ConsoleFilter(sys.stdout)

    class CustomBot(commands.Bot):
        no_dm: bool = False

        async def on_error(self, event_name, *args, **kwargs):
            if event_name == "on_interaction":
                error = sys.exc_info()[1]
                if isinstance(error, discord.NotFound) and error.code == 10062:
                    logging.getLogger("bot").warning("A click or command reached the bot too late for Discord to accept an answer.")
                    return

            await super().on_error(event_name, *args, **kwargs)

        async def on_command_error(self, ctx: commands.Context, error: commands.CommandError) -> None:
            if isinstance(error, discord.NotFound) and error.code == 10062:
                return
            await super().on_command_error(ctx, error)

    intents = discord.Intents.default()
    intents.message_content = True

    bot = CustomBot(command_prefix="/", intents=intents)
    bot.no_dm = '--no-dm' in sys.argv

    token_file = "bot_token.txt"
    if not os.path.exists(token_file):
        bot_token = input("Enter the bot token: ")
        with open(token_file, "w") as f:
            f.write(bot_token)
    else:
        with open(token_file, "r") as f:
            bot_token = f.read().strip()

    os.makedirs("db", exist_ok=True)

    databases = {
        "conn_alliance": "db/alliance.sqlite",
        "conn_giftcode": "db/giftcode.sqlite",
        "conn_changes": "db/changes.sqlite",
        "conn_users": "db/users.sqlite",
        "conn_settings": "db/settings.sqlite",
        "conn_id_channel": "db/id_channel.sqlite",
    }

    connections = {name: sqlite3.connect(path) for name, path in databases.items()}

    def create_tables():
        with connections["conn_changes"] as conn_changes:
            conn_changes.execute("""CREATE TABLE IF NOT EXISTS nickname_changes (
                id INTEGER PRIMARY KEY AUTOINCREMENT, 
                fid INTEGER, 
                old_nickname TEXT, 
                new_nickname TEXT, 
                change_date TEXT
            )""")
            
            conn_changes.execute("""CREATE TABLE IF NOT EXISTS furnace_changes (
                id INTEGER PRIMARY KEY AUTOINCREMENT, 
                fid INTEGER, 
                old_furnace_lv INTEGER, 
                new_furnace_lv INTEGER, 
                change_date TEXT
            )""")

        with connections["conn_settings"] as conn_settings:
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS botsettings (
                id INTEGER PRIMARY KEY,
                channelid INTEGER,
                giftcodestatus TEXT
            )""")

            conn_settings.execute("""CREATE TABLE IF NOT EXISTS bot_global_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT
            )""")

            conn_settings.execute("""CREATE TABLE IF NOT EXISTS admin (
                id INTEGER PRIMARY KEY,
                is_initial INTEGER
            )""")

            conn_settings.execute("""CREATE TABLE IF NOT EXISTS process_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                action TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'queued',
                priority INTEGER NOT NULL,
                alliance_id INTEGER,
                details TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                completed_at TEXT
            )""")
            conn_settings.execute("""CREATE INDEX IF NOT EXISTS idx_process_queue_status_priority
                ON process_queue(status, priority, id)""")

            conn_settings.execute("""CREATE TABLE IF NOT EXISTS ocr_channel_settings (
                channel_id INTEGER PRIMARY KEY,
                alliance_id INTEGER NOT NULL,
                post_info_message INTEGER DEFAULT 1,
                pin_info_message INTEGER DEFAULT 1,
                info_message_id INTEGER,
                auto_delete_screenshots INTEGER DEFAULT 1
            )""")
            add_missing_column(conn_settings, "ocr_channel_settings", "auto_delete_screenshots", "INTEGER DEFAULT 1")
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS ocr_channel_event_keywords (
                channel_id INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                keyword TEXT NOT NULL,
                PRIMARY KEY (channel_id, event_type, keyword)
            )""")
            conn_settings.execute("""CREATE INDEX IF NOT EXISTS idx_ocr_keywords_channel
                ON ocr_channel_event_keywords(channel_id)""")

            # Explicit "event enabled on this channel" registry, decoupled
            # from keywords so an admin can enable an event with zero keywords
            # and let the fingerprint regex classify it on its own.
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS ocr_channel_enabled_events (
                channel_id INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                PRIMARY KEY (channel_id, event_type)
            )""")
            conn_settings.execute("""CREATE INDEX IF NOT EXISTS idx_ocr_enabled_channel
                ON ocr_channel_enabled_events(channel_id)""")
            # One-time backfill: every (channel, event) that already has keywords
            # is now also marked explicitly enabled. Idempotent.
            conn_settings.execute("""INSERT OR IGNORE INTO ocr_channel_enabled_events
                (channel_id, event_type)
                SELECT DISTINCT channel_id, event_type FROM ocr_channel_event_keywords""")

            conn_settings.execute("""CREATE TABLE IF NOT EXISTS permission_audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                actor_id INTEGER NOT NULL,
                action TEXT NOT NULL,
                target_id INTEGER NOT NULL,
                before_state TEXT,
                after_state TEXT,
                timestamp TEXT NOT NULL
            )""")
            conn_settings.execute("""CREATE INDEX IF NOT EXISTS idx_permission_audit_timestamp
                ON permission_audit_log(timestamp DESC)""")

            # Role-based admin grants: a Discord role holding a tier, mirroring admin/adminserver.
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS admin_role (
                role_id     INTEGER PRIMARY KEY,
                guild_id    INTEGER,
                is_initial  INTEGER NOT NULL DEFAULT 0
            )""")
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS adminserver_role (
                role_id      INTEGER NOT NULL,
                alliances_id INTEGER NOT NULL,
                PRIMARY KEY (role_id, alliances_id)
            )""")

            # Per-alliance opt-in channel summary posted after each redemption.
            # No row = disabled (default). Buckets choose what the summary lists.
            conn_settings.execute("""CREATE TABLE IF NOT EXISTS redemption_summary_settings (
                alliance_id INTEGER PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 0,
                show_success INTEGER NOT NULL DEFAULT 0,
                show_already INTEGER NOT NULL DEFAULT 0,
                show_failed INTEGER NOT NULL DEFAULT 1
            )""")

        with connections["conn_users"] as conn_users:
            conn_users.execute("""CREATE TABLE IF NOT EXISTS users (
                fid INTEGER PRIMARY KEY,
                nickname TEXT,
                furnace_lv INTEGER DEFAULT 0,
                kid INTEGER,
                stove_lv_content TEXT,
                alliance TEXT
            )""")
            _users_columns_to_add = [
                ("power",                   "INTEGER"),
                ("power_updated_at",        "TEXT"),
                ("combat_power",            "INTEGER"),
                ("combat_power_updated_at", "TEXT"),
                ("discord_id",              "INTEGER"),
                ("discord_server_id",       "INTEGER"),
                ("discord_id_updated_at",   "TEXT"),
                ("state_mismatch_at",       "TEXT"),
                ("kingdom_scan_next",       "INTEGER"),
                ("kingdom_scan_done_at",    "TEXT"),
                ("avatar_url",              "TEXT"),
                ("api_synced_at",           "TEXT"),
                ("infantry_tier",           "INTEGER"),
                ("lancer_tier",             "INTEGER"),
                ("marksman_tier",           "INTEGER"),
            ]
            for _col, _typ in _users_columns_to_add:
                add_missing_column(conn_users, "users", _col, _typ)
            conn_users.execute(
                "CREATE INDEX IF NOT EXISTS idx_users_discord_id ON users(discord_id)"
            )

        with connections["conn_giftcode"] as conn_giftcode:
            conn_giftcode.execute("""CREATE TABLE IF NOT EXISTS gift_codes (
                giftcode TEXT PRIMARY KEY, 
                date TEXT
            )""")
            
            conn_giftcode.execute("""CREATE TABLE IF NOT EXISTS user_giftcodes (
                fid INTEGER,
                giftcode TEXT,
                status TEXT,
                last_attempt_at TEXT,
                PRIMARY KEY (fid, giftcode),
                FOREIGN KEY (giftcode) REFERENCES gift_codes (giftcode)
            )""")
            # Upgrade path: per-account attempt timestamp for the redeem-results viewer.
            add_missing_column(conn_giftcode, "user_giftcodes", "last_attempt_at", "TEXT")
            fixed_codes = unwrap_markdown_gift_codes(conn_giftcode)
            if fixed_codes:
                logging.getLogger('bot').info(f"Stored {fixed_codes} markdown-wrapped gift code(s) without the markdown")

        with connections["conn_id_channel"] as conn_id_channel:
            conn_id_channel.execute("""CREATE TABLE IF NOT EXISTS id_channels (
                guild_id INTEGER,
                alliance_id INTEGER,
                channel_id INTEGER,
                created_at TEXT,
                created_by INTEGER,
                UNIQUE(guild_id, channel_id)
            )""")
            # Tracks the standing info message so it can be edited instead of reposted.
            add_missing_column(conn_id_channel, "id_channels", "info_message_id", "INTEGER")

        with connections["conn_alliance"] as conn_alliance:
            conn_alliance.execute("""CREATE TABLE IF NOT EXISTS alliancesettings (
                alliance_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                interval INTEGER
            )""")

            # Per-alliance toggle: auto-remove a member detected (at gift redemption)
            # to have left this single-state alliance's state. Off by default.
            add_missing_column(conn_alliance, "alliancesettings", "auto_remove_on_transfer", "INTEGER DEFAULT 0")

            # Per-alliance ID channel info message: post it, and pin it. Posting is
            # off by default so an update never writes into an existing channel.
            add_missing_column(conn_alliance, "alliancesettings", "id_post_info_message", "INTEGER DEFAULT 0")
            add_missing_column(conn_alliance, "alliancesettings", "id_pin_info_message", "INTEGER DEFAULT 1")

            # Per-alliance gate for who can upload screenshots in the
            # Screenshot Upload channels (0 = anyone, 1 = bot admins only).
            add_missing_column(conn_alliance, "alliancesettings", "ocr_upload_admin_only", "INTEGER DEFAULT 0")

            # Who may edit an uploaded screenshot review: 'uploader', 'admins' or 'anyone'.
            for _col in ("ocr_review_editors", "bear_review_editors"):
                add_missing_column(conn_alliance, "alliancesettings", _col, "TEXT DEFAULT 'uploader'")

            # Per-alliance toggle for @silent sync posts (0 = ring, 1 = no notification ping).
            add_missing_column(conn_alliance, "alliancesettings", "silent_notifications", "INTEGER DEFAULT 0")

            # Dedicated gift-redemption progress channel
            if add_missing_column(conn_alliance, "alliancesettings", "redemption_channel_id", "INTEGER"):
                conn_alliance.execute(
                    "UPDATE alliancesettings SET redemption_channel_id = channel_id"
                )

            _global_settings = connections["conn_settings"]
            _set_before = {row[0] for row in _global_settings.execute("SELECT setting_key FROM bot_global_settings")}

            # Sync Log is gone - inherit it as the redemption log, once only.
            if 'sync_log_migrated' not in _set_before:
                conn_alliance.execute(
                    "UPDATE alliancesettings SET redemption_channel_id = channel_id "
                    "WHERE redemption_channel_id IS NULL AND channel_id IS NOT NULL"
                )
                with _global_settings:
                    _global_settings.execute(
                        "INSERT OR REPLACE INTO bot_global_settings VALUES ('sync_log_migrated', '1')"
                    )

            # Fallback to giftcode channel for upgrades from v1.x which posted redemption progress there
            if 'redeem_channel_gift_fallback' not in _set_before:
                try:
                    _gift_channels = connections["conn_giftcode"].execute(
                        "SELECT alliance_id, channel_id FROM giftcode_channel WHERE channel_id IS NOT NULL"
                    ).fetchall()
                except sqlite3.OperationalError:
                    _gift_channels = []   # table absent on a fresh install
                conn_alliance.executemany(
                    "UPDATE alliancesettings SET redemption_channel_id = ? "
                    "WHERE alliance_id = ? AND redemption_channel_id IS NULL",
                    [(_cid, _aid) for _aid, _cid in _gift_channels],
                )
                with _global_settings:
                    _global_settings.execute(
                        "INSERT OR REPLACE INTO bot_global_settings VALUES ('redeem_channel_gift_fallback', '1')"
                    )

            conn_alliance.execute("""CREATE TABLE IF NOT EXISTS alliance_list (
                alliance_id INTEGER PRIMARY KEY,
                name TEXT,
                discord_server_id INTEGER,
                kid INTEGER
            )""")
            # Upgrade path: ensure discord_server_id exists before any cog queries it.
            add_missing_column(conn_alliance, "alliance_list", "discord_server_id", "INTEGER")
            # Upgrade path: per-alliance state lock. NULL = no restriction (legacy behaviour).
            add_missing_column(conn_alliance, "alliance_list", "kid", "INTEGER")
            # Upgrade path: multistate flag - members span many states, never auto-bind to one.
            add_missing_column(conn_alliance, "alliance_list", "multistate", "INTEGER DEFAULT 0")
            # Upgrade path: separate the deliberate state-lock from the (auto-bindable) home state.
            # Any alliance that already had a kid set was an intentional lock -> preserve it.
            if add_missing_column(conn_alliance, "alliance_list", "state_locked", "INTEGER DEFAULT 0"):
                conn_alliance.execute("UPDATE alliance_list SET state_locked = 1 WHERE kid IS NOT NULL")

    raise_open_file_limit()
    create_tables()
    startup.phase_ok("Database ready")

    async def load_cogs():
        cogs = ["pimp_my_bot", "process_queue", "onnx_lifecycle", "bot_main_menu", "alliance", "alliance_member_operations", "alliance_api_sync", "bot_operations", "alliance_logs", "bot_support", "bot_health", "gift_operations", "alliance_history", "alliance_w_command", "bot_startup", "notification_system", "notification_schedule", "alliance_id_channel", "alliance_channels", "bot_backup", "notification_templates", "notification_wizard", "attendance", "attendance_report", "attendance_ocr", "minister_schedule", "minister_menu", "minister_archive", "minister_post", "minister_leaders", "minister_sheet", "alliance_registration", "bear_track"]

        failed_cogs = []

        # Suppress all console output during cog loading to prevent
        # third-party libraries (RapidOCR, onnxruntime) from spamming.
        logging.disable(logging.INFO)
        with open(os.devnull, 'w') as devnull, \
                contextlib.redirect_stdout(devnull), contextlib.redirect_stderr(devnull):
            for cog in cogs:
                try:
                    await bot.load_extension(f"cogs.{cog}")
                except Exception as e:
                    failed_cogs.append((cog, str(e)))
        logging.disable(logging.NOTSET)

        total = len(cogs)
        loaded = total - len(failed_cogs)
        if failed_cogs:
            startup.phase_fail(
                f"{loaded}/{total} modules loaded",
                details=[f"{cog}: {error}" for cog, error in failed_cogs],
                fix="python main.py --repair"
            )
        else:
            startup.phase_ok(f"{loaded}/{total} modules loaded")

    async def check_gift_code_apis(timeout: aiohttp.ClientTimeout):
        """Shows whether the distribution and the redemption API answer."""
        # trust_env so HTTPS_PROXY is honored, matching the redemption path.
        async with aiohttp.ClientSession(timeout=timeout, trust_env=True) as session:
            startup.phase_start("Checking Gift Code Distribution API")
            headers = {'X-API-Key': 'super_secret_bot_token_nobody_will_ever_find'}
            url = "http://gift-code-api.whiteout-bot.com/giftcode_api.php"

            async def _probe_distribution():
                try:
                    async with session.get(url, headers=headers) as resp:
                        if resp.status < 500:
                            return "ok", None
                        return "error", f"HTTP {resp.status}"
                except TimeoutError:
                    return "error", "Timed out"
                except aiohttp.ClientError:
                    return "error", "Offline (connection failed)"

            # One retry so a single transient blip doesn't read as offline.
            state, detail = await _probe_distribution()
            if state != "ok":
                state, detail = await _probe_distribution()
            startup.api_status("Gift Code Distribution API", state, detail)

        try:
            startup.phase_start("Checking Gift Code Redemption API")
            health = bot.get_cog("BotHealth")
            if health is None:
                startup.api_status("Gift Code Redemption API", "error", "Health cog not loaded")
                return
            result = await health.check_wos_api_status()
            ok = result.get("status") in ("healthy", "warning")
            detail = result.get("message")   # "Online" is implied by "Connected to"
            startup.api_status("Gift Code Redemption API", "ok" if ok else "error",
                               None if detail == "Online" else detail)
        except Exception:
            startup.api_status("Gift Code Redemption API", "error", "Check failed")

    async def check_ocr_service(timeout: aiohttp.ClientTimeout):
        """Shows where screenshots are read."""
        from cogs.bear_track import remote_ocr_url, OCR_REMOTE_TOKEN
        ocr_url = remote_ocr_url()
        if not ocr_url:
            startup.phase_ok("Using local OCR")
            return
        startup.phase_start("Checking External OCR Service")
        try:
            async with aiohttp.ClientSession(timeout=timeout, trust_env=True) as session, \
                    session.get(f"{ocr_url}/health", headers={"X-API-Key": OCR_REMOTE_TOKEN}) as resp:
                ok = resp.status == 200
                detail = None if ok else f"HTTP {resp.status}"
            startup.api_status("External OCR Service", "ok" if ok else "error", detail)
        except Exception:
            startup.api_status("External OCR Service", "error", "Unreachable (using local OCR)")

    def show_summary():
        """Shows the number of servers, alliances and members, and the size of each alliance."""
        try:
            with sqlite3.connect('db/alliance.sqlite') as conn:
                alliances = conn.execute("SELECT alliance_id, name FROM alliance_list ORDER BY name").fetchall()
            with sqlite3.connect('db/users.sqlite') as conn:
                sizes = {str(aid): count for aid, count in
                         conn.execute("SELECT alliance, COUNT(*) FROM users GROUP BY alliance")}
            details = [(name, sizes.get(str(aid), 0)) for aid, name in alliances]
        except Exception:
            details, sizes = [], {}
        startup.summary(len(bot.guilds), len(details), sum(sizes.values()), details or None)

    @bot.event
    async def on_ready():
        try:
            startup.phase_ok(f"Connected to Discord as {bot.user}")
            # Sync once per process — on_ready re-fires on reconnect; commands are static.
            if not getattr(bot, '_commands_synced', False):
                startup.phase_start("Syncing slash commands with Discord")
                await bot.tree.sync()
                bot._commands_synced = True
                startup.phase_ok("Slash commands synced with Discord")

            with contextlib.suppress(Exception):
                timeout = aiohttp.ClientTimeout(total=5)
                await check_gift_code_apis(timeout)
                await check_ocr_service(timeout)

            show_summary()

            # Wait briefly for cog on_ready handlers to complete, then show DM status
            await asyncio.sleep(2)
            if bot.no_dm:
                startup.info("Startup DM skipped")
            elif getattr(bot, 'startup_dm_sent', False):
                startup.info("Startup DM sent to Global Admin")

            startup.ready()
        except Exception as e:
            logging.getLogger('bot').error(f"Error syncing commands: {e}")
            print(f"Error syncing commands: {e}")

    async def main():
        await load_cogs()

        startup.phase_start("Connecting to Discord")
        attempt = 0
        while True:
            attempt += 1
            retry_in = 30
            try:
                await bot.start(bot_token)
                break  # Clean exit if bot.start() returns normally

            except discord.LoginFailure:
                startup.error_box("Login Failed", "Invalid bot token.", "Check your bot_token.txt file.\nGuide: https://github.com/whiteout-project/bot/wiki/Creating-a-Discord-Application")
                break

            except discord.PrivilegedIntentsRequired:
                startup.error_box("Login Failed", "Privileged intents not enabled.", "Follow steps 5+ at:\nhttps://github.com/whiteout-project/bot/wiki/Creating-a-Discord-Application")
                break

            except discord.HTTPException as e:
                if e.status == 429:
                    reason, retry_in = "rate limited", 60
                elif e.status >= 500:
                    reason = f"server error (HTTP {e.status})"
                else:
                    reason = f"HTTP {e.status}"

            except discord.GatewayNotFound:
                reason = "gateway unavailable"

            except aiohttp.ClientConnectorError:
                reason = "connection failed"

            except OSError as e:
                if e.errno not in (-3, 11001):  # DNS errors (Linux/Windows)
                    raise
                reason = "DNS failed"

            startup.connection_retry(attempt, reason, retry_in)
            await asyncio.sleep(retry_in)

    def run_bot():
        import signal

        async def start_bot():
            """Start the bot with proper shutdown handling."""
            stop_event = asyncio.Event()

            def signal_handler():
                if is_container():
                    print("\n  Received shutdown signal. Shutting down gracefully...")
                else:
                    print(f"\n  {startup.shutdown()}")
                stop_event.set()

            loop = asyncio.get_running_loop()

            if sys.platform != "win32":
                for sig in (signal.SIGINT, signal.SIGTERM):
                    loop.add_signal_handler(sig, signal_handler)
            else:
                # Windows doesn't support add_signal_handler, use traditional signal
                signal.signal(signal.SIGINT, lambda signum, frame: signal_handler())

            # Run until the bot finishes or a shutdown signal arrives
            _, pending = await asyncio.wait(
                [asyncio.create_task(main()), asyncio.create_task(stop_event.wait())],
                return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            # Cancel background loops + the queue worker up front so shutdown
            # doesn't wait on idle ticks. Bypasses ProcessQueue's 30s reload-drain.
            try:
                from discord.ext import tasks as _tasks_mod
                loop_tasks = []
                for cog in list(bot.cogs.values()):
                    for attr in dir(cog):
                        try:
                            obj = getattr(cog, attr)
                        except Exception:
                            continue
                        if isinstance(obj, _tasks_mod.Loop):
                            obj.cancel()
                            t = obj.get_task()
                            if t is not None:
                                loop_tasks.append(t)
                pq = bot.get_cog("ProcessQueue")
                if pq is not None:
                    pq._shutting_down = True
                    pq._wake_event.set()
                    pqt = getattr(pq, "_processor_task", None)
                    if pqt is not None and not pqt.done():
                        pqt.cancel()
                        loop_tasks.append(pqt)
                if loop_tasks:
                    await asyncio.wait(loop_tasks, timeout=3.0)
            except Exception as e:
                print(f"  Background-task shutdown hiccup: {e}")

            # Properly close the bot and await completion
            if not bot.is_closed():
                await bot.close()

        with contextlib.suppress(KeyboardInterrupt):  # Already handled by signal handler
            asyncio.run(start_bot())

    run_bot()