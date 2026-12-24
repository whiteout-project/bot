import subprocess
import sys
import os
import shutil
import stat
import contextlib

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
    if os.path.exists(staging):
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
                    os.makedirs(os.path.dirname(target) or staging, exist_ok=True)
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

def break_system_packages_arg() -> bool:
    return break_system_packages() and not should_skip_venv()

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
        env["TMPDIR"] = tmp   # POSIX
        env["TEMP"] = tmp     # Windows
        env["TMP"] = tmp
    except Exception:
        pass  # fall back to the default temp dir
    return env

def should_skip_venv() -> bool:
    """Check if venv should be skipped"""
    
    if ("--no-venv" in sys.argv) and (sys.platform.startswith("linux")) and (not is_container()) and (not is_ci_environment()) and (not break_system_packages()):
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
        venv_python_name = os.path.join(venv_path, "Scripts", "python.exe")
    else:
        venv_python_name = os.path.join(venv_path, "bin", "python")

    if not os.path.exists(venv_path):
        try:
            startup.phase_start("Setting up virtual environment")
            subprocess.check_call([sys.executable, "-m", "venv", venv_path], timeout=300)

            # 3.12+ venvs seed only pip; source builds need setuptools.
            try:
                subprocess.run([venv_python_name, "-m", "pip", "install", "--upgrade",
                                "setuptools", "wheel"], timeout=300,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except Exception:
                pass

            if sys.platform == "win32":
                startup.venv_instructions(venv_python_name, sys.platform)
                sys.exit(0)
            else: # For non-Windows, try to relaunch automatically
                startup.venv_instructions(venv_python_name, sys.platform)
                venv_python_executable = os.path.join(venv_path, "bin", "python")
                os.execv(venv_python_executable, [venv_python_executable] + sys.argv)

        except Exception as e:
            startup.error_box("Virtual Environment Failed", str(e), "python -m venv bot_venv")
            sys.exit(1)
    else: # Venv exists
        if sys.platform == "win32":
            startup.venv_exists_instructions(venv_python_name, sys.platform)
            sys.exit(0)
        elif '--no-venv' in sys.argv:
            pass  # Silent, not important
        else: # For non-Windows, if venv exists but we're not in it, try to relaunch
            venv_python_executable = os.path.join(venv_path, "bin", "python")
            if os.path.exists(venv_python_executable):
                os.execv(venv_python_executable, [venv_python_executable] + sys.argv)
            else:
                startup.error_box("Virtual Environment Corrupted", "Please delete bot_venv and run again.")
                sys.exit(1)

try: # Import or install requests so we can get the requirements
    import requests
except ImportError:
    try:
        cmd = [sys.executable, "-m", "pip", "install", "requests"]

        if break_system_packages_arg():
            cmd.append("--break-system-packages")

        subprocess.check_call(cmd, timeout=300, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        import requests
    except Exception as e:
        startup.error_box("Dependency Error", f"Failed to install requests: {e}", "pip install requests")
        sys.exit(1)

def remove_readonly(func, path, _):
    """Clear the readonly bit and reattempt the removal"""
    os.chmod(path, stat.S_IWRITE)
    func(path)

def safe_remove(path, is_dir=None):
    """
    Safely remove a file or directory.
    Clear the read-only bit on Windows.
    
    Args:
        path: Path to file or directory to remove
        is_dir: True for directory, False for file, None to auto-detect
        
    Returns:
        bool: True if successfully removed, False otherwise
    """
    if not os.path.exists(path):
        return True  # Already gone, consider it success
    
    if is_dir is None: # Auto-detect type if not specified
        is_dir = os.path.isdir(path)
    
    try:
        if is_dir:
            if sys.platform == "win32":
                if sys.version_info >= (3, 12): # check if python version >= 3.12 for onexc support
                    shutil.rmtree(path, onexc=remove_readonly)
                else:
                    shutil.rmtree(path, onerror=remove_readonly)
            else:
                shutil.rmtree(path)
        else:
            try:
                os.remove(path)
            except PermissionError:
                if sys.platform == "win32":
                    os.chmod(path, stat.S_IWRITE)
                    os.remove(path)
                else:
                    raise  # Re-raise on non-Windows platforms
        
        return True
        
    except PermissionError:
        print(f"Warning: Access Denied. Could not remove '{path}'.\nCheck permissions or if {'directory' if is_dir else 'file'} is in use.")
    except OSError as e:
        print(f"Warning: Could not remove '{path}': {e}")
    
    return False

def _requirement_name(spec):
    """Extract the bare package name from a requirements.txt line/spec."""
    for sep in ("==", ">=", "<=", "~=", "!="):
        spec = spec.split(sep)[0]
    return spec


# OCR-only: the bot boots fine without these (OCR just switches off) if they won't install.
OPTIONAL_PACKAGES = {"onnxruntime", "rapidocr"}


def _pip_install_one(package, *, retries=1):
    """Install one requirement, retrying once for transient failures. Returns (ok, output_tail)."""
    import time
    cmd = [sys.executable, "-m", "pip", "install", package, "--no-cache-dir"]
    if break_system_packages_arg():
        cmd.append("--break-system-packages")
    tail = []
    for attempt in range(retries + 1):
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


def _install_requirements_individually(requirements_txt_path):
    """Per-package fallback after a batch failure; optional OCR packages degrade to a warning. Returns False only on an essential package."""
    try:
        with open(requirements_txt_path, "r") as f:
            packages = [ln.strip() for ln in f
                        if ln.strip() and not ln.strip().startswith("#")]
    except OSError as e:
        startup.phase_fail("Update failed", details=[f"Could not read requirements: {e}"],
                           fix="pip install -r requirements.txt")
        return False

    for package in packages:
        ok, tail = _pip_install_one(package)
        if ok:
            continue
        if _requirement_name(package).lower() in OPTIONAL_PACKAGES:
            startup.warn(f"Could not install {_requirement_name(package)} - screenshot reading (OCR) "
                         f"will be off. Everything else works. "
                         f"Set an External OCR Service under Bear Tracking to re-enable it.")
            continue
        startup.phase_fail("Update failed",
                           details=[f"Failed to install {package}:", *tail],
                           fix="pip install -r requirements.txt")
        return False
    return True

def calculate_file_hash(filepath):
    """Calculate SHA256 hash of a file."""
    import hashlib
    if not os.path.exists(filepath):
        return None
    
    sha256_hash = hashlib.sha256()
    try:
        with open(filepath, "rb") as f:
            for byte_block in iter(lambda: f.read(4096), b""):
                sha256_hash.update(byte_block)
        return sha256_hash.hexdigest()
    except Exception:
        return None

def cleanup_removed_packages():
    """Uninstall packages that were in requirements.old but not in the new
    requirements.txt, then drop requirements.old. Called by the update flow
    after a successful pip install of the new requirements."""
    if not (os.path.exists("requirements.old") and os.path.exists("requirements.txt")):
        if os.path.exists("requirements.old"):
            safe_remove("requirements.old", is_dir=False)
        return

    def _read_pkgs(path):
        result = set()
        try:
            with open(path, "r") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#"):
                        result.add(_requirement_name(line).strip().lower())
        except Exception:
            pass
        return result

    # Never uninstall the build toolchain - removing setuptools wedged updates once.
    PROTECTED = {"setuptools", "pip", "wheel"}
    removed = _read_pkgs("requirements.old") - _read_pkgs("requirements.txt") - PROTECTED
    if removed:
        debug = "--verbose" in sys.argv or "--debug" in sys.argv
        print(f"Found {len(removed)} packages to remove from requirements: {', '.join(removed)}")
        for package in removed:
            cmd = [sys.executable, "-m", "pip", "uninstall", "-y", package]
            if break_system_packages_arg():
                cmd.append("--break-system-packages")
            try:
                if debug:
                    subprocess.check_call(cmd, timeout=300)
                else:
                    subprocess.check_call(cmd, timeout=300, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except Exception:
                pass

    safe_remove("requirements.old", is_dir=False)

# Configuration for multiple update sources
UPDATE_SOURCES = [
    {
        "name": "GitHub",
        "api_url": "https://api.github.com/repos/whiteout-project/bot/releases/latest",
        "primary": True
    },
    {
        "name": "GitLab",
        "api_url": "https://gitlab.whiteout-bot.com/api/v4/projects/1/releases",
        "project_id": 1,
        "primary": False
    }
    # Can add more sources here as needed
]

def _parse_version(tag):
    """(major, minor, patch) for a vX.Y.Z tag, else None."""
    if not tag:
        return None
    try:
        parts = [int(n) for n in tag.strip().lstrip("vV").split(".")[:3]]
    except ValueError:
        return None
    if not parts:
        return None
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)

def _is_newer_version(candidate, current):
    """True if candidate is a strictly newer vX.Y.Z than current; unparseable -> True so odd tags aren't blocked."""
    c, cur = _parse_version(candidate), _parse_version(current)
    if c is None or cur is None:
        return True
    return c > cur

def get_latest_release_info(beta_mode=False):
    """Try to get latest release info from multiple sources."""
    for source in UPDATE_SOURCES:
        try:
            startup.phase_start(f"Checking for updates ({source['name']})")
            
            if source['name'] == "GitHub":
                if beta_mode:
                    # Get latest commit from main branch
                    repo_name = source['api_url'].split('/repos/')[1].split('/releases')[0]
                    branch_url = f"https://api.github.com/repos/{repo_name}/branches/main"
                    response = requests.get(branch_url, timeout=30)
                    if response.status_code == 200:
                        data = response.json()
                        commit_sha = data['commit']['sha'][:7]  # Short SHA
                        return {
                            "tag_name": f"beta-{commit_sha}",
                            "body": f"Latest development version from main branch (commit: {commit_sha})",
                            "download_url": f"https://github.com/{repo_name}/archive/refs/heads/main.zip",
                            "source": f"{source['name']} (Beta)"
                        }
                else:
                    response = requests.get(source['api_url'], timeout=30)
                    if response.status_code == 200:
                        data = response.json()
                        # Use GitHub's automatic source archive
                        repo_name = source['api_url'].split('/repos/')[1].split('/releases')[0]
                        download_url = f"https://github.com/{repo_name}/archive/refs/tags/{data['tag_name']}.zip"
                        return {
                            "tag_name": data["tag_name"],
                            "body": data["body"],
                            "download_url": download_url,
                            "source": source['name']
                        }
                    
            elif source['name'] == "GitLab":
                response = requests.get(source['api_url'], timeout=30)
                if response.status_code == 200:
                    releases = response.json()
                    if releases:
                        latest = releases[0]  # GitLab returns array, first is latest
                        tag_name = latest['tag_name']
                        # Use GitLab's source archive
                        download_url = f"https://gitlab.whiteout-bot.com/whiteout-project/bot/-/archive/{tag_name}/bot-{tag_name}.zip"
                        return {
                            "tag_name": tag_name,
                            "body": latest.get("description", "No release notes available"),
                            "download_url": download_url,
                            "source": source['name']
                        }
            
            # Add handling for other sources here
            
        except requests.exceptions.RequestException:
            continue
        except Exception:
            continue

    startup.phase_fail("Update check failed (all sources unreachable)")
    return None

def download_requirements_from_release(beta_mode=False):
    """
    Download requirements.txt file directly from the latest release or main branch if beta mode.
    """
    if os.path.exists("requirements.txt"):
        return True
    
    # Get latest release info to find the tag
    release_info = get_latest_release_info(beta_mode=beta_mode)
    if not release_info:
        return False
    
    tag = release_info["tag_name"]
    source_name = release_info.get("source", "Unknown")
    
    # Build raw URL based on source and mode
    if source_name == "GitHub" or "GitHub" in source_name:
        if beta_mode:
            raw_url = "https://raw.githubusercontent.com/whiteout-project/bot/main/requirements.txt"
        else:
            raw_url = f"https://raw.githubusercontent.com/whiteout-project/bot/refs/tags/{tag}/requirements.txt"
    elif source_name == "GitLab":
        if beta_mode:
            raw_url = "https://gitlab.whiteout-bot.com/whiteout-project/bot/-/raw/main/requirements.txt"
        else:
            raw_url = f"https://gitlab.whiteout-bot.com/whiteout-project/bot/-/raw/{tag}/requirements.txt"
    else:
        return False

    try:
        response = requests.get(raw_url, timeout=30)

        if response.status_code == 200:
            with open("requirements.txt", "w") as f:
                f.write(response.text)
            return True
        else:
            return False

    except Exception:
        return False

def check_and_install_requirements():
    """Check each requirement and install missing ones."""
    if not os.path.exists("requirements.txt"):
        return False

    # Read requirements
    with open("requirements.txt", "r") as f:
        requirements = [line.strip() for line in f if line.strip() and not line.startswith("#")]
    
    missing_packages = []
    
    # Test each requirement
    for requirement in requirements:
        package_name = _requirement_name(requirement)

        try:
            if package_name == "discord.py":
                import discord
            elif package_name == "aiohttp-socks":
                import aiohttp_socks
            elif package_name == "python-dotenv":
                import dotenv
            elif package_name == "python-bidi":
                import bidi
            elif package_name == "arabic-reshaper":
                import arabic_reshaper
            elif package_name.lower() == "pillow":
                import PIL
            elif package_name.lower() == "numpy":
                import numpy
            else:
                __import__(package_name)

        except ImportError:
            missing_packages.append(requirement)

    if missing_packages: # Install missing packages
        startup.phase_start("Installing missing packages")
        for package in missing_packages:
            ok, tail = _pip_install_one(package)
            if ok:
                continue
            if _requirement_name(package).lower() in OPTIONAL_PACKAGES:
                startup.warn(f"Could not install {_requirement_name(package)} - screenshot reading (OCR) "
                             f"will be off. Everything else works. "
                             f"Set an External OCR Service under Bear Tracking to re-enable it.")
                continue
            startup.phase_fail("Dependencies failed",
                               details=[f"Failed to install {package}:", *tail],
                               fix="pip install -r requirements.txt")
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
        cmd = [sys.executable, "-m", "pip", "install", "--no-cache-dir", "opencv-python-headless"]
        if break_system_packages_arg():
            cmd.append("--break-system-packages")
        subprocess.check_call(cmd, timeout=1200, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=_pip_env())
        startup.phase_ok("OpenCV set to headless")
    except Exception as e:
        startup.phase_fail(
            "OpenCV headless switch failed", details=[str(e)],
            fix="pip uninstall -y opencv-python opencv-contrib-python && pip install opencv-python-headless",
        )


def setup_dependencies(beta_mode=False):
    """Main function to set up all dependencies."""
    startup.phase_start("Checking dependencies")

    if not os.path.exists("requirements.txt"):
        if not download_requirements_from_release(beta_mode=beta_mode):
            startup.phase_fail("Dependencies failed", details=["Could not download requirements.txt"], fix="Download the complete bot package from: https://github.com/whiteout-project/bot/releases")
            return False

    if not check_and_install_requirements():
        startup.phase_fail("Dependencies failed", fix="pip install -r requirements.txt")
        return False

    ensure_opencv_headless()
    return True

beta_mode = "--beta" in sys.argv
setup_dependencies(beta_mode=beta_mode)  # Warnings shown internally on failure

try:
    from colorama import init
    import discord
except ImportError as e:
    startup.error_box("Import Failed", f"Import failed after dependency setup: {e}", "Restart the script or run: pip install -r requirements.txt")
    sys.exit(1)

import warnings
import aiohttp

def check_vcredist():
    """Check if Visual C++ Redistributable is installed on Windows."""
    if sys.platform != "win32":
        return True  # Not applicable on non-Windows

    try:
        import winreg
        import struct

        # Determine Python architecture
        is_64bit = struct.calcsize("P") * 8 == 64
        arch = "x64" if is_64bit else "x86"

        # Registry key for VC++ 2015-2022 runtime
        key_path = f"SOFTWARE\\Microsoft\\VisualStudio\\14.0\\VC\\Runtimes\\{arch}"

        try:
            key = winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path)
            winreg.CloseKey(key)
            return True  # VC++ Redist is installed
        except FileNotFoundError:
            # VC++ Redist not found - show warning
            download_url = f"https://aka.ms/vc14/vc_redist.{arch}.exe"
            startup.phase_fail(f"Visual C++ Redistributable ({arch}) not found",
                details=["Gift code redemption (captcha solver) will not work until this is installed."],
                fix=f"Download from: {download_url}")
            return False

    except Exception:
        return True  # If we can't check, we hope it's fine

check_vcredist()

warnings.filterwarnings("ignore", category=DeprecationWarning)

init(autoreset=True)

try:
    import ssl
    import certifi

    def _create_ssl_context_with_certifi():
        return ssl.create_default_context(cafile=certifi.where())
    
    original_create_default_https_context = getattr(ssl, "_create_default_https_context", None)

    if original_create_default_https_context is None or \
       original_create_default_https_context is ssl.create_default_context:
        ssl._create_default_https_context = _create_ssl_context_with_certifi
    # else: already patched elsewhere, leave it alone
except ImportError:
    pass  # Certifi not found, SSL verification might fail
except Exception:
    pass  # SSL patch error, continue anyway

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
        os.environ.setdefault("HTTP_PROXY",  _proxy_url)
        os.environ.setdefault("HTTPS_PROXY", _proxy_url)
        os.environ.setdefault("http_proxy",  _proxy_url)
        os.environ.setdefault("https_proxy", _proxy_url)

    # Display startup header
    _version = "unknown"
    if os.path.exists("version"):
        with open("version", "r") as f:
            _version = f.read().strip()
    _flags = []
    if '--autoupdate' in sys.argv: _flags.append('--autoupdate')
    if '--no-update' in sys.argv: _flags.append('--no-update')
    if '--no-venv' in sys.argv: _flags.append('--no-venv')
    if '--no-dm' in sys.argv: _flags.append('--no-dm')
    if '--repair' in sys.argv: _flags.append('--repair')
    if '--break-system-packages' in sys.argv: _flags.append('--break-system-packages')
    if _proxy_url: _flags.append('--proxy')
    startup.header(_version, f"{sys.version_info.major}.{sys.version_info.minor}", _flags or None)
    if _proxy_url:
        startup.info(f"Routing player traffic through proxy: {_proxy_url}")

    # Check for mutually exclusive flags
    mutually_exclusive_flags = ["--autoupdate", "--no-update", "--repair"]
    active_flags = [flag for flag in mutually_exclusive_flags if flag in sys.argv]
    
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
        full_command = [sys.executable, "-m", "pip", "install", "-r", requirements_txt_path, "--no-cache-dir"]

        if break_system_packages_arg():
            full_command.append("--break-system-packages")

        try:
            if debug:
                subprocess.check_call(full_command, timeout=1200, env=_pip_env())
                return True
            # Capture output so a failure shows pip's reason, not a bare exit code.
            result = subprocess.run(full_command, timeout=1200, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, env=_pip_env())
            if result.returncode == 0:
                return True
        except Exception:
            pass  # fall through to the per-package retry below

        # Retry each package alone so one locked/unbuildable OCR dep doesn't sink the update.
        startup.warn("Some requirements didn't install in one pass - retrying them individually.")
        return _install_requirements_individually(requirements_txt_path)

    async def check_and_update_files():
        beta_mode = "--beta" in sys.argv
        repair_mode = "--repair" in sys.argv
        # Auto-detect beta installs (version starts with "beta-") so --repair stays on the same channel.
        if repair_mode and not beta_mode and os.path.exists("version"):
            with open("version", "r") as f:
                if f.read().strip().startswith("beta-"):
                    beta_mode = True
                    print("  Repair detected a beta install — repairing from the main branch instead of the latest release.")
        release_info = get_latest_release_info(beta_mode=beta_mode)
        
        if release_info:
            latest_tag = release_info["tag_name"]
            source_name = release_info["source"]
            
            # Check current version
            if repair_mode:
                print(f"  Repair mode: Forcing reinstall from {latest_tag}")
                current_version = "repair-mode"  # Force update in repair mode
            elif os.path.exists("version"):
                with open("version", "r") as f:
                    current_version = f.read().strip()
            else:
                current_version = "v0.0.0"

            # Only move to a strictly newer release; beta/repair always proceed.
            # A stale mirror (e.g. GitLab behind GitHub) must never downgrade us.
            is_upgrade = repair_mode or beta_mode or _is_newer_version(latest_tag, current_version)

            if (current_version != latest_tag and is_upgrade) or repair_mode:
                if repair_mode:
                    print(f"  Repairing installation using: {latest_tag} (from {source_name})")
                    print("  This will overwrite existing files and restore any missing components.")
                else:
                    startup.update_available(latest_tag, source_name)
                    print(f"  Update Notes: {release_info['body']}")
                print()

                update = False

                if not is_container():
                    if "--autoupdate" in sys.argv or repair_mode:
                        update = True
                    elif not sys.stdin or not sys.stdin.isatty():
                        # Headless host: input() would raise EOFError and crash-loop startup while an update is pending.
                        startup.phase_fail(
                            "Update skipped",
                            details=["Non-interactive terminal - run with --autoupdate to install updates automatically"],
                        )
                        return
                    else:
                        print("  Note: If your terminal is not interactive, you can use the --autoupdate argument to skip this prompt.")
                        ask = input("  Do you want to update? (y/n): ").strip().lower()
                        update = ask == "y"
                else:
                    update = True
                    
                if update:
                    # Backup requirements.txt for dependency comparison
                    if os.path.exists("requirements.txt"):
                        try:
                            shutil.copy2("requirements.txt", "requirements.old")
                        except Exception:
                            pass  # Silent backup failure

                    if os.path.exists("db") and os.path.isdir("db"):
                        db_bak_path = "db.bak"
                        if os.path.exists(db_bak_path) and os.path.isdir(db_bak_path):
                            if not safe_remove(db_bak_path): # Create a timestamped backup to avoid upgrading without first having a backup
                                db_bak_path = f"db.bak_{int(datetime.now().timestamp())}"

                        try:
                            shutil.copytree("db", db_bak_path)
                        except Exception:
                            pass  # Database backup failed, continue anyway

                    download_url = release_info["download_url"]
                    if not download_url:
                        startup.phase_fail("Update failed", details=["No download URL available for this release"])
                        return

                    startup.phase_start(f"Downloading update from {source_name}")
                    safe_remove("package.zip")
                    try:
                        download_resp = requests.get(download_url, timeout=600)
                    except Exception as e:
                        # A network blip must skip this update attempt, not kill startup.
                        startup.phase_fail("Update failed", details=[f"Download error: {e}"])
                        return

                    if download_resp.status_code == 200:
                        with open("package.zip", "wb") as f:
                            f.write(download_resp.content)
                        
                        if os.path.exists("update") and os.path.isdir("update"):
                            if not safe_remove("update"):
                                startup.phase_fail("Update failed", details=["Could not remove previous update directory"])
                                return

                        try:
                            shutil.unpack_archive("package.zip", "update", "zip")
                        except Exception as e:
                            startup.phase_fail("Update failed", details=[f"Failed to extract update package: {e}"])
                            return
                            
                        safe_remove("package.zip")
                        
                        # Find the extracted directory (GitHub/GitLab archives create a subdirectory)
                        update_dir = "update"
                        extracted_items = os.listdir(update_dir)
                        if len(extracted_items) == 1 and os.path.isdir(os.path.join(update_dir, extracted_items[0])):
                            update_dir = os.path.join(update_dir, extracted_items[0])
                        
                        # Handle main.py update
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
                            success = install_packages(requirements_path, debug="--verbose" in sys.argv or "--debug" in sys.argv)

                            if success:
                                # Copy new requirements.txt to working directory before cleanup
                                try:
                                    if os.path.exists("requirements.txt"):
                                        safe_remove("requirements.txt", is_dir=False)
                                    shutil.copy2(requirements_path, "requirements.txt")
                                except Exception:
                                    pass  # Silent requirements.txt copy failure

                                # Now cleanup removed packages (comparing old vs new)
                                cleanup_removed_packages()
                            else:
                                # install_packages already reported pip's real error.
                                return
                            
                            # Remove the requirements.txt from update folder after copying
                            safe_remove(requirements_path)
                            
                        for root, _, files in os.walk(update_dir):
                            for file in files:
                                if file == "main.py":
                                    continue
                                    
                                src_path = os.path.join(root, file)
                                rel_path = os.path.relpath(src_path, update_dir)
                                dst_path = os.path.join(".", rel_path)
                                norm_path = dst_path.replace("\\", "/")

                                # Skip certain files that shouldn't be overwritten
                                if file in ["bot_token.txt", "version"] or norm_path.startswith("db/") or norm_path.startswith("./db/"):
                                    continue

                                os.makedirs(os.path.dirname(dst_path), exist_ok=True)

                                # Only backup cogs Python files (.py extension)
                                is_cogs_file = (norm_path.startswith("cogs/") or norm_path.startswith("./cogs/")) and file.endswith(".py")
                                
                                if is_cogs_file and os.path.exists(dst_path):
                                    # Calculate file hashes to check if backup is needed
                                    src_hash = calculate_file_hash(src_path)
                                    dst_hash = calculate_file_hash(dst_path)
                                    
                                    if src_hash != dst_hash:
                                        # Files are different, create backup
                                        cogs_bak_dir = "cogs.bak"
                                        os.makedirs(cogs_bak_dir, exist_ok=True)
                                        
                                        # Get relative path within cogs directory
                                        rel_path_in_cogs = os.path.relpath(dst_path, "cogs")
                                        backup_path = os.path.join(cogs_bak_dir, rel_path_in_cogs)
                                        
                                        # Create subdirectories in backup if needed
                                        os.makedirs(os.path.dirname(backup_path), exist_ok=True)
                                        
                                        try:
                                            # Remove old backup if exists
                                            if os.path.exists(backup_path):
                                                safe_remove(backup_path, is_dir=False)
                                            # Copy current file to backup
                                            shutil.copy2(dst_path, backup_path)
                                        except Exception:
                                            pass  # Silent backup failure

                                try:
                                    shutil.copy2(src_path, dst_path)
                                except Exception:
                                    pass  # Silent copy failure
                        
                        safe_remove("update")

                        with open("version", "w") as f:
                            f.write(latest_tag)

                        startup.phase_ok(f"Update completed ({latest_tag} from {source_name})")

                        restart_process()
                    else:
                        startup.phase_fail("Update failed", details=[f"HTTP {download_resp.status_code} from {source_name}"])
                        return
            else:
                if current_version != latest_tag and not is_upgrade:
                    startup.phase_ok(f"Ignored older {source_name} release {latest_tag}; staying on {current_version}")
                else:
                    startup.up_to_date(current_version, source_name)
        else:
            startup.phase_fail("Update check failed", details=["Could not fetch release info from any source"])
        
    import asyncio
    from datetime import datetime
            
    # Handle update/repair logic (--repair is detected inside check_and_update_files)
    if "--no-update" in sys.argv:
        startup.phase_ok("Update check skipped")
    else:
        asyncio.run(check_and_update_files())
            
    import discord
    from discord.ext import commands
    import sqlite3
    import logging
    import logging.handlers

    def setup_logging():
        """Configure centralized logging with category-based file handlers."""
        log_dir = 'log'
        os.makedirs(log_dir, exist_ok=True)

        # Common formatter
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        simple_formatter = logging.Formatter('%(asctime)s - %(message)s')

        # Category mappings: logger name prefix -> log file
        categories = {
            'alliance': 'alliance.txt',
            'gift': 'gift.txt',
            'redemption': 'redemption.txt',
            'notification': 'notification.txt',
            'bot': 'bot.txt',
        }

        # Create rotating file handlers for each category
        handlers = {}
        for category, filename in categories.items():
            handler = logging.handlers.RotatingFileHandler(
                os.path.join(log_dir, filename),
                maxBytes=2 * 1024 * 1024,  # 2MB
                backupCount=1,
                encoding='utf-8'
            )
            # Use simple formatter for redemption log
            if category == 'redemption':
                handler.setFormatter(simple_formatter)
            else:
                handler.setFormatter(formatter)
            handler.setLevel(logging.INFO)
            handlers[category] = handler

        # Configure loggers for each category
        for category, handler in handlers.items():
            logger = logging.getLogger(category)
            logger.setLevel(logging.INFO)
            logger.propagate = False
            if not logger.hasHandlers():
                logger.addHandler(handler)

        # discord.py's view errors and "heartbeat blocked" warnings, otherwise only on the console
        discord_logger = logging.getLogger('discord')
        discord_logger.setLevel(logging.WARNING)
        discord_logger.addHandler(handlers['bot'])

        # Configure root logger with console output only
        root_logger = logging.getLogger()
        root_logger.setLevel(logging.ERROR)  # Only show errors on console

    setup_logging()

    # Silence tqdm progress bars (RapidOCR's model downloads emit them
    # straight to stderr, which logging can't intercept).
    os.environ.setdefault('TQDM_DISABLE', '1')

    # Route RapidOCR / onnxruntime chatter to log/rapidocr.txt instead of
    # the console. Those libraries attach their own StreamHandlers at
    # import time, which bypass propagate/level on the parent logger;
    # we have to clear those handlers explicitly before attaching ours.
    rapidocr_log_path = os.path.join('log', 'rapidocr.txt')
    rapidocr_handler = logging.handlers.RotatingFileHandler(
        rapidocr_log_path, maxBytes=2 * 1024 * 1024, backupCount=1, encoding='utf-8',
    )
    rapidocr_handler.setFormatter(
        logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    )
    rapidocr_handler.setLevel(logging.INFO)
    for noisy_logger in ['RapidOCR', 'rapidocr', 'rapidocr.main', 'rapidocr.base',
                         'rapidocr.download_file', 'onnxruntime']:
        _noisy = logging.getLogger(noisy_logger)
        for h in list(_noisy.handlers):
            _noisy.removeHandler(h)
        _noisy.setLevel(logging.INFO)
        _noisy.propagate = False
        _noisy.addHandler(rapidocr_handler)

    # Stdout filter: redirect tagged print() calls from cogs to log files
    class _ConsoleFilter:
        PATTERNS = ['[ERROR]', '[WARNING]', '[INFO]', '[SYNC]', '[ORPHAN CHECK]',
                    '[AUTO-DISABLE]', '[MONITOR]', '[RapidOCR]']

        def __init__(self, original):
            self._original = original
            self._logger = logging.getLogger('bot')

        def write(self, text):
            stripped = text.strip()
            if stripped and any(stripped.startswith(p) for p in self.PATTERNS):
                self._logger.info(stripped)
            else:
                self._original.write(text)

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

    if not os.path.exists("db"):
        os.makedirs("db")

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
            try:
                conn_settings.execute("SELECT auto_delete_screenshots FROM ocr_channel_settings LIMIT 1")
            except sqlite3.OperationalError:
                conn_settings.execute(
                    "ALTER TABLE ocr_channel_settings ADD COLUMN auto_delete_screenshots INTEGER DEFAULT 1"
                )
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
                try:
                    conn_users.execute(f"SELECT {_col} FROM users LIMIT 1")
                except sqlite3.OperationalError:
                    conn_users.execute(f"ALTER TABLE users ADD COLUMN {_col} {_typ}")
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
            uc_cols = [row[1] for row in conn_giftcode.execute("PRAGMA table_info(user_giftcodes)").fetchall()]
            if "last_attempt_at" not in uc_cols:
                conn_giftcode.execute("ALTER TABLE user_giftcodes ADD COLUMN last_attempt_at TEXT")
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
            _idc_cols = {r[1] for r in conn_id_channel.execute("PRAGMA table_info(id_channels)")}
            if "info_message_id" not in _idc_cols:
                conn_id_channel.execute("ALTER TABLE id_channels ADD COLUMN info_message_id INTEGER")

        with connections["conn_alliance"] as conn_alliance:
            conn_alliance.execute("""CREATE TABLE IF NOT EXISTS alliancesettings (
                alliance_id INTEGER PRIMARY KEY,
                channel_id INTEGER,
                interval INTEGER
            )""")

            # Per-alliance toggle: auto-remove a member detected (at gift redemption)
            # to have left this single-state alliance's state. Off by default.
            try:
                conn_alliance.execute("SELECT auto_remove_on_transfer FROM alliancesettings LIMIT 1")
            except sqlite3.OperationalError:
                conn_alliance.execute(
                    "ALTER TABLE alliancesettings ADD COLUMN auto_remove_on_transfer INTEGER DEFAULT 0"
                )

            # Per-alliance ID channel info message: post it, and pin it. Posting is
            # off by default so an update never writes into an existing channel.
            for _col, _default in (("id_post_info_message", "0"), ("id_pin_info_message", "1")):
                try:
                    conn_alliance.execute(f"SELECT {_col} FROM alliancesettings LIMIT 1")
                except sqlite3.OperationalError:
                    conn_alliance.execute(
                        f"ALTER TABLE alliancesettings ADD COLUMN {_col} INTEGER DEFAULT {_default}"
                    )

            # Per-alliance gate for who can upload screenshots in the
            # Screenshot Upload channels (0 = anyone, 1 = bot admins only).
            try:
                conn_alliance.execute("SELECT ocr_upload_admin_only FROM alliancesettings LIMIT 1")
            except sqlite3.OperationalError:
                conn_alliance.execute(
                    "ALTER TABLE alliancesettings ADD COLUMN ocr_upload_admin_only INTEGER DEFAULT 0"
                )

            # Who may edit an uploaded screenshot review: 'uploader', 'admins' or 'anyone'.
            for _col in ("ocr_review_editors", "bear_review_editors"):
                try:
                    conn_alliance.execute(f"SELECT {_col} FROM alliancesettings LIMIT 1")
                except sqlite3.OperationalError:
                    conn_alliance.execute(
                        f"ALTER TABLE alliancesettings ADD COLUMN {_col} TEXT DEFAULT 'uploader'")

            # Per-alliance toggle for @silent sync posts (0 = ring, 1 = no notification ping).
            try:
                conn_alliance.execute("SELECT silent_notifications FROM alliancesettings LIMIT 1")
            except sqlite3.OperationalError:
                conn_alliance.execute(
                    "ALTER TABLE alliancesettings ADD COLUMN silent_notifications INTEGER DEFAULT 0"
                )

            # Dedicated gift-redemption progress channel
            try:
                conn_alliance.execute("SELECT redemption_channel_id FROM alliancesettings LIMIT 1")
            except sqlite3.OperationalError:
                conn_alliance.execute(
                    "ALTER TABLE alliancesettings ADD COLUMN redemption_channel_id INTEGER"
                )
                conn_alliance.execute(
                    "UPDATE alliancesettings SET redemption_channel_id = channel_id"
                )

            # Sync Log is gone - inherit it as the redemption log, once only.
            with connections["conn_settings"] as _cs:
                _cs.execute("""CREATE TABLE IF NOT EXISTS bot_global_settings (
                    setting_key TEXT PRIMARY KEY, setting_value TEXT)""")
                _done = _cs.execute(
                    "SELECT 1 FROM bot_global_settings WHERE setting_key = 'sync_log_migrated'"
                ).fetchone()
            if not _done:
                conn_alliance.execute(
                    "UPDATE alliancesettings SET redemption_channel_id = channel_id "
                    "WHERE redemption_channel_id IS NULL AND channel_id IS NOT NULL"
                )
                with connections["conn_settings"] as _cs:
                    _cs.execute(
                        "INSERT OR REPLACE INTO bot_global_settings VALUES ('sync_log_migrated', '1')"
                    )

            # Fallback to giftcode channel for upgrades from v1.x which posted redemption progress there
            with connections["conn_settings"] as _cs:
                _giftfb_done = _cs.execute(
                    "SELECT 1 FROM bot_global_settings WHERE setting_key = 'redeem_channel_gift_fallback'"
                ).fetchone()
            if not _giftfb_done:
                try:
                    _gift_channels = connections["conn_giftcode"].execute(
                        "SELECT alliance_id, channel_id FROM giftcode_channel WHERE channel_id IS NOT NULL"
                    ).fetchall()
                except sqlite3.OperationalError:
                    _gift_channels = []   # table absent on a fresh install
                for _aid, _cid in _gift_channels:
                    conn_alliance.execute(
                        "UPDATE alliancesettings SET redemption_channel_id = ? "
                        "WHERE alliance_id = ? AND redemption_channel_id IS NULL",
                        (_cid, _aid),
                    )
                with connections["conn_settings"] as _cs:
                    _cs.execute(
                        "INSERT OR REPLACE INTO bot_global_settings VALUES ('redeem_channel_gift_fallback', '1')"
                    )

            conn_alliance.execute("""CREATE TABLE IF NOT EXISTS alliance_list (
                alliance_id INTEGER PRIMARY KEY,
                name TEXT,
                discord_server_id INTEGER,
                kid INTEGER
            )""")
            # Upgrade path: ensure discord_server_id exists before any cog queries it.
            existing_cols = [row[1] for row in conn_alliance.execute("PRAGMA table_info(alliance_list)").fetchall()]
            if "discord_server_id" not in existing_cols:
                conn_alliance.execute("ALTER TABLE alliance_list ADD COLUMN discord_server_id INTEGER")
            # Upgrade path: per-alliance state lock. NULL = no restriction (legacy behaviour).
            if "kid" not in existing_cols:
                conn_alliance.execute("ALTER TABLE alliance_list ADD COLUMN kid INTEGER")
            # Upgrade path: multistate flag - members span many states, never auto-bind to one.
            if "multistate" not in existing_cols:
                conn_alliance.execute("ALTER TABLE alliance_list ADD COLUMN multistate INTEGER DEFAULT 0")
            # Upgrade path: separate the deliberate state-lock from the (auto-bindable) home state.
            # Any alliance that already had a kid set was an intentional lock -> preserve it.
            if "state_locked" not in existing_cols:
                conn_alliance.execute("ALTER TABLE alliance_list ADD COLUMN state_locked INTEGER DEFAULT 0")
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

            # API health checks
            try:
                import aiohttp as _aio
                # trust_env so HTTPS_PROXY is honored, matching the redemption path.
                timeout = _aio.ClientTimeout(total=5)
                async with _aio.ClientSession(timeout=timeout, trust_env=True) as session:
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
                        except _aio.ClientError:
                            return "error", "Offline (connection failed)"

                    # One retry so a single transient blip doesn't read as offline.
                    state, detail = await _probe_distribution()
                    if state != "ok":
                        state, detail = await _probe_distribution()
                    startup.api_status("Gift Code Distribution API", state, detail)

                try:
                    startup.phase_start("Checking Gift Code Redemption API")
                    health = bot.get_cog("BotHealth")
                    if health is not None:
                        result = await health.check_wos_api_status()
                        ok = result.get("status") in ("healthy", "warning")
                        detail = result.get("message")   # "Online" is implied by "Connected to"
                        startup.api_status("Gift Code Redemption API", "ok" if ok else "error",
                                           None if detail == "Online" else detail)
                    else:
                        startup.api_status("Gift Code Redemption API", "error", "Health cog not loaded")
                except Exception:
                    startup.api_status("Gift Code Redemption API", "error", "Check failed")

                # OCR status last, after both API checks, for a clean order.
                try:
                    from cogs.bear_track import remote_ocr_url, OCR_REMOTE_TOKEN
                    ocr_url = remote_ocr_url()
                    if not ocr_url:
                        startup.phase_ok("Using local OCR")
                    else:
                        startup.phase_start("Checking External OCR Service")
                        try:
                            async with _aio.ClientSession(timeout=timeout, trust_env=True) as ocr_session:
                                async with ocr_session.get(
                                    f"{ocr_url}/health",
                                    headers={"X-API-Key": OCR_REMOTE_TOKEN},
                                ) as resp:
                                    ok = resp.status == 200
                                    ocr_detail = None if ok else f"HTTP {resp.status}"
                            startup.api_status("External OCR Service", "ok" if ok else "error", ocr_detail)
                        except Exception:
                            startup.api_status("External OCR Service", "error", "Unreachable (using local OCR)")
                except Exception:
                    pass
            except Exception:
                pass

            # Summary with per-alliance breakdown
            alliance_details = []
            try:
                import sqlite3 as _sq
                with _sq.connect('db/alliance.sqlite') as _c:
                    alliances = _c.execute("SELECT alliance_id, name FROM alliance_list ORDER BY name").fetchall()
                    alliance_count = len(alliances)
                with _sq.connect('db/users.sqlite') as _c:
                    member_count = _c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
                    for aid, name in alliances:
                        count = _c.execute("SELECT COUNT(*) FROM users WHERE alliance = ?", (aid,)).fetchone()[0]
                        alliance_details.append((name, count))
            except Exception:
                alliance_count = 0
                member_count = 0

            startup.summary(len(bot.guilds), alliance_count, member_count, alliance_details or None)

            # Wait briefly for cog on_ready handlers to complete, then show DM status
            await asyncio.sleep(2)
            if getattr(bot, 'no_dm', False):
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
                    startup.connection_retry(attempt, "rate limited", 60)
                    await asyncio.sleep(60)
                elif e.status >= 500:
                    startup.connection_retry(attempt, f"server error (HTTP {e.status})", 30)
                    await asyncio.sleep(30)
                else:
                    startup.connection_retry(attempt, f"HTTP {e.status}", 30)
                    await asyncio.sleep(30)

            except discord.GatewayNotFound:
                startup.connection_retry(attempt, "gateway unavailable", 30)
                await asyncio.sleep(30)

            except (aiohttp.ClientConnectorDNSError, aiohttp.ClientConnectorError):
                startup.connection_retry(attempt, "connection failed", 30)
                await asyncio.sleep(30)

            except OSError as e:
                if e.errno in (-3, 11001):  # DNS errors (Linux/Windows)
                    startup.connection_retry(attempt, "DNS failed", 30)
                    await asyncio.sleep(30)
                else:
                    raise

    def run_bot():
        import signal

        async def start_bot():
            """Start the bot with proper shutdown handling."""
            stop_event = asyncio.Event()

            def signal_handler():
                if is_container():
                    print(f"\n  Received shutdown signal. Shutting down gracefully...")
                else:
                    print(f"\n  {startup.shutdown()}")
                stop_event.set()

            loop = asyncio.get_running_loop()

            # Register signal handlers
            if sys.platform != "win32":
                for sig in (signal.SIGINT, signal.SIGTERM):
                    loop.add_signal_handler(sig, signal_handler)
            else:
                # Windows doesn't support add_signal_handler, use traditional signal
                def win_handler(signum, frame):
                    signal_handler()
                signal.signal(signal.SIGINT, win_handler)

            # Start bot in background task
            bot_task = asyncio.create_task(main())

            # Wait for either bot to finish or shutdown signal
            shutdown_task = asyncio.create_task(stop_event.wait())
            done, pending = await asyncio.wait(
                [bot_task, shutdown_task],
                return_when=asyncio.FIRST_COMPLETED
            )

            # Cancel pending tasks
            for task in pending:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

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

        try:
            asyncio.run(start_bot())
        except KeyboardInterrupt:
            pass  # Already handled by signal handler

    run_bot()