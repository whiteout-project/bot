"""Importing main must leave the current process in place.

The arena-cap restart belongs to a real start of main.py. Importing the
module during pytest must not replace the process, or the suite's captured
output goes with it.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parent.parent
_SENTINEL = "IMPORT_MAIN_OK"


def test_importing_main_does_not_restart_the_process():
    env = os.environ.copy()
    env.pop("MALLOC_ARENA_MAX", None)
    script = f"import main\nprint({_SENTINEL!r}, flush=True)\n"
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=_REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert completed.returncode == 0, (
        f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    )
    assert _SENTINEL in completed.stdout
