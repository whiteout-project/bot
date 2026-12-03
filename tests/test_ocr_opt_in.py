"""Screenshot OCR stays out of the everyday run unless --ocr is set.

These checks launch one named screenshot file. They do not launch
`python -m pytest tests`: importing main on this branch restarts the
process and hides pytest's output.
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from conftest import _HERE, _SCREENSHOT_FILES, pytest_ignore_collect

_REPO = _HERE.parent
_COLLECTED = re.compile(r"(\d+) tests? collected")


class _Options:
    def __init__(self, ocr: bool, args: list[str]):
        self.ocr = ocr
        self.args = args

    def getoption(self, name, default=None):
        if name == "--ocr":
            return self.ocr
        raise AssertionError(name)


def _launch(args: list[str], tmp_path: Path) -> subprocess.CompletedProcess[str]:
    """Launch pytest on the given args. Never the tests directory."""
    paths = [arg for arg in args if not arg.startswith("-")]
    if paths == ["tests"] or paths == ["tests/"]:
        raise AssertionError("this check must not launch python -m pytest tests")
    hook = tmp_path / "hook"
    hook.mkdir()
    ready = tmp_path / "ready"
    opened = tmp_path / "opened"
    (hook / "sitecustomize.py").write_text(
        "import os\n"
        "import sys\n"
        "\n"
        "open(os.environ['OCR_OPT_IN_READY'], 'w').close()\n"
        "\n"
        "def _hook(event, args):\n"
        "    if event != 'open' or not args or isinstance(args[0], int):\n"
        "        return\n"
        "    text = str(args[0])\n"
        "    if text.lower().endswith('.png'):\n"
        "        with open(os.environ['OCR_OPT_IN_OPENED'], 'a', encoding='utf-8') as fh:\n"
        "            fh.write(text + '\\n')\n"
        "\n"
        "sys.addaudithook(_hook)\n",
        encoding="utf-8",
    )
    env = os.environ.copy()
    parts = [str(hook)]
    if env.get("PYTHONPATH"):
        parts.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(parts)
    env["OCR_OPT_IN_READY"] = str(ready)
    env["OCR_OPT_IN_OPENED"] = str(opened)
    return subprocess.run(
        [sys.executable, "-m", "pytest", *args],
        cwd=_REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )


def _output(proc: subprocess.CompletedProcess[str]) -> str:
    return proc.stdout + proc.stderr


def _assert_hook_saw_no_png(tmp_path: Path) -> None:
    assert (tmp_path / "ready").is_file(), "image audit hook did not load"
    opened = tmp_path / "opened"
    text = opened.read_text(encoding="utf-8") if opened.is_file() else ""
    assert text == "", text


def _assert_refused(proc: subprocess.CompletedProcess[str], tmp_path: Path) -> None:
    combined = _output(proc)
    assert proc.returncode != 0, combined
    assert "ERROR:" in combined, combined
    assert "--ocr" in combined, combined
    assert "test_fixture_extraction" not in combined, combined
    _assert_hook_saw_no_png(tmp_path)


@pytest.mark.parametrize("name", sorted(_SCREENSHOT_FILES))
def test_named_screenshot_file_without_ocr_fails(name, tmp_path):
    proc = _launch([f"tests/{name}"], tmp_path)
    _assert_refused(proc, tmp_path)


def test_named_node_without_ocr_fails(tmp_path):
    proc = _launch(
        ["tests/test_layer2_ocr.py::test_layer2_fixtures_present"],
        tmp_path,
    )
    _assert_refused(proc, tmp_path)


def test_named_screenshot_file_with_ocr_is_collected(tmp_path):
    proc = _launch(
        ["tests/test_layer2_ocr.py", "--ocr", "--collect-only"],
        tmp_path,
    )
    combined = _output(proc)
    assert proc.returncode == 0, combined
    assert "test_layer2_ocr.py" in combined, combined
    found = _COLLECTED.search(combined)
    assert found is not None and int(found.group(1)) > 0, combined
    _assert_hook_saw_no_png(tmp_path)


def test_directory_walk_ignores_screenshot_files_without_ocr():
    options = _Options(False, ["tests"])
    opted_in = _Options(True, ["tests"])
    for name in _SCREENSHOT_FILES:
        path = _HERE / name
        assert pytest_ignore_collect(path, options) is True
        assert pytest_ignore_collect(path, opted_in) is None


def test_ignore_collect_refuses_a_named_screenshot_file():
    options = _Options(False, ["tests/test_layer2_ocr.py"])
    with pytest.raises(pytest.UsageError, match="--ocr"):
        pytest_ignore_collect(_HERE / "test_layer2_ocr.py", options)
