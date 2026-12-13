#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/local_rust_pause_guard.py and the two entries that call it.

Every case builds its own environment, so the result does not depend on the
caller's CI, HOME, or FRAKTOR_LOCAL_RUST_PAUSE_FILE.

Usage:
    python3 scripts/local_rust_pause_guard_test.py
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
sys.path.insert(0, str(SCRIPTS_DIR))

import local_rust_pause_guard as guard  # noqa: E402

RECORDER = """#!/bin/sh
echo "$(basename "$0") $*" >> "$TRIPWIRE_LOG"
exit 0
"""

# Records each start of the fast gate selector, then runs the real python3, so a
# test can see whether an entry chose gates before its pause guard (#2495).
SELECTOR_RECORDER = """#!/bin/sh
case "$1" in
  *select_fast_gates.py) echo "python3 $*" >> "$SELECTOR_LOG" ;;
esac
exec {python3} "$@"
"""


def temp_dir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp())
    case.addCleanup(shutil.rmtree, path)
    return path


def write_pause(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def pause_json(active: object) -> str:
    return json.dumps({"active": active, "reason": "stub"})


def run_main(env: dict[str, str]) -> tuple[int, str]:
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr):
        code = guard.main(env)
    return code, stderr.getvalue()


class ExplicitPauseFileTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = temp_dir(self)
        self.home = self.tmp / "home"
        self.home.mkdir()

    def env(self, pause_file: Path, **extra: str) -> dict[str, str]:
        return {"HOME": str(self.home), guard.PAUSE_FILE_ENV: str(pause_file), **extra}

    def test_active_true_stops_with_reason_and_alternative(self) -> None:
        pause = write_pause(self.tmp / "pause.json", pause_json(True))
        code, err = run_main(self.env(pause))
        self.assertEqual(code, 1)
        self.assertIn("停止中", err)
        self.assertIn(str(pause), err)
        self.assertIn("uv run python3 scripts/check_src_hygiene.py", err)
        self.assertIn("rustfmt --check", err)

    def test_ci_variables_do_not_bypass_the_pause(self) -> None:
        pause = write_pause(self.tmp / "pause.json", pause_json(True))
        code, _ = run_main(self.env(pause, CI="true", GITHUB_ACTIONS="true"))
        self.assertEqual(code, 1)

    def test_active_false_proceeds_silently(self) -> None:
        pause = write_pause(self.tmp / "pause.json", pause_json(False))
        self.assertEqual(run_main(self.env(pause)), (0, ""))

    def test_explicit_file_wins_over_default_location(self) -> None:
        write_pause(self.home / ".orca/bots/a/state/rust-build-pause.json", pause_json(True))
        pause = write_pause(self.tmp / "pause.json", pause_json(False))
        self.assertEqual(run_main(self.env(pause))[0], 0)

    def test_unverifiable_file_stops(self) -> None:
        cases = {
            "missing": None,
            "not json": "{",
            "not an object": "[true]",
            "no active": json.dumps({"reason": "stub"}),
            "active not bool": pause_json("true"),
        }
        for name, content in cases.items():
            with self.subTest(name):
                pause = self.tmp / f"{name}.json"
                if content is not None:
                    write_pause(pause, content)
                code, err = run_main(self.env(pause))
                self.assertEqual(code, 1)
                self.assertIn("停止の状態を確かめられません", err)
                self.assertIn(str(pause), err)
                self.assertIn("scripts/check_src_hygiene.py", err)


class DefaultLocationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.home = temp_dir(self)

    def bot_file(self, bot: str) -> Path:
        return self.home / ".orca/bots" / bot / "state/rust-build-pause.json"

    def test_any_active_bot_stops(self) -> None:
        write_pause(self.bot_file("a"), pause_json(False))
        active = write_pause(self.bot_file("b"), pause_json(True))
        code, err = run_main({"HOME": str(self.home)})
        self.assertEqual(code, 1)
        self.assertIn(str(active), err)

    def test_no_pause_file_proceeds(self) -> None:
        self.assertEqual(run_main({"HOME": str(self.home)}), (0, ""))

    def test_unreadable_default_file_is_skipped(self) -> None:
        write_pause(self.bot_file("a"), "{")
        self.assertEqual(run_main({"HOME": str(self.home)}), (0, ""))

    def test_no_home_proceeds(self) -> None:
        self.assertEqual(run_main({}), (0, ""))


class EntryPointTest(unittest.TestCase):
    """Each entry stops before any stub starts while paused, and reaches a stub otherwise."""

    def setUp(self) -> None:
        self.tmp = temp_dir(self)
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        # uv is stubbed too, so fast gates without the guard finish quickly
        # instead of re-running this test.
        for tool in ("cargo", "node", "npm", "rustup", "uv"):
            recorder = self.bin / tool
            recorder.write_text(RECORDER, encoding="utf-8")
            recorder.chmod(0o755)
        python3 = self.bin / "python3"
        python3.write_text(SELECTOR_RECORDER.format(python3=shutil.which("python3")), encoding="utf-8")
        python3.chmod(0o755)
        self.log = self.tmp / "tripwire.log"
        self.selector_log = self.tmp / "selector.log"

    def run_entry(self, command: list[str], active: bool) -> subprocess.CompletedProcess[str]:
        pause = write_pause(self.tmp / "pause.json", pause_json(active))
        env = {
            "PATH": f"{self.bin}{os.pathsep}{os.environ.get('PATH', '')}",
            "HOME": str(self.tmp),
            "CI": "true",
            guard.PAUSE_FILE_ENV: str(pause),
            "TRIPWIRE_LOG": str(self.log),
            "SELECTOR_LOG": str(self.selector_log),
        }
        return subprocess.run(command, cwd=REPO_ROOT, env=env, capture_output=True, text=True, check=False, timeout=120)

    def started(self) -> str:
        return self.log.read_text(encoding="utf-8") if self.log.exists() else ""

    def selector_started(self) -> str:
        return self.selector_log.read_text(encoding="utf-8") if self.selector_log.exists() else ""

    def forget_starts(self) -> None:
        self.log.unlink(missing_ok=True)
        self.selector_log.unlink(missing_ok=True)

    def check_aislop_script(self) -> str:
        package = json.loads((REPO_ROOT / "package.json").read_text(encoding="utf-8"))
        return package["scripts"]["check:aislop"]

    def test_npm_check_aislop_stops_before_node(self) -> None:
        result = self.run_entry(["sh", "-c", self.check_aislop_script()], active=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("停止中", result.stderr)
        self.assertEqual(self.started(), "")

    def test_npm_check_aislop_proceeds_to_bootstrap_when_not_paused(self) -> None:
        result = self.run_entry(["sh", "-c", self.check_aislop_script()], active=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.started(), "node scripts/aislop-check-bootstrap.mjs check\n")

    def test_fast_gates_stop_before_any_gate(self) -> None:
        for command in (
            ["bash", "scripts/check_fast_gates.sh"],
            ["bash", "scripts/check_fast_gates.sh", "--skip-aislop"],
            ["bash", "scripts/check_pr.sh"],
        ):
            with self.subTest(command=command):
                self.forget_starts()
                result = self.run_entry(command, active=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("停止中", result.stderr)
                self.assertNotIn("==> [1/5]", result.stdout)
                self.assertEqual(self.started(), "")
                self.assertEqual(self.selector_started(), "")

    def test_negative_control_fast_gates_choosing_gates_before_the_guard(self) -> None:
        # The order before #2495: the selector ran first and, on a crates-only change
        # without PyYAML, started uv before the guard could stop it.
        guard_line = "python3 scripts/local_rust_pause_guard.py\n"
        select_line = 'gates="$(python3 scripts/select_fast_gates.py "$@")"\n'
        script = (REPO_ROOT / "scripts/check_fast_gates.sh").read_text(encoding="utf-8")
        self.assertIn(guard_line + select_line, script)
        scripts = self.tmp / "pre-fix/scripts"
        scripts.mkdir(parents=True)
        (scripts / "check_fast_gates.sh").write_text(
            script.replace(guard_line + select_line, select_line + guard_line), encoding="utf-8"
        )
        for name in (
            "select_fast_gates.py",
            "select_fast_gates_inputs.py",
            "select_fast_gates_git.py",
            "select_fast_gates_ledger.py",
            "local_rust_pause_guard.py",
        ):
            (scripts / name).symlink_to(SCRIPTS_DIR / name)
        result = self.run_entry(["bash", str(scripts / "check_fast_gates.sh")], active=True)
        self.assertIn("停止中", result.stderr)
        self.assertNotEqual(self.selector_started(), "")

    def test_fast_gates_reach_the_gates_when_not_paused(self) -> None:
        result = self.run_entry(["bash", "scripts/check_fast_gates.sh", "--all", "--skip-aislop"], active=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("==> [1/5]", result.stdout)
        self.assertTrue(self.started().startswith("uv run "), self.started())


if __name__ == "__main__":
    unittest.main()
