#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Which fast gates scripts/check_pr.sh asks for when no Rust input changed (#1847).

aislop finds Python, JavaScript, and tools/syn-check/*.rs problems too, not only
workspace crate ones, so a non-Rust or syn-check change still runs it whenever
scripts/select_fast_gates.py selects it for the changed paths. #1710 passed
check_pr.sh with a Python file over aislop's size limit and failed in the PR's
CI: check_pr.sh asked the fast gates to skip aislop for every change without
Rust. The negative control runs both the pre-#1847 and current check_pr.sh
against the same oversized Python change.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import check_workflows_check_pr  # noqa: E402
from select_fast_gates import python_tests  # noqa: E402
from select_fast_gates_inputs import RUN_ELSEWHERE  # noqa: E402

CHECK_PR = Path(check_workflows_check_pr.CHECK_PR)
AISLOP_CLI = REPO / "node_modules" / "aislop" / "dist" / "cli.js"
FAST_GATES = "scripts/check_fast_gates.sh"
# The branch of the fast gates stage that check_pr.sh had before #1847.
SKIPPING = """elif [ -z "$scope" ] || [ "$scope" = syn-check ]; then
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh --skip-aislop
"""
CARGO_METADATA_STUB = '#!/bin/sh\nprintf \'{"workspace_root": "%s", "packages": []}\\n\' "$PWD"\n'
NPM_AISLOP_SHIM = """#!/usr/bin/env python3
import json, os, subprocess, sys

if sys.argv[1:] != ["run", "check:aislop"]:
    sys.exit(0)
result = subprocess.run(
    ["node", os.environ["AISLOP_TEST_CLI"], "scan", "--json"],
    env={**os.environ, "AISLOP_NO_TELEMETRY": "1", "AISLOP_NO_UPDATE_NOTIFIER": "1"},
    capture_output=True, text=True, check=False,
)
if not result.stdout.strip():
    sys.stderr.write(result.stderr)
    sys.exit(result.returncode or 1)
report = json.loads(result.stdout)
findings = [
    d for d in report.get("diagnostics", [])
    if d.get("severity") in {"error", "warning"}
]
for d in findings:
    print(f"{d['filePath']}:{d['line']}  {d['engine']}  {d['rule']}  {d['message']}", file=sys.stderr)
sys.exit(1 if findings else 0)
"""


def pre_1847_check_pr_text(check_pr: Path) -> str:
    text = check_pr.read_text(encoding="utf-8")
    stage = text.index('stage "fast gates"')
    branch = text.index("\nelse\n", stage) + 1
    return text[:branch] + SKIPPING + text[branch:]


def fast_gates_calls(check_pr: Path, scope: str) -> list[str]:
    _, ran = check_workflows_check_pr.check_pr_run(check_pr, scope=scope)
    return [line for line in ran if line.startswith(FAST_GATES)]


def run_check_pr_with_oversized_python(check_pr_text: str) -> subprocess.CompletedProcess[str]:
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        repo = root / "repo"
        repo.mkdir()
        bin_dir = root / "bin"
        bin_dir.mkdir()
        cargo_stub = bin_dir / "cargo"
        cargo_stub.write_text(CARGO_METADATA_STUB, encoding="utf-8")
        cargo_stub.chmod(0o755)
        uv_stub = bin_dir / "uv"
        uv_stub.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        uv_stub.chmod(0o755)
        npm_shim = bin_dir / "npm"
        npm_shim.write_text(NPM_AISLOP_SHIM, encoding="utf-8")
        npm_shim.chmod(0o755)
        rustup_stub = bin_dir / "rustup"
        rustup_stub.write_text("#!/bin/sh\necho thumbv7em-none-eabihf\n", encoding="utf-8")
        rustup_stub.chmod(0o755)
        pause_file = root / "pause.json"
        pause_file.write_text('{"active": false}', encoding="utf-8")

        (repo / "node_modules").mkdir()
        (repo / "pekko" / ".git").mkdir(parents=True)
        (repo / ".gitignore").write_text("/node_modules/\n/pekko/\n", encoding="utf-8")
        (repo / "docs" / "design").mkdir(parents=True)
        (repo / "docs" / "design" / "issue-206-file-origin.tsv").write_text("path\t走査範囲\n", encoding="utf-8")
        (repo / "scripts").mkdir()
        (repo / "crates" / "demo").mkdir(parents=True)
        (repo / "scripts" / "check_pr.sh").write_text(check_pr_text, encoding="utf-8")
        for name in (
            "check_fast_gates.sh",
            "syn_check.sh",
            "local_rust_pause_guard.py",
            "select_fast_gates.py",
            "select_fast_gates_inputs.py",
            "select_fast_gates_git.py",
            "select_fast_gates_ledger.py",
            "select_rust_scope.py",
            "select_check_pr_jobs.py",
        ):
            shutil.copy(SCRIPTS / name, repo / "scripts" / name)
        (repo / "scripts" / "select_formal_targets.py").write_text("print('{\"targets\": []}')\n", encoding="utf-8")
        for path in {*(test.path for test in python_tests(REPO)), *RUN_ELSEWHERE}:
            (repo / path).parent.mkdir(parents=True, exist_ok=True)
            (repo / path).write_text("", encoding="utf-8")

        env = {
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "HOME": temporary,
            "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"),
            "FRAKTOR_LOCAL_RUST_PAUSE_FILE": str(pause_file),
            "AISLOP_TEST_CLI": str(AISLOP_CLI),
            "GITHUB_ACTIONS": "",
        }
        git = ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
        subprocess.run([*git, "init", "-q", "-b", "main"], cwd=repo, env=env, check=True)
        subprocess.run([*git, "add", "-A"], cwd=repo, env=env, check=True)
        subprocess.run([*git, "commit", "-qm", "base"], cwd=repo, env=env, check=True)
        subprocess.run([*git, "update-ref", "refs/remotes/origin/main", "HEAD"], cwd=repo, env=env, check=True)
        subprocess.run([*git, "switch", "-qc", "topic"], cwd=repo, env=env, check=True)

        (repo / "scripts" / "oversized.py").write_text("x = 1\n" * 445, encoding="utf-8")
        subprocess.run([*git, "add", "-A"], cwd=repo, env=env, check=True)
        subprocess.run([*git, "commit", "-qm", "oversized python"], cwd=repo, env=env, check=True)

        return subprocess.run(
            ["bash", "scripts/check_pr.sh"], cwd=repo, env=env, capture_output=True, text=True, timeout=60, check=False
        )


class FastGatesWithoutRustTest(unittest.TestCase):
    def test_a_change_without_rust_leaves_aislop_to_the_fast_gates(self):
        calls = fast_gates_calls(CHECK_PR, "")
        self.assertEqual(len(calls), 1, calls)
        self.assertNotIn("--skip-aislop", calls[0])

    def test_syn_check_scope_leaves_aislop_to_the_fast_gates(self):
        calls = fast_gates_calls(CHECK_PR, "syn-check")
        self.assertEqual(len(calls), 1, calls)
        self.assertNotIn("--skip-aislop", calls[0])

    def test_check_pr_before_1847_skips_aislop_for_a_python_change(self):
        with tempfile.TemporaryDirectory() as temporary:
            before = Path(temporary) / "check_pr.sh"
            before.write_text(pre_1847_check_pr_text(CHECK_PR), encoding="utf-8")
            calls = fast_gates_calls(before, "")
        self.assertEqual(len(calls), 1, calls)
        self.assertIn("--skip-aislop", calls[0])

    def test_oversized_python_fails_current_check_pr_and_passes_pre_1847(self):
        self.assertTrue(AISLOP_CLI.is_file(), f"missing {AISLOP_CLI}; run npm ci")
        current = run_check_pr_with_oversized_python(CHECK_PR.read_text(encoding="utf-8"))
        current_out = current.stdout + current.stderr
        self.assertNotEqual(current.returncode, 0, current_out)
        self.assertIn("scripts/oversized.py:0  code-quality  complexity/file-too-large", current_out)

        before = run_check_pr_with_oversized_python(pre_1847_check_pr_text(CHECK_PR))
        before_out = before.stdout + before.stderr
        self.assertEqual(before.returncode, 0, before_out)
        self.assertNotIn("complexity/file-too-large", before_out)


if __name__ == "__main__":
    unittest.main()
