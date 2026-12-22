#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the fast-gate CLI with real Git diffs and recorded gate commands."""

from __future__ import annotations

import ast
import os
import subprocess
import sys
import tempfile
import unittest
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import GATE_INPUTS, python_tests
from select_fast_gates_inputs import RUN_ELSEWHERE

PYTHON_TESTS = python_tests(REPO)
SLOW_TESTS = [test for test in PYTHON_TESTS if test.inputs is not None]


class FastGatesTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        workspace = Path(temporary.name)
        self.repo = workspace / "repo"
        self.repo.mkdir()
        self.env = {
            "PATH": f"{workspace / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(workspace),
        }
        (self.repo / "node_modules").mkdir()
        self.write(".gitignore", "/node_modules/\n/pekko/\n")
        for name in (
            "check_fast_gates.sh",
            "local_rust_pause_guard.py",
            "select_fast_gates.py",
            "select_fast_gates_inputs.py",
            "select_fast_gates_git.py",
            "select_fast_gates_ledger.py",
        ):
            self.write(f"scripts/{name}", (SCRIPTS / name).read_text(encoding="utf-8"))
        for path in {*(test.path for test in PYTHON_TESTS), *RUN_ELSEWHERE}:
            self.write(path, "")
        self.write("crates/a/src/lib.rs")
        self.write("docs/pekko-differences/219.yaml")
        self.write("docs/licensed.md")
        self.write("docs/design/issue-206-file-origin.tsv", "path\t走査範囲\ndocs/licensed.md\tother\n")
        self.git("init", "-q", "-b", "main")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-qc", "topic")

    def write(self, name: str, contents: str = "test input\n") -> Path:
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents, encoding="utf-8")
        return path

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            cwd=self.repo,
            env=self.env,
            check=True,
            capture_output=True,
        )

    def commit(self) -> None:
        self.git("add", "-A")
        self.git("commit", "-qm", "fixture")

    def python_test_calls(self, *args: str, ci: bool = False, report: Path | None = None) -> list[str]:
        env = {**self.env, "GITHUB_ACTIONS": "true" if ci else ""}
        if report is not None:
            env["FAST_GATES_SKIPPED_REPORT"] = str(report)
        result = subprocess.run(
            ["python3", "scripts/select_fast_gates.py", "--python-tests", *args],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        return result.stdout.splitlines()

    def test_registry_change_runs_the_quick_python_tests_only(self) -> None:
        self.write("mbt-replays/stash.json")
        calls = self.python_test_calls()
        self.assertEqual(calls, [test.path for test in PYTHON_TESTS if test.inputs is None])

    def test_a_slow_test_runs_when_a_path_it_reads_changes(self) -> None:
        cases = {
            "scripts/bug_pr_mbt.py": {"scripts/bug_pr_mbt_test.py", "scripts/select_fast_gates_audit_test.py"},
            "ledger/tools/pekko_baseline.py": {
                "ledger/tools/goal_complete_gate_test.py",
                "ledger/tools/goal_complete_gate_lineage_test.py",
                "ledger/tools/goal_complete_gate_discovery_test.py",
                "ledger/tools/goal_complete_gate_markdown_test.py",
                "ledger/tools/verify_red_test.py",
                "ledger/tools/verify_green_test.py",
                "ledger/tools/pekko_baseline_test.py",
                "scripts/select_fast_gates_audit_test.py",
            },
            ".github/workflows/ci.yml": {"ledger/tools/pekko_baseline_test.py"},
            "scripts/check_fast_gates_test.py": {"scripts/check_fast_gates_test.py"},
            "docs/goals/g0a.md": {
                "ledger/tools/goal_complete_gate_test.py",
                "ledger/tools/goal_complete_gate_lineage_test.py",
                "ledger/tools/goal_complete_gate_discovery_test.py",
                "ledger/tools/goal_complete_gate_markdown_test.py",
            },
            "scripts/lean_proof_source.py": {
                "scripts/select_fast_gates_audit_test.py",
            },
            "scripts/bug_pr_mbt_routes.py": {
                "scripts/bug_pr_mbt_test.py",
                "scripts/select_fast_gates_audit_test.py",
            },
            "tools/syn-check/Cargo.toml": {
                "ledger/tools/verify_red_test.py",
                "ledger/tools/verify_green_test.py",
                "scripts/select_fast_gates_audit_test.py",
            },
        }
        slow = {test.path for test in SLOW_TESTS}
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                self.assertEqual(set(self.python_test_calls()) & slow, expected)

    def test_python_code_no_slow_test_declares_runs_every_python_test(self) -> None:
        everything = [test.path for test in PYTHON_TESTS]
        for path in ("tools/merge-gate/review_threads_gate.py", "scripts/mbt_registry_test.py"):
            with self.subTest(path=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                self.assertEqual(self.python_test_calls(), everything)

    def test_all_and_github_actions_run_every_python_test(self) -> None:
        everything = [test.path for test in PYTHON_TESTS]
        self.write("mbt-replays/stash.json")
        self.assertEqual(self.python_test_calls("--all"), everything)
        self.assertEqual(self.python_test_calls("--skip-aislop", ci=True), everything)
        self.write("scripts/check_fast_gates.sh", (SCRIPTS / "check_fast_gates.sh").read_text(encoding="utf-8") + "\n")
        self.assertEqual(self.python_test_calls(), everything)

    def test_skipped_python_tests_are_reported(self) -> None:
        self.write("mbt-replays/stash.json")
        report = self.repo.parent / "skipped.txt"
        self.python_test_calls(report=report)
        self.assertEqual(
            report.read_text(encoding="utf-8").splitlines(),
            [f"python test {test.path}: none of its inputs changed" for test in SLOW_TESTS],
        )

    def test_slow_test_inputs_cover_the_modules_they_import(self) -> None:
        for test in SLOW_TESTS:
            with self.subTest(test=test.path):
                for module in local_import_closure(REPO / test.path):
                    self.assertTrue(test.selected_by({module}), f"{test.path} imports {module}, which its inputs miss")


def local_import_closure(start: Path) -> set[str]:
    """Return the repo files a test imports, directly or not, from its own directory or scripts/."""
    seen: set[Path] = set()
    pending = [start]
    while pending:
        path = pending.pop()
        if path in seen:
            continue
        seen.add(path)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else ([node.module] if isinstance(node, ast.ImportFrom) and node.module and not node.level else [])
            )
            for name in names:
                for directory in (path.parent, SCRIPTS):
                    candidate = directory / f"{name.split('.')[0]}.py"
                    if candidate.is_file():
                        pending.append(candidate)
                        break
    return {path.relative_to(REPO).as_posix() for path in seen}


def local_imports(path: Path) -> set[Path]:
    """Python files next to `path` that it imports at the top level."""
    names = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module.split(".")[0])
    return {path.with_name(f"{name}.py") for name in names if path.with_name(f"{name}.py").is_file()}


def scripts_run_by(path: Path) -> set[Path]:
    """Python files next to `path` that it names, as a test names the script it runs."""
    return {
        path.with_name(node.value)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and node.value.endswith(".py")
        and "/" not in node.value
        and path.with_name(node.value).is_file()
    }


def python_closure(entry: Path) -> set[str]:
    pending, seen = [entry, *scripts_run_by(entry)], set()
    while pending:
        path = pending.pop()
        if path not in seen:
            seen.add(path)
            pending.extend(local_imports(path))
    return {path.relative_to(REPO).as_posix() for path in seen}


class DeclaredInputsTest(unittest.TestCase):
    """A slow test or the public-api gate must be selected when any Python file it imports changes."""

    def assert_covered(self, entry: str, patterns: tuple[str, ...]) -> None:
        missing = sorted(
            path for path in python_closure(REPO / entry) if not any(fnmatchcase(path, pattern) for pattern in patterns)
        )
        self.assertEqual(missing, [], f"add these to the inputs of {entry}")

    def test_slow_tests_declare_every_python_file_they_import(self) -> None:
        for test in SLOW_TESTS:
            with self.subTest(test=test.path):
                self.assert_covered(test.path, (test.path, *test.inputs))

    def test_python_gate_covers_crate_packaging_inputs(self) -> None:
        for path in (
            "LICENSE-APACHE",
            "NOTICE",
            "crates/fraktor-actor-port/LICENSE-APACHE",
            "crates/fraktor-actor-port/NOTICE",
            "crates/fraktor-actor-port/Cargo.toml",
        ):
            with self.subTest(path=path):
                self.assertTrue(
                    any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["python"]),
                    f"{path} is not covered by GATE_INPUTS['python']",
                )


if __name__ == "__main__":
    unittest.main()
