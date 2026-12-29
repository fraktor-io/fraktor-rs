#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Python-test discovery of select_fast_gates.py on throwaway repositories (#72).

Each repository holds copies of the selector modules and check_test_files_run.py,
a test file with an entry point for every path the override tables name, and a
workflow that runs each RUN_ELSEWHERE test in full, so both scripts pass before a
case changes it.
"""

from __future__ import annotations

import ast
import contextlib
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_test_files_run  # noqa: E402
from select_fast_gates_inputs import EXTRA_TESTS, LEDGER_NODES_TESTS, RUN_ELSEWHERE, SLOW_TEST_INPUTS  # noqa: E402

COPIED = (
    "select_fast_gates.py",
    "select_fast_gates_inputs.py",
    "select_fast_gates_git.py",
    "select_fast_gates_ledger.py",
    "check_test_files_run.py",
)
SELECTOR = ("scripts/select_fast_gates.py", "scripts/select_fast_gates_inputs.py", "scripts/check_fast_gates.sh")
NEW_TEST = "tools/brand-new/brand_new_test.py"
RUNNABLE_TEST = 'import unittest\n\nif __name__ == "__main__":\n    unittest.main()\n'
# Variables that point Git at another repository; a caller such as a Git hook may export them.
GIT_LOCATION_VARIABLES = subprocess.run(
    ["git", "rev-parse", "--local-env-vars"], check=True, capture_output=True, text=True
).stdout.split()


class DiscoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        environment = mock.patch.dict(os.environ)
        environment.start()
        self.addCleanup(environment.stop)
        for name in GIT_LOCATION_VARIABLES:
            os.environ.pop(name, None)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.repo = Path(temporary.name) / "repo"
        self.repo.mkdir()
        self.git("init", "-q")
        for name in COPIED:
            self.write(f"scripts/{name}", (SCRIPTS / name).read_text(encoding="utf-8"))
        self.write("scripts/check_fast_gates.sh", (SCRIPTS / "check_fast_gates.sh").read_text(encoding="utf-8"))
        for path in {*SLOW_TEST_INPUTS, *RUN_ELSEWHERE, *EXTRA_TESTS, *LEDGER_NODES_TESTS}:
            self.write(path, RUNNABLE_TEST)
        runs = "".join(f"      - run: python3 {path}\n" for path in sorted(RUN_ELSEWHERE))
        self.write(".github/workflows/runners.yml", f"jobs:\n  check:\n    steps:\n{runs}")
        self.git("add", "-A")
        self.git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "fixture")

    def write(self, path: str, text: str = "") -> None:
        destination = self.repo / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(text, encoding="utf-8")

    def git(self, *args: str) -> str:
        return subprocess.run(["git", *args], cwd=self.repo, check=True, capture_output=True, text=True).stdout

    def add(self, path: str, text: str = "") -> None:
        self.write(path, text)
        self.git("add", "--", path)

    def remove(self, path: str) -> None:
        self.git("rm", "-q", "--cached", "--", path)
        (self.repo / path).unlink()

    def select(self, env: dict[str, str] | None = None, mode: str = "--all") -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "scripts/select_fast_gates.py", "--python-tests", mode],
            cwd=self.repo,
            env={**os.environ, "GITHUB_ACTIONS": "", **(env or {})},
            capture_output=True,
            text=True,
            check=False,
        )

    def selected(self, env: dict[str, str] | None = None) -> list[str]:
        result = self.select(env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.splitlines()

    def assert_rejected(self, *needles: str) -> None:
        result = self.select()
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertEqual(result.stdout, "")
        self.assertIn("error:", result.stderr)
        for needle in needles:
            self.assertIn(needle, result.stderr)

    def unrun(self) -> dict[str, str]:
        return check_test_files_run.unrun(self.repo)

    def test_selection_is_every_tracked_test_not_run_elsewhere_plus_the_extra_tests(self) -> None:
        discovered = {path for path in self.git("ls-files", "--", "*_test.py").splitlines()}
        expected = sorted((discovered - set(RUN_ELSEWHERE)) | set(EXTRA_TESTS))
        self.assertEqual(self.selected(), expected)
        self.assertEqual(self.unrun(), {})

    def test_a_new_test_file_is_selected_and_accepted_without_editing_the_selector(self) -> None:
        before = self.selected()
        self.assertNotIn(NEW_TEST, before)
        self.add(NEW_TEST, RUNNABLE_TEST)
        self.assertEqual(self.selected(), sorted([*before, NEW_TEST]))
        self.assertEqual(self.unrun(), {})
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(check_test_files_run.main(["--root", str(self.repo)]), 0)
        self.assertEqual(self.git("status", "--porcelain", "--", *SELECTOR), "")
        for path in SELECTOR:
            self.assertEqual(
                (self.repo / path).read_bytes(), (SCRIPTS.parent / path).read_bytes(), f"{path} was edited"
            )

    def test_an_untracked_test_file_is_not_selected(self) -> None:
        self.write(NEW_TEST)
        self.assertNotIn(NEW_TEST, self.selected())

    def test_the_order_is_by_code_point_whatever_the_locale(self) -> None:
        self.add("scripts/Zeta_test.py")
        self.add("scripts/alpha_test.py")
        self.add("scripts/_under_test.py")
        outputs = [self.selected({"LC_ALL": locale, "LANG": locale}) for locale in ("C", "en_US.UTF-8", "ja_JP.UTF-8")]
        self.assertEqual(outputs[0], sorted(outputs[0]))
        self.assertEqual(outputs[1], outputs[0])
        self.assertEqual(outputs[2], outputs[0])
        self.assertLess(outputs[0].index("scripts/Zeta_test.py"), outputs[0].index("scripts/_under_test.py"))
        self.assertLess(outputs[0].index("scripts/_under_test.py"), outputs[0].index("scripts/alpha_test.py"))

    def test_a_test_run_elsewhere_is_not_selected_and_its_runner_is_still_checked(self) -> None:
        path = min(RUN_ELSEWHERE)
        self.assertNotIn(path, self.selected())
        self.write(".github/workflows/runners.yml", "jobs: {}\n")
        self.git("add", "-A")
        self.assertIn(path, self.unrun())

    def test_a_docs_only_run_selects_the_tests_that_read_the_ledger_and_fails_without_one(self) -> None:
        # GitHub Actions selects every python test, except in a docs-only run.
        actions = {"GITHUB_ACTIONS": "true"}
        result = self.select(actions, "--docs-only")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), sorted(LEDGER_NODES_TESTS))
        lost = "ledger/tools/conditional_exclusion_test.py"
        self.remove(lost)
        result = self.select(actions, "--docs-only")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn(f"error: LEDGER_NODES_TESTS names {lost}", result.stderr)

    def test_missing_git_fails(self) -> None:
        empty = self.repo.parent / "empty-bin"
        empty.mkdir()
        result = self.select({"PATH": str(empty)})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("error: could not list tracked files with git", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_a_directory_that_is_not_a_repository_fails(self) -> None:
        shutil.rmtree(self.repo / ".git")
        self.assert_rejected("git")

    def test_no_tracked_test_fails(self) -> None:
        for path in self.git("ls-files", "--", "*_test.py").splitlines():
            self.remove(path)
        self.assert_rejected("no tracked *_test.py")

    def test_a_path_the_runner_cannot_pass_safely_fails(self) -> None:
        for name in ("-cpass#_test.py", " leading_test.py", "scripts/a\ttrue\tb_test.py"):
            with self.subTest(name=name):
                self.add(name)
                self.assert_rejected(repr(name))
                self.remove(name)

    def test_git_location_variables_of_the_caller_do_not_leak_into_the_fixture(self) -> None:
        self.assertIn("GIT_DIR", GIT_LOCATION_VARIABLES)
        self.assertIn("GIT_INDEX_FILE", GIT_LOCATION_VARIABLES)
        self.assertFalse(set(GIT_LOCATION_VARIABLES) & set(os.environ))

    def test_a_stale_slow_test_key_fails(self) -> None:
        path = min(SLOW_TEST_INPUTS)
        self.remove(path)
        self.assert_rejected("SLOW_TEST_INPUTS", path)

    def test_a_stale_run_elsewhere_key_fails(self) -> None:
        path = min(RUN_ELSEWHERE)
        self.remove(path)
        self.assert_rejected("RUN_ELSEWHERE", path)

    def test_a_stale_extra_test_fails(self) -> None:
        path = min(EXTRA_TESTS)
        self.remove(path)
        self.assert_rejected("EXTRA_TESTS", path)

    def test_an_extra_test_that_discovery_already_finds_fails(self) -> None:
        self.add(NEW_TEST)
        self.append_to_inputs(f"EXTRA_TESTS = (*EXTRA_TESTS, {NEW_TEST!r})\n")
        self.assert_rejected("EXTRA_TESTS", NEW_TEST)

    def test_an_extra_test_listed_twice_fails(self) -> None:
        path = min(EXTRA_TESTS)
        self.append_to_inputs(f"EXTRA_TESTS = (*EXTRA_TESTS, {path!r})\n")
        self.assert_rejected("EXTRA_TESTS", path)

    def test_a_slow_test_that_runs_elsewhere_fails(self) -> None:
        path = min(RUN_ELSEWHERE)
        self.append_to_inputs(f"SLOW_TEST_INPUTS[{path!r}] = ('scripts/*',)\n")
        self.assert_rejected("SLOW_TEST_INPUTS", path)

    def append_to_inputs(self, text: str) -> None:
        inputs = self.repo / "scripts/select_fast_gates_inputs.py"
        inputs.write_text(inputs.read_text(encoding="utf-8") + text, encoding="utf-8")


class OverrideTablesTest(unittest.TestCase):
    def test_no_key_of_an_override_table_is_written_twice(self) -> None:
        tree = ast.parse((SCRIPTS / "select_fast_gates_inputs.py").read_text(encoding="utf-8"))
        tables = {
            target.id: node.value
            for node in tree.body
            if isinstance(node, (ast.Assign, ast.AnnAssign))
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
            if isinstance(target, ast.Name) and target.id in {"SLOW_TEST_INPUTS", "RUN_ELSEWHERE", "EXTRA_TESTS"}
        }
        self.assertEqual(set(tables), {"SLOW_TEST_INPUTS", "RUN_ELSEWHERE", "EXTRA_TESTS"})
        for name, value in tables.items():
            keys = value.keys if isinstance(value, ast.Dict) else value.elts
            literals = [ast.literal_eval(key) for key in keys]
            with self.subTest(table=name):
                self.assertEqual(len(literals), len(set(literals)), f"{name} repeats a key")


if __name__ == "__main__":
    unittest.main()
