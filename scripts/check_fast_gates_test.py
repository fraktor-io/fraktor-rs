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
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import run_fast_gates_parallel as parallel_runner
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
            "run_fast_gates_parallel.py",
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
            "scripts/public_api_verif_evidence.py": {"scripts/check_public_api_verif_coverage_test.py"},
            "scripts/lean_proof_source.py": {
                "scripts/check_public_api_verif_coverage_test.py",
                "scripts/select_fast_gates_audit_test.py",
            },
            "scripts/bug_pr_mbt_routes.py": {
                "scripts/bug_pr_mbt_test.py",
                "scripts/check_public_api_verif_coverage_test.py",
                "scripts/select_fast_gates_audit_test.py",
            },
            "tools/syn-check/Cargo.toml": {
                "ledger/tools/verify_red_test.py",
                "ledger/tools/verify_green_test.py",
                "scripts/check_public_api_verif_coverage_test.py",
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


class ParallelRunnerTest(unittest.TestCase):
    """Unit tests and negative controls for scripts/run_fast_gates_parallel.py."""

    def test_resolve_jobs_caps_default_at_four_and_allows_override(self) -> None:
        self.assertEqual(parallel_runner.resolve_jobs(None, cpu_count=1), 1)
        self.assertEqual(parallel_runner.resolve_jobs(None, cpu_count=2), 2)
        self.assertEqual(parallel_runner.resolve_jobs(None, cpu_count=4), 4)
        self.assertEqual(parallel_runner.resolve_jobs(None, cpu_count=16), 4)
        self.assertEqual(parallel_runner.resolve_jobs("1", cpu_count=16), 1)
        self.assertEqual(parallel_runner.resolve_jobs("6", cpu_count=16), 6)
        for bad in ("0", "-2", "abc"):
            with self.subTest(raw=bad), self.assertRaises(ValueError):
                parallel_runner.resolve_jobs(bad, cpu_count=8)

    def test_order_lpt_schedules_heaviest_tests_first(self) -> None:
        manifest = "\n".join(
            [
                "python\tscripts/fast_a_test.py\techo\ta",
                "python\tscripts/check_workflows_test.py\techo\twf",
                "python\tledger/tools/goal_complete_gate_test.py\techo\tgoal",
                "python\tscripts/bug_pr_mbt_test.py\techo\tmbt",
                "python\tledger/tools/verify_green_test.py\techo\tgreen",
                "python\tscripts/fast_b_test.py\techo\tb",
            ]
        )
        ordered = [task.label for task in parallel_runner.order_lpt(parallel_runner.parse_tasks(manifest))]
        self.assertEqual(
            ordered,
            [
                "ledger/tools/verify_green_test.py",
                "scripts/bug_pr_mbt_test.py",
                "ledger/tools/goal_complete_gate_test.py",
                "scripts/check_workflows_test.py",
                "scripts/fast_a_test.py",
                "scripts/fast_b_test.py",
            ],
        )

    def test_cargo_resource_tasks_never_overlap_in_parallel_pool(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            active_file = Path(tmp) / "active"
            overlap_file = Path(tmp) / "overlap"
            probe = (
                "import pathlib, sys, time\n"
                "active = pathlib.Path(sys.argv[1])\n"
                "overlap = pathlib.Path(sys.argv[2])\n"
                "if active.exists():\n"
                "    overlap.write_text('overlap', encoding='utf-8')\n"
                "active.write_text('1', encoding='utf-8')\n"
                "time.sleep(0.05)\n"
                "active.unlink()\n"
            )
            cargo_labels = (
                "scripts/check_public_api_verif_coverage.py",
                "scripts/check_test_time_factor.py",
                "ledger/tools/verify_green_test.py",
            )
            tasks = [
                parallel_runner.GateTask(
                    gate="cargo-test",
                    label=label,
                    command=(sys.executable, "-c", probe, str(active_file), str(overlap_file)),
                    weight=10,
                    resource="cargo",
                )
                for label in cargo_labels
            ]
            exit_code = parallel_runner.run_tasks(tasks, jobs=4)
            self.assertEqual(exit_code, 0)
            self.assertFalse(overlap_file.exists(), "cargo-tagged tasks ran concurrently")

    def test_serial_mode_runs_all_tasks_without_dropping_any(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "order.log"
            writer = "import pathlib, sys; p = pathlib.Path(sys.argv[1]); p.open('a').write(sys.argv[2] + '\\n')"
            tasks = [
                parallel_runner.GateTask(
                    gate="python", label=f"task-{i}", command=(sys.executable, "-c", writer, str(log), f"task-{i}")
                )
                for i in range(5)
            ]
            self.assertEqual(parallel_runner.run_tasks(tasks, jobs=1), 0)
            self.assertEqual(log.read_text(encoding="utf-8").splitlines(), [f"task-{i}" for i in range(5)])

    def test_negative_control_failing_task_returns_nonzero(self) -> None:
        tasks = [
            parallel_runner.GateTask(gate="python", label="ok-task", command=(sys.executable, "-c", "print('ok')")),
            parallel_runner.GateTask(
                gate="python",
                label="fail-task",
                command=(sys.executable, "-c", "import sys; sys.stderr.write('boom\\n'); sys.exit(3)"),
            ),
        ]
        self.assertEqual(parallel_runner.run_tasks(tasks, jobs=2), 1)

    def test_release_metadata_tasks_share_the_cargo_resource(self) -> None:
        labels = (
            ".github/tests/test_release_workflow_shape.py",
            "scripts/check_crate_packaging.py",
            "scripts/check_crate_packaging_test.py",
        )
        for label in labels:
            with self.subTest(label=label):
                (task,) = parallel_runner.parse_tasks(f"python\t{label}\tpython3\t{label}")
                self.assertEqual(task.resource, "cargo")

    def test_parse_tasks_assigns_cargo_resource_to_public_api_verif_coverage_test(self) -> None:
        manifest = "\n".join(
            [
                "python\tscripts/check_public_api_verif_coverage_test.py\tuv\trun\tpython3\tscripts/check_public_api_verif_coverage_test.py",
                "public-api\tscripts/check_public_api_verif_coverage.py\tuv\trun\tpython3\tscripts/check_public_api_verif_coverage.py",
                "python\tscripts/mbt_registry_test.py\tuv\trun\tpython3\tscripts/mbt_registry_test.py",
            ]
        )
        by_label = {task.label: task for task in parallel_runner.parse_tasks(manifest)}
        self.assertEqual(by_label["scripts/check_public_api_verif_coverage_test.py"].resource, "cargo")
        self.assertEqual(by_label["scripts/check_public_api_verif_coverage.py"].resource, "cargo")
        self.assertIsNone(by_label["scripts/mbt_registry_test.py"].resource)

    def test_execute_task_handles_non_utf8_subprocess_output(self) -> None:
        task = parallel_runner.GateTask(
            gate="python",
            label="binary-output",
            command=(
                sys.executable,
                "-c",
                "import sys; sys.stdout.buffer.write(b'ok\\xff\\xfe\\n'); sys.stderr.buffer.write(b'err\\x80\\n')",
            ),
        )
        result = parallel_runner.execute_task(task)
        self.assertEqual(result.returncode, 0)
        self.assertIn("\ufffd", result.stdout)
        self.assertIn("\ufffd", result.stderr)

    def test_negative_control_worker_exception_fails_closed_without_hanging(self) -> None:
        tasks = [
            parallel_runner.GateTask(gate="python", label="ok-task", command=(sys.executable, "-c", "pass")),
            parallel_runner.GateTask(gate="python", label="crash-task", command=(sys.executable, "-c", "pass")),
        ]
        real_execute = parallel_runner.execute_task

        def crash_on_second(task: parallel_runner.GateTask) -> parallel_runner.TaskResult:
            if task.label == "crash-task":
                raise RuntimeError("simulated worker crash")
            return real_execute(task)

        with mock.patch.object(parallel_runner, "execute_task", side_effect=crash_on_second):
            exit_code = parallel_runner.run_tasks(tasks, jobs=2)
        self.assertEqual(exit_code, 1)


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

    def test_public_api_gate_declares_every_python_file_it_imports(self) -> None:
        self.assert_covered("scripts/check_public_api_verif_coverage.py", GATE_INPUTS["public-api"])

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
