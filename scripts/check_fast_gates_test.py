#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the fast-gate CLI with real Git diffs and recorded gate commands."""

from __future__ import annotations

import ast
import os
import shlex
import shutil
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
RECORDER = '#!/bin/sh\nprintf "%s %s\\n" "${0##*/}" "$*" >> "$GATE_LOG"\n'
REAL_UV = shutil.which("uv")


def uv_stub() -> str:
    """Record uv calls, but forward the selector's PyYAML ledger read to the real uv (#592).

    On a python3 without PyYAML the selector reads ledger/nodes.yaml through `uv run --with pyyaml`;
    a recording uv answers with nothing and forces the every-crate-file fallback. The fixture's HOME
    is empty, so the forwarded call uses the host uv cache, and drops the PYTHONPATH that hides PyYAML.
    """
    if REAL_UV is None:
        return RECORDER
    cache = subprocess.run([REAL_UV, "cache", "dir"], capture_output=True, text=True, check=True).stdout.strip()
    forward = f"env -u PYTHONPATH UV_CACHE_DIR={shlex.quote(cache)} {shlex.quote(REAL_UV)}"
    return (
        '#!/bin/sh\ncase "$*" in "run --quiet --with pyyaml python3 -c "*) '
        f'exec {forward} "$@" ;; esac\n' + RECORDER.removeprefix("#!/bin/sh\n")
    )


UV_STUB = uv_stub()
GATE_COMMANDS = {
    "public-api": "uv run python3 scripts/check_public_api_verif_coverage.py",
    "python": "uv run --with pyyaml python3 scripts/local_rust_pause_guard_test.py",
    "ledger": "uv run --with pyyaml python3 scripts/check_pekko_differences.py",
    "license": "uv run python3 tools/license-headers/license_headers.py --check"
    " --manifest docs/design/issue-206-file-origin.tsv",
    "hygiene": "uv run python3 scripts/check_src_hygiene.py",
    "aislop": "npm run check:aislop",
}


class FastGatesTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        workspace = Path(temporary.name)
        self.repo = workspace / "repo"
        self.repo.mkdir()
        self.log = workspace / "gates.log"
        self.pause_file = workspace / "pause.json"
        self.pause_file.write_text('{"active": false}', encoding="utf-8")
        self.env = {
            "PATH": f"{workspace / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(workspace),
            "GATE_LOG": str(self.log),
            "FRAKTOR_LOCAL_RUST_PAUSE_FILE": str(self.pause_file),
        }
        for tool in ("uv", "npm", "cargo"):
            stub = workspace / "bin" / tool
            stub.parent.mkdir(exist_ok=True)
            stub.write_text(UV_STUB if tool == "uv" else RECORDER, encoding="utf-8")
            stub.chmod(0o755)
        (self.repo / "node_modules").mkdir()
        self.write(".gitignore", "/node_modules/\n/pekko/\n")
        self.write("tools/pekko-source/prepare_pekko_source.sh", RECORDER)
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

    def run_gates(self, *args: str, ci: bool = False) -> subprocess.CompletedProcess[str]:
        self.log.unlink(missing_ok=True)
        return subprocess.run(
            ["bash", "scripts/check_fast_gates.sh", *args],
            cwd=self.repo,
            env={**self.env, "GITHUB_ACTIONS": "true" if ci else ""},
            capture_output=True,
            text=True,
            timeout=30,
        )

    def assert_gates(self, *expected: str, args: tuple[str, ...] = (), ci: bool = False) -> None:
        result = self.run_gates(*args, ci=ci)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
        actual = {gate for gate, command in GATE_COMMANDS.items() if command in calls}
        self.assertEqual(actual, set(expected), "\n".join(calls))
        self.assertEqual("uv run python3 scripts/check_test_time_factor.py" in calls, "hygiene" in expected)
        needs_pekko = bool({"ledger", "license"} & set(expected)) and not (self.repo / "pekko/.git").exists()
        self.assertEqual("prepare_pekko_source.sh " in calls, needs_pekko)

    def test_paths_select_only_their_gates(self) -> None:
        cases = {
            "README.md": (),
            "docs/notes.md": ("ledger",),
            "crates/a/src/deep/new file.rs": ("public-api", "license", "hygiene", "aislop"),
            "crates/a/specs/model.qnt": ("public-api", "python", "hygiene"),
            "tools/license-headers/header_check.py": ("python", "license", "aislop"),
            "docs/design/issue-206-known-exceptions.md": ("ledger", "license"),
            "ledger/nodes.yaml": ("ledger",),
            "docs/baseline/v2.0.0-port-targets.tsv": ("ledger",),
            "tools/pekko-source/pekko-baseline.env": ("python", "ledger"),
            "tools/merge-gate/merge_queue_gate.py": ("python", "aislop"),
            "scripts/check_src_hygiene_test.py": ("python", "ledger", "aislop"),
            "scripts/bug_pr_mbt.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/gha_expr.py": ("python", "ledger", "aislop"),
            "scripts/src-hygiene-allow-baseline.json": ("ledger", "hygiene"),
            "scripts/check_ignored_tests.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/check_ignored_tests_test.py": ("python", "ledger", "aislop"),
            "scripts/check_test_time_factor.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/test-time-factor-baseline.json": ("ledger", "hygiene"),
            "scripts/ignored_tests_scan.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/review_bot_wait.py": ("python", "ledger", "aislop"),
            "scripts/check_typed_actor_context_tests.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/check_typed_actor_context_tests_test.py": ("python", "ledger", "aislop"),
            "scripts/check_direct_spin_mutex.py": ("public-api", "python", "ledger", "hygiene", "aislop"),
            "scripts/check_direct_spin_mutex_test.py": ("python", "ledger", "aislop"),
            "scripts/check_domain_lean_coverage.py": ("python", "ledger", "hygiene", "aislop"),
            "scripts/check_domain_lean_coverage_test.py": ("python", "ledger", "aislop"),
            "scripts/domain-lean-coverage-baseline.json": ("ledger", "hygiene"),
            "scripts/lean_proof_source.py": ("public-api", "python", "ledger", "hygiene", "aislop"),
            "tools/lean/targets/PoolDrain.json": ("public-api", "python", "hygiene"),
            "tools/lean/PoolDrain/Proofs.lean": ("public-api", "python", "hygiene"),
            "scripts/direct-spin-mutex-baseline.json": ("ledger", "hygiene"),
            "scripts/direct-spin-mutex-exclusions.json": ("ledger", "hygiene"),
            "scripts/quint_lean_inventory.py": ("public-api", "python", "ledger", "aislop"),
            "docs/design/quint-lean-coverage.md": ("python", "ledger"),
            "docs/goals/g0a.md": ("python", "ledger"),
            "tools/kernel-source-tests/src/lib.rs": ("public-api", "hygiene", "aislop"),
            "docs/verification/public-api-coverage.tsv": ("public-api", "ledger"),
            "docs/verification/public-api-evidence.json": ("public-api", "ledger"),
            "scripts/oversized.py": ("ledger", "aislop"),
            "scripts/actor_system_close_traces.py": ("public-api", "ledger", "aislop"),
            "mbt-replays/actor-system-close.json": ("public-api", "python"),
            "examples/demo/main.rs": ("hygiene", "aislop"),
            "scripts/aislop-accepted.json": ("ledger", "aislop"),
        }
        for path, gates in cases.items():
            with self.subTest(path=path):
                tracked = (self.repo / path).exists()
                changed = self.write(path)
                try:
                    self.assert_gates(*gates)
                finally:
                    if tracked:
                        self.git("checkout", "-q", "--", path)
                    else:
                        changed.unlink()

    def test_docs_only_change_runs_public_hygiene_without_hygiene_gate(self) -> None:
        for path in ("docs/guides/enforcement.md", "README.md"):
            with self.subTest(path=path):
                changed = self.write(path)
                try:
                    result = self.run_gates()
                    self.assertEqual(result.returncode, 0, result.stderr)
                    calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
                    self.assertIn("uv run python3 scripts/check_public_hygiene.py", calls)
                    self.assertNotIn("uv run python3 scripts/check_src_hygiene.py", calls)
                    self.assertNotIn("uv run python3 scripts/check_test_time_factor.py", calls)
                finally:
                    changed.unlink()

    def test_aislop_only_change_without_uv_succeeds_with_python3_public_hygiene(self) -> None:
        self.write(
            "scripts/check_public_hygiene.py",
            'import os\nwith open(os.environ["GATE_LOG"], "a", encoding="utf-8") as f:\n    f.write("python3 scripts/check_public_hygiene.py\\n")\n',
        )
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        changed = self.write(".aislop/config.json", "{}\n")
        uv_stub = Path(self.env["PATH"].split(os.pathsep)[0]) / "uv"
        uv_backup = uv_stub.read_text(encoding="utf-8")
        try:
            uv_stub.unlink()
            clean_path = os.pathsep.join(
                entry for entry in self.env["PATH"].split(os.pathsep) if not (Path(entry) / "uv").exists()
            )
            result = subprocess.run(
                ["bash", "scripts/check_fast_gates.sh"],
                cwd=self.repo,
                env={**self.env, "PATH": clean_path, "GITHUB_ACTIONS": ""},
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
            self.assertIn("python3 scripts/check_public_hygiene.py", calls)
            self.assertIn("npm run check:aislop", calls)
            self.assertFalse(any(call.startswith("uv ") for call in calls), calls)
        finally:
            uv_stub.write_text(uv_backup, encoding="utf-8")
            uv_stub.chmod(0o755)
            changed.unlink()

    def test_registered_mbt_source_selects_the_python_gate(self) -> None:
        source = "crates/a/tests/port_contract/tick_shutdown_replay.rs"
        self.write(source, "fn replay() {}\n")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.write(source, "fn changed() {}\n")
        self.assert_gates("public-api", "license", "hygiene", "aislop")
        self.write("mbt-replays/tick.json", '{"source": "./%s"}\n' % source)
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.write(source, "fn changed_again() {}\n")
        self.assert_gates("public-api", "python", "license", "hygiene", "aislop")

    def test_registered_mbt_generator_selects_the_python_gate_on_change_or_deletion(self) -> None:
        generator = "scripts/trace_generator.py"
        self.write(generator, "pass\n")
        self.write("mbt-replays/tick.json", '{"generator": "./%s"}\n' % generator)
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.write(generator, "# updated\npass\n")
        for change in ("edit", "delete"):
            with self.subTest(change=change):
                if change == "delete":
                    self.git("rm", "-f", generator)
                self.assert_gates("python", "ledger", "aislop")
                calls = self.log.read_text(encoding="utf-8").splitlines()
                self.assertIn("uv run python3 scripts/check_mbt_gate.py --io-adaptor", calls)

    def test_merge_gate_change_runs_its_tests(self) -> None:
        self.write("tools/merge-gate/review_threads_gate.py")
        self.assert_gates("python", "aislop")
        calls = self.log.read_text(encoding="utf-8").splitlines()
        for test in ("review_threads_gate_test.py", "merge_queue_gate_test.py"):
            self.assertIn(f"uv run --with pyyaml python3 tools/merge-gate/{test}", calls)

    def test_merge_base_ignores_upstream_only_changes(self) -> None:
        self.git("switch", "-q", "main")
        self.write("ledger/nodes.yaml")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-q", "topic")
        self.write("crates/a/src/lib.rs", "committed change\n")
        self.commit()
        self.assert_gates("public-api", "license", "hygiene", "aislop")

    def test_staged_and_unstaged_paths(self) -> None:
        self.write("crates/a/src/lib.rs", "staged change\n")
        self.git("add", "crates/a/src/lib.rs")
        self.write("crates/a/src/lib.rs")
        self.write("docs/pekko-differences/219.yaml", "unstaged change\n")
        self.assert_gates("public-api", "ledger", "license", "hygiene", "aislop")

    def test_differences_document_selects_ledger_gate(self) -> None:
        self.write("docs/pekko-differences/1511.yaml", "new differences\n")
        self.assert_gates("ledger")
        (self.repo / "docs/pekko-differences/1511.yaml").unlink()
        self.write("docs/pekko-differences.md", "legacy single file\n")
        self.assert_gates("ledger")

    def test_rename_checks_the_old_and_new_paths(self) -> None:
        self.git("mv", "crates/a/src/lib.rs", "docs/old.rs")
        self.assert_gates("public-api", "ledger", "license", "hygiene", "aislop")

    def test_deleted_manifest_entry_selects_license_gate(self) -> None:
        self.git("rm", "docs/licensed.md")
        self.assert_gates("ledger", "license")

    def test_new_tracked_spdx_selects_license_gate(self) -> None:
        self.write("docs/new.md", "<!-- SPDX-License-Identifier: MIT -->\n")
        self.git("add", "docs/new.md")
        self.assert_gates("ledger", "license")

    def test_existing_pekko_checkout_is_reused(self) -> None:
        self.write("ledger/nodes.yaml")
        self.write("pekko/.git")
        self.assert_gates("ledger")

    def test_license_gate_uses_pekko_repo_without_preparing(self) -> None:
        self.write("crates/a/src/lib.rs", "changed\n")
        self.env["PEKKO_REPO"] = str(self.repo / "elsewhere")
        result = self.run_gates()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertIn(GATE_COMMANDS["license"], calls)
        self.assertNotIn("prepare_pekko_source.sh ", calls)

    def test_license_gate_checks_the_origins_of_changed_files(self) -> None:
        self.write("docs/design/issue-206-known-exceptions.md")
        self.assert_gates("ledger", "license")
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertIn("uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py", calls)

    def test_unselected_aislop_needs_no_node_modules(self) -> None:
        (self.repo / "node_modules").rmdir()
        self.assert_gates()
        self.write(".aislop/config.json")
        self.assert_gates(args=("--skip-aislop",))

    def test_all_and_github_actions_run_every_gate(self) -> None:
        self.assert_gates(*GATE_COMMANDS, args=("--all",))
        for mode in ({"args": ("--all", "--skip-aislop")}, {"args": ("--skip-aislop",), "ci": True}):
            with self.subTest(mode=mode):
                self.assert_gates("public-api", "python", "ledger", "license", "hygiene", **mode)

    def test_missing_base_runs_all_gates(self) -> None:
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        self.assert_gates()
        self.git("branch", "-D", "main")
        self.assert_gates(*GATE_COMMANDS)

    def test_pause_blocks_all_gates_even_in_ci(self) -> None:
        self.pause_file.write_text('{"active": true}', encoding="utf-8")
        result = self.run_gates("--all", "--skip-aislop", ci=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("停止中", result.stderr)
        self.assertFalse(self.log.exists())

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

    def test_every_python_test_is_reported_when_the_python_gate_is_not_selected(self) -> None:
        for path in ("docs/notes.md", "ledger/nodes.yaml"):
            with self.subTest(path=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                report = self.repo.parent / "skipped.txt"
                report.unlink(missing_ok=True)
                self.env["FAST_GATES_SKIPPED_REPORT"] = str(report)
                try:
                    result = self.run_gates("--skip-aislop")
                finally:
                    del self.env["FAST_GATES_SKIPPED_REPORT"]
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    report.read_text(encoding="utf-8").splitlines(),
                    [f"python test {test.path}: no input of the python gate changed" for test in PYTHON_TESTS],
                )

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

    def test_every_python_test_runs_with_pyyaml(self) -> None:
        result = self.run_gates("--all", "--skip-aislop")
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        for test in PYTHON_TESTS:
            with self.subTest(test=test.path):
                self.assertIn(f"uv run --with pyyaml python3 {test.path}", calls)
                self.assertNotIn(f"uv run python3 {test.path}", calls)

    def test_a_failing_python_test_selection_fails_the_fast_gates(self) -> None:
        self.git("rm", "-q", min(RUN_ELSEWHERE))
        result = self.run_gates("--all", "--skip-aislop")
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("RUN_ELSEWHERE", result.stderr)
        self.assertNotIn("fast gates: ALL PASS", result.stdout)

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

    def test_relocate_scope_md_selects_ledger_gate(self) -> None:
        for path in ("docs/design/example.md", "docs/notes.md", "scripts/notes.md", "ledger/notes.md"):
            with self.subTest(path=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                result = self.run_gates("--skip-aislop")
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
                self.assertIn("uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check", calls)

    def test_ledger_registered_crate_files_select_ledger_gate(self) -> None:
        self.assert_only_ledger_registered_crate_files_select_ledger()

    @unittest.skipIf(REAL_UV is None, "uv is not installed")
    def test_ledger_registered_crate_files_select_ledger_gate_without_pyyaml(self) -> None:
        hidden = self.log.parent / "no-pyyaml"
        hidden.mkdir()
        (hidden / "yaml.py").write_text('raise ImportError("PyYAML hidden by the fixture")\n', encoding="utf-8")
        self.env["PYTHONPATH"] = str(hidden)
        self.assert_only_ledger_registered_crate_files_select_ledger()

    def assert_only_ledger_registered_crate_files_select_ledger(self) -> None:
        self.write(
            "ledger/nodes.yaml",
            "nodes:\n"
            "- id: actor-tests/Spec.scala\n"
            "  rust:\n"
            "    test_file: crates/fraktor-actor/tests/registered_spec.rs\n"
            "    cases_outside_test_file:\n"
            "    - case: foo\n"
            "      file: crates/fraktor-actor-kernel/src/kernel/sketch_test.rs\n"
            "      test: bar\n"
            "  cases:\n"
            "    carried:\n"
            "    - name: baz\n"
            "      rust_test: crates/fraktor-actor/tests/carried_spec.rs\n",
        )
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        registered_cases = (
            "crates/fraktor-actor/tests/registered_spec.rs",
            "crates/fraktor-actor/tests/carried_spec.rs",
            "crates/fraktor-actor-kernel/src/kernel/sketch_test.rs",
            "crates/fraktor-actor-kernel/src/lib.rs",
        )
        for path in registered_cases:
            with self.subTest(registered=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                self.assert_gates("public-api", "ledger", "license", "hygiene", "aislop")
        unregistered_cases = (
            "crates/fraktor-actor/src/lib.rs",
            "crates/fraktor-actor/tests/unregistered_spec.rs",
            "crates/fraktor-stream/src/lib.rs",
        )
        for path in unregistered_cases:
            with self.subTest(unregistered=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                self.assert_gates("public-api", "license", "hygiene", "aislop")

    def test_docs_goals_change_selects_python_and_goal_complete_gate_test(self) -> None:
        self.write("docs/goals/g0a.md", "# goal\n")
        self.assert_gates("python", "ledger")
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertIn("uv run --with pyyaml python3 ledger/tools/goal_complete_gate_test.py", calls)
        self.assertNotIn("uv run --with pyyaml python3 ledger/tools/verify_red_test.py", calls)

    def test_io_adaptor_change_runs_io_adaptor_mbt_gate(self) -> None:
        for path in ("crates/fraktor-actor-adaptor-std/src/lib.rs", "crates/fraktor-actor-adaptor-tokio/src/lib.rs"):
            with self.subTest(path=path):
                self.git("reset", "-q", "--hard", "HEAD")
                self.git("clean", "-qfd", "--exclude=node_modules")
                self.write(path)
                self.assert_gates("public-api", "python", "license", "hygiene", "aislop")
                calls = self.log.read_text(encoding="utf-8").splitlines()
                self.assertIn("uv run python3 scripts/check_mbt_gate.py --io-adaptor", calls)

    def test_parallel_warmup_runs_before_gate_tasks_and_supports_serial_rollback(self) -> None:
        self.env["FAST_GATES_JOBS"] = "1"
        try:
            result = self.run_gates("--all", "--skip-aislop")
        finally:
            del self.env["FAST_GATES_JOBS"]
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("FAST_GATES_JOBS=1", result.stdout)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls[0], "prepare_pekko_source.sh ")
        self.assertEqual(calls[1], "uv run python3 -c pass")
        self.assertEqual(calls[2], "uv run --with pyyaml python3 -c import yaml")
        for gate in ("public-api", "python", "ledger", "license", "hygiene"):
            self.assertIn(GATE_COMMANDS[gate], calls)

    def test_docs_only_mode_runs_doc_checks_and_skips_unrelated_suites(self) -> None:
        (self.repo / "node_modules").rmdir()
        result = self.run_gates("--docs-only", ci=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
        expected_doc_calls = (
            "uv run python3 scripts/check_public_hygiene.py",
            "uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv",
            "uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py",
            "uv run --with pyyaml python3 scripts/check_pekko_differences.py",
            "uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 7",
            "uv run python3 ledger/tools/spec_port_gaps_guard.py",
            "uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check",
            "uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check",
            "uv run python3 ledger/tools/pekko_baseline.py check-refs",
            "uv run --with pyyaml python3 ledger/tools/goal_complete_gate.py --check-docs",
        )
        for cmd in expected_doc_calls:
            self.assertIn(cmd, calls)
        for skipped_cmd in (
            GATE_COMMANDS["public-api"],
            GATE_COMMANDS["python"],
            GATE_COMMANDS["hygiene"],
            GATE_COMMANDS["aislop"],
            "prepare_pekko_source.sh ",
            "uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml",
        ):
            self.assertNotIn(skipped_cmd, calls)

    def test_docs_only_mode_fails_closed_when_a_doc_check_fails(self) -> None:
        failing_uv = (
            "#!/bin/sh\n"
            'printf "%s %s\\n" "${0##*/}" "$*" >> "$GATE_LOG"\n'
            'case "$*" in\n'
            "  *scripts/check_public_hygiene.py*)\n"
            '    echo "public-hygiene-fail-marker" >&2\n'
            "    exit 1\n"
            "    ;;\n"
            "esac\n"
        )
        uv_stub = Path(self.env["PATH"].split(os.pathsep)[0]) / "uv"
        uv_stub.write_text(failing_uv, encoding="utf-8")
        uv_stub.chmod(0o755)
        result = self.run_gates("--docs-only", ci=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("public-hygiene-fail-marker", result.stderr)

    def test_negative_control_failing_parallel_step_fails_gate_and_prints_output(self) -> None:
        failing_uv = (
            "#!/bin/sh\n"
            'printf "%s %s\\n" "${0##*/}" "$*" >> "$GATE_LOG"\n'
            'case "$*" in\n'
            "  *scripts/check_src_hygiene.py*)\n"
            '    echo "hygiene-stdout-marker"\n'
            '    echo "hygiene-stderr-marker" >&2\n'
            "    exit 7\n"
            "    ;;\n"
            "esac\n"
        )
        uv_stub = Path(self.env["PATH"].split(os.pathsep)[0]) / "uv"
        uv_stub.write_text(failing_uv, encoding="utf-8")
        uv_stub.chmod(0o755)
        self.env["FAST_GATES_JOBS"] = "4"
        try:
            result = self.run_gates("--all", "--skip-aislop")
        finally:
            del self.env["FAST_GATES_JOBS"]
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("[FAIL] (hygiene) scripts/check_src_hygiene.py (exit=7", result.stderr)
        self.assertIn("hygiene-stdout-marker", result.stderr)
        self.assertIn("hygiene-stderr-marker", result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        for gate in ("public-api", "python", "ledger", "license", "hygiene"):
            self.assertIn(GATE_COMMANDS[gate], calls)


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
