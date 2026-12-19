#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which crates scripts/check_pr.sh selects for a change (#1317)."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import select_rust_scope  # noqa: E402
from select_rust_scope import SYN_CHECK, replay_sources, scope_for_paths  # noqa: E402

GRAPH = {
    "fraktor-actor-port": ("crates/fraktor-actor-port", set()),
    "fraktor-actor-kernel": ("crates/fraktor-actor-kernel", {"fraktor-actor-port"}),
    "fraktor-actor-typed": ("crates/fraktor-actor-typed", {"fraktor-actor-kernel"}),
    "fraktor-actor": ("crates/fraktor-actor", {"fraktor-actor-kernel", "fraktor-actor-port", "fraktor-testkit"}),
    "fraktor-testkit": ("crates/fraktor-testkit", {"fraktor-actor", "fraktor-actor-kernel"}),
    "fraktor-testkit-typed": ("crates/fraktor-testkit-typed", {"fraktor-actor-kernel", "fraktor-actor-typed"}),
}


class SelectRustScopeTest(unittest.TestCase):
    def test_changed_crate_pulls_in_its_dependents_transitively(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-kernel/src/lib.rs"], GRAPH),
            {
                "fraktor-actor-kernel",
                "fraktor-actor-typed",
                "fraktor-actor",
                "fraktor-testkit",
                "fraktor-testkit-typed",
            },
        )

    def test_dev_dependency_cycle_selects_both_crates_only(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-testkit/src/lib.rs"], GRAPH), {"fraktor-testkit", "fraktor-actor"}
        )

    def test_crate_name_prefix_is_not_ownership(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-typed/tests/a.rs"], GRAPH),
            {"fraktor-actor-typed", "fraktor-testkit-typed"},
        )

    def test_non_rust_changes_select_nothing(self) -> None:
        self.assertEqual(
            scope_for_paths(
                [
                    "docs/pekko-differences/1511.yaml",
                    "ledger/nodes.yaml",
                    "scripts/check_pr.sh",
                    "docs/design/issue-206-file-origin.tsv",
                    "docs/baseline/v2.0.0-undocumented-nodes.tsv",
                    "quint-verify/switch.json",
                    "mbt-replays/stash-overflow.json",
                    "ledger/mbt-targets/bug-708.json",
                    "tools/kernel-loom-tests/src/lib.rs",
                    "NOTICE",
                ],
                GRAPH,
            ),
            set(),
        )

    def test_inputs_outside_the_cargo_graph_select_the_whole_workspace(self) -> None:
        for path in (
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            "tools/syn-check/src/main.rs",
            "tools/xtask/draft-ready/src/lib.rs",
            "tools/xtask/draft-ready/tests/decisions.json",
            "tools/actor-architecture/tests/dependency_directions/main.rs",
            "tools/no-std-reentry-verify/src/lib.rs",
            "tools/no-test-support-verify/src/lib.rs",
            "docs/design/specs/frequency_sketch_test.qnt",
            "crates/stray.txt",
            "scripts/check_crate_dependencies.py",
            "scripts/check_execution_host_definers_test.py",
            "scripts/check_kernel_source_tests_manifest.py",
            "tools/xtask/tests/workflows.json",
            "tools/xtask/observe.py",
        ):
            with self.subTest(path=path):
                self.assertIsNone(scope_for_paths(["crates/fraktor-actor-port/src/lib.rs", path], GRAPH))

    def test_the_quint_shards_model_and_its_python_select_the_whole_workspace(self) -> None:
        # check_pr.sh replays quint_shards.qnt and compares the model with the planners only in a non-empty scope.
        for path in (
            "tools/quint-shards-domain/src/domain/shard_plan.rs",
            "tools/quint-shards-domain/tests/quint_shards_traces.json",
            "scripts/quint_pr_shards.py",
            "scripts/quint_empty_shards.py",
            "scripts/quint_changes.py",
        ):
            with self.subTest(path=path):
                self.assertIsNone(scope_for_paths([path], GRAPH))

    def test_syn_check_alone_selects_only_the_syn_check_runs(self) -> None:
        self.assertEqual(
            scope_for_paths(["tools/syn-check/src/main.rs", "tools/syn-check/notes/x.md", "docs/a.md"], GRAPH),
            SYN_CHECK,
        )
        self.assertEqual(scope_for_paths(["scripts/syn_check_at_base.sh"], GRAPH), SYN_CHECK)

    def test_a_cohesion_lock_change_selects_a_scope_that_runs_the_base_checker(self) -> None:
        # check_pr.sh runs `syn checker at the base` only in the `syn-check` and `all` scopes (#1077).
        lock = "tools/syn-check/cohesion.lock"
        self.assertEqual(scope_for_paths([lock], GRAPH), SYN_CHECK)
        self.assertEqual(scope_for_paths([lock, "docs/a.md"], GRAPH), SYN_CHECK)
        self.assertIsNone(scope_for_paths([lock, "crates/fraktor-actor-port/src/lib.rs"], GRAPH))

    def test_api_coverage_ledger_does_not_expand_rust_scope(self) -> None:
        ledger = [
            "docs/verification/public-api-baseline.sha256",
            "docs/verification/public-api-coverage.tsv",
            "docs/verification/public-api-evidence.json",
        ]
        self.assertEqual(scope_for_paths(ledger, GRAPH), set())
        self.assertEqual(scope_for_paths([*ledger, "tools/syn-check/src/pub_api.rs"], GRAPH), SYN_CHECK)

    def test_syn_check_with_anything_rust_selects_the_whole_workspace(self) -> None:
        for path in (
            "crates/fraktor-actor-port/src/lib.rs",
            "Cargo.lock",
            "tools/actor-architecture/src/lib.rs",
            "scripts/check_crate_dependencies.py",
            "crates/stray.txt",
        ):
            for order in ((path, "tools/syn-check/src/main.rs"), ("tools/syn-check/src/main.rs", path)):
                with self.subTest(order=order):
                    self.assertIsNone(scope_for_paths(list(order), GRAPH))

    def test_a_qnt_spec_is_a_rust_input_of_its_crate(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-typed/specs/x.qnt"], GRAPH),
            {"fraktor-actor-typed", "fraktor-testkit-typed"},
        )

    def test_traces_the_kernel_reads_select_the_kernel(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor/tests/retry_traces.json"], GRAPH),
            set(GRAPH) - {"fraktor-actor-port"},
        )
        self.assertNotIn("fraktor-actor-kernel", scope_for_paths(["crates/fraktor-actor/tests/retry_test.rs"], GRAPH))

    def test_a_replay_registration_names_the_test_it_checks(self) -> None:
        rows = {
            "mbt-replays/a.json": '{"source": "crates/fraktor-actor-kernel/src/kernel/a_mbt_test.rs", "job": "kernel-no-std"}',
            "mbt-replays/broken.json": "{",
            "mbt-replays/gone.json": None,
            "ledger/mbt-targets/a.json": '{"source": "crates/fraktor-actor-typed/src/lib.rs"}',
        }
        self.assertEqual(replay_sources(rows, rows.get), {"crates/fraktor-actor-kernel/src/kernel/a_mbt_test.rs"})

    def test_workspace_member_outside_crates_selects_the_whole_workspace(self) -> None:
        graph = {**GRAPH, "fraktor-examples": ("examples", {"fraktor-actor", "fraktor-actor-kernel"})}
        self.assertIsNone(scope_for_paths(["examples/examples/smoke_hello.rs"], graph))

    def test_syn_check_dirs_resolves_crates_and_examples_members_and_skips_other_members(self) -> None:
        graph = {
            **GRAPH,
            "fraktor-examples": ("examples", {"fraktor-actor", "fraktor-actor-kernel"}),
            "fraktor-renamed": ("crates/renamed-dir", set()),
            "fraktor-tool": ("tools/other", set()),
        }
        self.assertEqual(
            select_rust_scope.syn_check_dirs_for_packages(
                ["fraktor-actor-kernel", "fraktor-examples", "fraktor-renamed", "fraktor-tool"], graph
            ),
            ["crates/fraktor-actor-kernel", "crates/renamed-dir", "examples"],
        )
        with self.assertRaises(ValueError):
            select_rust_scope.syn_check_dirs_for_packages(["no-such-crate"], graph)

    def test_workspace_manifest_members_resolve_to_existing_syn_check_dirs(self) -> None:
        root_manifest = tomllib.loads((REPO_ROOT / "Cargo.toml").read_text(encoding="utf-8"))
        graph: dict[str, tuple[str, set[str]]] = {}
        for member in root_manifest["workspace"]["members"]:
            pkg = tomllib.loads((REPO_ROOT / member / "Cargo.toml").read_text(encoding="utf-8"))["package"]["name"]
            graph[pkg] = (member, set())

        self.assertEqual(graph.get("fraktor-examples"), ("examples", set()))
        resolved = select_rust_scope.syn_check_dirs_for_packages(graph.keys(), graph)
        for directory in resolved:
            self.assertTrue((REPO_ROOT / directory).is_dir(), f"missing directory: {directory}")

        expected_dirs = sorted(
            [
                *(
                    path.relative_to(REPO_ROOT).as_posix()
                    for path in (REPO_ROOT / "crates").iterdir()
                    if path.is_dir() and any(entry.name != "specs" or not entry.is_dir() for entry in path.iterdir())
                ),
                "examples",
            ]
        )
        self.assertEqual(resolved, expected_dirs)

    def test_check_pr_scoped_run_with_fraktor_examples_passes_crates_and_examples_to_syn_check(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            scripts_dir = repo / "scripts"
            scripts_dir.mkdir(parents=True)
            (repo / "crates" / "fraktor-actor-kernel").mkdir(parents=True)
            (repo / "examples").mkdir(parents=True)
            shutil.copy(SCRIPTS / "check_pr.sh", scripts_dir / "check_pr.sh")
            shutil.copy(SCRIPTS / "syn_check.sh", scripts_dir / "syn_check.sh")

            self._setup_check_pr_stubs(root, scripts_dir)
            cargo_log = root / "cargo.log"
            env = {
                "PATH": f"{root / 'bin'}:/usr/bin:/bin",
                "HOME": str(root),
                "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"),
                "STUB_CARGO_LOG": str(cargo_log),
            }
            result = subprocess.run(
                ["bash", str(scripts_dir / "check_pr.sh")],
                cwd=repo,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            calls = cargo_log.read_text(encoding="utf-8").splitlines()
            self.assertTrue(any("clippy" in line and "-p fraktor-examples" in line for line in calls), calls)
            self.assertIn("cargo test -j 2 --locked --manifest-path tools/syn-check/Cargo.toml", calls)
            syn_calls = [line for line in calls if "tools/syn-check/Cargo.toml" in line and "--format text" in line]
            self.assertEqual(len(syn_calls), 1, syn_calls)
            self.assertTrue(syn_calls[0].endswith("--format text crates/fraktor-actor-kernel examples"), syn_calls)

    @staticmethod
    def _write_exec(path: Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def _setup_check_pr_stubs(self, root: Path, scripts_dir: Path) -> None:
        for name in (
            "local_rust_pause_guard.py",
            "select_check_pr_jobs.py",
            "check_crate_dependencies_test.py",
            "check_crate_dependencies.py",
            "check_execution_host_definers_test.py",
            "check_execution_host_definers.py",
            "check_kernel_source_tests_manifest_test.py",
            "check_kernel_source_tests_manifest.py",
        ):
            self._write_exec(scripts_dir / name, "pass\n")
        self._write_exec(scripts_dir / "check_fast_gates.sh", "#!/bin/sh\nexit 0\n")
        self._write_exec(scripts_dir / "select_formal_targets.py", "print('{\"targets\": []}')\n")
        differential = scripts_dir.parent / "tools" / "quint-shards-domain" / "differential.py"
        differential.parent.mkdir(parents=True)
        self._write_exec(differential, "pass\n")
        self._write_exec(
            scripts_dir / "mbt_test_selection.py",
            "import subprocess, sys\n"
            "if '--' in sys.argv:\n"
            "    sys.exit(subprocess.run(sys.argv[sys.argv.index('--') + 1:]).returncode)\n",
        )
        self._write_exec(
            scripts_dir / "select_rust_scope.py",
            f"import sys\nsys.path.insert(0, {str(SCRIPTS)!r})\nimport select_rust_scope\n"
            "GRAPH = {\n"
            "    'fraktor-actor-kernel': ('crates/fraktor-actor-kernel', set()),\n"
            "    'fraktor-examples': ('examples', {'fraktor-actor-kernel'}),\n"
            "}\n"
            "if '--syn-check-dirs' in sys.argv:\n"
            "    pkgs = sys.argv[sys.argv.index('--syn-check-dirs') + 1:]\n"
            "    for d in select_rust_scope.syn_check_dirs_for_packages(pkgs, GRAPH):\n"
            "        print(d)\n"
            "else:\n"
            "    print('fraktor-actor-kernel fraktor-examples')\n",
        )
        bin_dir = root / "bin"
        bin_dir.mkdir()
        os.symlink(sys.executable, bin_dir / "python3")
        self._write_exec(bin_dir / "rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n")
        self._write_exec(
            bin_dir / "git",
            "#!/bin/sh\n"
            'if [ "$1" = "rev-parse" ]; then echo deadbeef; exit 0; fi\n'
            'if [ "$1" = "grep" ]; then exit 1; fi\n'
            "exit 0\n",
        )
        self._write_exec(
            bin_dir / "cargo",
            "#!/bin/sh\n"
            'printf "cargo %s\\n" "$*" >> "$STUB_CARGO_LOG"\n'
            'case "$*" in\n'
            "  *tools/syn-check/Cargo.toml*--format\\ json*)\n"
            "    for last; do :; done\n"
            '    if [ ! -d "$last" ]; then\n'
            '      echo "$last: No such file or directory" >&2\n'
            "      exit 1\n"
            "    fi\n"
            "    ;;\n"
            "esac\n"
            "exit 0\n",
        )


if __name__ == "__main__":
    unittest.main()
