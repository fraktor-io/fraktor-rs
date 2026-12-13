#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which jobs outside ci.yml's check job scripts/check_pr.sh runs for a change (#1960)."""

from __future__ import annotations

import re
import subprocess
import sys
import unittest
from fnmatch import fnmatchcase
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_workflows_check_pr  # noqa: E402
import select_check_pr_jobs  # noqa: E402
import select_rust_scope  # noqa: E402
from select_check_pr_jobs import JOBS, Inputs, select_jobs  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CHECK_PR = ROOT / "scripts" / "check_pr.sh"
KERNEL_JOBS = ["kernel-no-std", "condition-one-coverage", "fsm-timer-scan-coverage"]
# The paths #1976 changed, but for its fix of scripts/condition_one_coverage.py:
# the change to the sender of publish that moved condition 1's counts and
# reached merge_group, where condition-one-coverage failed.
PR_1976 = (
    "crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_handle.rs",
    "crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs",
    "crates/fraktor-actor-kernel/src/kernel/dispatch/manual_executor.rs",
    "crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs",
    "crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs",
    "crates/fraktor-actor-kernel/src/kernel/executor/boundary_gate.rs",
    "crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs",
    "crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs",
    "crates/fraktor-actor/specs/event_stream_subscriptions.qnt",
    "ledger/mbt-targets/bug-1810.json",
    "mbt-replays/event-stream-subscriptions-no-sender.json",
)
# The workspaces each job builds, whose path dependencies into crates/ its inputs have to cover.
TOOL_MANIFESTS = {
    "kernel-no-std": ("tools/kernel-source-tests", "tools/kernel-test-host"),
    "condition-one-coverage": ("tools/kernel-source-tests", "tools/kernel-test-host"),
    "fsm-timer-scan-coverage": ("tools/kernel-source-tests", "tools/kernel-test-host"),
    "id-allocator": ("scripts/issue-263/irq-model",),
    "execution-host-link-check": ("tools/execution-host-link-check",),
    "embedded-link-check": ("tools/embedded-link-check",),
}
PATH_DEPENDENCY = re.compile(r'path\s*=\s*"([^"]+)"')


def graph() -> dict[str, tuple[str, set[str]]]:
    return select_rust_scope.workspace_graph()


def jobs_for(paths: list[str]) -> list[str]:
    scope = select_rust_scope.scope_for_paths(paths, graph())
    if scope is None:
        return select_jobs(paths, select_rust_scope.ALL)
    return select_jobs(paths, scope if isinstance(scope, str) else " ".join(sorted(scope)))


def depends_on(name: str, crate: str, workspace: dict[str, tuple[str, set[str]]]) -> bool:
    seen, todo = set(), [name]
    while todo:
        current = todo.pop()
        if current == crate:
            return True
        if current not in seen:
            seen.add(current)
            todo.extend(workspace[current][1])
    return False


class SelectJobsTest(unittest.TestCase):
    def test_the_change_of_1976_selects_condition_one_coverage(self):
        self.assertIn("condition-one-coverage", jobs_for(list(PR_1976)))

    def test_a_crate_outside_the_kernel_graph_selects_no_kernel_job(self):
        self.assertEqual(jobs_for(["crates/fraktor-actor-typed/src/lib.rs"]), [])

    def test_a_change_without_rust_selects_nothing(self):
        self.assertEqual(jobs_for(["docs/guides/README.md", "scripts/check_pr_entry_test.py"]), [])

    def test_a_port_change_selects_every_job_on_the_kernel(self):
        self.assertEqual(
            jobs_for(["crates/fraktor-actor-port/src/lib.rs"]),
            [*KERNEL_JOBS, "execution-host-link-check", "embedded-link-check"],
        )

    def test_a_tool_alone_selects_its_job(self):
        cases = {
            "tools/kernel-test-host/src/lib.rs": KERNEL_JOBS,
            "scripts/condition_one_coverage.py": ["condition-one-coverage"],
            "scripts/fsm_timer_scan_coverage.py": ["fsm-timer-scan-coverage"],
            "scripts/issue-263/irq.rs": ["id-allocator"],
            "tools/execution-host-link-check/deadline/src/main.rs": ["execution-host-link-check"],
            "tools/embedded-link-check/check.py": ["embedded-link-check"],
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(jobs_for([path]), expected)

    def test_the_counter_the_model_compiles_selects_id_allocator(self):
        self.assertIn("id-allocator", jobs_for(["crates/fraktor-actor-kernel/src/kernel/id_allocator.rs"]))
        self.assertNotIn("id-allocator", jobs_for(["crates/fraktor-actor-kernel/src/kernel/event/event_stream_bus.rs"]))

    def test_traces_the_kernel_reads_select_the_kernel_jobs(self):
        self.assertEqual(jobs_for(["crates/fraktor-actor/tests/retry_traces.json"])[:3], KERNEL_JOBS)

    def test_the_whole_workspace_selects_every_job(self):
        self.assertEqual(select_jobs([], select_rust_scope.ALL), list(JOBS))

    def test_the_jobs_are_the_ones_check_workflows_runs_here(self):
        local = {
            row.split(" (")[0]
            for row, (kind, _) in check_workflows_check_pr.JOBS.items()
            if kind == check_workflows_check_pr.LOCAL
        }
        # fast-gates and docs-check run the fast gates, which check_pr.sh runs for every change like the check job.
        self.assertEqual(set(JOBS), local - {"check", "fast-gates", "docs-check", "no-std-reentry"})

    def test_the_inputs_cover_the_path_dependencies_of_each_job(self):
        workspace = graph()
        directories = {directory: name for name, (directory, _) in workspace.items()}
        for job, roots in TOOL_MANIFESTS.items():
            for root in roots:
                for manifest in (ROOT / root).rglob("Cargo.toml"):
                    if "target" in manifest.relative_to(ROOT).parts:
                        continue
                    for dependency in PATH_DEPENDENCY.findall(manifest.read_text(encoding="utf-8")):
                        target = (manifest.parent / dependency).resolve().relative_to(ROOT.resolve()).as_posix()
                        crate = directories.get(target)
                        if crate is None:
                            continue
                        with self.subTest(job=job, manifest=str(manifest.relative_to(ROOT)), crate=crate):
                            self.assertTrue(
                                any(depends_on(name, crate, workspace) for name in JOBS[job].crates),
                                f"{crate} is not among the crates of {job} or their dependencies",
                            )

    def test_every_path_input_exists(self):
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=ROOT, check=True, capture_output=True, text=True
        ).stdout.split()
        for job, inputs in JOBS.items():
            for pattern in inputs.paths:
                with self.subTest(job=job, pattern=pattern):
                    self.assertTrue(any(fnmatchcase(path, pattern) for path in tracked), pattern)


class CheckPrRunsTheSelectedJobsTest(unittest.TestCase):
    """check_pr.sh, under the stand-in cargo, runs what the selection names for #1976's change.

    The negative control is a table that knows condition-one-coverage only by
    its script, as a selection by paths alone would: it lets #1976 through.
    """

    def runs(self, jobs: list[str]) -> tuple[list, list[str]]:
        scope = " ".join(sorted(select_rust_scope.scope_for_paths(list(PR_1976), graph())))
        calls, scripts = check_workflows_check_pr.check_pr_run(CHECK_PR, scope=scope, jobs=" ".join(jobs))
        coverage = [
            (flags, call)
            for flags, call in calls
            if flags == "-C instrument-coverage" and "tools/kernel-source-tests/Cargo.toml" in call
        ]
        return coverage, scripts

    def test_the_change_of_1976_counts_the_clones_with_coverage(self):
        coverage, scripts = self.runs(jobs_for(list(PR_1976)))
        self.assertEqual(len(coverage), 1)
        self.assertIn("scripts/condition_one_coverage.py", scripts)

    def test_a_selection_by_the_script_alone_lets_1976_through(self):
        by_script = {**JOBS, "condition-one-coverage": Inputs(paths=("scripts/condition_one_coverage.py",))}
        with mock.patch.dict(select_check_pr_jobs.JOBS, by_script, clear=True):
            jobs = jobs_for(list(PR_1976))
        self.assertNotIn("condition-one-coverage", jobs)
        self.assertNotIn("scripts/condition_one_coverage.py", self.runs(jobs)[1])


if __name__ == "__main__":
    unittest.main()
