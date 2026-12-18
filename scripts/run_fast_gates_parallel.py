#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run independent fast-gate commands in parallel with LPT scheduling and resource isolation."""

from __future__ import annotations

import os
import queue
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

DEFAULT_MAX_JOBS = 4

# Approximate durations (seconds) used for Longest-Processing-Time-First scheduling.
TASK_WEIGHTS: dict[str, int] = {
    "ledger/tools/verify_green_test.py": 95,
    "scripts/bug_pr_mbt_test.py": 55,
    "ledger/tools/goal_complete_gate_test.py": 45,
    "ledger/tools/goal_complete_gate_lineage_test.py": 45,
    "ledger/tools/goal_complete_gate_discovery_test.py": 45,
    "ledger/tools/goal_complete_gate_markdown_test.py": 45,
    "scripts/check_fast_gates_test.py": 45,
    "ledger/tools/verify_red_test.py": 40,
    "scripts/check_workflows_test.py": 35,
    "ledger/tools/pekko_baseline_test.py": 25,
    "scripts/actor_internal_hook_test.py": 20,
    "scripts/select_fast_gates_audit_test.py": 20,
    "scripts/check_public_api_verif_coverage.py": 15,
    "scripts/check_public_api_verif_coverage_test.py": 15,
    "scripts/check_test_time_factor.py": 15,
    "scripts/check_test_time_factor_test.py": 15,
}

# Tasks that invoke real cargo/rustc and must not contend concurrently on target/ or Cargo locks.
CARGO_TASKS: frozenset[str] = frozenset(
    {
        "scripts/check_public_api_verif_coverage.py",
        "scripts/check_public_api_verif_coverage_test.py",
        "scripts/check_test_time_factor.py",
        "scripts/check_test_time_factor_test.py",
        "ledger/tools/verify_green_test.py",
        "ledger/tools/cargo_test_target_test.py",
        "scripts/actor_internal_hook_test.py",
        ".github/tests/test_release_workflow_shape.py",
        "scripts/check_crate_packaging.py",
        "scripts/check_crate_packaging_test.py",
    }
)


@dataclass(frozen=True)
class GateTask:
    """One executable fast-gate command."""

    gate: str
    label: str
    command: tuple[str, ...]
    weight: int = 1
    resource: str | None = None


@dataclass(frozen=True)
class TaskResult:
    """Outcome of running one GateTask."""

    task: GateTask
    returncode: int
    stdout: str
    stderr: str
    elapsed: float


def resolve_jobs(raw: str | None = None, cpu_count: int | None = None) -> int:
    """Resolve worker count: default min(4, nproc), or explicit positive integer override."""
    if raw is None or not raw.strip():
        cpus = cpu_count if cpu_count is not None else (os.cpu_count() or 1)
        return min(DEFAULT_MAX_JOBS, max(1, cpus))
    try:
        value = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"FAST_GATES_JOBS must be a positive integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"FAST_GATES_JOBS must be >= 1, got {value}")
    return value


def parse_tasks(text: str) -> list[GateTask]:
    """Parse tab-separated `<gate>\\t<label>\\t<arg1>[\\t<arg2>...]` lines into GateTask objects."""
    tasks: list[GateTask] = []
    for line_no, raw_line in enumerate(text.splitlines(), 1):
        if not raw_line.strip():
            continue
        parts = raw_line.split("\t")
        if len(parts) < 3 or not parts[0] or not parts[1] or not parts[2]:
            raise ValueError(f"invalid task manifest line {line_no}: expected gate, label, and command")
        gate, label, command = parts[0], parts[1], tuple(parts[2:])
        weight = TASK_WEIGHTS.get(label, 1)
        resource = "cargo" if label in CARGO_TASKS else None
        tasks.append(GateTask(gate=gate, label=label, command=command, weight=weight, resource=resource))
    return tasks


def order_lpt(tasks: list[GateTask]) -> list[GateTask]:
    """Order tasks by descending weight, preserving input order on ties."""
    indexed = list(enumerate(tasks))
    indexed.sort(key=lambda item: (-item[1].weight, item[0]))
    return [task for _, task in indexed]


def execute_task(task: GateTask) -> TaskResult:
    """Run one GateTask subprocess with buffered output."""
    started = time.monotonic()
    try:
        completed = subprocess.run(task.command, capture_output=True, text=True, errors="replace", check=False)
    except OSError as exc:
        elapsed = time.monotonic() - started
        return TaskResult(task=task, returncode=127, stdout="", stderr=f"{exc}\n", elapsed=elapsed)
    except Exception as exc:
        elapsed = time.monotonic() - started
        return TaskResult(
            task=task, returncode=1, stdout="", stderr=f"worker error ({type(exc).__name__}): {exc}\n", elapsed=elapsed
        )
    elapsed = time.monotonic() - started
    return TaskResult(
        task=task, returncode=completed.returncode, stdout=completed.stdout, stderr=completed.stderr, elapsed=elapsed
    )


def report_result(result: TaskResult) -> None:
    """Print deterministic status and full captured output on failure."""
    if result.returncode == 0:
        sys.stdout.write(f"[PASS] ({result.task.gate}) {result.task.label} ({result.elapsed:.2f}s)\n")
        sys.stdout.flush()
        return
    sys.stderr.write(
        f"[FAIL] ({result.task.gate}) {result.task.label} (exit={result.returncode}, {result.elapsed:.2f}s)\n"
    )
    if result.stdout:
        sys.stderr.write(f"--- stdout: {result.task.label} ---\n{result.stdout}")
        if not result.stdout.endswith("\n"):
            sys.stderr.write("\n")
    if result.stderr:
        sys.stderr.write(f"--- stderr: {result.task.label} ---\n{result.stderr}")
        if not result.stderr.endswith("\n"):
            sys.stderr.write("\n")
    sys.stderr.flush()


def _pop_ready_task(pending: list[GateTask], busy_resources: set[str]) -> GateTask | None:
    for idx, task in enumerate(pending):
        if task.resource is None or task.resource not in busy_resources:
            return pending.pop(idx)
    return None


def run_serial(tasks: list[GateTask]) -> list[TaskResult]:
    """Run tasks serially in order."""
    results: list[TaskResult] = []
    for task in tasks:
        result = execute_task(task)
        report_result(result)
        results.append(result)
    return results


def run_parallel(tasks: list[GateTask], jobs: int) -> list[TaskResult]:
    """Run tasks across up to `jobs` worker threads with LPT dispatch and resource locks."""
    pending = list(tasks)
    results: list[TaskResult] = []
    busy_resources: set[str] = set()
    done: queue.Queue[TaskResult] = queue.Queue()
    in_flight = 0

    def _run_and_enqueue(task: GateTask) -> None:
        started = time.monotonic()
        try:
            result = execute_task(task)
        except Exception as exc:
            result = TaskResult(
                task=task,
                returncode=1,
                stdout="",
                stderr=f"worker error ({type(exc).__name__}): {exc}\n",
                elapsed=time.monotonic() - started,
            )
        done.put(result)

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        while pending or in_flight > 0:
            while in_flight < jobs and pending:
                next_task = _pop_ready_task(pending, busy_resources)
                if next_task is None:
                    break
                if next_task.resource is not None:
                    busy_resources.add(next_task.resource)
                in_flight += 1
                pool.submit(_run_and_enqueue, next_task)
            if in_flight == 0:
                raise RuntimeError("scheduler deadlock: pending tasks remain with no runnable worker")
            result = done.get()
            in_flight -= 1
            if result.task.resource is not None:
                busy_resources.discard(result.task.resource)
            report_result(result)
            results.append(result)
    return results


def run_tasks(tasks: list[GateTask], jobs: int) -> int:
    """Execute all tasks and return 0 only if every task succeeded and none were dropped."""
    if not tasks:
        return 0
    started = time.monotonic()
    ordered = order_lpt(tasks)
    effective_jobs = min(jobs, len(ordered))
    sys.stdout.write(f"fast gates runner: scheduling {len(ordered)} tasks with FAST_GATES_JOBS={effective_jobs}\n")
    sys.stdout.flush()
    results = run_serial(ordered) if effective_jobs == 1 else run_parallel(ordered, effective_jobs)
    elapsed = time.monotonic() - started
    failed = [result for result in results if result.returncode != 0]
    passed = len(results) - len(failed)
    sys.stdout.write(
        f"fast gates runner: {passed}/{len(ordered)} passed, {len(failed)} failed "
        f"(jobs={effective_jobs}, elapsed={elapsed:.2f}s)\n"
    )
    sys.stdout.flush()
    if len(results) != len(ordered):
        sys.stderr.write(f"error: expected {len(ordered)} task results, got {len(results)}\n")
        return 1
    if failed:
        names = ", ".join(result.task.label for result in failed)
        sys.stderr.write(f"error: fast gates failed ({len(failed)}): {names}\n")
        return 1
    return 0


def main() -> int:
    """CLI entry point reading the task manifest from stdin."""
    try:
        jobs = resolve_jobs(os.environ.get("FAST_GATES_JOBS"))
        tasks = parse_tasks(sys.stdin.read())
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2
    return run_tasks(tasks, jobs)


if __name__ == "__main__":
    sys.exit(main())
