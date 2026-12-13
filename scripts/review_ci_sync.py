#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Cancel heavy pull_request CI on unresolved review threads and rerun on no-change resolution (#2082).

When a review bot leaves an unresolved thread on a PR head, the author almost
always pushes a new commit, making the in-flight pull_request CI for the old
HEAD pure runner waste. This script enforces a 5-condition AND safety boundary
before cancelling:
  1. run.event == "pull_request" (never merge_group, push, schedule, etc.)
  2. run.head_sha == PR's current headRefOid
  3. run.path in target heavy PR workflows (main-pr-ci, quint-verify, lean-verify)
  4. run.status in ("queued", "in_progress") and run.run_attempt == 1
  5. Fresh GraphQL check right before action: unresolved_threads > 0 and not isInMergeQueue

In the rare case where all review threads are resolved without pushing a new
commit, the script automatically reruns the cancelled attempt-1 pull_request
workflow runs for the current HEAD and reports `reran=true` / `reran_numbers`
so the workflow deterministically finalizes `Check unresolved comments` with
`wait_for_other_checks: "false"`.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from typing import Protocol

from review_ci_sync_queries import OPEN_PRS_QUERY, PR_STATE_QUERY

TARGET_WORKFLOW_PATHS = frozenset(
    {".github/workflows/main-pr-ci.yml", ".github/workflows/quint-verify.yml", ".github/workflows/lean-verify.yml"}
)
CANCELABLE_STATUSES = frozenset({"queued", "in_progress"})


@dataclass(frozen=True)
class PrState:
    number: int
    state: str
    head_sha: str
    is_in_merge_queue: bool
    unresolved_threads: int
    total_threads: int


@dataclass(frozen=True)
class WorkflowRun:
    id: int
    name: str
    path: str
    event: str
    head_sha: str
    status: str
    conclusion: str | None
    run_attempt: int

    @staticmethod
    def parse(raw: dict) -> "WorkflowRun":
        return WorkflowRun(
            id=int(raw["id"]),
            name=str(raw.get("name") or ""),
            path=str(raw.get("path") or ""),
            event=str(raw.get("event") or ""),
            head_sha=str(raw.get("head_sha") or ""),
            status=str(raw.get("status") or ""),
            conclusion=raw.get("conclusion"),
            run_attempt=int(raw.get("run_attempt") or 0),
        )


@dataclass(frozen=True)
class SyncOutcome:
    pr_number: int
    head_sha: str
    cancelled_ids: tuple[int, ...]
    reran_ids: tuple[int, ...]
    skipped_reason: str | None = None
    failed_ids: tuple[int, ...] = ()


class GitHubClient(Protocol):
    def pr_state(self, pr_number: int) -> PrState: ...
    def pr_workflow_runs(self, head_sha: str) -> list[WorkflowRun]: ...
    def cancel_run(self, run_id: int) -> None: ...
    def rerun(self, run_id: int) -> None: ...


def is_cancelable_run(pr: PrState, run: WorkflowRun) -> bool:
    """5-condition AND safety boundary for early cancellation."""
    return (
        pr.state == "OPEN"
        and bool(pr.head_sha)
        and run.event == "pull_request"
        and run.head_sha == pr.head_sha
        and run.path in TARGET_WORKFLOW_PATHS
        and run.status in CANCELABLE_STATUSES
        and run.run_attempt == 1
        and pr.unresolved_threads > 0
        and not pr.is_in_merge_queue
    )


def runs_to_cancel(pr: PrState, runs: list[WorkflowRun]) -> list[WorkflowRun]:
    return sorted((run for run in runs if is_cancelable_run(pr, run)), key=lambda run: run.id)


def is_rerunnable_pr(pr: PrState) -> bool:
    return (
        pr.state == "OPEN"
        and bool(pr.head_sha)
        and pr.unresolved_threads == 0
        and pr.total_threads > 0
        and not pr.is_in_merge_queue
    )


def runs_to_rerun(pr: PrState, runs: list[WorkflowRun]) -> list[WorkflowRun]:
    """Select the latest cancelled attempt-1 PR run per target workflow when all threads resolved."""
    if not is_rerunnable_pr(pr):
        return []
    by_workflow: dict[str, list[WorkflowRun]] = defaultdict(list)
    for run in runs:
        if run.event == "pull_request" and run.head_sha == pr.head_sha and run.path in TARGET_WORKFLOW_PATHS:
            by_workflow[run.path].append(run)
    selected: list[WorkflowRun] = []
    for group in by_workflow.values():
        if any(run.status in CANCELABLE_STATUSES for run in group):
            continue
        latest = max(group, key=lambda run: run.id)
        if latest.status == "completed" and latest.conclusion == "cancelled" and latest.run_attempt == 1:
            selected.append(latest)
    return sorted(selected, key=lambda run: run.id)


def sync_pr(github: GitHubClient, pr_number: int, allow_rerun: bool, expected_head: str = "") -> SyncOutcome:
    pr = github.pr_state(pr_number)
    if pr.state != "OPEN":
        return SyncOutcome(pr_number, pr.head_sha, (), (), f"PR state is {pr.state}")
    if expected_head and pr.head_sha != expected_head:
        return SyncOutcome(pr_number, pr.head_sha, (), (), "head changed after evaluation")
    runs = github.pr_workflow_runs(pr.head_sha)

    cancel_candidates = runs_to_cancel(pr, runs)
    if cancel_candidates:
        cancelled: list[int] = []
        failed: list[int] = []
        latest_head = pr.head_sha
        for run in cancel_candidates:
            try:
                fresh_pr = github.pr_state(pr_number)
            except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                print(f"::warning::PR #{pr_number} state re-check failed before cancel {run.id}: {error}")
                return SyncOutcome(
                    pr_number, latest_head, tuple(cancelled), (), "PR state read failed during cancel", tuple(failed)
                )
            latest_head = fresh_pr.head_sha
            if not is_cancelable_run(fresh_pr, run):
                if not cancelled and not failed:
                    return SyncOutcome(pr_number, latest_head, (), (), "PR state changed before cancel")
                return SyncOutcome(
                    pr_number, latest_head, tuple(cancelled), (), "PR state changed during cancel", tuple(failed)
                )
            try:
                github.cancel_run(run.id)
                cancelled.append(run.id)
            except subprocess.CalledProcessError as error:
                failed.append(run.id)
                print(f"::warning::PR #{pr_number} cancel run {run.id} failed: {error.stderr.strip()[:120]}")
        return SyncOutcome(pr_number, latest_head, tuple(cancelled), (), failed_ids=tuple(failed))

    if allow_rerun:
        rerun_candidates = runs_to_rerun(pr, runs)
        if rerun_candidates:
            reran: list[int] = []
            failed = []
            latest_head = pr.head_sha
            for run in rerun_candidates:
                try:
                    fresh_pr = github.pr_state(pr_number)
                except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
                    print(f"::warning::PR #{pr_number} state re-check failed before rerun {run.id}: {error}")
                    return SyncOutcome(
                        pr_number, latest_head, (), tuple(reran), "PR state read failed during rerun", tuple(failed)
                    )
                latest_head = fresh_pr.head_sha
                if not runs_to_rerun(fresh_pr, [run]):
                    if not reran and not failed:
                        return SyncOutcome(pr_number, latest_head, (), (), "PR state changed before rerun")
                    return SyncOutcome(
                        pr_number, latest_head, (), tuple(reran), "PR state changed during rerun", tuple(failed)
                    )
                try:
                    github.rerun(run.id)
                    reran.append(run.id)
                except subprocess.CalledProcessError as error:
                    failed.append(run.id)
                    print(f"::warning::PR #{pr_number} rerun {run.id} failed: {error.stderr.strip()[:120]}")
            return SyncOutcome(pr_number, latest_head, (), tuple(reran), failed_ids=tuple(failed))

    return SyncOutcome(pr_number, pr.head_sha, (), (), "no action needed")


class GhApiClient:
    def __init__(self, repo: str):
        self.repo = repo
        self.owner, self.name = repo.split("/", 1)

    def _run(self, *args: str) -> str:
        return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout

    def pr_state(self, pr_number: int) -> PrState:
        cursor: str | None = None
        state = ""
        head_sha = ""
        is_in_merge_queue = False
        total_threads = 0
        unresolved_threads = 0
        while True:
            args = [
                "api",
                "graphql",
                "-f",
                f"query={PR_STATE_QUERY}",
                "-F",
                f"owner={self.owner}",
                "-F",
                f"name={self.name}",
                "-F",
                f"number={pr_number}",
            ]
            if cursor:
                args += ["-F", f"cursor={cursor}"]
            payload = json.loads(self._run(*args))
            pr = payload["data"]["repository"]["pullRequest"]
            if pr is None:
                raise ValueError(f"PR #{pr_number} not found")
            state = str(pr.get("state") or "")
            head_sha = str(pr.get("headRefOid") or "")
            is_in_merge_queue = bool(pr.get("isInMergeQueue"))
            threads = pr["reviewThreads"]
            for node in threads["nodes"]:
                total_threads += 1
                if not node.get("isResolved"):
                    unresolved_threads += 1
            if not threads["pageInfo"]["hasNextPage"]:
                break
            cursor = threads["pageInfo"]["endCursor"]
        return PrState(
            number=pr_number,
            state=state,
            head_sha=head_sha,
            is_in_merge_queue=is_in_merge_queue,
            unresolved_threads=unresolved_threads,
            total_threads=total_threads,
        )

    def pr_workflow_runs(self, head_sha: str) -> list[WorkflowRun]:
        out = self._run(
            "api",
            "--paginate",
            "--slurp",
            f"repos/{self.repo}/actions/runs?head_sha={head_sha}&event=pull_request&per_page=100",
        )
        pages = json.loads(out) if out.strip() else []
        return [WorkflowRun.parse(raw) for page in pages for raw in page.get("workflow_runs", [])]

    def cancel_run(self, run_id: int) -> None:
        self._run("api", "-X", "POST", f"repos/{self.repo}/actions/runs/{run_id}/cancel")

    def rerun(self, run_id: int) -> None:
        self._run("api", "-X", "POST", f"repos/{self.repo}/actions/runs/{run_id}/rerun")

    def open_resolved_pr_numbers(self, base_branch: str = "main") -> list[int]:
        """List open PRs with all visible threads resolved and non-green rollup (for 10m rerun sweep)."""
        cursor: str | None = None
        selected: list[int] = []
        while True:
            args = [
                "api",
                "graphql",
                "-f",
                f"query={OPEN_PRS_QUERY}",
                "-F",
                f"owner={self.owner}",
                "-F",
                f"name={self.name}",
                "-F",
                f"base={base_branch}",
            ]
            if cursor:
                args += ["-F", f"cursor={cursor}"]
            payload = json.loads(self._run(*args))
            prs = payload["data"]["repository"]["pullRequests"]
            for node in prs["nodes"]:
                if node.get("isInMergeQueue"):
                    continue
                threads = node.get("reviewThreads") or {}
                total = int(threads.get("totalCount") or 0)
                if total == 0:
                    continue
                if any(not t.get("isResolved") for t in threads.get("nodes") or []):
                    continue
                commit_nodes = (node.get("commits") or {}).get("nodes") or []
                commit = (commit_nodes[0].get("commit") or {}) if commit_nodes else {}
                gate = (commit.get("status") or {}).get("context") or {}
                description = gate.get("description") or ""
                if gate.get("state") == "PENDING" and description.startswith("Waiting for the review bots until "):
                    continue
                rollup = commit.get("statusCheckRollup")
                if rollup and rollup.get("state") == "SUCCESS":
                    continue
                selected.append(int(node["number"]))
            if not prs["pageInfo"]["hasNextPage"]:
                break
            cursor = prs["pageInfo"]["endCursor"]
        return selected


def write_output(name: str, value: str) -> None:
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")


def parse_pr_numbers(single: str, json_list: str) -> list[int]:
    if single:
        return [int(single)]
    if json_list:
        parsed = json.loads(json_list)
        if not isinstance(parsed, list):
            raise ValueError("--prs-json must be a JSON array")
        return [int(item) for item in parsed]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--pr", default="", help="Single PR number to sync")
    parser.add_argument("--head", default="", help="Sync only if this SHA is still the PR head")
    parser.add_argument("--prs-json", default="", help="JSON array of PR numbers to sync")
    parser.add_argument(
        "--allow-rerun",
        action="store_true",
        help="Allow rerunning cancelled attempt-1 runs when all threads are resolved",
    )
    parser.add_argument(
        "--sweep-resolved",
        action="store_true",
        help="Also sweep open PRs whose threads are resolved and rollup is not SUCCESS",
    )
    parser.add_argument("--base-branch", default="main", help="Base branch for --sweep-resolved")
    args = parser.parse_args(argv)

    if not args.repo:
        print("::error::--repo or GITHUB_REPOSITORY is required", file=sys.stderr)
        return 1

    try:
        pr_numbers = parse_pr_numbers(args.pr, args.prs_json)
    except (ValueError, json.JSONDecodeError) as error:
        print(f"::warning::invalid PR input, skipping CI sync: {error}")
        write_output("reran", "false")
        write_output("reran_numbers", "[]")
        write_output("cancelled_count", "0")
        write_output("reran_count", "0")
        return 0

    client = GhApiClient(args.repo)
    if args.sweep_resolved:
        try:
            swept = client.open_resolved_pr_numbers(base_branch=args.base_branch)
        except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
            print(f"::warning::sweep-resolved skipped due to API read error: {error}")
            swept = []
        pr_numbers = list(dict.fromkeys([*pr_numbers, *swept]))
    total_cancelled = 0
    total_reran = 0
    reran_prs: list[str] = []

    for number in pr_numbers:
        try:
            outcome = sync_pr(client, number, allow_rerun=args.allow_rerun, expected_head=args.head)
        except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
            print(f"::warning::PR #{number} CI sync skipped due to API read error: {error}")
            continue
        total_cancelled += len(outcome.cancelled_ids)
        total_reran += len(outcome.reran_ids)
        if outcome.reran_ids:
            reran_prs.append(str(number))
        print(
            f"PR #{number} ({outcome.head_sha[:9]}): "
            f"cancelled={list(outcome.cancelled_ids)} reran={list(outcome.reran_ids)}"
            + (f" failed={list(outcome.failed_ids)}" if outcome.failed_ids else "")
            + (f" ({outcome.skipped_reason})" if outcome.skipped_reason else "")
        )

    if args.pr:
        write_output("pr", str(pr_numbers[0]))
    write_output("cancelled_count", str(total_cancelled))
    write_output("reran_count", str(total_reran))
    write_output("reran", "true" if total_reran > 0 else "false")
    write_output("reran_numbers", json.dumps(reran_prs, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
