#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Cancel the merge group runs whose group no longer exists (#1815).

GitHub deletes a merge group's `gh-readonly-queue/...` branch when the queue
regroups or when the group merges, but the group's runs keep going and hold
the self-hosted runners. Started by every new merge group, this cancels the
unfinished merge group runs, of every workflow, whose branch is gone and that
were created before this run. A run created later may belong to a branch the
API does not show yet, so it is left alone.

When the branches cannot be read, or the list is empty or misses this run's
own branch, nothing is cancelled and the job succeeds. Each branch is read
again just before its run is cancelled. Every cancelled run is written to the
job summary with whether its group was dropped or merged.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from retry_backoff import BackoffPolicy, BackoffSchedule  # noqa: E402

QUEUE_PREFIX = "gh-readonly-queue/"
UNFINISHED = ("queued", "in_progress", "waiting", "pending", "requested")
READ_ERRORS = (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError)


@dataclass(frozen=True)
class PollConfig:
    attempts: int = 3
    interval: float = 1.0
    sleep: Callable[[float], None] = time.sleep
    max_interval: float | None = None


@dataclass(frozen=True)
class Run:
    id: int
    name: str
    event: str
    status: str
    head_branch: str
    head_sha: str
    created_at: str
    conclusion: str | None = None

    @staticmethod
    def parse(raw: dict) -> "Run":
        return Run(
            id=raw["id"],
            name=raw.get("name") or "",
            event=raw["event"],
            status=raw["status"],
            head_branch=raw.get("head_branch") or "",
            head_sha=raw["head_sha"],
            created_at=raw["created_at"],
            conclusion=raw.get("conclusion"),
        )

    def is_stale(self, live_branches: set[str], own: "Run") -> bool:
        return (
            self.event == "merge_group"
            and self.status in UNFINISHED
            and self.id != own.id
            and self.created_at < own.created_at
            and self.head_branch.startswith(QUEUE_PREFIX)
            and self.head_branch not in live_branches
        )


def runs_to_cancel(runs: list[Run], live_branches: set[str], own: Run) -> list[Run]:
    if own.head_branch not in live_branches:
        return []
    return [run for run in runs if run.is_stale(live_branches, own)]


class GitHub:
    def __init__(self, repo: str):
        self.repo = repo

    def api(self, path: str, *args: str) -> object:
        out = subprocess.run(
            ["gh", "api", f"repos/{self.repo}/{path}", *args], capture_output=True, text=True, check=True
        ).stdout
        return json.loads(out) if out.strip() else None

    def pages(self, path: str) -> list:
        return self.api(path, "--paginate", "--slurp")

    def run(self, run_id: str) -> Run:
        return Run.parse(self.api(f"actions/runs/{run_id}"))

    def queue_branches(self, prefix: str = QUEUE_PREFIX) -> set[str]:
        refs = [ref for page in self.pages(f"git/matching-refs/heads/{prefix}") for ref in page]
        return {ref["ref"].removeprefix("refs/heads/") for ref in refs}

    def unfinished_merge_group_runs(self) -> list[Run]:
        runs = {}
        for status in UNFINISHED:
            for page in self.pages(f"actions/runs?event=merge_group&status={status}&per_page=100"):
                for raw in page["workflow_runs"]:
                    runs[raw["id"]] = Run.parse(raw)
        return list(runs.values())

    def branch_exists(self, branch: str) -> bool:
        return branch in self.queue_branches(branch)

    def merged(self, sha: str, default_branch: str) -> bool:
        status = self.api(f"compare/{sha}...{default_branch}")["status"]
        return status in ("ahead", "identical")

    def cancel(self, run_id: int) -> None:
        self.api(f"actions/runs/{run_id}/cancel", "-X", "POST")

    def force_cancel(self, run_id: int) -> None:
        self.api(f"actions/runs/{run_id}/force-cancel", "-X", "POST")


def wait_for_completion(github: GitHub, run_id: int, poll: PollConfig) -> Run:
    total = max(1, poll.attempts)
    cap = poll.max_interval if poll.max_interval is not None else max(poll.interval * 8.0, poll.interval)
    schedule = BackoffSchedule(
        BackoffPolicy(initial_delay=poll.interval, max_delay=cap, multiplier=2.0, max_attempts=total)
    )
    current = github.run(str(run_id))
    while current.status != "completed":
        delay = schedule.next_delay()
        if delay is None:
            return current
        if delay > 0:
            poll.sleep(delay)
        current = github.run(str(run_id))
    return current


def format_final_result(run: Run, *, forced: bool) -> str:
    if run.status != "completed":
        return f"止まらなかった（status={run.status}）"
    if run.conclusion == "cancelled":
        return "止めた（force-cancel）" if forced else "止めた"
    label = run.conclusion or "unknown"
    return f"完了（force-cancel・{label}）" if forced else f"完了（{label}）"


def cancel_and_verify(github: GitHub, run: Run, own: Run, poll: PollConfig) -> tuple[str, bool]:
    try:
        github.cancel(run.id)
    except subprocess.CalledProcessError as error:
        return f"止められなかった（{(error.stderr or '').strip()[:80]}）", False
    try:
        after_cancel = wait_for_completion(github, run.id, poll)
    except READ_ERRORS as error:
        return f"状態を読み直せなかった（{type(error).__name__}）", False
    if after_cancel.status == "completed":
        return format_final_result(after_cancel, forced=False), False
    try:
        live_now = github.queue_branches()
    except READ_ERRORS:
        return f"止めない（force-cancel 前の ref を取り直せなかった・status={after_cancel.status}）", True
    if own.head_branch not in live_now:
        return f"止めない（自グループの ref が無いため force-cancel しない・status={after_cancel.status}）", True
    if run.head_branch in live_now:
        return f"止めない（force-cancel 前に ref があった・status={after_cancel.status}）", False
    try:
        github.force_cancel(run.id)
    except subprocess.CalledProcessError as error:
        return f"force-cancel できなかった（{(error.stderr or '').strip()[:80]}）", False
    try:
        after_force = wait_for_completion(github, run.id, poll)
    except READ_ERRORS as error:
        return f"状態を読み直せなかった（force-cancel 後・{type(error).__name__}）", False
    return format_final_result(after_force, forced=True), False


def sweep(github: GitHub, own_id: str, default_branch: str, poll: PollConfig | None = None) -> list[str]:
    poll_cfg = poll or PollConfig()
    try:
        own = github.run(own_id)
        live = github.queue_branches()
        runs = github.unfinished_merge_group_runs()
    except READ_ERRORS as error:
        return [f"GitHub を読めなかったので、何も止めない（{type(error).__name__}）。"]
    if own.head_branch not in live:
        return [f"ref の一覧（{len(live)} 本）にこの run の `{own.head_branch}` が無いので、何も止めない。"]
    lines = ["| run | workflow | head_branch | 判定 | 結果 |", "|---|---|---|---|---|"]
    for run in runs_to_cancel(runs, live, own):
        try:
            if github.branch_exists(run.head_branch):
                lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | ref を取り直すとあった | 止めない |")
                continue
        except subprocess.CalledProcessError:
            lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | ref を取り直せなかった | 止めない |")
            continue
        try:
            reason = "マージ済みのグループ" if github.merged(run.head_sha, default_branch) else "消えたグループ"
        except (subprocess.CalledProcessError, KeyError, TypeError):
            reason = "ref が無い（マージ済みかは読めなかった）"
        result, stop_sweep = cancel_and_verify(github, run, own, poll_cfg)
        lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | {reason} | {result} |")
        if stop_sweep:
            break
    if len(lines) == 2:
        return [f"止める run は無い（ref {len(live)} 本、まだ終わっていない merge_group の run {len(runs)} 本）。"]
    return lines


def main() -> int:
    lines = sweep(GitHub(os.environ["GITHUB_REPOSITORY"]), os.environ["GITHUB_RUN_ID"], os.environ["DEFAULT_BRANCH"])
    text = "## 消えた merge group の run の取り消し（#1815）\n\n" + "\n".join(lines) + "\n"
    sys.stdout.write(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
