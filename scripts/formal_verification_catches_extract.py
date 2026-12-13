#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Classify failed GitHub Actions runs/logs into formal-verification catch candidates."""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

EVENT_STAGE = {"pull_request": "ci-pr", "merge_group": "ci-merge-group", "schedule": "post-merge", "push": "ci-pr"}

MAIN_BRANCH = "main"

# A branch or ref that is main itself: `main`, or a ref that points at it.
MAIN_REF_RE = re.compile(r"^refs/heads/main$|^HEAD$|^main$")

# Exclusions match the failure itself, not words in a test name or an assertion
# message. `timeout` stays case-sensitive: a lowercase `timeout` is a symbol a
# spec or a test may well be named after, while the runner writes `TIMEOUT`,
# `Timed out!` and exit 124. A bare `timed out after` is not global either,
# since it also appears in a spec's own message; there it must name quint or
# apalache to be the verifier's own time budget.
EXCLUSION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "timeout",
        re.compile(
            r"\bTIMEOUT\b|Exit Code.*\b124\b|exit code 124|The action has timed out"
            r"|\b(?:quint|apalache)\b[^\n]*timed out after"
        ),
    ),
    (
        "runner-outage",
        re.compile(
            r"runner has received a shutdown signal|lost communication with the server"
            r"|The hosted runner|No space left on device|Cannot allocate memory"
        ),
    ),
    ("negative-control", re.compile(r"negative[-_ ]control|mutant.*killed|intentionally broken")),
)

METHOD_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("quint-verify", re.compile(r"quint\s+verify|apalache|quint[- ]verify", re.IGNORECASE)),
    (
        "mbt",
        re.compile(
            r"quint\s*\(mbt(?:\s+\d+/\d+)?\)|_mbt_test|Specification and implementation states diverge", re.IGNORECASE
        ),
    ),
    ("quint-test", re.compile(r"\bquint\s+test\b", re.IGNORECASE)),
    ("quint-run", re.compile(r"\bquint\s+run\b", re.IGNORECASE)),
    ("lean", re.compile(r"lean\s+verify|lean\s+proofs|\bcharon\b|\baeneas\b|\blake\s+build\b", re.IGNORECASE)),
    ("quint-test", re.compile(r"quint\s*\(specs\)", re.IGNORECASE)),
    ("quint-run", re.compile(r"quint\s*\(fixtures\)", re.IGNORECASE)),
)

METHOD_HINT_JOBS = r"(?:Run CI / )?quint \(mbt(?: \d+/\d+)?\)"


@dataclass(frozen=True)
class Candidate:
    """One failed CI run classified as a formal-verification candidate or excluded failure."""

    run_id: int | None
    workflow: str
    event: str
    detection_stage: str
    detection_method: str
    detected_at: str
    url: str
    head_branch: str
    head_sha: str
    failed_jobs: tuple[str, ...]
    excluded_jobs: tuple[str, ...]
    kept_jobs: tuple[str, ...]
    excluded: bool
    exclusion_reason: str | None


def detect_method(haystack: str) -> str | None:
    for method, pattern in METHOD_PATTERNS:
        if pattern.search(haystack):
            return method
    return None


def detect_exclusion(haystack: str) -> str | None:
    for reason, pattern in EXCLUSION_PATTERNS:
        if pattern.search(haystack):
            return reason
    return None


def failed_job_names(run: dict[str, Any]) -> tuple[str, ...]:
    jobs = run.get("jobs")
    if not isinstance(jobs, list):
        return ()
    names = [
        str(job["name"])
        for job in jobs
        if isinstance(job, dict) and job.get("conclusion") == "failure" and job.get("name")
    ]
    return tuple(names)


def run_haystack(run: dict[str, Any]) -> str:
    return "\n".join([str(run.get("workflowName") or ""), str(run.get("name") or ""), *failed_job_names(run)])


def detection_stage(run: dict[str, Any]) -> str:
    """Return the stage of the run; `pull_request`/`merge_group` win over branch name.

    A PR opened from a fork's `main` branch carries `event="pull_request"` and
    `headBranch="main"` at the same time, so pre-merge PR/merge-group events
    are checked before `headBranch`. For `workflow_dispatch` and `push`, a run
    on `main` inspects already-merged code and is reported as `post-merge`,
    while any other branch falls back to `ci-pr`.
    """
    event = str(run.get("event") or "unknown")
    if event in ("pull_request", "merge_group"):
        return EVENT_STAGE[event]
    head_branch = str(run.get("headBranch") or "")
    if MAIN_REF_RE.match(head_branch):
        return "post-merge"
    return EVENT_STAGE.get(event, "ci-pr")


def job_log_section(log_text: str, job: str, other_jobs: tuple[str, ...] = ()) -> str:
    """Return the lines of `log_text` that belong to `job`, or "" when it has none."""
    lines = log_text.splitlines()
    section: list[str] = []
    inside = False
    for line in lines:
        if "\t" in line:
            prefix = line.split("\t", 1)[0]
            if prefix == job:
                inside = True
            elif prefix:
                inside = False
        elif any(other in line for other in other_jobs if other != job):
            inside = False
        elif job in line:
            inside = True
        if inside:
            section.append(line)
    return "\n".join(section)


def split_failed_jobs(run: dict[str, Any], log_text: str) -> tuple[tuple[str, ...], tuple[str, ...], str | None]:
    """Split the failed jobs into infrastructure exclusions and real failures.

    A shard that timed out next to a shard that violated an invariant must not
    hide the violation, so the exclusion is decided per job instead of once
    over the joined log. Returns (excluded jobs, kept jobs, reason when every
    failure is excluded).
    """
    jobs = failed_job_names(run)
    if not jobs:
        reason = detect_exclusion(run_haystack(run)) or detect_exclusion(log_text)
        return (), (), reason
    excluded: list[str] = []
    kept: list[str] = []
    reasons: list[str] = []
    sections = {job: job_log_section(log_text, job, jobs) for job in jobs}
    sectioned = any(sections.values())
    formal_jobs = [job for job in jobs if detect_method(job) is not None or detect_method(sections[job]) is not None]
    target_jobs = formal_jobs or list(jobs)
    for job in target_jobs:
        # `gh run view --log-failed` prefixes every line with its job name. A log
        # without that prefix belongs to no job, so it is read whole.
        failure_text = sections[job] if sectioned else log_text
        reason = detect_exclusion(failure_text) if failure_text else detect_exclusion(job)
        if reason is None:
            kept.append(job)
            continue
        excluded.append(job)
        reasons.append(reason)
    return tuple(excluded), tuple(kept), (reasons[0] if reasons and not kept else None)


def classify_ci_failure(run: dict[str, Any], log_text: str = "") -> Candidate | None:
    """Return a Candidate if `run` is a formal-verification failure, else None."""
    workflow = str(run.get("workflowName") or run.get("name") or "")
    jobs = failed_job_names(run)
    excluded_jobs, kept_jobs, exclusion = split_failed_jobs(run, log_text)
    if kept_jobs:
        sections = {job: job_log_section(log_text, job, jobs) for job in jobs}
        sectioned = any(sections.values())
        kept_logs = (
            [sections[job] for job in kept_jobs if sections[job]] if sectioned else ([log_text] if log_text else [])
        )
        method = detect_method("\n".join([workflow, str(run.get("name") or ""), *kept_jobs, *kept_logs]))
    else:
        method = detect_method("\n".join([run_haystack(run), log_text]))
    if method is None:
        return None
    event = str(run.get("event") or "unknown")
    event_stage = detection_stage(run)
    created_at = str(run.get("createdAt") or "")
    detected_at = created_at[:10] if len(created_at) >= 10 else ""
    raw_id = run.get("databaseId")
    run_id = raw_id if isinstance(raw_id, int) else None
    return Candidate(
        run_id=run_id,
        workflow=workflow,
        event=event,
        detection_stage=event_stage,
        detection_method=method,
        detected_at=detected_at,
        url=str(run.get("url") or ""),
        head_branch=str(run.get("headBranch") or ""),
        head_sha=str(run.get("headSha") or ""),
        failed_jobs=jobs,
        excluded_jobs=excluded_jobs,
        kept_jobs=kept_jobs,
        excluded=exclusion is not None,
        exclusion_reason=exclusion,
    )


def extract_from_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """Classify a list of run payloads (each optionally carrying `log_text`)."""
    candidates: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []
    ignored_non_formal = 0
    for run in runs:
        log_text = str(run.get("log_text") or "")
        item = classify_ci_failure(run, log_text)
        if item is None:
            ignored_non_formal += 1
            continue
        payload = asdict(item)
        for key in ("failed_jobs", "excluded_jobs", "kept_jobs"):
            payload[key] = list(payload[key])
        if item.excluded:
            excluded.append(payload)
        else:
            candidates.append(payload)
    return {
        "scanned_runs": len(runs),
        "candidates_count": len(candidates),
        "excluded_count": len(excluded),
        "ignored_non_formal_count": ignored_non_formal,
        "candidates": candidates,
        "excluded": excluded,
    }


def load_runs_from_file(path: Path) -> list[dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"`{path}` must contain a JSON array of workflow run objects")
    return [item for item in data if isinstance(item, dict)]


RUN_LIST_FIELDS = "databaseId,name,workflowName,event,headBranch,headSha,createdAt,url"


def fetch_failed_jobs(repo: str, run_id: int) -> list[dict[str, Any]]:
    """Return the jobs of `run_id` as `name`/`conclusion`, an empty list on failure."""
    result = subprocess.run(
        ["gh", "api", f"repos/{repo}/actions/runs/{run_id}/jobs", "--paginate", "--jq", ".jobs"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return []
    try:
        jobs = json.loads(result.stdout)
    except json.JSONDecodeError:
        return []
    if not isinstance(jobs, list):
        return []
    return [job for job in jobs if isinstance(job, dict)]


def wants_failed_log(run: dict[str, Any]) -> bool:
    """Return True when a failed log may name a formal-verification method.

    Job names carry the method inside shared workflows (`Run CI / quint (mbt)`
    of Main PR CI), so a run whose own name says nothing is decided by its
    failed job names. A run whose name nor jobs name a method is skipped, and
    its log is never printed by `gh run view`.
    """
    if detect_method(run_haystack(run)) is not None:
        return True
    return re.search(METHOD_HINT_JOBS, run_haystack(run), re.IGNORECASE) is not None


def fetch_failed_runs(repo: str, limit: int, include_logs: bool) -> list[dict[str, Any]]:
    cmd = ["gh", "run", "list", "-R", repo, "--status", "failure", "--limit", str(limit), "--json", RUN_LIST_FIELDS]
    raw = subprocess.check_output(cmd, text=True)
    runs = json.loads(raw)
    enriched: list[dict[str, Any]] = []
    for run in runs:
        run_copy = dict(run)
        run_id = run.get("databaseId")
        if not include_logs or not isinstance(run_id, int):
            enriched.append(run_copy)
            continue
        jobs = fetch_failed_jobs(repo, run_id)
        if jobs:
            run_copy["jobs"] = jobs
        if wants_failed_log(run_copy):
            result = subprocess.run(
                ["gh", "run", "view", str(run_id), "-R", repo, "--log-failed"],
                capture_output=True,
                text=True,
                check=False,
            )
            if result.returncode == 0:
                run_copy["log_text"] = result.stdout[-20000:]
        enriched.append(run_copy)
    return enriched


def _row(item: dict[str, Any], trailing: str) -> str:
    return (
        f"| {item['detected_at']} | `{item['detection_stage']}` | `{item['detection_method']}` "
        f"| {item['workflow']} | `{item['head_branch']}` |{trailing}"
    )


def render_candidates_markdown(report: dict[str, Any]) -> str:
    lines = [
        "## 形式検証 CI 失敗候補抽出結果",
        "",
        f"- 走査した失敗 run: `{report['scanned_runs']}` 件",
        f"- 登録候補: `{report['candidates_count']}/{report['scanned_runs']}` 件",
        f"- 除外（タイムアウト・ランナー障害・負の対照）: `{report['excluded_count']}/{report['scanned_runs']}` 件",
        f"- 形式検証以外の失敗: `{report['ignored_non_formal_count']}/{report['scanned_runs']}` 件",
        "",
        "### 登録候補",
        "",
        "| 日付 | 段階 | 手段 | ワークフロー | ブランチ | URL |",
        "|---|---|---|---|---|---|",
    ]
    for item in report["candidates"]:
        lines.append(_row(item, f" {item['url']} |"))
    if not report["candidates"]:
        lines.append("| - | - | - | 候補なし | - | - |")
    if report["excluded"]:
        lines.extend(
            [
                "",
                "### 除外された失敗（参考）",
                "",
                "| 日付 | 段階 | 手段 | ワークフロー | ブランチ | 除外理由 | URL |",
                "|---|---|---|---|---|---|---|",
            ]
        )
        for item in report["excluded"]:
            lines.append(_row(item, f" `{item['exclusion_reason']}` | {item['url']} |"))
    return "\n".join(lines) + "\n"
