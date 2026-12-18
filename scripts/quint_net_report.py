#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reports Quint failures and job timeouts in the hourly CI run on main (#1786, #1217).

ci.yml's spec, fixture and mutant parts check the specs themselves and run
only in the hourly run on main, not on a pull request (scripts/ci_quint_parts.py);
the mbt part runs on every pull request and hourly. Quint Verify's weekly Full
run checks every spec with its full budget. A failure there is the first sign
of a break that already merged. An open issue tracks each failed part and
reason across commits.
The issue names the commit, the PR in its squash title, the failed
job, and the one-line switch that turns the merge group
back to running every part. The hourly run checks the newest commit of main
only, so the issue lists every commit from the last green hourly run up to
the failed one. Run by .github/workflows/quint-net.yml with
RUN_ID, RUN_ATTEMPT, RUN_URL and HEAD_SHA.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta
from itertools import chain
from pathlib import Path
from urllib.parse import quote, unquote

ROOT = Path(__file__).resolve().parent.parent
SWITCH_FILE = "scripts/ci_quint_parts.py"
SWITCH = re.compile(r"^MERGE_GROUP_SELECTIVE = (True|False)$")
NET_PARTS = (
    "quint (specs)",
    "quint (fixtures)",
    "quint (mutants)",
    "quint (mbt)",
    "Quint Verify (hourly)",
    "Quint Verify (Full)",
    # Lists the specs of the Full matrix; when it fails, the matrix is skipped.
    "Quint Full specs",
    # Chooses the quint parts; when it fails, every part is skipped.
    "quint-parts",
)
# The parts a merge group may leave out (scripts/ci_quint_parts.py); only their failures point at its switch.
SWITCHED_PARTS = ("quint (specs)", "quint (fixtures)", "quint (mutants)")
LABELS = ("bug", "severity:major", "ci")
MILESTONE = "Foundation: Crate Architecture, CI, Verification & Docs"
TIMEOUT_ANNOTATION = re.compile(r"The job has exceeded the maximum execution time of (?:(\d+)h)?(\d+)m(\d+)s")
ANNOTATION_TIMEOUT_SECONDS = 15
GITHUB_ACTIONS_USER_ID = 41898282
# specs and fixtures run as shards named like `quint (specs 1/2)` (#2541).
SHARD_SUFFIX = re.compile(r" [1-9][0-9]*/[1-9][0-9]*\)$")
# GitHub appends the matrix value to a job name that does not use it: `Quint Verify (Full) (crates/a/specs/x.qnt)`.
MATRIX_VALUE = re.compile(r"(?<=\)) \([^()]*\)$")
RECEIPT = re.compile(r"<!-- quint-net (\S+) (failure|timeout) (\S+) -->")
LEGACY_HEADER = re.compile(r"# 起票のきっかけ\nmain への push の CI（\S+）で、次のジョブが落ちた。#1786 の網.*\n")

JobResult = tuple[str, str]


def failed_parts(jobs: list[dict]) -> list[str]:
    """The failed jobs covered by the net, matched by name suffix."""
    return sorted(
        job["name"] for job in jobs if job.get("conclusion") == "failure" and quint_part(job["name"]) in NET_PARTS
    )


def timed_out(repo: str, job: dict) -> bool:
    """Check a cancelled job against the limit GitHub recorded for that job."""
    started, completed = job.get("started_at"), job.get("completed_at")
    if not job.get("runner_id") or not started or not completed:
        return False
    elapsed = datetime.fromisoformat(completed) - datetime.fromisoformat(started)
    pages = json.loads(
        gh(
            "api",
            "--paginate",
            "--slurp",
            f"repos/{repo}/check-runs/{job['id']}/annotations?per_page=100",
            timeout=ANNOTATION_TIMEOUT_SECONDS,
        )
    )
    for annotation in chain.from_iterable(pages):
        if annotation["path"] != ".github" or annotation["annotation_level"] != "failure":
            continue
        match = TIMEOUT_ANNOTATION.fullmatch(annotation["message"])
        if not match:
            continue
        hours, minutes, seconds = (int(value or 0) for value in match.groups())
        if elapsed >= timedelta(hours=hours, minutes=minutes, seconds=seconds):
            return True
    return False


def timeout_results(repo: str, jobs: list[dict]) -> tuple[set[JobResult], bool]:
    results = set()
    complete = True
    for job in jobs:
        if job.get("conclusion") != "cancelled" or quint_part(job["name"]) not in NET_PARTS:
            continue
        try:
            if timed_out(repo, job):
                results.add((job["name"], "timeout"))
        except (subprocess.SubprocessError, json.JSONDecodeError):
            print(f"Cannot read timeout annotations for {job['name']} (job {job['id']}).", file=sys.stderr)
            complete = False
    return results, complete


def pr_number(message: str) -> str | None:
    """The PR of a squash merge: the last (#N) of the commit's first line."""
    found = re.findall(r"\(#(\d+)\)", message.splitlines()[0] if message else "")
    return found[-1] if found else None


def switch_line(text: str) -> int | None:
    for number, line in enumerate(text.splitlines(), start=1):
        if SWITCH.match(line.strip()):
            return number
    return None


def commit_range(last_green: str | None, commits: list[tuple[str, str]] | None) -> str:
    """The commits from the last green hourly run of main (exclusive) to the failed one."""
    if not last_green:
        return "最後に緑だった main の毎時の run を読めなかったので、範囲は分からない。落ちたコミットの前のコミットも疑う。"
    if commits is None:
        return (
            f"最後に緑だった main は {last_green[:9]}。そこからのコミットの一覧は読めなかったので、範囲は分からない。"
        )
    lines = "\n".join(f"- {sha[:9]} {subject}" for sha, subject in commits)
    return f"最後に緑だった main は {last_green[:9]}。そこから落ちたコミットまでの {len(commits)} 本：\n{lines}"


def title(sha: str, name: str, result: str) -> str:
    outcome = "時間切れになった" if result == "timeout" else "落ちた"
    return f"ci：main の毎時の CI で {name} が{outcome}（{sha[:9]}、#1786 の網）"


def job_line(name: str, result: str) -> str:
    return f"- {name}（時間切れ）" if result == "timeout" else f"- {name}"


def recovery_steps(line: int | None, result: str, name: str) -> str:
    if result == "timeout":
        return "- 時間切れになったジョブのログと実行上限を確認し、main の毎時の CI で完走するようにする。"
    if quint_part(name) not in SWITCHED_PARTS:
        return "\n".join(
            (
                "- 落ちた原因を直す。",
                "- mbt なら、同じ壊れを PR の `quint (mbt n/3)` が止められなかった理由を調べ、止める検査を足す。",
            )
        )
    where = f"`{SWITCH_FILE}` の {line} 行目" if line else f"`{SWITCH_FILE}` の `MERGE_GROUP_SELECTIVE` の行"
    return "\n".join(
        (
            f"- まず B を止める：{where} を `MERGE_GROUP_SELECTIVE = False` にする PR を出す。この1行だけで、merge group は #1786 の前と同じく毎回全部を流す。",
            "- 落ちた原因を直す。",
            "- 漏れた入力のパスを `SPEC_INPUTS` に足し、`scripts/workflow_triggers_test.py` に試験を足す。そのうえで B を戻すかを決める。",
        )
    )


def body(sha: str, run_url: str, job: JobResult, pr: str | None, line: int | None, commits: str) -> str:
    name, result = job
    origin = f"#{pr}" if pr else "（コミットの題から PR を読めなかった）"
    acceptance = recovery_steps(line, result, name)
    return f"""# 起票のきっかけ
main の定期実行（{run_url}）で、次のジョブが落ちた。spec そのものを検査するジョブ（ci.yml の specs・fixtures・mutants と Quint Verify の Full）は PR では流さず、main の定期実行でだけ流す。その網（#1786）が拾った。
{job_line(name, result)}

# 再現手順
1. コミット {sha} を取り出す。
2. CI run で上に挙げたジョブを開き、落ちたステップのコマンドを流す。

# 期待される動作
main の CI で Quint の各ジョブが通る。

# 実際の動作
上のジョブが落ちた。該当コミット {sha[:9]} の PR は {origin}。main の CI は毎時、そのときの最新のコミットを検査する（#1217）。
{commits}

# 影響範囲
PR は spec を検査するジョブを流さないので、この壊れはもう main に入っている。直すまで、後の PR はこの壊れに気づかずに merge される。

# 受け入れ条件
{acceptance}

# やらないこと
（なし）

# 検証方法・完了の証拠
main の毎時の CI で、上に挙げたジョブが通る。

# 制約
必須の検査の名前は変えない。
"""


def gh(*args: str, timeout: int | None = None) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True, timeout=timeout).stdout


def last_green_sha(repo: str, sha: str) -> str | None:
    """The newest commit before `sha` whose hourly run of ci.yml on main passed."""
    try:
        runs = json.loads(
            gh(
                "api",
                f"repos/{repo}/actions/workflows/ci.yml/runs?branch=main&event=schedule&status=success&per_page=50",
            )
        )["workflow_runs"]
        for green in dict.fromkeys(run["head_sha"] for run in runs if run["head_sha"] != sha):
            if gh("api", f"repos/{repo}/compare/{green}...{sha}", "--jq", ".status").strip() == "ahead":
                return green
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError):
        return None
    return None


def commits_between(repo: str, base: str, sha: str) -> list[tuple[str, str]] | None:
    """The commits after `base` up to `sha`, oldest first, or None when they cannot be read.

    Without a page the compare API returns at most 250 commits and drops the
    newest; the pages are read until one comes back short.
    """
    commits: list[tuple[str, str]] = []
    page = 1
    try:
        while True:
            listed = json.loads(gh("api", f"repos/{repo}/compare/{base}...{sha}?per_page=100&page={page}"))["commits"]
            commits += [(c["sha"], c["commit"]["message"].splitlines()[0]) for c in listed]
            if len(listed) < 100:
                return commits
            page += 1
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, IndexError):
        return None


def actions_authored(item: dict) -> bool:
    return (item.get("user") or {}).get("id") == GITHUB_ACTIONS_USER_ID


def quint_part(name: str) -> str:
    """The part a job belongs to; a shard such as `quint (specs 1/2)` belongs to `quint (specs)`."""
    unsharded = SHARD_SUFFIX.sub(")", name)
    unsharded = MATRIX_VALUE.sub("", unsharded)
    return next((part for part in NET_PARTS if unsharded.endswith(part)), name)


def receipt(run_url: str, name: str, result: str) -> str:
    return f"<!-- quint-net {run_url} {result} {quote(name, safe='')} -->"


def reported_attempts(text: str) -> Iterator[tuple[str, JobResult]]:
    for line in text.splitlines():
        match = RECEIPT.fullmatch(line)
        if match:
            run_url, result, encoded_name = match.groups()
            yield run_url, (quint_part(unquote(encoded_name)), result)


def legacy_results(text: str) -> set[JobResult]:
    summary = text.partition("\n\n")[0]
    header = LEGACY_HEADER.match(summary)
    if not header:
        return set()
    return {
        (quint_part(line[2:]), "failure")
        for line in summary[header.end() :].splitlines()
        if line.startswith("- ") and line.endswith(NET_PARTS)
    }


def quint_issues(repo: str) -> Iterator[tuple[dict, set[JobResult]]]:
    creator = quote("github-actions[bot]", safe="")
    query = f"state=all&creator={creator}&per_page=100&sort=created&direction=asc"
    pages = json.loads(gh("api", "--paginate", "--slurp", f"repos/{repo}/issues?{query}"))
    for issue in chain.from_iterable(pages):
        if "pull_request" in issue or not actions_authored(issue):
            continue
        text = issue.get("body") or ""
        jobs = {job for _, job in reported_attempts(text)} or legacy_results(text)
        if jobs:
            yield issue, jobs


def reported_in_body(text: str, run_url: str, job: JobResult) -> bool:
    if (run_url, job) in reported_attempts(text):
        return True
    # Before receipts, the issue body linked to the run's first attempt.
    base_url = run_url.removesuffix("/attempts/1")
    return base_url != run_url and f"CI（{base_url}）で" in text and job in legacy_results(text)


def reported_in_comments(repo: str, issue: dict, run_url: str, job: JobResult) -> bool:
    if issue["state"] == "closed" and issue.get("comments") == 0:
        return False
    pages = json.loads(
        gh("api", "--paginate", "--slurp", f"repos/{repo}/issues/{issue['number']}/comments?per_page=100")
    )
    return any(
        actions_authored(comment) and (run_url, job) in reported_attempts(comment["body"])
        for comment in chain.from_iterable(pages)
    )


def already_reported(repo: str, candidates: list[dict], run_url: str, job: JobResult) -> bool:
    return any(reported_in_body(issue["body"], run_url, job) for issue in candidates) or any(
        reported_in_comments(repo, issue, run_url, job) for issue in candidates
    )


def comment_report(repo: str, issue: dict, sha: str, run_url: str, job: JobResult, line: int | None) -> None:
    name, result = job
    _, run_id, _, attempt = run_url.rsplit("/", 3)
    comment = (
        f"コミット `{sha}` の [CI run {run_id} の試行 {attempt}]({run_url}) で、次のジョブが落ちた。\n\n"
        f"{job_line(name, result)}\n\n{recovery_steps(line, result, name)}\n\n{receipt(run_url, name, result)}"
    )
    print(gh("issue", "comment", str(issue["number"]), "--repo", repo, "--body", comment).strip())


def create_issues(repo: str, sha: str, run_url: str, jobs: list[JobResult], line: int | None) -> bool:
    pr = pr_number(gh("api", f"repos/{repo}/commits/{sha}", "--jq", ".commit.message"))
    last_green = last_green_sha(repo, sha)
    commits = commit_range(last_green, commits_between(repo, last_green, sha) if last_green else None)
    complete = True
    for name, result in jobs:
        report = body(sha, run_url, (name, result), pr, line, commits)
        args = [
            "issue",
            "create",
            "--repo",
            repo,
            "--title",
            title(sha, name, result),
            "--body",
            f"{report}\n{receipt(run_url, name, result)}",
            "--milestone",
            MILESTONE,
        ]
        for label in LABELS:
            args += ["--label", label]
        try:
            print(gh(*args).strip())
        except subprocess.SubprocessError:
            print(f"Cannot open an issue for {name} ({result}) for {run_url}.", file=sys.stderr)
            complete = False
    return complete


def publish_results(repo: str, sha: str, run_url: str, results: set[JobResult]) -> bool:
    tracked = list(quint_issues(repo))
    line = switch_line((ROOT / SWITCH_FILE).read_text(encoding="utf-8"))
    # Before #2556, the issue for this commit could have comments about other jobs.
    commit_line = f"1. コミット {sha} を取り出す。"
    commit_reports = [issue for issue, _ in tracked if commit_line in issue["body"].splitlines()]
    complete = True
    new_jobs = []
    for job in sorted({(quint_part(name), result) for name, result in results}):
        name, reason = job
        matching = [issue for issue, jobs in tracked if job in jobs]
        candidates = matching + [issue for issue in commit_reports if issue not in matching]
        target = next((issue for issue in matching if issue["state"] == "open"), None)
        try:
            if already_reported(repo, candidates, run_url, job):
                print(f"Already reported {name} ({reason}) for {run_url}.")
            elif target is not None:
                comment_report(repo, target, sha, run_url, job, line)
            else:
                new_jobs.append(job)
        except (subprocess.SubprocessError, json.JSONDecodeError):
            print(f"Cannot check or publish {name} ({reason}) for {run_url}.", file=sys.stderr)
            complete = False
    if new_jobs:
        complete = create_issues(repo, sha, run_url, new_jobs, line) and complete
    return complete


def main() -> int:
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id, run_url, sha = os.environ["RUN_ID"], os.environ["RUN_URL"], os.environ["HEAD_SHA"]
    # The attempt of the event: a re-run must not hide the failure it reports.
    attempt = os.environ.get("RUN_ATTEMPT", "1")
    pages = json.loads(
        gh("api", "--paginate", "--slurp", f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100")
    )
    jobs = [job for page in pages for job in page["jobs"]]
    timeouts, complete = timeout_results(repo, jobs)
    results = {(name, "failure") for name in failed_parts(jobs)} | timeouts
    if results:
        attempt_url = f"{run_url.split('/attempts/', 1)[0].rstrip('/')}/attempts/{attempt}"
        complete = publish_results(repo, sha, attempt_url, results) and complete
    elif complete:
        print("No Quint failure or timeout to report.")
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
