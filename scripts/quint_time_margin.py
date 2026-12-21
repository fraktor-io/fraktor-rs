#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Warn about or enforce Quint spec time budgets (#1593, #1936, #2123, #2140).

#1569 entered main with execution_permit.qnt at 59 of its 90 seconds, and a
slower runner later timed it out in the required Quint Verify Gate (#1577);
listeners_order.qnt timed out the same way in the full budget (#1602). This
script reads the logs of the finished Quint Verify jobs of a run, pairs each
spec's limit (`==> Verifying <spec> (..., timeout=<n>s, ...)`) with its time
in the summary table of the quint-verify action (j5ik2o/ci
actions/quint-verify/run_verify.py), and writes annotations and a run summary.
The synthetic Apalache download warmup (`quint_verify_prefetch.qnt`) emitted
by `--prefetch-apalache` on cold-cache runners has no summary table row and
is ignored while keeping fail-closed pairing for every real spec (#2140).

Two modes are supported:
- Default (warning-only): emits `::warning::` annotations for specs close to
  their time and always exits 0, even when logs, job lists, or guidelines
  cannot be read or a job verified no specs.
- `--enforce-guideline` (#2123): fail-closed PR budget gate. Emits `::error::`
  and exits 1 when any PR-mode spec exceeds 100% of its registered
  `timeout_sec` guideline, or when enforcement inputs are unreadable or yield
  no recognized verification measurements (unreadable job list or guidelines,
  missing registered guideline for a measured PR spec, unreadable/empty/
  unrecognized logs, unpaired summary rows, or zero finished verify jobs).
  Specs between 80% and 100% of their guideline still only warn and exit 0.

Two numbers are kept apart (#1936). The cutoff is when a run was stopped (the
`timeout=` of the log). The guideline is a spec's registered `timeout_sec`,
which its author keeps under. Quint Verify (PR) stops a spec at 120 seconds
or its guideline if longer, and a spec there is close to its time past 80% of
its guideline. The full jobs run at the registered full_timeout_sec, which is
their cutoff, and a spec there is close to its time past half of it.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mbt_registry  # noqa: E402
from retry_backoff import BackoffPolicy, BackoffSchedule  # noqa: E402

API = "https://api.github.com"
JOB_PREFIX = "Quint Verify ("
GATE = "Quint Verify Gate"
PREFETCH_SPEC = "quint_verify_prefetch.qnt"
VERIFYING = re.compile(r"==> Verifying (\S+\.qnt) \(.*?\btimeout=(\d+)s\b")
ROW = re.compile(r"^\|\s*(\S+\.qnt)\s*\|[^|]*\|\s*(\d+)\s*\|\s*(\d+(?:\.\d+)?)\s*\|\s*(-?\d+)\s*\|\s*([A-Z]+)\s*\|")
TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\S+Z ")
FULL_JOB = "(Full"
GUIDELINE_SHARE = 0.8


@dataclass(frozen=True)
class Timing:
    spec: str
    steps: int
    elapsed_sec: float
    timeout_sec: int
    status: str
    guideline_sec: int | None = None

    @property
    def share(self) -> float:
        """Of the guideline in Quint Verify (PR), of the cutoff in the full jobs."""
        return self.elapsed_sec / (self.guideline_sec or self.timeout_sec)

    def close_to_time(self) -> bool:
        if self.guideline_sec is not None:
            return self.elapsed_sec > self.guideline_sec * GUIDELINE_SHARE
        return self.elapsed_sec * 2 > self.timeout_sec

    def exceeds_guideline(self) -> bool:
        return self.guideline_sec is not None and self.elapsed_sec > self.guideline_sec


def registered_guidelines(root: Path) -> dict[str, int]:
    """Each registered spec's guideline: its timeout_sec in quint-verify/."""
    return {
        entry["spec"]: int(entry.get("timeout_sec") or mbt_registry.DEFAULT_TIMEOUT_SEC)
        for entry in mbt_registry.load_quint(mbt_registry.WorkTree(root))["specs"]
    }


def timings(log: str, guidelines: dict[str, int] | None = None) -> list[Timing]:
    """The specs a job log verified, with the cutoff each ran under and, in a PR job, its guideline."""
    limits: dict[str, int] = {}
    found = []
    for line in log.splitlines():
        line = TIMESTAMP.sub("", line.strip())
        if match := VERIFYING.search(line):
            if match[1] == PREFETCH_SPEC:
                continue
            limits[match[1]] = int(match[2])
        elif (match := ROW.match(line)) and match[1] in limits:
            found.append(
                Timing(
                    match[1],
                    int(match[2]),
                    float(match[3]),
                    limits[match[1]],
                    match[5],
                    (guidelines or {}).get(match[1]),
                )
            )
    return found


def describe(t: Timing) -> str:
    if t.guideline_sec is not None:
        return (
            f"目安 {t.guideline_sec} 秒の {t.share:.0%}（80% を超えた）、打ち切り {t.timeout_sec} 秒、{t.status}。"
            "目安に収まるよう仕様を軽くする（#1593、#1936）"
        )
    return f"打ち切り {t.timeout_sec} 秒の {t.share:.0%}（半分を超えた）、{t.status}。遅い runner で打ち切られうる（#1593）"


def report(job: str, found: list[Timing], *, enforce_guideline: bool = False) -> list[str]:
    """The workflow annotations for the specs of `job` close to or exceeding their time."""
    lines = []
    for t in found:
        if enforce_guideline and t.exceeds_guideline():
            lines.append(
                f"::error title=Quint の時間が目安を超えた::{job}：{t.spec} は {t.steps} 段で {t.elapsed_sec:.2f} 秒（{describe(t)}）"
            )
        elif t.close_to_time():
            lines.append(
                f"::warning title=Quint の時間が目安に近い::{job}：{t.spec} は {t.steps} 段で {t.elapsed_sec:.2f} 秒（{describe(t)}）"
            )
    return lines


def summary(rows: list[tuple[str, Timing]], unread: list[str]) -> str:
    """The run summary; a job whose log was not read or parsed is listed, not counted as within half."""
    lines = []
    if unread:
        lines += ["### Quint の時間を判定できなかったジョブ（#1593）", "", *[f"- {name}" for name in unread], ""]
    if rows:
        lines += [
            "### Quint の時間が目安に近い本（#1593、#1936）",
            "",
            "目安は登録の timeout_sec（PR のジョブで 80% を超えたら載せる）。full のジョブは打ち切りの半分を超えたら載せる。",
            "",
            "| ジョブ | 仕様 | 段 | 秒 | 目安（秒） | 打ち切り（秒） | 割合 | 結果 |",
            "|---|---|---|---|---|---|---|---|",
        ]
        lines += [
            f"| {job} | `{t.spec}` | {t.steps} | {t.elapsed_sec:.2f} | {t.guideline_sec or '—'} | {t.timeout_sec}"
            f" | {t.share:.0%} | {t.status} |"
            for job, t in rows
        ]
    elif not unread:
        lines.append("Quint の各本の時間は、どれも目安に近くない（#1593、#1936）。")
    return "\n".join(lines) + "\n"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _get(url: str, token: str) -> tuple[int, bytes, str]:
    request = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"}
    )
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=60) as response:
            return response.status, response.read(), ""
    except urllib.error.HTTPError as error:
        return error.code, b"", error.headers.get("Location", "")


def jobs(repository: str, run_id: str, attempt: str, token: str) -> list[dict]:
    found, page = [], 1
    while True:
        status, body, _ = _get(
            f"{API}/repos/{repository}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100&page={page}", token
        )
        if status != 200:
            raise RuntimeError(f"jobs: HTTP {status}")
        listed = json.loads(body)["jobs"]
        found += listed
        if len(listed) < 100:
            return found
        page += 1


LOG_RETRY_POLICY = BackoffPolicy(initial_delay=2.0, max_delay=16.0, multiplier=2.0, max_attempts=6, max_total_wait=50.0)


def job_log(repository: str, job_id: int, token: str, *, sleep: Callable[[float], None] = time.sleep) -> str:
    """The log of a finished job; the API answers with a redirect to it, which takes no token."""
    schedule = BackoffSchedule(LOG_RETRY_POLICY)
    status = 0
    while True:
        status, body, location = _get(f"{API}/repos/{repository}/actions/jobs/{job_id}/logs", token)
        if status == 200:
            return body.decode("utf-8", "replace")
        if location:
            with urllib.request.urlopen(location, timeout=60) as response:
                return response.read().decode("utf-8", "replace")
        delay = schedule.next_delay()
        if delay is None:
            break
        sleep(delay)
    raise RuntimeError(f"log of job {job_id}: HTTP {status}")


def unreadable(name: str, reason: object) -> None:
    print(f"::warning title=Quint の時間を読めなかった::{name}：{reason}（#1593）")


def sources(args: argparse.Namespace) -> list[tuple[str, Callable[[], str], bool]]:
    """Each job log to read, by name, with a loader and whether it is a full job.

    Reading one job's log fails for that job only. A run's job is full by its
    name; a saved log is full only when `--mode full` says so, never by its
    file name, so the same log gets the same verdict under any name.
    """
    if args.log:
        return [
            (path.name, lambda path=path: path.read_text(encoding="utf-8", errors="replace"), args.mode == "full")
            for path in args.log
        ]
    env = os.environ
    token, repository = env["GITHUB_TOKEN"], env["GITHUB_REPOSITORY"]
    finished = [
        job
        for job in jobs(repository, env["GITHUB_RUN_ID"], env.get("GITHUB_RUN_ATTEMPT", "1"), token)
        if job["name"].startswith(JOB_PREFIX)
        and job["name"] != GATE
        and job.get("conclusion") in ("success", "failure")
    ]
    return [
        (job["name"], lambda job_id=job["id"]: job_log(repository, job_id, token), FULL_JOB in job["name"])
        for job in finished
    ]


def check(
    name: str,
    load: Callable[[], str],
    full: bool,
    rows: list[tuple[str, Timing]],
    unread: list[str],
    guidelines: dict[str, int] | None,
    *,
    enforce_guideline: bool = False,
) -> None:
    try:
        log = load()
        found = timings(log, None if full else guidelines)
    except Exception as error:  # noqa: BLE001 - a warning must never fail the run
        unreadable(name, error)
        unread.append(name)
        return
    started = {match[1] for match in VERIFYING.finditer(log) if match[1] != PREFETCH_SPEC}
    if unpaired := sorted(started - {t.spec for t in found}):
        unreadable(name, "要約の表の行が上限と対にならない仕様: " + ", ".join(unpaired))
        unread.append(name)
    elif enforce_guideline and not found:
        unreadable(name, "検証結果の行が見つからない")
        unread.append(name)
    elif enforce_guideline and not full and guidelines is not None:
        if missing := sorted({t.spec for t in found if t.guideline_sec is None}):
            unreadable(name, "quint-verify/ に目安が登録されていない仕様: " + ", ".join(missing))
            unread.append(name)
    for line in report(name, found, enforce_guideline=enforce_guideline):
        print(line)
    rows += [(name, t) for t in found if t.close_to_time()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--log", type=Path, action="append", default=[], help="a job log to read instead of the run's")
    parser.add_argument(
        "--mode",
        choices=("pr", "full"),
        default="pr",
        help="how to judge the --log files: Quint Verify (PR) against the guideline, or a full job",
    )
    parser.add_argument("--summary", type=Path, default=os.environ.get("GITHUB_STEP_SUMMARY") or None)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="the checkout whose quint-verify/ holds the guidelines",
    )
    parser.add_argument(
        "--enforce-guideline",
        action="store_true",
        help="fail with exit code 1 when any PR-mode spec exceeds its registered timeout_sec guideline (#2123)",
    )
    args = parser.parse_args(argv)
    rows: list[tuple[str, Timing]] = []
    unread: list[str] = []
    try:
        guidelines = registered_guidelines(args.root)
    except Exception as error:  # noqa: BLE001 - a warning must never fail the run
        unreadable("quint-verify/ の目安", error)
        unread.append("quint-verify/ の目安")
        guidelines = None
    sources_ok = True
    try:
        listed = sources(args)
    except Exception as error:  # noqa: BLE001 - a warning must never fail the run
        unreadable("ジョブの一覧", error)
        listed = []
        unread.append("ジョブの一覧")
        sources_ok = False
    if args.enforce_guideline and sources_ok and not listed:
        unreadable("検証ジョブのログ", "測定対象の Quint Verify ジョブが見つからない")
        unread.append("検証ジョブのログ")
    for name, load, full in listed:
        check(name, load, full, rows, unread, guidelines, enforce_guideline=args.enforce_guideline)
    print(f"目安に近い本: {len(rows)}、判定できなかったジョブ: {len(unread)}")
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as output:
            output.write(summary(rows, unread))
    if args.enforce_guideline and (unread or any(t.exceeds_guideline() for _, t in rows)):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
