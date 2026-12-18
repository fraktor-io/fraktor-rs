# SPDX-License-Identifier: Apache-2.0
"""Drive the merge and release workflows offline. Only the Rust caller reads the oracle."""

import contextlib
import datetime as dt
import json
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / ".github/tests")]

import merge_line as line
import merge_line_github as github
import merge_line_graphql as graphql
from merge_line_test import REPO, AdaptorReadLine, both_gates, pr, pr_node, run_check, status_at


def arms(pulls):
    return any(a.kind == "arm" and a.pr == 1 for a in line.decide(pulls).actions)


def review_gate(samples, fault):
    start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    if fault == "extend_grace":
        line.REVIEW_GRACE += dt.timedelta(seconds=1)
    for seconds, started, pending, green in samples:
        status = line.PENDING if pending else line.SUCCESS if started else None
        gate = line.review_gate(start.isoformat(), start + dt.timedelta(seconds=seconds), status, False)
        pull = pr(1, checks=line.SUCCESS if green else line.PENDING, review=gate)
        yield ["wait" if gate.wait else "override" if gate.override else "ready", arms([pull])]


def first_pull(fake):
    return fake.routes["p1:pullRequest"]["data"]["repository"]["p1"]


def check_boundary(adapter, action):
    checks = both_gates() + [run_check(name="Optional")] * 98
    fake = adapter.fake(first=pr_node(1, checks=checks))
    if action == "selfStatus":
        start = first_pull(fake)["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]
        start.update(totalCount=101, pageInfo={"hasNextPage": True, "endCursor": "more-checks"})
        overall = dict(status_at("FAILURE", "2026-12-15T16:00:00Z"), context="PR readiness")
        last = pr_node(1, total=101, checks=[overall])
        last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"][0]["id"] = "overall"
        fake.routes["cursor=more-checks"] = {"data": {"repository": {"pullRequest": last}}}
    return fake


def snapshot(action):
    adapter = AdaptorReadLine()
    if action in ("init", "restricted"):
        fake = adapter.fake()
        fake.routes[f"{REPO}/branches/main"] = []
    elif action in ("missingChecks", "stalePage"):
        fake, _, last, end = adapter.paged_checks()
        if action == "missingChecks":
            end["nodes"] = []
        else:
            last["headRefOid"] = pr(2).head
    elif action in ("missingThreads", "reopened"):
        fake, last = adapter.paged_threads()
        if action == "missingThreads":
            last["reviewThreads"]["nodes"] = []
    elif action in ("hundred", "selfStatus"):
        fake = check_boundary(adapter, action)
    elif action in ("resolved", "retry", "duplicate", "hold", "conflict", "staleHead"):
        fake, _, _, _ = adapter.paged_checks()
        first = first_pull(fake)
        match action:
            case "duplicate":
                first["autoMergeRequest"] = {}
            case "hold":
                first["labels"] = pr_node(1, labels=["merge-hold"])["labels"]
            case "conflict":
                first.update(mergeable="CONFLICTING", mergeStateStatus="DIRTY")
                fake.routes["issues/1/comments"] = []
            case "staleHead":
                first["headRefOid"] = pr(2).head
    else:
        raise ValueError(action)
    return fake


def merge_line(actions, fault):
    if fault == "ignore_hold":
        github.HOLD_LABEL = "wrong-label"
    for action in actions:
        try:
            pulls = github.read_line(snapshot(action), REPO).pulls
        except RuntimeError as error:
            if not any(
                reason in str(error)
                for reason in ("inconsistent page", "head changed while reading pages", "no required status checks")
            ):
                raise
            yield [False, False]
        else:
            yield [True, arms(pulls)]


def scan(before, after, fault):
    fake, last = AdaptorReadLine().paged_threads()
    first = first_pull(fake)["reviewThreads"]["nodes"][0]
    final = last["reviewThreads"]["nodes"][0]
    first["isResolved"] = 1 not in before
    final["isResolved"] = 101 not in before

    def switch(args):
        if "cursor=more-threads" in args:
            first["isResolved"] = 1 not in after
            final["isResolved"] = 101 not in after
        return fake(args)

    resolutions = graphql._resolutions
    initial = None

    def stale_confirmation(page, number):
        nonlocal initial
        if initial is None:
            initial = resolutions(page, number)
        return initial

    confirmation = (
        patch.object(graphql, "_resolutions", stale_confirmation)
        if fault == "stale_confirmation"
        else contextlib.nullcontext()
    )
    try:
        with confirmation:
            return arms(github.read_line(switch, REPO).pulls)
    except RuntimeError as error:
        if "review threads changed during pagination" not in str(error):
            raise
        return False


def release_path(crash_after, fault):
    from release_test_support import load_crates_io

    crates = load_crates_io()
    layers = (("left", "right"), ("dependent",))
    manifest = crates.Manifest("1.0.0", "0" * 64, layers, {c: "1" * 64 for layer in layers for c in layer})
    events = []

    def precheck(name, *args, **kwargs):
        if fault == "republish_confirmed" and name == "left":
            return "missing"
        return "published" if [name, "Published"] in events else "missing"

    def publish(name):
        events.append([name, "Published"])
        if len(events) == crash_after:
            raise InterruptedError

    def confirm(name, *args, **kwargs):
        if [name, "Confirmed"] not in events:
            events.append([name, "Confirmed"])

    runtime = crates.Runtime(git=lambda *_: "", publisher=publish)
    with patch.object(crates, "precheck_crate", precheck), patch.object(crates, "confirm_crate", confirm):
        for attempt in range(2):
            try:
                crates.publish_loop(manifest, "a" * 40, "origin", 1, crates.Deadline(60), runtime)
            except InterruptedError:
                if attempt:
                    raise
            else:
                break
    return events


def review_scan(samples, fault):
    return [scan(before, after, fault) for before, after in samples]


if __name__ == "__main__":
    workflows = {f.__name__: f for f in (merge_line, review_gate, review_scan, release_path)}
    with contextlib.redirect_stdout(sys.stderr):
        observations = list(workflows[sys.argv[1]](json.loads(sys.argv[2]), sys.argv[3]))
    print(json.dumps(observations))
