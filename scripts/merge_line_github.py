#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the merge line once (#569, #584): read GitHub, decide, and act in act mode.

  merge_line_github.py --mode shadow   write the line and its decisions to the job summary
  merge_line_github.py --mode act      also enable auto-merge and update branches
  merge_line_github.py --stage 1       version 1: one PR at a time, nothing moves while the
                                       merge queue holds a PR (default 2: every ready PR)

`gh` reads the credential from GH_TOKEN. In act mode it must be the GitHub App token:
auto-merge, the merge group and update-branch started with GITHUB_TOKEN start no workflow
run, so the merge group checks and the new head's checks would never report.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from merge_line import (  # noqa: E402
    ACT,
    CONFLICTING,
    EJECTED_LABEL,
    FAILURE,
    HOLD_LABEL,
    PARALLEL,
    PENDING,
    SERIAL,
    SHADOW,
    SUCCESS,
    Action,
    Decision,
    Pull,
    base_candidates,
    decide,
    overlaps,
    review_gate,
    summary,
)

BUG_LABEL = "bug"
OK_CONCLUSIONS = {"SUCCESS", "NEUTRAL", "SKIPPED"}
REVIEW_APPS = {"CodeRabbit": "coderabbitai", "Cursor Bugbot": "cursor"}
RUN_CONCLUSIONS = OK_CONCLUSIONS | {
    "ACTION_REQUIRED", "CANCELLED", "FAILURE", "STALE", "STARTUP_FAILURE", "TIMED_OUT",
}
NOT_EJECTED = {"merged", "manual"}
TRANSIENT = re.compile(r"error connecting|TLS handshake|timed out|timeout|connection reset|EOF|HTTP 50[234]", re.I)

LIST_QUERY = """query($owner:String!,$name:String!,$cursor:String){repository(owner:$owner,name:$name){
 pullRequests(states:OPEN,baseRefName:"main",first:100,after:$cursor,orderBy:{field:CREATED_AT,direction:ASC}){
  pageInfo{hasNextPage endCursor} nodes{number isDraft isCrossRepository isInMergeQueue}}}}"""

PR_FIELDS = """id number headRefOid createdAt additions deletions mergeable mergeStateStatus isInMergeQueue
 autoMergeRequest{enabledAt}
 ready:timelineItems(last:1,itemTypes:[READY_FOR_REVIEW_EVENT]){nodes{... on ReadyForReviewEvent{createdAt}}}
 lastForcePush:timelineItems(last:1,itemTypes:[HEAD_REF_FORCE_PUSHED_EVENT]){nodes{... on HeadRefForcePushedEvent{createdAt}}}
 reviews(last:100){nodes{author{login} commit{oid} submittedAt}}
 labels(first:100){totalCount nodes{name}} reviewThreads(first:100){totalCount nodes{isResolved}}
 timelineItems(last:100,itemTypes:[REMOVED_FROM_MERGE_QUEUE_EVENT,HEAD_REF_FORCE_PUSHED_EVENT,PULL_REQUEST_COMMIT]){nodes{
  __typename ... on RemovedFromMergeQueueEvent{createdAt reason} ... on HeadRefForcePushedEvent{afterCommit{oid}}
  ... on PullRequestCommit{commit{oid}}}}
 commits(last:1){nodes{commit{oid committedDate statusCheckRollup{contexts(first:100){totalCount nodes{__typename
  ... on CheckRun{name status conclusion startedAt completedAt databaseId title checkSuite{createdAt}}
  ... on StatusContext{context state createdAt description creator{login}}}}}}}}"""

ARM = (
    "mutation($id:ID!,$head:GitObjectID!){enablePullRequestAutoMerge("
    "input:{pullRequestId:$id,expectedHeadOid:$head,mergeMethod:SQUASH}){clientMutationId}}"
)

Runner = Callable[[list[str]], str]


def gh(args: list[str]) -> str:
    done = subprocess.run(["gh", *args], capture_output=True, text=True, timeout=120)
    if done.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args[:2])}: {done.stderr.strip()[:300]}")
    return done.stdout


def retrying(run: Runner, tries: int = 3, wait: float = 5.0, sleep: Callable[[float], None] = time.sleep) -> Runner:
    """Retry network blips a few seconds apart; any other gh error raises at once."""

    def call(args: list[str]) -> str:
        for attempt in range(tries):
            try:
                return run(args)
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                if attempt == tries - 1 or not TRANSIENT.search(str(error)):
                    raise
                sleep(wait)
        raise AssertionError("unreachable")

    return call


def required_checks(contexts: list[dict], required: frozenset[str], ready_since: str = "") -> str:
    """success, pending or failure over the required checks; a required check not reported yet
    is pending (its gate job is created only when the jobs it needs finish). Only the newest
    context of each name counts, so a failed run that was rerun no longer decides. A context
    that started before the PR last became ready (`ready_since`) is not counted: a Draft run
    passes the gates with the heavy checks skipped (#640, #646)."""
    groups: dict[str, list[dict]] = {name: [] for name in required}
    for c in contexts:
        name = c.get("name") or c.get("context")
        if ready_since and _started(c) and _started(c) < ready_since:
            continue
        if name in groups:
            groups[name].append(c)
    states = [_latest_state(group, _state) or PENDING for group in groups.values()]
    if FAILURE in states:
        return FAILURE
    return SUCCESS if all(s == SUCCESS for s in states) else PENDING


def _latest_state(contexts: list[dict], evaluate: Callable[[dict], str]) -> str | None:
    if not contexts:
        return None
    newest = max(map(_age, contexts))
    outcomes = {evaluate(c) for c in contexts if _age(c) == newest}
    if len(outcomes) != 1:
        name = contexts[0].get("name") or contexts[0]["context"]
        raise RuntimeError(f"conflicting latest {name} statuses")
    return outcomes.pop()


def _age(c: dict) -> tuple[int, str]:
    """Newer sorts larger. A CheckRun by databaseId first (a queued rerun has no time yet), then
    startedAt or completedAt; a StatusContext by createdAt."""
    if c["__typename"] == "CheckRun":
        return (c.get("databaseId") or 0, c.get("startedAt") or c.get("completedAt") or "")
    return (0, c.get("createdAt") or "")


def _started(c: dict) -> str:
    """When the run behind a context started. A check run takes its suite's creation, the event
    that started the workflow run: a Draft run still going when the PR becomes ready creates its
    gate after the ready event, yet its suite is older (#646). Without a suite, its own start;
    "" for a queued check run, which is newer than any event."""
    if c["__typename"] == "CheckRun":
        suite = (c.get("checkSuite") or {}).get("createdAt")
        return suite or c.get("startedAt") or c.get("completedAt") or ""
    return c.get("createdAt") or ""


def ready_since(events: list[dict]) -> str:
    """When the PR last became ready for review, or "" for a PR that was never a Draft. The
    events come from a connection of their own, so no other timeline event pushes them out."""
    return max((e["createdAt"] for e in events), default="")


def _state(c: dict) -> str:
    if c["__typename"] == "CheckRun":
        if c["status"] != "COMPLETED":
            return PENDING
        return SUCCESS if c["conclusion"] in OK_CONCLUSIONS else FAILURE
    return {"SUCCESS": SUCCESS, "FAILURE": FAILURE, "ERROR": FAILURE}.get(c["state"], PENDING)


def required_names(run: Runner, repo: str) -> frozenset[str]:
    """The required status checks of main's branch protection; none readable fails the run."""
    raw = json.loads(run(["api", f"repos/{repo}/branches/main", "--jq", ".protection.required_status_checks.contexts"]))
    if not raw:
        raise RuntimeError("no required status checks could be read for main")
    return frozenset(raw)


def graphql(run: Runner, query: str, **variables: str) -> dict:
    args = ["api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        args += ["-f", f"{key}={value}"]
    response = json.loads(run(args))
    if response.get("errors") or not isinstance(response.get("data"), dict):
        raise RuntimeError("incomplete GraphQL response")
    return response["data"]


@dataclass(frozen=True)
class Line:
    pulls: list[Pull]
    node_ids: dict[int, str]
    queued_outside: tuple[int, ...]


def list_open(run: Runner, owner: str, name: str) -> list[dict]:
    """Every open PR to main, all pages."""
    nodes, cursor = [], None
    while True:
        variables = {"owner": owner, "name": name} | ({"cursor": cursor} if cursor else {})
        page = graphql(run, LIST_QUERY, **variables)["repository"]["pullRequests"]
        nodes += page["nodes"]
        if not page["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = page["pageInfo"]["endCursor"]


def review_app(run: Runner, repo: str, head: str, check: dict) -> dict:
    """Match the repository check run to the GraphQL snapshot before trusting its app."""
    run_id = check["databaseId"]
    detail = json.loads(run(["api", f"repos/{repo}/check-runs/{run_id}"]))
    if (
        not isinstance(detail, dict)
        or detail.get("message")
        or detail.get("errors")
        or detail.get("id") != run_id
        or detail.get("head_sha") != head
        or detail.get("name") != check["name"]
        or (detail.get("app") or {}).get("slug") != REVIEW_APPS[check["name"]]
    ):
        raise RuntimeError(f"cannot verify review check run {run_id}")
    return detail["app"]


def verify_checks(run: Runner, repo: str, pr: dict, required: frozenset[str]) -> None:
    """Validate ordering evidence before selecting the newest required and review checks."""
    commit = pr["commits"]["nodes"][0]["commit"]
    head = pr["headRefOid"]
    if not head or commit["oid"] != head:
        raise RuntimeError("head changed while reading review checks")
    contexts = (commit.get("statusCheckRollup") or {}).get("contexts")
    if not contexts or contexts["totalCount"] != len(contexts["nodes"]):
        raise RuntimeError("incomplete check contexts")
    seen = set()
    for check in contexts["nodes"]:
        if check["__typename"] == "StatusContext":
            if check["context"] in required and not check.get("createdAt"):
                raise RuntimeError("missing required status timestamp")
            if check["context"] == "CodeRabbit" and (
                not (check.get("creator") or {}).get("login")
                or not check.get("createdAt")
                or check.get("state") not in {"PENDING", "SUCCESS", "FAILURE", "ERROR", "EXPECTED"}
            ):
                raise RuntimeError("incomplete CodeRabbit status")
            continue
        if check["__typename"] != "CheckRun" or not check.get("name"):
            raise RuntimeError("unknown check context")
        if check["name"] not in REVIEW_APPS and check["name"] not in required:
            continue
        run_id = check.get("databaseId")
        suite = check.get("checkSuite")
        if type(run_id) is not int or run_id <= 0 or run_id in seen:
            raise RuntimeError("missing or ambiguous check run ID")
        if check["name"] in REVIEW_APPS and not (suite or {}).get("createdAt"):
            raise RuntimeError("missing or ambiguous review run")
        seen.add(run_id)
        if check.get("status") == "COMPLETED":
            if check.get("conclusion") not in RUN_CONCLUSIONS:
                raise RuntimeError("unknown check conclusion")
        elif check.get("status") not in {"QUEUED", "REQUESTED", "WAITING", "PENDING", "IN_PROGRESS"}:
            raise RuntimeError("unknown check run status")
        if check["name"] in REVIEW_APPS:
            suite["app"] = review_app(run, repo, head, check)


def read_line(run: Runner, repo: str, stage: int = PARALLEL) -> Line:
    """The open non-draft PRs to main from this repository, their node ids for the mutations, and
    the PRs in the merge queue that are not in the line (fork or draft), read before filtering."""
    owner, name = repo.split("/")
    listed = list_open(run, owner, name)
    numbers = [p["number"] for p in listed if not p["isDraft"] and not p["isCrossRepository"]]
    outside = tuple(p["number"] for p in listed if p["isInMergeQueue"] and p["number"] not in numbers)
    if not numbers:
        return Line([], {}, outside)
    fields = " ".join(f"p{n}:pullRequest(number:{n}){{{PR_FIELDS}}}" for n in numbers)
    query = f"query($owner:String!,$name:String!){{repository(owner:$owner,name:$name){{{fields}}}}}"
    raw = graphql(run, query, owner=owner, name=name)["repository"]
    required = required_names(run, repo)
    now = dt.datetime.now(dt.timezone.utc)
    for n in numbers:
        verify_checks(run, repo, raw[f"p{n}"], required)
    pulls = [to_pull(raw[f"p{n}"], required, now) for n in numbers]
    candidates = base_candidates(pulls, outside, stage)
    if candidates:
        main = json.loads(run(["api", f"repos/{repo}/commits/main", "--jq", "{sha: .sha}"]))["sha"]
        pulls = [replace(p, current=contains(run, repo, main, p.head)) if p.number in candidates else p for p in pulls]
    if stage == PARALLEL:
        pulls = [
            replace(p, conflict_noted=conflict_noted(run, repo, p.number, p.head)) if p.mergeable == CONFLICTING else p
            for p in pulls
        ]
    return Line(pulls, {n: raw[f"p{n}"]["id"] for n in numbers}, outside)


def conflict_comment(head: str) -> str:
    return (
        "The merge line skips this PR because it conflicts with `main`. Merge `main` into it or"
        " rebase it; the merge line arms it once it is green and mergeable again.\n\n"
        f"<!-- merge-line:conflict {head} -->"
    )


def ejected_at(timeline: list[dict], head: str) -> str:
    """When the merge queue last removed the current head with a failure, or "". A removal event
    does not name the head it removed, so the head at the event is the commit of the last head
    change (a pushed commit or a force push) before it in the timeline, which lists them in the
    order they reached the PR. With no head change in view before the event, the head counts as
    the removed one unless it changed after the event."""
    failed = [i for i, e in enumerate(timeline) if _kind(e) == "removed" and e.get("reason") not in NOT_EJECTED]
    if not failed:
        return ""
    at = failed[-1]
    before = [_oid(e) for e in timeline[:at] if _kind(e) == "head"]
    after = [_oid(e) for e in timeline[at + 1 :] if _kind(e) == "head"]
    removed_head = before[-1] if before else (None if after else head)
    return timeline[at]["createdAt"] if removed_head == head else ""


def _kind(e: dict) -> str:
    if e["__typename"] == "RemovedFromMergeQueueEvent":
        return "removed"
    return "head" if e["__typename"] in ("PullRequestCommit", "HeadRefForcePushedEvent") else ""


def _oid(e: dict) -> str | None:
    commit = e.get("commit") if e["__typename"] == "PullRequestCommit" else e.get("afterCommit")
    return (commit or {}).get("oid")


def conflict_noted(run: Runner, repo: str, number: int, head: str) -> bool:
    """Whether any comment on the PR, across every page, carries the conflict marker of `head`."""
    marker = f"<!-- merge-line:conflict {head} -->"
    jq = f".[] | select(.body | endswith({json.dumps(marker)})) | .id"
    out = run(["api", "--paginate", f"repos/{repo}/issues/{number}/comments?per_page=100", "--jq", jq])
    return bool(out.strip())


def review_start(r: dict, commit: dict, contexts: list[dict]) -> str:
    """Approximate the push with the first suite, bounded by the latest force push and ready event."""
    suites = [(c.get("checkSuite") or {}).get("createdAt") for c in contexts]
    pushed = min((at for at in suites if at), default=commit.get("committedDate") or r["createdAt"])
    ready = ready_since(r["ready"]["nodes"]) or r["createdAt"]
    force_push = max((e["createdAt"] for e in r["lastForcePush"]["nodes"]), default="")
    return max(pushed, ready, force_push)


def latest_check(contexts: list[dict], name: str, app: str) -> dict | None:
    checks = [
        c
        for c in contexts
        if c.get("name") == name and ((c.get("checkSuite") or {}).get("app") or {}).get("slug") == app
    ]
    return max(checks, key=_age, default=None)


def _review_message(message: str | None) -> str:
    text = (message or "").lower()
    return SUCCESS if "rate limit" in text or "skipped" in text else FAILURE


def _coderabbit_status(status: dict) -> str:
    if status["state"] == "PENDING":
        return PENDING
    if status["state"] == "SUCCESS":
        return SUCCESS
    return _review_message(status.get("description"))


def coderabbit_state(r: dict, contexts: list[dict]) -> str | None:
    check = latest_check(contexts, "CodeRabbit", "coderabbitai")
    statuses = [
        c
        for c in contexts
        if c.get("context") == "CodeRabbit" and (c.get("creator") or {}).get("login") == "coderabbitai"
    ]
    status = _latest_state(statuses, _coderabbit_status)
    if (check and check["status"] != "COMPLETED") or status == PENDING:
        return PENDING
    if any(
        (review.get("author") or {}).get("login") == "coderabbitai"
        and (review.get("commit") or {}).get("oid") == r["headRefOid"]
        and review["submittedAt"]
        for review in r["reviews"]["nodes"]
    ):
        return SUCCESS
    if check:
        if check["conclusion"] in {"SUCCESS", "SKIPPED"}:
            return SUCCESS
        return _review_message(check.get("title"))
    return status


def to_pull(r: dict, required: frozenset[str], now: dt.datetime) -> Pull:
    head_commits = r["commits"]["nodes"]
    head_commit = head_commits[0]["commit"] if head_commits else {}
    if head_commit.get("oid") != r["headRefOid"]:
        raise RuntimeError(f"#{r['number']} head changed while reading checks")
    rollup = head_commit.get("statusCheckRollup") or {}
    contexts = rollup.get("contexts") or {"totalCount": 0, "nodes": []}
    for what, connection in (
        ("check contexts", contexts),
        ("labels", r["labels"]),
        ("review threads", r["reviewThreads"]),
    ):
        if connection["totalCount"] > len(connection["nodes"]):
            raise RuntimeError(f"#{r['number']} has {connection['totalCount']} {what}; only the first 100 were read")
    labels = {label["name"] for label in r["labels"]["nodes"]}
    bugbot = latest_check(contexts["nodes"], "Cursor Bugbot", "cursor")
    return Pull(
        number=r["number"],
        head=r["headRefOid"],
        created_at=r["createdAt"],
        bug=BUG_LABEL in labels,
        lines=r["additions"] + r["deletions"],
        hold=HOLD_LABEL in labels,
        review=review_gate(
            review_start(r, head_commit, contexts["nodes"]),
            now,
            coderabbit_state(r, contexts["nodes"]),
            bugbot_running=bugbot is not None and bugbot["status"] != "COMPLETED",
        ),
        checks=required_checks(contexts["nodes"], required, ready_since(r["ready"]["nodes"])),
        unresolved=sum(1 for t in r["reviewThreads"]["nodes"] if not t["isResolved"]),
        mergeable=r["mergeable"],
        merge_state=r["mergeStateStatus"],
        auto_merge=r["autoMergeRequest"] is not None,
        armed_at=(r["autoMergeRequest"] or {}).get("enabledAt") or "",
        in_queue=r["isInMergeQueue"],
        ejected_at=ejected_at(r["timelineItems"]["nodes"], r["headRefOid"]),
        ejected_label=EJECTED_LABEL in labels,
    )


def contains(run: Runner, repo: str, base: str, head: str) -> bool:
    compare = json.loads(
        run(["api", f"repos/{repo}/compare/{base}...{head}?per_page=1", "--jq", "{behind_by: .behind_by}"])
    )
    return compare["behind_by"] == 0


def request(repo: str, node_ids: dict[int, str], a: Action) -> list[str]:
    """The `gh` arguments that carry out one action."""
    issue = f"repos/{repo}/issues/{a.pr}"
    requests = {
        "arm": lambda: ["api", "graphql", "-f", f"query={ARM}", "-f", f"id={node_ids[a.pr]}", "-f", f"head={a.head}"],
        "update_branch": lambda: [
            *("api", "-X", "PUT", f"repos/{repo}/pulls/{a.pr}/update-branch"),
            *("-f", f"expected_head_sha={a.head}"),
        ],
        "label_ejected": lambda: ["api", "-X", "POST", f"{issue}/labels", "-f", f"labels[]={EJECTED_LABEL}"],
        "unlabel_ejected": lambda: ["api", "-X", "DELETE", f"{issue}/labels/{EJECTED_LABEL}"],
        "comment_conflict": lambda: [
            "api",
            "-X",
            "POST",
            f"{issue}/comments",
            "-f",
            f"body={conflict_comment(a.head)}",
        ],
    }
    return requests[a.kind]()


def apply(run: Runner, repo: str, node_ids: dict[int, str], actions: tuple[Action, ...]) -> None:
    """Attempt every action; a head that moved since the read fails only its own action. Any
    failure fails the run after the rest are applied."""
    failed = []
    for a in actions:
        try:
            run(request(repo, node_ids, a))
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            failed.append(f"{a.kind} #{a.pr}: {error}")
    if failed:
        raise RuntimeError("; ".join(failed))


def armed_files(run: Runner, repo: str, pulls: list[Pull], decision: Decision) -> dict[int, list[str]]:
    """The changed paths of every armed PR: armed by this run, carrying auto-merge, or queued."""
    armed = {a.pr for a in decision.actions if a.kind == "arm"} | {
        p.number for p in pulls if p.auto_merge or p.in_queue
    }
    return {
        n: run(["api", "--paginate", f"repos/{repo}/pulls/{n}/files?per_page=100", "--jq", ".[].filename"]).splitlines()
        for n in sorted(armed)
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="merge_line_github.py")
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--mode", choices=(SHADOW, ACT), default=SHADOW)
    parser.add_argument("--stage", type=int, choices=(SERIAL, PARALLEL), default=PARALLEL)
    args = parser.parse_args(argv)
    if not args.repo:
        raise SystemExit("--repo or GITHUB_REPOSITORY is required")
    run = retrying(gh)
    line = read_line(run, args.repo, args.stage)
    pulls, node_ids = line.pulls, line.node_ids
    decision = decide(pulls, line.queued_outside, args.stage)
    if args.mode == ACT:
        apply(run, args.repo, node_ids, decision.actions)
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    shared = overlaps(armed_files(run, args.repo, pulls, decision))
    text = summary(args.mode, args.stage, now, pulls, decision, shared)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
            out.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
