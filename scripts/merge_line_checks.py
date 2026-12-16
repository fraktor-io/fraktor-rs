# SPDX-License-Identifier: Apache-2.0
"""Evaluate required checks and review evidence for a merge-line head."""

from __future__ import annotations

from collections.abc import Callable

from merge_line import FAILURE, PENDING, SUCCESS

OK_CONCLUSIONS = {"SUCCESS", "NEUTRAL", "SKIPPED"}
REVIEW_APPS = {"CodeRabbit": "coderabbitai", "Cursor Bugbot": "cursor"}
RUN_CONCLUSIONS = OK_CONCLUSIONS | {"ACTION_REQUIRED", "CANCELLED", "FAILURE", "STALE", "STARTUP_FAILURE", "TIMED_OUT"}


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


def review_start(r: dict, commit: dict, contexts: list[dict]) -> str:
    """Approximate the push with the first suite, bounded by the latest force push and ready event."""
    suites = [(c.get("checkSuite") or {}).get("createdAt") for c in contexts]
    pushed = min((at for at in suites if at), default=commit.get("committedDate") or r["createdAt"])
    ready = ready_since(r["ready"]["nodes"]) or r["createdAt"]
    force_push = max((e["createdAt"] for e in r["lastForcePush"]["nodes"]), default="")
    return max(pushed, ready, force_push)


def latest_check(contexts: list[dict], name: str) -> dict | None:
    checks = [
        c
        for c in contexts
        if c.get("name") == name and ((c.get("checkSuite") or {}).get("app") or {}).get("slug") == REVIEW_APPS[name]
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
    check = latest_check(contexts, "CodeRabbit")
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
