#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Decide the next move of the merge line (#569, #584). Pure: no clock, no network.

The line is every open, non-draft PR to `main` from this repository (a merge group of a
fork PR alone fails its precondition check), ordered `bug` label first, then larger change
first (additions plus deletions), then oldest created first. A PR is skipped while its owner
or a reviewer must act (a failed required check, an unresolved review thread, a conflict, the
`merge-hold` label) and while its required checks are still running. A PR is ready when it is
green, is reported mergeable by GitHub and has a ready merge state (nothing else, such as a
required review, blocks it); in stage 1 it must also contain the current `main`.
Before arming, wait for CodeRabbit and any active Cursor Bugbot run for up to an hour.
If CodeRabbit has neither reviewed nor started a check, allow 15 minutes for it to start.

Stage 2 (`PARALLEL`, the default): while the merge queue is enabled, its merge group runs the
change-relevant checks on `main` plus the PR (#585), so the queue tests several PRs at once and
a PR behind `main` is tested on the current `main` there. Every ready PR that does not carry
auto-merge yet gets it (squash, pinned to its head commit), whatever the merge queue holds, and
no branch is updated. When the merge queue is disabled, no merge group will test a PR behind
`main`, so stage 2 arms only PRs that already contain `main` and leaves the others waiting. A PR
that conflicts with `main` is skipped and its owner gets one comment per head. A head the merge
queue removed with a failure (its merge group failed while its own checks stay green) is skipped
until a new push changes the head, so it is not armed into the same failure again; it carries
the `queue:ejected` label while it waits.

Stage 1 (`SERIAL`, version 1): while any PR is in the merge queue, nothing moves. Otherwise the
first ready PR gets auto-merge; when it already carries auto-merge, no other PR is armed.

Stage 1 also gives update-branch to the first two green PRs behind `main`, whether or not a
PR is armed, so the next one is ready when the armed one merges.

The decision reads only GitHub state, so running it twice changes nothing twice: a PR that
already carries auto-merge is not armed again, and an updated PR is pending until its new
checks finish.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

SUCCESS, PENDING, FAILURE = "success", "pending", "failure"
MERGEABLE, CONFLICTING = "MERGEABLE", "CONFLICTING"
READY_MERGE_STATES = frozenset({"CLEAN", "UNSTABLE", "HAS_HOOKS"})
REVIEW_GRACE = dt.timedelta(minutes=15)
REVIEW_CAP = dt.timedelta(minutes=60)
UPDATE_LIMIT = 2
HOLD_LABEL = "merge-hold"
EJECTED_LABEL = "queue:ejected"
SERIAL, PARALLEL = 1, 2
SHADOW, ACT = "shadow", "act"


@dataclass(frozen=True)
class ReviewGate:
    wait: str = ""
    override: str = ""


def review_gate(since: str, now: dt.datetime, coderabbit: str | None, bugbot_running: bool) -> ReviewGate:
    elapsed = now - dt.datetime.fromisoformat(since.replace("Z", "+00:00"))
    waiting = []
    if coderabbit in (PENDING, FAILURE) or (coderabbit is None and elapsed < REVIEW_GRACE):
        waiting.append("CodeRabbit")
    if bugbot_running:
        waiting.append("Cursor Bugbot")
    if not waiting:
        return ReviewGate()
    detail = f"{' and '.join(waiting)} on this head (since {since})"
    if elapsed >= REVIEW_CAP:
        minutes = int(REVIEW_CAP.total_seconds() // 60)
        return ReviewGate(override=f"{minutes}-minute limit reached for {detail}")
    return ReviewGate(wait=f"waiting for {detail}")


@dataclass(frozen=True)
class Pull:
    """An open, non-draft PR to main. `current` (contains main) is read only for `base_candidates`."""

    number: int
    head: str
    created_at: str
    bug: bool = False
    lines: int = 0
    hold: bool = False
    checks: str = PENDING
    unresolved: int = 0
    current: bool = False
    mergeable: str = MERGEABLE
    merge_state: str = "CLEAN"
    auto_merge: bool = False
    armed_at: str = ""
    in_queue: bool = False
    ejected_at: str = ""
    ejected_label: bool = False
    conflict_noted: bool = False
    review: ReviewGate = ReviewGate()


@dataclass(frozen=True)
class Action:
    kind: str  # "arm", "update_branch", "label_ejected", "unlabel_ejected" or "comment_conflict"
    pr: int
    head: str
    reason: str = ""


@dataclass(frozen=True)
class Decision:
    order: tuple[int, ...]
    actions: tuple[Action, ...]
    waits: tuple[str, ...]


def line_order(pulls: Iterable[Pull]) -> list[Pull]:
    return sorted(pulls, key=lambda p: (not p.bug, -p.lines, p.created_at, p.number))


def owner_must_act(p: Pull) -> str | None:
    if p.checks == FAILURE:
        return "a required check failed"
    if p.unresolved:
        return f"{p.unresolved} unresolved review thread(s)"
    if p.mergeable == CONFLICTING:
        return "conflicts with main"
    if p.hold:
        return f"carries the `{HOLD_LABEL}` label"
    return None


def ejected(p: Pull, stage: int, queue_enabled: bool = True) -> str | None:
    if stage == PARALLEL and queue_enabled and p.ejected_at:
        return f"the merge queue removed this head with a failure at {p.ejected_at}; waits for a new push"
    return None


def _skip(p: Pull, stage: int, queue_enabled: bool = True) -> str | None:
    return owner_must_act(p) or ejected(p, stage, queue_enabled)


def base_candidates(
    pulls: Iterable[Pull],
    queued_outside: Iterable[int] = (),
    stage: int = PARALLEL,
    queue_enabled: bool = True,
) -> list[int]:
    """The PRs whose `current` the decision reads: the green PRs no one has to act on.

    Stage 2 with an enabled merge queue arms behind-main PRs without reading `current`,
    because the queue tests them on `main`; with the queue disabled, and in stage 1, the
    decision needs `current` to keep a behind-main PR from landing unchecked.
    """
    order = line_order(pulls)
    if (stage == PARALLEL and queue_enabled) or any(p.in_queue for p in order) or any(True for _ in queued_outside):
        return []
    return [p.number for p in _green(order, stage, queue_enabled)]


def _green(order: list[Pull], stage: int, queue_enabled: bool = True) -> list[Pull]:
    return [p for p in order if _skip(p, stage, queue_enabled) is None and p.checks == SUCCESS and not p.in_queue]


def _ready(p: Pull, stage: int, queue_enabled: bool) -> bool:
    return (
        (p.current or (stage == PARALLEL and queue_enabled))
        and p.mergeable == MERGEABLE
        and p.merge_state in READY_MERGE_STATES
    )


def decide(
    pulls: Iterable[Pull],
    queued_outside: Iterable[int] = (),
    stage: int = PARALLEL,
    queue_enabled: bool = True,
) -> Decision:
    """`queued_outside` are PRs in the merge queue that are not in the line (a fork or draft PR)."""
    order = line_order(pulls)
    numbers = tuple(p.number for p in order)
    queued = [p.number for p in order if p.in_queue] + sorted(queued_outside)
    if stage == SERIAL and queued:
        return Decision(numbers, (), (f"merge queue holds {', '.join(f'#{n}' for n in queued)}: nothing moves",))
    waits = [f"#{p.number} is in the merge queue" for p in order if p.in_queue]
    waits += [f"#{p.number} skipped: {reason}" for p in order if (reason := _skip(p, stage, queue_enabled))]
    waits += [
        f"#{p.number} skipped: required checks are {p.checks}"
        for p in order
        if not _skip(p, stage, queue_enabled) and p.checks != SUCCESS
    ]
    green = _green(order, stage, queue_enabled)
    arms_behind_main = stage == PARALLEL and queue_enabled
    ready = []
    for p in green:
        if not _ready(p, stage, queue_enabled):
            if not p.current and stage == PARALLEL and not queue_enabled:
                waits.append(f"#{p.number} skipped: behind main and the merge queue is disabled")
            continue
        if p.review.wait and not p.auto_merge:
            waits.append(f"#{p.number} skipped: {p.review.wait}")
        else:
            ready.append(p)
    if stage == SERIAL:
        ready = ready[:1]
    actions = []
    for p in ready:
        if p.auto_merge:
            waits.append(f"#{p.number} already carries auto-merge (since {p.armed_at or 'unknown'})")
        else:
            actions.append(Action("arm", p.number, p.head, p.review.override))
    for p in green:
        if (p.current or arms_behind_main) and not _ready(p, stage, queue_enabled):
            waits.append(f"#{p.number} waits: GitHub reports it {p.mergeable}/{p.merge_state}")
    if stage == SERIAL:
        behind = [p for p in green if not p.current][:UPDATE_LIMIT]
        actions += [Action("update_branch", p.number, p.head) for p in behind]
    else:
        if queue_enabled:
            actions += [Action("label_ejected", p.number, p.head) for p in order if p.ejected_at and not p.ejected_label]
        actions += [
            Action("unlabel_ejected", p.number, p.head)
            for p in order
            if p.ejected_label and (not p.ejected_at or not queue_enabled)
        ]
        actions += [
            Action("comment_conflict", p.number, p.head)
            for p in order
            if p.mergeable == CONFLICTING and not p.conflict_noted
        ]
    return Decision(numbers, tuple(actions), tuple(waits))


def overlaps(files: Mapping[int, Iterable[str]]) -> list[tuple[int, int, tuple[str, ...]]]:
    """Each pair of PRs (lower number first) that touch a common path, with the shared paths."""
    sets = {n: frozenset(paths) for n, paths in files.items()}
    numbers = sorted(sets)
    return [
        (a, b, tuple(sorted(shared)))
        for i, a in enumerate(numbers)
        for b in numbers[i + 1 :]
        if (shared := sets[a] & sets[b])
    ]


def summary(
    mode: str,
    stage: int,
    now: str,
    pulls: list[Pull],
    decision: Decision,
    shared: list[tuple[int, int, tuple[str, ...]]],
) -> str:
    """The line, the decisions and the waits; `auto-merge since` shows when each armed PR was armed."""
    by_number = {p.number: p for p in pulls}
    rows = [
        f"## Merge line ({mode}, stage {stage}, {now})",
        "",
        "| # | PR | head | bug | lines | checks | contains main | unresolved | auto-merge since | in queue |",
    ]
    rows.append("|---|---|---|---|---|---|---|---|---|---|")
    for i, n in enumerate(decision.order, 1):
        p = by_number[n]
        cells = [
            str(i),
            f"#{n}",
            f"`{p.head[:8]}`",
            _yes(p.bug),
            str(p.lines),
            p.checks,
            _yes(p.current),
            str(p.unresolved),
            p.armed_at if p.auto_merge else "",
            _yes(p.in_queue),
        ]
        rows.append("| " + " | ".join(cells) + " |")
    verb = "Applied" if mode == ACT else "Would apply"
    rows += ["", f"### {verb} at {now}", ""]
    for action in decision.actions:
        reason = f" ({action.reason})" if action.reason else ""
        rows.append(f"- {action.kind} #{action.pr} at `{action.head[:8]}`{reason}")
    rows += ["", "### Waiting", ""] + [f"- {w}" for w in decision.waits]
    rows += ["", "### Armed PRs touching the same files", ""]
    rows += [f"- #{a} and #{b}: " + ", ".join(f"`{path}`" for path in paths) for a, b, paths in shared] or ["- none"]
    return "\n".join(rows) + "\n"


def _yes(flag: bool) -> str:
    return "yes" if flag else ""
