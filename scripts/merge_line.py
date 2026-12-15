#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Decide the next move of the merge line, version 1 (#569). Pure: no clock, no network.

The line is every open, non-draft PR to `main` from this repository (a merge group of a
fork PR alone fails its precondition check), ordered `bug` label first, then larger change
first (additions plus deletions), then oldest created first. A PR is skipped while its owner
or a reviewer must act (a failed required check, an unresolved review thread, a conflict, the
`merge-hold` label) and while its required checks are still running.

- While any PR is in the merge queue, nothing moves: the merge group only compares
  fingerprints today, so one PR goes in at a time.
- The first PR that is green, contains the current `main`, is reported mergeable by GitHub
  and has a clean merge state (nothing else, such as a required review, blocks it) gets
  auto-merge (squash, pinned to its head commit). When that PR already carries auto-merge,
  no other PR is armed.
- The first two green PRs that are behind `main` get update-branch, whether or not a PR is
  armed, so the next ones are ready when the armed one merges.

The decision reads only GitHub state, so running it twice changes nothing twice: a PR that
already carries auto-merge is not armed again, and an updated PR is pending until its new
checks finish.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

SUCCESS, PENDING, FAILURE = "success", "pending", "failure"
MERGEABLE, CONFLICTING = "MERGEABLE", "CONFLICTING"
READY_MERGE_STATES = frozenset({"CLEAN", "UNSTABLE", "HAS_HOOKS"})
UPDATE_LIMIT = 2
HOLD_LABEL = "merge-hold"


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


@dataclass(frozen=True)
class Action:
    kind: str  # "arm" or "update_branch"
    pr: int
    head: str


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


def base_candidates(pulls: Iterable[Pull], queued_outside: Iterable[int] = ()) -> list[int]:
    """The PRs whose `current` the decision reads: the green PRs no one has to act on."""
    order = line_order(pulls)
    if any(p.in_queue for p in order) or any(True for _ in queued_outside):
        return []
    return [p.number for p in _green(order)]


def _green(order: list[Pull]) -> list[Pull]:
    return [p for p in order if owner_must_act(p) is None and p.checks == SUCCESS]


def _ready(p: Pull) -> bool:
    return p.current and p.mergeable == MERGEABLE and p.merge_state in READY_MERGE_STATES


def decide(pulls: Iterable[Pull], queued_outside: Iterable[int] = ()) -> Decision:
    """`queued_outside` are PRs in the merge queue that are not in the line (a fork or draft PR)."""
    order = line_order(pulls)
    numbers = tuple(p.number for p in order)
    queued = [p.number for p in order if p.in_queue] + sorted(queued_outside)
    if queued:
        return Decision(numbers, (), (f"merge queue holds {', '.join(f'#{n}' for n in queued)}: nothing moves",))
    waits = [f"#{p.number} skipped: {reason}" for p in order if (reason := owner_must_act(p))]
    waits += [
        f"#{p.number} skipped: required checks are {p.checks}"
        for p in order
        if not owner_must_act(p) and p.checks != SUCCESS
    ]
    green = _green(order)
    actions = []
    target = next((p for p in green if _ready(p)), None)
    if target is not None and target.auto_merge:
        waits.append(f"#{target.number} already carries auto-merge (since {target.armed_at or 'unknown'})")
    elif target is not None:
        actions.append(Action("arm", target.number, target.head))
    for p in green:
        if p.current and not _ready(p):
            waits.append(f"#{p.number} waits: GitHub reports it {p.mergeable}/{p.merge_state}")
    behind = [p for p in green if not p.current][:UPDATE_LIMIT]
    actions += [Action("update_branch", p.number, p.head) for p in behind]
    return Decision(numbers, tuple(actions), tuple(waits))
