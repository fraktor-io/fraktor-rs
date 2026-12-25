# SPDX-License-Identifier: Apache-2.0
"""`CondvarQueueCondition` enroll / wait / signal traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def phases(state: dict) -> list[str]:
    """The phase of each ticket, ordered by ticket."""
    entries = sorted(state["phase"]["#map"], key=lambda pair: int(pair[0]["#bigint"]))
    return [value["tag"] for _, value in entries]


def observed_state(_field: str, state: dict) -> dict:
    return {"phases": phases(state)}


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_condvar_queue_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_condvar_queue_traces.json",
    runs=(
        "signalReachesEarliestWaiterTest",
        "signalBeforeWaitIsKeptTest",
        "signalledTimedWaitReturnsTest",
        "expiredWaiterLeavesQueueTest",
        "broadcastSkipsReEnrolledWaiterTest",
        "loseEarlySignalViolatesInvariantTest",
        "wakeNewestFirstViolatesInvariantTest",
        "keepTimedOutTicketViolatesInvariantTest",
        "broadcastReachesReEnrollViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
