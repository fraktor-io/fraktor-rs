# SPDX-License-Identifier: Apache-2.0
"""Standard-library deadline timer schedule / stop / deliver traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture

# The replay cannot tell a decision that waits for its deadline from one a
# stop keeps from running: both have not run.
NOT_RUN = {"Idle", "Pending", "Cancelled"}


# A decision stuck in its re-entrant schedule has already recorded that it
# decided; what tells the stuck timer from a working one is that the decision
# it schedules never runs (`NotRun`).
OBSERVED = {"Stuck": "Decided"}


def phase(entry: dict) -> str:
    tag = entry["tag"]
    return "NotRun" if tag in NOT_RUN else OBSERVED.get(tag, tag)


def observed_state(_field: str, state: dict) -> dict:
    entries = sorted(state["phase"]["#map"], key=lambda pair: int(pair[0]["#bigint"]))
    return {"phases": [phase(value) for _, value in entries]}


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_deadline_timer_traces.json",
    runs=(
        "dueDecisionDeliversTest",
        "stopBeforeDeadlineStopsTest",
        "stopAfterRunDoesNothingTest",
        "droppedStopJobStillRunsTest",
        "blockedDeliveryDoesNotDelayOthersTest",
        "decisionReschedulesFromTimerThreadTest",
        "spawnFailureStillDeliversTest",
        "cancelIgnoredViolatesInvariantTest",
        "cancelOnDropViolatesInvariantTest",
        "singleDeliveryThreadViolatesInvariantTest",
        "decideUnderLockViolatesInvariantTest",
        "spawnFailStallsViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
