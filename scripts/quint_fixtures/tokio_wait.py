# SPDX-License-Identifier: Apache-2.0
"""Tokio blocking wait (`block_until` / `deadline_after`) traces."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> object:
    return int(entry["#bigint"]) if isinstance(entry, dict) and "#bigint" in entry else entry


def observed_state(_field: str, state: dict) -> dict:
    return {
        "hasDeadline": state["hasDeadline"],
        "deadline": number(state["deadline"]),
        "now": number(state["now"]),
        "futureReady": state["futureReady"],
        "phase": state["phase"]["tag"],
        "polls": number(state["polls"]),
        "futureDropped": state["futureDropped"],
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-tokio/specs/tokio_wait.qnt",
    out="crates/fraktor-actor-adaptor-tokio/tests/tokio_wait_traces.json",
    runs=(
        "readyBeforeDeadlineReturnsSomeTest",
        "expiredDeadlineReturnsNoneEvenIfReadyTest",
        "pendingFutureTimesOutAtDeadlineTest",
        "wakeFromAnotherThreadEndsBlockTest",
        "spuriousUnparkRepollsUntilWakeTest",
        "withoutDeadlineWaitsForWakeTest",
        "selfWakeInPollRepollsWithoutParkingTest",
        "pollBeforeDeadlineCheckViolatesInvariantTest",
        "ignoreSpuriousUnparkViolatesInvariantTest",
        "dropWakeWithoutDeadlineViolatesInvariantTest",
        "dropSelfWakeInPollViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
