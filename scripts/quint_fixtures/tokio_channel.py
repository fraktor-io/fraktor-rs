# SPDX-License-Identifier: Apache-2.0
"""Tokio unbounded channel (`TokioChannel`) traces."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> object:
    return int(entry["#bigint"]) if isinstance(entry, dict) and "#bigint" in entry else entry


def observed_state(_field: str, state: dict) -> dict:
    return {
        "queue": [number(item) for item in state["queue"]],
        "pending": number(state["pending"]),
        "closed": state["closed"],
        "signalRaised": state["signalRaised"],
        "waiter": state["waiter"]["tag"],
        "closedPostPhase": state["closedPostPhase"]["tag"],
        "lastPolled": number(state["lastPolled"]),
        "droppedBeforeRollback": state["droppedBeforeRollback"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-tokio/specs/interface/tokio_channel_contract.qnt",
    out="crates/actor/adaptor-tokio/tests/tokio_channel_traces.json",
    runs=(
        "postPollFifoAndSignalTest",
        "closePreservesQueuedAndRejectsNewPostTest",
        "postToClosedEmptyChannelKeepsPendingZeroAndSignalLowTest",
        "pollWithinReceivesConcurrentPostTest",
        "pollWithinTimesOutEmptyTest",
        "leakPendingOnClosedPostViolatesInvariantTest",
        "signalOnClosedPostViolatesInvariantTest",
        "dropQueuedOnCloseViolatesInvariantTest",
        "dropBeforePendingRollbackViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
