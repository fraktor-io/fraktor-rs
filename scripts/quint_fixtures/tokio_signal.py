# SPDX-License-Identifier: Apache-2.0
"""Tokio wake signal (`TokioSignal`) traces."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> object:
    return int(entry["#bigint"]) if isinstance(entry, dict) and "#bigint" in entry else entry


def observed_state(_field: str, state: dict) -> dict:
    return {
        "raised": state["raised"],
        "hasPendingNotified": state["hasPendingNotified"],
        "waiter": state["waiter"]["tag"],
        "secondHasPendingNotified": state["secondHasPendingNotified"],
        "secondWaiter": state["secondWaiter"]["tag"],
        "notifyCount": number(state["notifyCount"]),
        "consumeCount": number(state["consumeCount"]),
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-tokio/specs/tokio_signal.qnt",
    out="crates/fraktor-actor-adaptor-tokio/tests/tokio_signal_traces.json",
    runs=(
        "notifyBeforeWaitConsumesOnceTest",
        "notifyBetweenArmAndParkIsNotLostTest",
        "notifyWhileParkedWakesWaiterTest",
        "timeoutRecheckCapturesConcurrentNotifyTest",
        "twoParkedWaitersBothWakeAndOneConsumesTest",
        "cancelParkedWaiterPreservesSignalForNextWaiterTest",
        "losePreWaitNotifyViolatesInvariantTest",
        "doubleConsumeViolatesInvariantTest",
        "skipTimeoutRecheckViolatesInvariantTest",
        "wakeOnlyOneWaiterViolatesInvariantTest",
        "consumeOnCancelViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
