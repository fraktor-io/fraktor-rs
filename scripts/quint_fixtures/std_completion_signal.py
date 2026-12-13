# SPDX-License-Identifier: Apache-2.0
"""`CondvarCompletionSignal` notify / wait traces (#2598)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    return {
        "notifies": int(state["notifies"]["#bigint"]),
        "waiting": state["waiting"],
        "returned": int(state["returned"]["#bigint"]),
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_completion_signal.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_completion_signal_traces.json",
    runs=(
        "waitBlocksUntilNotifyTest",
        "notifyBeforeWaitIsKeptTest",
        "laterWaitsReturnTest",
        "forgetEarlyNotifyViolatesInvariantTest",
        "oneShotWakeViolatesInvariantTest",
        "wakeWithoutNotifyViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
