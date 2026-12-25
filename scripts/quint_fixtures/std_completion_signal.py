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
    spec="crates/actor/adaptor-std/specs/interface/std_completion_signal_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_completion_signal_traces.json",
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
