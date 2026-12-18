# SPDX-License-Identifier: Apache-2.0
"""`CondvarSignalFactory` and `CondvarQueueConditionFactory` raise / signal / wait traces (#1212)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    return {"waits": int(state["waits"]["#bigint"]), "woke": state["woke"]}


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_condvar_factories.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_condvar_factories_traces.json",
    runs=(
        "eachSignalIsItsOwnTest",
        "aNewSignalStartsLoweredTest",
        "eachConditionIsItsOwnTest",
        "aNewConditionHasNoWaiterTest",
        "sharedSignalWakesTheOtherTest",
        "raisedSignalWakesAtOnceTest",
        "sharedConditionReachesTheFirstTest",
    ),
    fields=("s",),
    project=observed_state,
)
