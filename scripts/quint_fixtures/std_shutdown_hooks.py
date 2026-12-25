# SPDX-License-Identifier: Apache-2.0
"""`ShutdownHookRegistry` add / remove / trigger / complete / reentrant traces (#143)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    phase = state["phase"]["tag"]
    return {
        "inProgress": phase != "Open",
        "completed": phase == "Completed",
        "registeredCount": len(state["registered"]["#set"]),
        "executedCount": int(state["executedCount"]["#bigint"]),
        "lastRejected": state["lastRejected"],
        "secondWaiting": state["secondWaiting"],
        "reentrantReturned": state["reentrantReturned"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/boundary/std_shutdown_hooks_boundary.qnt",
    out="crates/actor/adaptor-std/tests/std_shutdown_hooks_traces.json",
    runs=(
        "addRemoveAndTriggerTest",
        "lateAddAndRemoveRejectedTest",
        "secondEntryWaitsTest",
        "reentrantTriggerReturnsTest",
        "allowLateAddViolatesInvariantTest",
        "runCancelledHookDivergesTest",
        "runTwiceOnSecondTriggerDivergesTest",
        "runTwiceOneHookDivergesTest",
        "returnWithoutWaitingDivergesTest",
        "reentrantWaitsDivergesTest",
    ),
    fields=("s",),
    project=observed_state,
)
