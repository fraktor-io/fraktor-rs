# SPDX-License-Identifier: Apache-2.0
"""`RevolverSchedulerDriver` tick / sleep / close / drop traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture

# A driver whose `Drop` waits for its own thread stays inside the tick that
# dropped it: the replay sees that tick still running (`Ticking`) where a
# working driver has ended (`Exited`).
OBSERVED_PHASE = {"Deadlocked": "Ticking"}


def observed_state(_field: str, state: dict) -> dict:
    return {
        "phase": OBSERVED_PHASE.get(state["phase"]["tag"], state["phase"]["tag"]),
        "ticks": int(state["ticks"]["#bigint"]),
        "closes": int(state["closes"]["#bigint"]),
        "closer": state["closer"]["tag"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_scheduler_driver_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_scheduler_driver_traces.json",
    runs=(
        "advancedTicksAgainTest",
        "closeWakesSleepingDriverTest",
        "closeWaitsForTickInFlightTest",
        "dropOnDriverThreadEndsTest",
        "closeSkipsJoinViolatesInvariantTest",
        "missedWakeOnCloseViolatesInvariantTest",
        "joinSelfOnDropViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
