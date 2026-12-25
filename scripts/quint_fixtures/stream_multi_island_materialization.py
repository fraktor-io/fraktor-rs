# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/stream_multi_island_materialization_contract.qnt` (#888)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_multi_island_materialization",
    runs=(
        "multiIslandTransferAndIsolatedTimersTest",
        "partialSpawnFailureRollsBackTest",
        "multiElementThenShutdownBothIslandsTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="skip_rollback_on_spawn_failure",
            edits=(
                (
                    "retainedIslands: 0,\n      i0Timers: 0,\n      i1Timers: 0,\n      i0Stopped: true,\n      i1Stopped: true,",
                    "retainedIslands: 1,\n      i0Timers: 1,\n      i1Timers: 0,\n      i0Stopped: false,\n      i1Stopped: true,",
                ),
                (
                    "and st.i0Stopped\n        and st.retainedIslands == 0\n        and st.i0Timers == 0\n        and st.i1Timers == 0\n        and invariant",
                    "and not(st.i0Stopped)\n        and st.retainedIslands == 1\n        and st.i0Timers == 1",
                ),
            ),
            runs=("partialSpawnFailureRollsBackTest",),
            violates=("rollbackLeavesZeroRetainedAndTimers", "materializeGraphFailRollback"),
        ),
        Mutant(
            name="shared_timer_registry",
            edits=(
                (
                    "i0Stopped: true,\n      i0Timers: 0,\n      retainedIslands: st.retainedIslands - 1,",
                    "i0Stopped: true,\n      i0Timers: 0,\n      i1Timers: 0,\n      retainedIslands: st.retainedIslands - 1,",
                ),
                (
                    ".then(stopIsland0)\n      .then(fireIsland1Timer)\n      .then(stopIsland1)\n      .expect(\n        st.delivered == 1\n        and st.i1TimerFired\n        and st.i0Stopped\n        and st.i1Stopped\n        and st.retainedIslands == 0\n        and invariant\n      )",
                    ".then(stopIsland0)\n      .expect(\n        st.delivered == 1\n        and st.i0Stopped\n        and st.i1Timers == 0\n      )",
                ),
            ),
            runs=("multiIslandTransferAndIsolatedTimersTest",),
            violates=("siblingTimerPreservedAcrossIsland0Stop", "stopIsland0"),
        ),
    ),
)
