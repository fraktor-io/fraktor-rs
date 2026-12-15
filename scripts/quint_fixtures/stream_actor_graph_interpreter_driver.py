# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/actor_graph_interpreter_driver.qnt` (#122)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_graph_interpreter_driver",
    runs=(
        "asyncCallbackAutoProgressTest",
        "stageTimerAutoFireTest",
        "boundaryDemandAndCancelTest",
        "syncLimitResumeTest",
        "timerDueFiresOnResumeTest",
        "abruptShutdownAbortsLiveGraphTest",
    ),
    fields=(
        "driverState",
        "asyncPending",
        "wakeScheduled",
        "timerArmed",
        "timerDue",
        "boundaryDemand",
        "boundaryCancelled",
        "currentLimit",
        "resumePending",
        "deliveredCount",
        "timerFires",
        "aborted",
        "postStopCount",
        "lastAction",
    ),
    mutants=(
        Mutant(
            name="lost_async_wake",
            edits=(
                (
                    "asyncPending' = asyncPending + 1,\n    wakeScheduled' = true,",
                    "asyncPending' = asyncPending + 1,\n    wakeScheduled' = wakeScheduled,",
                ),
            ),
            runs=("asyncCallbackAutoProgressTest",),
            skips=(("asyncCallbackAutoProgressTest", ("deliverAsyncWake", "completeGraph")),),
            violates=("noLostAsyncWake", "enqueueAsyncInput"),
        ),
        Mutant(
            name="starve_timer_on_resume",
            edits=(
                (
                    "timerArmed' = if (timerDue) false else timerArmed,\n"
                    "    timerDue' = false,\n"
                    "    timerFires' = if (timerDue and timerFires < 2) timerFires + 1 else timerFires,",
                    "timerArmed' = timerArmed,\n    timerDue' = timerDue,\n    timerFires' = timerFires,",
                ),
            ),
            runs=("timerDueFiresOnResumeTest",),
            skips=(("timerDueFiresOnResumeTest", ("completeGraph",)),),
            violates=("noStarvedTimerOnResume", "handleResume"),
        ),
    ),
)
