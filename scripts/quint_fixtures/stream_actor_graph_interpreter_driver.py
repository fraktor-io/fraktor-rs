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
        "shortCircuitTimerOnResumeTest",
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
        "shortCircuit",
        "resumeFireTimers",
        "starvedDueTimer",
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
                    "resumeTimers(resumeFireTimers and timerDue), shortCircuit' = shortCircuit,",
                    "resumeTimers(false), shortCircuit' = shortCircuit,",
                ),
            ),
            runs=("timerDueFiresOnResumeTest",),
            skips=(("timerDueFiresOnResumeTest", ("completeGraph",)),),
            violates=("noStarvedTimerOnResume", "handleResume"),
        ),
        Mutant(
            name="starve_timer_behind_short_circuit",
            edits=(
                (
                    "val timersFirst = resumeFireTimers and timerDue\n",
                    "val timersFirst = resumeFireTimers and timerDue and shortCircuit < 2\n",
                ),
            ),
            runs=("shortCircuitTimerOnResumeTest",),
            skips=(("shortCircuitTimerOnResumeTest", ("completeGraph",)),),
            violates=("noStarvedTimerOnResume", "handleResume"),
        ),
        Mutant(
            name="skip_backlog_after_timer",
            edits=(
                (
                    "val drained = if (timersFirst or shortCircuit < 2) 1 else 2\n",
                    "val drained = if (timersFirst) 0 else if (shortCircuit < 2) 1 else 2\n",
                ),
            ),
            runs=("shortCircuitTimerOnResumeTest",),
            skips=(("shortCircuitTimerOnResumeTest", ("completeGraph",)),),
        ),
    ),
)
