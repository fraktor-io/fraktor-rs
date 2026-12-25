# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/actor_graph_interpreter_driver_contract.qnt` (#122, #355, #356, #376, #511)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_graph_interpreter_driver",
    runs=(
        "afterDelayTest",
        "missingClockTest",
        "ownershipRefusedTest",
        "asyncCallbackAutoProgressTest",
        "stageTimerAutoFireTest",
        "boundaryDemandAndCancelTest",
        "syncLimitResumeTest",
        "timerSyncLimitResumeTest",
        "cancelQueuedPullTest",
        "cancelAsyncPullTest",
        "cancelBehindSourceTest",
        "cancelBehindSourceWithTimerTest",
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
        "pendingEvents",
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
            name="unowned_admission",
            edits=(("hasClock and ownsIsland", "hasClock"),),
            runs=("ownershipRefusedTest",),
            violates=("admissionFailed", "ownershipRefused"),
        ),
        Mutant(
            name="clockless_admission",
            edits=(("hasClock and ownsIsland", "ownsIsland"),),
            runs=("missingClockTest",),
            violates=("admissionFailed", "missingClock"),
        ),
        Mutant(
            name="leaked_timer",
            edits=(
                (
                    "driverState == \"Running\", driverState' = \"Stopped\", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false",
                    "driverState == \"Running\", driverState' = \"Stopped\", asyncPending' = 0, wakeScheduled' = false, timerArmed' = timerArmed",
                ),
            ),
            runs=("abruptShutdownAbortsLiveGraphTest",),
            violates=("stoppedClearsDriverState", "abortDriver"),
        ),
        Mutant(
            name="live_completion",
            edits=(
                (
                    "driverState' = \"Stopped\", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,\n    boundaryDemand' = boundaryDemand",
                    "driverState' = \"Running\", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,\n    boundaryDemand' = boundaryDemand",
                ),
            ),
            runs=("asyncCallbackAutoProgressTest",),
            violates=("completionStopsActor", "completeGraph"),
        ),
        Mutant(
            name="early_cancel",
            edits=(
                (
                    "boundaryCancelled' = false, postStopCount' = 0,",
                    "boundaryCancelled' = (hasClock and ownsIsland), postStopCount' = 0,",
                ),
            ),
            runs=("afterDelayTest",),
            violates=("delayPending", "startAfterDelay"),
        ),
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
                    "    val res = driveTurn(SYNC_LIMIT, resumeFireTimers, timerDue,",
                    "    val res = driveTurn(SYNC_LIMIT, false, timerDue,",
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
        Mutant(
            name="lost_timer_cancel_wake",
            edits=(
                ("val cancelWake = cancelWakePending", "val cancelWake = cancelWakePending and not(res.timerFired)"),
                (
                    ".then(deliverAsyncWake).expect(not(wakeScheduled) and asyncPending == 1 "
                    "and currentLimit == 0 and resumePending)",
                    "",
                ),
            ),
            runs=("cancelBehindSourceWithTimerTest",),
        ),
        Mutant(
            name="dropped_cancel",
            edits=(
                ("val cancelWake = cancelWakePending", "val cancelWake = false"),
                (
                    ".then(deliverAsyncWake).expect(currentLimit == 0 and resumePending and postStopCount == 0)\n"
                    "    .then(handleResume)",
                    "",
                ),
            ),
            runs=("cancelBehindSourceTest",),
        ),
        Mutant(
            name="stale_cancelled_pull",
            edits=(
                (
                    "currentLimit' = SYNC_LIMIT - 2, pendingEvents' = 0,",
                    "currentLimit' = SYNC_LIMIT - 2, pendingEvents' = pendingEvents,",
                ),
            ),
            runs=("cancelQueuedPullTest",),
            violates=("stoppedClearsDriverState", "handleResume"),
        ),
        Mutant(
            name="undercharged_async_budget",
            edits=(
                (
                    "      currentLimit' = res.rem,\n"
                    "      pendingEvents' = res.pEvents,\n"
                    "      resumePending' = (resumePending or res.resumePending),\n"
                    "      resumeFireTimers' = if (not(resumePending) and res.resumePending) true else resumeFireTimers,",
                    "      currentLimit' = SYNC_LIMIT - 1,\n"
                    "      pendingEvents' = res.pEvents,\n"
                    "      resumePending' = resumePending,\n"
                    "      resumeFireTimers' = resumeFireTimers,",
                ),
            ),
            runs=("syncLimitResumeTest",),
            skips=(("syncLimitResumeTest", ("handleResume", "completeGraph")),),
            violates=("resumeOnlyWhenBudgetExhausted", "deliverAsyncWake"),
        ),
        Mutant(
            name="undercharged_timer_budget",
            edits=(
                (
                    "      currentLimit' = res.rem,\n"
                    "      pendingEvents' = res.pEvents,\n"
                    "      resumePending' = (resumePending or res.resumePending),\n"
                    "      resumeFireTimers' = if (not(resumePending) and res.resumePending) false else resumeFireTimers,",
                    "      currentLimit' = SYNC_LIMIT - 1,\n"
                    "      pendingEvents' = res.pEvents,\n"
                    "      resumePending' = resumePending,\n"
                    "      resumeFireTimers' = resumeFireTimers,",
                ),
            ),
            runs=("timerSyncLimitResumeTest",),
            skips=(("timerSyncLimitResumeTest", ("handleResume", "completeGraph")),),
            violates=("noLostAsyncWake", "deliverTimerTick"),
        ),
    ),
)
