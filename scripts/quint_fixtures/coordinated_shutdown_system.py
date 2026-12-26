# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/interface/coordinated_shutdown_system_contract.qnt (#1261, #47, #144, #390, #549)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "coordinated_shutdown_system",
    runs=(
        "terminateWaitsForTheActorTest",
        "terminateWithoutTasksTest",
        "runEndsTheSystemTest",
        "notRunByTerminateTest",
        "terminateDirectlyWhileARunWaitsTest",
        "terminateOffRunLeavesSystemAliveTest",
        "terminateOffWaitsForActorAndLeavesSystemAliveTest",
        "conflictingConfigIsRejectedTest",
        "userHookWithRunByHookOffTerminateOffTest",
        "userHookWithRunByHookOnTerminateOffTest",
        "userHookWithRunByHookOnTerminateOnTest",
        "userHookWithRunByHookOnJvmHooksOffTest",
        "accessExtensionAfterTerminationTest",
        "exitProcessAfterTerminateTest",
        "exitProcessImmediateWhenTerminateOffTest",
        "exitProcessSkippedWhenHookRunningTest",
        "exitProcessImmediateWhileHookRunningTest",
        "exitProcessOnPhaseTimeoutTest",
        "exitProcessWaitsWithoutWaitClockTest",
        "cancelRefusedDuringShutdownInProgressThenSucceedsTest",
        "addUserHookRefusedDuringShutdownInProgressTest",
        "discardedUserHookClearsRegistrationTest",
        "reentrantHookCallbackSucceedsTest",
    ),
    fields=("system",),
    mutants=(
        # Before #1261 a run of the shutdown never ended its system; plus the #47/#390
        # hook and #144 exit-process negative controls.
        Mutant(
            "unwired",
            (),
            (
                "unwiredTest",
                "bugRegistersSystemHookWhenJvmHooksOffTest",
                "bugLeaksSystemHookOnTerminationTest",
                "bugPostTerminationExtensionLeaksHookTest",
                "exitProcessBugExitsWhenOffTest",
                "exitProcessBugExitsDuringHookTest",
                "bugCancelUserHookClearsDuringShutdownInProgressTest",
                "bugAddUserHookAdmitsDuringShutdownInProgressTest",
                "bugDiscardUserHookLeavesRegisteredTest",
            ),
        ),
        # The timeout waiter exits before termination without a wait clock to
        # measure the phase timeout (#144).
        Mutant(
            "ignores_wait_clock",
            (
                (
                    "decision == TerminateAndExit and s.waitClock and s.timeoutFirst",
                    "decision == TerminateAndExit and s.timeoutFirst",
                ),
            ),
            ("exitProcessWaitsWithoutWaitClockTest",),
            violates=("invariant", "runCustom"),
        ),
    ),
)
