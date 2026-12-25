# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/stage_actor_ref_contract.qnt` (GraphStage.StageActor / LazyDispatch, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stage_actor_ref",
    runs=(
        "receiveMessagesInOrderTest",
        "replyToSenderTest",
        "reentrantGetStageActorReusesRefTest",
        "becomeSwitchesBehaviorTest",
        "watchedStageSendsTerminatedOnStopTest",
        "watchAfterStopGetsTerminatedTest",
        "unwatchedStageSendsNoTerminatedTest",
        "poisonPillAndKillIgnoredWithWarningTest",
        "stopDropsQueuedAndInFlightMessagesTest",
        "selfTellIsQueuedNotNestedTest",
        "watchedTargetTerminatedDeliveredOnceTest",
        "watchStoppedTargetDeliversTerminatedOnceTest",
        "watchedTargetTerminatedReachesCurrentBehaviorTest",
        "unwatchedTargetTerminatedIsDroppedTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="deliver_unwatched_terminated",
            edits=(("      if (counted.targetWatched)", "      if (true)"),),
            runs=("unwatchedTargetTerminatedIsDroppedTest", "watchStoppedTargetDeliversTerminatedOnceTest"),
        ),
        Mutant(
            name="skip_kill_warning",
            edits=(("warnings: s.warnings + 1", "warnings: s.warnings + (if (m == MSG_KILL) 0 else 1)"),),
            runs=("poisonPillAndKillIgnoredWithWarningTest",),
        ),
    ),
)
