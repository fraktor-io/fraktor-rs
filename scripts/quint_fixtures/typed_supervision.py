"""The fixture of crates/actor-typed/kernel/specs/interface/typed_supervision_contract.qnt (#2196)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_supervision_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/typed_supervision_traces.json",
    runs=(
        "noStdActorErrorRestartAndLimitTest",
        "typeMismatchEscalatesTest",
        "backoffRestartAndResetTest",
        "unlimitedStartFailureStopsTest",
        "restartWaitsForChildTest",
        "backoffStartRetryHitsMaxRestartsTest",
        "stopSupervisionSuppressesParentErrorLogTest",
        "backoffStashOverflowPublishesInputTest",
        "bypassedMessageFailureRestartsTest",
        "unownedSupervisorSignalReachesBehaviorTest",
        "restartLimitOneStopsAtFirstStartFailureTest",
        "lastChildStoppedSetupFailureRetriesTest",
        "unownedSignalWhileRestartingTest",
        "restartSetupFailureThenRecoveryTest",
        "unlimitedRestartSetupFailurePropagatesTest",
        "restartSetupFailuresReachTheLimitTest",
        "restartSetupMismatchPropagatesTest",
    ),
    fields=(
        "strategy",
        "targetErr",
        "maxRestarts",
        "stopChildren",
        "catcherEnabled",
        "phase",
        "restartCount",
        "waitingChildren",
        "stashLen",
        "droppedCount",
        "droppedWithInput",
        "unownedSignalsDelivered",
        "unownedSignalsReceived",
        "timersActive",
        "preRestartCount",
        "escalated",
        "childFailedSent",
        "parentErrorLogged",
        "errorLogCount",
        "lastAction",
    ),
    mutants=(
        # Bug 1: mismatched error type is caught locally instead of escalating.
        Mutant(
            "mismatched_type_caught",
            (
                (
                    '  pure def matchesTarget(target: str, err: str): bool =\n    target == "Any" or target == err',
                    "  pure def matchesTarget(target: str, err: str): bool =\n    true",
                ),
            ),
            runs=("typeMismatchEscalatesTest",),
        ),
        # Bug 2: restart completes while stopped children are still terminating.
        Mutant(
            "restart_before_children_stop",
            (
                (
                    '        val immediate = strategy == "Restart" and toStop == 0\n        all {\n          phase\' = if (immediate) "Running" else "WaitingRestart",',
                    '        val immediate = strategy == "Restart"\n        all {\n          phase\' = if (immediate) "Running" else "WaitingRestart",',
                ),
            ),
            runs=("restartWaitsForChildTest",),
        ),
        # Bug 3: unlimited Restart restarts on start failure, causing an infinite loop.
        Mutant(
            "unlimited_start_restart_loops",
            (
                (
                    '    val unlimitedRestartLoop = strategy == "Restart" and maxRestarts == -1',
                    "    val unlimitedRestartLoop = false",
                ),
            ),
            runs=("unlimitedStartFailureStopsTest",),
        ),
        # Bug 4: parent ActorAdapter / user guardian logs TypedActorFailedError again (#2278).
        Mutant(
            "parent_logs_typed_actor_failed",
            (("  pure def parentLogsTypedFailed: bool = false", "  pure def parentLogsTypedFailed: bool = true"),),
            runs=("stopSupervisionSuppressesParentErrorLogTest",),
        ),
        # Bug 5: a full restart stash publishes Dropped without the input it
        # discards (#1397).
        Mutant(
            "dropped_without_input",
            (("  pure def droppedCarriesInput: bool = true", "  pure def droppedCarriesInput: bool = false"),),
            runs=("backoffStashOverflowPublishesInputTest",),
            violates=("droppedOverflowPublishesInput", "receiveWhileRestarting"),
        ),
        # Bug 6: the failure of a message of another type than the
        # supervisor's escapes the supervisor and stops the actor (#1397).
        Mutant(
            "bypassed_message_unsupervised",
            (
                (
                    "  pure def bypassedMessagesSupervised: bool = true",
                    "  pure def bypassedMessagesSupervised: bool = false",
                ),
            ),
            runs=("bypassedMessageFailureRestartsTest",),
            violates=("bypassedFailuresSupervised", "failOnBypassedMessage"),
        ),
        # Bug 7: a supervisor signal no supervisor owns is dropped instead of
        # reaching the behavior (#1397).
        Mutant(
            "unowned_signal_swallowed",
            (
                (
                    "  pure def unownedSignalsReachBehavior: bool = true",
                    "  pure def unownedSignalsReachBehavior: bool = false",
                ),
            ),
            runs=("unownedSupervisorSignalReachesBehaviorTest",),
            violates=("unownedSupervisorSignalsReachBehavior", "unownedSupervisorSignal"),
        ),
        # Bug 8: the first start failure does not count itself, so
        # `with_limit(1)` restarts once instead of stopping (#1397).
        Mutant(
            "start_limit_counts_from_zero",
            (
                (
                    "  pure def startLimitCountsThisFailure: bool = true",
                    "  pure def startLimitCountsThisFailure: bool = false",
                ),
            ),
            runs=("restartLimitOneStopsAtFirstStartFailureTest",),
            violates=("firstStartFailureCountsItself", "failOnStart"),
        ),
        # Bug 9: an unlimited Restart restarts again when the restarted setup
        # fails, recursing on the same stack (#1397).
        Mutant(
            "unlimited_chain_restarts",
            (
                (
                    "  pure def unlimitedChainPropagates: bool = true",
                    "  pure def unlimitedChainPropagates: bool = false",
                ),
            ),
            runs=("unlimitedRestartSetupFailurePropagatesTest",),
            violates=("unlimitedChainSetupFailurePropagates", "failOnMessageWithFailingRestart"),
        ),
    ),
)
