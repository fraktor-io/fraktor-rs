"""The fixture of crates/actor/bundle/specs/interface/coordinated_shutdown_watcher_contract.qnt (#2097)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "coordinated_shutdown_watcher",
    runs=(
        "reRegisterSameTaskAndCancelOneTest",
        "accessExtensionAfterTerminationTest",
        "actorTerminationWithoutStopMsgTest",
        "actorTerminationAlreadyStoppedTest",
        "watchSameActorTwiceInSamePhaseTest",
        "watchSameActorTwiceInDifferentPhasesTest",
    ),
    fields=("ws",),
    mutants=(
        Mutant(
            "negative",
            (),
            (
                "deduplicateByNameBreaksInvariantTest",
                "failExtensionAfterTerminationBreaksInvariantTest",
                "alwaysSendStopMsgBreaksInvariantTest",
                "prematureWatchCompleteBreaksInvariantTest",
                "ignoreSecondWatchBreaksInvariantTest",
                "skipEarlyPhaseWaitBreaksInvariantTest",
                "waitAfterKnownTerminationBreaksInvariantTest",
                "waitForAlreadyStoppedActorBreaksInvariantTest",
            ),
        ),
    ),
)
