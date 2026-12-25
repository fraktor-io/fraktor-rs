"""The fixture of crates/actor/kernel/specs/impl/dispatcher_creation_impl.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

# The spec's `init`, which a mutant swaps for its own so that a simulation
# starts in the broken mode.
INIT = 'action init = { nondet waits = Set(true, false).oneOf() initWith("fixed", waits) }'


def _starts_at(init: str) -> tuple[tuple[str, str], ...]:
    return ((INIT, f"action init = {init}"),)


FIXTURE = actor_fixture(
    "dispatcher_creation",
    runs=(
        "concurrentCallerWaitsForCreationTest",
        "waiterCreatesAfterFactoryPanicTest",
        "lastLeaveRetiresCreationTest",
        "stalePanicLeavesCreationFreeTest",
        "newCreationBesideStaleCallTest",
        "terminateRetiresCreationTest",
        "taskRetriesAfterTerminateTest",
        "taskPanicReleasesInhabitantTest",
        "taskPanicWithActorWakesWaiterTest",
        "racingCallersShareOneExecutorTest",
        "racerInstallsFirstTest",
        "racerSurvivesReserverPanicTest",
        "reentryIsRefusedTest",
        "reentryRacesWithoutContextTest",
        "reentryInstallsBeforeJoinTest",
    ),
    fields=("hostWaits", "inhabitants", "live", "terminated", "shutdowns", "stranded", "first", "second", "reentry"),
    mutants=(
        Mutant(
            "forget_waiters",
            _starts_at("initForgetWaiters"),
            ("forgetWaitersStrandsWaiterTest",),
            violates=("waitersFollowCreation", "firstPanics"),
        ),
        Mutant(
            "racing_create",
            _starts_at("initRacingCreate"),
            ("racingCreateMakesTwoTest",),
            violates=("oneCreationAtATime", "secondJoins"),
        ),
        Mutant(
            "refuse_without_waiting",
            _starts_at("initRefuseWithoutWaiting"),
            ("refuseWithoutWaitingStrandsTest",),
            violates=("noStranded", "secondJoins"),
        ),
        Mutant(
            "reentry_waits",
            _starts_at("initReentryWaits"),
            ("reentryWaitsTest",),
            violates=("reentryNeverWaits", "firstReenters"),
        ),
        Mutant(
            "retain_old_generation",
            _starts_at("initRetainOldGeneration"),
            ("retainOldGenerationStrandsRetryTest",),
            violates=("noStranded", "firstRetriesAfterTerminate"),
        ),
        Mutant(
            "leave_drops_task",
            _starts_at("initLeaveDropsTask"),
            ("leaveDropsTaskInhabitantTest",),
            violates=("taskKeepsInhabitant", "leave"),
        ),
    ),
)
