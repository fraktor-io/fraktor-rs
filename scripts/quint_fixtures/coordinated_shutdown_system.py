"""The fixture of crates/fraktor-actor/specs/coordinated_shutdown_system.qnt (#1261, #47)."""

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
    ),
    fields=("system",),
    mutants=(
        # Before #1261 a run of the shutdown never ended its system; plus #47 hook negative controls.
        Mutant(
            "unwired",
            (),
            (
                "unwiredTest",
                "bugRegistersSystemHookWhenJvmHooksOffTest",
                "bugLeaksSystemHookOnTerminationTest",
                "bugPostTerminationExtensionLeaksHookTest",
            ),
        ),
    ),
)
