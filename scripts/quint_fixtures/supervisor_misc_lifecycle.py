"""The fixture of crates/actor/bundle/specs/interface/supervisor_misc_lifecycle_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "supervisor_misc_lifecycle",
    runs=(
        "preCreationTopLevelActorAndRouterTest",
        "preCreationChildActorAndRouterTest",
        "stressHierarchyResumeRestartStopShutdownTest",
        "dispatcherPinnedAndSharedRestartTest",
        "childTerminatedRecreateThenParentStopTest",
    ),
    fields=("w",),
    mutants=(
        Mutant("top_level_logs_config", (), ("topLevelLogsConfigInsteadOfInitBreaksInvariantTest",)),
        Mutant("child_leaks_reserved_name", (), ("childLeaksReservedNameBreaksInvariantTest",)),
        Mutant("stress_processes_while_suspended", (), ("stressProcessesWhileSuspendedBreaksInvariantTest",)),
        Mutant("stress_stops_while_suspended", (), ("stressStopsWhileSuspendedBreaksInvariantTest",)),
        Mutant("pinned_detaches_on_restart", (), ("pinnedDetachesOnRestartBreaksInvariantTest",)),
        Mutant("hook_reuses_old_uid", (), ("hookReusesOldUidBreaksInvariantTest",)),
        Mutant("hook_allows_create_while_terminating", (), ("hookAllowsCreateWhileTerminatingBreaksInvariantTest",)),
    ),
)
