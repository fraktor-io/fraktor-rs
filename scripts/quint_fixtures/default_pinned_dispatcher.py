"""The fixture of crates/actor/bundle/specs/interface/default_pinned_dispatcher_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "default_pinned_dispatcher",
    runs=(
        "defaultPinnedWithDeadLetterAndActorsTest",
        "defaultPinnedWithBootstrapRunsPinnedTest",
        "defaultPinnedIgnoresBootstrapAndReregisterTest",
        "aliasedPinnedWithDeadLetterTest",
        "abnormalInFlightReentryAndRollbackTest",
        "purePolicyEdgeCasesTest",
    ),
    fields=("state",),
    mutants=(
        Mutant("default_kind_always_default", (), ("bugDefaultKindAlwaysDefaultTest",)),
        Mutant("dead_letter_not_pinned", (), ("bugDeadLetterNotPinnedTest",)),
        Mutant("failed_build_leaks_slot", (), ("bugFailedBuildLeaksSlotTest",)),
        Mutant("balancing_overwritten_to_fork_join", (), ("bugBalancingOverwrittenToForkJoinTest",)),
    ),
)
