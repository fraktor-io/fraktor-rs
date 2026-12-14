"""The fixture of crates/fraktor-actor/specs/actor_system_scope_termination.qnt (#132)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "actor_system_scope_termination",
    runs=("scopeExitTerminatesSystemTest", "scopeExitWithIdleSystemTest"),
    fields=("state",),
    mutants=(
        Mutant(
            "negative", (), ("dropSkipsTerminationBreaksInvariantTest", "dropLeavesBoundaryPendingBreaksInvariantTest")
        ),
    ),
)
