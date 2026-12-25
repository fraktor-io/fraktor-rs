"""The fixture of crates/actor/bundle/specs/interface/actor_system_scope_termination_contract.qnt (#132)."""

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
