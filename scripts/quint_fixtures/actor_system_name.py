"""The fixture of crates/fraktor-actor/specs/actor_system_name.qnt (#132)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "actor_system_name",
    runs=("rejectEmptyNameTest", "rejectLeadingSymbolNamesTest", "rejectInvalidInnerNameTest", "acceptValidNamesTest"),
    fields=("state",),
    mutants=(
        Mutant(
            "negative",
            (),
            (
                "allowsEmptyBreaksInvariantTest",
                "allowsLeadingSymbolBreaksInvariantTest",
                "allowsInvalidInnerBreaksInvariantTest",
            ),
        ),
    ),
)
