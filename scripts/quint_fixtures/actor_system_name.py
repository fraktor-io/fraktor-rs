"""The fixture of crates/actor/bundle/specs/interface/actor_system_name_contract.qnt (#132)."""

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
