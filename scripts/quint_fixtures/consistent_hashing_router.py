"""The fixture of crates/fraktor-actor/specs/consistent_hashing_router.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "consistent_hashing_router",
    runs=("mappingAndFallbackTest", "envelopeUnwrapAndWrapAroundTest", "plainAndEmptyToDeadLettersTest"),
    fields=("state",),
    mutants=(
        Mutant("drops_hash_mapping", (), ("bugDropsHashMappingTest",)),
        Mutant("no_envelope_unwrap", (), ("bugNoEnvelopeUnwrapTest",)),
    ),
)
