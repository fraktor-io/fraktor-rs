"""The fixture of the typed system actor supervision spec (#2537)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/system_actor_supervision_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/system_actor_supervision_traces.json",
    runs=("laterMessageBecomesDeadLetterTest", "queuedMessageAlsoBecomesDeadLetterTest"),
    fields=("state",),
    mutants=(
        Mutant(
            "no_stop_supervision",
            (("  pure def stopsOnFailure: bool = true", "  pure def stopsOnFailure: bool = false"),),
            violates=("failedSystemActorStops", "failSystemActor"),
        ),
    ),
)
