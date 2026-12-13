"""The fixture of the typed system actor supervision spec (#2537)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/system_actor_supervision.qnt",
    out="crates/fraktor-testkit-typed/tests/system_actor_supervision_traces.json",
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
