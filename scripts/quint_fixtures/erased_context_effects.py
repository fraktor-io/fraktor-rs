"""Port target for #1226: erased context effect traces."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/erased_context_effects.qnt",
    out="crates/fraktor-testkit-typed/tests/erased_context_effects_traces.json",
    runs=("deferredRestartTest",),
    fields=("events",),
    mutants=(
        Mutant("overwrite", (('append("first")', 'append("second")'),)),
        Mutant("discard", (('append("lost")', 'append("discarded")'),)),
        Mutant("deliver", (('append("deadRestart")', 'append("restarted")'),)),
    ),
)
