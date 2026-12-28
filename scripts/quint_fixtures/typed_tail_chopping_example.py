"""Quint traces for the tail chopping example."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/boundary/typed_tail_chopping_example_boundary.qnt",
    out="examples/tests/fixtures/typed_tail_chopping_example_traces.json",
    runs=("primaryTest", "backupTest", "timeoutTest"),
    fields=("seen",),
    mutants=(
        Mutant(
            "reply_after_stop",
            (('val live = phase != "stopped"', "val live = true"),),
            runs=("backupTest",),
            violates=("oneOutcome", "reply"),
        ),
    ),
)
