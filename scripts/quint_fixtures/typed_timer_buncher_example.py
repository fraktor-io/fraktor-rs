"""Quint traces for the timer buncher example."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/boundary/typed_timer_buncher_example_boundary.qnt",
    out="examples/tests/fixtures/typed_timer_buncher_example_traces.json",
    runs=("maxSizeOneTest", "fullBatchTest"),
    fields=("seen",),
    mutants=(
        Mutant(
            "early_first_flush",
            (("count > 0 and count + 1 == limit", "count + 1 == limit"),),
            runs=("maxSizeOneTest",),
            violates=("noInitialFlush", "add"),
        ),
    ),
)
