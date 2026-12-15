"""Replay the customer repository's capacity boundary and piped completions."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/classic_pipe_to_example.qnt",
    out="examples/tests/fixtures/classic_pipe_to_example_traces.json",
    runs=("repliesTest", "capacityTest"),
    fields=("event",),
    mutants=(
        Mutant(
            "over_capacity",
            (("val full = pending == 10", "val full = pending == 11"),),
            runs=("capacityTest",),
            violates=("bounded", "update"),
        ),
    ),
)
