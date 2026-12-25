"""Replay the customer repository's capacity boundary and piped completions."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/actor/bundle/specs/boundary/classic_pipe_to_example_boundary.qnt",
    out="examples/tests/fixtures/classic_pipe_to_example_traces.json",
    runs=("repliesTest", "capacityTest", "refillTest", "restartTest"),
    fields=("event", "pending"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "over_capacity",
            (("val full = pending == 10", "val full = pending == 11"),),
            runs=("capacityTest",),
            violates=("bounded", "update"),
        ),
        Mutant(
            "early_rejection",
            (("val full = pending == 10", "val full = pending == 9"),),
            runs=("capacityTest",),
            violates=("rejectedOnlyAtCapacity", "update"),
        ),
        Mutant(
            "stale_completion",
            (("val ownsSlot = old == generation", "val ownsSlot = true"),),
            runs=("restartTest",),
            violates=("staleIsolated", "completeOld"),
        ),
    ),
)
