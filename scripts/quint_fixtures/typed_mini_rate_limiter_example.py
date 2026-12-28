"""Quint traces for the mini rate limiter example."""

from quint_fixtures import Fixture, Mutant


def project(_field: str, seen: list[list[dict[str, str]]]) -> list[list[int]]:
    return [[int(value["#bigint"]) for value in event] for event in seen]


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/boundary/typed_mini_rate_limiter_example_boundary.qnt",
    out="examples/tests/fixtures/typed_mini_rate_limiter_example_traces.json",
    runs=("refillTest",),
    fields=("seen",),
    project=project,
    mutants=(
        Mutant(
            "third_waiter",
            (("waitingCount == 2", "waitingCount == 3"),),
            runs=("refillTest",),
            violates=("queueBounded", "acquire"),
        ),
    ),
)
