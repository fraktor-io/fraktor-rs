"""Erased actor context observations (#1242, Rust port target #1226)."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/erased_context_stack.qnt",
    out="crates/fraktor-testkit-typed/tests/erased_context_stack_traces.json",
    runs=("nestedDeliveryTest",),
    fields=("depth", "current"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "stale_depth", (("""depth' = depth - 1, current' = "Byte" """, """depth' = depth, current' = "Byte" """),)
        ),
        Mutant("outer_behavior", (("""current' = "DoubleWord" """, """current' = "Byte" """),)),
    ),
)
