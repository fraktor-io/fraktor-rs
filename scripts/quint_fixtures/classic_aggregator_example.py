"""Classic aggregate results after each reply and idle interval."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor/bundle/specs/boundary/classic_aggregator_example_boundary.qnt",
    out="examples/tests/fixtures/classic_aggregator_example_traces.json",
    runs=("completeTest", "partialTest", "emptyTest"),
    fields=("results",),
    mutants=(
        Mutant(
            "early_timeout",
            (("val timeout = idle == 1", "val timeout = idle == 0"),),
            runs=("emptyTest",),
            violates=("completeOrIdle", "tick"),
        ),
        Mutant(
            "late_reply",
            (("not(stopped) and updated.length() == 2", "updated.length() == 2"),),
            runs=("partialTest",),
            violates=("onlyOnce", "quote"),
        ),
    ),
)
