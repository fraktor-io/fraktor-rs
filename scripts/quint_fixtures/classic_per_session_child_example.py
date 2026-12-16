"""Interleaved and duplicate replies for the Classic per-session child."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/classic_per_session_child_example.qnt",
    out="examples/tests/fixtures/classic_per_session_child_example_traces.json",
    runs=("interleavedTest", "duplicateTest"),
    fields=("alice", "bobby"),
    mutants=(
        Mutant(
            "first_reply",
            (("done: hasKeys and wallet", "done: hasKeys or wallet"),),
            runs=("duplicateTest",),
            violates=("bothRequired", "deliver"),
        ),
    ),
)
