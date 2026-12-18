# SPDX-License-Identifier: Apache-2.0
"""GraphTerminalSource trace declarations. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-testkit/specs/graph_terminal_source.qnt",
    out="crates/fraktor-stream-testkit/tests/graph_terminal_source_traces.json",
    runs=("demandTest", "cancellationTest"),
    fields=("eagerEmpty", "eagerError", "lazyEmpty", "lazyError"),
    project=project_stream_value,
    mutants=(
        Mutant("premature", (), runs=("prematureTest",)),
        Mutant("wrong_error", (), runs=("wrongErrorTest",)),
        Mutant("duplicate", (), runs=("duplicateTest",)),
        Mutant("noisy_cancel", (), runs=("noisyCancelTest",)),
    ),
)
