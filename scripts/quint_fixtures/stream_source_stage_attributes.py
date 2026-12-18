# SPDX-License-Identifier: Apache-2.0
"""SourceStage attribute fixtures. Port target for #1226."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "source_stage_attributes",
    runs=("precedenceTest",),
    fields=("strategy", "suffix", "output"),
    mutants=(
        Mutant(name="drop_graph", edits=(('if (graph) "complete"', 'if (false) "complete"'),)),
        Mutant(name="graph_wins", edits=(("if (overrideCancel)", "if (overrideCancel and not(graph))"),)),
        Mutant(name="drop_prefix", edits=(('if (graph and named) "graph-stage"', 'if (graph and named) "stage"'),)),
    ),
)
