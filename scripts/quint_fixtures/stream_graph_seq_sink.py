# SPDX-License-Identifier: Apache-2.0
"""GraphSeqSink materializations. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-testkit/specs/graph_seq_sink.qnt",
    out="crates/fraktor-stream-testkit/tests/graph_seq_sink_traces.json",
    runs=("interleavedTest", "emptyTest"),
    fields=("original", "cloned"),
    project=project_stream_value,
    mutants=(
        Mutant("reordered", (("s.elements.append(v)", "[v].concat(s.elements)"),), runs=("interleavedTest",)),
        Mutant("shared", (("receive(cloned, v)", "receive(original, v)"),), runs=("interleavedTest",)),
        Mutant("lost_failure", (('close(cloned, "failure:boom")', 'close(cloned, "success")'),), runs=("emptyTest",)),
    ),
)
