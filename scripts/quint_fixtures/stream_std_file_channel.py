# SPDX-License-Identifier: Apache-2.0
"""Standard file channel fixture. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-adaptor-std/specs/std_file_channel.qnt",
    out="crates/fraktor-stream-adaptor-std/tests/std_file_channel_traces.json",
    runs=("overwriteTest", "closeBeforeWriteTest", "failedForceTest"),
    fields=("contents", "position", "closed", "outcome"),
    project=project_stream_value,
    mutants=(
        Mutant("false_success", ((') "syncError" else "ok"', ') "ok" else "ok"'),), runs=("failedForceTest",)),
        Mutant(
            "moved_cursor",
            (
                (
                    "position' = position, closed' = closed, outcome' = \"d\"",
                    "position' = 4, closed' = closed, outcome' = \"d\"",
                ),
            ),
            runs=("overwriteTest",),
        ),
        Mutant("lost_write", (('else "XYZd"', 'else "XYcd"'),), runs=("overwriteTest",)),
    ),
)
