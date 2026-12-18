# SPDX-License-Identifier: Apache-2.0
"""Standard file opener fixture. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-adaptor-std/specs/std_file_channel_opener.qnt",
    out="crates/fraktor-stream-adaptor-std/tests/std_file_channel_opener_traces.json",
    runs=("readFailuresTest", "exclusiveTest", "positionTest", "createTest"),
    fields=("contents", "outcome"),
    project=project_stream_value,
    mutants=(
        Mutant("directory", (('= "IsDirectory" }', '= "NotFound" }'),), runs=("readFailuresTest",)),
        Mutant("exclusive", (('else "AlreadyExists"', 'else "written"'),), runs=("exclusiveTest",)),
        Mutant("append", (('contents\' = "abXdY"', 'contents\' = "aYXd"'),), runs=("positionTest",)),
    ),
)
