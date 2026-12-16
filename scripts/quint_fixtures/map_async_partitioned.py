# SPDX-License-Identifier: Apache-2.0
"""Partition permit and emission traces for the typed stream spec."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/map_async_partitioned.qnt",
    out="crates/fraktor-stream-typed/tests/map_async_partitioned_traces.json",
    runs=("orderedTest", "unorderedTest", "cancelTest"),
    fields=("ordered", "started", "output"),
    mutants=(Mutant(name="bug_runs", edits=(), runs=("earlyTest", "bypassTest", "lateTest")),),
    project=project_stream_value,
)
