# SPDX-License-Identifier: Apache-2.0
"""Partition permit and emission traces for the typed stream spec."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/map_async_partitioned_contract.qnt",
    out="crates/stream-typed/kernel/tests/map_async_partitioned_traces.json",
    runs=("orderedTest", "unorderedTest", "cancelTest"),
    fields=("ordered", "started", "output"),
    mutants=(Mutant(name="bug_runs", edits=(), runs=("earlyTest", "bypassTest", "lateTest")),),
    project=project_stream_value,
)
