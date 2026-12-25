# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/io_file_contract.qnt` (#1900)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        return {key: project(key, item) for key, item in value.items()}
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/io_file_contract.qnt",
    out="crates/stream/kernel/tests/io_file_traces.json",
    runs=(
        "sinkWritesAndSucceedsTest",
        "sinkUpstreamFailureReportsBytesTest",
        "sinkOpenFailureTest",
        "sinkAbruptStopWithPendingWriteTest",
        "sourceReadsWholeFileTest",
        "sourceCancelSucceedsAtPositionTest",
        "sourceFailuresTest",
        "sourceReadAndCancelFailuresTest",
        "sourceCancelWithFailureTest",
        "sourcePullAtEofTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="sink_finish_fails",
            edits=(
                (
                    "not(sinkTerminal), st.sinkOpened, not(st.sinkPending), st.sinkMat == 0,\n"
                    "    st' = { ...st, sinkCloses: 1, sinkMat: 1, sinkMatCompletions: 1,",
                    "not(sinkTerminal), st.sinkOpened, not(st.sinkPending), st.sinkMat == 0,\n"
                    "    st' = { ...st, sinkCloses: 1, sinkMat: 2, sinkMatCompletions: 1,",
                ),
            ),
            runs=("sinkWritesAndSucceedsTest",),
        ),
        Mutant(
            name="source_never_completes",
            edits=(
                (
                    "srcDelivered: st.srcDelivered + st.srcInFlight, srcInFlight: 0, srcCompleted: true,",
                    "srcDelivered: st.srcDelivered + st.srcInFlight, srcInFlight: 0, srcCompleted: false,",
                ),
            ),
            runs=("sourceReadsWholeFileTest",),
        ),
    ),
    project=project,
)
