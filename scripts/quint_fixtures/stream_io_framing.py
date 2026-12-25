# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/io_framing_contract.qnt` (#1900)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        return {key: project(key, item) for key, item in value.items()}
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/io_framing_contract.qnt",
    out="crates/stream/kernel/tests/io_framing_traces.json",
    runs=(
        "delimiterTruncationTest",
        "allowTruncationEmitsFinalFrameTest",
        "lengthFieldDecisionTest",
        "jsonPartialObjectFailsTest",
        "jsonObjectEmittedTest",
        "parserRecursionLimitTest",
        "parserReentrantPullDeferredTest",
        "cancelDropsQueuedFramesTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="double_count_emit",
            edits=(
                (
                    "st' = { ...st, inFlight: 0, emitted: st.emitted + st.inFlight,",
                    "st' = { ...st, inFlight: 0, emitted: st.emitted + st.inFlight + 1,",
                ),
            ),
            runs=("delimiterTruncationTest", "jsonObjectEmittedTest"),
        ),
        Mutant(
            name="fail_allowed_truncation",
            edits=(
                (
                    "st' = { ...st, tail: 0, emitted: st.emitted + 1, completed: true }",
                    "st' = { ...st, tail: 0, failed: true }",
                ),
            ),
            runs=("allowTruncationEmitsFinalFrameTest",),
        ),
    ),
    project=project,
)
