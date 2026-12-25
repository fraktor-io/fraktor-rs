# SPDX-License-Identifier: Apache-2.0
"""Traces of the Concat, Interleave, and OrElse junctions."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt",
    out="crates/stream/kernel/tests/concat_interleave_orelse_traces.json",
    runs=(
        "concatSequentialSwitchTest",
        "concatAndInterleaveUpstreamFailTest",
        "interleaveSegmentSwitchAndFinishTest",
        "interleaveUpstreamFailTest",
        "orElsePrimaryCancelsSecondaryTest",
        "orElseEmptyPrimarySwitchesToSecondaryTest",
        "orElsePrimaryFailFailsStageTest",
    ),
    fields=("activeIdx", "segCount", "in0Closed", "in1Closed", "stageState"),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugConcatPullsSecondEarlyTest",
                "bugInterleaveForgetsCounterResetTest",
                "bugOrElseKeepsSecondaryOpenTest",
                "bugOrElseFallsBackOnErrorTest",
            ),
        ),
        Mutant(
            name="never_switch_segment",
            edits=(("    val switching = nextCount == segSize\n", "    val switching = false\n"),),
            runs=("interleaveSegmentSwitchAndFinishTest",),
            violates=("interleaveCounterBoundedAndWraps", "interleavePush"),
        ),
    ),
    project=project,
)
