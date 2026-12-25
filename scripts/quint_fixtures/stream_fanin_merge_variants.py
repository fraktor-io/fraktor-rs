# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` (#1891).

Stage 5B-1 implements `Merge` and `MergePrioritized`. The runs of `MergePreferred`,
`MergeLatest`, `MergeSequence`, and `MergeSorted` (`mergePreferredSelectsPrimaryTest`,
`mergeLatestEmitsEachUpdateAfterAllReadyTest`, `mergeSequenceOrdersAndFailsOnAnomalyTest`,
`mergeSortedComparesAndPassesThroughTest` and their `bug*` runs) stay out of the fixture until
stage 5B-2 (#1891).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt",
    out="crates/stream/kernel/tests/fanin_merge_variants_traces.json",
    runs=("mergeEagerCompleteTest", "mergeNormalBothFinishTest", "mergePrioritizedSelectsAvailableTest"),
    fields=("in0Open", "in1Open", "in0Avail", "in1Avail", "lastEmittedSide", "stageState", "emitCount"),
    mutants=(
        Mutant(name="bug_runs", edits=(), runs=("bugMergePrioritizedPicksUnavailableTest",)),
        Mutant(
            name="eager_keeps_other_open",
            edits=(
                (
                    "      in0Open' = false,\n      in1Open' = if (willEagerClose) false else in1Open,",
                    "      in0Open' = false,\n      in1Open' = in1Open,",
                ),
            ),
            runs=("mergeEagerCompleteTest",),
        ),
    ),
    project=project,
)
