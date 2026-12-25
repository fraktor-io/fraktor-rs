# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt",
    out="crates/stream/kernel/tests/rate_buffer_ops_traces.json",
    runs=(
        "bufferBackpressureAndDrainTest",
        "batchDeferAndReseedTest",
        "conflateZeroCostTest",
        "expandPullAndCompleteTest",
        "expandWaitsForPullBeforeCompleteTest",
    ),
    fields=(
        "opMode",
        "overflow",
        "phase",
        "bufLen",
        "outAvailable",
        "inPulled",
        "upstreamDone",
        "batchLeft",
        "hasAgg",
        "hasPending",
        "pendingCost",
        "expandIterRem",
        "expanded",
    ),
    mutants=(
        Mutant(
            name="backpressure_pulls_when_full",
            edits=(("else if (overflow == 3 and bufLen + 1 >= 2) false", "else if (false) false"),),
            runs=("bufferBackpressureAndDrainTest",),
            violates=("backpressureStopsPullWhenFull", "bufEnqueue"),
        ),
        Mutant(
            name="batch_drops_pending_on_flush",
            edits=(("hasAgg' = hasPending,", "hasAgg' = false,"),),
            runs=("batchDeferAndReseedTest",),
        ),
        Mutant(
            name="conflate_pull_keeps_demand",
            edits=(
                (
                    "outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,\n    batchLeft' = 1, hasAgg' = false",
                    "outAvailable' = true, inPulled' = true, upstreamDone' = upstreamDone,\n    batchLeft' = 1, hasAgg' = false",
                ),
            ),
            runs=("conflateZeroCostTest",),
        ),
        Mutant(
            name="expand_stays_running",
            edits=(("phase' = if (expandIterRem > 0 and not(expanded)) 0 else 1,", "phase' = 0,"),),
            runs=("expandPullAndCompleteTest",),
            violates=("expandCompletesWhenExpandedAndUpstreamDone", "expandUpstreamComplete"),
        ),
    ),
    project=project,
)
