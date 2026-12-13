# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/boundary_demand.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/boundary_demand.qnt",
    out="crates/fraktor-stream-kernel/tests/boundary_demand_traces.json",
    runs=(
        "singleSourceRequestOneDeliverAndCompleteTest",
        "inputBoundaryPrefetchAndBatchReplenishTest",
        "outputDemandSaturatesAndDecrementsOnDeliveryTest",
        "nonPositiveRequestCancelsAndFailsTest",
    ),
    fields=(
        "inSubscribed",
        "inBufCount",
        "inTotalRequested",
        "inTotalReceived",
        "inUpstreamCompleted",
        "inDownstreamCancelled",
        "outDemand",
        "outSaturated",
        "outDelivered",
        "outDownstreamCancelled",
        "outUpstreamCompleted",
        "outFailed",
    ),
    mutants=(
        Mutant(
            name="keep_demand",
            edits=(("outDemand' = outDemand - 1,", "outDemand' = outDemand,"),),
            runs=("singleSourceRequestOneDeliverAndCompleteTest",),
        ),
    ),
    project=project,
)
