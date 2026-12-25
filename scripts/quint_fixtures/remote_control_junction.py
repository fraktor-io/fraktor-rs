# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_control_junction_contract.qnt` (#442)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_control_junction_contract.qnt",
    out="crates/remote/kernel/tests/remote_control_junction_traces.json",
    runs=("inboundSideChannelTest", "outboundInjectionAndBackpressureTest", "selectionQueueDistributionTest"),
    fields=(
        "inObservers",
        "inDemand",
        "inForwarded",
        "inNotified",
        "inStopped",
        "outBufLen",
        "outDemand",
        "outEmitted",
        "outDroppedControl",
        "outStopped",
        "lastOutboundIdx",
        "lastInboundLane",
    ),
    mutants=(
        Mutant(
            name="control_bypasses_cap",
            edits=(("} else if (outBufLen < maxControlBuf) all {", "} else if (outBufLen <= maxControlBuf) all {"),),
            runs=("outboundInjectionAndBackpressureTest",),
            violates=("outboundBufferRespectsControlCap", "sendControl"),
        ),
        Mutant(
            name="inbound_control_consumes_demand",
            edits=(
                (
                    "    inObservers' = inObservers, inDemand' = inDemand, inTotalRequested' = inTotalRequested,\n"
                    + "    inForwarded' = inForwarded, inNotified' = inNotified + inObservers, inStopped' = inStopped, keepOut, keepLanes,",
                    "    inObservers' = inObservers, inDemand' = inDemand - 1, inTotalRequested' = inTotalRequested,\n"
                    + "    inForwarded' = inForwarded, inNotified' = inNotified + inObservers, inStopped' = inStopped, keepOut, keepLanes,",
                ),
            ),
            runs=("inboundSideChannelTest",),
            violates=("inboundDemandPreservedOnControl", "pushInboundControl"),
        ),
        Mutant(
            name="stop_leaks_observers",
            edits=(
                (
                    "  action stopInbound: bool = all {\n    inObservers' = 0,",
                    "  action stopInbound: bool = all {\n    inObservers' = inObservers,",
                ),
            ),
            runs=("inboundSideChannelTest",),
            violates=("stoppedClearsObserversAndBuffer", "stopInbound"),
        ),
    ),
)
