# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_flush_and_large_stream_contract.qnt` (#443)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_flush_and_large_stream_contract.qnt",
    out="crates/remote/kernel/tests/remote_flush_and_large_stream_traces.json",
    runs=("flushDedupAndDrainTest", "flushTimeoutPathTest", "largeStreamBudgetAndIsolationTest"),
    fields=(
        "phase",
        "maxOrdinaryFrame",
        "maxLargeFrame",
        "lastPayload",
        "enqueued",
        "delivered",
        "remainingAcks",
        "flushSent",
        "lastStreamId",
        "lastAccepted",
        "ordinaryQueued",
        "largeQueued",
    ),
    mutants=(
        Mutant(
            name="duplicate_flush_bypass",
            edits=(
                (
                    "val nextSent = if (startFlush and expectedAcks > 0) flushSent + 1 else flushSent",
                    "val nextSent = if (expectedAcks > 0) flushSent + 1 else flushSent",
                ),
            ),
            runs=("flushDedupAndDrainTest",),
            violates=("flushSentAtMostOnce", "initiateShutdown"),
        ),
        Mutant(
            name="premature_shutdown",
            edits=(("delivered' = if (done) enqueued else delivered,", "delivered' = delivered,"),),
            runs=("flushDedupAndDrainTest",),
            violates=("completedDrainsAll", "receiveFlushAck"),
        ),
        Mutant(
            name="large_budget_bleed",
            edits=(("val ok = payloadLen <= maxOrdinaryFrame", "val ok = payloadLen <= maxLargeFrame"),),
            runs=("largeStreamBudgetAndIsolationTest",),
            violates=("ordinaryRespectsBudget", "sendOrdinary"),
        ),
    ),
)
