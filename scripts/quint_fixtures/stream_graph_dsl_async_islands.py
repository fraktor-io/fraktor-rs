# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/graph_dsl_async_islands_contract.qnt` (#114)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "graph_dsl_async_islands",
    runs=(
        "normalDrainAndCompleteTest",
        "upstreamErrorDiscardsBufferTest",
        "downstreamErrorBeforeUpstreamInitTest",
        "cancelWithInFlightElementsTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="complete_before_drain",
            edits=(
                ("st.toDownQueue == 0, st.downBuffered == 0,", "st.toDownQueue == 0,"),
                (
                    "pendingComplete: false, downCompleted: true",
                    "pendingComplete: false, downBuffered: 0, downCompleted: true",
                ),
                (
                    ".then(downstreamConsumeElement).then(downstreamReceiveElement).then(downstreamConsumeElement)",
                    ".then(downstreamConsumeElement).then(downstreamReceiveElement)",
                ),
                ("st.downDelivered == 3", "st.downDelivered == 2"),
            ),
            runs=("normalDrainAndCompleteTest",),
            violates=("completeOnlyAfterDrain", "downstreamReceiveComplete"),
        ),
        Mutant(
            name="lose_cancel_cause",
            edits=(("upCancelHasCause: st.pendingCancelCause,", "upCancelHasCause: false,"),),
            runs=("downstreamErrorBeforeUpstreamInitTest",),
            violates=("cancelCausePropagated", "deliverCancelToUpstream"),
        ),
    ),
)
