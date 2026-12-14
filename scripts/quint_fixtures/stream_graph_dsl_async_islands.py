# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/graph_dsl_async_islands.qnt` (#114)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "graph_dsl_async_islands",
    runs=(
        "normalDrainAndCompleteTest",
        "drainBeforeUpstreamErrorTest",
        "downstreamErrorBeforeUpstreamInitTest",
        "cancelWithInFlightElementsTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="drop_on_next_when_error_pending",
            edits=(
                (
                    "      downBuffered: st.downBuffered + 1,",
                    "      downBuffered: if (st.pendingError) st.downBuffered else st.downBuffered + 1,",
                ),
            ),
            runs=("drainBeforeUpstreamErrorTest",),
            skips=(("drainBeforeUpstreamErrorTest", ("downstreamConsumeElement",)),),
            violates=("errorPreservesDelivered", "downstreamReceiveError"),
        ),
        Mutant(
            name="lose_cancel_cause",
            edits=(("      upCancelHasCause: st.pendingCancelCause,", "      upCancelHasCause: false,"),),
            runs=("downstreamErrorBeforeUpstreamInitTest",),
            violates=("cancelCausePropagated", "deliverCancelToUpstream"),
        ),
    ),
)
