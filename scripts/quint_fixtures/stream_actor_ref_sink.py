# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/actor_ref_sink_contract.qnt` (Sink.actorRef / Sink.actorRefWithBackpressure, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_sink",
    runs=(
        "plainSinkForwardsThenCompletesTest",
        "plainSinkUpstreamFailureSendsFailureTest",
        "targetTerminationCancelsStreamTest",
        "backpressureSendsOnlyOnAckTest",
        "fullBufferRepullsOnAckTest",
        "otherMessagesIgnoredTest",
        "numericAcknowledgementComparesTheValueAcrossTypesTest",
        "selectedAckTypeMatchesConfiguredValueTest",
        "anyMessageCountsAsAckWithoutAckMessageTest",
        "abruptTerminationSignalsFailureOnceTest",
        "zeroInputBufferRejectedTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="other_counts_as_ack",
            edits=(
                (
                    "(matchesAcknowledgement(st, m) or not(st.ackConfigured))",
                    "(matchesAcknowledgement(st, m) or m == STAGE_OTHER)",
                ),
            ),
            runs=("otherMessagesIgnoredTest",),
        ),
        Mutant(
            name="require_same_ack_type",
            edits=(
                (
                    "m == STAGE_ACK\n"
                    "      or (st.intAckConfigured and m - STAGE_LONG_BASE == ACK_VALUE)\n"
                    "      or (st.selectedAckConfigured and m - STAGE_SELECTED_ACK_BASE == ACK_VALUE)",
                    "m == STAGE_ACK",
                ),
            ),
            runs=("numericAcknowledgementComparesTheValueAcrossTypesTest", "selectedAckTypeMatchesConfiguredValueTest"),
        ),
    ),
)
