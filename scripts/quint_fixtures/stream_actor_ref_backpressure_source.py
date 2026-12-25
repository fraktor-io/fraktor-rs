# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/actor_ref_backpressure_source_contract.qnt` (Source.actorRefWithBackpressure, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_backpressure_source",
    runs=(
        "ownedOutOfTypeElementFollowsDemandTest",
        "sharedOutOfTypeElementFollowsDemandTest",
        "emitAndAckEachElementTest",
        "secondElementBeforeAckFailsTest",
        "failureMessageFailsStageTest",
        "immediateCompletionTest",
        "noAckForElementsAfterCompletionTest",
        "drainWaitsForPendingPushTest",
        "reentrantTellAfterAckIsAcceptedTest",
        "cancelDropsPendingWithoutAckTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="drop_owned_out_of_type",
            edits=(
                (
                    "  action handleOwnedOutOfType: bool = handleCurrent",
                    "  action handleOwnedOutOfType: bool = s' = { ...settle(s), current: NO_MSG }",
                ),
            ),
            runs=("ownedOutOfTypeElementFollowsDemandTest",),
        ),
        Mutant(
            name="drop_shared_out_of_type",
            edits=(
                (
                    "  action handleSharedOutOfType: bool = handleCurrent",
                    "  action handleSharedOutOfType: bool = s' = { ...settle(s), current: NO_MSG }",
                ),
            ),
            runs=("sharedOutOfTypeElementFollowsDemandTest",),
        ),
        Mutant(
            name="push_without_ack",
            edits=(
                ("        acks: st.acks + 1, ackInFlight: true }", "        acks: st.acks, ackInFlight: true }"),
                ("st.dispatchOrder.concat([ISSUE_PUSH, SEND_ACK])", "st.dispatchOrder.append(ISSUE_PUSH)"),
            ),
            runs=("emitAndAckEachElementTest",),
        ),
        Mutant(
            name="ack_before_push",
            edits=(
                (
                    "st.dispatchOrder.concat([ISSUE_PUSH, SEND_ACK])",
                    "st.dispatchOrder.concat(if (st.acks == 1) [SEND_ACK, ISSUE_PUSH] else [ISSUE_PUSH, SEND_ACK])",
                ),
            ),
            runs=("reentrantTellAfterAckIsAcceptedTest",),
            violates=("everyDispatchPushesBeforeAck", "handleCurrent"),
        ),
    ),
)
