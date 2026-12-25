# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/actor_ref_source_contract.qnt` (Source.actorRef, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_source",
    runs=(
        "ownedOutOfTypeElementFollowsDemandTest",
        "sharedOutOfTypeElementFollowsDemandTest",
        "emitReceivedMessagesTest",
        "dropHeadKeepsNewestTest",
        "dropTailAndDropBufferTest",
        "overflowFailTest",
        "backpressureStrategyUnsupportedTest",
        "drainingCompletionEmitsBufferedThenCompletesTest",
        "immediateCompletionDiscardsBufferTest",
        "failureMessageFailsStageTest",
        "poisonPillIgnoredThenElementEmittedTest",
        "zeroBufferDropsWithoutDemandTest",
        "cancelDropsQueuedAndInFlightThenDeadLettersTest",
        "sequentialPullsPushEachElementOnceTest",
        "reentrantPullDuringPushPushesEachElementOnceTest",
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
            name="keep_head_after_push",
            edits=(
                (
                    "      { ...pushOne(st, st.buffer.head()), buffer: st.buffer.tail() }",
                    "      { ...pushOne(st, st.buffer.head()), buffer: st.buffer }",
                ),
            ),
            runs=("sequentialPullsPushEachElementOnceTest",),
        ),
    ),
)
