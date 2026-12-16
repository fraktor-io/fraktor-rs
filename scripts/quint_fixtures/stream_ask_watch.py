# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/ask_watch.qnt` (Flow.ask / Flow.watch, #255)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

HANDLE_TERMINATION = "    s.terminationQueued,\n    s' = stopStage(s, FAILED, CAUSE_WATCHED_TERMINATED, s.mode),"

FIXTURE = stream_fixture(
    "ask_watch",
    runs=(
        "askEmitsRepliesInOrderWithinDemandTest",
        "askFailureFailsFastUnderStopTest",
        "askTimeoutFailsStageTest",
        "wrongReplyTypeFailsUnderStopTest",
        "resumeSkipsFailedReplyKeepsOrderTest",
        "wrongReplyTypeFailsOnlyAtHeadWithDemandTest",
        "askUpstreamFinishStopsWatchTest",
        "askTargetTerminationNamesAskStageTest",
        "askCancelDropsInFlightTest",
        "watchPassesThroughUntilTerminationTest",
        "watchCompletesAndCancelsTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="keep_watch_name_in_ask",
            edits=((HANDLE_TERMINATION, HANDLE_TERMINATION.replace("s.mode)", "NAME_WATCH)")),),
            runs=("askTargetTerminationNamesAskStageTest",),
            violates=("terminationFailureNamesOperator", "handleTermination"),
        ),
        Mutant(
            name="name_watch_as_ask",
            edits=((HANDLE_TERMINATION, HANDLE_TERMINATION.replace("s.mode)", "NAME_ASK)")),),
            runs=("watchPassesThroughUntilTerminationTest",),
            violates=("terminationFailureNamesOperator", "handleTermination"),
        ),
        Mutant(
            name="wrong_type_skips_under_stop",
            edits=(
                (
                    "else if (st.decider == DECIDER_STOP) stopStage(st, FAILED, causeOf(st.st0), NAME_NONE)",
                    "else if (st.decider == DECIDER_STOP and st.st0 != REPLY_WRONG_TYPE)"
                    " stopStage(st, FAILED, causeOf(st.st0), NAME_NONE)",
                ),
            ),
            runs=("wrongReplyTypeFailsUnderStopTest",),
            violates=("stopDeciderNeverSkips", "reply"),
        ),
    ),
)
