# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/ask_watch_contract.qnt` (Flow.ask / Flow.watch, #255)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

HANDLE_TERMINATION = "    terminationQueued,\n    stopTo(FAILED, CAUSE_WATCHED_TERMINATED, mode),"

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
    fields=("seq0", "seq1", "emitLen", "emit0", "emit1", "emit2", "phase", "failCause", "failName", "continuing"),
    mutants=(
        Mutant(
            name="keep_watch_name_in_ask",
            edits=((HANDLE_TERMINATION, HANDLE_TERMINATION.replace("mode)", "NAME_WATCH)")),),
            runs=("askTargetTerminationNamesAskStageTest",),
            violates=("terminationFailureNamesOperator", "handleTermination"),
        ),
        Mutant(
            name="name_watch_as_ask",
            edits=((HANDLE_TERMINATION, HANDLE_TERMINATION.replace("mode)", "NAME_ASK)")),),
            runs=("watchPassesThroughUntilTerminationTest",),
            violates=("terminationFailureNamesOperator", "handleTermination"),
        ),
        Mutant(
            name="wrong_type_skips_under_stop",
            edits=(
                (
                    "pure def stopsOnHeadFailure(d: int, headSt: int): bool = d == DECIDER_STOP",
                    "pure def stopsOnHeadFailure(d: int, headSt: int): bool ="
                    " d == DECIDER_STOP and headSt != REPLY_WRONG_TYPE",
                ),
            ),
            runs=("wrongReplyTypeFailsUnderStopTest",),
            violates=("stopDeciderNeverSkips", "reply"),
        ),
    ),
)
