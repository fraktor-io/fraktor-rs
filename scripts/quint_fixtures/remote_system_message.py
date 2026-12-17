# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` (#441)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_system_message.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_system_message_traces.json",
    runs=(
        "inFlightAndCumulativeAckTest",
        "duplicateGapAndSenderIsolationTest",
        "nackLeavesSuffixForRetryTest",
        "staleAndFutureRepliesCannotReleaseTest",
        "admittedReplySurvivesIncarnationTest",
        "noOpAckLeavesStageDrainingTest",
        "retryWaitsDuringAckCallbackTest",
        "overflowQuarantinesAndClearsTest",
        "stageChecksAnnouncedIncarnationTest",
        "abruptStopAndGiveUpTest",
        "idleOnlyStopsTransportTest",
    ),
    fields=("delivery", "wire"),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugForgetSentBeforeAckTest",
                "bugOverflowWithoutQuarantineTest",
                "bugDeliverDuplicateTest",
                "bugShareSequenceAcrossSendersTest",
                "bugAcceptOldUidReplyTest",
                "bugAcceptFutureReplyTest",
                "bugSkipAckThreeTest",
                "bugRetryInsideAckCallbackTest",
                "bugKeepUnexecutedOnStopTest",
                "bugOfferAfterDeadlineTest",
                "bugRetryAfterDeadlineTest",
            ),
        ),
    ),
    project=project_stream_value,
)
