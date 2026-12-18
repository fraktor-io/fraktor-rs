# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/io_tls.qnt` (#709)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_tls",
    fields=("st",),
    runs=(
        "eagerCloseDrainsAcceptedPlaintextTest",
        "ignoreCancelKeepsSendingTest",
        "transportEofFirstTest",
        "transportEofAfterLocalCloseTest",
        "transportEofAfterPeerCloseTest",
        "userFinishClosesOutboundTest",
        "ignoreCompleteKeepsOutboundTest",
        "ignoreCompletePeerCloseAfterUserFinishTest",
        "transportCancelReportsTruncationTest",
        "transportCancelBeforeHandshakeTest",
        "ignoreCancelThenUserFinishClosesOutboundTest",
        "peerCloseBeforeUserFinishCompletesTest",
        "ignoreCompletePeerCloseFirstTest",
        "cancelWhileTruncationPendingTest",
        "unwrapReentryBoundTest",
        "unwrapReentryResetTest",
        "engineSelectionTest",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugCompleteBeforeFlushTest",
                "bugCloseAfterPeerNotifyTest",
                "bugCloseOutboundDroppingAcceptedTest",
                "bugIgnoreCancelClosesOutboundTest",
                "bugIgnoreCompleteClosesOutboundTest",
                "bugTruncationBeforeHandshakeTest",
                "bugCompleteWithPendingTruncationTest",
                "bugReleaseBuffersTwiceTest",
                "bugUnboundedUnwrapReentryTest",
            ),
        ),
    ),
)
