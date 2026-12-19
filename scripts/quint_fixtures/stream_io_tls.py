# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/io_tls.qnt` (#709)."""

from quint_fixtures import Mutant, stream_fixture

FINISH = "{ ...st, reentries: 0, plaintext: st.plaintext + 1, sessionEstablished: true }"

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
        "unwrapResetAfterCancelTest",
        "partialOkTest",
        "partialUnderflowTest",
        "underflowWithPlaintextTest",
        "bufferOverflowTest",
        "needUnwrapTest",
        "needTaskTest",
        "peerClosePhaseTest",
        "engineSelectionTest",
    ),
    mutants=(
        Mutant(
            name="engine",
            edits=(
                (
                    "partialUnderflow: bool = all { canUnwrap, st' = { ...st, reentries: 0 } }",
                    "partialUnderflow: bool = partialOk",
                ),
                ("underflowWithPlaintext: bool = deliverPlaintext", "underflowWithPlaintext: bool = idle"),
                ("canUnwrap, failTls", "canUnwrap, idle"),
                ("needUnwrap: bool = deliverPlaintext", f"needUnwrap: bool = st' = {FINISH}"),
                ("needTask: bool = deliverPlaintext", f"needTask: bool = st' = {FINISH}"),
                ("if (st.outboundDone) COMPLETED else FLUSHING_OUTBOUND", "FLUSHING_OUTBOUND"),
            ),
            runs=(
                "partialUnderflowTest",
                "underflowWithPlaintextTest",
                "bufferOverflowTest",
                "needUnwrapTest",
                "needTaskTest",
                "peerClosePhaseTest",
            ),
        ),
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
