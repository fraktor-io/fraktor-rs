# SPDX-License-Identifier: Apache-2.0
"""Project the source stage record of the explicit positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_ref_source_stage",
    fields=("s",),
    runs=(
        "sourceOrderedFlowTest",
        "sourceCancelExchangeTest",
        "sourceCancelDeadlineTest",
        "sourceCancelBeforePartnerTest",
        "sourceSubscriptionTimeoutTest",
        "sourceStaleSubscriptionTimerTest",
        "sourceTerminatedDeadlineTest",
        "sourceLateFinalSignalAfterTerminatedTest",
        "sourceRemoteFailureTest",
        "sourceRemoteFailureBeforeHandshakeTest",
        "sourceImpostorTest",
        "sourceSequenceGapTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugAcceptSequenceGapTest",
                "bugDemandIgnoresBufferTest",
                "bugSubscriptionTimeoutFailsRunningTest",
                "bugIgnoreSubscriptionTimeoutTest",
                "bugEmitWhileCancellingTest",
                "bugCompleteWithBufferedElementsTest",
                "bugTerminatedWithoutDeadlineTest",
                "bugAcceptImpostorTest",
                "bugApplyAfterTerminalTest",
                "bugReenterWhileHoldingTest",
            ),
        ),
    ),
)
