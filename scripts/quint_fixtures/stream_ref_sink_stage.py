# SPDX-License-Identifier: Apache-2.0
"""Project the sink stage record of the explicit positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_ref_sink_stage",
    fields=("k",),
    runs=(
        "sinkDemandFlowTest",
        "sinkEagerDemandAfterCompleteTest",
        "sinkCompletedBeforeConnectTest",
        "sinkSubscriptionTimeoutTest",
        "sinkRemoteCancelTest",
        "sinkRemoteCancelBeforeDemandTest",
        "sinkPartnerTerminatedDeadlineTest",
        "sinkPartnerTerminatedTimeoutTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugPushWithoutDemandTest",
                "bugDemandOverwriteTest",
                "bugSeqNotAdvancedBeforeReentryTest",
                "bugDropPendingOutcomeTest",
                "bugStopOnLateDemandTest",
                "bugTerminatedWithoutDeadlineTest",
                "bugKeepSubscriptionTimerTest",
                "bugIgnoreSubscriptionTimeoutTest",
                "bugCancelWithoutAckTest",
                "bugSendAfterTerminalTest",
            ),
        ),
    ),
)
