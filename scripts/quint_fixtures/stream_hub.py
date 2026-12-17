# SPDX-License-Identifier: Apache-2.0
"""MergeHub, BroadcastHub and PartitionHub state for positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "hub",
    fields=("st",),
    runs=(
        "mergeHappyPathTest",
        "mergeAdmissionAndDrainingTest",
        "mergeConsumerCancelTest",
        "broadcastSlowestControlsRateTest",
        "broadcastCompletionTest",
        "broadcastFailureNotifiesPendingTest",
        "broadcastUnregisterDuringRegistrationTest",
        "partitionRoutingTest",
        "partitionUnregisterTest",
        "partitionCloseNotifiesConsumersTest",
        "partitionUpstreamFinishTest",
        "partitionUpstreamFinishWithoutConsumersTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugAdmitWhileDrainingTest",
                "bugAdmitAfterProducerSwapWhileDrainingTest",
                "bugStopLeavesQueuedRegisterTest",
                "bugDrainCompletesWithBufferedTest",
                "bugPublishBeyondBufferTest",
                "bugHeadPassesSlowConsumerTest",
                "bugCloseSkipsPendingRegistrationTest",
                "bugPartitionIgnoresBackpressureTest",
                "bugRouteToUnregisteredTest",
                "bugPartitionCloseSkipsConsumerTest",
                "bugPartitionFinishDropsBufferedTest",
            ),
        ),
    ),
)
