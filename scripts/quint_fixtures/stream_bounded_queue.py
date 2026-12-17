# SPDX-License-Identifier: Apache-2.0
"""Project BoundedSourceQueue and QueueSource state for positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "bounded_queue",
    fields=("st",),
    runs=(
        "boundedOfferAndDeliverTest",
        "boundedCompleteDrainsQueueTest",
        "boundedFailDropsQueueTest",
        "boundedCancelWhileClosedDropsQueueTest",
        "queueBackpressureTest",
        "queueOfferWhileTerminatingDroppedTest",
        "queueCompleteAfterDrainTest",
        "queueFailModeOverflowTest",
        "queueCancelResolvesOffersTest",
        "queueFailAndAbruptStopTest",
        "queueAbruptStopFailsWatchTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugOfferBeyondCapacityTest",
                "bugOfferKeepsNeedsActivationTest",
                "bugCompleteDiscardsQueuedTest",
                "bugStopKeepsQueueTest",
                "bugSecondCompleteOverridesTest",
                "bugSecondConcurrentOfferAcceptedTest",
                "bugCompleteWithBufferedTest",
                "bugStopLeavesInboxTest",
                "bugAbruptStopLeavesWatchPendingTest",
                "bugTerminatingOfferVanishesTest",
                "bugReentrantOfferProcessedInlineTest",
            ),
        ),
    ),
)
