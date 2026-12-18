# SPDX-License-Identifier: Apache-2.0
"""Project Sink.queue pull, buffer, and termination state for positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "sink_queue",
    fields=("st",),
    runs=(
        "pullReceivesElementsTest",
        "tooManyPullsRejectedTest",
        "upstreamFinishAnswersNoneTest",
        "upstreamFailAfterBufferedTest",
        "cancelFailsWaitingPullsTest",
        "reentrantPullQueuedTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugSecondPullAcceptedTest",
                "bugPushIgnoresWaitingPullTest",
                "bugStopLeavesPullsTest",
                "bugFinishLeavesWaitingPullTest",
                "bugReentrantPullInlineTest",
                "bugNoPullAfterDrainTest",
            ),
        ),
    ),
)
