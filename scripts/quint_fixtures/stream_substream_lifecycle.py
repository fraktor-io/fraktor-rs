# SPDX-License-Identifier: Apache-2.0
"""Project every SubSink, SubSource and callback state from the substream lifecycle Quint runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "substream_lifecycle",
    fields=(
        "sinkState",
        "sinkMatCount",
        "sinkDoubleMatFailed",
        "sinkPendingDelivered",
        "sinkInletClosed",
        "srcState",
        "srcMatCount",
        "srcDoubleMatFailed",
        "srcTimeoutDeliveredOnMat",
        "srcOutletClosed",
        "inFlightCallbacks",
        "parentTerminated",
        "deliveredWhileOpenCount",
        "deliveredWhileClosedCount",
        "reentrantCloseHandled",
    ),
    runs=(
        "subSinkPreMatCancelAndMatTest",
        "subSourceTimeoutAndParentCleanupTest",
        "subSourceLateSubscribeAfterTimeoutTest",
        "subSourceSingleMaterializationTest",
        "subSourceFailBeforeMatTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugFailureAsCompletionTest",
                "bugAllowSecondMaterializationTest",
                "bugParentStopLeaksChildTest",
                "bugDeliverCallbackAfterCloseTest",
                "bugTimeoutLeavesSourceOpenTest",
            ),
        ),
    ),
)
