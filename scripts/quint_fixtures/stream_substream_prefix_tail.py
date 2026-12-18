# SPDX-License-Identifier: Apache-2.0
"""Project every PrefixAndTail and FlatMapPrefix state from the prefix-and-tail Quint runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "substream_prefix_tail",
    fields=(
        "opMode",
        "prefixLeft",
        "prefixComplete",
        "matCount",
        "tailOpen",
        "tailSubscribed",
        "keepGoing",
        "timerActive",
        "nestedInputOpen",
        "nestedOutputOpen",
        "deferredDownstreamCancel",
        "matPromiseState",
        "upstreamClosed",
        "stageCompleted",
        "stageFailed",
    ),
    runs=(
        "prefixAndTailSubscribeAndCompleteTest",
        "prefixAndTailSubscriptionTimeoutTest",
        "flatMapPrefixDeferredCancelTest",
        "flatMapPrefixEmptyUpstreamEmitsTest",
        "flatMapPrefixNoPropagateAndUpstreamFailTest",
        "flatMapPrefixUpstreamFailureBeforeMatTest",
        "flatMapPrefixAbruptTerminationTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugDropDeferredCancelOnMaterializeTest",
                "bugStopLeavesMatPromisePendingTest",
                "bugReentrantDoubleMaterializeTest",
                "bugTimeoutLeavesTailOpenTest",
                "bugPrefixLeftUnderflowTest",
            ),
        ),
    ),
)
