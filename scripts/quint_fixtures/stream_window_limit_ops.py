# SPDX-License-Identifier: Apache-2.0
"""Grouping, sliding, limit, take, drop and intersperse state for positive and defect runs (#717)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "window_limit_ops",
    fields=(
        "opMode",
        "phase",
        "paramN",
        "paramStep",
        "curWeight",
        "bufLen",
        "limitLeft",
        "emittedCount",
        "droppedCount",
        "preCompleteBufLen",
        "flushedOnComplete",
        "intersperseState",
        "intersperseInputCount",
    ),
    runs=(
        "groupedWeightedAndAdjacentTest",
        "groupedAdjacentSplitTest",
        "slidingStepGtNTest",
        "limitAndTakeTest",
        "takeCompletesOnNthTest",
        "dropTest",
        "intersperseStartInjectEndTest",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugAcceptZeroConfigTest",
                "bugGroupedFailsToFlushAtThresholdTest",
                "bugGroupedAdjacentExceedsMaxTest",
                "bugSlidingFlushesWhenStepGtNTest",
                "bugLimitAllowsExceedingMaxTest",
                "bugTakeEmitsExtraTest",
                "bugIntersperseDropsDelimitersTest",
            ),
        ),
        Mutant(
            name="late_take",
            edits=(("phase' = if (limitLeft == 1) 1 else 0", "phase' = 0"),),
            runs=("takeCompletesOnNthTest",),
        ),
        Mutant(
            name="early_drop",
            edits=(
                (
                    "emittedCount' = if (limitLeft > 0) emittedCount else emittedCount + 1",
                    "emittedCount' = emittedCount + 1",
                ),
                (
                    "droppedCount' = if (limitLeft > 0) droppedCount + 1 else droppedCount",
                    "droppedCount' = droppedCount",
                ),
            ),
            runs=("dropTest",),
        ),
    ),
)
