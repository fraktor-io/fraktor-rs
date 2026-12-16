# SPDX-License-Identifier: Apache-2.0
"""Replay the named witnesses and the model's explicit defect actions."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "linear_transform_fold",
    fields=(
        "opMode",
        "phase",
        "inCount",
        "outCount",
        "emittedZero",
        "hasAcc",
        "pullPending",
        "statefulTailEmitted",
        "skippedPullOnMiss",
    ),
    runs=(
        "transformAndCollectTest",
        "collectFirstAndWhileTest",
        "collectWhileStopsOnMissTest",
        "scanEmitsZeroThenStepsTest",
        "foldAndReduceTest",
        "reduceNonEmptyAndEmptyTest",
        "statefulMapLifecycleTest",
        "statefulMapTwoInputsTest",
        "emptyReduceTest",
        "emptyFoldTest",
        "foldWhileTest",
        "emptyScanTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugFilterMissSkipsPullTest",
                "bugCollectFirstEmitsTwiceTest",
                "bugScanSkipsZeroTest",
                "bugFoldCompletesWithoutOutputTest",
                "bugReduceCompletesEmptyTest",
                "bugStatefulMapDropsOnCompleteTailTest",
            ),
        ),
    ),
)
