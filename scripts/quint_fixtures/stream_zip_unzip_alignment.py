# SPDX-License-Identifier: Apache-2.0
"""Zip, ZipAll, ZipLatest and Unzip alignment state for positive and defect runs (#718)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "zip_unzip_alignment",
    fields=(
        "opKind",
        "eagerComplete",
        "in0Avail",
        "in1Avail",
        "in0Closed",
        "in1Closed",
        "in0Seen",
        "in1Seen",
        "out0Pulled",
        "out1Pulled",
        "out0Closed",
        "out1Closed",
        "upPulled",
        "stageState",
        "emitCount",
        "zipEmittedIncomplete",
        "unzipPulledEarly",
        "zipAllCompletedWithoutDemand",
    ),
    runs=(
        "zipSyncPairAndCompleteTest",
        "zipAllNormalPairThenPadAndCompleteTest",
        "zipAllDrainedWaitsForDemandTest",
        "zipAllPendingPullEmitsAndCompletesTest",
        "zipLatestNonEagerAndEagerCloseTest",
        "unzipContinuesAfterOneCancelAndCancelsOnBothTest",
        "unzipBothOutputsPullSyncTest",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugZipEmitsSingleInputTest",
                "bugZipAllCompletesOnFirstCloseTest",
                "bugZipAllCompletesWithoutDemandTest",
                "bugZipLatestEmitsBeforeBothReadyTest",
                "bugUnzipPullsWithOneMissingTest",
            ),
        ),
        Mutant(
            name="zip_finish_never_completes",
            edits=(("    stageState' = if (not(in0Avail)) 1 else 0,\n", "    stageState' = 0,\n"),),
            runs=("zipSyncPairAndCompleteTest",),
        ),
        Mutant(
            name="unzip_pull_ignores_cancelled_output",
            edits=(
                (
                    "    upPulled' = if (out1Pulled or out1Closed) true else upPulled,\n",
                    "    upPulled' = if (out1Pulled) true else upPulled,\n",
                ),
            ),
            runs=("unzipContinuesAfterOneCancelAndCancelsOnBothTest",),
        ),
    ),
)
