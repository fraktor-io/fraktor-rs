# SPDX-License-Identifier: Apache-2.0
"""Basic sources and sinks demand, promise resolution, and termination in the graph interpreter."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "basic_sources_sinks",
    runs=(
        "singleAndIteratorSourceTest",
        "iteratorExhaustionTest",
        "unknownIteratorBoundTest",
        "positiveIteratorBoundTest",
        "failedSourceEmitsErrorImmediatelyTest",
        "maybeSourceCancelAndResolveTest",
        "maybeSourceSomeTest",
        "maybeSourceAbruptStopTest",
        "headAndTakeLastSinkTest",
        "headEmptyFailsTest",
        "takeLastAndNeverSinkTest",
        "neverSinkCompletesWithoutPullTest",
    ),
    fields=(
        "phase",
        "promiseState",
        "emittedCount",
        "iterRemaining",
        "sinkBufLen",
        "upstreamCancelled",
        "pulledUpstream",
    ),
    mutants=(
        Mutant(
            name="premature_completion",
            edits=(
                (
                    "iteratorEndObserved' = false, phase' = 0,",
                    "iteratorEndObserved' = false, phase' = if (iterRemaining == 1) 1 else 0,",
                ),
            ),
            skips=(("unknownIteratorBoundTest", ("observeIteratorEnd",)),),
            runs=("unknownIteratorBoundTest",),
            violates=("unknownBoundAwaitsDemand", "unknownIteratorPull"),
        ),
        Mutant(
            name="positive_bound_completion",
            edits=(("phase' = if (iteratorUpperBound == 1) 1 else 0,", "phase' = if (iterRemaining == 1) 1 else 0,"),),
            skips=(("positiveIteratorBoundTest", ("observeIteratorEnd",)),),
            runs=("positiveIteratorBoundTest",),
            violates=("positiveBoundAwaitsDemand", "iteratorPull"),
        ),
        Mutant(
            name="delayed_completion",
            edits=(("phase' = if (iteratorUpperBound == 1) 1 else 0,", "phase' = 0,"),),
            runs=("iteratorExhaustionTest",),
            violates=("iteratorCompletesOnLastPush", "iteratorPull"),
        ),
        Mutant(
            name="double_emit",
            edits=(
                (
                    "iterRemaining' = 0, emittedCount' = 1, sinkBufLen' = sinkBufLen,",
                    "iterRemaining' = 0, emittedCount' = 2, sinkBufLen' = sinkBufLen,",
                ),
            ),
            runs=("singleAndIteratorSourceTest",),
            violates=("singleEmitsAtMostOne", "singleSourcePull"),
        ),
        Mutant(
            name="false_success",
            edits=(
                (
                    "opMode == 7,\n    phase == 0,\n    iteratorEndObserved' = false,\n    opMode' = opMode, phase' = 2,",
                    "opMode == 7,\n    phase == 0,\n    iteratorEndObserved' = false,\n    opMode' = opMode, phase' = 1,",
                ),
            ),
            runs=("failedSourceEmitsErrorImmediatelyTest",),
            violates=("failedSourceNeverEmits", "failedSourcePreStart"),
        ),
        Mutant(
            name="maybe_cancel_pending",
            edits=(
                (
                    "opMode' = opMode, phase' = 1, promiseState' = 2,",
                    "opMode' = opMode, phase' = 1, promiseState' = 0,",
                ),
            ),
            runs=("maybeSourceCancelAndResolveTest",),
            violates=("maybeTerminalResolvesPromise", "maybeDownstreamCancel"),
        ),
        Mutant(
            name="head_empty_completes",
            edits=(("phase' = if (opMode == 3) 2 else 1,", "phase' = 1,"),),
            runs=("headEmptyFailsTest",),
            violates=("headEmptyFailsHeadOptionSucceeds", "headUpstreamCompleteEmpty"),
        ),
        Mutant(
            name="take_last_exceeds_cap",
            edits=(("sinkBufLen' = if (sinkBufLen < 2) sinkBufLen + 1 else 2,", "sinkBufLen' = sinkBufLen + 1,"),),
            runs=("takeLastAndNeverSinkTest",),
            violates=("takeLastNeverExceedsCap", "takeLastReceive"),
        ),
        Mutant(
            name="never_sink_pulls",
            edits=(
                (
                    "iterRemaining' = iterRemaining, emittedCount' = emittedCount,\n    sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,",
                    "iterRemaining' = iterRemaining, emittedCount' = emittedCount,\n    sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = true,",
                ),
            ),
            runs=("neverSinkCompletesWithoutPullTest",),
            violates=("neverSinkNeverPulls", "neverSinkUpstreamComplete"),
        ),
    ),
)
