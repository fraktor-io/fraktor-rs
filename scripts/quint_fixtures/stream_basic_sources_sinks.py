# SPDX-License-Identifier: Apache-2.0
"""Single and iterator demand and immediate failure in the graph interpreter."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "basic_sources_sinks",
    runs=("singleAndIteratorSourceTest", "iteratorExhaustionTest", "failedSourceEmitsErrorImmediatelyTest"),
    fields=("phase", "emittedCount", "iterRemaining"),
    mutants=(
        Mutant(
            name="delayed_completion",
            edits=(("phase' = if (iterRemaining == 1) 1 else 0,", "phase' = 0,"),),
            runs=("iteratorExhaustionTest",),
            violates=("iteratorCompletesOnLastPush", "iteratorPull"),
        ),
        Mutant(
            name="double_emit",
            edits=((
                "iterRemaining' = 0, emittedCount' = 1, sinkBufLen' = sinkBufLen,",
                "iterRemaining' = 0, emittedCount' = 2, sinkBufLen' = sinkBufLen,",
            ),),
            runs=("singleAndIteratorSourceTest",),
            violates=("singleEmitsAtMostOne", "singleSourcePull"),
        ),
        Mutant(
            name="false_success",
            edits=((
                "opMode == 7,\n    phase == 0,\n    opMode' = opMode, phase' = 2,",
                "opMode == 7,\n    phase == 0,\n    opMode' = opMode, phase' = 1,",
            ),),
            runs=("failedSourceEmitsErrorImmediatelyTest",),
            violates=("failedSourceNeverEmits", "failedSourcePreStart"),
        ),
    ),
)
