# SPDX-License-Identifier: Apache-2.0
"""Project every slot, port and observation from the explicit positive and defect runs."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "substream_flatten_concat",
    fields=(
        "concatOrderMode",
        "slot0",
        "slot1",
        "extraOverflowSlots",
        "upstreamPulled",
        "upstreamClosed",
        "downstreamAvailable",
        "stageCompleted",
        "stageFailed",
        "droppedBeforeExecution",
        "emittedCount",
        "outOfOrderEmitCount",
        "nullPushCount",
        "pushWithoutDemandCount",
    ),
    runs=(
        "flattenMergeBreadthAndDrainTest",
        "flattenConcatNullFutureAndOrderTest",
        "stopCancelsAllInflightTest",
        "dropQueuedInflightOnCancelTest",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugExceedCapacityTest",
                "bugConcatEmitsOutOfOrderTest",
                "bugPushNullOnFutureNullTest",
                "bugStopLeaksInflightTest",
                "bugReentrantDoublePushTest",
            ),
        ),
    ),
)
