# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/async_callback_map.qnt`.

The async callback, mapAsync, scanAsync and mapAsyncUnordered runs are replayed on the real
`AsyncCallback`, `MapAsyncStage`, `ScanAsyncStage` and `MapAsyncUnorderedStage`, with all 25 spec
fields. The stages take no partition: `headPart`, `secondPart` and `samePartConcurrent` are the
partition labels of the elements the stage holds, and `map_async_partitioned.qnt` replays real
partitions on `MapAsyncPartitionedStage`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/async_callback_map.qnt",
    out="crates/fraktor-stream-kernel/tests/async_callback_map_traces.json",
    runs=(
        "asyncCallbackOrderAndStopTest",
        "mapAsyncOrderedAndReversePartitionTest",
        "scanAsyncZeroBeforeElemsTest",
        "mapAsyncUnorderedAndFailFastTest",
    ),
    fields=(
        "cbPhase",
        "preStartQueued",
        "preStartDelivered",
        "runningDelivered",
        "handlerCalledAfterStop",
        "runningDeliveredBeforePreStart",
        "detachedFeedbackCount",
        "opMode",
        "inFlight",
        "headPart",
        "secondPart",
        "headSeq",
        "secondSeq",
        "nextSeq",
        "lastOrderedEmittedSeq",
        "headReady",
        "secondReady",
        "samePartConcurrent",
        "emittedOutOfOrder",
        "deciderEvaluationsForHead",
        "stageFailed",
        "scanZeroEmitted",
        "scanElemBeforeZero",
        "upstreamDone",
        "foldFinalEmitted",
    ),
    mutants=(
        Mutant(
            name="skip_flush",
            edits=(
                (
                    "    preStartDelivered' = preStartDelivered + preStartQueued,",
                    "    preStartDelivered' = preStartDelivered,",
                ),
            ),
            runs=("asyncCallbackOrderAndStopTest",),
        ),
        Mutant(
            name="decider_twice",
            edits=(("    deciderEvaluationsForHead' = 1,", "    deciderEvaluationsForHead' = 2,"),),
            runs=("mapAsyncUnorderedAndFailFastTest",),
            violates=("deciderCalledAtMostOncePerSlot", "failSlotStop"),
        ),
        Mutant(name="scan_emit_before_zero", edits=(), runs=("bugScanEmitBeforeZeroTest",)),
    ),
    project=project_stream_value,
)
