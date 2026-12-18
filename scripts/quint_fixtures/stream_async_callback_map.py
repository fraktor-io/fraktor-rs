# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/async_callback_map.qnt`.

The async callback run and the mapAsync and mapAsyncUnordered runs are replayed on the real
`AsyncCallback`, `MapAsyncStage` and `MapAsyncUnorderedStage`. Five spec fields are left out.
`headPart`, `secondPart` and `samePartConcurrent` are partition bookkeeping: `mapAsync` and
`mapAsyncUnordered` take no partition, and `map_async_partitioned.qnt` replays partitions on
`MapAsyncPartitionedStage`. `scanZeroEmitted` and `scanElemBeforeZero` belong to ScanAsync,
which the crate does not implement yet (#75), so `scanAsyncZeroBeforeElemsTest` is not replayed.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/async_callback_map.qnt",
    out="crates/fraktor-stream-kernel/tests/async_callback_map_traces.json",
    runs=(
        "asyncCallbackOrderAndStopTest",
        "mapAsyncOrderedAndReversePartitionTest",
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
        "headSeq",
        "secondSeq",
        "nextSeq",
        "lastOrderedEmittedSeq",
        "headReady",
        "secondReady",
        "emittedOutOfOrder",
        "deciderEvaluationsForHead",
        "stageFailed",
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
    ),
    project=project_stream_value,
)
