# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/async_callback_map_contract.qnt`.

The async callback, mapAsync, scanAsync and mapAsyncUnordered runs are replayed on the real
`AsyncCallback`, `MapAsyncStage`, `ScanAsyncStage` and `MapAsyncUnorderedStage`, with all 25 spec
fields. The stages take no partition: `headPart`, `secondPart` and `samePartConcurrent` are the
partition labels of the elements the stage holds, and `map_async_partitioned.qnt` replays real
partitions on `MapAsyncPartitionedStage`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/async_callback_map_contract.qnt",
    out="crates/stream/kernel/tests/async_callback_map_traces.json",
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
            name="revive_callback",
            edits=(
                (
                    "    detachedFeedbackCount < 3,\n    cbPhase' = cbPhase,",
                    "    detachedFeedbackCount < 3,\n    cbPhase' = 1,",
                ),
            ),
            runs=("asyncCallbackOrderAndStopTest",),
        ),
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
        # ScanAsync needs a pull for zero before it accepts input. Only at head delivery
        # does the mutant report that the first output was the element instead of zero.
        Mutant(
            name="scan_emit_before_zero",
            edits=(
                (
                    ".then(selectScanMode)\n      .then(mapPushPartition0)",
                    ".then(selectScanMode)\n      .then(emitScanZero)\n      .then(mapPushPartition0)",
                ),
                ("    not(scanZeroEmitted),\n    inFlight >= 1,", "    scanZeroEmitted,\n    inFlight >= 1,"),
                (
                    "    scanZeroEmitted' = scanZeroEmitted,\n    scanElemBeforeZero' = not(scanZeroEmitted),",
                    "    scanZeroEmitted' = false,\n    scanElemBeforeZero' = true,",
                ),
            ),
            runs=("bugScanEmitBeforeZeroTest",),
        ),
    ),
    project=project_stream_value,
)
