# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/async_callback_map.qnt` (#1893).

The async callback run and the mapAsync and mapAsyncUnordered runs are replayed. The ScanAsync
run waits for ScanAsync, and the partition and slot sequence fields for MapAsyncPartitioned
(the next stage of #1893).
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
        "headReady",
        "secondReady",
        "lastOrderedEmittedSeq",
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
