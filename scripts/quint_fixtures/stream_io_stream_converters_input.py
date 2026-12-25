# SPDX-License-Identifier: Apache-2.0
"""The asInputStream adapter (SCN-SSC-001, SCN-SSC-002) in io_stream_converters.qnt."""

from quint_fixtures import Fixture, Mutant, project_stream_value

READ = (
    "initPending",
    "pulled",
    "detached",
    "acksSent",
    "pendingAcks",
    "chunksTaken",
    "chunksDropped",
    "stageAlive",
    "readerResult",
)


def reader(field, state):
    return project_stream_value(field, {k: v for k, v in state.items() if k in READ})


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/io_stream_converters_contract.qnt",
    out="crates/stream/kernel/tests/io_stream_converters_input_traces.json",
    fields=("st",),
    project=reader,
    runs=(
        "inputStreamReadsChunksTest",
        "inputStreamBackpressureTest",
        "inputStreamFailurePropagatesTest",
        "inputStreamCapacityAfterInitTest",
        "inputStreamAckWithoutCapacityTest",
        "inputStreamAbruptStopWakesReaderTest",
        "inputStreamDroppedBeforeStartTest",
        "inputStreamReadThroughFailureTest",
        "inputStreamCloseCompletesStageTest",
        "inputStreamCloseDropsDetachedChunkTest",
    ),
    mutants=(
        Mutant(name="close_acks_detached_chunk", edits=(), runs=("bugCloseAcksDetachedChunkTest",)),
        Mutant(name="finish_chunk_without_ack", edits=(), runs=("bugFinishChunkWithoutAckTest",)),
        Mutant(name="ack_partial_chunk", edits=(), runs=("bugAckPartialChunkTest",)),
    ),
)
