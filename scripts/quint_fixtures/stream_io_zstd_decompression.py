# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/io_zstd_decompression_contract.qnt` (#1900)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_zstd_decompression",
    runs=(
        "zstdFramesCompleteTest",
        "zstdTruncatedFrameFailsTest",
        "zstdPendingOutputDrainedAfterFinishTest",
        "zstdPendingOutputWithDemandDrainsDuringFinishTest",
        "zstdDecoderSetupFailureClosesContextTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="waits_despite_demand",
            edits=(
                (
                    "st' = zDecompressed({ ...st, zInClosed: true }, frameDone, outputFull, consumedAll),",
                    "st' = { ...st, zInClosed: true, zProducedBytes: 0 },",
                ),
            ),
            runs=("zstdPendingOutputWithDemandDrainsDuringFinishTest",),
        ),
        Mutant(
            name="drained_output_is_empty",
            edits=(
                (
                    "zProducedBytes: if (outputFull) 4 else 1,",
                    "zProducedBytes: if (outputFull) 4 else if (state.zInClosed) 0 else 1,",
                ),
            ),
            runs=("zstdPendingOutputDrainedAfterFinishTest",),
        ),
        Mutant(
            name="zstd_truncation_completes",
            edits=(
                ("zCompleted: decision == 0,", "zCompleted: decision <= 1,"),
                ("zFailed: decision == 1,", "zFailed: false,"),
            ),
            runs=("zstdTruncatedFrameFailsTest",),
        ),
        Mutant(
            name="stop_leaves_context_open",
            edits=(
                (
                    "st' = { ...st, zStopped: true, zCtxCloses: if (st.zCtxCloses == 0) 1 else st.zCtxCloses },",
                    "st' = { ...st, zStopped: true },",
                ),
            ),
            runs=("zstdFramesCompleteTest",),
            violates=("zstdContextClosedOnce", "zStop"),
        ),
    ),
)
