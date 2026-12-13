# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/io_inflate.qnt` (#1900)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_inflate",
    runs=(
        "gzipConcatenatedMembersTest",
        "gzipTruncatedInputFailsTest",
        "deflateTruncationCompletesTest",
        "corruptHeaderFailsEarlyTest",
        "corruptSecondMagicFailsEarlyTest",
        "corruptTrailerFailsTest",
        "deflateDrainsBeforeCompletionTest",
        "gzipDecoderStopEndsInflaterTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="gzip_truncation_completes",
            edits=(
                (
                    "    else\n      st' = { ...st, decUpstreamClosed: true, decFailed: true },",
                    "    else\n      st' = { ...st, decUpstreamClosed: true, decCompleted: true },",
                ),
            ),
            runs=("gzipTruncatedInputFailsTest",),
            violates=("decoderCompletesOnMemberBoundary", "decUpstreamFinish"),
        ),
        Mutant(
            name="waits_for_gzip_method",
            edits=(
                (
                    "st' = { ...st, decFailed: true, headerRejected: true, decStarted: true },",
                    "st' = { ...st, headerRejected: true, decStarted: true },",
                ),
            ),
            runs=("corruptHeaderFailsEarlyTest",),
            violates=("corruptHeaderFailsEarly", "decHeaderCorrupt"),
        ),
        Mutant(
            name="waits_for_gzip_isize",
            edits=(("st' = { ...st, decFailed: true, trailerVerdict: 1 },", "st' = { ...st, trailerVerdict: 1 },"),),
            runs=("corruptTrailerFailsTest",),
            violates=("corruptTrailerFails", "decTrailerCorrupt"),
        ),
        Mutant(
            name="discards_pending_deflate_output",
            edits=(
                (
                    "st' = { ...st, decFinishDeferred: true, decUpstreamClosed: true },",
                    "st' = { ...st, decFinishDeferred: true, decUpstreamClosed: true, decCompleted: true },",
                ),
            ),
            runs=("deflateDrainsBeforeCompletionTest",),
            skips=(("deflateDrainsBeforeCompletionTest", ("decDrainBuffered", "decFinishOnPull")),),
            violates=("deflateDrainsPendingOutput", "decFinishWhileBuffered"),
        ),
    ),
)
