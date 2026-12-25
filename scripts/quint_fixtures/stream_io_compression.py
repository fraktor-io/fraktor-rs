# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/io_compression_contract.qnt` (#1900)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_compression",
    runs=(
        "compressFinishEmitsFinalBlockTest",
        "cancelWithPendingFinalClosesOnceTest",
        "compressorPanicClosesOnceTest",
        "zstdSetupFailureClosesContextTest",
        "compressEmptyOutputPullsTest",
        "configuredSettingsTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="panic_leaks_context",
            edits=(
                ("encFailed: true, encStopped: true, ctxCloses: 1, dictCloses: 1", "encFailed: true, encStopped: true"),
            ),
            runs=("compressorPanicClosesOnceTest",),
            violates=("stopReleasesNativeContext", "encCallbackPanics"),
        ),
        Mutant(
            name="empty_output_pushes",
            edits=(
                (
                    "encLastAnswer: if (compressedOutputPushes(0)) 1 else 2 },",
                    "encLastAnswer: if (compressedOutputPushes(0)) 1 else 1 },",
                ),
            ),
            runs=("compressEmptyOutputPullsTest",),
            violates=("emptyOutputPullsUpstream", "encPushEmpty"),
        ),
    ),
)
