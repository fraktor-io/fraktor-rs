# SPDX-License-Identifier: Apache-2.0
"""Replay writes to the Artery transport port with configured lane limits."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_outbound_framing.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_outbound_framing_traces.json",
    runs=("outboundLimitAndContinuationTest", "chunkLimitsAndContinuationTest"),
    fields=("outbound",),
    mutants=(
        Mutant(name="wrong_magic", edits=(), runs=("bugWriteWrongMagicTest",)),
        Mutant(name="write_oversize", edits=(), runs=("bugWriteOversizeFrameTest",)),
        Mutant(name="revive_rejected", edits=(), runs=("bugReviveRejectedChunkTest",)),
    ),
    project=project_stream_value,
)
