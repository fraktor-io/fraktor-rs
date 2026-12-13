# SPDX-License-Identifier: Apache-2.0
"""Fixtures for standalone ring capacity, readers, and rejection."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "fanout_ring_buffer",
    runs=("ringBufferGrowCursorAndRebaseTest", "ringBufferRejectsWriteWhenFullTest"),
    fields=(
        "selKind",
        "selRejected",
        "cap",
        "readIx",
        "writeIx",
        "c1Active",
        "c2Active",
        "c1Pos",
        "c2Pos",
        "expectedUsed",
        "expectedC1Rem",
        "expectedC2Rem",
        "fullWriteChecked",
        "fullWriteAccepted",
    ),
    mutants=(
        Mutant(
            name="accept_full_write",
            edits=(
                (
                    "    fullWriteChecked' = true,\n    fullWriteAccepted' = false,",
                    "    fullWriteChecked' = true,\n    fullWriteAccepted' = true,",
                ),
            ),
            runs=("ringBufferRejectsWriteWhenFullTest",),
        ),
    ),
)
