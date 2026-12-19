# SPDX-License-Identifier: Apache-2.0
"""ByteReader cursor fixture declarations for the #1226 port."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_byte_cursor",
    runs=("everyBoundaryTest", "retryShortTest", "exactTest"),
    fields=("st",),
    mutants=(
        Mutant(name="advance_on_short", edits=(), runs=("advanceOnShortTest",)),
        Mutant(
            name="reject_exact",
            edits=(("ok: fits,", "ok: fits and n != st.remaining.length(),"),),
            runs=("exactTest",),
            violates=("skipResult", "skip"),
        ),
        Mutant(
            name="lost_prefix",
            edits=(("input.slice(0, end)", "input.slice(0, 0)"),),
            runs=("everyBoundaryTest",),
            violates=("partition", "skip"),
        ),
    ),
)
