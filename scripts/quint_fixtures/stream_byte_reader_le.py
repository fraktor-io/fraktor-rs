# SPDX-License-Identifier: Apache-2.0
"""ByteReader little-endian trace declarations. Port target for #1226."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "byte_reader_le",
    runs=("signedTrailerTest", "partialReadsTest", "exactShortTest"),
    fields=("offset", "unread", "result"),
    mutants=(
        Mutant(
            name="swapped_short",
            edits=(("byte + 256 * bytes[1]", "256 * byte + bytes[1]"),),
            runs=("signedTrailerTest",),
        ),
        Mutant(name="unsigned_int", edits=(("bytes[3] - 256", "bytes[3]"),), runs=("signedTrailerTest",)),
        Mutant(name="advance_on_short_input", edits=(), runs=("bugAdvanceOnShortInputTest",)),
    ),
)
