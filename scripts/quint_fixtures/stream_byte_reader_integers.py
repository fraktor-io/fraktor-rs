# SPDX-License-Identifier: Apache-2.0
"""ByteReader integer runs and mutants for the fixture generator port (#1226)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "byte_reader_integers",
    runs=(
        "bigEndianTest",
        "littleEndianTest",
        "mixedTest",
        "exactTest",
        "prefix0Test",
        "prefix1Test",
        "prefix2Test",
        "prefix3Test",
        "prefix4Test",
        "prefix5Test",
        "prefix6Test",
        "prefix7Test",
    ),
    fields=("st",),
    mutants=(
        Mutant(name="wrong_order", edits=(("if (little) width - 1 - i else i", "i"),), runs=("mixedTest",)),
        Mutant(
            name="short_advance",
            edits=(("...st, ok: false", "...st, offset: st.offset + 1, ok: false"),),
            runs=("prefix7Test",),
        ),
    ),
)
