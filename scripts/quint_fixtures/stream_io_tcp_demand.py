# SPDX-License-Identifier: Apache-2.0
"""TCP demand fixture declaration for the #1226 port."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "io_tcp_demand",
    fields=("st",),
    runs=("partialReadsTest",),
    mutants=(
        Mutant(name="missed_poll", edits=(("polls: 1", "polls: 0"),), runs=("partialReadsTest",)),
        Mutant(name="short_read", edits=(("chunks: [[97, 98]]", "chunks: [[97]]"),), runs=("partialReadsTest",)),
        Mutant(
            name="early_close",
            edits=(
                ("finished: true }", 'finished: true, closes: ["ConfirmedClose"] }'),
                ("st.writes.length() == 2, st.closes == [],", "st.writes.length() == 2,"),
            ),
            runs=("partialReadsTest",),
        ),
    ),
)
