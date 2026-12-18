# SPDX-License-Identifier: Apache-2.0
"""Stream timeout error traces. Fixture port target for #1226."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_timeout_error",
    runs=("timeoutErrorsTest",),
    fields=("nanos", "kind", "message"),
    mutants=(
        Mutant(
            name="wrong_unit",
            edits=(
                (
                    ' = "No elements passed in the last 1500 milliseconds.",',
                    ' = "No elements passed in the last 1500 seconds.",',
                ),
            ),
            violates=("idleText", "idle"),
        ),
        Mutant(
            name="wrong_kind",
            edits=(('kind\' = "Backpressure"', 'kind\' = "Idle"'),),
            violates=("demandKind", "backpressure"),
        ),
    ),
)
