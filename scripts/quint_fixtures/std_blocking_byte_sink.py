# SPDX-License-Identifier: Apache-2.0
"""Standard blocking writer traces. Fixture port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-stream-adaptor-std/specs/std_blocking_byte_sink.qnt",
    out="crates/fraktor-stream-adaptor-std/tests/std_blocking_byte_sink_traces.json",
    fields=("events", "closed", "outcome"),
    runs=("completeWriteTest", "retryFlushTest", "failedCloseTest"),
    mutants=(
        Mutant("short_write", (('events.append("a").append("b")', 'events.append("a")'),), runs=("completeWriteTest",)),
        Mutant("skip_flush", (("else calls,", "else events,"),), runs=("completeWriteTest",)),
        Mutant("lose_error", (('if (fails) "Other: flush failed" else "Ok"', '"Ok"'),), runs=("retryFlushTest",)),
        Mutant("retain_writer", (("closed' = closing", "closed' = false"),), runs=("failedCloseTest",)),
    ),
)
