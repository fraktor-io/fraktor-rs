# SPDX-License-Identifier: Apache-2.0
"""Remote death watch fixture. Rust port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_death_watch_contract.qnt",
    out="crates/remote/kernel/tests/remote_death_watch_traces.json",
    runs=("detectorTest", "resolutionTest"),
    fields=("op", "a", "b", "fired", "effects", "events"),
    project=project_stream_value,
    mutants=(
        Mutant(
            name="repeat_timer",
            edits=(('"repeatA", a, b, false', '"repeatA", a, b, true'),),
            runs=("detectorTest",),
            violates=("firstOnly", "repeatA"),
        ),
        Mutant(
            name="stale_uid",
            edits=(('"detectB", "quarantine9"', '"detectB", "quarantine7"'),),
            runs=("detectorTest",),
            violates=("latestUid", "expire"),
        ),
        Mutant(
            name="duplicate_identity",
            edits=(('"retryA", a, b, false, [], []', '"retryA", a, b, false, [], ["absentA"]'),),
            runs=("resolutionTest",),
            violates=("onceOnly", "retryA"),
        ),
    ),
)
