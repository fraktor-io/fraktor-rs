# SPDX-License-Identifier: Apache-2.0
"""RemoteDeathWatch heartbeat fixture. Port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/death_watch_heartbeat_contract.qnt",
    out="crates/remote/kernel/tests/death_watch_heartbeat_traces.json",
    runs=("twoPeersTest",),
    fields=("watchedA", "watchedB", "scheduleA", "scheduleB", "sendA", "sendB", "triggered"),
    mutants=(
        Mutant(name="skip_first", edits=(("sendA' = a", "sendA' = false"),)),
        Mutant(name="drop_remaining", edits=(("sendB' = b", "sendB' = (b and a)"),)),
        Mutant(name="skip_timer", edits=(("scheduleB' = b", "scheduleB' = false"),)),
    ),
)
