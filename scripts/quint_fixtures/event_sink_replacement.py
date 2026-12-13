"""The fixture of crates/fraktor-actor/specs/event_sink_replacement.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "event_sink_replacement",
    runs=("replaceAReenteringSinkTest",),
    fields=("log",),
    # Before #868 the replaced sink was dropped with the slot's lock held.
    mutants=(Mutant("drops_under_the_lock", (("retired' = slot, held' = false,", "retired' = slot, held' = true,"),)),),
)
