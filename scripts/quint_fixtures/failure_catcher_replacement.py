"""The fixture of crates/actor/kernel/specs/impl/failure_catcher_replacement_impl.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "failure_catcher_replacement",
    runs=("replaceAReenteringCatcherTest",),
    fields=("log",),
    # Before #1433 the replaced catcher was dropped with the slot's lock held.
    mutants=(Mutant("drops_under_the_lock", (("retired' = slot, held' = false,", "retired' = slot, held' = true,"),)),),
)
