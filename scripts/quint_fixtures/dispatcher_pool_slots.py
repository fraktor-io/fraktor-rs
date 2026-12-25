"""The fixture of crates/actor/kernel/specs/impl/dispatcher_pool_slots_impl.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_pool_slots",
    runs=("removedSlotsLeaveTheTableTest",),
    fields=("live1", "live2", "kept1", "kept2", "nextSlot"),
    # Before #1565 a removed slot stayed in the table with the tickets kept for it.
    mutants=(
        Mutant(
            "keeps_removed_slots",
            (("live1' = false, kept1' = 0, held' = true,", "live1' = false, kept1' = kept1, held' = true,"),),
        ),
    ),
)
