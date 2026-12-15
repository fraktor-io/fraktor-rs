"""The fixture of crates/fraktor-actor/specs/named_execution_context.qnt (#1750)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "named_execution_context",
    runs=(
        "builtinBeforeSpawnTest",
        "builtinAfterSpawnTest",
        "callingThreadPrecedenceTest",
        "aliasAndUnknownTest",
        "pinnedDedicatedTest",
    ),
    fields=("builtinCached", "lastId", "lastTarget", "lastOrderMismatch"),
    mutants=(
        Mutant("skip_builtin_factory", (), ("skipBuiltinFactoryTest",)),
        Mutant("slot_before_calling_thread", (), ("slotBeforeCallingThreadTest",)),
        Mutant("reject_pinned", (), ("rejectPinnedTest",)),
    ),
)
