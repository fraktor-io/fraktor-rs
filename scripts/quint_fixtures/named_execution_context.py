"""The fixture of crates/actor/bundle/specs/interface/named_execution_context_contract.qnt (#1750)."""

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
        "pinnedDropIdleShutsDownTest",
        "pinnedTaskKeepsExecutorAliveUntilFinishTest",
        "pinnedQueuedTaskKeepsExecutorAliveUntilStartAndFinishTest",
        "pinnedQueuedTaskDiscardAfterDropShutsDownOnceTest",
    ),
    fields=(
        "builtinCached",
        "lastId",
        "lastTarget",
        "lastOrderMismatch",
        "pinnedContextLive",
        "pinnedExecutorLive",
        "pinnedTaskState",
        "pinnedShutdowns",
    ),
    mutants=(
        Mutant("skip_builtin_factory", (), ("skipBuiltinFactoryTest",)),
        Mutant("slot_before_calling_thread", (), ("slotBeforeCallingThreadTest",)),
        Mutant("reject_pinned", (), ("rejectPinnedTest",)),
        Mutant("skip_pinned_drop_shutdown", (), ("skipPinnedDropShutdownTest",)),
        Mutant("shutdown_while_task_running", (), ("shutdownWhileTaskRunningTest",)),
        Mutant("shutdown_while_task_queued", (), ("shutdownWhileTaskQueuedTest",)),
    ),
)
