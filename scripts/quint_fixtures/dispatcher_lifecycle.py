"""The fixture of crates/actor/kernel/specs/impl/dispatcher_lifecycle_impl.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_lifecycle",
    runs=(
        "idleShutsDownAfterTimeoutTest",
        "arrivalBeforeTimeoutKeepsExecutorTest",
        "leavingTwiceReschedulesTest",
        "workAfterShutdownRecreatesTest",
        "taskAfterTerminateShutsDownTest",
        "closingRunsTheWaitingShutdownTest",
        "closingWhileRescheduledShutsDownTest",
        "droppedTimerShutsDownTest",
    ),
    fields=("inhabitants", "schedule", "live", "timers", "schedulerOpen", "shutdowns", "stranded"),
    mutants=(
        Mutant("no_recreate", (), ("noRecreateStrandsTest",)),
        Mutant("ignore_inhabitants", (), ("ignoreInhabitantsShutsBusyTest",)),
        Mutant("forget_schedule", (), ("forgetScheduleKeepsIdleTest",)),
    ),
)
