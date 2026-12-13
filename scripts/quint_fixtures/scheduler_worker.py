"""The fixture of crates/fraktor-actor/specs/scheduler_worker.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "scheduler_worker",
    runs=(
        "closeWaitsForTheTickTest",
        "closeTimesOutTest",
        "closeBetweenTicksTest",
        "failingTaskTest",
        "failingLogTest",
        "failingLogWhileClosingTest",
        "closeFromItsOwnTickTimesOutTest",
    ),
    fields=(
        "worker",
        "stopped",
        "closer",
        "tickRuns",
        "onCloseRuns",
        "taskFailedLogs",
        "driverFailedLogs",
        "goesOnLogs",
        "timeoutLogs",
    ),
    mutants=(
        Mutant(
            "close_does_not_wait",
            (('action init = initWith("fixed")', 'action init = initWith("closeDoesNotWait")'),),
            ("closeDoesNotWaitTest",),
            violates=("closeReturnsAfterTick", "close"),
        ),
        Mutant(
            "driver_dies",
            (('action init = initWith("fixed")', 'action init = initWith("driverDies")'),),
            ("driverDiesTest",),
            violates=("driverOutlivesFailures", "endTickWithLogFailure"),
        ),
    ),
)
