"""The fixture of crates/actor/kernel/specs/interface/optimal_size_exploring_resizer_contract.qnt (#1693)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "normalOptimizeCycleTest",
    "underutilizationDownsizeTest",
    "stopWithPendingResizeTest",
    "underutilizedThenFullNoLogTest",
    "optimizeClampsToUpperBoundTest",
    "fullThenUnderutilizedAtResizeTest",
    "initialResizeFailThenRetryTest",
)


def started_in(mode: str) -> tuple[str, str]:
    """The edit that starts every positive run in `mode`."""
    return ("action init = initWith(Fixed)", f"action init = initWith({mode})")


FIXTURE = actor_fixture(
    "optimal_size_exploring_resizer",
    runs=RUNS,
    fields=("state",),
    mutants=(
        Mutant(
            "skip_report_before_resize",
            (started_in("BugSkipReportBeforeResize"),),
            ("normalOptimizeCycleTest", "fullThenUnderutilizedAtResizeTest"),
        ),
        Mutant(
            "record_on_single_full_check",
            (started_in("BugRecordOnSingleFullCheck"),),
            ("underutilizedThenFullNoLogTest",),
        ),
        Mutant("reset_streak_start", (started_in("BugResetStreakStart"),), ("underutilizationDownsizeTest",)),
        Mutant("downsize_can_grow", (started_in("BugDownsizeCanGrow"),), ("underutilizationDownsizeTest",)),
        Mutant("no_clamp", (started_in("BugNoClamp"),), ("optimizeClampsToUpperBoundTest",)),
        Mutant("wrong_optimize_step", (started_in("BugWrongOptimizeStep"),), ("normalOptimizeCycleTest",)),
        Mutant(
            "no_restore_on_initial_resize_failure",
            (started_in("BugNoRestoreOnInitialResizeFailure"),),
            ("initialResizeFailThenRetryTest",),
        ),
    ),
)
