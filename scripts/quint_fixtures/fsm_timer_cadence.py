"""The fixture of crates/fraktor-actor/specs/fsm_timer_cadence.qnt.

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes its `bug*Test` runs check, and keeps the run in which the broken
mode changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "fixedRateKeepsItsCadenceAfterALateRunTest",
    "fixedDelayCountsFromTheLateRunTest",
    "singleTimerLeavesTheTableTest",
    "singleTimerReplacesARepeatingOneTest",
)


def project(_field: str, world: dict) -> dict:
    """What the replay can see of the machine: the time it moves its clock
    to, how many timer messages its state function handled, and whether the
    timer "T" is active."""
    return {
        "now": int(world["now"]["#bigint"]),
        "delivered": int(world["delivered"]["#bigint"]),
        "active": world["timer"]["active"],
    }


def broken(bug: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run in `bug` instead of `Fixed`."""
    return Mutant(bug, (('pure val BUG: Bug = "Fixed"', f'pure val BUG: Bug = "{bug}"'),), (run,), violates=violates)


FIXTURE = actor_fixture(
    "fsm_timer_cadence",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        broken(
            "BugSingleKept",
            "singleTimerLeavesTheTableTest",
            ("acceptedTimerStaysExactlyWhenItRepeats", "fireTimerLate"),
        ),
        broken(
            "BugRepeatDropped",
            "fixedRateKeepsItsCadenceAfterALateRunTest",
            ("acceptedTimerStaysExactlyWhenItRepeats", "fireTimerLate"),
        ),
        broken(
            "BugRateDrifts",
            "fixedRateKeepsItsCadenceAfterALateRunTest",
            ("repeatingTimersKeepTheirCadence", "fireTimerLate"),
        ),
        broken(
            "BugDelayKeepsRate",
            "fixedDelayCountsFromTheLateRunTest",
            ("repeatingTimersKeepTheirCadence", "fireTimerLate"),
        ),
    ),
)
