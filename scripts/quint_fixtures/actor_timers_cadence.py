"""The fixture of crates/actor/kernel/specs/interface/actor_timers_cadence_contract.qnt (#1115).

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes its `bug*Test` runs check, and keeps the run in which the broken
mode changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "fixedRateKeepsItsCadenceAfterALateRunTest",
    "fixedRateWaitsForItsInitialDelayTest",
    "fixedDelayWaitsForItsInitialDelayTest",
    "cancelAllCancelsEveryTimerTest",
)


def project(_field: str, world: dict) -> dict:
    """What the replay can see of the actor, in the shape of the
    actor_timers fixture: the time it moves its clock to, the payloads its
    receive took, its active timer keys, and how many messages wait. The
    spec never restarts or stops the actor, so it stays alive and
    `preRestart` and `postStop` see nothing."""
    n = int(world["deliveredCount"]["#bigint"])
    delivered = {"count": n, "latest": f"Tick({int(world['lastDelivered']['#bigint'])})"} if n else {"count": n}
    return {
        "now": int(world["now"]["#bigint"]),
        "delivered": delivered,
        "alive": True,
        "timers": sorted(key for key, entry in world["timers"]["#map"] if entry["active"]),
        "preRestart": {"count": 0},
        "postStop": {"count": 0},
        "queued": len(world["enqueued"]),
        "timerDeadlineRearms": 0,
    }


def broken(mode: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run in `mode` instead of `Fixed`."""
    return Mutant(
        mode, (('pure val MODE: Mode = "Fixed"', f'pure val MODE: Mode = "{mode}"'),), (run,), violates=violates
    )


FIXTURE = actor_fixture(
    "actor_timers_cadence",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        broken("BugCancelAllKeepsOne", "cancelAllCancelsEveryTimerTest", ("cancelAllCancelsEveryTimer", "cancelAll")),
        # Each repeating start of the step is a `startRepeatingTimer`.
        broken(
            "BugRateIgnoresInitial",
            "fixedRateWaitsForItsInitialDelayTest",
            ("firstMessageWaitsForInitialDelay", "startRepeatingTimer"),
        ),
        broken(
            "BugDelayIgnoresInitial",
            "fixedDelayWaitsForItsInitialDelayTest",
            ("firstMessageWaitsForInitialDelay", "startRepeatingTimer"),
        ),
        broken(
            "BugRateDrifts",
            "fixedRateKeepsItsCadenceAfterALateRunTest",
            ("repeatingTimersKeepTheirCadence", "fireTimerLate"),
        ),
        broken(
            "BugDelayKeepsRate",
            "fixedDelayWaitsForItsInitialDelayTest",
            ("repeatingTimersKeepTheirCadence", "fireTimerLate"),
        ),
    ),
)
