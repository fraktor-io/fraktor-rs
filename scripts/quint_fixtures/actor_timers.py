"""The fixture of crates/actor/bundle/specs/interface/actor_timers_contract.qnt (#1540).

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes its `bug*Test` runs check, and keeps the runs in which the
broken mode changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "singleTimerFiresOnceAndStopsTest",
    "singleTaskCannotFireAgainWhileQueuedTest",
    "singleTaskCanFireAfterReplacingQueuedGenerationTest",
    "nonInfluencingTimerKeepsDeadlineTest",
    "influencingTimerRearmsDeadlineTest",
    "discardedNonInfluencingTimerKeepsDeadlineTest",
    "discardedInfluencingTimerRearmsDeadlineTest",
    "repeatingTimerFiresMultipleTimesTest",
    "repeatingTaskCanFireAgainWhileQueuedTest",
    "replaceTimerDiscardsEnqueuedOldGenTest",
    "cancelTimerDiscardsEnqueuedTimerTest",
    "restartCancelsActiveTimersTest",
    "restartDiscardsOldIncarnationSameKeySameGenAlt1Test",
    "restartDiscardsOldIncarnationAfterBumpAlt2Test",
    "stopCancelsActiveTimersTest",
    "autoReceivedPoisonPillStopsActorTest",
    "supervisionPassesUnwrappedTimerMsgToPreRestartTest",
    "stashUnstashesUnwrappedTimerMessageTest",
    "restartUnstashesStashedTimerMessageTest",
)


def payload(value: dict) -> str:
    """The payload seen by the actor's receive."""
    if value["tag"] == "Tick":
        return f"Tick({int(value['value']['#bigint'])})"
    return value["tag"]


def latest(world: dict, count: str, last: str, seen) -> dict:
    """How many records the spec kept and, if any, what the latest of them holds."""
    n = int(world[count]["#bigint"])
    return {"count": n, "latest": seen(world[last])} if n else {"count": n}


def project(_field: str, world: dict) -> dict:
    """What the replay can see of the actor: the payloads its receive took,
    whether it is alive, its active timer keys, and what `preRestart` and
    `postStop` saw, each kept as its number and the latest one."""
    return {
        "delivered": latest(world, "deliveredCount", "lastDelivered", payload),
        "alive": world["alive"],
        "timers": sorted(key for key, entry in world["timers"]["#map"] if entry["active"]),
        "preRestart": latest(
            world, "preRestarts", "lastPreRestart", lambda entry: [entry["timerActive"], entry["unwrapped"]]
        ),
        "postStop": latest(world, "postStops", "lastPostStop", lambda entry: entry["timerActive"]),
        "queued": len(world["held"]) - int(world["stashed"]["#bigint"]) + len(world["enqueued"]),
        "timerDeadlineRearms": int(world["timerDeadlineRearms"]["#bigint"]),
    }


def broken(mode: str, runs: tuple[str, ...], violates: tuple[str, str] | None = None) -> Mutant:
    """The spec run in `mode` instead of `Fixed`."""
    return Mutant(
        mode, (('pure val MODE: Mode = "Fixed"', f'pure val MODE: Mode = "{mode}"'),), runs, violates=violates
    )


FIXTURE = actor_fixture(
    "actor_timers",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        # In alt 2 the stale tick also carries an old generation, so the
        # generation check still drops it.
        broken(
            "BugIgnoreOwner",
            ("restartDiscardsOldIncarnationSameKeySameGenAlt1Test",),
            violates=("noStaleDelivery", "deliverNext"),
        ),
        broken(
            "BugIgnoreGen", ("replaceTimerDiscardsEnqueuedOldGenTest",), violates=("noStaleDelivery", "deliverNext")
        ),
        broken(
            "BugKeepSingleActive",
            ("singleTimerFiresOnceAndStopsTest",),
            violates=("singleTimerRemovedOnDelivery", "deliverNext"),
        ),
        broken(
            "BugSkipCancelOnRestart",
            ("restartCancelsActiveTimersTest",),
            violates=("noActiveTimersInPreRestart", "triggerRestart"),
        ),
        broken(
            "BugSkipCancelOnStop", ("stopCancelsActiveTimersTest",), violates=("noActiveTimersInPostStop", "stopActor")
        ),
        broken(
            "BugPassWrappedOnFail",
            ("supervisionPassesUnwrappedTimerMsgToPreRestartTest",),
            violates=("preRestartReceivesUnwrappedMessage", "deliverTimerAndFail"),
        ),
        broken(
            "BugStashWrappedTimer",
            ("stashUnstashesUnwrappedTimerMessageTest",),
            violates=("stashedTimerNotWrapped", "deliverNext"),
        ),
        Mutant(
            "BugRefireSingleTask",
            (
                ('pure val MODE: Mode = "Fixed"', 'pure val MODE: Mode = "BugRefireSingleTask"'),
                (
                    '.then(fireTimer("T"))\n      .then(fireTimer("T"))\n      .fail()',
                    '.then(fireTimer("T"))\n      .then(fireTimer("T"))',
                ),
            ),
            ("singleTaskCannotFireAgainWhileQueuedTest",),
            violates=("singleTaskEnqueuedAtMostOnce", "fireTimer"),
        ),
        broken(
            "BugLoseTimeoutMarker",
            ("nonInfluencingTimerKeepsDeadlineTest", "discardedNonInfluencingTimerKeepsDeadlineTest"),
            ("timerEnvelopePreservesTimeoutMarker", "fireTimer"),
        ),
        # A restart that drops the stash instead of putting it back
        # (Stash.scala:88-90). The new incarnation has nothing to receive, so
        # the copy leaves out the delivery after the restart.
        Mutant(
            "RestartDropsStash",
            (
                (
                    "      timers: NO_TIMERS,\n      stashed: 0,\n",
                    "      timers: NO_TIMERS,\n      held: w.held.slice(w.stashed, w.held.length()),\n      stashed: 0,\n",
                ),
                (".then(triggerRestart)\n      .then(deliverNext)", ".then(triggerRestart)"),
            ),
            ("restartUnstashesStashedTimerMessageTest",),
        ),
    ),
)
