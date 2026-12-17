# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt (#2468).

Integers as numbers; the status and the handled messages and signals as strings.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_pipe_to_self_traces.json",
    runs=(
        "readySuccessTest",
        "readyFailureTest",
        "laterCompletionTest",
        "mapFailureRestartsTest",
        "readyMapFailureRestartsTest",
        "reentrantWakeIsKeptTest",
        "resultBehindStopIsDeadLetteredTest",
        "resultAfterStopIsDeadLetteredTest",
        "duplicateWakesHandOneRunOverTest",
        "systemStopReleasesThePendingFutureTest",
        "aFuturePipedAfterTheStopIsReleasedWhereItIsPipedTest",
        "aStopReleasesThePendingFutureWhenThePollersNameWasTakenTest",
        "droppedSourceReleasesFutureTest",
        "droppedScheduledRunReleasesFutureTest",
    ),
    fields=("status", "starts", "handled", "signals", "polls", "live", "mapRuns", "deadLettered"),
    project=project,
    mutants=(
        # A wake while the future is polled is lost: `pendingPollEndStep` keeps
        # `next: Scheduled` but drops `again` to `false`, so the runtime never
        # hands over the second run and the result never reaches the actor.
        Mutant(
            "loses_wake_during_poll",
            (
                (
                    "    if (state == Notified) { next: Scheduled, again: true, release: false }",
                    "    if (state == Notified) { next: Scheduled, again: false, release: false }",
                ),
            ),
            runs=("reentrantWakeIsKeptTest",),
            violates=("wakeDuringPollIsKept", "init"),
        ),
        # The function runs where the future completes, as a callback on the
        # completing thread, instead of in the actor: it runs for a result
        # the stopped actor never handles.
        Mutant(
            "maps_outside_the_actor",
            (("    val runs = reaches", "    val runs = true"),),
            runs=("resultBehindStopIsDeadLetteredTest",),
            violates=("everyResultRunsOrIsDeadLettered", "stopSystemBehindStop"),
        ),
        # The poller keeps the future after it sent the result, so the
        # future and the poller's waker keep each other alive.
        Mutant(
            "keeps_the_done_future",
            (("      live' = 0,", "      live' = 1,"),),
            runs=("readySuccessTest",),
            violates=("onlyPendingFutureIsKept", "pipeReady"),
        ),
        # A poller without state hands a run over on every wake, and every run
        # polls: two wakes before a run poll the future twice.
        Mutant(
            "polls_on_every_wake",
            (
                (
                    "    else if (state == Scheduled) { next: Scheduled, schedule: false }",
                    "    else if (state == Scheduled) { next: Scheduled, schedule: true }",
                ),
                (
                    "    if (state == Scheduled) { next: Polling, poll: true }",
                    "    if (state != Done) { next: Polling, poll: true }",
                ),
            ),
            runs=("duplicateWakesHandOneRunOverTest",),
            violates=("onlyIdleSchedulesOnWake", "init"),
        ),
        # A system stop leaves the pending future to the waker its source
        # keeps, so the future is released, if ever, by a later wake on the
        # waker's stack.
        Mutant(
            "keeps_the_future_at_system_stop",
            (
                (
                    "    if (state == Idle or state == Scheduled) { next: Done, release: true }",
                    "    if (state == Idle or state == Scheduled) { next: Done, release: false }",
                ),
            ),
            runs=("systemStopReleasesThePendingFutureTest",),
            violates=("aSystemStopReleases", "init"),
        ),
        # A system whose poller's name another actor took first has no poller
        # of its own, so its stop releases nothing, and a later wake drops the
        # future on the waker's stack.
        Mutant(
            "releases_only_with_the_pollers_name",
            (("    val releases = stopped.release", "    val releases = stopped.release and not(nameTaken)"),),
            runs=("aStopReleasesThePendingFutureWhenThePollersNameWasTakenTest",),
            violates=("stopLeavesNoPendingFuture", "stopSystem"),
        ),
        # A failure of the function escapes supervision and is handled as a
        # result instead of restarting the actor.
        Mutant(
            "map_failure_skips_supervision",
            (("    val fails = reaches and outcome == MapFails", "    val fails = false"),),
            runs=("mapFailureRestartsTest",),
            violates=("restartsOnEveryMapFailure", "pipeReady"),
        ),
        # Dropping an unexecuted scheduled run does not release the future.
        Mutant(
            "keeps_the_future_when_a_scheduled_run_is_dropped",
            (
                (
                    "    if (state == Scheduled) { next: Done, release: true }",
                    "    if (state == Scheduled) { next: Done, release: false }",
                ),
            ),
            runs=("droppedScheduledRunReleasesFutureTest",),
            violates=("aDroppedRunReleases", "init"),
        ),
    ),
)
