"""The fixture of crates/fraktor-actor-typed/specs/pipe_poller.qnt.

Every positive run of the spec. Each mutant starts the spec as one of the
broken pollers its `bug*Test` runs check, and keeps the run in which the broken
poller changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

RUNS = (
    "wakeHandsOverOneRunTest",
    "wakeDuringPollHandsOverAnotherRunTest",
    "stopReleasesAnIdleFutureTest",
    "stopBeforeTheRunReleasesTheFutureTest",
    "stopDuringPollReleasesAtThePollEndTest",
    "droppedRunReleasesTheFutureTest",
)


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def broken(bug: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run as the broken poller `bug` instead of `Fixed`."""
    return Mutant(bug, (('pure val BUG: str = "Fixed"', f'pure val BUG: str = "{bug}"'),), (run,), violates=violates)


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/pipe_poller.qnt",
    out="crates/fraktor-actor-typed/tests/pipe_poller_traces.json",
    runs=RUNS,
    fields=("st", "runs", "polls", "released", "sent"),
    project=project,
    mutants=(
        broken("BugWakeHandsOverTwice", "wakeHandsOverOneRunTest", ("atMostOneRunOutstanding", "wake")),
        broken(
            "BugLoseWakeDuringPoll", "wakeDuringPollHandsOverAnotherRunTest", ("noWakeIsLost", "runWokenDuringPoll")
        ),
        broken("BugStopKeepsIdleFuture", "stopReleasesAnIdleFutureTest", ("doneReleasesTheFuture", "stop")),
        broken("BugDoneRunPolls", "stopBeforeTheRunReleasesTheFutureTest", ("doneIsNeverPolled", "runReady")),
    ),
)
