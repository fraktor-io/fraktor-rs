# SPDX-License-Identifier: Apache-2.0
"""`ChannelBoundary` and `CondvarSignal` post / poll / close / wake traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> int:
    return int(entry["#bigint"])


def tag(entry: dict) -> str:
    """A sum type value as `Tag` or `Tag(n)`."""
    value = entry["value"]
    if isinstance(value, dict) and "#bigint" in value:
        return f"{entry['tag']}({number(value)})"
    return entry["tag"]


def observed_state(_field: str, state: dict) -> dict:
    return {
        "hasPending": number(state["pending"]) > 0,
        "poller": tag(state["poller"]),
        "sleeper": tag(state["sleeper"]),
        "wakes": number(state["wakes"]),
        "dropped": sorted(number(entry) for entry in state["dropped"]["#set"]),
        "lastPolled": number(state["lastPolled"]),
        "reentry": tag(state["reentry"]),
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_boundary_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_boundary_traces.json",
    runs=(
        "postThenPollKeepsOrderTest",
        "waitingPollerTakesPostTest",
        "notifyBeforeSleepIsKeptTest",
        "eachWaitTakesItsOwnNotifyTest",
        "postWakesSleeperTest",
        "closeKeepsQueuedValuesTest",
        "postToClosedEmptyBoundaryIsDroppedTest",
        "reentrantDropOnClosedPostTest",
        "countClosedPostViolatesInvariantTest",
        "loseEarlyNotifyViolatesInvariantTest",
        "closeDropsQueuedViolatesInvariantTest",
        "dropInsideLockViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
