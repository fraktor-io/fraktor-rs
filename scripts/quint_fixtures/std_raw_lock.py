# SPDX-License-Identifier: Apache-2.0
"""The protocol of the std lock: sleep, wake and the `sleepers` mutex (#2325)."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> int:
    return int(entry["#bigint"])


def project(field: str, value: object) -> object:
    if field == "pc":
        return {str(number(thread)): pc["tag"] for thread, pc in value["#map"]}
    if field == "asleep":
        return sorted(number(thread) for thread in value["#set"])
    return number(value)


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_raw_lock.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_raw_lock_traces.json",
    runs=(
        "sleeperTakesTheLockOnReleaseTest",
        "uncontendedReleaseWakesNoOneTest",
        "wakeWaitsForTheSleeperTest",
        "releaseSkipsWakeViolatesInvariantTest",
        "markWithoutSleepersViolatesInvariantTest",
    ),
    fields=("lockState", "pc", "sleepersHolder", "asleep"),
    project=project,
)
