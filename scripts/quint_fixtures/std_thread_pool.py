# SPDX-License-Identifier: Apache-2.0
"""`ThreadPoolExecutor` and `StdThreadFactory` execute / shutdown / panic traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> int:
    return int(entry["#bigint"])


def numbers(entry: dict) -> list[int]:
    return sorted(number(item) for item in entry["#set"])


def observed_state(_field: str, state: dict) -> dict:
    ran_on = sorted(state["ranOn"]["#map"], key=lambda pair: number(pair[0]))
    return {
        "running": number(state["running"]),
        "ranOn": [number(value) for _, value in ran_on],
        "done": numbers(state["done"]),
        "rejected": numbers(state["rejected"]),
        "factoryNames": numbers(state["factoryNames"]),
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_thread_pool.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_thread_pool_traces.json",
    runs=(
        "tasksRunInOrderOnOneThreadTest",
        "panicReplacesThreadTest",
        "shutdownDrainsQueuedTasksTest",
        "dropDrainsQueuedTasksTest",
        "reentrantExecuteQueuesTaskTest",
        "factoryNamesThreadsFromOneTest",
        "dropQueuedOnShutdownViolatesInvariantTest",
        "acceptAfterShutdownViolatesInvariantTest",
        "noReplacementAfterPanicViolatesInvariantTest",
        "reentrantExecuteBlocksViolatesInvariantTest",
        "factoryCountsFromZeroViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
