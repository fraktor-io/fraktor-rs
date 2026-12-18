# SPDX-License-Identifier: Apache-2.0
"""`ThreadPoolExecutorFactory` new / create / create_pinned / create_with_settings traces (#1212)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    return {
        "threads": int(state["threads"]["#bigint"]),
        "pools": int(state["pools"]["#bigint"]),
        "capacity": int(state["capacity"]["#bigint"]),
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_thread_pool_factory.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_thread_pool_factory_traces.json",
    runs=(
        "aFactoryMakesPoolsOfItsThreadsTest",
        "aPinnedPoolHasOneThreadTest",
        "aFixedPoolSizeSetsThePoolTest",
        "theBlockingIoFactoryHasSixteenThreadsTest",
        "threadsOffByOneViolatesInvariantTest",
        "blockingIoEightViolatesInvariantTest",
        "createOneThreadViolatesInvariantTest",
        "pinnedKeepsThreadsViolatesInvariantTest",
        "settingsIgnoredViolatesInvariantTest",
        "emptySettingsPinnedViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
