# SPDX-License-Identifier: Apache-2.0
"""Per-thread context id, thread-local random state and std lock traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> int:
    return int(entry["#bigint"])


def observed_state(_field: str, state: dict) -> dict:
    return {
        "contexts": [number(entry) for entry in state["contexts"]],
        "draws": state["draws"]["tag"],
        "sections": number(state["sections"]),
        "lastTry": state["lastTry"]["tag"],
        "held": state["held"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_thread_context_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_thread_context_traces.json",
    runs=(
        "contextIsStablePerThreadTest",
        "threadLocalDrawsVaryTest",
        "reentrantTryIsRefusedTest",
        "heldLockRefusesOtherThreadTest",
        "panicLeavesLockUsableTest",
        "sharedContextIdViolatesInvariantTest",
        "frozenRandomStateViolatesInvariantTest",
        "tryIgnoresHolderViolatesInvariantTest",
        "reentrantTryAcquiresViolatesInvariantTest",
        "poisonRefusesViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
