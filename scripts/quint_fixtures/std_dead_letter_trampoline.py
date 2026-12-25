# SPDX-License-Identifier: Apache-2.0
"""`SenderThreadTrampoline` flat / nested / panicking run traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(entry: object) -> int:
    return int(entry["#bigint"])


def observed_state(_field: str, state: dict) -> dict:
    return {
        "events": [number(entry) for entry in state["events"]],
        "dropped": sorted(number(entry) for entry in state["dropped"]["#set"]),
        "panics": number(state["panics"]),
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/interface/std_dead_letter_trampoline_contract.qnt",
    out="crates/actor/adaptor-std/tests/std_dead_letter_trampoline_traces.json",
    runs=(
        "nestedRunsAreFlattenedTest",
        "panicDropsQueuedAndRecoversTest",
        "droppedJobRunsAgainFromDropTest",
        "nestedRunsInlineViolatesInvariantTest",
        "stuckAfterPanicViolatesInvariantTest",
        "dropInsideBorrowViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
