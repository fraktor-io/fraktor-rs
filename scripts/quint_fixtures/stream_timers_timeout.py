# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/stream_timers_timeout.qnt` (#1893).

Only the timer generation run is replayed: the grouped-within, take-within and delay runs
wait for those operators (stage 6C).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/stream_timers_timeout.qnt",
    out="crates/fraktor-stream-kernel/tests/stream_timers_timeout_traces.json",
    runs=("timerScheduleCancelDeliverTest",),
    fields=("timerGen", "activeGen", "timerActive", "pendingMsgGen", "onTimerCalls", "injectedKeepAliveCount"),
    mutants=(
        Mutant(
            name="accept_stale",
            edits=(
                (
                    "      onTimerCalls' = if (isCurrent) onTimerCalls + 1 else onTimerCalls,",
                    "      onTimerCalls' = onTimerCalls + 1,",
                ),
            ),
        ),
    ),
    project=project,
)
