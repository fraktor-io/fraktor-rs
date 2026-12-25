# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/stream_timers_timeout_contract.qnt` (#1893).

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
    spec="crates/stream/kernel/specs/interface/stream_timers_timeout_contract.qnt",
    out="crates/stream/kernel/tests/stream_timers_timeout_traces.json",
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
