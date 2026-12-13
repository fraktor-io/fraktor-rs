# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/throttle_token_bucket.qnt` (#1893)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/throttle_token_bucket.qnt",
    out="crates/fraktor-stream-kernel/tests/throttle_token_bucket_traces.json",
    runs=("shapingDelayAndUpstreamFinishTest", "enforcingFailOnDeficitTest"),
    fields=(
        "mode",
        "tokens",
        "timerActive",
        "hasDelayedElem",
        "upstreamClosed",
        "stageFailed",
        "stageCompleted",
        "emittedCount",
    ),
    mutants=(
        Mutant(
            name="enforcing_delays",
            edits=(
                (
                    "    timerActive' = (mode == 0),\n    hasDelayedElem' = (mode == 0),\n    upstreamClosed' = upstreamClosed,\n    stageFailed' = (mode == 1),",
                    "    timerActive' = true,\n    hasDelayedElem' = true,\n    upstreamClosed' = upstreamClosed,\n    stageFailed' = false,",
                ),
            ),
            runs=("enforcingFailOnDeficitTest",),
            violates=("enforcingFailsOnDeficit", "pushOverBudget"),
        ),
    ),
    project=project,
)
