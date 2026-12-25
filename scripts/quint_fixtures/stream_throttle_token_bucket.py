# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/throttle_token_bucket_contract.qnt` (#1893)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/throttle_token_bucket_contract.qnt",
    out="crates/stream/kernel/tests/throttle_token_bucket_traces.json",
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
