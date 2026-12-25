# SPDX-License-Identifier: Apache-2.0
"""Tokio runtime clock read / advance / drop / foreign-context traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    reading = state["reading"]
    tag = reading["tag"]
    elapsed_ms = int(reading["value"]["#bigint"]) * 1000 if tag == "Elapsed" else None
    return {"outcome": tag, "elapsedMs": elapsed_ms}


FIXTURE = Fixture(
    spec="crates/actor/adaptor-tokio/specs/interface/tokio_clock_contract.qnt",
    out="crates/actor/adaptor-tokio/tests/tokio_clock_traces.json",
    runs=(
        "pausedClockMovesOnlyWithAdvanceTest",
        "epochIsTheCreationInstantTest",
        "inFlightSleepMovesTheClockTest",
        "readableAfterRuntimeDropTest",
        "readInsideOtherRuntimeTest",
        "stdClockViolatesInvariantTest",
        "needsLiveRuntimeViolatesInvariantTest",
        "ambientClockViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
