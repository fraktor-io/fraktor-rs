# SPDX-License-Identifier: Apache-2.0
"""Per-stage OS shutdown handler setup traces (#553)."""

from __future__ import annotations

from quint_fixtures import Fixture


def stage(value: dict) -> dict:
    return {"registered": value["reported"], "attempts": int(value["attempts"]["#bigint"])}


def observed_state(_field: str, state: dict) -> dict:
    return {
        "atexit": stage(state["atexit"]),
        "interrupt": stage(state["interrupt"]),
        "racerRegistered": state["racerReported"],
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/shutdown_handler_setup.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/shutdown_handler_setup_traces.json",
    runs=(
        "retryFailedAtexitTest",
        "retryFailedInterruptTest",
        "racingCallerDoesNotRegisterTest",
        "retryUnwoundRegistrationTest",
        "cacheFailureViolatesInvariantTest",
        "repeatSuccessViolatesInvariantTest",
        "racerRegistersViolatesInvariantTest",
        "unwindStaysInFlightViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
