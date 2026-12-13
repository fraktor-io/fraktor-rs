"""The fixture of crates/fraktor-actor/specs/actor_system_lifecycle_status.qnt (#2097)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "actor_system_lifecycle_status",
    runs=(
        "nonNullContextAfterTerminationTest",
        "isTerminatedStatusTransitionTest",
        "settingsToStringRedactsUsernameTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "negative",
            (),
            (
                "nullContextOnStopBreaksInvariantTest",
                "earlyTerminatedBreaksInvariantTest",
                "statusMismatchBreaksInvariantTest",
                "wrongTerminatedPayloadBreaksInvariantTest",
                "unredactedSettingsBreaksInvariantTest",
            ),
        ),
    ),
)
