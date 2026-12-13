# SPDX-License-Identifier: Apache-2.0
"""Named circuit breaker replay and negative controls (#2279)."""

from quint_fixtures import Mutant, actor_fixture, project_stream_value


def project(_field: str, value: dict) -> dict:
    registry = project_stream_value("registry", value)
    report = registry["last"]
    entry = dict(registry["entries"]["#map"])[report["key"]]
    snapshot = {
        "phase": entry["phase"] if entry["creations"] else "absent",
        "failures": entry["failures"],
        "returned": report["returned"],
        "notices": {field: report[field] for field in ("succeeded", "failed", "timedOut")},
        "pending": registry["pending"],
        "dropped": registry["dropped"],
    }
    if entry["creations"]:
        snapshot["settings"] = report["config"]
    if report["kind"] == "duration":
        snapshot["duration_millis"] = report["durationMillis"]
    return snapshot


FIXTURE = actor_fixture(
    "circuit_breaker_registry",
    runs=(
        "durationConversionTest",
        "sameIdSameSystemTest",
        "exceptionAllowlistTest",
        "droppedCallStillTimesOutTest",
        "lookupRecoversAfterClockInstallationTest",
        "customJudgmentTest",
        "deferredAllowedTest",
        "sharedClockResetsBothTest",
    ),
    fields=("registry",),
    project=project,
    mutants=(
        Mutant(
            "recreates_entry",
            (("if (old.creations == 0) {", "if (old.creations >= 0) {"),),
            ("sameIdSameSystemTest",),
            violates=("oneInstancePerId", "lookup"),
        ),
        Mutant(
            "counts_allowed",
            (
                (
                    'kind != "ok" and not(matchesAllowlist(errorClass(kind), config.exceptions))',
                    'kind != "ok" and (kind == "allowed" or not(matchesAllowlist(errorClass(kind), config.exceptions)))',
                ),
            ),
            ("exceptionAllowlistTest",),
            violates=("allowedDirectFailureCountsAsSuccess", "call"),
        ),
        Mutant(
            "retains_clock_failure",
            (
                (
                    "key < 2 and not(registry.firstClockInstalled)) {",
                    "key < 2 and (not(registry.firstClockInstalled) or registry.firstClockFailureRetained)) {",
                ),
                (
                    "registry' = { ...registry, last: { ...report, returned: missingClock } }",
                    "registry' = { ...registry, firstClockFailureRetained: true, last: { ...report, returned: missingClock } }",
                ),
            ),
            ("lookupRecoversAfterClockInstallationTest",),
            violates=("lookupWithClockSucceeds", "lookup"),
        ),
        Mutant(
            "ties_judgment_to_result",
            (("| CountFailure => true", '| CountFailure => kind != "ok"'),),
            ("customJudgmentTest",),
            violates=("customJudgmentApplies", "call"),
        ),
        Mutant(
            "counts_deferred_allowed",
            (
                (
                    'settled(registry, registry.pending, "deferred-allowed", DefaultJudgment)',
                    'settled(registry, registry.pending, "deferred-allowed", CountFailure)',
                ),
            ),
            ("deferredAllowedTest",),
            violates=("deferredAllowedCountsAsSuccess", "finishPending"),
        ),
        Mutant(
            "advances_only_selected_id",
            (("if (member / 2 == key / 2) afterElapsed", "if (member == key) afterElapsed"),),
            ("sharedClockResetsBothTest",),
            violates=("dueResetsRunTogether", "advanceClock"),
        ),
        Mutant(
            "raises_duration_limit",
            (("wholeMillis(nanos) <= 9223372036854", "wholeMillis(nanos) <= 9223372036855"),),
            ("durationConversionTest",),
            violates=("durationBoundaryHolds", "inspectDuration"),
        ),
    ),
)
