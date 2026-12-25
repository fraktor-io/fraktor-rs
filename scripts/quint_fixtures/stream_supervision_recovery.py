# SPDX-License-Identifier: Apache-2.0
"""Per-operator witnesses and defect traces for stream supervision and recovery."""

from quint_fixtures import Fixture, Mutant, project_stream_value


def observable(field: str, value: object) -> object:
    state = project_stream_value(field, value)
    return {key: item for key, item in state.items() if key not in ("gateArmed", "stoppedAt")}


def mutant(name: str, action: str, term: str) -> Mutant:
    step = "  action step = any {"
    return Mutant(
        name=name, edits=((step, f"{step}\n    {action},"),), runs=(f"{action}Test",), violates=(term, action)
    )


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/supervision_recovery_contract.qnt",
    out="crates/stream/kernel/tests/supervision_recovery_traces.json",
    project=observable,
    fields=("st",),
    runs=(
        "supervisionDirectivesLifecycleTest",
        "resumeTest",
        "restartTest",
        "continueTest",
        "recoverTest",
        "recoverWithBoundedRetriesTest",
        "onErrorCompleteTest",
        "mapErrorFailureTest",
        "wireTapTest",
        "bugEmitAfterStopTest",
        "bugResumeResetsAccTest",
        "bugRestartKeepsDirtyAccTest",
        "bugRecoverWithExceedsBudgetTest",
        "bugWireTapFailsStageTest",
        "bugMapErrorWithoutFailureTest",
    ),
    mutants=(
        mutant("emit_after_stop", "bugEmitAfterStop", "stopTerminatesWithFailure"),
        mutant("resume_resets_acc", "bugResumeResetsAcc", "resumePreservesAccState"),
        mutant("restart_keeps_dirty_acc", "bugRestartKeepsDirtyAcc", "restartResetsAccState"),
        mutant("exceeds_budget", "bugRecoverWithExceedsBudget", "recoverWithRespectsMaxRetries"),
        mutant("wire_tap_fails_stage", "bugWireTapFailsStage", "wireTapErrorNeverFailsStage"),
        mutant("map_without_failure", "bugMapErrorWithoutFailure", "errorMappedOnlyWhenFailed"),
    ),
)
