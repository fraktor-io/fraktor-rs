# SPDX-License-Identifier: Apache-2.0
"""Per-operator witnesses and defect traces for stream supervision and recovery."""

from quint_fixtures import Fixture, project_stream_value


def observable(field: str, value: object) -> object:
    state = project_stream_value(field, value)
    return {key: item for key, item in state.items() if key not in ("gateArmed", "stoppedAt")}


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/supervision_recovery.qnt",
    out="crates/fraktor-stream-kernel/tests/supervision_recovery_traces.json",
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
)
