# SPDX-License-Identifier: Apache-2.0
"""Independent cancellation, callback and completion traces including defect witnesses."""

from quint_fixtures import Fixture, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/cancellation_lifecycle_contract.qnt",
    out="crates/stream/kernel/tests/cancellation_lifecycle_traces.json",
    project=project_stream_value,
    runs=(
        "immediatePropagateFailureTest",
        "afterDelaySuppressedByCompleteTest",
        "afterDelayExpiresTest",
        "doOnFirstRestartTest",
        "doOnCancelNormalTest",
        "doOnCancelFailureTest",
        "onCompleteOnceTest",
        "onCompleteFailureTest",
        "bugPropagateFailureCompletesOnErrorTest",
        "bugDelayOverridesTerminalTest",
        "bugDoOnCancelMisclassifiesFailureTest",
        "bugDoOnFirstFiresTwiceWithoutRestartTest",
        "bugOnCompleteFiresTwiceTest",
    ),
    fields=(
        "operatorId",
        "effectiveStrategy",
        "useAfterDelay",
        "cancelCause",
        "delayPending",
        "upstreamCancelSent",
        "outcome",
        "doOnCancelCalls",
        "doOnCancelNormal",
        "doOnFirstCalls",
        "doOnFirstRestarts",
        "elementsSeen",
        "onCompleteCalls",
    ),
)
