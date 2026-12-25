# SPDX-License-Identifier: Apache-2.0
"""Publisher observations from the fanout ring buffer model."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt",
    out="crates/stream/kernel/tests/fanout_publisher_traces.json",
    runs=(
        "fanoutPartialCancelAndLateSubscriberTest",
        "fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest",
        "fanoutLateSubscriberReusesFirstCursorTest",
        "fanoutLateSubscriberReusesSecondCursorTest",
        "fanoutUpstreamCompletionReleasesCaughtUpCursorTest",
        "fanoutLastSubscriberCancelShutsDownTest",
        "fanoutTimeoutWarnTest",
        "fanoutTimeoutCancelTest",
        "fanoutUpstreamFailLateSubscriberTest",
        "fanoutRequestFromOnSubscribeTest",
    ),
    fields=("expectedUsed", "subCount", "stageState", "lateSubOutcome", "timeoutEvent", "duringSubscribeDeliveries"),
    mutants=(
        Mutant(
            name="late_failure_completes",
            edits=(
                (
                    "      lateSubOutcome' = if (canRegister) lateSubOutcome else if (stageState != 0) stageState else upstreamState,",
                    "      lateSubOutcome' = if (canRegister) lateSubOutcome else 1,",
                ),
            ),
            runs=("fanoutUpstreamFailLateSubscriberTest",),
            violates=("lateSubscriberReceivesTerminalSignal", "fanoutSubscribe"),
        ),
        Mutant(
            name="reentrant_delivery",
            edits=(
                (
                    "  action fanoutSubscribeWithDemand: bool = subscribeWithDemand(0)",
                    "  action fanoutSubscribeWithDemand: bool = subscribeWithDemand(1)",
                ),
            ),
            runs=("fanoutRequestFromOnSubscribeTest",),
            violates=("callbacksAreSerialized", "fanoutSubscribeWithDemand"),
        ),
    ),
    project=project_stream_value,
)
