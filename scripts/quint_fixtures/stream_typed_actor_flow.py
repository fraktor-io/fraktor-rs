# SPDX-License-Identifier: Apache-2.0
"""ActorFlow lifecycle and partitioned ordering witnesses from Pekko v2.0.0."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/stream_typed_actor_flow.qnt",
    out="crates/fraktor-stream-typed/tests/stream_typed_actor_flow_traces.json",
    runs=(
        "askOrderedAndCompleteTest",
        "slot2FirstCallbackExitNoDeadlockTest",
        "askSingleEmissionRecordedTest",
        "partitionedOrderedWaitsForHeadTest",
        "partitionedUnorderedDifferentPartitionTest",
        "askResumeSupervisionContinuesTest",
        "askStatusErrorAndTimeoutTest",
        "askTimeoutFailsAndDropsInFlightTest",
        "askTargetTerminationAndCancelDropTest",
        "targetTerminationAfterUpstreamCompleteDrainsTest",
        "askDownstreamCancelDropTest",
    ),
    fields=(
        "parallelism",
        "orderingMode",
        "supervisionMode",
        "nextReqId",
        "s1Id",
        "s2Id",
        "s1State",
        "s2State",
        "streamState",
        "upstreamClosed",
        "emittedCount",
        "firstEmittedId",
        "firstEmittedCtx",
        "secondEmittedId",
        "secondEmittedCtx",
        "thirdEmittedId",
        "thirdEmittedCtx",
        "lastErrorKind",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugExceedParallelismTest",
                "bugEmitAfterCancelOrStopTest",
                "bugIgnoreTargetTerminationTest",
                "bugSwapContextOrPartitionOrderTest",
                "bugOmitFirstEmittedIdTest",
                "bugReentrantDoubleCompleteTest",
            ),
        ),
    ),
    project=project_stream_value,
)
