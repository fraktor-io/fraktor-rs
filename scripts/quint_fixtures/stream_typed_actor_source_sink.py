# SPDX-License-Identifier: Apache-2.0
"""Fixture for crates/stream/kernel/specs/interface/stream_typed_actor_source_sink_contract.qnt (#258)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/stream_typed_actor_source_sink_contract.qnt",
    out="crates/stream/typed/tests/stream_typed_actor_source_sink_traces.json",
    runs=(
        "actorSourceDrainAndAckTest",
        "actorSourceBackpressureSendBeforeAckFailsTest",
        "actorSourceImmediateCompletionAndRejectOverflowTest",
        "actorSourceFailAndCancelDropTest",
        "actorSourceRejectBackpressureOverflowTest",
        "actorSinkNoBackpressureAcceptsDirectlyTest",
        "actorSinkBufferedElementDefersCompletionTest",
        "actorSinkBackpressureProtocolTest",
        "actorSinkTargetTerminationTest",
        "actorSinkFailStopsBridgeTest",
    ),
    fields=(
        "sourceApiMode",
        "sourceOverflowConfig",
        "sourceState",
        "sourceBufLen",
        "sourceAwaitingAck",
        "sourceActorAlive",
        "sourceBridgeAlive",
        "sourceDroppedOnCancel",
        "sinkApiMode",
        "sinkState",
        "sinkInitSent",
        "sinkPendingElem",
        "sinkCompletionPending",
        "sinkSentElems",
        "sinkTerminalSentCount",
        "sinkTargetAlive",
        "sinkBridgeAlive",
        "sentBeforeAck",
        "reentrantDoubleSend",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugSourceLeakActorAfterCancelTest",
                "bugSinkSendBeforeInitOrAckTest",
                "bugSinkDoubleTerminalMessageTest",
                "bugSinkIgnoreTargetTerminationTest",
                "bugReentrantDoubleSendTest",
                "bugSinkLeakBridgeAfterCompleteTest",
                "bugSourceLeakBridgeAfterCancelTest",
            ),
        ),
    ),
    project=project_stream_value,
)
