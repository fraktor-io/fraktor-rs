# SPDX-License-Identifier: Apache-2.0
"""Replay the ordering view of ActorFlow on the typed graph."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIRST = ".then(flow::emitSlot1)\n      .then(flow::emitSlot2)"

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/stream_typed_actor_flow_ordering_contract.qnt",
    out="crates/stream-typed/kernel/tests/stream_typed_actor_flow_ordering_traces.json",
    runs=("thirdEmissionAfterSlotReuseTest",),
    fields=(
        "parallelism",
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
    ),
    mutants=(Mutant(name="omit_first", edits=((FIRST, FIRST.replace("emitSlot1", "bugOmitFirstEmittedId")),)),),
    project=project_stream_value,
)
