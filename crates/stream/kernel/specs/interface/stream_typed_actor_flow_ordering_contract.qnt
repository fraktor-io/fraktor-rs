// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Ordering and slot-reuse view of stream_typed_actor_flow.qnt for Apalache at depth 10.
//
// The third emission needs at least 9 transitions (10 when slot 1 is involved, because a
// slot 1 reply goes through enterReplyCallbackSlot1 and exitReplyCallback). The full model
// with every failure transition does not fit the Quint Verify time limit at that depth, so
// it is verified at depth 8 and this module checks the same `invariant` at depth 10 over the
// non-failure transitions: dispatch, partition queueing, replies with callback re-entry,
// stale replies, emission, upstream completion and drain.
module stream_typed_actor_flow_ordering {
  import stream_typed_actor_flow_model as flow from "./stream_typed_actor_flow_contract"

  action init: bool = flow::init

  action step: bool = {
    nondet rid = Set(1, 2, 3).oneOf()
    any {
      flow::dispatchSlot1,
      flow::dispatchSlot2,
      flow::startQueuedSlot1,
      flow::startQueuedSlot2,
      flow::enterReplyCallbackSlot1(rid),
      flow::replySlot2(rid),
      flow::deferReentrantReplySlot2(rid),
      flow::exitReplyCallback,
      flow::ignoreStaleReply(rid),
      flow::emitSlot1,
      flow::emitSlot2,
      flow::receiveUpstreamComplete,
      flow::completeAfterDrain,
      flow::idle,
    }
  }

  val invariant = flow::invariant

  action mutantStep: bool = any { step, flow::bugExceedParallelism }

  // Re-entry decoupled from emission, slot reuse for the third ask and drain, using only
  // transitions of this step.
  run thirdEmissionAfterSlotReuseTest =
    flow::initWith(2, "actor_flow", "stop")
      .then(flow::dispatchSlot1)
      .then(flow::dispatchSlot2)
      .then(flow::enterReplyCallbackSlot1(1))
      .then(flow::deferReentrantReplySlot2(2))
      .then(flow::exitReplyCallback)
      .then(flow::emitSlot1)
      .then(flow::emitSlot2)
      .then(flow::dispatchSlot1)
      .then(flow::receiveUpstreamComplete)
      .then(flow::enterReplyCallbackSlot1(3))
      .then(flow::exitReplyCallback)
      .then(flow::emitSlot1)
      .then(flow::completeAfterDrain)
      .expect(and {
        invariant,
        flow::streamState == "completed",
        flow::emittedCount == 3,
        flow::firstEmittedId == 1 and flow::secondEmittedId == 2 and flow::thirdEmittedId == 3,
      })
}
