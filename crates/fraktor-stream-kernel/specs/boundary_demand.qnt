// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of island boundary demand, batching input buffer,
// and saturating output demand (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:153-325,426-607
//   - stream/src/main/scala/org/apache/pekko/stream/ActorMaterializer.scala:259-265
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala:56-64
//   - stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala:30-85
module boundary_demand {
  // Power-of-two buffer size (4) with requestBatchSize = max(1, 4 / 2) = 2.
  pure val BUF_SIZE: int = 4
  pure val BATCH_SIZE: int = 2
  // Finite abstraction of Long.MaxValue saturation ceiling (ActorGraphInterpreter.scala:589-592).
  // Note: onNext (ActorGraphInterpreter.scala:458) always decrements downstreamDemand by 1.
  pure val MAX_DEMAND: int = 10

  // BatchingActorInputBoundary state
  var inSubscribed: bool
  var inBufCount: int
  var inBatchRemaining: int
  var inTotalRequested: int
  var inTotalReceived: int
  var inUpstreamCompleted: bool
  var inDownstreamCancelled: bool

  // ActorOutputBoundary state
  var outDemand: int
  var outSaturated: bool
  var outDelivered: int
  var outTotalRequested: int
  var outDownstreamCancelled: bool
  var outUpstreamCompleted: bool
  var outFailed: bool

  // Violation trackers for negative-control runs
  var deliveredWithoutDemand: bool
  var deliveredAfterCancel: bool

  action init: bool = all {
    inSubscribed' = false,
    inBufCount' = 0,
    inBatchRemaining' = BATCH_SIZE,
    inTotalRequested' = 0,
    inTotalReceived' = 0,
    inUpstreamCompleted' = false,
    inDownstreamCancelled' = false,
    outDemand' = 0,
    outSaturated' = false,
    outDelivered' = 0,
    outTotalRequested' = 0,
    outDownstreamCancelled' = false,
    outUpstreamCompleted' = false,
    outFailed' = false,
    deliveredWithoutDemand' = false,
    deliveredAfterCancel' = false,
  }

  // ActorGraphInterpreter.scala:295-299 — initial prefetch requests BUF_SIZE elements.
  action inReceiveSubscribe: bool = all {
    not(inSubscribed),
    not(inDownstreamCancelled),
    not(inUpstreamCompleted),
    inSubscribed' = true,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = BUF_SIZE,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:241-248 — enqueue incoming element within requested budget.
  action inReceiveNext: bool = all {
    inSubscribed,
    not(inUpstreamCompleted),
    not(inDownstreamCancelled),
    inTotalReceived < inTotalRequested,
    inBufCount < BUF_SIZE,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount + 1,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived + 1,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:209-223 — dequeue element; replenish BATCH_SIZE when batchRemaining hits 0.
  action inDequeueToStage: bool = all {
    inBufCount > 0,
    not(inDownstreamCancelled),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount - 1,
    inBatchRemaining' = if (inBatchRemaining == 1 and not(inUpstreamCompleted)) BATCH_SIZE else inBatchRemaining - 1,
    inTotalRequested' = if (inBatchRemaining == 1 and not(inUpstreamCompleted)) inTotalRequested + BATCH_SIZE else inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:279-283 — upstream completes input boundary.
  action inCompleteUpstream: bool = all {
    inSubscribed,
    not(inUpstreamCompleted),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = true,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:231-238 — downstream cancels input boundary and clears buffer.
  action inCancelDownstream: bool = all {
    not(inDownstreamCancelled),
    inSubscribed' = inSubscribed,
    inBufCount' = 0,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = true,
    inDownstreamCancelled' = true,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:588-593 — requestMore(n >= 1) with saturating addition at MAX_DEMAND.
  action outRequestPositive(n: int): bool = all {
    n >= 1,
    not(outDownstreamCancelled),
    not(outUpstreamCompleted),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = if (outDemand + n >= MAX_DEMAND) MAX_DEMAND else outDemand + n,
    outSaturated' = (outSaturated or (outDemand + n >= MAX_DEMAND)),
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested + n,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:585-587 — requestMore(n < 1) cancels upstream and fails downstream.
  action outRequestNonPositive: bool = all {
    not(outDownstreamCancelled),
    not(outUpstreamCompleted),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = true,
    outUpstreamCompleted' = true,
    outFailed' = true,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:457-461 — deliver element to downstream subscriber when demand > 0;
  // always decrements downstreamDemand by 1 (no saturation exception on onNext).
  action outDeliverNext: bool = all {
    not(outDownstreamCancelled),
    not(outUpstreamCompleted),
    outDemand > 0,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand - 1,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered + 1,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = (deliveredWithoutDemand or outDemand <= 0),
    deliveredAfterCancel' = (deliveredAfterCancel or outDownstreamCancelled),
  }

  // ActorGraphInterpreter.scala:517-525 — upstream completes output boundary.
  action outCompleteUpstream: bool = all {
    not(outDownstreamCancelled),
    not(outUpstreamCompleted),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = true,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // ActorGraphInterpreter.scala:596-603 — downstream cancels output boundary.
  action outCancelDownstream: bool = all {
    not(outDownstreamCancelled),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = true,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action idle: bool = all {
    inDownstreamCancelled,
    outDownstreamCancelled,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action outRequestAny: bool = {
    nondet n = Set(1, 2, 6).oneOf()
    outRequestPositive(n)
  }

  action step = any {
    inReceiveSubscribe,
    inReceiveNext,
    inDequeueToStage,
    inCompleteUpstream,
    inCancelDownstream,
    outRequestAny,
    outRequestNonPositive,
    outDeliverNext,
    outCompleteUpstream,
    outCancelDownstream,
    idle,
  }

  // --- Leaf invariants ---

  val inputBufferNeverOverruns: bool = 0 <= inBufCount and inBufCount <= BUF_SIZE

  val inputRequestedMatchesBufferBudget: bool =
    inSubscribed implies (inTotalRequested - inTotalReceived + inBufCount <= BUF_SIZE)

  val outputNoDeliveryWithoutDemand: bool =
    not(deliveredWithoutDemand) and outDelivered <= outTotalRequested

  val outputDemandWithinBounds: bool = 0 <= outDemand and outDemand <= MAX_DEMAND

  val outputNoDeliveryAfterCancel: bool = not(deliveredAfterCancel)

  val outputNonPositiveRequestFailsAndCancels: bool =
    outFailed implies (outDownstreamCancelled and outUpstreamCompleted)

  val invariant = and {
    inputBufferNeverOverruns,
    inputRequestedMatchesBufferBudget,
    outputNoDeliveryWithoutDemand,
    outputDemandWithinBounds,
    outputNoDeliveryAfterCancel,
    outputNonPositiveRequestFailsAndCancels,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugInputBufferOverrun: bool = all {
    inSubscribed,
    inBufCount == BUF_SIZE,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount + 1,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived + 1,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action bugOverRequestBeyondBuffer: bool = all {
    inSubscribed,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested + 1,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action bugDeliverWithoutDemand: bool = all {
    outDemand == 0,
    not(outDownstreamCancelled),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered + 1,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = true,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action bugDemandOverflowWrapsNegative: bool = all {
    outDemand > 0,
    not(outDownstreamCancelled),
    not(outUpstreamCompleted),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = -1,
    outSaturated' = false,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested + 6,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  action bugDeliverAfterCancel: bool = all {
    outDownstreamCancelled,
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered + 1,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = outDownstreamCancelled,
    outUpstreamCompleted' = outUpstreamCompleted,
    outFailed' = outFailed,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = (deliveredAfterCancel or outDownstreamCancelled),
  }

  action bugNonPositiveRequestLeavesOpen: bool = all {
    not(outDownstreamCancelled),
    inSubscribed' = inSubscribed,
    inBufCount' = inBufCount,
    inBatchRemaining' = inBatchRemaining,
    inTotalRequested' = inTotalRequested,
    inTotalReceived' = inTotalReceived,
    inUpstreamCompleted' = inUpstreamCompleted,
    inDownstreamCancelled' = inDownstreamCancelled,
    outDemand' = outDemand,
    outSaturated' = outSaturated,
    outDelivered' = outDelivered,
    outTotalRequested' = outTotalRequested,
    outDownstreamCancelled' = false,
    outUpstreamCompleted' = false,
    outFailed' = true,
    deliveredWithoutDemand' = deliveredWithoutDemand,
    deliveredAfterCancel' = deliveredAfterCancel,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugDeliverWithoutDemand }

  // --- Positive witness runs ---

  run singleSourceRequestOneDeliverAndCompleteTest =
    init
      .then(outRequestPositive(1))
      .then(outDeliverNext)
      .then(outCompleteUpstream)
      .expect(and {
        invariant,
        outDelivered == 1,
        outDemand == 0,
        outUpstreamCompleted,
      })

  run inputBoundaryPrefetchAndBatchReplenishTest =
    init
      .then(inReceiveSubscribe)
      .then(inReceiveNext)
      .then(inReceiveNext)
      .then(inDequeueToStage)
      .then(inDequeueToStage)
      .then(inCompleteUpstream)
      .then(inCancelDownstream)
      .expect(and {
        invariant,
        inTotalRequested == 6,
        inBufCount == 0,
        inDownstreamCancelled,
      })

  run outputDemandSaturatesAndDecrementsOnDeliveryTest =
    init
      .then(outRequestPositive(6))
      .then(outRequestPositive(6))
      .expect(invariant and outSaturated and outDemand == MAX_DEMAND)
      .then(outDeliverNext)
      .then(outCancelDownstream)
      .expect(and {
        invariant,
        outSaturated,
        outDemand == MAX_DEMAND - 1,
        outDelivered == 1,
      })

  run nonPositiveRequestCancelsAndFailsTest =
    init
      .then(outRequestNonPositive)
      .then(inCancelDownstream)
      .then(idle)
      .expect(and {
        invariant,
        outFailed,
        outDownstreamCancelled,
        outUpstreamCompleted,
      })

  // --- Negative-control runs ---

  run bugInputBufferOverrunTest =
    init
      .then(inReceiveSubscribe)
      .then(inReceiveNext)
      .then(inReceiveNext)
      .then(inReceiveNext)
      .then(inReceiveNext)
      .then(bugInputBufferOverrun)
      .expect(not(inputBufferNeverOverruns) and not(invariant))

  run bugOverRequestBeyondBufferTest =
    init
      .then(inReceiveSubscribe)
      .then(bugOverRequestBeyondBuffer)
      .expect(not(inputRequestedMatchesBufferBudget) and not(invariant))

  run bugDeliverWithoutDemandTest =
    init
      .then(bugDeliverWithoutDemand)
      .expect(not(outputNoDeliveryWithoutDemand) and not(invariant))

  run bugDemandOverflowWrapsNegativeTest =
    init
      .then(outRequestPositive(6))
      .then(bugDemandOverflowWrapsNegative)
      .expect(not(outputDemandWithinBounds) and not(invariant))

  run bugDeliverAfterCancelTest =
    init
      .then(outRequestPositive(1))
      .then(outCancelDownstream)
      .then(bugDeliverAfterCancel)
      .expect(not(outputNoDeliveryAfterCancel) and not(invariant))

  run bugNonPositiveRequestLeavesOpenTest =
    init
      .then(bugNonPositiveRequestLeavesOpen)
      .expect(not(outputNonPositiveRequestFailsAndCancels) and not(invariant))
}
