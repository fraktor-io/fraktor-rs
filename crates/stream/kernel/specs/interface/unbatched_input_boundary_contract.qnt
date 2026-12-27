// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Observe sender notifications before a cancellation on another port.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:60-61, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:457-508, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:561-570, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:1267-1274, stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:134-137
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:242-265
// Differences: none.
module unbatched_input_boundary_contract {
  // fraktor-added: A finite request covers several consecutive pushes.
  pure val MAX_DEMAND = 4
  // fraktor-added: Limit the explored burst, without changing the sender's flush threshold.
  pure val MAX_BUF = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:561-570
  type DeliveryMode = Batched | Unbatched
  // fraktor-added: Order of the last push relative to cancellation on the opposite port.
  type SignalOrder = NoneSeen | ElemBeforeCancel | CancelBeforeElem
  // fraktor-added: Count wire messages separately from delivered elements.
  type State = {
    mode: DeliveryMode, demand: int, buffered: int, singleSends: int, batchSends: int,
    delivered: int, cancelOrder: SignalOrder, completed: bool
  }
  // fraktor-added: Replay begins with the subscriber's mode.
  type Action = Init({ mode: DeliveryMode }) | PushElem | Flush | CrossPortCancel | Complete | Idle
    | BugUnbatchedBuffersElement | BugUnbatchedEmitsBatch | BugUnbatchedReordersCancelAheadOfElem
  // fraktor-added: Sender and wire observations.
  var state: State
  // fraktor-added: The most recent interaction.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:487-508
  pure def drained(s: State): State = {
    ...s, buffered: 0, delivered: s.delivered + s.buffered,
    singleSends: s.singleSends + (if (s.buffered == 1) 1 else 0),
    batchSends: s.batchSends + (if (s.buffered > 1) 1 else 0)
  }

  // fraktor-added: The subscriber has already requested MAX_DEMAND.
  action start(m: DeliveryMode): bool = all {
    state' = { mode: m, demand: MAX_DEMAND, buffered: 0, singleSends: 0, batchSends: 0,
               delivered: 0, cancelOrder: NoneSeen, completed: false },
    lastAction' = Init({ mode: m })
  }
  // fraktor-added: Exercise both subscribers.
  action init: bool = any { start(Batched), start(Unbatched) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:457-484
  action pushElem = all {
    not(state.completed), state.demand > 0, state.buffered < MAX_BUF,
    state' = if (state.mode == Unbatched)
      { ...state, demand: state.demand - 1, singleSends: state.singleSends + 1, delivered: state.delivered + 1 }
      else { ...state, demand: state.demand - 1, buffered: state.buffered + 1 },
    lastAction' = PushElem
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:487-508
  action flush = all { not(state.completed), state' = drained(state), lastAction' = Flush }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:242-265
  action crossPortCancel = all {
    lastAction == PushElem, state.cancelOrder == NoneSeen,
    state' = { ...state, cancelOrder: if (state.buffered == 0) ElemBeforeCancel else CancelBeforeElem },
    lastAction' = CrossPortCancel
  }
  // fraktor-added: Observe the final flush followed by completion.
  action complete = all {
    not(state.completed), state' = { ...drained(state), completed: true }, lastAction' = Complete
  }
  // fraktor-added: These faulty transitions are only reachable from negative tests.
  action bugBuffers = all {
    state' = { ...state, buffered: 1, demand: state.demand - 1 },
    lastAction' = BugUnbatchedBuffersElement
  }
  // fraktor-added: One element sent as a batch.
  action bugBatch = all {
    state' = { ...state, batchSends: 1, delivered: 1, demand: state.demand - 1 },
    lastAction' = BugUnbatchedEmitsBatch
  }
  // fraktor-added: Another port overtakes the previous push.
  action bugOrder = all {
    state' = { ...state, cancelOrder: CancelBeforeElem },
    lastAction' = BugUnbatchedReordersCancelAheadOfElem
  }

  // fraktor-added: Stop issuing signals after completion.
  action step: bool = any {
    pushElem, flush, crossPortCancel, complete,
    all { state.completed, state' = state, lastAction' = Idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:457-461
  val unbatchedNeverBuffers = (state.mode == Unbatched) implies
    (state.buffered == 0 and state.batchSends == 0 and state.singleSends == MAX_DEMAND - state.demand)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:1271-1274
  val unbatchedPreservesElemBeforeCancel = (state.mode == Unbatched) implies (state.cancelOrder != CancelBeforeElem)
  // fraktor-added: A batched push remains pending until a flush or completion.
  val batchedBuffersUntilFlush = (state.mode == Batched and lastAction == PushElem) implies (state.buffered > 0)
  // fraktor-added: Every requested slot is available, pending or delivered.
  val invariant: bool = and {
    unbatchedNeverBuffers, unbatchedPreservesElemBeforeCancel, batchedBuffersUntilFlush,
    state.demand + state.buffered + state.delivered == MAX_DEMAND,
    state.completed implies (state.buffered == 0)
  }

  // fraktor-added: Two pushes yield two single notifications.
  run unbatchedSendsEveryElementImmediatelyTest = start(Unbatched).then(pushElem).then(pushElem)
    .expect(state.singleSends == 2 and invariant)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:242-265
  run unbatchedDeliversElementBeforeSameTurnCancelTest = start(Unbatched).then(pushElem).then(crossPortCancel)
    .expect(state.cancelOrder == ElemBeforeCancel and invariant)
  // fraktor-added: A flush combines a burst.
  run batchedAccumulatesUntilFlushTest = start(Batched).then(pushElem).then(pushElem)
    .expect(state.buffered == 2 and state.delivered == 0).then(flush)
    .expect(state.batchSends == 1 and invariant)
  // fraktor-added: A single buffered element stays a single notification.
  run batchedSingleElementFlushesAsSingleTest = start(Batched).then(pushElem).then(flush)
    .expect(state.singleSends == 1 and invariant)
  // fraktor-added: Completion cannot duplicate a single notification.
  run unbatchedCompleteWithEmptyBufferTest = start(Unbatched).then(pushElem).then(complete)
    .expect(state.completed and state.singleSends == 1 and invariant)
  // fraktor-added: Reject delayed delivery.
  run bugUnbatchedBuffersElementTest = start(Unbatched).then(bugBuffers).expect(not(unbatchedNeverBuffers))
  // fraktor-added: Reject a batch envelope for an immediate push.
  run bugUnbatchedEmitsBatchTest = start(Unbatched).then(bugBatch).expect(not(unbatchedNeverBuffers))
  // fraktor-added: Reject cancellation overtaking a push.
  run bugUnbatchedReordersCancelAheadOfElemTest = start(Unbatched).then(pushElem).then(bugOrder)
    .expect(not(unbatchedPreservesElemBeforeCancel))
}
