// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the neighbours of a graph see that has a flow made of a sink and a `Source.maybe`, and two outlets of
// the materialized value: each outlet emits the combined value once, and the two halves of the flow end
// independently of each other.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:584-588, stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:30-95
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:37-87, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:258-275
// Differences: none.
//
// The sink always asks for more. The receivers behind the outlets and behind the flow ask when a step says so.
module graph_mat_value_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:259
  pure val SINK_VALUE = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:265
  pure val SOURCE_VALUE = 2

  // fraktor-added: stands for no element. All elements are above it.
  pure val NOTHING = 0

  // fraktor-added: the element that the promise of `Source.maybe` is completed with.
  pure val PROMISED = 5

  // fraktor-added: bound of the elements into the sink in one run of the model.
  pure val MAX_ELEMENTS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  type Sender = Sending | Finished | Broke | Cancelled

  // fraktor-added: how the input of a receiver ends. `Left` is a cancellation by the receiver.
  type Receiver = Receiving | Left | Completed | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:584-594
  type Promise = Unset | Kept | Empty | Refused

  // fraktor-added: the value that `run` returned, the last element and the end of each receiver, the sender, the
  // promise, and whether the receiver behind the flow has asked.
  type State = {
    value: int,
    firstGot: int, firstEnd: Receiver,
    secondGot: int, secondEnd: Receiver,
    sender: Sender, sinkGot: int, sinkEnd: Receiver,
    promise: Promise, receiverAsked: bool, receiverGot: int, receiverEnd: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Run
    | FirstAsks | FirstLeaves | SecondAsks | SecondLeaves
    | SenderGives | SenderCompletes | SenderFails | SinkLeaves
    | ReceiverAsks | ReceiverLeaves | PromiseGives | PromiseEndsEmpty | PromiseFails
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the combine function of the flow. It tells its two arguments apart.
  pure def combined(left: int, right: int): int = 10 * left + right

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:584-588
  pure val initial: State = {
    value: combined(SINK_VALUE, SOURCE_VALUE),
    firstGot: NOTHING, firstEnd: Receiving,
    secondGot: NOTHING, secondEnd: Receiving,
    sender: Sending, sinkGot: NOTHING, sinkEnd: Receiving,
    promise: Unset, receiverAsked: false, receiverGot: NOTHING, receiverEnd: Receiving,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:56-61
  pure def firstServed(s: State): State = { ...s, firstGot: s.value, firstEnd: Completed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:56-61
  pure def secondServed(s: State): State = { ...s, secondGot: s.value, secondEnd: Completed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:68-70
  pure def emitted(s: State): State = { ...s, receiverGot: PROMISED, receiverEnd: Completed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:56-61
  pure def askedFor(s: State): State = if (s.promise == Kept) emitted(s) else { ...s, receiverAsked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:67-73
  pure def kept(s: State): State = if (s.receiverAsked) emitted({ ...s, promise: Kept }) else { ...s, promise: Kept }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  pure def left(s: State): State =
    { ...s, receiverEnd: Left, promise: if (s.promise == Unset) Empty else s.promise }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791
  action init: bool = all { state' = initial, lastAction' = Run }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791
  action firstAsks: bool = all {
    state.firstEnd == Receiving,
    state' = firstServed(state), lastAction' = FirstAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  action firstLeaves: bool = all {
    state.firstEnd == Receiving,
    state' = { ...state, firstEnd: Left }, lastAction' = FirstLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791
  action secondAsks: bool = all {
    state.secondEnd == Receiving,
    state' = secondServed(state), lastAction' = SecondAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  action secondLeaves: bool = all {
    state.secondEnd == Receiving,
    state' = { ...state, secondEnd: Left }, lastAction' = SecondLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:560-561
  action senderGives: bool = all {
    state.sender == Sending, state.sinkGot < MAX_ELEMENTS,
    state' = { ...state, sinkGot: state.sinkGot + 1 }, lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = { ...state, sender: Finished, sinkEnd: Completed }, lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  action senderFails: bool = all {
    state.sender == Sending,
    state' = { ...state, sender: Broke, sinkEnd: Failed }, lastAction' = SenderFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  action sinkLeaves: bool = all {
    state.sender == Sending,
    state' = { ...state, sender: Cancelled, sinkEnd: Left }, lastAction' = SinkLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:56-61
  action receiverAsks: bool = all {
    state.receiverEnd == Receiving, not(state.receiverAsked),
    state' = askedFor(state), lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  action receiverLeaves: bool = all {
    state.receiverEnd == Receiving,
    state' = left(state), lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:587-588
  action promiseGives: bool = all {
    state.promise == Unset,
    state' = kept(state), lastAction' = PromiseGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:589-590
  action promiseEndsEmpty: bool = all {
    state.promise == Unset,
    state' = { ...state, promise: Empty, receiverEnd: Completed }, lastAction' = PromiseEndsEmpty,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:591
  action promiseFails: bool = all {
    state.promise == Unset,
    state' = { ...state, promise: Refused, receiverEnd: Failed }, lastAction' = PromiseFails,
  }

  // fraktor-added: terminal stutter once every receiver has ended, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.firstEnd != Receiving, state.secondEnd != Receiving,
    state.sinkEnd != Receiving, state.receiverEnd != Receiving,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    firstAsks, firstLeaves, secondAsks, secondLeaves,
    senderGives, senderCompletes, senderFails, sinkLeaves,
    receiverAsks, receiverLeaves, promiseGives, promiseEndsEmpty, promiseFails, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:584-588
  val theFlowCombinesBothValues: bool = state.value == 10 * SINK_VALUE + SOURCE_VALUE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791
  val anOutletCompletesWithTheValue: bool = and {
    state.firstEnd == Completed implies state.firstGot == state.value,
    state.secondEnd == Completed implies state.secondGot == state.value,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1774-1776
  val anOutletEmitsOnlyOnce: bool = and {
    state.firstGot != NOTHING implies state.firstEnd == Completed,
    state.secondGot != NOTHING implies state.secondEnd == Completed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  val theSinkEndsWithItsSender: bool = and {
    (state.sinkEnd == Completed) == (state.sender == Finished),
    (state.sinkEnd == Failed) == (state.sender == Broke),
    (state.sinkEnd == Left) == (state.sender == Cancelled),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  val theReceiverEndsWithThePromise: bool = and {
    state.receiverEnd == Completed implies (state.promise == Kept or state.promise == Empty),
    (state.receiverEnd == Failed) == (state.promise == Refused),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:56-72
  val aKeptPromiseServesTheDemand: bool =
    (state.promise == Kept and state.receiverAsked) implies state.receiverGot == PROMISED

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:592-593
  val aCancellationEndsThePromise: bool = state.receiverEnd == Left implies state.promise != Unset

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1787-1791
  val invariant: bool = and {
    theFlowCombinesBothValues,
    anOutletCompletesWithTheValue,
    anOutletEmitsOnlyOnce,
    theSinkEndsWithItsSender,
    theReceiverEndsWithThePromise,
    aKeptPromiseServesTheDemand,
    aCancellationEndsThePromise,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:37-52
  run anOutletEmitsTheValueTest = init
    .then(firstAsks)
    .expect(state.firstGot == 12 and state.firstEnd == Completed and state.secondEnd == Receiving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:54-74
  run allOutletsEmitTheValueTest = init
    .then(secondAsks).then(firstAsks)
    .expect(state.firstGot == 12 and state.secondGot == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  run leavingAnOutletLeavesTheOtherTest = init
    .then(firstLeaves).then(secondAsks)
    .expect(state.firstGot == NOTHING and state.secondGot == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  run completionOfTheSinkLeavesTheSourceTest = init
    .then(senderGives).then(senderCompletes)
    .expect(state.sinkGot == 1 and state.receiverEnd == Receiving and invariant)
    .then(receiverAsks).then(promiseGives)
    .expect(state.receiverGot == PROMISED and state.receiverEnd == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  run failureOfTheSinkLeavesTheSourceTest = init
    .then(senderFails)
    .expect(state.sinkEnd == Failed and state.receiverEnd == Receiving and invariant)
    .then(promiseGives).then(receiverAsks)
    .expect(state.receiverGot == PROMISED and state.receiverEnd == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  run cancellationByTheSinkLeavesTheSourceTest = init
    .then(sinkLeaves)
    .expect(state.sender == Cancelled and state.receiverEnd == Receiving and invariant)
    .then(receiverAsks).then(promiseEndsEmpty)
    .expect(state.receiverGot == NOTHING and state.receiverEnd == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala:265-269
  run completionOfTheSourceLeavesTheSinkTest = init
    .then(promiseEndsEmpty)
    .expect(state.receiverEnd == Completed and state.sinkEnd == Receiving and invariant)
    .then(senderGives).then(senderGives).then(senderCompletes)
    .expect(state.sinkGot == 2 and state.sinkEnd == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:576-579
  run failureOfTheSourceLeavesTheSinkTest = init
    .then(promiseFails)
    .expect(state.receiverEnd == Failed and state.sinkEnd == Receiving and invariant)
    .then(senderGives).then(sinkLeaves)
    .expect(state.sinkGot == 1 and state.sinkEnd == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:79-81
  run cancellationOfTheSourceLeavesTheSinkTest = init
    .then(receiverLeaves)
    .expect(state.promise == Empty and state.sinkEnd == Receiving and invariant)
    .then(senderGives).then(senderFails)
    .expect(state.sinkGot == 1 and state.sinkEnd == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:71-81
  run cancellationBehindAKeptPromiseTest = init
    .then(promiseGives).then(receiverLeaves)
    .expect(state.promise == Kept and state.receiverGot == NOTHING and invariant)

  // fraktor-added: every receiver has ended, and nothing changes any more.
  run restsAfterEveryEndTest = init
    .then(senderCompletes).then(firstAsks).then(secondLeaves).then(receiverLeaves).then(idle)
    .expect(state.firstGot == 12 and state.secondGot == NOTHING and state.promise == Empty and invariant)
}
