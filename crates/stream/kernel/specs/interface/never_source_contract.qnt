// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a receiver sees of `Source.never`: no element, no completion and no failure, with or without a demand
// and however long it waits. Its cancellation is the only end of the stream.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:478-491, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:617-622
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala:26-40
// Differences: none.
module never_source_contract {
  // fraktor-added: bound of the waits in one run of the model.
  pure val MAX_WAITS = 2

  // Only `Receiving` and `Left` occur. The others name the ends that the source never has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:617-622
  type Receiver = Receiving | GotCompletion | GotFailure | Left

  // `demand` and `waits` are not visible to a replay.
  // fraktor-added: the receiver, the number of its elements, and whether the stream runs.
  type State = { demand: bool, waits: int, got: int, receiver: Receiver, running: bool }

  // fraktor-added: the step that a replay plays.
  type Action = Start | ReceiverAsks | TimePasses | ReceiverCancels | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:485-490
  pure def initial: State = { demand: false, waits: 0, got: 0, receiver: Receiving, running: true }

  // `onPull` does nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:487
  pure def pulled(s: State): State = { ...s, demand: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  pure def cancelled(s: State): State = { ...s, demand: false, receiver: Left, running: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:485-490
  action init: bool = all {
    state' = initial,
    lastAction' = Start,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala:36
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.demand),
    state' = pulled(state),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala:37
  action timePasses: bool = all {
    state.receiver == Receiving,
    state.waits < MAX_WAITS,
    state' = { ...state, waits: state.waits + 1 },
    lastAction' = TimePasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala:39
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = cancelled(state),
    lastAction' = ReceiverCancels,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { receiverAsks, timePasses, receiverCancels, idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:617-622
  val nothingArrives: bool = state.got == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:617-622
  val neverEndsByItself: bool = state.receiver == Receiving or state.receiver == Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  val onlyACancellationStopsTheStream: bool = state.running iff state.receiver != Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:478-491
  val invariant: bool = and {
    nothingArrives,
    neverEndsByItself,
    onlyACancellationStopsTheStream,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala:26-40
  run neverCompletesTest = init
    .then(receiverAsks).then(timePasses).then(timePasses)
    .expect(state.receiver == Receiving and state.running and state.got == 0 and invariant)
    .then(receiverCancels).then(idle).expect(state.receiver == Left and not(state.running) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  run cancellationWithoutDemandTest = init
    .then(timePasses).expect(state.receiver == Receiving and state.running and invariant)
    .then(receiverCancels).expect(not(state.running) and invariant)
}
