// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A `map` whose function answers `null` for some elements, seen from its two neighbours.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-88, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-895, stream/src/main/scala/org/apache/pekko/stream/impl/ReactiveStreamsCompliance.scala:42-85
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:39-67
// Differences: none.
module map_null_element_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_GIVEN = 4

  // fraktor-added: the function multiplies, so an element that it did not convert is visible.
  pure val FACTOR = 10

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:55-59
  type Receiver = Receiving | GotCompletion | GotNullFailure

  // fraktor-added: one record for what the sender and the receiver see. `given` and `nulls` count
  // the elements that the sender gave and those that the function answered with `null`.
  type State = {
    strategy: Strategy, given: int, nulls: int, asked: bool, got: List[int], receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Start({ strategy: Strategy }) | SenderGives({ toNull: bool }) | SenderCompletes | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-74
  pure def mapped(s: State): State = { ...s, got: s.got.append(s.given * FACTOR) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:78
  pure def failed(s: State): State = { ...s, asked: false, receiver: GotNullFailure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:75-81
  pure def supervised(s: State): State = match s.strategy {
    | Stop => failed(s)
    | Resume => s
    | Restart => s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:84
  action start(strategy: Strategy): bool = all {
    state' = { strategy: strategy, given: 0, nulls: 0, asked: true, got: [], receiver: Receiving },
    lastAction' = Start({ strategy: strategy }),
  }

  // fraktor-added: every strategy.
  action init: bool = any { start(Stop), start(Resume), start(Restart) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:879-887
  action senderGives(toNull: bool): bool = all {
    state.asked, state.given < MAX_GIVEN,
    val s = { ...state, given: state.given + 1 }
    state' = if (toNull) supervised({ ...s, nulls: s.nulls + 1 }) else mapped(s),
    lastAction' = SenderGives({ toNull: toNull }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  action senderCompletes: bool = all {
    state.receiver == Receiving,
    state' = { ...state, asked: false, receiver: GotCompletion },
    lastAction' = SenderCompletes,
  }

  // fraktor-added: terminal stutter once the receiver has its end, so that Apalache reports no deadlock there.
  action rest: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { senderGives(false), senderGives(true), senderCompletes, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:879-887
  val nullIsNeverEmitted: bool = state.got.length() == state.given - state.nulls

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:74
  val elementsAreConverted: bool = match lastAction {
    | SenderGives(gave) =>
        not(gave.toNull) implies (state.got.length() > 0 and state.got[state.got.length() - 1] == state.given * FACTOR)
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  val onlyStopFails: bool =
    (state.receiver == GotNullFailure) iff (state.strategy == Stop and state.nulls > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:79
  val demandReachesTheSender: bool = state.asked iff (state.receiver == Receiving)

  // fraktor-added: every promise of the contract.
  val invariant: bool = and {
    nullIsNeverEmitted, elementsAreConverted, onlyStopFails, demandReachesTheSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:55-59
  run firstNullStopsTest = start(Stop)
    .then(senderGives(true))
    .expect(state.receiver == GotNullFailure and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  run nullStopsAfterAnElementTest = start(Stop)
    .then(senderGives(false)).then(senderGives(true))
    .expect(state.receiver == GotNullFailure and state.got == [10] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:61-67
  run nullResumesTest = start(Resume)
    .then(senderGives(false)).then(senderGives(true)).then(senderGives(false)).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [10, 30] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  run nullRestartsTest = start(Restart)
    .then(senderGives(true)).then(senderGives(true)).then(senderGives(false)).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [30] and invariant)

  // fraktor-added: without a `null` the strategy makes no difference.
  run elementsPassUnderStopTest = start(Stop)
    .then(senderGives(false)).then(senderGives(false)).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [10, 20] and invariant)
}
