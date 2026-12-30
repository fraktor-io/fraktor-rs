// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The materialized value of `Sink.seq`, as the caller sees it, and the demand that the sender of the
// elements sees: the value has every element in order when the sender completes, and no element at all when
// the sender fails or when the materializer shuts down first.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:230-274, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:259, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:30-51
// Differences: none.
module seq_sink_contract {
  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:243
  type Value = Pending | Elements(List[int]) | FailedBySender | FailedAbruptly

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:44-51
  type Sender = Sending | Completed | Failed | Aborted

  // fraktor-added: one record for the sink, its sender and the caller.
  type State = { given: List[int], asked: bool, sender: Sender, value: Value }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start
    | SenderGives({ element: int })
    | SenderCompletes
    | SenderFails
    | MaterializerShutsDown
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:247
  pure val initial: State = { given: [], asked: true, sender: Sending, value: Pending }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:249-252
  pure def added(s: State, element: int): State = { ...s, given: s.given.append(element), asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:254-258
  pure def completed(s: State): State = { ...s, asked: false, sender: Completed, value: Elements(s.given) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-263
  pure def failed(s: State): State = { ...s, asked: false, sender: Failed, value: FailedBySender }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:49-50
  pure def aborted(s: State): State = { ...s, asked: false, sender: Aborted, value: FailedAbruptly }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:247
  action init: bool = all {
    state' = initial,
    lastAction' = Start,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:249-252
  action senderGives(element: int): bool = all {
    state.sender == Sending,
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = added(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:254-258
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = completed(state),
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-263
  action senderFails: bool = all {
    state.sender == Sending,
    state' = failed(state),
    lastAction' = SenderFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:49
  action materializerShutsDown: bool = all {
    state.sender == Sending,
    state' = aborted(state),
    lastAction' = MaterializerShutsDown,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.sender != Sending,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2).oneOf()
    any { senderGives(element), senderCompletes, senderFails, materializerShutsDown, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:247-252
  val theSinkAlwaysAsks: bool = state.asked iff state.sender == Sending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:30-42
  val aCompletedValueHasEveryElement: bool = state.sender == Completed iff state.value == Elements(state.given)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-263
  val aFailureOfTheSenderIsTheValue: bool = state.sender == Failed iff state.value == FailedBySender

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:265-267
  val anAbruptEndIsTheValue: bool = state.sender == Aborted iff state.value == FailedAbruptly

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:230-274
  val invariant: bool = and {
    theSinkAlwaysAsks,
    aCompletedValueHasEveryElement,
    aFailureOfTheSenderIsTheValue,
    anAbruptEndIsTheValue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:30-35
  run returnsEveryElementInOrderTest = init
    .then(senderGives(1)).then(senderGives(2)).then(senderGives(2))
    .expect(state.asked and state.value == Pending and invariant)
    .then(senderCompletes).then(idle).expect(state.value == Elements([1, 2, 2]) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:37-42
  run returnsNothingFromAnEmptySourceTest = init
    .then(senderCompletes).expect(state.value == Elements([]) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-263
  run failsWithTheSenderTest = init
    .then(senderGives(1)).then(senderFails).expect(state.value == FailedBySender and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:44-51
  run failsOnAbruptTerminationTest = init
    .then(materializerShutsDown).then(idle).expect(state.value == FailedAbruptly and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:265-267
  run failsOnAbruptTerminationBehindAnElementTest = init
    .then(senderGives(1)).then(materializerShutsDown).expect(state.value == FailedAbruptly and invariant)
}
