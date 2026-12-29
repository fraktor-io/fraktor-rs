// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which element `dropRepeated(predicate)` compares the next one with, as its sender and its receiver
// see it: the previous element that was compared, whether it was emitted or dropped. The predicate
// of the model is not transitive, so that element and the last emitted one give different answers.
//
// The predicate fails for the element BAD, under each directive of the supervision strategy.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:38-77, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:253-254
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:33-75
// Differences: none.
module drop_repeated_contract {
  // fraktor-added: an element repeats the previous one when it is at most this much greater.
  pure val TOLERANCE = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:54
  pure val BAD = 9

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:41
  type Previous = Nothing | Element(int)

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:56-57
  type Receiver = Receiving | GotCompletion | GotCallbackFailure

  // fraktor-added: an element that the receiver got, and its context, the number of the element given.
  type Pair = { element: int, context: int }

  // `given` is for the invariants.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    strategy: Strategy,
    previous: Previous,
    given: List[int],
    asked: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ strategy: Strategy })
    | ReceiverAsks
    | SenderGives({ element: int })
    | SenderCompletes
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:41
  pure def initialOf(strategy: Strategy): State = {
    strategy: strategy,
    previous: Nothing,
    given: [],
    asked: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // fraktor-added: the predicate, which is not transitive: 2 repeats 1 and 3 repeats 2, but 3 does not repeat 1.
  pure def repeats(previous: int, element: int): bool = element - previous <= TOLERANCE

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State =
    { ...s, asked: false, sender: if (s.sender == Sending) Cancelled else s.sender, receiver: how }

  // fraktor-added: `push(out, (element, context))`; the context is that of the last element given.
  pure def emitted(s: State, element: int): State =
    { ...s, previous: Element(element), got: s.got.append({ element: element, context: s.given.length() }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:47-52
  pure def dropped(s: State, element: int): State = { ...s, previous: Element(element), asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:54-63
  pure def failed(s: State): State = match s.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, previous: Nothing, asked: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:44-67
  pure def compared(s: State, element: int): State = match s.previous {
    | Nothing => emitted(s, element)
    | Element(previous) =>
        if (element == BAD) failed(s)
        else if (repeats(previous, element)) dropped(s, element)
        else emitted(s, element)
  }

  // What an operator has to compare with after `given`, told from the elements alone: the last of them
  // that did not fail, and nothing behind a restart. The first element behind nothing is not compared.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:45-67
  pure def previousAfter(strategy: Strategy, given: List[int]): Previous =
    given.foldl(Nothing, (previous, element) =>
      if (element != BAD or previous == Nothing) Element(element)
      else if (strategy == Restart) Nothing
      else previous)

  // fraktor-added: starts the stream under one strategy.
  action start(strategy: Strategy): bool = all {
    state' = initialOf(strategy),
    lastAction' = Start({ strategy: strategy }),
  }

  // fraktor-added: every strategy.
  action init: bool = {
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:74
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.asked),
    state' = { ...state, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:42-70
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = compared({ ...state, asked: false, given: state.given.append(element) }, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:39
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Completed }, GotCompletion),
    lastAction' = SenderCompletes,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2, 3, 4, BAD).oneOf()
    any { receiverAsks, senderGives(element), senderCompletes, idle }
  }

  // The element that is compared next is the last one that was compared, not the last one emitted.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:47-62
  val previousIsTheLastCompared: bool = state.previous == previousAfter(state.strategy, state.given)

  // The receiver got the last element given exactly when nothing was before it or it did not repeat that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:44-67
  val onlyDistinctElementsPass: bool = state.given != [] implies {
    val last = state.given.length() - 1
    val passes = match previousAfter(state.strategy, state.given.slice(0, last)) {
      | Nothing => true
      | Element(previous) => state.given[last] != BAD and not(repeats(previous, state.given[last]))
    }
    passes iff state.got.select(p => p == { element: state.given[last], context: last + 1 }) != []
  }

  // Under `Stop` only the first element has nothing before it, so every other BAD is compared.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:54-63
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.strategy == Stop and state.given.indices().exists(i => i > 0 and state.given[i] == BAD))

  // A dropped element and a failure that does not stop the stage ask the sender again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:47-62
  val droppingAsksAgain: bool =
    (state.receiver == Receiving and not(state.asked) and state.given != []) implies
      state.got[state.got.length() - 1].context == state.given.length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:42-72
  val invariant: bool = and {
    previousIsTheLastCompared,
    onlyDistinctElementsPass,
    onlyStopFails,
    droppingAsksAgain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:47-52
  run droppedElementIsThePreviousOneTest = start(Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks)
    .then(senderGives(2)).then(senderGives(3)).expect(state.asked and invariant)
    .then(senderGives(4)).expect(state.got == [{ element: 1, context: 1 }] and invariant)
    .then(senderCompletes).then(idle).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:49-52
  run emittedElementIsThePreviousOneTest = start(Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 3, context: 2 }] and invariant)
    .then(receiverAsks).then(senderGives(4)).expect(state.asked and state.got.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:65-67
  run firstElementIsNotComparedTest = start(Stop)
    .then(receiverAsks).then(senderGives(BAD))
    .expect(state.got == [{ element: BAD, context: 1 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:56-57
  run stopFailsTheStreamTest = start(Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Behind 1, 2 and the failure, 3 repeats the dropped 2. It does not repeat the emitted 1.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:51-62
  run resumeKeepsThePreviousOneTest = start(Resume)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(2))
    .then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(3)).expect(state.asked and state.got.length() == 1 and invariant)

  // Behind 1 and the failure, 3 does not repeat 1. It would repeat BAD.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:52-59
  run resumeDoesNotStoreTheFailedElementTest = start(Resume)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 3, context: 3 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:64-75
  run restartForgetsThePreviousOneTest = start(Restart)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(2))
    .then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(2))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 2, context: 4 }] and invariant)
}
