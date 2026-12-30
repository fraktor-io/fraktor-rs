// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `collectFirst(pf)` and `collectWhile(pf)` see. `collectFirst` emits
// the answer for the first element that the partial function is defined for, and ends the stream with it.
// `collectWhile` emits every answer, and ends the stream at the first element without one, emitting nothing.
//
// The partial function is not defined for the element UNDEFINED, and it fails for the element BAD, under
// each directive of the supervision strategy. The operators keep nothing between two elements, so `Restart`
// does what `Resume` does.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:35-79, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:35-77, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1766-1804
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:32-82, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:32-90
// Differences: none.
module collect_first_while_contract {
  // The partial function is not defined for this element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:44-46
  pure val UNDEFINED = 2

  // The partial function fails for this element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:64
  pure val BAD = 9

  // fraktor-added: what the partial function adds to an element, so that an answer is not its element.
  pure val RAISE = 4

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // fraktor-added: the elements that the sender gives.
  pure val ELEMENTS = Set(1, UNDEFINED, 3, BAD)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1783
  type Operator = CollectFirst | CollectWhile

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:62-64
  type Receiver = Receiving | GotCompletion | GotCallbackFailure

  // fraktor-added: an answer that the receiver got, and its context, the number of the element given.
  type Pair = { element: int, context: int }

  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    strategy: Strategy,
    given: List[int],
    asked: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, strategy: Strategy })
    | ReceiverAsks
    | SenderGives({ element: int })
    | SenderGivesLast({ element: int })
    | SenderCompletes
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a stream that has just started.
  pure def initialOf(operator: Operator, strategy: Strategy): State = {
    operator: operator,
    strategy: strategy,
    given: [],
    asked: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State =
    { ...s, asked: false, sender: if (s.sender == Sending) Cancelled else s.sender, receiver: how }

  // fraktor-added: `push(out, answer)`; the context is that of the last element given.
  pure def emitted(s: State, answer: int): State =
    { ...s, got: s.got.append({ element: answer, context: s.given.length() }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:61-70
  pure def failed(s: State): State = match s.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, asked: true }
  }

  // The partial function has an answer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:57-59
  pure def answered(s: State, answer: int): State = match s.operator {
    | CollectFirst => ended(emitted(s, answer), GotCompletion)
    | CollectWhile => emitted(s, answer)
  }

  // The partial function is not defined for the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:56
  pure def unanswered(s: State): State = match s.operator {
    | CollectFirst => { ...s, asked: true }
    | CollectWhile => ended(s, GotCompletion)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:48-71
  pure def judged(before: State, element: int): State = {
    val s = { ...before, asked: false, given: before.given.append(element) }
    if (element == BAD) failed(s)
    else if (element == UNDEFINED) unanswered(s)
    else answered(s, element + RAISE)
  }

  // Whether the partial function has an answer for `element`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:34-36
  pure def hasAnswer(element: int): bool = element != UNDEFINED and element != BAD

  // What the receiver gets from `given`, told from the elements alone: every answer, in its order.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:33-40
  pure def answersOf(given: List[int]): List[Pair] =
    given.foldl({ position: 1, out: [] }, (seen, element) => {
      position: seen.position + 1,
      out: if (hasAnswer(element)) seen.out.append({ element: element + RAISE, context: seen.position }) else seen.out,
    }).out

  // Whether `element` is the one that the operator completes at.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1779
  pure def endsAt(operator: Operator, element: int): bool = match operator {
    | CollectFirst => hasAnswer(element)
    | CollectWhile => element == UNDEFINED
  }

  // fraktor-added: starts the stream of one operator.
  action start(operator: Operator, strategy: Strategy): bool = all {
    state' = initialOf(operator, strategy),
    lastAction' = Start({ operator: operator, strategy: strategy }),
  }

  // fraktor-added: both operators, under every strategy.
  action init: bool = {
    nondet operator = Set(CollectFirst, CollectWhile).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(operator, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:73
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.asked),
    state' = { ...state, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:48-71
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = judged(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // The sender gives an element and completes at once. A pull of the operator is then ignored, because the
  // sender has closed the port, and the completion ends the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  action senderGivesLast(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    val s = judged({ ...state, sender: Completed }, element)
    state' = if (s.receiver == Receiving) ended(s, GotCompletion) else s,
    lastAction' = SenderGivesLast({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:54-60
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
    nondet element = ELEMENTS.oneOf()
    any { receiverAsks, senderGives(element), senderGivesLast(element), senderCompletes, idle }
  }

  // The receiver gets the answers of the partial function, and never an element without one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:55-58
  val onlyAnswersPass: bool = state.got == answersOf(state.given)

  // `collectFirst` ends at the first answer and `collectWhile` at the first element without one. That element
  // is the last one that the sender gave, and both sides have ended normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:57-59
  val firstDecisionEndsTheStream: bool = state.given.indices().forall(i =>
    endsAt(state.operator, state.given[i]) implies
      (i == state.given.length() - 1 and state.receiver == GotCompletion and state.sender != Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:62-64
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.strategy == Stop and state.given.indices().exists(i => state.given[i] == BAD))

  // The operator cancels the sender for a failure or for the element that it completes at, and for no other.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:56
  val onlyADecisionCancels: bool = state.sender == Cancelled implies
    (state.receiver == GotCallbackFailure
      or (state.given != [] and endsAt(state.operator, state.given[state.given.length() - 1])))

  // An element that makes the operator neither emit nor end leaves the demand open, so it asks again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:65-69
  val silenceAsksAgain: bool =
    (state.receiver == Receiving and not(state.asked) and state.given != []) implies
      hasAnswer(state.given[state.given.length() - 1])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:42-76
  val invariant: bool = and {
    onlyAnswersPass,
    firstDecisionEndsTheStream,
    onlyStopFails,
    onlyADecisionCancels,
    silenceAsksAgain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:32-41
  run collectFirstEndsWithTheFirstAnswerTest = start(CollectFirst, Stop)
    .then(receiverAsks).then(senderGives(UNDEFINED)).expect(state.asked and state.got == [] and invariant)
    .then(senderGives(3))
    .expect(state.got == [{ element: 7, context: 2 }] and state.receiver == GotCompletion and invariant)
    .then(idle).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:54-60
  run collectFirstOfAnEmptyStreamCompletesTest = start(CollectFirst, Stop)
    .then(senderCompletes).then(idle)
    .expect(state.receiver == GotCompletion and state.sender == Completed and state.got == [] and invariant)

  // The last element has no answer either, so the stream completes without an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:43-52
  run collectFirstWithoutAnAnswerCompletesTest = start(CollectFirst, Stop)
    .then(receiverAsks).then(senderGives(UNDEFINED)).then(senderGivesLast(UNDEFINED))
    .expect(state.receiver == GotCompletion and state.sender == Completed and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:62-71
  run collectFirstRestartSkipsTheFailedElementTest = start(CollectFirst, Restart)
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(1))
    .expect(state.got == [{ element: 5, context: 2 }] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:73-82
  run collectFirstResumeSkipsTheFailedElementTest = start(CollectFirst, Resume)
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(3))
    .expect(state.got == [{ element: 7, context: 2 }] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:64
  run collectFirstStopFailsTheStreamTest = start(CollectFirst, Stop)
    .then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:32-41
  run collectWhileEndsWithoutAnAnswerTest = start(CollectWhile, Stop)
    .then(receiverAsks).then(senderGives(1)).expect(not(state.asked) and state.receiver == Receiving and invariant)
    .then(receiverAsks).then(senderGives(UNDEFINED))
    .expect(state.got == [{ element: 5, context: 1 }] and state.receiver == GotCompletion and invariant)
    .then(idle).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:43-52
  run collectWhileWithoutAFirstAnswerEmitsNothingTest = start(CollectWhile, Stop)
    .then(receiverAsks).then(senderGives(UNDEFINED))
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:62-75
  run collectWhileRestartSkipsTheFailedElementTest = start(CollectWhile, Restart)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.asked and invariant)
    .then(senderGives(3))
    .expect(state.got == [{ element: 5, context: 1 }, { element: 7, context: 3 }] and invariant)
    .then(receiverAsks).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.sender == Completed and invariant)

  // The last element fails, as the 6 of the upstream case.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:77-90
  run collectWhileResumeCompletesBehindAFailedLastElementTest = start(CollectWhile, Resume)
    .then(receiverAsks).then(senderGives(3)).then(receiverAsks).then(senderGivesLast(BAD))
    .expect(state.got == [{ element: 7, context: 1 }] and state.receiver == GotCompletion and invariant)
    .expect(state.sender == Completed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:62
  run collectWhileStopFailsTheStreamTest = start(CollectWhile, Stop)
    .then(receiverAsks).then(senderGives(3)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)
    .expect(state.got == [{ element: 7, context: 1 }])
}
