// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `takeWhile(predicate, inclusive)` see: the elements up to the first
// one that the predicate refuses, that one as well when `inclusive`, and then the end of the stream on
// both sides. `takeWhile` of a flow and of a flow with context are the same operator.
//
// The predicate fails for the element BAD, under each directive of the supervision strategy. The operator
// keeps nothing between two elements, so `Restart` does what `Resume` does.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:148-182, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1689-1731, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:262-281
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:28-61
// Differences: none.
module take_while_contract {
  // The predicate refuses this element and every greater one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:29
  pure val LIMIT = 3

  // The predicate fails for this element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:47
  pure val BAD = 9

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // fraktor-added: the elements that the sender gives.
  pure val ELEMENTS = Set(1, 2, LIMIT, 4, BAD)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:280-281
  type Operator = OfFlow | OfFlowWithContext

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:167-174
  type Receiver = Receiving | GotCompletion | GotCallbackFailure

  // fraktor-added: an element that the receiver got, and its context, the number of the element given.
  type Pair = { element: int, context: int }

  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    inclusive: bool,
    strategy: Strategy,
    given: List[int],
    asked: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, inclusive: bool, strategy: Strategy })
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
  pure def initialOf(operator: Operator, inclusive: bool, strategy: Strategy): State = {
    operator: operator,
    inclusive: inclusive,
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

  // fraktor-added: `push(out, elem)`; the context is that of the last element given.
  pure def emitted(s: State, element: int): State =
    { ...s, got: s.got.append({ element: element, context: s.given.length() }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:169-174
  pure def failed(s: State): State = match s.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, asked: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:165-168
  pure def refused(s: State, element: int): State =
    ended(if (s.inclusive) emitted(s, element) else s, GotCompletion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:160-176
  pure def judged(before: State, element: int): State = {
    val s = { ...before, asked: false, given: before.given.append(element) }
    if (element == BAD) failed(s)
    else if (element < LIMIT) emitted(s, element)
    else refused(s, element)
  }

  // What the receiver gets from `given`, told from the elements alone: what the predicate accepts and,
  // when `inclusive`, what it refuses. An element for which it fails never passes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:55-61
  pure def received(inclusive: bool, given: List[int]): List[Pair] =
    given.foldl({ count: 0, pairs: [] }, (seen, element) => {
      count: seen.count + 1,
      pairs: if (element != BAD and (element < LIMIT or inclusive))
          seen.pairs.append({ element: element, context: seen.count + 1 })
        else seen.pairs,
    }).pairs

  // fraktor-added: starts the stream of one operator.
  action start(operator: Operator, inclusive: bool, strategy: Strategy): bool = all {
    state' = initialOf(operator, inclusive, strategy),
    lastAction' = Start({ operator: operator, inclusive: inclusive, strategy: strategy }),
  }

  // fraktor-added: every operator, in both forms and under every strategy.
  action init: bool = {
    nondet operator = Set(OfFlow, OfFlowWithContext).oneOf()
    nondet inclusive = Set(false, true).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(operator, inclusive, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:178
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.asked),
    state' = { ...state, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:160-176
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = judged(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // The sender gives an element and completes at once. After a failure that does not stop the stage, the
  // pull is ignored, because the sender has closed the port, and the completion ends the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  action senderGivesLast(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    val s = judged({ ...state, sender: Completed }, element)
    state' = if (s.receiver == Receiving) ended(s, GotCompletion) else s,
    lastAction' = SenderGivesLast({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:32-34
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

  // Each element passes or not by itself, with its own context, and in its order.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:163-168
  val onlyAcceptedElementsPass: bool = state.got == received(state.inclusive, state.given)

  // The first refused element is the last one that the sender gave, and both sides have ended normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:165-168
  val firstRefusalEndsTheStream: bool = state.given.indices().forall(i =>
    (state.given[i] != BAD and state.given[i] >= LIMIT) implies
      (i == state.given.length() - 1 and state.receiver == GotCompletion and state.sender != Sending))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:169-174
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.strategy == Stop and state.given.indices().exists(i => state.given[i] == BAD))

  // A failure that does not stop the stage asks the sender again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:173
  val failureAsksAgain: bool =
    (state.receiver == Receiving and not(state.asked) and state.given != []) implies
      state.given[state.given.length() - 1] != BAD

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:160-178
  val invariant: bool = and {
    onlyAcceptedElementsPass,
    firstRefusalEndsTheStream,
    onlyStopFails,
    failureAsksAgain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:28-30
  run firstRefusedElementEndsTheStreamTest = start(OfFlow, false, Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(2)).then(receiverAsks)
    .then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 2, context: 2 }] and invariant)
    .expect(state.receiver == GotCompletion and state.sender == Cancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:32-34
  run emptyStreamCompletesTest = start(OfFlow, false, Stop)
    .then(receiverAsks).then(senderCompletes).then(idle)
    .expect(state.receiver == GotCompletion and state.sender == Completed and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:55-61
  run inclusiveEmitsTheRefusedElementTest = start(OfFlow, true, Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 3, context: 2 }] and invariant)
    .expect(state.receiver == GotCompletion and state.sender == Cancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:43-53
  run resumeSkipsTheFailedElementTest = start(OfFlow, false, Resume)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.asked and invariant)
    .then(senderGives(2)).expect(state.got.length() == 2 and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:173
  run restartSkipsTheFailedElementTest = start(OfFlowWithContext, true, Restart)
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(4)).expect(state.got == [{ element: 4, context: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:172
  run stopFailsTheStreamTest = start(OfFlow, true, Stop)
    .then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:745-750
  run lastElementFailsUnderResumeTest = start(OfFlow, false, Resume)
    .then(receiverAsks).then(senderGivesLast(BAD))
    .expect(state.receiver == GotCompletion and state.sender == Completed and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:163-164
  run lastElementPassesTest = start(OfFlowWithContext, false, Stop)
    .then(receiverAsks).then(senderGivesLast(2))
    .expect(state.receiver == GotCompletion and state.got == [{ element: 2, context: 1 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:280-281
  run contextStaysWithItsElementTest = start(OfFlowWithContext, true, Resume)
    .then(receiverAsks).then(senderGives(BAD)).then(senderGives(2)).then(receiverAsks).then(senderGives(3))
    .expect(state.got == [{ element: 2, context: 2 }, { element: 3, context: 3 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:280-281
  run contextFlowDropsTheRefusedElementTest = start(OfFlowWithContext, false, Stop)
    .then(receiverAsks).then(senderGives(4))
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and state.got == [] and invariant)
}
