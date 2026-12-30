// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `mapConcat(f)` see.
//
// The function turns an element into its answers: nothing, one copy, two copies, or an iterator that throws.
// It throws itself for the element Bad.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:36-88, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1142-1159
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:28-86
// Differences: none.
module map_concat_contract {
  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // fraktor-added: the elements by what the function makes of them.
  type Element = Empty | Single | Double | Broken | BrokenAtOnce | Bad

  // fraktor-added: what the iterator does when it is asked for the next element.
  type Answer = Copy | Throw

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // fraktor-added: how the stream ended for the receiver.
  type Receiver = Receiving | GotCompletion | GotSenderFailure | GotCallbackFailure | Left

  // fraktor-added: a copy that the receiver got, and the number of the given element that it is from.
  type Received = { element: Element, from: int }

  // `rest` is what `currentIterator` still holds. `failures` is for the invariants.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    strategy: Strategy,
    rest: List[Answer],
    given: List[Element],
    asked: bool,
    wanted: bool,
    got: List[Received],
    sender: Sender,
    receiver: Receiver,
    failures: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ strategy: Strategy })
    | ReceiverAsks
    | ReceiverLeaves
    | SenderGives({ element: Element })
    | SenderCompletes
    | SenderFails

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:49-51
  pure def initialOf(strategy: Strategy): State = {
    strategy: strategy,
    rest: [],
    given: [],
    asked: false,
    wanted: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
    failures: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55
  pure def answersOf(element: Element): List[Answer] = match element {
    | Empty => []
    | Single => [Copy]
    | Double => [Copy, Copy]
    | Broken => [Copy, Throw, Copy]
    | BrokenAtOnce => [Throw, Copy]
    | Bad => []
  }

  // fraktor-added: `copies` with those of `element`, the element `from`, that come before its iterator throws.
  pure def withCopiesOf(copies: List[Received], element: Element, from: int): List[Received] = {
    val copy = { element: element, from: from }
    match element {
      | Empty => copies
      | Single => copies.append(copy)
      | Double => copies.append(copy).append(copy)
      | Broken => copies.append(copy)
      | BrokenAtOnce => copies
      | Bad => copies
    }
  }

  // Apalache takes no `range` whose bounds depend on the state, so the fold counts the elements.
  // fraktor-added: every copy of the elements `given`, in the order of the elements.
  pure def allCopiesOf(given: List[Element]): List[Received] =
    given.foldl({ copies: [], from: 1 }, (done, element) =>
      { copies: withCopiesOf(done.copies, element, done.from), from: done.from + 1 }).copies

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State = {
    ...s,
    asked: false,
    wanted: false,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    receiver: how,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:66-67
  pure def wentOn(s: State): State =
    if (s.sender == Completed) ended(s, GotCompletion) else { ...s, asked: true }

  // The iterator that threw stays the current one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:70-78
  pure def failed(before: State): State = {
    val s = { ...before, failures: before.failures + 1 }
    match s.strategy {
      | Stop => ended(s, GotCallbackFailure)
      | Resume => wentOn(s)
      | Restart => wentOn(s)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:59-68
  pure def expanded(s: State): State =
    if (s.rest == []) wentOn(s)
    else {
      val taken = { ...s, rest: s.rest.tail() }
      if (s.rest.head() == Throw) failed(taken)
      else {
        val from = s.given.length()
        val after = { ...taken, wanted: false, got: s.got.append({ element: s.given[from - 1], from: from }) }
        if (after.rest == [] and s.sender == Completed) ended(after, GotCompletion) else after
      }
    }

  // A function that throws leaves the current iterator as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:53-57
  pure def pushed(before: State, element: Element): State = {
    val s = { ...before, asked: false, given: before.given.append(element) }
    if (element == Bad) failed(s) else expanded({ ...s, rest: answersOf(element) })
  }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:80
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.wanted),
    state' = expanded({ ...state, wanted: true }),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2160
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    state' = ended(state, Left),
    lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:53-57
  action senderGives(element: Element): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = pushed(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:82
  action senderCompletes: bool = all {
    state.sender == Sending,
    val s = { ...state, sender: Completed, asked: false }
    state' = if (s.rest == []) ended(s, GotCompletion) else s,
    lastAction' = SenderCompletes,
  }

  // A failure does not wait for the rest of the iterator.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Failed }, GotSenderFailure),
    lastAction' = SenderFails,
  }

  // fraktor-added: one choice for all ends, so that most random runs go on for a while.
  action streamEnds: bool = any { receiverLeaves, senderCompletes, senderFails }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(Empty, Single, Double, Broken, BrokenAtOnce, Bad).oneOf()
    any { receiverAsks, senderGives(element), streamEnds }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:62-84
  val onlyStopFails: bool =
    state.receiver == GotCallbackFailure iff (state.strategy == Stop and state.failures > 0)

  // The demand of the receiver outlives an element without a copy and a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:61-76
  val demandReachesTheSender: bool = state.asked == (state.wanted and state.sender == Sending)

  // The receiver gets the copies in order. None of them is behind a throw, and a completion waits for all.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:59-82
  val copiesArriveInOrder: bool = {
    val all_copies = allCopiesOf(state.given)
    and {
      state.got.length() <= all_copies.length(),
      state.got == all_copies.slice(0, state.got.length()),
      state.receiver == GotCompletion implies state.got == all_copies,
    }
  }

  // The last copy brings the completion with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:63-65
  val nothingIsLeftToWaitFor: bool =
    (state.sender == Completed and state.rest == []) implies state.receiver != Receiving

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:46-85
  val invariant: bool = and {
    onlyStopFails,
    demandReachesTheSender,
    copiesArriveInOrder,
    nothingIsLeftToWaitFor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:30-50
  run mapAndConcatTest = start(Stop)
    .then(receiverAsks).then(senderGives(Empty)).expect(state.asked and state.got == [] and invariant)
    .then(senderGives(Single)).expect(state.got == [{ element: Single, from: 2 }] and not(state.asked) and invariant)
    .then(receiverAsks).then(senderGives(Double)).then(receiverAsks)
    .expect(state.got.length() == 3 and not(state.asked) and invariant)
    .then(receiverAsks).expect(state.asked and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:63-65
  run lastCopyCompletesTest = start(Stop)
    .then(receiverAsks).then(senderGives(Double))
    .then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCompletion and state.got.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:82
  run completionBehindTheLastCopyTest = start(Stop)
    .then(receiverAsks).then(senderGives(Single))
    .then(senderCompletes).expect(state.receiver == GotCompletion and state.got.length() == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:82
  run emptySourceTest = start(Stop)
    .then(senderCompletes).expect(state.receiver == GotCompletion and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:73
  run callbackStopsTest = start(Stop)
    .then(receiverAsks).then(senderGives(Bad))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:62-72
  run callbackResumesTest = start(Resume)
    .then(receiverAsks).then(senderGives(Bad)).expect(state.asked and invariant)
    .then(senderGives(Single)).expect(state.got == [{ element: Single, from: 2 }] and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:74-84
  run iteratorResumesAtOnceTest = start(Resume)
    .then(receiverAsks).then(senderGives(BrokenAtOnce)).expect(state.asked and state.got == [] and invariant)
    .then(senderGives(Single)).expect(state.got == [{ element: Single, from: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:73
  run iteratorStopsAtOnceTest = start(Stop)
    .then(receiverAsks).then(senderGives(BrokenAtOnce)).expect(state.receiver == GotCallbackFailure and invariant)

  // The failure of the second answer waits for the demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:62-73
  run iteratorStopsOnDemandTest = start(Stop)
    .then(receiverAsks).then(senderGives(Broken)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // The next element replaces the iterator that threw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55-76
  run iteratorRestartsOnDemandTest = start(Restart)
    .then(receiverAsks).then(senderGives(Broken)).then(receiverAsks).expect(state.asked and invariant)
    .then(senderGives(Double)).then(receiverAsks)
    .expect(state.got.length() == 3 and state.got[2] == { element: Double, from: 2 } and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:75
  run iteratorThrowsBehindTheSenderTest = start(Resume)
    .then(receiverAsks).then(senderGives(Broken))
    .then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCompletion and state.got.length() == 1 and invariant)

  // The iterator that threw still has an answer, so `hasNext` holds back the completion. Nobody asks again,
  // because the demand of the receiver has reached the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:70-82
  run failedIteratorHoldsBackTheCompletionTest = start(Resume)
    .then(receiverAsks).then(senderGives(Broken)).then(receiverAsks).expect(state.asked and invariant)
    .then(senderCompletes)
    .expect(state.receiver == Receiving and state.wanted and state.got.length() == 1 and invariant)
    .then(receiverLeaves).expect(state.receiver == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run senderFailsBeforeTheRestTest = start(Resume)
    .then(receiverAsks).then(senderGives(Double))
    .then(senderFails).expect(state.receiver == GotSenderFailure and state.got.length() == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2160
  run receiverLeavesBeforeTheRestTest = start(Stop)
    .then(receiverAsks).then(senderGives(Double))
    .then(receiverLeaves).expect(state.sender == Cancelled and state.got.length() == 1 and invariant)
}
