// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of an operator of `FlowWithContext` see when the callback of the
// operator fails: `limitWeighted(LIMIT)`, `dropRepeated` and `mapConcat` under each directive of the
// supervision strategy.
//
// The callback fails for the element BAD. `mapConcat` expands BROKEN to an iterator whose second
// element fails and that has one more behind it, and every other element to two copies.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:855-885, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:38-77, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:45-85, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:253-254
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:37-53, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:51-75, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:62-84
// Differences: none.
module flow_with_context_supervision_contract {
  // fraktor-added: the budget of `limitWeighted`; each element costs 1.
  pure val LIMIT = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:54
  pure val BAD = 2

  // fraktor-added: the element whose expansion fails on demand.
  pure val BROKEN = 3

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:253-438
  type Operator = LimitWeighted | DropRepeated | MapConcat

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:41
  type Last = Nothing | Element(int)

  // fraktor-added: what the iterator of an expansion answers next.
  type Answer = Value(int) | Panic

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:869-872
  type Receiver = Receiving | GotCompletion | GotCallbackFailure | GotLimitFailure

  // fraktor-added: an element that the receiver got, and its context, the number of the element given.
  type Pair = { element: int, context: int }

  // `left`, `last` and `rest` are what the operators keep. `failures`, and `forgotten`, the length of
  // `got` at the last restart, are for the invariants.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    strategy: Strategy,
    left: int,
    last: Last,
    rest: List[Answer],
    given: int,
    asked: bool,
    wanted: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
    failures: int,
    forgotten: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, strategy: Strategy })
    | ReceiverAsks
    | SenderGives({ element: int })
    | SenderCompletes

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:863
  pure def initialOf(operator: Operator, strategy: Strategy): State = {
    operator: operator,
    strategy: strategy,
    left: LIMIT,
    last: Nothing,
    rest: [],
    given: 0,
    asked: false,
    wanted: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
    failures: 0,
    forgotten: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55
  pure def expansionOf(element: int): List[Answer] =
    if (element == BROKEN) [Value(element), Panic, Value(element)] else [Value(element), Value(element)]

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State = {
    ...s,
    asked: false,
    wanted: false,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    receiver: how,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:75-76
  pure def wentOn(s: State): State =
    if (s.sender == Completed) ended(s, GotCompletion) else { ...s, asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:873-876
  pure def restarted(s: State): State =
    { ...s, left: LIMIT, last: Nothing, forgotten: s.got.length() }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:871-878
  pure def failed(before: State): State = {
    val s = { ...before, failures: before.failures + 1 }
    match s.strategy {
      | Stop => ended(s, GotCallbackFailure)
      | Resume => wentOn(s)
      | Restart => wentOn(restarted(s))
    }
  }

  // fraktor-added: `push(out, (element, context))`; the context is that of the last element given.
  pure def emitted(s: State, element: int): State =
    { ...s, wanted: false, got: s.got.append({ element: element, context: s.given }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:59-68
  pure def expanded(s: State): State =
    if (s.rest == []) wentOn(s)
    else match s.rest.head() {
      | Value(element) => {
          val after = emitted({ ...s, rest: s.rest.tail() }, element)
          if (after.rest == [] and s.sender == Completed) ended(after, GotCompletion) else after
        }
      | Panic => failed({ ...s, rest: s.rest.tail() })
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:864-879
  pure def limited(s: State, element: int): State =
    if (element == BAD) failed(s)
    else if (s.left >= 1) emitted({ ...s, left: s.left - 1 }, element)
    else ended(s, GotLimitFailure)

  // Without a last element the predicate is not called.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:42-70
  pure def compared(s: State, element: int): State =
    if (s.last == Nothing) emitted({ ...s, last: Element(element) }, element)
    else if (element == BAD) failed(s)
    else if (s.last == Element(element)) wentOn(s)
    else emitted({ ...s, last: Element(element) }, element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:53-57
  pure def pushed(before: State, element: int): State = {
    val s = { ...before, asked: false, given: before.given + 1 }
    match s.operator {
      | LimitWeighted => limited(s, element)
      | DropRepeated => compared(s, element)
      | MapConcat => if (element == BAD) failed(s) else expanded({ ...s, rest: expansionOf(element) })
    }
  }

  // fraktor-added: starts the stream of one operator under one strategy.
  action start(operator: Operator, strategy: Strategy): bool = all {
    state' = initialOf(operator, strategy),
    lastAction' = Start({ operator: operator, strategy: strategy }),
  }

  // fraktor-added: every operator under every strategy.
  action init: bool = {
    nondet operator = Set(LimitWeighted, DropRepeated, MapConcat).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(operator, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:80
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.wanted),
    val s = { ...state, wanted: true }
    state' = if (s.operator == MapConcat) expanded(s) else wentOn(s),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:864-868
  action senderGives(element: int): bool = all {
    state.asked,
    state.given < MAX_GIVEN,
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

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, BAD, BROKEN).oneOf()
    any { receiverAsks, senderGives(element), senderCompletes }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:39-53
  val onlyStopFails: bool =
    state.receiver == GotCallbackFailure iff (state.strategy == Stop and state.failures > 0)

  // An operator remembers exactly what it emitted since the last restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:58-62
  val onlyRestartForgets: bool = {
    val since = state.got.length() - state.forgotten
    and {
      state.operator == LimitWeighted implies state.left == LIMIT - since,
      state.operator == DropRepeated implies
        state.last == (if (since == 0) Nothing else Element(state.got[state.got.length() - 1].element)),
    }
  }

  // The demand of the receiver outlives a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:74-76
  val demandReachesTheSender: bool = state.asked == (state.wanted and state.sender == Sending)

  // Nothing behind the failure of an expansion reaches the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55
  val failureEndsTheExpansion: bool = state.operator == MapConcat implies
    1.to(MAX_GIVEN).forall(n => state.got.select(p => p == { element: BROKEN, context: n }).length() <= 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:70-78
  val invariant: bool = and {
    onlyStopFails,
    onlyRestartForgets,
    demandReachesTheSender,
    failureEndsTheExpansion,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:872
  run limitStopsTest = start(LimitWeighted, Stop)
    .then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:873
  run limitKeepsTheBudgetOnResumeTest = start(LimitWeighted, Resume)
    .then(receiverAsks).then(senderGives(1))
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(3)).expect(state.receiver == GotLimitFailure and state.got.length() == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:874-876
  run limitForgetsTheBudgetOnRestartTest = start(LimitWeighted, Restart)
    .then(receiverAsks).then(senderGives(1))
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 3, context: 3 }] and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:56-57
  run repeatedStopsTest = start(DropRepeated, Stop)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.got.length() == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:51-62
  run repeatedKeepsTheLastOnResumeTest = start(DropRepeated, Resume)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .then(senderGives(1)).expect(state.got.length() == 1 and state.asked and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala:64-75
  run repeatedForgetsTheLastOnRestartTest = start(DropRepeated, Restart)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .then(senderGives(1))
    .expect(state.got == [{ element: 1, context: 1 }, { element: 1, context: 3 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala:62-84
  run concatGoesOnAfterTheCallbackTest = start(MapConcat, Resume)
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(1)).then(receiverAsks)
    .expect(state.got == [{ element: 1, context: 2 }, { element: 1, context: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:73
  run brokenExpansionStopsTest = start(MapConcat, Stop)
    .then(receiverAsks).then(senderGives(BROKEN)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55-76
  run brokenExpansionResumesTest = start(MapConcat, Resume)
    .then(receiverAsks).then(senderGives(BROKEN)).then(receiverAsks).expect(state.asked and invariant)
    .then(senderGives(1)).then(receiverAsks)
    .expect(state.got.length() == 3 and state.got[2] == { element: 1, context: 2 } and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:55-76
  run brokenExpansionRestartsTest = start(MapConcat, Restart)
    .then(receiverAsks).then(senderGives(BROKEN)).then(receiverAsks).expect(state.asked and invariant)
    .then(senderGives(1)).expect(state.got.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:75-82
  run brokenExpansionCompletesBehindTheSenderTest = start(MapConcat, Resume)
    .then(receiverAsks).then(senderGives(BROKEN))
    .then(senderCompletes).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCompletion and state.got.length() == 1 and invariant)

  // Pekko keeps the failed iterator (`currentIterator`), so `hasNext` holds back the completion, and
  // nobody asks again, because the demand of the receiver has reached the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:70-82
  run brokenExpansionHoldsBackTheCompletionTest = start(MapConcat, Resume)
    .then(receiverAsks).then(senderGives(BROKEN)).then(receiverAsks).expect(state.asked and invariant)
    .then(senderCompletes)
    .expect(state.receiver == Receiving and state.wanted and state.got.length() == 1 and invariant)
}
