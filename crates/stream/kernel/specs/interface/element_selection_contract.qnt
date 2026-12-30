// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which elements `collect`, `drop`, `take` and `zipWithIndex` let through, as the sender and the receiver
// of the stream see it, and when the operator asks the sender again or ends the stream by itself.
//
// `drop` and `take` get a signed count. The function of `collect` is partial: it is not defined for the
// element REFUSED, and it fails for the element BAD.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:231-274, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:353-402, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:30-46, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1764, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2344, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2380, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3389
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:30-54, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala:27-46, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala:35-56, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithIndexSpec.scala:42-57
// Differences: none.
module element_selection_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:38
  pure val REFUSED = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:43
  pure val BAD = 9

  // fraktor-added: what the function of `collect` adds to an element that it is defined for.
  pure val RAISE = 4

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1764
  type Operator = Collect(Strategy) | Drop(int) | Take(int) | ZipWithIndex

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:257-259
  type Receiver = Receiving | GotCompletion | GotCallbackFailure

  // `context` is the index that `zipWithIndex` gives. For the other operators it is the number of the
  // element that the sender gave, from 1.
  // fraktor-added: what the receiver got.
  type Pair = { element: int, context: int }

  // `left` counts for `drop` and `take`, `index` for `zipWithIndex`. `given` is for the invariants.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    left: int,
    index: int,
    given: List[int],
    asked: bool,
    got: List[Pair],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator })
    | ReceiverAsks
    | SenderGives({ element: int })
    | SenderCompletes
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:358
  pure def countOf(operator: Operator): int = match operator {
    | Collect(_) => 0
    | Drop(count) => count
    | Take(count) => count
    | ZipWithIndex => 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:358
  pure def initialOf(operator: Operator): State = {
    operator: operator,
    left: countOf(operator),
    index: 0,
    given: [],
    asked: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State =
    { ...s, asked: false, sender: if (s.sender == Sending) Cancelled else s.sender, receiver: how }

  // fraktor-added: `push(out, ...)`; `s.asked` is false already.
  pure def emitted(s: State, element: int, context: int): State =
    { ...s, got: s.got.append({ element: element, context: context }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:257-265
  pure def failed(s: State, strategy: Strategy): State =
    if (strategy == Stop) ended(s, GotCallbackFailure) else { ...s, asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:245-266
  pure def collected(s: State, strategy: Strategy, element: int): State =
    if (element == BAD) failed(s, strategy)
    else if (element == REFUSED) { ...s, asked: true }
    else emitted(s, element + RAISE, s.given.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:389-394
  pure def dropped(s: State, element: int): State =
    if (s.left > 0) { ...s, left: s.left - 1, asked: true }
    else emitted(s, element, s.given.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:360-366
  pure def taken(s: State, element: int): State = {
    val after = { ...emitted(s, element, s.given.length()), left: s.left - 1 }
    if (after.left <= 0) ended(after, GotCompletion) else after
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:38-41
  pure def indexed(s: State, element: int): State =
    { ...emitted(s, element, s.index), index: s.index + 1 }

  // fraktor-added: `onPush` of the operator.
  pure def pushed(s: State, element: int): State = match s.operator {
    | Collect(strategy) => collected(s, strategy, element)
    | Drop(_) => dropped(s, element)
    | Take(_) => taken(s, element)
    | ZipWithIndex => indexed(s, element)
  }

  // `take` does not ask the sender when nothing is left to take. It completes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:368-371
  pure def pulled(s: State): State = match s.operator {
    | Collect(_) => { ...s, asked: true }
    | Drop(_) => { ...s, asked: true }
    | Take(_) => if (s.left > 0) { ...s, asked: true } else ended(s, GotCompletion)
    | ZipWithIndex => { ...s, asked: true }
  }

  // Whether the element with the number `position` goes through, told from the elements alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:33
  pure def passes(operator: Operator, element: int, position: int): bool = match operator {
    | Collect(_) => element != REFUSED and element != BAD
    | Drop(count) => position > count
    | Take(count) => position <= count
    | ZipWithIndex => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:33
  pure def outputOf(operator: Operator, element: int, position: int): Pair = match operator {
    | Collect(_) => { element: element + RAISE, context: position }
    | Drop(_) => { element: element, context: position }
    | Take(_) => { element: element, context: position }
    | ZipWithIndex => { element: element, context: position - 1 }
  }

  // fraktor-added: everything that has to come out for `given`.
  pure def outputsOf(operator: Operator, given: List[int]): List[Pair] =
    given.foldl({ position: 1, out: [] }, (seen, element) => {
      position: seen.position + 1,
      out:
        if (passes(operator, element, seen.position)) seen.out.append(outputOf(operator, element, seen.position))
        else seen.out,
    }).out

  // fraktor-added: starts the stream with one operator.
  action start(operator: Operator): bool = all {
    state' = initialOf(operator),
    lastAction' = Start({ operator: operator }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala:33
  action init: bool = {
    nondet operator = Set(
      Collect(Stop), Collect(Resume), Collect(Restart),
      Drop(-1), Drop(0), Drop(1), Drop(2),
      Take(-1), Take(0), Take(1), Take(2),
      ZipWithIndex
    ).oneOf()
    start(operator)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:268
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.asked),
    state' = pulled(state),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:245-266
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = pushed({ ...state, asked: false, given: state.given.append(element) }, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala:45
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
    nondet element = Set(1, REFUSED, 3, BAD).oneOf()
    any { receiverAsks, senderGives(element), senderCompletes, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:30-54
  val onlyTheSelectedElementsPass: bool = state.got == outputsOf(state.operator, state.given)

  // The end does not wait for another demand, and nothing is asked for that would not be emitted.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:360-371
  val takeEndsWithItsLastElement: bool = match state.operator {
    | Collect(_) => true
    | Drop(_) => true
    | Take(count) => and {
        state.asked implies state.got.length() < count,
        (count > 0 and state.got.length() == count) implies state.receiver == GotCompletion,
      }
    | ZipWithIndex => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:257-265
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.operator == Collect(Stop) and state.given.select(element => element == BAD) != [])

  // The sender is cancelled by a failure, or by `take` after exactly the elements that it needs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:257-259
  val onlyTheOperatorCancels: bool = state.sender == Cancelled implies match state.operator {
    | Collect(_) => state.receiver == GotCallbackFailure
    | Drop(_) => false
    | Take(count) => state.given.length() == (if (count > 0) count else 0)
    | ZipWithIndex => false
  }

  // An element that does not go through leaves the demand open, so the operator asks the sender again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:253
  val silenceAsksAgain: bool =
    (state.receiver == Receiving and not(state.asked) and state.given != []) implies
      passes(state.operator, state.given[state.given.length() - 1], state.given.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:231-402
  val invariant: bool = and {
    onlyTheSelectedElementsPass,
    takeEndsWithItsLastElement,
    onlyStopFails,
    onlyTheOperatorCancels,
    silenceAsksAgain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:30-40
  run collectSkipsWhatItIsNotDefinedForTest = start(Collect(Stop))
    .then(receiverAsks).then(senderGives(REFUSED)).expect(state.asked and state.got == [] and invariant)
    .then(senderGives(1)).expect(state.got == [{ element: 5, context: 2 }] and invariant)
    .then(senderCompletes).then(idle).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala:42-54
  run collectGoesOnAfterRestartTest = start(Collect(Restart))
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(BAD))
    .expect(state.asked and invariant)
    .then(senderGives(3))
    .expect(state.got == [{ element: 5, context: 1 }, { element: 7, context: 3 }] and invariant)
    .then(receiverAsks).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:260-265
  run collectGoesOnAfterResumeTest = start(Collect(Resume))
    .then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(3)).expect(state.got == [{ element: 7, context: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:257-259
  run collectStopsTest = start(Collect(Stop))
    .then(receiverAsks).then(senderGives(BAD))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala:27-36
  run dropSkipsTheFirstElementsTest = start(Drop(2))
    .then(receiverAsks).then(senderGives(1)).then(senderGives(1)).expect(state.asked and state.got == [] and invariant)
    .then(senderGives(3)).expect(state.got == [{ element: 3, context: 3 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala:38-46
  run dropOfANegativeCountDropsNothingTest = start(Drop(-1))
    .then(receiverAsks).then(senderGives(1)).expect(state.got == [{ element: 1, context: 1 }] and invariant)
    .then(receiverAsks).then(senderGives(3)).expect(state.got.length() == 2 and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala:35-44
  run takeCompletesWithItsLastElementTest = start(Take(2))
    .then(receiverAsks).then(senderGives(1)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).then(senderGives(3))
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and state.got.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala:53-54
  run takeOfZeroCompletesWithoutTheSenderTest = start(Take(0))
    .expect(state.receiver == Receiving and invariant)
    .then(receiverAsks)
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and state.given == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala:46-51
  run takeOfANegativeCountTakesNothingTest = start(Take(-1))
    .then(receiverAsks)
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithIndexSpec.scala:42-57
  run zipWithIndexCountsFromZeroTest = start(ZipWithIndex)
    .then(receiverAsks).then(senderGives(1)).then(receiverAsks).then(senderGives(3))
    .expect(state.got == [{ element: 1, context: 0 }, { element: 3, context: 1 }] and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)
}
