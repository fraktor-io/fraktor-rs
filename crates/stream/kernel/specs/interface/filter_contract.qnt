// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `Flow.filter` and `Flow.filterNot` see. The operator asks its sender
// from the start. It drops elements without a demand of the receiver and holds the first one that passes until
// the receiver asks. Meanwhile it does not ask, and a completion waits behind the held element.
//
// The predicate fails for the element BAD, under each directive of the supervision strategy.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:93-141, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1569-1595
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:35-109
// Differences: none.
module filter_contract {
  // fraktor-added: the predicate is true for the elements above this one.
  pure val LIMIT = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:66
  pure val BAD = 9

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1569-1595
  type Operator = Filter | FilterNot

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:102
  type Buffer = Nothing | Holding(int)

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // fraktor-added: how the stream ended for the receiver. `Left` is its own cancellation.
  type Receiver = Receiving | GotCompletion | GotCallbackFailure | GotSenderFailure | Left

  // `given`, `buffer` and `demand` are not visible to a neighbour of the operator.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    strategy: Strategy,
    buffer: Buffer,
    demand: bool,
    given: List[int],
    asked: bool,
    got: List[int],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, strategy: Strategy })
    | ReceiverAsks
    | ReceiverCancels
    | SenderGives({ element: int })
    | SenderGivesTheLast({ element: int })
    | SenderCompletes
    | SenderFails
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:102-105
  pure def initialOf(operator: Operator, strategy: Strategy): State = {
    operator: operator,
    strategy: strategy,
    buffer: Nothing,
    demand: false,
    given: [],
    asked: true,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1569-1595
  pure def passes(operator: Operator, element: int): bool = match operator {
    | Filter => element > LIMIT
    | FilterNot => not(element > LIMIT)
  }

  // fraktor-added: the end of the stage closes both neighbours, and one that has ended by itself stays so.
  pure def ended(s: State, how: Receiver): State =
    { ...s, asked: false, demand: false, sender: if (s.sender == Sending) Cancelled else s.sender, receiver: how }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:111-112
  pure def emitted(s: State, element: int): State =
    { ...s, demand: false, asked: true, got: s.got.append(element) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:113-116
  pure def held(s: State, element: int): State = { ...s, buffer: Holding(element) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:117
  pure def dropped(s: State): State = { ...s, asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:119-122
  pure def failed(s: State): State = match s.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...s, asked: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-124
  pure def pushed(s: State, element: int): State = {
    val taken = { ...s, asked: false, given: s.given.append(element) }
    if (element == BAD) failed(taken)
    else if (not(passes(s.operator, element))) dropped(taken)
    else if (s.demand) emitted(taken, element)
    else held(taken, element)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:137-139
  pure def finished(s: State): State = {
    val after = { ...s, asked: false, sender: Completed }
    if (s.receiver == Receiving and s.buffer == Nothing) ended(after, GotCompletion) else after
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:126-135
  pure def pulled(s: State): State = match s.buffer {
    | Nothing => { ...s, demand: true }
    | Holding(element) => {
        val after = { ...emitted(s, element), buffer: Nothing }
        if (s.sender == Sending) after else ended(after, GotCompletion)
      }
  }

  // The elements that the receiver has to get of `given`, told from the elements alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1552-1595
  pure def passing(operator: Operator, given: List[int]): List[int] =
    given.select(element => element != BAD and ((element > LIMIT) iff (operator == Filter)))

  // fraktor-added: starts the stream of one operator under one strategy.
  action start(operator: Operator, strategy: Strategy): bool = all {
    state' = initialOf(operator, strategy),
    lastAction' = Start({ operator: operator, strategy: strategy }),
  }

  // fraktor-added: every operator and every strategy.
  action init: bool = {
    nondet operator = Set(Filter, FilterNot).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(operator, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:126-135
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.demand),
    state' = pulled(state),
    lastAction' = ReceiverAsks,
  }

  // The held element is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = ended(state, Left),
    lastAction' = ReceiverCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-124
  action senderGives(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = pushed(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // The sender completes together with its last element, so the operator asks an outlet that has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  action senderGivesTheLast(element: int): bool = all {
    state.asked,
    state.given.length() < MAX_GIVEN,
    state' = finished({ ...pushed(state, element), sender: Completed }),
    lastAction' = SenderGivesTheLast({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:137-139
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = finished(state),
    lastAction' = SenderCompletes,
  }

  // The held element is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Failed }, GotSenderFailure),
    lastAction' = SenderFails,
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
    any {
      receiverAsks, receiverCancels, senderGives(element), senderGivesTheLast(element), senderCompletes, senderFails,
      idle,
    }
  }

  // Up to a completion the receiver has got every passing element in order, except the held one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-139
  val onlyPassingElementsArrive: bool = Set(Receiving, GotCompletion).contains(state.receiver) implies {
    val waiting = match state.buffer {
      | Nothing => []
      | Holding(element) => [element]
    }
    state.got.concat(waiting) == passing(state.operator, state.given)
  }

  // A demand of the receiver plays no part.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:105-134
  val asksUnlessItHolds: bool =
    (state.sender == Sending and state.receiver == Receiving) implies (state.asked iff state.buffer == Nothing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:110-116
  val holdsOnlyWithoutDemand: bool = state.demand implies state.buffer == Nothing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:126-139
  val completionWaitsOnlyForTheHeldElement: bool = and {
    state.receiver == GotCompletion implies (state.sender == Completed and state.buffer == Nothing),
    (state.sender == Completed and state.receiver == Receiving) implies state.buffer != Nothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  val aFailureOfTheSenderDoesNotWait: bool = state.sender == Failed iff state.receiver == GotSenderFailure

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:119-122
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.strategy == Stop and state.given.indices().exists(i => state.given[i] == BAD))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:93-141
  val invariant: bool = and {
    onlyPassingElementsArrive,
    asksUnlessItHolds,
    holdsOnlyWithoutDemand,
    completionWaitsOnlyForTheHeldElement,
    aFailureOfTheSenderDoesNotWait,
    onlyStopFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:74-95
  run dropsWithoutDemandAndHoldsOneTest = start(Filter, Stop).expect(state.asked and invariant)
    .then(senderGives(1)).then(senderGives(2)).expect(state.asked and invariant)
    .then(senderGives(3)).expect(not(state.asked) and state.got == [] and invariant)
    .then(receiverAsks).expect(state.asked and state.got == [3] and invariant)
    .then(senderGives(4)).expect(not(state.asked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:92-95
  run completionWaitsForTheHeldElementTest = start(Filter, Stop)
    .then(senderGives(3)).then(senderCompletes).expect(state.receiver == Receiving and state.got == [] and invariant)
    .then(receiverAsks).then(idle).expect(state.receiver == GotCompletion and state.got == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:96-98
  run completesWithoutDemandTest = start(Filter, Stop)
    .then(senderGives(1)).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:96-98
  run completesWithTheLastDroppedElementTest = start(Filter, Stop)
    .then(senderGivesTheLast(1)).expect(state.receiver == GotCompletion and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:110-139
  run lastElementArrivesOnDemandTest = start(Filter, Stop)
    .then(receiverAsks).then(senderGivesTheLast(3))
    .expect(state.receiver == GotCompletion and state.got == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:126-139
  run lastElementIsHeldTest = start(Filter, Stop)
    .then(senderGivesTheLast(3)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.receiver == GotCompletion and state.got == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:43-58
  run oneDemandOutlivesTheDroppedElementsTest = start(Filter, Stop)
    .then(receiverAsks).then(senderGives(1)).then(senderGives(2)).then(senderGives(4))
    .expect(state.got == [4] and state.asked and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:102-109
  run filterNotKeepsTheOthersTest = start(FilterNot, Stop)
    .then(receiverAsks).then(senderGives(3)).then(senderGives(1)).expect(state.got == [1] and state.asked and invariant)
    .then(senderGives(2)).expect(not(state.asked) and invariant)
    .then(receiverAsks).expect(state.got == [1, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:60-72
  run resumeDropsTheFailedElementTest = start(Filter, Resume)
    .then(receiverAsks).then(senderGives(3)).then(receiverAsks).then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(4)).expect(state.got == [3, 4] and invariant)

  // The predicate fails without a demand here, and the next element is held as usual.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:119-122
  run restartDropsTheFailedElementTest = start(FilterNot, Restart)
    .then(senderGives(BAD)).expect(state.asked and invariant)
    .then(senderGives(1)).expect(not(state.asked) and invariant)
    .then(receiverAsks).expect(state.got == [1] and state.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:120-121
  run stopFailsTheStreamTest = start(Filter, Stop)
    .then(senderGives(BAD)).expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // The sender has completed by itself when the predicate fails for its last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:119-122
  run stopFailsOnTheLastElementTest = start(Filter, Stop)
    .then(senderGivesTheLast(BAD)).expect(state.receiver == GotCallbackFailure and state.sender == Completed and invariant)

  // The operator asks the ended sender again, which does nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  run resumeCompletesOnTheLastElementTest = start(Filter, Resume)
    .then(senderGivesTheLast(BAD)).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run failureOvertakesTheHeldElementTest = start(Filter, Stop)
    .then(senderGives(3)).then(senderFails).expect(state.receiver == GotSenderFailure and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  run cancellationWhileHoldingTest = start(Filter, Stop)
    .then(senderGives(3)).then(receiverCancels).expect(state.sender == Cancelled and state.got == [] and invariant)
}
