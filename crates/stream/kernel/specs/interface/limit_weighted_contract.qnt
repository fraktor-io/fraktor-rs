// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `limit(max)` and `limitWeighted(max)(costFn)` see.
//
// `limit(max)` is `limitWeighted(max)(_ => 1)`. The cost function throws for the element Bad. Every other
// element has a fixed cost, also a negative one and one that a `Long` can hardly hold.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:855-886, stream/src/main/scala/org/apache/pekko/stream/StreamLimitReachedException.scala:16, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1927-1953, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:371-381
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala:27-73, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitWeightedSpec.scala:27-74
// Differences: none.
module limit_weighted_contract {
  // fraktor-added: `Long.MaxValue`, the type of `n`, `left` and the costs (`Ops.scala:855-863`).
  pure val MAX_LONG = 9223372036854775807

  // fraktor-added: `Long.MinValue`.
  pure val MIN_LONG = -9223372036854775807 - 1

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // fraktor-added: the elements by their cost. Refund costs -1, and Huge costs `Long.MaxValue`.
  type Element = Free | One | Two | Refund | Huge | Bad

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // The limit failure carries the limit.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/StreamLimitReachedException.scala:16
  type Receiver =
    | Receiving
    | GotCompletion
    | GotSenderFailure
    | GotCostFailure
    | GotLimitFailure(int)
    | Left

  // `left` is what the operator keeps. `counted`, the elements whose cost was taken since the last restart,
  // `forgotten`, the length of `got` at that restart, and `failures` are for the invariants.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    strategy: Strategy,
    max: int,
    left: int,
    given: int,
    asked: bool,
    wanted: bool,
    got: List[Element],
    sender: Sender,
    receiver: Receiver,
    counted: int,
    forgotten: int,
    failures: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ max: int, strategy: Strategy })
    | ReceiverAsks
    | ReceiverLeaves
    | SenderGives({ element: Element })
    | SenderCompletes
    | SenderFails

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:863
  pure def initialOf(max: int, strategy: Strategy): State = {
    strategy: strategy,
    max: max,
    left: max,
    given: 0,
    asked: false,
    wanted: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
    counted: 0,
    forgotten: 0,
    failures: 0,
  }

  // `left -= costFn(elem)`, the difference of two `Long` values, which wraps around. No step in between leaves the
  // range of a `Long`, because the simulator of Quint computes with them as well.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:868
  pure def minus(left: int, cost: int): int =
    if (cost > 0 and left < MIN_LONG + cost) (left - MIN_LONG) + (MAX_LONG - cost) + 1
    else if (cost < 0 and left > MAX_LONG + cost) (left - MAX_LONG - cost) + MIN_LONG - 1
    else left - cost

  // fraktor-added: the cost function; it throws for Bad, which has no cost.
  pure def costOf(element: Element): int = match element {
    | Free => 0
    | One => 1
    | Two => 2
    | Refund => -1
    | Huge => MAX_LONG
    | Bad => 0
  }

  // fraktor-added: `completeStage` and `failStage` close both neighbours.
  pure def ended(s: State, how: Receiver): State = {
    ...s,
    asked: false,
    wanted: false,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    receiver: how,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:871-877
  pure def failed(before: State): State = {
    val s = { ...before, failures: before.failures + 1 }
    match s.strategy {
      | Stop => ended(s, GotCostFailure)
      | Resume => { ...s, asked: true }
      | Restart => { ...s, asked: true, left: s.max, counted: 0, forgotten: s.got.length() }
    }
  }

  // The failure of the limit is no exception, so the strategy has no say in it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:865-869
  pure def pushed(before: State, element: Element): State = {
    val s = { ...before, asked: false, given: before.given + 1 }
    if (element == Bad) failed(s)
    else {
      val after = { ...s, left: minus(s.left, costOf(element)), counted: s.counted + 1 }
      if (after.left >= 0) { ...after, wanted: false, got: s.got.append(element) }
      else ended(after, GotLimitFailure(s.max))
    }
  }

  // fraktor-added: starts the stream with one limit under one strategy.
  action start(max: int, strategy: Strategy): bool = all {
    state' = initialOf(max, strategy),
    lastAction' = Start({ max: max, strategy: strategy }),
  }

  // fraktor-added: every strategy, with limits around zero and the least `Long`.
  action init: bool = {
    nondet max = Set(MIN_LONG, -1, 0, 1, 2).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(max, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:880
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.wanted),
    state' = { ...state, wanted: true, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2160
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    state' = ended(state, Left),
    lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:865-879
  action senderGives(element: Element): bool = all {
    state.asked,
    state.given < MAX_GIVEN,
    state' = pushed(state, element),
    lastAction' = SenderGives({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Completed }, GotCompletion),
    lastAction' = SenderCompletes,
  }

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
    nondet element = Set(Free, One, Two, Refund, Huge, Bad).oneOf()
    any { receiverAsks, senderGives(element), streamEnds }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:871-877
  val onlyStopFails: bool =
    state.receiver == GotCostFailure iff (state.strategy == Stop and state.failures > 0)

  // The element that overdraws the budget is not among those that the receiver got.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:869
  val onlyAnOverdraftReachesTheLimit: bool =
    (state.receiver == GotLimitFailure(state.max)) iff (state.counted > 0 and state.left < 0)

  // Only a restart gives the budget back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:863-875
  val theBudgetPaysForWhatPassed: bool = {
    val passed = state.got.slice(state.forgotten, state.got.length())
    state.counted == passed.length() implies
      state.left == passed.foldl(state.max, (left, element) => minus(left, costOf(element)))
  }

  // The demand of the receiver outlives a failure of the cost function.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:873-876
  val demandReachesTheSender: bool = state.asked == (state.wanted and state.sender == Sending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:859-883
  val invariant: bool = and {
    onlyStopFails,
    onlyAnOverdraftReachesTheLimit,
    theBudgetPaysForWhatPassed,
    demandReachesTheSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala:28-34
  run emptySourceWithoutABudgetTest = start(0, Stop)
    .then(receiverAsks).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala:36-42
  run limitOfTheLengthTest = start(2, Stop)
    .then(receiverAsks).then(senderGives(One)).then(receiverAsks).then(senderGives(One))
    .then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [One, One] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala:52-62
  run moreElementsThanTheLimitTest = start(1, Stop)
    .then(receiverAsks).then(senderGives(One)).expect(state.got == [One] and invariant)
    .then(receiverAsks).then(senderGives(One))
    .expect(state.receiver == GotLimitFailure(1) and state.got == [One] and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala:64-72
  run negativeLimitTest = start(-1, Stop)
    .then(receiverAsks).then(senderGives(One))
    .expect(state.receiver == GotLimitFailure(-1) and state.got == [] and state.sender == Cancelled and invariant)

  // The first element meets the limit, not the start of the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:863-869
  run negativeLimitOfAnEmptySourceTest = start(-1, Stop)
    .then(receiverAsks).then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Without a budget even a free element does not pass.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:868-869
  run negativeLimitWithAFreeElementTest = start(-1, Stop)
    .then(receiverAsks).then(senderGives(Free)).expect(state.receiver == GotLimitFailure(-1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitWeightedSpec.scala:37-44
  run freeElementsPassTest = start(0, Stop)
    .then(receiverAsks).then(senderGives(Free)).then(receiverAsks).then(senderGives(Free))
    .then(receiverAsks).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.got == [Free, Free] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitWeightedSpec.scala:64-73
  run costsAboveTheLimitTest = start(2, Stop)
    .then(receiverAsks).then(senderGives(One)).then(receiverAsks).then(senderGives(Two))
    .expect(state.receiver == GotLimitFailure(2) and state.got == [One] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:868
  run negativeCostGivesBackTest = start(0, Stop)
    .then(receiverAsks).then(senderGives(Refund)).then(receiverAsks).then(senderGives(One))
    .expect(state.receiver == Receiving and state.got == [Refund, One] and invariant)
    .then(receiverAsks).then(senderGives(One)).expect(state.receiver == GotLimitFailure(0) and invariant)

  // `Long.MinValue - 1` is `Long.MaxValue`, so the element passes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:868-869
  run theBudgetWrapsAroundTest = start(MIN_LONG, Stop)
    .then(receiverAsks).then(senderGives(One)).expect(state.got == [One] and invariant)
    .then(receiverAsks).then(senderGives(Huge)).then(receiverAsks).then(senderGives(One))
    .expect(state.receiver == GotLimitFailure(MIN_LONG) and state.got == [One, Huge] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:872
  run costFailureStopsTest = start(1, Stop)
    .then(receiverAsks).then(senderGives(Bad))
    .expect(state.receiver == GotCostFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:873
  run resumeKeepsTheBudgetTest = start(1, Resume)
    .then(receiverAsks).then(senderGives(One))
    .then(receiverAsks).then(senderGives(Bad)).expect(state.asked and invariant)
    .then(senderGives(One)).expect(state.receiver == GotLimitFailure(1) and state.got == [One] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:874-876
  run restartGivesTheBudgetBackTest = start(1, Restart)
    .then(receiverAsks).then(senderGives(One))
    .then(receiverAsks).then(senderGives(Bad)).expect(state.asked and invariant)
    .then(senderGives(One)).expect(state.receiver == Receiving and state.got == [One, One] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:869
  run noStrategyResumesBehindTheLimitTest = start(0, Resume)
    .then(receiverAsks).then(senderGives(One)).expect(state.receiver == GotLimitFailure(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run senderFailsTest = start(1, Resume)
    .then(receiverAsks).then(senderFails).expect(state.receiver == GotSenderFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2160
  run receiverLeavesTest = start(1, Stop)
    .then(receiverAsks).then(receiverLeaves).expect(state.sender == Cancelled and invariant)
}
