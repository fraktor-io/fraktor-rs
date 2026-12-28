// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A `FlowWithContext` with a side sink: `alsoTo`, `alsoToContext`, `wireTap` and `wireTapContext`.
//
// The sender gives the elements 1, 2 and so on, each with a context of its own. The main receiver gets
// every pair, and the side sink gets one part of a pair. The value that the stream materializes is the
// one of the flow, combined with that of a flow behind it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:145-179, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3918-3926, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:4032-4040, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:693-755, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:790-837
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:47-60, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:176-259, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala:276-303, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:26-67
// Differences: none.
module with_context_side_sink_contract {
  // fraktor-added: the context of an element is the element and CONTEXT.
  pure val CONTEXT = 10

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // fraktor-added: the materialized value of the flow in front of the operator.
  pure val FLOW_VALUE = 7

  // fraktor-added: the materialized value of the side sink.
  pure val SINK_VALUE = 8

  // fraktor-added: the materialized value of the flow behind the operator.
  pure val NEXT_VALUE = 9

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:149-163
  type Operator = AlsoTo | AlsoToContext | WireTap | WireTapContext

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // fraktor-added: how the main receiver or the side sink ended, by itself (`Left`) or not.
  type Receiver = Receiving | GotCompletion | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:793
  type Pending = Nothing | Element(int)

  // fraktor-added: an element and its context.
  type Pair = { element: int, context: int }

  // fraktor-added: one record for the operator and its three neighbours.
  type State = {
    operator: Operator,
    values: { flow: int, next: int },
    given: int,
    asked: bool,
    mainWants: bool,
    sideWants: bool,
    pending: Pending,
    mainGot: List[Pair],
    sideGot: List[int],
    sender: Sender,
    main: Receiver,
    side: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator })
    | MainAsks
    | SideAsks
    | SenderGives
    | SenderCompletes
    | MainLeaves
    | SideLeaves

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The value of the side sink is not kept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:145-179
  pure def initialOf(operator: Operator): State = {
    operator: operator,
    values: { flow: FLOW_VALUE, next: NEXT_VALUE },
    given: 0,
    asked: false,
    mainWants: false,
    sideWants: false,
    pending: Nothing,
    mainGot: [],
    sideGot: [],
    sender: Sending,
    main: Receiving,
    side: Receiving,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:149-157
  pure def holdsBack(operator: Operator): bool = operator == AlsoTo or operator == AlsoToContext

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:150-163
  pure def partOf(operator: Operator, element: int): int =
    if (operator == AlsoToContext or operator == WireTapContext) element + CONTEXT else element

  // fraktor-added: `completeStage` and `cancelStage` without a failure close all neighbours.
  pure def ended(s: State): State = {
    ...s,
    asked: false,
    mainWants: false,
    sideWants: false,
    pending: Nothing,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    main: if (s.main == Receiving) GotCompletion else s.main,
    side: if (s.side == Receiving) GotCompletion else s.side,
  }

  // `Broadcast` waits for both receivers, `WireTap` for the main one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:719-734
  pure def pulled(s: State): State =
    { ...s, asked: s.asked or (s.mainWants and (s.sideWants or not(holdsBack(s.operator)))) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:797-801
  pure def pushed(before: State): State = {
    val element = before.given + 1
    val pair = { element: element, context: element + CONTEXT }
    val s = { ...before, given: element, asked: false, mainWants: false, mainGot: before.mainGot.append(pair) }
    if (s.side == Left) s
    else if (s.sideWants)
      { ...s, sideWants: false, sideGot: s.sideGot.append(partOf(s.operator, element)) }
    else { ...s, pending: Element(element) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:816-822
  pure def sidePulled(s: State): State = match s.pending {
    | Element(element) => { ...s, pending: Nothing, sideGot: s.sideGot.append(partOf(s.operator, element)) }
    | Nothing => pulled({ ...s, sideWants: true })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-833
  pure def sideLeft(before: State): State = {
    val s = { ...before, side: Left, sideWants: false, pending: Nothing }
    if (holdsBack(s.operator)) ended(s) else s
  }

  // fraktor-added: starts the stream of one operator.
  action start(operator: Operator): bool = all {
    state' = initialOf(operator),
    lastAction' = Start({ operator: operator }),
  }

  // fraktor-added: every operator.
  action init: bool = {
    nondet operator = Set(AlsoTo, AlsoToContext, WireTap, WireTapContext).oneOf()
    start(operator)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:731-734
  action mainAsks: bool = all {
    state.main == Receiving,
    not(state.mainWants),
    state' = pulled({ ...state, mainWants: true }),
    lastAction' = MainAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:816
  action sideAsks: bool = all {
    state.side == Receiving,
    not(state.sideWants),
    state' = sidePulled(state),
    lastAction' = SideAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:701-710
  action senderGives: bool = all {
    state.asked,
    state.given < MAX_GIVEN,
    state' = pushed(state),
    lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:33-34
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Completed }),
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:808-809
  action mainLeaves: bool = all {
    state.main == Receiving,
    state' = ended({ ...state, main: Left }),
    lastAction' = MainLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825
  action sideLeaves: bool = all {
    state.side == Receiving,
    state' = sideLeft(state),
    lastAction' = SideLeaves,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { mainAsks, sideAsks, senderGives, senderCompletes, mainLeaves, sideLeaves }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:191-196
  val mainGetsEveryPair: bool = and {
    state.mainGot.length() == state.given,
    state.mainGot.indices().forall(i => state.mainGot[i] == { element: i + 1, context: i + 1 + CONTEXT }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:197-259
  val sideGetsItsPart: bool = and {
    state.sideGot.indices().forall(i =>
      partOf(state.operator, 1) <= state.sideGot[i] and state.sideGot[i] <= partOf(state.operator, state.given)),
    holdsBack(state.operator) implies state.sideGot.length() == state.given,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala:287-294
  val onlyAlsoToEndsWithTheSide: bool = state.main != Left implies
    ((state.main == GotCompletion) iff
      (state.sender == Completed or (state.side == Left and holdsBack(state.operator))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:37-48
  val onlyAlsoToHoldsBack: bool = state.asked ==
    (state.mainWants and (state.sideWants or not(holdsBack(state.operator))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:58
  val theValueIsThatOfTheFlows: bool = state.values == { flow: FLOW_VALUE, next: NEXT_VALUE }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:145-179
  val invariant: bool = and {
    mainGetsEveryPair,
    sideGetsItsPart,
    onlyAlsoToEndsWithTheSide,
    onlyAlsoToHoldsBack,
    theValueIsThatOfTheFlows,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:176-198
  run alsoToWaitsForBothTest = start(AlsoTo)
    .then(mainAsks).expect(not(state.asked) and invariant)
    .then(sideAsks).then(senderGives).expect(state.sideGot == [1] and invariant)
    .then(sideAsks).expect(not(state.asked) and invariant)
    .then(mainAsks).then(senderGives).then(senderCompletes)
    .expect(state.sideGot == [1, 2] and state.main == GotCompletion and state.side == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:200-219
  run alsoToContextGivesTheContextTest = start(AlsoToContext)
    .then(mainAsks).then(sideAsks).then(senderGives)
    .expect(state.sideGot == [11] and state.mainGot == [{ element: 1, context: 11 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala:287-294
  run alsoToEndsWithTheSideTest = start(AlsoTo)
    .then(mainAsks).then(sideLeaves)
    .expect(state.sender == Cancelled and state.main == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala:296-303
  run alsoToEndsWithTheMainTest = start(AlsoToContext)
    .then(sideAsks).then(mainLeaves)
    .expect(state.sender == Cancelled and state.side == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:37-48
  run tapKeepsTheLastElementTest = start(WireTap)
    .then(mainAsks).expect(state.asked and invariant).then(senderGives)
    .then(mainAsks).then(senderGives).expect(state.sideGot == [] and invariant)
    .then(sideAsks).expect(state.sideGot == [2] and invariant)
    .then(sideAsks).then(mainAsks).then(senderGives)
    .expect(state.sideGot == [2, 3] and state.mainGot.length() == 3 and invariant)
    .then(senderCompletes).expect(state.side == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:241-259
  run tapContextGivesTheContextTest = start(WireTapContext)
    .then(sideAsks).then(mainAsks).then(senderGives).expect(state.sideGot == [11] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:59-66
  run tapGoesOnWithoutTheSideTest = start(WireTapContext)
    .then(mainAsks).then(sideLeaves).expect(state.asked and state.main == Receiving and invariant)
    .then(senderGives).expect(state.mainGot.length() == 1 and state.sideGot == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:51-57
  run tapEndsWithTheMainTest = start(WireTap)
    .then(sideAsks).then(mainLeaves)
    .expect(state.sender == Cancelled and state.side == GotCompletion and invariant)
}
