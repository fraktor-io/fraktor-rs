// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// `wireTap` of a flow or a source, with a sink and with a procedure.
//
// `wireTap(f)` is `wireTap(Sink.foreach(f))`, so both forms run the same junction. It gives each element to the
// main receiver first and to the tap after that. A tap that does not ask misses elements, all but the last one,
// and a tap that ends, by itself or because its procedure throws, leaves the main receiver alone.
//
// The sender gives the elements 1, 2 and so on. The main receiver and a side sink ask only when the model says
// so. The sink of a procedure asks by itself. All stages run in one interpreter.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1139-1140, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:4032-4040, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:784-838, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-86, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:442-476
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:29-59, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:26-66, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:39-53
// Differences: none.
module wire_tap_contract {
  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // A sink that the user passes, a procedure that may throw, or one that may return an error, which stands for
  // a thrown exception.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1139
  type Tap = SideSink | Procedure | FallibleProcedure

  // What the decider answers for a procedure that throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  type Strategy = Stop | Resume | Restart

  // The stages between the sender and the main receiver: the junction and the side sink, or the junction, the
  // `map` that calls the procedure and `Sink.ignore`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344
  type Stages = JunctionAndSideSink | JunctionMapAndIgnore | OtherStages

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:793
  type Pending = Nothing | Element(int)

  // fraktor-added: who has got an element. A procedure gets it when it is called.
  type Who = Main | Beside

  // fraktor-added: one element that has arrived.
  type Arrival = { who: Who, element: int }

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // fraktor-added: how the main receiver or the tap ended, by itself (`Left`) or not. Nobody sees how the stages
  // of a procedure end, only that they have stopped.
  type Receiver = Receiving | GotCompletion | GotFailure | Left | Stopped

  // fraktor-added: one record for the operator and its three neighbours. `throwsAt` is the element for which the
  // procedure throws, or 0.
  type State = {
    tap: Tap,
    strategy: Strategy,
    throwsAt: int,
    stages: Stages,
    given: int,
    asked: bool,
    mainWants: bool,
    tapWants: bool,
    pending: Pending,
    arrivals: List[Arrival],
    sender: Sender,
    main: Receiver,
    beside: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ tap: Tap, strategy: Strategy, throwsAt: int })
    | MainAsks
    | SideAsks
    | SenderGives
    | SenderCompletes
    | SenderFails
    | MainLeaves
    | SideLeaves
    | SideFails

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // `Sink.ignore` asks when it starts, and `map` passes that on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:453
  pure def initialOf(tap: Tap, strategy: Strategy, throwsAt: int): State = {
    tap: tap,
    strategy: strategy,
    throwsAt: throwsAt,
    stages: if (tap == SideSink) JunctionAndSideSink else JunctionMapAndIgnore,
    given: 0,
    asked: false,
    mainWants: false,
    tapWants: tap != SideSink,
    pending: Nothing,
    arrivals: [],
    sender: Sending,
    main: Receiving,
    beside: Receiving,
  }

  // fraktor-added: closes what is still open, with `end` for the receivers.
  pure def ended(s: State, end: Receiver): State = {
    ...s,
    asked: false,
    mainWants: false,
    tapWants: false,
    pending: Nothing,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    main: if (s.main == Receiving) end else s.main,
    beside: if (s.beside != Receiving) s.beside else if (s.tap == SideSink) end else Stopped,
  }

  // Pekko asks `isAvailable(outTap)`, which is false for a closed port.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-834
  pure def withoutTap(s: State, end: Receiver): State = { ...s, beside: end, tapWants: false, pending: Nothing }

  // The tap gets an element. The sink of a procedure asks for the next one, also after `Resume` and `Restart`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  pure def tapped(s: State, element: int): State = {
    val got = { ...s, tapWants: s.tap != SideSink, arrivals: s.arrivals.append({ who: Beside, element: element }) }
    if (element == s.throwsAt and s.strategy == Stop) withoutTap(got, Stopped) else got
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:795-803
  pure def pushed(before: State): State = {
    val element = before.given + 1
    val s = {
      ...before,
      given: element,
      asked: false,
      mainWants: false,
      arrivals: before.arrivals.append({ who: Main, element: element }),
    }
    if (s.beside != Receiving) s
    else if (s.tapWants) tapped(s, element)
    else { ...s, pending: Element(element) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:816-823
  pure def sidePulled(s: State): State = match s.pending {
    | Element(element) => tapped({ ...s, pending: Nothing }, element)
    | Nothing => { ...s, tapWants: true }
  }

  // Starts one stream. Only a procedure throws, and the strategy matters only then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1139-1140
  action start(tap: Tap, strategy: Strategy, throwsAt: int): bool = all {
    throwsAt == 0 implies strategy == Stop,
    tap == SideSink implies throwsAt == 0,
    state' = initialOf(tap, strategy, throwsAt),
    lastAction' = Start({ tap: tap, strategy: strategy, throwsAt: throwsAt }),
  }

  // fraktor-added: every tap that `start` allows.
  action init: bool = {
    nondet tap = Set(SideSink, Procedure, FallibleProcedure).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    nondet throwsAt = Set(0, 1, 2).oneOf()
    start(tap, strategy, throwsAt)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:804-806
  action mainAsks: bool = all {
    state.main == Receiving,
    not(state.mainWants),
    state' = { ...state, mainWants: true, asked: true },
    lastAction' = MainAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:816-823
  action sideAsks: bool = all {
    state.tap == SideSink,
    state.beside == Receiving,
    not(state.tapWants),
    state' = sidePulled(state),
    lastAction' = SideAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:795-803
  action senderGives: bool = all {
    state.asked,
    state.given < MAX_GIVEN,
    state' = pushed(state),
    lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:33-34
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Completed }, GotCompletion),
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:43-53
  action senderFails: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Failed }, GotFailure),
    lastAction' = SenderFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:808-810
  action mainLeaves: bool = all {
    state.main == Receiving,
    state' = ended({ ...state, main: Left }, GotCompletion),
    lastAction' = MainLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-834
  action sideLeaves: bool = all {
    state.tap == SideSink,
    state.beside == Receiving,
    state' = withoutTap(state, Left),
    lastAction' = SideLeaves,
  }

  // The junction ignores the cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-834
  action sideFails: bool = all {
    state.tap == SideSink,
    state.beside == Receiving,
    state' = withoutTap(state, Left),
    lastAction' = SideFails,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    mainAsks, sideAsks, senderGives, senderCompletes, senderFails, mainLeaves, sideLeaves, sideFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:4034-4040
  val procedureRunsBehindTheJunction: bool =
    state.stages == (if (state.tap == SideSink) JunctionAndSideSink else JunctionMapAndIgnore)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:59-66
  val mainGetsEveryElement: bool = {
    val got = state.arrivals.select(arrival => arrival.who == Main)
    got.length() == state.given and got.indices().forall(i => got[i].element == i + 1)
  }

  // The main receiver has every element before the tap has it, and the tap gets none twice.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:797-799
  val tapComesAfterTheMain: bool = state.arrivals.indices().forall(i => state.arrivals[i].who == Beside implies and {
    state.arrivals.slice(0, i).select(earlier => earlier == { ...state.arrivals[i], who: Main }).length() == 1,
    state.arrivals.slice(0, i).select(earlier => earlier == state.arrivals[i]).length() == 0,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:37-49
  val tapNeverHoldsBack: bool = state.asked == state.mainWants

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:37-49
  val onlyTheLastElementWaits: bool = match state.pending {
    | Element(element) => element == state.given
    | Nothing => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:55-59
  val onlyTheSenderEndsTheMain: bool = (state.main == Receiving or state.main == Left) or
    (state.main == GotCompletion and state.sender == Completed) or
    (state.main == GotFailure and state.sender == Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:29-34
  val procedureIsCalledUntilItStops: bool = state.tap != SideSink implies {
    val stopsAt = if (state.throwsAt > 0 and state.strategy == Stop) state.throwsAt else MAX_GIVEN
    state.arrivals.select(arrival => arrival.who == Beside).length() ==
      (if (state.given < stopsAt) state.given else stopsAt)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  val onlyStopDetachesTheProcedure: bool = (state.tap != SideSink and state.sender == Sending) implies
    ((state.beside == Stopped) iff (state.strategy == Stop and state.throwsAt > 0 and state.given >= state.throwsAt))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:784-838
  val invariant: bool = and {
    procedureRunsBehindTheJunction,
    mainGetsEveryElement,
    tapComesAfterTheMain,
    tapNeverHoldsBack,
    onlyTheLastElementWaits,
    onlyTheSenderEndsTheMain,
    procedureIsCalledUntilItStops,
    onlyStopDetachesTheProcedure,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:29-34
  run procedureIsCalledAfterTheMainTest = start(Procedure, Stop, 0)
    .then(mainAsks).then(senderGives)
    .expect(state.arrivals == [{ who: Main, element: 1 }, { who: Beside, element: 1 }] and invariant)
    .then(mainAsks).then(senderGives).then(senderCompletes)
    .expect(state.arrivals.length() == 4 and state.main == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:36-41
  run emptyStreamCompletesTest = start(Procedure, Stop, 0)
    .then(mainAsks).then(senderCompletes)
    .expect(state.arrivals == [] and state.main == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:43-53
  run firstErrorReachesTheMainTest = start(FallibleProcedure, Stop, 0)
    .then(mainAsks).then(senderFails)
    .expect(state.main == GotFailure and state.beside == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:55-59
  run throwingProcedureIsDetachedTest = start(Procedure, Stop, 1)
    .then(mainAsks).then(senderGives).expect(state.beside == Stopped and state.main == Receiving and invariant)
    .then(mainAsks).then(senderGives).then(senderCompletes)
    .expect(state.arrivals.length() == 3 and state.main == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:55-59
  run throwingProcedureLeavesTheMainAloneTest = start(Procedure, Stop, 1)
    .then(mainAsks).then(senderGives)
    .expect(state.main == Receiving and state.sender == Sending and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala:55-59
  run failingProcedureIsDetachedTest = start(FallibleProcedure, Stop, 2)
    .then(mainAsks).then(senderGives).expect(state.beside == Receiving and invariant)
    .then(mainAsks).then(senderGives).expect(state.beside == Stopped and invariant)
    .then(mainAsks).then(senderGives)
    .expect(state.arrivals.length() == 5 and state.main == Receiving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:45-48
  run resumedProcedureIsCalledAgainTest = start(Procedure, Resume, 1)
    .then(mainAsks).then(senderGives).expect(state.beside == Receiving and invariant)
    .then(mainAsks).then(senderGives).expect(state.arrivals.length() == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala:50-53
  run restartedProcedureIsCalledAgainTest = start(FallibleProcedure, Restart, 1)
    .then(mainAsks).then(senderGives).expect(state.beside == Receiving and invariant)
    .then(mainAsks).then(senderGives).expect(state.arrivals.length() == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:26-35
  run sideSinkGetsEveryElementItAsksForTest = start(SideSink, Stop, 0)
    .then(sideAsks).then(mainAsks).then(senderGives)
    .expect(state.arrivals == [{ who: Main, element: 1 }, { who: Beside, element: 1 }] and invariant)
    .then(sideAsks).then(mainAsks).then(senderGives).then(senderCompletes)
    .expect(state.arrivals.length() == 4 and state.beside == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:37-49
  run slowSideSinkGetsTheLastElementTest = start(SideSink, Stop, 0)
    .then(mainAsks).expect(state.asked and invariant).then(senderGives)
    .then(mainAsks).then(senderGives).expect(state.arrivals.length() == 2 and invariant)
    .then(sideAsks)
    .expect(state.arrivals[2] == { who: Beside, element: 2 } and invariant)
    .then(sideAsks).then(mainAsks).then(senderGives)
    .expect(state.arrivals[4] == { who: Beside, element: 3 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:804-806
  run mainAsksWithoutTheSideSinkTest = start(SideSink, Stop, 0)
    .then(mainAsks).expect(state.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:51-57
  run mainEndsTheSideSinkTest = start(SideSink, Stop, 0)
    .then(sideAsks).then(mainLeaves)
    .expect(state.sender == Cancelled and state.beside == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala:59-66
  run mainGoesOnWithoutTheSideSinkTest = start(SideSink, Stop, 0)
    .then(mainAsks).then(senderGives).then(sideLeaves)
    .expect(state.pending == Nothing and state.main == Receiving and invariant)
    .then(mainAsks).then(senderGives).then(senderCompletes)
    .expect(state.arrivals.length() == 2 and state.main == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-834
  run failedSideSinkLeavesTheMainAloneTest = start(SideSink, Stop, 0)
    .then(sideFails).expect(state.main == Receiving and state.sender == Sending and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:825-834
  run mainGoesOnAfterAFailedSideSinkTest = start(SideSink, Stop, 0)
    .then(sideAsks).then(mainAsks).then(sideFails).expect(state.asked and state.main == Receiving and invariant)
    .then(senderGives).expect(state.arrivals == [{ who: Main, element: 1 }] and invariant)
}
