// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a caller of `Sink.foreach` sees: the calls of the procedure, the demand on the upstream, and the
// materialized value.
//
// `Sink.foreach(f)` is `Flow.map(f)` in front of `Sink.ignore`. The supervision strategy of the sink reaches
// the `map`, and the value is the one of `Sink.ignore`.
//
// The upstream runs in the same interpreter as the sink. Behind a publisher a shutdown fails the input boundary
// first (`ActorGraphInterpreter.scala:887-906`), so it reaches the sink as `upstreamBreaks`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:337-344, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-88, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:442-476
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:28-65
// Differences: none.
module foreach_sink_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:75-80
  type Strategy = Stop | Resume | Restart

  // What the procedure does with an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-75
  type Answer = Returns | Throws

  // `Aborted` is an upstream that was open when the materializer shut down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:456-468
  type Upstream = Running | Completed | Broken | Cancelled | Aborted

  // A failure of the procedure comes with the element that it belongs to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:337-344
  type Value =
    | Pending
    | Done
    | FailedWithTheUpstream
    | FailedWithTheProcedure(int)
    | FailedAbruptly

  // fraktor-added: what a replay compares: the strategy, the elements that the procedure was called with,
  // whether one of these calls came after the end of the value, how often the decider was asked, whether the
  // upstream has been asked for an element, the side of the upstream, and the materialized value.
  type State = {
    strategy: Strategy, called: List[int], late: bool, decided: int, asked: bool, upstream: Upstream, value: Value,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ strategy: Strategy })
    | Give({ element: int, answer: Answer })
    | GiveTheLast({ element: int, answer: Answer })
    | UpstreamCompletes
    | UpstreamBreaks
    | MaterializerShutsDown
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // `Sink.ignore` asks when it starts, and `map` passes that on (Ops.scala:84).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:453
  pure def begun(strategy: Strategy): State = {
    strategy: strategy, called: List(), late: false, decided: 0, asked: true, upstream: Running, value: Pending,
  }

  // fraktor-added: the stream has not ended.
  pure def isOpen(s: State): bool = s.value == Pending

  // fraktor-added: the upstream numbers its elements.
  pure def nextElement(s: State): int = s.called.length() + 1

  // `Stop` fails the stage, and the error reaches the value through `Sink.ignore` (GraphStages.scala:461-464).
  // Any other directive drops the element and asks for the next one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:76-81
  pure def failed(s: State, element: int): State = {
    val judged = { ...s, decided: s.decided + 1 }
    if (s.strategy == Stop)
      { ...judged, asked: false, upstream: Cancelled, value: FailedWithTheProcedure(element) }
    else judged
  }

  // The result goes to `Sink.ignore`, which asks for the next element (GraphStages.scala:454).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  pure def gave(s: State, element: int, answer: Answer): State = {
    val called = { ...s, called: s.called.append(element), late: s.late or s.value != Pending }
    if (answer == Throws) failed(called, element) else called
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:456-459
  pure def completed(s: State): State =
    { ...s, asked: false, upstream: Completed, value: if (isOpen(s)) Done else s.value }

  // The completion comes behind the element, so the procedure has run when it arrives.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:456-459
  pure def gaveTheLast(s: State, element: int, answer: Answer): State = completed(gave(s, element, answer))

  // `map` keeps the default `onUpstreamFailure`, which fails it (GraphStage.scala:2134). The decider is not
  // asked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:461-464
  pure def broken(s: State): State = { ...s, asked: false, upstream: Broken, value: FailedWithTheUpstream }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  pure def aborted(s: State): State =
    if (isOpen(s)) { ...s, asked: false, upstream: Aborted, value: FailedAbruptly } else s

  // fraktor-added: the value holds the failure of the procedure.
  pure def failedWithTheProcedure(s: State): bool = match s.value {
    | FailedWithTheProcedure(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344
  action begin(strategy: Strategy): bool = all {
    state' = begun(strategy),
    lastAction' = Begin({ strategy: strategy }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344
  action init: bool = {
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    begin(strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  action give(answer: Answer): bool = all {
    isOpen(state), state.called.length() < MAX_ELEMENTS,
    state' = gave(state, nextElement(state), answer),
    lastAction' = Give({ element: nextElement(state), answer: answer }),
  }

  // The upstream pushes its last element and completes in one turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  action giveTheLast(answer: Answer): bool = all {
    isOpen(state), state.called.length() < MAX_ELEMENTS,
    state' = gaveTheLast(state, nextElement(state), answer),
    lastAction' = GiveTheLast({ element: nextElement(state), answer: answer }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:456-459
  action upstreamCompletes: bool = all {
    isOpen(state),
    state' = completed(state), lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:461-464
  action upstreamBreaks: bool = all {
    isOpen(state),
    state' = broken(state), lastAction' = UpstreamBreaks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  action materializerShutsDown: bool = all {
    state' = aborted(state), lastAction' = MaterializerShutsDown,
  }

  // fraktor-added: terminal stutter once the stream is over.
  action idle: bool = all {
    not(isOpen(state)),
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet answer = Set(Returns, Throws).oneOf()
    any { give(answer), giveTheLast(answer), upstreamCompletes, upstreamBreaks, materializerShutsDown, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:30-38
  val noCallAfterTheEnd: bool = not(state.late)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:30-45
  val doneIsTheEndOfTheUpstream: bool = state.value == Done implies state.upstream == Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:40-45
  val theEndOfTheUpstreamEndsTheValue: bool = state.upstream == Completed implies state.value != Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:47-57
  val theErrorOfTheUpstreamPasses: bool = state.upstream == Broken iff state.value == FailedWithTheUpstream

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:59-63
  val stopFailsTheStream: bool = (state.strategy == Stop and state.decided > 0) implies failedWithTheProcedure(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:77-80
  val onlyStopFailsTheStream: bool = failedWithTheProcedure(state) implies state.strategy == Stop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:79
  val anOpenStreamAsks: bool = isOpen(state) implies (state.asked and state.upstream == Running)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  val aShutdownFailsTheValue: bool = state.upstream == Aborted iff state.value == FailedAbruptly

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:337-344
  val invariant: bool = and {
    noCallAfterTheEnd,
    doneIsTheEndOfTheUpstream,
    theEndOfTheUpstreamEndsTheValue,
    theErrorOfTheUpstreamPasses,
    stopFailsTheStream,
    onlyStopFailsTheStream,
    anOpenStreamAsks,
    aShutdownFailsTheValue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:30-38
  run eachElementTest = begin(Stop).expect(state.asked and invariant)
    .then(give(Returns)).then(give(Returns)).expect(state.value == Pending and state.asked and invariant)
    .then(give(Returns)).then(upstreamCompletes)
    .expect(state.called == List(1, 2, 3) and state.value == Done and invariant)
    .then(idle)

  // `Source(1 to 3)` completes together with its last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:30-38
  run theLastElementComesFirstTest = begin(Stop)
    .then(give(Returns)).then(giveTheLast(Returns))
    .expect(state.called == List(1, 2) and not(state.late) and state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:40-45
  run emptyStreamTest = begin(Stop)
    .then(upstreamCompletes).expect(state.called == List() and state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:47-57
  run firstErrorTest = begin(Stop)
    .then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and state.decided == 0 and invariant)

  // The strategy of the sink is for its procedure, not for the upstream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run anErrorOfTheUpstreamIsNotResumedTest = begin(Resume)
    .then(give(Throws)).then(upstreamBreaks)
    .expect(state.value == FailedWithTheUpstream and state.decided == 1 and invariant)

  // `Source.single(1)` completes together with its element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:59-63
  run theProcedureThrowsForTheLastElementTest = begin(Stop)
    .then(giveTheLast(Throws)).expect(state.value == FailedWithTheProcedure(1) and state.decided == 1 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:78
  run theProcedureThrowsTest = begin(Stop)
    .then(give(Returns)).then(give(Throws))
    .expect(state.value == FailedWithTheProcedure(2) and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:79
  run resumeDropsTheElementTest = begin(Resume)
    .then(give(Throws)).expect(state.decided == 1 and state.asked and invariant)
    .then(give(Returns)).then(giveTheLast(Throws))
    .expect(state.called == List(1, 2, 3) and state.decided == 2 and state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:79
  run restartDropsTheElementTest = begin(Restart)
    .then(give(Throws)).expect(state.decided == 1 and state.asked and invariant)
    .then(give(Returns)).then(upstreamCompletes).expect(state.value == Done and invariant)

  // The stream ends well although its only element was dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:79
  run restartDropsTheLastElementTest = begin(Restart)
    .then(giveTheLast(Throws)).expect(state.decided == 1 and state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  run abruptTerminationTest = begin(Stop)
    .then(give(Returns)).then(materializerShutsDown)
    .expect(state.value == FailedAbruptly and state.upstream == Aborted and invariant)
    .then(materializerShutsDown)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  run aShutdownAfterTheEndChangesNothingTest = begin(Stop)
    .then(upstreamCompletes).then(materializerShutsDown).expect(state.value == Done and invariant)
}
