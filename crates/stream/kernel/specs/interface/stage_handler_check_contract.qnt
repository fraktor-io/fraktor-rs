// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the materializer answers when a stage has set no handler for a port, or pushes or pulls in its constructor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:275-322, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:324-405, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:739-820, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-886, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:618-622
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:301-450
// Differences: none.
//
// The graph has four stages, which are created in this order: a source, a fan-out with two outlets, a sink at
// the second outlet of the fan-out, and a sink at the first one. The materializer connects a port when both
// ends are there. An asynchronous boundary in front of the sinks changes nothing.
module stage_handler_check_contract {
  // fraktor-added: the stages of the graph.
  pure val STAGES = 4

  // fraktor-added: bound of the mistakes in one run of the model.
  pure val MAX_MISTAKES = 3

  // fraktor-added: the ports of the graph.
  type Port = SourceOut | FanIn | FanFirstOut | FanSecondOut | SecondSinkIn | FirstSinkIn

  // `push` or `pull` in the constructor of the source or of the sink at the second outlet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:301-325
  type Creation = SetsHandlers | SourcePushes | SecondSinkPulls

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-886
  type Answer = NotAsked | Runs | NotYetInitialized | NoHandler(Port)

  // fraktor-added: what a replay compares: the answer, how many stages were created, and how many have started.
  type Seen = { answer: Answer, created: int, started: int }

  // fraktor-added: one record.
  type State = { seen: Seen, islands: bool, missing: Set[Port], creation: Creation }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ islands: bool })
    | Forget({ port: Port })
    | CallInConstructor({ creation: Creation })
    | Materialize
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a graph without a mistake.
  pure def initial(islands: bool): State = {
    seen: { answer: NotAsked, created: 0, started: 0 },
    islands: islands, missing: Set(), creation: SetsHandlers,
  }

  // The answer after `created` stages.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-886
  pure def answered(s: State, created: int, answer: Answer): State = {
    seen: { answer: answer, created: created, started: if (answer == Runs) STAGES else 0 },
    islands: s.islands, missing: s.missing, creation: s.creation,
  }

  // The fan-out is asked for its first outlet that has no handler, whichever is being connected.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-880
  pure def missingOfFan(missing: Set[Port]): Port =
    if (missing.contains(FanFirstOut)) FanFirstOut else FanSecondOut

  // A stage is created, then each inlet is connected and after it the outlet that leads there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:275-322
  pure def materialized(s: State): State =
    if (s.creation == SourcePushes) answered(s, 1, NotYetInitialized)
    else if (s.missing.contains(FanIn)) answered(s, 2, NoHandler(FanIn))
    else if (s.missing.contains(SourceOut)) answered(s, 2, NoHandler(SourceOut))
    else if (s.creation == SecondSinkPulls) answered(s, 3, NotYetInitialized)
    else if (s.missing.contains(SecondSinkIn)) answered(s, 3, NoHandler(SecondSinkIn))
    else if (s.missing.contains(FanSecondOut)) answered(s, 3, NoHandler(missingOfFan(s.missing)))
    else if (s.missing.contains(FirstSinkIn)) answered(s, 4, NoHandler(FirstSinkIn))
    else if (s.missing.contains(FanFirstOut)) answered(s, 4, NoHandler(FanFirstOut))
    else answered(s, STAGES, Runs)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:327-450
  action init: bool = {
    nondet islands = Set(false, true).oneOf()
    initWith(islands)
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(islands: bool): bool = all {
    state' = initial(islands), lastAction' = Begin({ islands: islands }),
  }

  // "ups we forgot the out handler"
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:327-360
  action forget(port: Port): bool = all {
    state.seen.answer == NotAsked, not(state.missing.contains(port)), state.missing.size() < MAX_MISTAKES,
    state' = {
      seen: state.seen, islands: state.islands,
      missing: state.missing.union(Set(port)), creation: state.creation,
    },
    lastAction' = Forget({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:301-325
  action callInConstructor(creation: Creation): bool = all {
    state.seen.answer == NotAsked, state.creation == SetsHandlers,
    state' = { seen: state.seen, islands: state.islands, missing: state.missing, creation: creation },
    lastAction' = CallInConstructor({ creation: creation }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:486-535
  action materialize: bool = all {
    state.seen.answer == NotAsked,
    state' = materialized(state),
    lastAction' = Materialize,
  }

  // fraktor-added: terminal stutter once the materializer has answered, so that Apalache reports no deadlock
  // there.
  action idle: bool = all { state.seen.answer != NotAsked, state' = state, lastAction' = Idle }

  // fraktor-added: a mistake in a stage, or the materialization.
  action step: bool = {
    nondet port = Set(SourceOut, FanIn, FanFirstOut, FanSecondOut, SecondSinkIn, FirstSinkIn).oneOf()
    nondet creation = Set(SourcePushes, SecondSinkPulls).oneOf()
    any { forget(port), callInConstructor(creation), materialize, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:777-793
  val aRunningGraphHasEveryHandler: bool = state.seen.answer == Runs implies state.missing == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:618-622
  val aRunningGraphHasNoCallInAConstructor: bool =
    state.seen.answer == Runs implies state.creation == SetsHandlers

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-886
  val aRefusedGraphStartsNoStage: bool = state.seen.started > 0 implies state.seen.answer == Runs

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:874
  val theFirstPortOfTheStageIsNamed: bool =
    state.seen.answer == NoHandler(FanSecondOut) implies not(state.missing.contains(FanFirstOut))

  // The outlet of the source is connected when the fan-out is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:300-322
  val anOutletIsCheckedAtItsInlet: bool = state.seen.answer == NoHandler(SourceOut) implies state.seen.created == 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:777-886
  val invariant: bool = and {
    aRunningGraphHasEveryHandler,
    aRunningGraphHasNoCallInAConstructor,
    aRefusedGraphStartsNoStage,
    theFirstPortOfTheStageIsNamed,
    anOutletIsCheckedAtItsInlet,
  }

  // fraktor-added: a graph without a mistake runs.
  run aCompleteGraphRunsTest = initWith(true)
    .then(materialize).expect(state.seen.answer == Runs and state.seen.started == 4 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:327-346
  run aMissingInHandlerIsNamedTest = initWith(false)
    .then(forget(FanIn)).then(forget(SourceOut))
    .then(materialize).expect(state.seen.answer == NoHandler(FanIn) and state.seen.created == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:348-373
  run aMissingOutHandlerIsNamedTest = initWith(false)
    .then(forget(SourceOut)).then(forget(SecondSinkIn))
    .then(materialize).expect(state.seen.answer == NoHandler(SourceOut) and state.seen.created == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:375-398
  run aMissingOutHandlerAtABoundaryIsNamedTest = initWith(true)
    .then(forget(FanSecondOut)).then(forget(FirstSinkIn))
    .then(materialize).expect(state.seen.answer == NoHandler(FanSecondOut) and state.seen.created == 3 and invariant)

  // The second outlet is connected first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:873-880
  run theFirstMissingHandlerOfAStageIsNamedTest = initWith(false)
    .then(forget(FanSecondOut)).then(forget(FanFirstOut))
    .then(materialize).expect(state.seen.answer == NoHandler(FanFirstOut) and state.seen.created == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:275-322
  run anInletIsConnectedBeforeTheOutletThatLeadsThereTest = initWith(true)
    .then(forget(FanFirstOut)).then(forget(FirstSinkIn))
    .then(materialize).expect(state.seen.answer == NoHandler(FirstSinkIn) and state.seen.created == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:426-450
  run aMissingHandlerOfTheLastWireIsNamedTest = initWith(true)
    .then(forget(FanFirstOut))
    .then(materialize).expect(state.seen.answer == NoHandler(FanFirstOut) and state.seen.created == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:301-312
  run aConstructorMayNotPushTest = initWith(false)
    .then(callInConstructor(SourcePushes)).then(forget(FanIn))
    .then(materialize).expect(state.seen.answer == NotYetInitialized and state.seen.created == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:314-325
  run aConstructorMayNotPullTest = initWith(true)
    .then(callInConstructor(SecondSinkPulls)).then(forget(SecondSinkIn))
    .then(materialize).expect(state.seen.answer == NotYetInitialized and state.seen.created == 3 and invariant)
}
