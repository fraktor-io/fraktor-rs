// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which handlers and connections the interpreter releases when a stage stops, and which ones stay.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-823, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:836-868, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-942
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-299
// Differences: none.
//
// The graph is `upstream ~> g ~> passThrough ~> downstream`. Its handlers ignore the end of a neighbour, so a
// stage stops when it ends itself or when its last port closes. `g` has a handler for each port, `passThrough`
// has one for both. A connection refers to a stage and its handler at each end, which is a port here.
//
// The JVM has no destructors. In Rust the release of a handler runs the destructor of what the user put there,
// and that may panic. Pekko releases without a condition, so such a panic changes nothing in what is released. It
// is a failure of the end of the stage, which Pekko catches and logs.
//
// An interpreter can also go without `finish`. Pekko leaves such a graph to the garbage collector, which runs no
// `postStop`. In Rust its owner drops it, and the destructors of what is left run there: those of the handlers, of
// the queued inputs and of the elements in the connections. No stage ends, and no panic reaches the owner.
module stage_release_contract {
  // fraktor-added: every port.
  pure val PORTS: Set[Port] = Set(UpstreamOut, GIn, GOut, PassIn, PassOut, DownstreamIn)

  // fraktor-added: every stage.
  pure val STAGES: Set[Stage] = Set(Upstream, G, PassThrough, Downstream)

  // fraktor-added: the ports of the graph.
  type Port = UpstreamOut | GIn | GOut | PassIn | PassOut | DownstreamIn

  // fraktor-added: the stages of the graph.
  type Stage = Upstream | G | PassThrough | Downstream

  // `completeStage`, `failStage`, and an exception of `onPull`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  type Ending = Completes | Fails | Throws

  // `finish`, and `tryAbort`, which calls it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-942
  type Shutdown = Finish | Abort

  // fraktor-added: whether the interpreter runs, has finished, or was dropped before it finished.
  type Life = Running | Finished | Dropped

  // fraktor-added: what a replay compares: the ports that still have a handler and a stage, how often a `postStop`
  // ran, the stages whose end failed, the stages with a destructor that has panicked, `isCompleted`, and how many
  // panics the caller of the interpreter saw. A dropped interpreter has no connection to ask. `owners` then has the
  // ports of which a `postStop`, a queued input or an element is left, and `failedStops` and `completed` stay.
  type Seen = {
    handlers: Set[Port], owners: Set[Port], postStops: int, failedStops: Set[Stage], panicked: Set[Stage],
    completed: bool, escaped: int,
  }

  // fraktor-added: one record. `brittle` has the ports whose handler panics in its destructor. When the interpreter
  // is dropped, an input that is queued for the stage and an element that waits at the inlet panic there as well.
  type State = { seen: Seen, brittle: Set[Port], open: Set[Port], stopped: Set[Stage], life: Life }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ brittle: Set[Port] })
    | ClosePort({ port: Port })
    | EndStage({ stage: Stage, ending: Ending })
    | ShutDown({ by: Shutdown })
    | DropUnfinished
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the stage that has the port.
  pure def stageOf(port: Port): Stage = match port {
    | UpstreamOut => Upstream
    | GIn => G
    | GOut => G
    | PassIn => PassThrough
    | PassOut => PassThrough
    | DownstreamIn => Downstream
  }

  // fraktor-added: the other end of the connection.
  pure def peerOf(port: Port): Port = match port {
    | UpstreamOut => GIn
    | GIn => UpstreamOut
    | GOut => PassIn
    | PassIn => GOut
    | PassOut => DownstreamIn
    | DownstreamIn => PassOut
  }

  // fraktor-added: the ports of the stage.
  pure def portsOf(stage: Stage): Set[Port] = PORTS.filter(p => stageOf(p) == stage)

  // fraktor-added: a graph that has started.
  pure def initial(brittle: Set[Port]): State = {
    seen: {
      handlers: PORTS, owners: PORTS, postStops: 0, failedStops: Set(), panicked: Set(), completed: false, escaped: 0,
    },
    brittle: brittle, open: PORTS, stopped: Set(), life: Running,
  }

  // A stage that has stopped loses its handler and itself at each of its connections. The other end of the
  // connection keeps both.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823
  pure def kept(ports: Set[Port], stopped: Set[Stage]): Set[Port] = ports.filter(p => not(stopped.contains(stageOf(p))))

  // The stages whose end fails. The failure is caught and logged.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  pure def failing(brittle: Set[Port], stopped: Set[Stage]): Set[Stage] =
    stopped.filter(st => portsOf(st).intersect(brittle) != Set())

  // `postStop` runs once for each stage that stops, and then the stage is released.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-781
  pure def released(s: State, stopped: Set[Stage], completed: bool): Seen = {
    handlers: kept(s.seen.handlers, stopped),
    owners: kept(s.seen.owners, stopped),
    postStops: stopped.size(),
    failedStops: failing(s.brittle, stopped),
    panicked: failing(s.brittle, stopped),
    completed: completed,
    escaped: 0,
  }

  // Both ends of a connection close. A stage without an open port stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-781
  pure def closed(s: State, ports: Set[Port]): State = {
    val open = s.open.exclude(ports).exclude(ports.map(p => peerOf(p)))
    val stopped = STAGES.filter(st => portsOf(st).intersect(open) == Set())
    {
      seen: released(s, stopped, stopped == STAGES),
      brittle: s.brittle, open: open, stopped: stopped, life: s.life,
    }
  }

  // Every stage stops and is released. `isCompleted` still counts the stages that had not stopped before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  pure def ended(s: State): State = {
    seen: released(s, STAGES, s.seen.completed),
    brittle: s.brittle, open: Set(), stopped: STAGES, life: Finished,
  }

  // fraktor-added: nothing is left of a dropped interpreter, whichever destructor panics. No stage ends.
  pure def dropped(s: State): State = {
    seen: { ...s.seen, handlers: Set(), owners: Set(), panicked: failing(s.brittle, STAGES) },
    brittle: s.brittle, open: Set(), stopped: s.stopped, life: Dropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-262
  action init: bool = {
    nondet brittle = PORTS.powerset().oneOf()
    initWith(brittle)
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(brittle: Set[Port]): bool = all {
    state' = initial(brittle), lastAction' = Begin({ brittle: brittle }),
  }

  // The stage of the port completes its outlet or cancels its inlet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:264-268
  action closePort(port: Port): bool = all {
    state.open.contains(port),
    state' = closed(state, Set(port)),
    lastAction' = ClosePort({ port: port }),
  }

  // `onPull` runs only while the outlet is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  action endStage(stage: Stage, ending: Ending): bool = all {
    state.life == Running,
    not(state.stopped.contains(stage)),
    ending == Throws implies state.open.intersect(portsOf(stage)).intersect(Set(UpstreamOut, GOut, PassOut)) != Set(),
    state' = closed(state, portsOf(stage)),
    lastAction' = EndStage({ stage: stage, ending: ending }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action shutDown(by: Shutdown): bool = all {
    state.life == Running,
    state.stopped != STAGES,
    state' = ended(state),
    lastAction' = ShutDown({ by: by }),
  }

  // fraktor-added: the owner of the interpreter drops it without `finish`, also behind the end of the last stage.
  action dropUnfinished: bool = all {
    state.life == Running,
    state' = dropped(state),
    lastAction' = DropUnfinished,
  }

  // fraktor-added: terminal stutter once every stage has stopped or the interpreter is gone, so that Apalache
  // reports no deadlock there.
  action idle: bool = all {
    state.stopped == STAGES or state.life == Dropped,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: a stage closes a port or ends, or the interpreter shuts down or is dropped.
  action step: bool = {
    nondet port = PORTS.oneOf()
    nondet stage = STAGES.oneOf()
    nondet ending = Set(Completes, Fails, Throws).oneOf()
    nondet by = Set(Finish, Abort).oneOf()
    any { closePort(port), endStage(stage, ending), shutDown(by), dropUnfinished, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-812
  val aStoppedStageHasNoHandler: bool =
    state.seen.handlers.forall(p => not(state.stopped.contains(stageOf(p))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-812
  val aStoppedStageHasNoConnection: bool =
    state.seen.owners.forall(p => not(state.stopped.contains(stageOf(p))))

  // A port keeps its handler behind its own end and behind the end of the neighbour.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:282-286
  val aSurvivorKeepsItsHandlers: bool =
    state.life == Dropped
      or PORTS.forall(p => state.stopped.contains(stageOf(p)) or state.seen.handlers.contains(p))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:282-286
  val aSurvivorKeepsItsConnections: bool =
    state.life == Dropped
      or PORTS.forall(p => state.stopped.contains(stageOf(p)) or state.seen.owners.contains(p))

  // fraktor-added: the drop of the interpreter releases the stages that have not stopped too.
  val aDroppedInterpreterKeepsNothing: bool =
    state.life == Dropped implies state.seen.handlers == Set() and state.seen.owners == Set()

  // fraktor-added: each brittle destructor of a released stage has run, those behind a panic included.
  val everyBrittleDestructorRan: bool =
    state.seen.panicked == failing(state.brittle, if (state.life == Dropped) STAGES else state.stopped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-781
  val everyStoppedStageRanItsPostStop: bool = state.seen.postStops == state.stopped.size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:345-349
  val theGraphCompletesWithItsLastStage: bool =
    state.life == Finished or (state.seen.completed iff state.stopped == STAGES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  val noFailureOfAnEndEscapes: bool = state.seen.escaped == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-868
  val invariant: bool = and {
    aStoppedStageHasNoHandler,
    aStoppedStageHasNoConnection,
    aSurvivorKeepsItsHandlers,
    aSurvivorKeepsItsConnections,
    aDroppedInterpreterKeepsNothing,
    everyBrittleDestructorRan,
    everyStoppedStageRanItsPostStop,
    theGraphCompletesWithItsLastStage,
    noFailureOfAnEndEscapes,
  }

  // "not double-terminate a single stage": both neighbours close, `g` stops and `passThrough` goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-299
  run aStageBetweenClosedPortsIsReleasedTest = initWith(Set())
    .then(closePort(UpstreamOut)).expect(state.seen.handlers.contains(GIn) and invariant)
    .then(closePort(PassIn))
    .expect(state.seen.handlers == Set(PassIn, PassOut, DownstreamIn) and state.seen.postStops == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-781
  run aStageThatCompletesIsReleasedTest = initWith(Set())
    .then(endStage(PassThrough, Completes))
    .expect(state.seen.owners == Set(UpstreamOut, GIn, GOut) and invariant)
    .then(endStage(G, Completes)).expect(state.seen.completed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aStageThatFailsIsReleasedTest = initWith(Set())
    .then(endStage(G, Fails)).expect(state.seen.handlers == Set(PassIn, PassOut, DownstreamIn) and invariant)
    .then(endStage(Downstream, Fails)).expect(state.seen.completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aStageThatThrowsIsReleasedTest = initWith(Set())
    .then(endStage(PassThrough, Throws)).expect(state.seen.handlers == Set(UpstreamOut, GIn, GOut) and invariant)
    .then(endStage(Upstream, Throws)).expect(state.seen.completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  run finishReleasesEveryStageTest = initWith(Set())
    .then(closePort(GOut)).expect(state.seen.postStops == 0 and invariant)
    .then(shutDown(Finish))
    .expect(state.seen.handlers == Set() and state.seen.owners == Set() and not(state.seen.completed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-942
  run abortReleasesEveryStageTest = initWith(Set())
    .then(shutDown(Abort))
    .expect(state.seen.handlers == Set() and state.seen.owners == Set() and invariant)

  // fraktor-added: both handlers of `g` panic in their destructors when the ports around it have closed.
  run panickingDestructorsKeepNothingTest = initWith(Set(GIn, GOut))
    .then(closePort(UpstreamOut)).then(closePort(PassIn))
    .expect(state.seen.handlers == Set(PassIn, PassOut, DownstreamIn) and state.seen.failedStops == Set(G) and invariant)
    .then(endStage(PassThrough, Completes)).expect(state.seen.completed and invariant)

  // fraktor-added: the one handler of `passThrough` panics in its destructor behind an exception of `onPull`.
  run aPanickingDestructorBehindAnExceptionKeepsNothingTest = initWith(Set(PassIn, PassOut))
    .then(endStage(PassThrough, Throws))
    .expect(state.seen.owners == Set(UpstreamOut, GIn, GOut) and state.seen.failedStops == Set(PassThrough) and invariant)
    .then(endStage(G, Fails)).expect(state.seen.completed and invariant)

  // fraktor-added: the stages behind one whose destructor panics are finished too.
  run finishGoesOnBehindAPanickingDestructorTest = initWith(Set(UpstreamOut, GIn))
    .then(shutDown(Finish))
    .expect(state.seen.handlers == Set() and state.seen.owners == Set() and state.seen.postStops == 4 and invariant)

  // fraktor-added: an abort goes on as well.
  run abortGoesOnBehindAPanickingDestructorTest = initWith(Set(GOut, DownstreamIn))
    .then(closePort(PassOut)).expect(state.seen.failedStops == Set(Downstream) and invariant)
    .then(shutDown(Abort))
    .expect(state.seen.handlers == Set() and state.seen.owners == Set() and state.seen.postStops == 4 and invariant)

  // fraktor-added: the drop of a running interpreter releases every stage and runs no `postStop`.
  run anUnfinishedDropReleasesEveryStageTest = initWith(Set())
    .then(closePort(GOut)).then(dropUnfinished)
    .expect(state.seen.handlers == Set() and state.seen.owners == Set() and state.seen.postStops == 0 and invariant)
    .then(idle)

  // fraktor-added: a destructor of each stage panics, and those behind it run too. The owner sees none of the panics.
  run anUnfinishedDropGoesOnBehindAPanickingDestructorTest = initWith(Set(UpstreamOut, GIn, GOut, PassIn, DownstreamIn))
    .then(dropUnfinished)
    .expect(state.seen.handlers == Set() and state.seen.panicked == STAGES and state.seen.escaped == 0 and invariant)

  // fraktor-added: the drop comes behind a stage whose end failed. That stage is not released again.
  run anUnfinishedDropBehindAFailedStopKeepsNothingTest = initWith(Set(UpstreamOut, PassIn))
    .then(endStage(Upstream, Fails)).expect(state.seen.failedStops == Set(Upstream) and invariant)
    .then(dropUnfinished)
    .expect(state.seen.postStops == 1 and state.seen.panicked == Set(Upstream, PassThrough) and invariant)

  // fraktor-added: every stage has stopped, but nobody called `finish`.
  run anUnfinishedDropBehindTheLastStageTest = initWith(Set(GIn))
    .then(endStage(PassThrough, Completes)).then(endStage(G, Completes)).expect(state.seen.completed and invariant)
    .then(dropUnfinished).expect(state.seen.postStops == 4 and state.seen.panicked == Set(G) and invariant)
}
