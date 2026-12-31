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

  // fraktor-added: what a replay compares: the ports that still have a handler and a stage, how often a `postStop`
  // ran, the stages whose end failed, `isCompleted`, and how many panics the caller of the interpreter saw.
  type Seen = {
    handlers: Set[Port], owners: Set[Port], postStops: int, failedStops: Set[Stage], completed: bool, escaped: int,
  }

  // fraktor-added: one record. `brittle` has the ports whose handler panics in its destructor.
  type State = { seen: Seen, brittle: Set[Port], open: Set[Port], stopped: Set[Stage], finished: bool }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ brittle: Set[Port] })
    | ClosePort({ port: Port })
    | EndStage({ stage: Stage, ending: Ending })
    | ShutDown({ by: Shutdown })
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
    seen: { handlers: PORTS, owners: PORTS, postStops: 0, failedStops: Set(), completed: false, escaped: 0 },
    brittle: brittle, open: PORTS, stopped: Set(), finished: false,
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
      brittle: s.brittle, open: open, stopped: stopped, finished: s.finished,
    }
  }

  // Every stage stops and is released. `isCompleted` still counts the stages that had not stopped before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  pure def ended(s: State): State = {
    seen: released(s, STAGES, s.seen.completed),
    brittle: s.brittle, open: Set(), stopped: STAGES, finished: true,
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
    not(state.stopped.contains(stage)),
    ending == Throws implies state.open.intersect(portsOf(stage)).intersect(Set(UpstreamOut, GOut, PassOut)) != Set(),
    state' = closed(state, portsOf(stage)),
    lastAction' = EndStage({ stage: stage, ending: ending }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:381-410
  action shutDown(by: Shutdown): bool = all {
    state.stopped != STAGES,
    state' = ended(state),
    lastAction' = ShutDown({ by: by }),
  }

  // fraktor-added: terminal stutter once every stage has stopped, so that Apalache reports no deadlock there.
  action idle: bool = all { state.stopped == STAGES, state' = state, lastAction' = Idle }

  // fraktor-added: a stage closes a port or ends, or the interpreter shuts down.
  action step: bool = {
    nondet port = PORTS.oneOf()
    nondet stage = STAGES.oneOf()
    nondet ending = Set(Completes, Fails, Throws).oneOf()
    nondet by = Set(Finish, Abort).oneOf()
    any { closePort(port), endStage(stage, ending), shutDown(by), idle }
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
    PORTS.forall(p => state.stopped.contains(stageOf(p)) or state.seen.handlers.contains(p))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:282-286
  val aSurvivorKeepsItsConnections: bool =
    PORTS.forall(p => state.stopped.contains(stageOf(p)) or state.seen.owners.contains(p))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-781
  val everyStoppedStageRanItsPostStop: bool = state.seen.postStops == state.stopped.size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:345-349
  val theGraphCompletesWithItsLastStage: bool =
    state.finished or (state.seen.completed iff state.stopped == STAGES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  val noFailureOfAnEndEscapes: bool = state.seen.escaped == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:752-868
  val invariant: bool = and {
    aStoppedStageHasNoHandler,
    aStoppedStageHasNoConnection,
    aSurvivorKeepsItsHandlers,
    aSurvivorKeepsItsConnections,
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
}
