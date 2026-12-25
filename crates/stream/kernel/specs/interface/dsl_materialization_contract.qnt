// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// From a stream that the DSL describes to the actors and the dispatchers that run it.
//
// Written from Apache Pekko v2.0.0 (`S` is `stream/src/main/scala/org/apache/pekko/stream`, `T` is
// `stream-tests/src/test/scala/org/apache/pekko/stream`):
// - `T/scaladsl/AttributesSpec.scala:307-376`: a dispatcher on the stream so far runs its stages, unless
//   an inner part has a dispatcher of its own. On the same part the dispatcher that was added last wins
//   (`S/scaladsl/Source.scala:231`, `S/Attributes.scala:179-203`).
// - `S/Attributes.scala:86-92`: an async boundary and a dispatcher both make an island of the stream so
//   far. `T/scaladsl/AttributesSpec.scala:465,500,534` count the islands as stream actors.
// - `S/impl/PhasedFusingActorMaterializer.scala:899-963`: `Source.fromPublisher` and
//   `Sink.fromSubscriber` are modules. They are wired to the islands around them, and no actor runs them.
// - `S/impl/PhasedFusingActorMaterializer.scala:829-871`: every other stage runs in an actor of its
//   island, so `run` returns before a stage handles an element.
// - `S/impl/SetupStage.scala:34-128` and `T/scaladsl/FromMaterializationSpec.scala:146-164`:
//   `fromMaterializer` creates its flow or sink when the stage starts, in the island of the stage.
// - `T/ActorMaterializerSpec.scala:104-120`: a shutdown stops the actors, and `run` is refused after it.
//
// A step ends when every actor is at rest. The subscriber asks for elements in `Deliver` only, and the
// stream has more elements than the islands can buffer, so all actors of a stream live until then.
//
// Deliberate limits: a stream has at most two flows between its source and its sink, and runs at most
// twice. `traversal_phase_island_contract` says which stages share an island.

module dsl_materialization_contract {
  type Action =
    | Init
    | FromElements
    | FromPublisher
    | ViaFlow
    | ViaDeferredFlow
    | Async
    | DispatcherOne
    | DispatcherTwo
    | ToSubscriber
    | ToDeferredSink
    | Run
    | Deliver
    | Shutdown

  // An island of the blueprint: whether it has a stage, its dispatcher, and the part that chose it.
  type Island = { staged: bool, dispatcher: str, part: int }

  var lastAction: Action

  // The blueprint. Each `via` and `to` starts a new part, on which attributes apply to all before it.
  var phase: str
  var islands: int -> Island
  var open: int
  var part: int
  var flow1: int
  var flow2: int

  // How the user wrote it: the parts with a stage, the parts with an attribute, and the dispatcher that
  // each part asked for last.
  var stagedParts: Set[int]
  var cutParts: Set[int]
  var asked: int -> str

  // What the user sees. `ran` has the dispatcher that ran each flow on the elements of the last run.
  var outcome: str
  var actors: int
  var received: int
  var ran: List[str]
  var runs: int
  var shut: bool

  pure val ELEMENTS = 100
  pure val PARTS = 1.to(4)
  pure val nobody: Island = { staged: false, dispatcher: "", part: 0 }

  pure def orDefault(dispatcher: str): str =
    if (dispatcher == "") "default" else dispatcher

  action seesNothingNew = all {
    outcome' = outcome,
    actors' = actors,
    received' = received,
    ran' = ran,
    runs' = runs,
    shut' = shut,
  }

  action keepsBlueprint = all {
    phase' = phase,
    islands' = islands,
    open' = open,
    part' = part,
    flow1' = flow1,
    flow2' = flow2,
    stagedParts' = stagedParts,
    cutParts' = cutParts,
    asked' = asked,
  }

  action init = all {
    lastAction' = Init,
    phase' = "Empty",
    islands' = PARTS.mapBy(_ => nobody),
    open' = 1,
    part' = 0,
    flow1' = 0,
    flow2' = 0,
    stagedParts' = Set(),
    cutParts' = Set(),
    asked' = PARTS.mapBy(_ => ""),
    outcome' = "None",
    actors' = 0,
    received' = 0,
    ran' = [],
    runs' = 0,
    shut' = false,
  }

  // The source, a flow, or the sink joins the island that is still open.
  action extend(from: str, into: str, staged: bool, isFlow: bool): bool = all {
    phase == from,
    phase' = into,
    islands' = islands.setBy(open, island => { ...island, staged: island.staged or staged }),
    open' = open,
    part' = part + 1,
    flow1' = if (isFlow and flow1 == 0) open else flow1,
    flow2' = if (isFlow and flow1 != 0) open else flow2,
    stagedParts' = if (staged) stagedParts.union(Set(part + 1)) else stagedParts,
    cutParts' = cutParts,
    asked' = asked,
    seesNothingNew,
  }

  action viaFlow = all { flow2 == 0, lastAction' = ViaFlow, extend("Open", "Open", true, true) }
  action viaDeferredFlow = all { flow2 == 0, lastAction' = ViaDeferredFlow, extend("Open", "Open", true, true) }
  action fromElements = all { lastAction' = FromElements, extend("Empty", "Open", true, false) }
  action fromPublisher = all { lastAction' = FromPublisher, extend("Empty", "Open", false, false) }
  action toSubscriber = all { lastAction' = ToSubscriber, extend("Open", "Closed", false, false) }
  action toDeferredSink = all { lastAction' = ToDeferredSink, extend("Open", "Closed", true, false) }

  // An attribute on all parts so far closes the open island and reaches into the islands before it.
  action attribute(dispatcher: str): bool = all {
    phase != "Empty",
    runs == 0,
    phase' = phase,
    islands' = islands.keys().mapBy(i => {
      val island = islands.get(i)
      if (dispatcher != "" and island.staged and (island.dispatcher == "" or island.part == part))
        { ...island, dispatcher: dispatcher, part: part }
      else island
    }),
    open' = if (islands.get(open).staged and open < 4) open + 1 else open,
    part' = part,
    flow1' = flow1,
    flow2' = flow2,
    stagedParts' = stagedParts,
    cutParts' = cutParts.union(Set(part)),
    asked' = if (dispatcher != "") asked.set(part, dispatcher) else asked,
    seesNothingNew,
  }

  action async = all { lastAction' = Async, attribute("") }
  action dispatcherOne = all { lastAction' = DispatcherOne, attribute("one") }
  action dispatcherTwo = all { lastAction' = DispatcherTwo, attribute("two") }

  action runStream = {
    val accepted = not(shut)
    all {
      phase == "Closed",
      runs < 2,
      outcome != "Running",
      lastAction' = Run,
      keepsBlueprint,
      outcome' = if (accepted) "Running" else "Refused",
      actors' = if (accepted) islands.keys().filter(i => islands.get(i).staged).size() else 0,
      received' = 0,
      ran' = [],
      runs' = runs + 1,
      shut' = shut,
    }
  }

  action deliver = {
    val first = if (flow1 == 0) "default" else orDefault(islands.get(flow1).dispatcher)
    val second = if (flow2 == 0) "default" else orDefault(islands.get(flow2).dispatcher)
    all {
      outcome == "Running",
      lastAction' = Deliver,
      keepsBlueprint,
      outcome' = "Completed",
      actors' = 0,
      received' = ELEMENTS,
      ran' = if (flow1 == 0) [] else if (flow2 == 0) [first] else [first, second],
      runs' = runs,
      shut' = shut,
    }
  }

  action shutdown = all {
    not(shut),
    phase == "Closed",
    outcome != "Running",
    lastAction' = Shutdown,
    keepsBlueprint,
    outcome' = outcome,
    actors' = 0,
    received' = received,
    ran' = ran,
    runs' = runs,
    shut' = true,
  }

  action step = any {
    fromElements,
    fromPublisher,
    viaFlow,
    viaDeferredFlow,
    async,
    dispatcherOne,
    dispatcherTwo,
    toSubscriber,
    toDeferredSink,
    runStream,
    deliver,
    shutdown,
  }

  // The dispatcher that the innermost part around `flowPart` asked for. The source is part 1.
  def dispatcherOf(flowPart: int): str =
    if (flowPart <= 1 and asked.get(1) != "") asked.get(1)
    else if (flowPart <= 2 and asked.get(2) != "") asked.get(2)
    else if (flowPart <= 3 and asked.get(3) != "") asked.get(3)
    else if (asked.get(4) != "") asked.get(4)
    else "default"

  // A stream actor runs the stages between two attributes, and no actor runs a module.
  val inv_an_actor_per_part_with_a_stage = outcome == "Running" implies
    actors == stagedParts.map(p => cutParts.filter(c => c < p).size()).size()

  // `run` only starts the actors. The thread that calls it handles no element.
  val inv_the_caller_runs_nothing = lastAction == Run implies (received == 0 and ran == [])

  // The innermost dispatcher runs a flow, and the default one runs it when nobody asked.
  val inv_the_inner_dispatcher_runs_a_flow = and {
    ran.length() < 1 or ran[0] == dispatcherOf(2),
    ran.length() < 2 or ran[1] == dispatcherOf(3),
  }

  val inv_every_flow_runs = outcome == "Completed" implies and {
    received == ELEMENTS,
    ran.length() == (if (flow1 == 0) 0 else if (flow2 == 0) 1 else 2),
  }

  val inv_no_run_after_shutdown = (shut and lastAction == Run) implies (outcome == "Refused" and actors == 0)

  val invariant = all {
    inv_an_actor_per_part_with_a_stage,
    inv_the_caller_runs_nothing,
    inv_the_inner_dispatcher_runs_a_flow,
    inv_every_flow_runs,
    inv_no_run_after_shutdown,
  }

  run fusedStreamTest =
    init.then(fromElements).then(viaFlow).then(viaFlow).then(toSubscriber).then(runStream)
      .expect(outcome == "Running" and actors == 1 and received == 0)
      .then(deliver)
      .expect(actors == 0 and received == 100 and ran == ["default", "default"])

  run asyncStreamTest =
    init.then(fromElements).then(viaFlow).then(async).then(viaFlow).then(toDeferredSink).then(runStream)
      .expect(actors == 2)
      .then(deliver)
      .expect(ran == ["default", "default"])

  // `AttributesSpec.scala:355-376`: a dispatcher directly on the async boundary.
  run dispatcherOnTheBoundaryTest =
    init.then(fromElements).then(viaFlow).then(async).then(dispatcherOne).then(viaFlow).then(toSubscriber)
      .then(runStream)
      .expect(actors == 2)
      .then(deliver)
      .expect(ran == ["one", "default"])

  // `AttributesSpec.scala:327-353`: the dispatcher of a surrounding graph.
  run surroundingDispatcherTest =
    init.then(fromElements).then(viaFlow).then(dispatcherOne).then(viaDeferredFlow).then(dispatcherTwo)
      .then(toDeferredSink).then(runStream)
      .expect(actors == 3)
      .then(deliver)
      .expect(ran == ["one", "two"])

  run lastDispatcherOnAPartTest =
    init.then(fromPublisher).then(viaFlow).then(dispatcherOne).then(dispatcherTwo).then(toSubscriber)
      .then(runStream)
      .expect(actors == 1)
      .then(deliver)
      .expect(ran == ["two"])

  // The dispatcher of the closed graph reaches an inner island that only has an async boundary.
  run dispatcherOfTheGraphTest =
    init.then(fromElements).then(viaFlow).then(async).then(viaFlow).then(toSubscriber).then(dispatcherOne)
      .then(runStream)
      .expect(actors == 2)
      .then(deliver)
      .expect(ran == ["one", "one"])

  run modulesOnlyTest =
    init.then(fromPublisher).then(async).then(toSubscriber).then(runStream)
      .expect(outcome == "Running" and actors == 0)
      .then(deliver)
      .expect(received == 100 and ran == [])

  run deferredFlowTest =
    init.then(fromPublisher).then(viaDeferredFlow).then(dispatcherTwo).then(toDeferredSink).then(runStream)
      .expect(actors == 2)
      .then(deliver)
      .expect(ran == ["two"])

  run runsTwiceTest =
    init.then(fromElements).then(viaFlow).then(toSubscriber).then(runStream).then(deliver).then(runStream)
      .expect(actors == 1 and received == 0)
      .then(deliver)
      .expect(received == 100 and runs == 2)

  run refusedAfterShutdownTest =
    init.then(fromElements).then(viaFlow).then(toSubscriber).then(shutdown).then(runStream)
      .expect(outcome == "Refused" and actors == 0)
}
