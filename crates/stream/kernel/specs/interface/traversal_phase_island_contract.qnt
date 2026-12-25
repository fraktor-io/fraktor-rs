// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// From the traversal of a linear stream to the actors that run its islands.
//
// Written from Apache Pekko v2.0.0 (`I` is `stream/src/main/scala/org/apache/pekko/stream/impl`, `T` is
// `stream-tests/src/test/scala/org/apache/pekko/stream`):
// - `I/TraversalBuilder.scala:478-481,857-860` and `stream/.../Attributes.scala:86-92`: an async
//   boundary and a dispatcher both make an island of what they are set on.
//   `T/impl/TraversalBuilderSpec.scala:415-433` and `T/scaladsl/AttributesSpec.scala:314-337` show it.
// - `I/PhasedFusingActorMaterializer.scala:526-581`: one visit of the traversal makes the logic and the
//   value of each stage together (`:532-538`) and evaluates the values on a stack (`:550-566`).
// - `I/PhasedFusingActorMaterializer.scala:586-587,829-871`: the actors of the islands start after the
//   visit, so a failed visit starts none.
// - `I/PhasedFusingActorMaterializer.scala:491,583-594` and `T/ActorMaterializerSpec.scala:114-134`:
//   a materializer that has shut down refuses, also when it shuts down during the visit.
// - `T/impl/TraversalBuilderSpec.scala:39-49,79-97,229-328`: wiring and `Keep`.
//
// Stage 0 is the source, the last stage is the sink. A step ends when every actor is at rest.
//
// Deliberate limits: a stream has at most four stages. `hosts` and `actors` count the islands with a
// stage. Pekko starts an actor for a default island without a stage too (`onIslandReady` does not look
// at the number of logics), and that actor ends at once. This contract says nothing about it.
// An actor that cannot start is left to `stream_multi_island_materialization`.

module traversal_phase_island_contract {
  type Action =
    | Init
    | AppendFlow
    | AppendAsyncFlow
    | AppendDispatcherFlow
    | AppendFailingFlow
    | AppendClosingFlow
    | SealAsync
    | MapValue
    | AttachSinkKeepLeft
    | AttachSinkKeepRight
    | AttachSinkKeepBoth
    | Materialize
    | Emit
    | Shutdown

  // What the source and the sink gave to the value of the graph; 0 is nothing.
  type Value = { source: int, sink: int }

  var lastAction: Action

  // The blueprint: the island of each stage (0 is the default island), and what made the islands.
  var island: int -> int
  var route: List[int]
  var fresh: int
  var own: Set[int]
  var cuts: Set[int]
  var fault: str
  var faultAt: int
  var keep: str
  var plan: Value

  // What the user sees. `made` counts the factories that the last materialization ran, `hosts` are the
  // stages by the actor that runs them in the last stream, `actors` run in all streams.
  var outcome: str
  var made: int
  var hosts: Set[Set[int]]
  var actors: int
  var value: Value
  var received: int
  var path: List[int]
  var shut: bool

  val nothing: Value = { source: 0, sink: 0 }
  val stages = island.keys()
  val islands = stages.map(i => stages.filter(j => island.get(i) == island.get(j)))

  action seesNothingNew = all {
    outcome' = outcome,
    made' = made,
    hosts' = hosts,
    actors' = actors,
    value' = value,
    received' = received,
    path' = path,
    shut' = shut,
  }

  action keepsBlueprint = all {
    island' = island,
    route' = route,
    fresh' = fresh,
    own' = own,
    cuts' = cuts,
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
  }

  action init = all {
    lastAction' = Init,
    island' = Map(0 -> 0),
    route' = [0],
    fresh' = 1,
    own' = Set(),
    cuts' = Set(),
    fault' = "None",
    faultAt' = 0,
    keep' = "Open",
    plan' = { source: 1, sink: 0 },
    outcome' = "None",
    made' = 0,
    hosts' = Set(),
    actors' = 0,
    value' = nothing,
    received' = 0,
    path' = [],
    shut' = false,
  }

  action addFlow(attributed: bool, broken: str): bool = all {
    keep == "Open",
    stages.size() < 3,
    fault == "None",
    island' = island.put(stages.size(), if (attributed) fresh else 0),
    route' = route.append(stages.size()),
    fresh' = fresh + 1,
    own' = if (attributed) own.union(Set(stages.size())) else own,
    cuts' = cuts,
    fault' = broken,
    faultAt' = if (broken == "None") faultAt else stages.size(),
    keep' = keep,
    plan' = plan,
    seesNothingNew,
  }

  action appendFlow = all { lastAction' = AppendFlow, addFlow(false, "None") }
  action appendAsyncFlow = all { lastAction' = AppendAsyncFlow, addFlow(true, "None") }
  action appendDispatcherFlow = all { lastAction' = AppendDispatcherFlow, addFlow(true, "None") }
  action appendFailingFlow = all { lastAction' = AppendFailingFlow, addFlow(false, "Fails") }
  action appendClosingFlow = all { lastAction' = AppendClosingFlow, addFlow(false, "ShutsDown") }

  // `.async` on the stream so far: its stages leave the default island, the ones with an island stay.
  action sealAsync = all {
    keep == "Open",
    not(cuts.contains(stages.size())),
    lastAction' = SealAsync,
    island' = stages.mapBy(i => if (island.get(i) == 0) fresh else island.get(i)),
    route' = route,
    fresh' = fresh + 1,
    own' = own,
    cuts' = cuts.union(Set(stages.size())),
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
    seesNothingNew,
  }

  action mapValue = all {
    keep == "Open",
    plan.source == 1,
    lastAction' = MapValue,
    island' = island,
    route' = route,
    fresh' = fresh,
    own' = own,
    cuts' = cuts,
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = { source: 11, sink: 0 },
    seesNothingNew,
  }

  action attachSink(side: str, combined: Value): bool = all {
    keep == "Open",
    island' = island.put(stages.size(), 0),
    route' = route.append(stages.size()),
    fresh' = fresh,
    own' = own,
    cuts' = cuts,
    fault' = fault,
    faultAt' = faultAt,
    keep' = side,
    plan' = combined,
    seesNothingNew,
  }

  action attachSinkKeepLeft = all {
    lastAction' = AttachSinkKeepLeft,
    attachSink("Left", { source: plan.source, sink: 0 }),
  }
  action attachSinkKeepRight = all {
    lastAction' = AttachSinkKeepRight,
    attachSink("Right", { source: 0, sink: 2 }),
  }
  action attachSinkKeepBoth = all {
    lastAction' = AttachSinkKeepBoth,
    attachSink("Both", { source: plan.source, sink: 2 }),
  }

  action materialize = {
    val runs = not(shut) and fault == "None"
    val closes = shut or fault == "ShutsDown"
    all {
      keep != "Open",
      actors < 5,
      lastAction' = Materialize,
      keepsBlueprint,
      outcome' = if (runs) "Running" else "Failed",
      made' = if (shut) 0 else if (fault == "Fails") faultAt + 1 else stages.size(),
      hosts' = if (runs) islands else Set(),
      actors' = if (closes) 0 else if (runs) actors + islands.size() else actors,
      value' = if (runs) plan else nothing,
      received' = received,
      path' = path,
      shut' = closes,
    }
  }

  // The source of the last stream emits. Each stage writes its number on the element.
  action emit = all {
    hosts != Set(),
    received < 2,
    lastAction' = Emit,
    keepsBlueprint,
    outcome' = outcome,
    made' = made,
    hosts' = hosts,
    actors' = actors,
    value' = value,
    received' = received + 1,
    path' = route,
    shut' = shut,
  }

  action shutdown = all {
    not(shut),
    lastAction' = Shutdown,
    keepsBlueprint,
    outcome' = outcome,
    made' = made,
    hosts' = Set(),
    actors' = 0,
    value' = value,
    received' = received,
    path' = path,
    shut' = true,
  }

  action step = any {
    appendFlow,
    appendAsyncFlow,
    appendDispatcherFlow,
    appendFailingFlow,
    appendClosingFlow,
    sealAsync,
    mapValue,
    attachSinkKeepLeft,
    attachSinkKeepRight,
    attachSinkKeepBoth,
    materialize,
    emit,
    shutdown,
  }

  val runsNow = hosts != Set()

  // A stage with an async boundary or a dispatcher runs alone.
  val inv_attribute_makes_an_island = runsNow implies own.forall(i => hosts.contains(Set(i)))
  // `.async` parts what comes before it from what comes after it.
  val inv_seal_parts_the_stream =
    hosts.forall(h => cuts.forall(c => h.forall(i => i < c) or h.forall(i => i >= c)))
  // Nothing else parts two stages: they are fused.
  val inv_other_stages_are_fused = runsNow implies stages.forall(i => stages.forall(j =>
    (i < j and not(own.contains(i)) and not(own.contains(j)) and cuts.forall(c => j < c or c <= i))
      implies hosts.exists(h => h.contains(i) and h.contains(j))))
  val inv_every_stage_runs_once = runsNow implies stages.forall(i => hosts.filter(h => h.contains(i)).size() == 1)
  val inv_failure_runs_nothing = outcome == "Failed" implies hosts == Set()
  val inv_shutdown_ends_all = shut implies (hosts == Set() and actors == 0)
  val inv_visit_makes_every_stage = outcome == "Running" implies made == stages.size()
  val inv_value_has_the_kept_sides = outcome == "Running" implies and {
    (value.source > 0) == (keep != "Right"),
    (value.sink > 0) == (keep != "Left"),
  }
  val inv_element_passes_every_stage = received > 0 implies path.length() == stages.size()

  val invariant = all {
    inv_attribute_makes_an_island,
    inv_seal_parts_the_stream,
    inv_other_stages_are_fused,
    inv_every_stage_runs_once,
    inv_failure_runs_nothing,
    inv_shutdown_ends_all,
    inv_visit_makes_every_stage,
    inv_value_has_the_kept_sides,
    inv_element_passes_every_stage,
  }

  run fusedStreamTest =
    init.then(appendFlow).then(attachSinkKeepLeft).then(materialize).then(emit)
      .expect(hosts == Set(Set(0, 1, 2)) and actors == 1 and value == { source: 1, sink: 0 } and path == [0, 1, 2])

  run asyncFlowTest =
    init.then(appendAsyncFlow).then(attachSinkKeepBoth).then(materialize).then(emit)
      .expect(hosts == Set(Set(0, 2), Set(1)) and actors == 2 and value == { source: 1, sink: 2 } and path == [0, 1, 2])

  run dispatcherFlowTest =
    init.then(appendFlow).then(appendDispatcherFlow).then(attachSinkKeepRight).then(materialize).then(emit)
      .expect(hosts == Set(Set(0, 1, 3), Set(2)) and actors == 2 and value == { source: 0, sink: 2 })

  run nestedIslandTest =
    init.then(appendAsyncFlow).then(sealAsync).then(appendFlow).then(attachSinkKeepLeft).then(materialize).then(emit)
      .expect(hosts == Set(Set(0), Set(1), Set(2, 3)) and actors == 3 and path == [0, 1, 2, 3])

  run mappedValueTest =
    init.then(mapValue).then(sealAsync).then(attachSinkKeepBoth).then(materialize)
      .expect(hosts == Set(Set(0), Set(1)) and value == { source: 11, sink: 2 })

  run independentStreamsTest =
    init.then(sealAsync).then(attachSinkKeepLeft).then(materialize).then(emit).then(materialize).then(emit)
      .expect(actors == 4 and received == 2 and path == [0, 1])

  run failingFactoryTest =
    init.then(appendAsyncFlow).then(appendFailingFlow).then(attachSinkKeepLeft).then(materialize)
      .expect(outcome == "Failed" and made == 3 and actors == 0 and not(shut))

  run shutdownDuringVisitTest =
    init.then(appendClosingFlow).then(attachSinkKeepLeft).then(materialize)
      .expect(outcome == "Failed" and made == 3 and actors == 0 and shut)
      .then(materialize)
      .expect(outcome == "Failed" and made == 0)

  run shutdownStopsTheStreamTest =
    init.then(appendAsyncFlow).then(attachSinkKeepLeft).then(materialize).then(shutdown)
      .expect(actors == 0 and hosts == Set())
      .then(materialize)
      .expect(outcome == "Failed" and made == 0)
}
