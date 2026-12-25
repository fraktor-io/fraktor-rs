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
// Deliberate limits: a stream has at most four stages. `hosts` maps each stage `0..stageCount-1` of the
// last running stream to the smallest stage index sharing its island actor (empty when no stream runs),
// and `actors` counts the islands with a stage across all running streams. Pekko starts an actor for a
// default island without a stage too (`I/PhasedFusingActorMaterializer.scala:586,829-871`: `onIslandReady`
// does not skip an empty default island); that actor ends at once when its dispatcher is configured, and
// fails materialization when its dispatcher is unconfigured (`UseMissingDefaultDispatcher`).
// Partial spawn rollback across nested islands is left to `stream_multi_island_materialization`.

module traversal_phase_island_contract {
  type Action =
    | Init
    | AppendFlow
    | AppendAsyncFlow
    | AppendDispatcherFlow
    | AppendFailingFlow
    | AppendClosingFlow
    | SealAsync
    | SealDispatcher
    | MapValue
    | AttachSinkKeepLeft
    | AttachSinkKeepRight
    | AttachSinkKeepBoth
    | AttachDispatcherSinkKeepLeft
    | UseMissingDefaultDispatcher
    | Materialize
    | Emit
    | Shutdown

  // What the source and the sink gave to the value of the graph; 0 is nothing.
  type Value = { source: int, sink: int }

  // The island identifier of each of the up to four stages; 0 is the default island, -1 is absent.
  type Slots = { s0: int, s1: int, s2: int, s3: int }

  var lastAction: Action

  // The blueprint: the island of each stage (0 is the default island), and what made the islands.
  var slots: Slots
  var stageCount: int
  var fresh: int
  var own1: bool
  var own2: bool
  var own3: bool
  var cut1: bool
  var cut2: bool
  var cut3: bool
  var fault: str
  var faultAt: int
  var keep: str
  var plan: Value
  var badDefaultDispatcher: bool

  // What the user sees. `made` counts the factories that the last materialization ran, `hosts` gives
  // each stage's canonical island leader in the last stream (empty when stopped), `actors` run in all
  // streams.
  var outcome: str
  var made: int
  var hosts: List[int]
  var actors: int
  var value: Value
  var received: int
  var path: List[int]
  var shut: bool

  pure val nothing: Value = { source: 0, sink: 0 }

  pure def putSlot(sl: Slots, idx: int, v: int): Slots =
    if (idx == 1) { ...sl, s1: v }
    else if (idx == 2) { ...sl, s2: v }
    else if (idx == 3) { ...sl, s3: v }
    else { ...sl, s0: v }

  pure def sealSlot(v: int, f: int): int =
    if (v == 0) f else v

  pure def sealSlots(sl: Slots, f: int): Slots = {
    s0: sealSlot(sl.s0, f),
    s1: sealSlot(sl.s1, f),
    s2: sealSlot(sl.s2, f),
    s3: sealSlot(sl.s3, f),
  }

  pure def hasCutAt(c1: bool, c2: bool, c3: bool, n: int): bool =
    (n == 1 and c1) or (n == 2 and c2) or (n == 3 and c3)

  pure def leadersOf(sl: Slots, n: int): List[int] = {
    val l1 = if (sl.s1 == sl.s0) 0 else 1
    val l2 = if (sl.s2 == sl.s0) 0 else if (sl.s2 == sl.s1) 1 else 2
    val l3 = if (sl.s3 == sl.s0) 0 else if (sl.s3 == sl.s1) 1 else if (sl.s3 == sl.s2) 2 else 3
    if (n == 2) [0, l1]
    else if (n == 3) [0, l1, l2]
    else if (n == 4) [0, l1, l2, l3]
    else [0]
  }

  pure def islandCountOf(sl: Slots, n: int): int =
    1 +
    (if (n > 1 and sl.s1 != sl.s0) 1 else 0) +
    (if (n > 2 and sl.s2 != sl.s0 and sl.s2 != sl.s1) 1 else 0) +
    (if (n > 3 and sl.s3 != sl.s0 and sl.s3 != sl.s1 and sl.s3 != sl.s2) 1 else 0)

  pure def routeOf(n: int): List[int] =
    if (n == 2) [0, 1]
    else if (n == 3) [0, 1, 2]
    else if (n == 4) [0, 1, 2, 3]
    else [0]

  pure def hostAt(hs: List[int], i: int): int =
    if (i < hs.length()) hs[i] else -1

  pure def defaultIslandEmpty(sl: Slots, n: int): bool =
    sl.s0 != 0 and
    (n <= 1 or sl.s1 != 0) and
    (n <= 2 or sl.s2 != 0) and
    (n <= 3 or sl.s3 != 0)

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
    slots' = slots,
    stageCount' = stageCount,
    fresh' = fresh,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
    badDefaultDispatcher' = badDefaultDispatcher,
  }

  action init = all {
    lastAction' = Init,
    slots' = { s0: 0, s1: -1, s2: -1, s3: -1 },
    stageCount' = 1,
    fresh' = 1,
    own1' = false,
    own2' = false,
    own3' = false,
    cut1' = false,
    cut2' = false,
    cut3' = false,
    fault' = "None",
    faultAt' = 0,
    keep' = "Open",
    plan' = { source: 1, sink: 0 },
    badDefaultDispatcher' = false,
    outcome' = "None",
    made' = 0,
    hosts' = [],
    actors' = 0,
    value' = nothing,
    received' = 0,
    path' = [],
    shut' = false,
  }

  action addFlow(attributed: bool, broken: str): bool = all {
    keep == "Open",
    stageCount < 3,
    fault == "None",
    slots' = putSlot(slots, stageCount, if (attributed) fresh else 0),
    stageCount' = stageCount + 1,
    fresh' = if (attributed) fresh + 1 else fresh,
    own1' = (own1 or (attributed and stageCount == 1)),
    own2' = (own2 or (attributed and stageCount == 2)),
    own3' = own3,
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = broken,
    faultAt' = if (broken == "None") faultAt else stageCount,
    keep' = keep,
    plan' = plan,
    badDefaultDispatcher' = badDefaultDispatcher,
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
    not(hasCutAt(cut1, cut2, cut3, stageCount)),
    lastAction' = SealAsync,
    slots' = sealSlots(slots, fresh),
    stageCount' = stageCount,
    fresh' = fresh + 1,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = (cut1 or stageCount == 1),
    cut2' = (cut2 or stageCount == 2),
    cut3' = (cut3 or stageCount == 3),
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
    badDefaultDispatcher' = badDefaultDispatcher,
    seesNothingNew,
  }

  // A dispatcher on the stream so far: its stages leave the default island onto a configured dispatcher.
  action sealDispatcher = all {
    keep == "Open",
    not(hasCutAt(cut1, cut2, cut3, stageCount)),
    lastAction' = SealDispatcher,
    slots' = sealSlots(slots, fresh),
    stageCount' = stageCount,
    fresh' = fresh + 1,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = (cut1 or stageCount == 1),
    cut2' = (cut2 or stageCount == 2),
    cut3' = (cut3 or stageCount == 3),
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
    badDefaultDispatcher' = badDefaultDispatcher,
    seesNothingNew,
  }

  action mapValue = all {
    keep == "Open",
    plan.source == 1,
    lastAction' = MapValue,
    slots' = slots,
    stageCount' = stageCount,
    fresh' = fresh,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = { source: 11, sink: 0 },
    badDefaultDispatcher' = badDefaultDispatcher,
    seesNothingNew,
  }

  action attachSink(side: str, combined: Value): bool = all {
    keep == "Open",
    slots' = putSlot(slots, stageCount, 0),
    stageCount' = stageCount + 1,
    fresh' = fresh,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = fault,
    faultAt' = faultAt,
    keep' = side,
    plan' = combined,
    badDefaultDispatcher' = badDefaultDispatcher,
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

  // Attaches a sink in its own configured-dispatcher island (leaving the default island without it).
  action attachDispatcherSinkKeepLeft = all {
    keep == "Open",
    lastAction' = AttachDispatcherSinkKeepLeft,
    slots' = putSlot(slots, stageCount, fresh),
    stageCount' = stageCount + 1,
    fresh' = fresh + 1,
    own1' = (own1 or stageCount == 1),
    own2' = (own2 or stageCount == 2),
    own3' = (own3 or stageCount == 3),
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = fault,
    faultAt' = faultAt,
    keep' = "Left",
    plan' = { source: plan.source, sink: 0 },
    badDefaultDispatcher' = badDefaultDispatcher,
    seesNothingNew,
  }

  // Configures an unconfigured dispatcher on the materializer's default island before materialization.
  action useMissingDefaultDispatcher = all {
    outcome == "None",
    not(shut),
    not(badDefaultDispatcher),
    lastAction' = UseMissingDefaultDispatcher,
    slots' = slots,
    stageCount' = stageCount,
    fresh' = fresh,
    own1' = own1,
    own2' = own2,
    own3' = own3,
    cut1' = cut1,
    cut2' = cut2,
    cut3' = cut3,
    fault' = fault,
    faultAt' = faultAt,
    keep' = keep,
    plan' = plan,
    badDefaultDispatcher' = true,
    seesNothingNew,
  }

  action materialize = {
    val runs = not(shut) and fault == "None" and not(badDefaultDispatcher)
    val closes = shut or fault == "ShutsDown"
    val nextHosts = leadersOf(slots, stageCount)
    val count = islandCountOf(slots, stageCount)
    all {
      keep != "Open",
      actors < 5,
      lastAction' = Materialize,
      keepsBlueprint,
      outcome' = if (runs) "Running" else "Failed",
      made' = if (shut) 0 else if (fault == "Fails") faultAt + 1 else stageCount,
      hosts' = if (runs) nextHosts else [],
      actors' = if (closes) 0 else if (runs) actors + count else actors,
      value' = if (runs) plan else nothing,
      received' = received,
      path' = path,
      shut' = closes,
    }
  }

  // The source of the last stream emits. Each stage writes its number on the element.
  action emit = all {
    hosts.length() > 0,
    received < 2,
    lastAction' = Emit,
    keepsBlueprint,
    outcome' = outcome,
    made' = made,
    hosts' = hosts,
    actors' = actors,
    value' = value,
    received' = received + 1,
    path' = routeOf(stageCount),
    shut' = shut,
  }

  action shutdown = all {
    not(shut),
    lastAction' = Shutdown,
    keepsBlueprint,
    outcome' = outcome,
    made' = made,
    hosts' = [],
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
    sealDispatcher,
    mapValue,
    attachSinkKeepLeft,
    attachSinkKeepRight,
    attachSinkKeepBoth,
    attachDispatcherSinkKeepLeft,
    useMissingDefaultDispatcher,
    materialize,
    emit,
    shutdown,
  }

  val runsNow = hosts.length() > 0

  // A stage with an async boundary or a dispatcher runs alone.
  val inv_attribute_makes_an_island = {
    val h0 = hostAt(hosts, 0)
    val h1 = hostAt(hosts, 1)
    val h2 = hostAt(hosts, 2)
    val h3 = hostAt(hosts, 3)
    not(runsNow) or and {
      not(own1) or (h1 != h0 and (stageCount <= 2 or h1 != h2) and (stageCount <= 3 or h1 != h3)),
      not(own2) or (h2 != h0 and h2 != h1 and (stageCount <= 3 or h2 != h3)),
      not(own3) or (h3 != h0 and h3 != h1 and h3 != h2),
    }
  }

  // `.async` parts what comes before it from what comes after it.
  val inv_seal_parts_the_stream = {
    val h0 = hostAt(hosts, 0)
    val h1 = hostAt(hosts, 1)
    val h2 = hostAt(hosts, 2)
    val h3 = hostAt(hosts, 3)
    not(runsNow) or and {
      not(cut1) or h0 != h1,
      stageCount <= 2 or not(cut1 or cut2) or h0 != h2,
      stageCount <= 3 or not(cut1 or cut2 or cut3) or h0 != h3,
      stageCount <= 2 or not(cut2) or h1 != h2,
      stageCount <= 3 or not(cut2 or cut3) or h1 != h3,
      stageCount <= 3 or not(cut3) or h2 != h3,
    }
  }

  // Nothing else parts two stages: they are fused.
  val inv_other_stages_are_fused = {
    val h0 = hostAt(hosts, 0)
    val h1 = hostAt(hosts, 1)
    val h2 = hostAt(hosts, 2)
    val h3 = hostAt(hosts, 3)
    not(runsNow) or and {
      own1 or cut1 or h0 == h1,
      stageCount <= 2 or own2 or cut1 or cut2 or h0 == h2,
      stageCount <= 3 or own3 or cut1 or cut2 or cut3 or h0 == h3,
      stageCount <= 2 or own1 or own2 or cut2 or h1 == h2,
      stageCount <= 3 or own1 or own3 or cut2 or cut3 or h1 == h3,
      stageCount <= 3 or own2 or own3 or cut3 or h2 == h3,
    }
  }

  val inv_every_stage_runs_once = {
    val h0 = hostAt(hosts, 0)
    val h1 = hostAt(hosts, 1)
    val h2 = hostAt(hosts, 2)
    val h3 = hostAt(hosts, 3)
    not(runsNow) or and {
      hosts.length() == stageCount,
      h0 == 0,
      stageCount <= 1 or h1 == 0 or h1 == 1,
      stageCount <= 2 or h2 == 0 or (h2 == 1 and h1 == 1) or h2 == 2,
      stageCount <= 3 or h3 == 0 or (h3 == 1 and h1 == 1) or (h3 == 2 and h2 == 2) or h3 == 3,
    }
  }

  val inv_failure_runs_nothing = outcome == "Failed" implies hosts.length() == 0
  val inv_shutdown_ends_all = shut implies (hosts.length() == 0 and actors == 0)
  val inv_visit_makes_every_stage = outcome == "Running" implies made == stageCount
  val inv_value_has_the_kept_sides = outcome == "Running" implies and {
    (value.source > 0) == (keep != "Right"),
    (value.sink > 0) == (keep != "Left"),
  }
  val inv_element_passes_every_stage = received > 0 implies path.length() == stageCount
  val inv_missing_default_dispatcher_fails =
    (outcome != "None" and badDefaultDispatcher) implies (outcome == "Failed" and hosts.length() == 0)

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
    inv_missing_default_dispatcher_fails,
  }

  run fusedStreamTest =
    init.then(appendFlow).then(attachSinkKeepLeft).then(materialize).then(emit)
      .expect(hosts == [0, 0, 0] and actors == 1 and value == { source: 1, sink: 0 } and path == [0, 1, 2])

  run asyncFlowTest =
    init.then(appendAsyncFlow).then(attachSinkKeepBoth).then(materialize).then(emit)
      .expect(hosts == [0, 1, 0] and actors == 2 and value == { source: 1, sink: 2 } and path == [0, 1, 2])

  run dispatcherFlowTest =
    init.then(appendFlow).then(appendDispatcherFlow).then(attachSinkKeepRight).then(materialize).then(emit)
      .expect(hosts == [0, 0, 2, 0] and actors == 2 and value == { source: 0, sink: 2 })

  run nestedIslandTest =
    init.then(appendAsyncFlow).then(sealAsync).then(appendFlow).then(attachSinkKeepLeft).then(materialize).then(emit)
      .expect(hosts == [0, 1, 2, 2] and actors == 3 and path == [0, 1, 2, 3])

  run mappedValueTest =
    init.then(mapValue).then(sealAsync).then(attachSinkKeepBoth).then(materialize)
      .expect(hosts == [0, 1] and value == { source: 11, sink: 2 })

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
      .expect(actors == 0 and hosts == [])
      .then(materialize)
      .expect(outcome == "Failed" and made == 0)

  run emptyDefaultIslandRunsTest =
    init.then(sealDispatcher).then(attachDispatcherSinkKeepLeft).then(materialize).then(emit)
      .expect(outcome == "Running" and hosts == [0, 1] and actors == 2 and value == { source: 1, sink: 0 } and path == [0, 1])

  run emptyDefaultIslandMissingDispatcherTest =
    init.then(sealDispatcher).then(attachDispatcherSinkKeepLeft).then(useMissingDefaultDispatcher).then(materialize)
      .expect(outcome == "Failed" and made == 2 and hosts == [] and actors == 0 and not(shut))
}
