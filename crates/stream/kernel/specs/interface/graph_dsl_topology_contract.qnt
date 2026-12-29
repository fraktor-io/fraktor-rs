// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Wiring the ports of a `GraphDSL.Builder`: what each arrow does, what it answers when it cannot wire, and that
// the builder goes on after a refusal. A `Merge` and a `Broadcast` with two ports each, two sources and two sinks.
// The subscription timeout of `SourceSink` is not part of this contract. fraktor has no such stage yet, and the change
// that ports it writes a contract of its own: GAP-GDT-002, #74, approved by the owner (2026-12-30, #3588).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1702-1975
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:28-260
// Differences: none.
module graph_dsl_topology_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:107-108
  pure val OUTLETS: Set[Outlet] = Set(FirstSource, SecondSource, MergeOut, BroadcastOut0, BroadcastOut1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:223-224
  pure val INLETS: Set[Inlet] = Set(MergeIn0, MergeIn1, BroadcastIn, FirstSink, SecondSink)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:221-226
  type Outlet = FirstSource | SecondSource | MergeOut | BroadcastOut0 | BroadcastOut1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:221-226
  type Inlet = MergeIn0 | MergeIn1 | BroadcastIn | FirstSink | SecondSink

  // What the last arrow answered. A refusal names the port or the kind of port that is missing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1711-1723
  type Outcome = NotWired | Wired | OutletTaken(Outlet) | InletTaken(Inlet) | NoFreeInlet | NoFreeOutlet
    | AttributesRefused

  // The ports that the resulting shape has: none, the ports that are still open, or all of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1795-1821
  type Exposure = ClosedShape | OpenPorts | EveryPort

  // fraktor-added: a builder is used for one graph, which is built or refused.
  type Graph = Unbuilt | Built(Exposure) | Refused(Exposure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1703-1704
  type State = {
    openOuts: Set[Outlet], openIns: Set[Inlet], outcome: Outcome, graph: Graph,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init | Connect({ from: Outlet, to: Inlet }) | ToFanIn({ from: Outlet }) | FromFanOut({ to: Inlet })
    | FromFanIn({ to: Inlet, from: Outlet }) | SetAttributes | Build({ exposure: Exposure }) | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1703-1706
  pure val initial: State = {
    openOuts: OUTLETS, openIns: INLETS, outcome: NotWired, graph: Unbuilt,
  }

  // One wire. It takes both ports or, when one of them is taken, neither. The outlet is looked at first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1711-1723
  pure def addEdge(s: State, from: Outlet, into: Inlet): State =
    if (not(from.in(s.openOuts))) { ...s, outcome: OutletTaken(from) }
    else if (not(into.in(s.openIns))) { ...s, outcome: InletTaken(into) }
    else { ...s, openOuts: s.openOuts.exclude(Set(from)), openIns: s.openIns.exclude(Set(into)), outcome: Wired }

  // `outlet ~> merge`
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1858-1867
  pure def intoMerge(s: State, from: Outlet): State =
    if (MergeIn0.in(s.openIns)) addEdge(s, from, MergeIn0)
    else if (MergeIn1.in(s.openIns)) addEdge(s, from, MergeIn1)
    else { ...s, outcome: NoFreeInlet }

  // `inlet <~ broadcast`
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1902-1911
  pure def outOfBroadcast(s: State, into: Inlet): State =
    if (BroadcastOut0.in(s.openOuts)) addEdge(s, BroadcastOut0, into)
    else if (BroadcastOut1.in(s.openOuts)) addEdge(s, BroadcastOut1, into)
    else { ...s, outcome: NoFreeOutlet }

  // `inlet <~ merge <~ outlet`. The first arrow wires the outlet of the merge, even if the merge has no free
  // inlet. Only the second arrow is refused then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1913-1919
  pure def throughMerge(s: State, into: Inlet, from: Outlet): State = {
    val first = addEdge(s, MergeOut, into)
    if (first.outcome == Wired) intoMerge(first, from) else first
  }

  // Whether the exposed ports are the open ones.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1814-1818
  pure def exposesTheOpenPorts(s: State, exposure: Exposure): bool = match exposure {
    | ClosedShape => s.openOuts == Set() and s.openIns == Set()
    | OpenPorts => true
    | EveryPort => s.openOuts == OUTLETS and s.openIns == INLETS
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1795-1821
  pure def result(s: State, exposure: Exposure): State =
    { ...s, graph: if (exposesTheOpenPorts(s, exposure)) Built(exposure) else Refused(exposure) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1703-1706
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: one arrow, with the state that follows it.
  action wiring(after: State, step: Action): bool = all {
    state.graph == Unbuilt,
    state' = after,
    lastAction' = step,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1849-1850
  action connect(o: Outlet, i: Inlet): bool = wiring(addEdge(state, o, i), Connect({ from: o, to: i }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1858-1867
  action toFanIn(o: Outlet): bool = wiring(intoMerge(state, o), ToFanIn({ from: o }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1902-1911
  action fromFanOut(i: Inlet): bool = wiring(outOfBroadcast(state, i), FromFanOut({ to: i }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1913-1919
  action fromFanIn(i: Inlet, o: Outlet): bool = wiring(throughMerge(state, i, o), FromFanIn({ to: i, from: o }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1944-1950
  action setAttributes: bool = wiring({ ...state, outcome: AttributesRefused }, SetAttributes)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1795-1821
  action build(e: Exposure): bool = wiring(result(state, e), Build({ exposure: e }))

  // fraktor-added: a builder that is left alone. It keeps the model from a deadlock once the graph is built.
  action idle: bool = all { state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet o = OUTLETS.oneOf()
    nondet i = INLETS.oneOf()
    nondet e = Set(ClosedShape, OpenPorts, EveryPort).oneOf()
    any {
      connect(o, i), toFanIn(o), fromFanOut(i), fromFanIn(i, o), setAttributes, build(e),
      idle,
    }
  }

  // fraktor-added: negative control, a second wire at an inlet that is taken.
  action mutantDoubleWire(o: Outlet, i: Inlet): bool =
    wiring({ ...state, openOuts: state.openOuts.exclude(Set(o)), outcome: Wired }, Connect({ from: o, to: i }))

  // fraktor-added: negative control, a builder that refuses every arrow after the first refusal.
  action mutantPoisoned(o: Outlet, i: Inlet): bool = wiring(state, Connect({ from: o, to: i }))

  // fraktor-added: negative control, the inlet is looked at before the outlet.
  action mutantInletFirst(o: Outlet, i: Inlet): bool =
    wiring({ ...state, outcome: InletTaken(i) }, Connect({ from: o, to: i }))

  // fraktor-added: negative control, `sink <~ merge` without its wire when the merge is full.
  action mutantFullMergeIsNotWired(i: Inlet, o: Outlet): bool =
    wiring({ ...state, outcome: NoFreeInlet }, FromFanIn({ to: i, from: o }))

  // fraktor-added: negative control, a graph with an open port that its shape does not have.
  action mutantHiddenOpenPort: bool =
    wiring({ ...state, graph: Built(ClosedShape) }, Build({ exposure: ClosedShape }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1711-1715
  val everyWireTakesTwoPorts: bool = state.openOuts.size() == state.openIns.size()

  // A refusal has a reason in the ports as they are. So a refusal changes no port, and an arrow between two open
  // ports is never refused, whatever came before it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1716-1722
  val refusalsAreAboutTheirPorts: bool = match lastAction {
    | Connect(arrow) => match state.outcome {
        | OutletTaken(port) => port == arrow.from and not(port.in(state.openOuts))
        | InletTaken(port) => port == arrow.to and not(port.in(state.openIns)) and arrow.from.in(state.openOuts)
        | Wired => not(arrow.from.in(state.openOuts)) and not(arrow.to.in(state.openIns))
        | _ => false
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1829-1843
  val searchesFailOnlyWithoutAFreePort: bool = and {
    state.outcome == NoFreeInlet implies state.openIns.intersect(Set(MergeIn0, MergeIn1)) == Set(),
    state.outcome == NoFreeOutlet implies state.openOuts.intersect(Set(BroadcastOut0, BroadcastOut1)) == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1913-1919
  val theFirstReverseArrowIsWired: bool = match lastAction {
    | FromFanIn(arrow) => not(MergeOut.in(state.openOuts)) or not(arrow.to.in(state.openIns))
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1829-1843
  val theLowestFreePortIsTaken: bool = match lastAction {
    | ToFanIn(_) => state.outcome == Wired implies not(MergeIn0.in(state.openIns))
    | FromFanOut(_) => state.outcome == Wired implies not(BroadcastOut0.in(state.openOuts))
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1814-1818
  val onlyOpenPortsAreExposed: bool = match state.graph {
    | Built(exposure) => exposesTheOpenPorts(state, exposure)
    | Refused(exposure) => not(exposesTheOpenPorts(state, exposure))
    | Unbuilt => true
  }

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    everyWireTakesTwoPorts, refusalsAreAboutTheirPorts, searchesFailOnlyWithoutAFreePort,
    theFirstReverseArrowIsWired, theLowestFreePortIsTaken, onlyOpenPortsAreExposed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:191-204
  run fullFanInTest = init
    .then(toFanIn(FirstSource)).expect(state.outcome == Wired and invariant)
    .then(toFanIn(SecondSource)).expect(state.openIns == Set(BroadcastIn, FirstSink, SecondSink) and invariant)
    .then(fromFanIn(FirstSink, SecondSource))
    .expect(state.outcome == NoFreeInlet and state.openIns == Set(BroadcastIn, SecondSink) and invariant)
    .then(build(OpenPorts)).expect(state.graph == Built(OpenPorts) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala:220-235
  run fullFanOutTest = init
    .then(connect(FirstSource, BroadcastIn)).expect(state.outcome == Wired and invariant)
    .then(fromFanOut(SecondSink)).expect(state.outcome == Wired and invariant)
    .then(fromFanOut(FirstSink)).expect(state.outcome == Wired and invariant)
    .then(connect(FirstSource, BroadcastIn)).expect(state.outcome == OutletTaken(FirstSource) and invariant)
    .then(build(OpenPorts)).expect(state.graph == Built(OpenPorts) and invariant)

  // Every way to refuse an arrow, then the arrows that close the graph.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1711-1723
  run wiringGoesOnAfterEveryRefusalTest = init
    .then(connect(FirstSource, MergeIn0)).expect(state.outcome == Wired and invariant)
    .then(connect(FirstSource, MergeIn1)).expect(state.outcome == OutletTaken(FirstSource) and invariant)
    .then(connect(SecondSource, MergeIn0)).expect(state.outcome == InletTaken(MergeIn0) and invariant)
    .then(toFanIn(FirstSource)).expect(state.outcome == OutletTaken(FirstSource) and invariant)
    .then(toFanIn(BroadcastOut0)).expect(state.outcome == Wired and invariant)
    .then(toFanIn(SecondSource)).expect(state.outcome == NoFreeInlet and invariant)
    .then(connect(SecondSource, BroadcastIn)).expect(state.outcome == Wired and invariant)
    .then(fromFanOut(BroadcastIn)).expect(state.outcome == InletTaken(BroadcastIn) and invariant)
    .then(fromFanOut(FirstSink)).expect(state.outcome == Wired and invariant)
    .then(fromFanOut(SecondSink)).expect(state.outcome == NoFreeOutlet and invariant)
    .then(setAttributes).expect(state.outcome == AttributesRefused and invariant)
    .then(connect(MergeOut, SecondSink)).expect(state.outcome == Wired and invariant)
    .then(build(ClosedShape)).expect(state.graph == Built(ClosedShape) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1913-1919
  run reverseArrowsThroughAFanInTest = init
    .then(fromFanIn(FirstSink, FirstSource)).expect(state.outcome == Wired and not(MergeIn0.in(state.openIns)) and invariant)
    .then(fromFanIn(SecondSink, SecondSource)).expect(state.outcome == OutletTaken(MergeOut) and invariant)
    .then(connect(SecondSource, MergeIn1)).expect(state.outcome == Wired and invariant)
    .then(idle).expect(invariant)

  // The first arrow of the pair is wired, the second one is refused because of its outlet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1913-1919
  run reverseArrowsFromATakenOutletTest = init
    .then(connect(FirstSource, BroadcastIn)).expect(state.outcome == Wired and invariant)
    .then(fromFanIn(FirstSink, FirstSource))
    .expect(state.outcome == OutletTaken(FirstSource) and not(FirstSink.in(state.openIns)) and invariant)
    .then(toFanIn(SecondSource)).expect(state.outcome == Wired and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1814-1818
  run hiddenOpenPortIsRefusedTest = init
    .then(connect(FirstSource, FirstSink)).expect(state.outcome == Wired and invariant)
    .then(build(ClosedShape)).expect(state.graph == Refused(ClosedShape) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1814-1818
  run wiredPortInTheShapeIsRefusedTest = init
    .then(connect(FirstSource, FirstSink)).expect(state.outcome == Wired and invariant)
    .then(build(EveryPort)).expect(state.graph == Refused(EveryPort) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1795-1821
  run everyPortStaysOpenTest = init.then(build(EveryPort)).expect(state.graph == Built(EveryPort) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantDoubleWireTest = init
    .then(connect(FirstSource, FirstSink)).then(mutantDoubleWire(SecondSource, FirstSink))
    .expect(not(everyWireTakesTwoPorts) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPoisonedTest = init
    .then(connect(FirstSource, FirstSink)).then(connect(FirstSource, SecondSink))
    .then(mutantPoisoned(SecondSource, SecondSink))
    .expect(not(refusalsAreAboutTheirPorts) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInletFirstTest = init
    .then(connect(FirstSource, FirstSink)).then(mutantInletFirst(FirstSource, FirstSink))
    .expect(not(refusalsAreAboutTheirPorts) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFullMergeIsNotWiredTest = init
    .then(toFanIn(FirstSource)).then(toFanIn(SecondSource)).then(mutantFullMergeIsNotWired(FirstSink, BroadcastOut0))
    .expect(not(theFirstReverseArrowIsWired) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHiddenOpenPortTest = init.then(mutantHiddenOpenPort)
    .expect(not(onlyOpenPortsAreExposed) and not(invariant))
}
