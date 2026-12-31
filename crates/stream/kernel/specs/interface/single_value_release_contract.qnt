// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stage lets go of a single user value, or of the values that it collects, and what its neighbour hears next.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:244-273, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:95-130, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:468-585, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2487-2529, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:887-966
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:29-53, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDetacherSpec.scala:31-38, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:195-240, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartitionSpec.scala:112-143, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartitionSpec.scala:273-316, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanAsyncSpec.scala:61-74
// Differences: none.
//
// A stage holds one to three values until an event leaves it no use for them. Which stage and which event that is
// depends on the route. Then the stage signals its neighbour, unless nobody waits for a signal.
//
// The JVM has no destructors. Pekko clears a reference, and every value behind it is gone. In Rust the release of a
// value runs code of the user, and that may panic. Pekko releases without a condition, so such a panic changes neither
// the signal nor the release of the other values. The spec therefore takes the values one by one, with a transition of
// its own for a release that panics. A second panic while the first one unwinds would end the process, so no two of
// them may meet. The order of the values, and whether the signal leaves before or after them, is not a part of the
// contract.
module single_value_release_contract {
  // fraktor-added: the most values that a stage holds here.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: every stage and event of the spec.
  pure val ROUTES: Set[Route] = Set(
    SeqFails, SeqStops, SeqUnread, TailAndError, DetacherFails,
    PartitionRefuses, PartitionSkips, PartitionToClosed, PartitionPendingLeaves, ScanCompletes,
  )

  // fraktor-added: the values that a stage holds.
  type Value = First | Second | Third

  // The stage and its event. `Sink.seq` whose upstream fails, whose stream is stopped, or whose upstream completes when
  // nobody has the result. A `statefulMap` with its last element and the failure of its upstream, whose downstream
  // cancels. A detacher whose upstream fails. A partition whose function fails and stops or resumes the stage, whose
  // element is for a closed outlet, or whose waiting element is for an outlet that cancels. A `scanAsync` whose
  // future completes with the next result.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:887-966
  type Route =
    | SeqFails
    | SeqStops
    | SeqUnread
    | TailAndError
    | DetacherFails
    | PartitionRefuses
    | PartitionSkips
    | PartitionToClosed
    | PartitionPendingLeaves
    | ScanCompletes

  // fraktor-added: what the neighbour that waits has heard: nothing, a failure, the end of a stream that was stopped, a
  // demand, an element, or the panic of a destructor in place of one of them.
  type Signal = Unheard | Failure | AbruptEnd | Demand | Element | Panic

  // fraktor-added: the stage holds its values, lets go of them, or has signalled.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares: the values that are released, those whose destructor panicked, what the
  // neighbour has heard, and how many destructors would have panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], signal: Signal, met: int }

  // fraktor-added: one record. `brittle` has the values whose destructor panics, and `left` those still to go.
  type State = { seen: Seen, route: Route, brittle: Set[Value], phase: Phase, left: Set[Value] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ route: Route, brittle: Set[Value] })
    | LetGo
    | Release({ value: Value })
    | ReleasePanics({ value: Value })
    | Finish
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // `buf` has every element, `emit` has the last element while its continuation has the failure, and a detacher and a
  // partition have one element. A `scanAsync` has the completed future with what that keeps, and the current value,
  // which the result replaces (Ops.scala:539-543).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2515-2521
  pure def held(route: Route): Set[Value] =
    if (Set(SeqFails, SeqStops, SeqUnread).contains(route)) VALUES
    else if (Set(TailAndError, ScanCompletes).contains(route)) Set(First, Second)
    else Set(First)

  // `failStage` and `tryFailure` pass a failure on, `postStop` fails the result, and `pull` asks for the next element.
  // `pushAndPullOrFinish` pushes the result of a scan (Ops.scala:523-526). Nobody waits for a result that nobody has,
  // or behind a cancellation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:254-267
  pure def nextSignal(route: Route): Signal =
    if (Set(SeqFails, DetacherFails, PartitionRefuses).contains(route)) Failure
    else if (route == SeqStops) AbruptEnd
    else if (route == ScanCompletes) Element
    else if (Set(SeqUnread, TailAndError).contains(route)) Unheard
    else Demand

  // fraktor-added: the stage holds its values.
  pure def initial(route: Route, brittle: Set[Value]): State = {
    seen: { released: Set(), panicked: Set(), signal: Unheard, met: 0 },
    route: route, brittle: brittle, phase: Open, left: held(route),
  }

  // One value goes, whatever the destructors before it did.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:959-960
  pure def without(s: State, value: Value, panics: bool): State = {
    seen: {
      released: s.seen.released.union(Set(value)),
      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,
      signal: Unheard,
      met: 0,
    },
    route: s.route, brittle: s.brittle, phase: Releasing, left: s.left.exclude(Set(value)),
  }

  // The neighbour hears what it would hear without a panic.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:961-964
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked,
      signal: nextSignal(s.route),
      met: s.seen.met,
    },
    route: s.route, brittle: s.brittle, phase: Over, left: s.left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:44-52
  action init: bool = {
    nondet route = ROUTES.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    initWith(route, brittle.intersect(held(route)))
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(route: Route, brittle: Set[Value]): bool = all {
    state' = initial(route, brittle), lastAction' = Begin({ route: route, brittle: brittle }),
  }

  // The event of the route: a failure, a completion or a cancellation, a stop, or an element that goes nowhere.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:953-960
  action letGo: bool = all { state.phase == Open, state' = { ...state, phase: Releasing }, lastAction' = LetGo }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:960
  action release(value: Value): bool = all {
    state.phase == Releasing,
    state.left.contains(value),
    not(state.brittle.contains(value)),
    state' = without(state, value, false),
    lastAction' = Release({ value: value }),
  }

  // fraktor-added: the destructor of the value panics. The panic ends there.
  action releasePanics(value: Value): bool = all {
    state.phase == Releasing,
    state.left.contains(value),
    state.brittle.contains(value),
    state' = without(state, value, true),
    lastAction' = ReleasePanics({ value: value }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:961-964
  action finish: bool = all {
    state.phase == Releasing,
    state.left == Set(),
    state' = over(state),
    lastAction' = Finish,
  }

  // fraktor-added: terminal stutter once everything is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.phase == Over, state' = state, lastAction' = Idle }

  // fraktor-added: the stage lets go, a value goes, or the neighbour hears of it.
  action step: bool = {
    nondet value = VALUES.oneOf()
    any { letGo, release(value), releasePanics(value), finish, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:960
  val aPanicKeepsNoOtherValue: bool = state.seen.released == held(state.route).exclude(state.left)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-267
  val aPanicReplacesNoSignal: bool =
    state.seen.signal == (if (state.phase == Over) nextSignal(state.route) else Unheard)

  // fraktor-added: a destructor that panics has run, and its panic is no other one's.
  val onlyBrittleValuesPanic: bool = state.seen.panicked == state.seen.released.intersect(state.brittle)

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:953-966
  val invariant: bool = and {
    aPanicKeepsNoOtherValue,
    aPanicReplacesNoSignal,
    onlyBrittleValuesPanic,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:260-263
  run aFailedSeqSinkReleasesEveryValueTest = initWith(SeqFails, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.signal == Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala:44-52
  run aStoppedSeqSinkReleasesEveryValueTest = initWith(SeqStops, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.signal == AbruptEnd)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:254-258
  run anUnreadCollectionReleasesEveryValueTest = initWith(SeqUnread, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.signal == Unheard)

  // fraktor-added: one panic between two quiet values keeps none of them.
  run onePanicKeepsNoQuietValueTest = initWith(SeqFails, Set(Second))
    .then(letGo).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.signal == Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2515-2521
  run theLastElementAndTheFailureGoOneByOneTest = initWith(TailAndError, Set(First, Second))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == Set(First, Second))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDetacherSpec.scala:31-38
  run aDetacherPassesTheFailureOnTest = initWith(DetacherFails, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.signal == Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:898-900
  run aPartitionPassesTheFailureOfItsFunctionOnTest = initWith(PartitionRefuses, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.signal == Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartitionSpec.scala:293-316
  run aPartitionAsksAgainAfterASkippedValueTest = initWith(PartitionSkips, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:917-918
  run aPartitionAsksAgainAfterAValueForAClosedOutletTest = initWith(PartitionToClosed, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:959-964
  run aPartitionAsksAgainAfterTheOutletOfItsValueLeftTest = initWith(PartitionPendingLeaves, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:539-543
  run aScanPassesTheResultOfACompletedFutureOnTest = initWith(ScanCompletes, Set(First, Second))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == Set(First, Second) and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:953-966
  run aQuietValueGoesWithoutAPanicTest = initWith(PartitionPendingLeaves, Set())
    .then(letGo).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.panicked == Set() and state.seen.signal == Demand)
}
