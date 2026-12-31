// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stream lets go of a collection of user values when a publisher, a materializer or an island ends.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-230, stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:123-158, stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-245, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:486-554, stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:104-134
// Differences: none.
//
// Three values wait in one collection until its owner ends. Which collection that is depends on the route.
//
// The JVM has no destructors. Pekko clears a reference, and every value behind it is gone. In Rust the release of a
// value runs code of the user, and that may panic. Pekko releases without a condition, so such a panic changes
// nothing in what is told, what is released, and how the owner ends. The spec therefore takes the values one by one,
// with a transition of its own for a release that panics. A second panic while the first one unwinds would end the
// process, so no two of them may meet. The order of the values is not a part of the contract.
module user_value_release_contract {
  // fraktor-added: everything that the collection holds.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: every collection of the spec.
  pure val ROUTES: Set[Route] = Set(Registered, Finished, Waiting, Retained, Unhandled)

  // fraktor-added: the values of the collection.
  type Value = First | Second | Third

  // The collection and its end. The subscribers of a fanout publisher whose island is shut down, the same when its
  // source completes, subscribers that the island has not taken yet, the publishers that a materializer keeps until
  // its shutdown, and the events that an island has not handled when it stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-230
  type Route = Registered | Finished | Waiting | Retained | Unhandled

  // fraktor-added: the owner is open, lets go of its values, or is over.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares: the values that are released, those whose destructor panicked, the
  // subscribers that got a last signal, whether the owner took its last step, and how many destructors would have
  // panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], told: Set[Value], ended: bool, met: int }

  // fraktor-added: one record. `brittle` has the values whose destructor panics, and `left` those still to go.
  type State = { seen: Seen, route: Route, brittle: Set[Value], phase: Phase, left: Set[Value] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ route: Route, brittle: Set[Value] })
    | TearDown
    | Release({ value: Value })
    | ReleasePanics({ value: Value })
    | Finish
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The routes whose values are subscribers. Each of them gets `onError` or `onComplete` before it goes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-245
  pure def tells(route: Route): bool = Set(Registered, Finished, Waiting).contains(route)

  // fraktor-added: nothing has happened yet.
  pure def initial(route: Route, brittle: Set[Value]): State = {
    seen: { released: Set(), panicked: Set(), told: Set(), ended: false, met: 0 },
    route: route, brittle: brittle, phase: Open, left: VALUES,
  }

  // The last signal reaches every subscriber.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  pure def tornDown(s: State): State = {
    seen: {
      released: Set(), panicked: Set(),
      told: if (tells(s.route)) VALUES else Set(),
      ended: false, met: 0,
    },
    route: s.route, brittle: s.brittle, phase: Releasing, left: s.left,
  }

  // One value goes, whatever the destructors before it did.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:229
  pure def without(s: State, value: Value, panics: bool): State = {
    seen: {
      released: s.seen.released.union(Set(value)),
      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,
      told: s.seen.told,
      ended: false,
      met: 0,
    },
    route: s.route, brittle: s.brittle, phase: Releasing, left: s.left.exclude(Set(value)),
  }

  // The last step: the stage completes, and the materializer forgets the boundary or the island.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:123-127
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked, told: s.seen.told,
      ended: true,
      met: s.seen.met,
    },
    route: s.route, brittle: s.brittle, phase: Over, left: s.left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:486-522
  action init: bool = {
    nondet route = ROUTES.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    initWith(route, brittle)
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(route: Route, brittle: Set[Value]): bool = all {
    state' = initial(route, brittle), lastAction' = Begin({ route: route, brittle: brittle }),
  }

  // The owner ends: `shutdown`, `completeDownstream`, or `postStop`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
  action tearDown: bool = all { state.phase == Open, state' = tornDown(state), lastAction' = TearDown }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:229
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:123-127
  action finish: bool = all {
    state.phase == Releasing,
    state.left == Set(),
    state' = over(state),
    lastAction' = Finish,
  }

  // fraktor-added: terminal stutter once everything is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.phase == Over, state' = state, lastAction' = Idle }

  // fraktor-added: the owner ends, lets go of a value, or takes its last step.
  action step: bool = {
    nondet value = VALUES.oneOf()
    any { tearDown, release(value), releasePanics(value), finish, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  val aPanicKeepsNoOtherValue: bool = state.seen.released == VALUES.exclude(state.left)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-231
  val everySubscriberIsTold: bool =
    state.seen.told == (if (state.phase != Open and tells(state.route)) VALUES else Set())

  // fraktor-added: a destructor that panics has run, and its panic is no other one's.
  val onlyBrittleValuesPanic: bool = state.seen.panicked == state.seen.released.intersect(state.brittle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:123-127
  val theOwnerTakesItsLastStep: bool = state.seen.ended == (state.phase == Over)

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  val invariant: bool = and {
    aPanicKeepsNoOtherValue,
    everySubscriberIsTold,
    onlyBrittleValuesPanic,
    theOwnerTakesItsLastStep,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:226-230
  run aShutdownReleasesEveryRegisteredSubscriberTest = initWith(Registered, VALUES)
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:205-221
  run aCompletionReleasesEveryFinishedSubscriberTest = initWith(Finished, VALUES)
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-245
  run aShutdownReleasesEveryWaitingSubscriberTest = initWith(Waiting, VALUES)
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  run aShutdownReleasesEveryRetainedPublisherTest = initWith(Retained, VALUES)
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
  run aStopReleasesEveryUnhandledEventTest = initWith(Unhandled, VALUES)
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // fraktor-added: one panic between two quiet values keeps none of them.
  run onePanicKeepsNoQuietValueTest = initWith(Registered, Set(Second))
    .then(tearDown).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // fraktor-added: one panic does not end the process, but it must not keep the owner from its last step.
  run onePanicKeepsNoLastStepTest = initWith(Unhandled, Set(First))
    .then(tearDown).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:233-245
  run quietValuesGoWithoutAPanicTest = initWith(Waiting, Set())
    .then(tearDown).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)
}
