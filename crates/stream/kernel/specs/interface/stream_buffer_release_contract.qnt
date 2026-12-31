// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stage or a boundary lets go of a buffer of elements when it is cancelled, fails or overflows.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:226-238, stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:173-173, stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195, stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1433-1444, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:712-723, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:891-946, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala:150-180, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:112-122, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:222-248, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:180-191
// Differences: none.
//
// Three values wait in one buffer until its owner lets go of all of them. Which owner that is depends on the route.
//
// The JVM has no destructors. Pekko clears a reference, and every element behind it is gone. In Rust the release of an
// element runs code of the user, and that may panic. Pekko clears without a condition, so such a panic changes nothing
// in what is released and in the last signal of the owner: the cancellation that it passes on, the failure or the
// promise that it completes, or the demand after an overflow. The spec therefore takes the elements one by one, with a
// transition of its own for a release that panics. A second panic while the first one unwinds would end the process,
// so no two of them may meet. The order of the elements is not a part of the contract.
module stream_buffer_release_contract {
  // fraktor-added: everything that the buffer holds.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: every buffer of the spec.
  pure val ROUTES: Set[Route] = Set(
    OutputElements, OutputParts, InputBoundary, BoundedBuffer, FixedBuffer, ActorRefSource, SourceQueue,
    BoundedQueue, PartitionHub, BroadcastHub, TakeLast, Sliding, Flatten, GroupBy,
  )

  // fraktor-added: the elements of the buffer.
  type Value = First | Second | Third

  // The buffer, and what makes its owner let go of it: the output boundary of an island that is cancelled with three
  // elements, the same with one element, its subscriber and its hook for the demand, the input boundary that is
  // cancelled, `buffer` and `Source.actorRef` that overflow with `dropBuffer`, a source queue that is cancelled, a
  // bounded one that fails, a hub whose producer fails before a consumer has come, `takeLast` and `sliding` whose
  // upstream fails, `flatMapMerge` that is cancelled, and `groupBy` whose upstream fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  type Route =
    | OutputElements
    | OutputParts
    | InputBoundary
    | BoundedBuffer
    | FixedBuffer
    | ActorRefSource
    | SourceQueue
    | BoundedQueue
    | PartitionHub
    | BroadcastHub
    | TakeLast
    | Sliding
    | Flatten
    | GroupBy

  // fraktor-added: the owner is open, lets go of its elements, or is done with it.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares, one step with one thing that has happened: the elements that are released, those whose destructor panicked, whether
  // the owner gave its last signal, and how many destructors would have panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], ended: bool, met: int }

  // fraktor-added: one record. `brittle` has the elements whose destructor panics, and `left` those still to go.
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

  // fraktor-added: the buffer is full, and nothing has happened yet.
  pure def initial(route: Route, brittle: Set[Value]): State = {
    seen: { released: Set(), panicked: Set(), ended: false, met: 0 },
    route: route, brittle: brittle, phase: Open, left: VALUES,
  }

  // The owner starts to let go of its buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-597
  pure def lettingGo(s: State): State = { ...s, phase: Releasing }

  // One element goes, whatever the destructors before it did.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  pure def without(s: State, value: Value, panics: bool): State = {
    seen: {
      released: s.seen.released.union(Set(value)),
      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,
      ended: false,
      met: 0,
    },
    route: s.route, brittle: s.brittle, phase: Releasing, left: s.left.exclude(Set(value)),
  }

  // The last signal, which comes after the last element: the owner cancels its upstream, completes its promise, fails,
  // or goes on after an overflow.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked,
      ended: true,
      met: s.seen.met,
    },
    route: s.route, brittle: s.brittle, phase: Over, left: s.left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala:150-180
  action init: bool = {
    nondet route = ROUTES.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    initWith(route, brittle)
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(route: Route, brittle: Set[Value]): bool = all {
    state' = initial(route, brittle), lastAction' = Begin({ route: route, brittle: brittle }),
  }

  // The owner is cancelled, fails or overflows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-238
  action letGo: bool = all { state.phase == Open, state' = lettingGo(state), lastAction' = LetGo }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  action release(value: Value): bool = all {
    state.phase == Releasing,
    state.left.contains(value),
    not(state.brittle.contains(value)),
    state' = without(state, value, false),
    lastAction' = Release({ value: value }),
  }

  // fraktor-added: the destructor of the element panics. The panic ends there.
  action releasePanics(value: Value): bool = all {
    state.phase == Releasing,
    state.left.contains(value),
    state.brittle.contains(value),
    state' = without(state, value, true),
    lastAction' = ReleasePanics({ value: value }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  action finish: bool = all {
    state.phase == Releasing,
    state.left == Set(),
    state' = over(state),
    lastAction' = Finish,
  }

  // fraktor-added: terminal stutter once everything is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.phase == Over, state' = state, lastAction' = Idle }

  // fraktor-added: the owner lets go of its buffer, of one element, or gives its last signal.
  action step: bool = {
    nondet value = VALUES.oneOf()
    any { letGo, release(value), releasePanics(value), finish, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  val aPanicKeepsNoOtherElement: bool = state.seen.released == VALUES.exclude(state.left)

  // fraktor-added: a destructor that panics has run, and its panic is no other one's.
  val onlyBrittleElementsPanic: bool = state.seen.panicked == state.seen.released.intersect(state.brittle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  val theOwnerGivesItsLastSignal: bool = state.seen.ended == (state.phase == Over)

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  val invariant: bool = and {
    aPanicKeepsNoOtherElement,
    onlyBrittleElementsPanic,
    theOwnerGivesItsLastSignal,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  run aCancelReleasesEveryBatchedElementTest = initWith(OutputElements, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  run aCancelReleasesAnElementItsSubscriberAndItsHookTest = initWith(OutputParts, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:226-238
  run aCancelReleasesEveryPrefetchedElementTest = initWith(InputBoundary, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:173-173
  run anOverflowReleasesEveryElementOfABoundedBufferTest = initWith(BoundedBuffer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  run anOverflowReleasesEveryElementOfAFixedBufferTest = initWith(FixedBuffer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152
  run anOverflowReleasesEveryMessageTest = initWith(ActorRefSource, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  run aCancelReleasesEveryOfferedElementTest = initWith(SourceQueue, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run aFailureReleasesEveryQueuedElementTest = initWith(BoundedQueue, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1433-1444
  run aFailureReleasesEveryPendingElementTest = initWith(PartitionHub, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:712-723
  run aFailureReleasesTheWholeRingTest = initWith(BroadcastHub, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177
  run aFailureReleasesTheLastElementsTest = initWith(TakeLast, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:891-946
  run aFailureReleasesTheOpenWindowTest = initWith(Sliding, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  run aCancelReleasesTheElementOfEveryInnerSourceTest = initWith(Flatten, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
  run aFailureReleasesTheKeyOfEverySubstreamTest = initWith(GroupBy, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // fraktor-added: one panic between two quiet elements keeps none of them.
  run onePanicKeepsNoQuietElementTest = initWith(BoundedBuffer, Set(Second))
    .then(letGo).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // fraktor-added: one panic does not end the process, but it must not keep the owner from its last signal.
  run onePanicKeepsNoLastSignalTest = initWith(SourceQueue, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run quietElementsGoWithoutAPanicTest = initWith(BoundedQueue, Set())
    .then(letGo).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.ended)
}
