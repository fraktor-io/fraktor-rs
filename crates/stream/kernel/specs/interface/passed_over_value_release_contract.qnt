// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stage, a port, or a handle of a stream passes a user value over, and what is heard behind it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1237-1300, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1592, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2373-2435, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2567-2615, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-935, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:329-357, stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:142-160, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-775, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:98-194, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1348-1360
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:262-307, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala:201-259, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:92-99, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala:148-160, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:150-292, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:51-100, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:44-58, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:54-78, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala:1055-1066
// Differences: none.
//
// A stage passes a value over when it goes on without it: a future whose answer it has read, a message whose element
// it has taken, an element that nobody has grabbed, an error that the supervision strategy has resumed, an iterator at
// its end, or a failure for a queue that is done. A signal follows at once. The stage asks for the next element, sends
// one, ends, or cancels, or the call of the user returns. The value and the signal depend on the site.
//
// The JVM has no destructors. Pekko only forgets a reference there, and nothing can fail between that and the signal.
// In Rust the release of a value runs code of the user, and that may panic. Such a panic changes neither the signal nor
// the release of the other values of the site. The spec therefore takes the values one by one, with a transition of
// its own for a release that panics. A second panic while the first one unwinds would end the process, so no two of
// them may meet. The order of the values, and whether the signal leaves before or after them, is not a part of the
// contract. The sites are independent of each other, so the next one has its turn when one is over.
module passed_over_value_release_contract {
  // fraktor-added: the most values that a site passes over here.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: the sites that pass two values over.
  pure val WITH_TWO: Set[Site] = Set(
    MapAsyncSkips, MapAsyncSkipsLater, UnorderedSkips, UnorderedSkipsLater, PartitionedAnswers,
    PartitionedAnswersLater, PartitionedRefuses, BatchSkips, BatchSkipsPending, ExpandIteratorFails,
    AdjacentSkips, TapDetached, IteratorRestarts, RecoverSwitches, ContextFilters, ContextDrops,
    ContextDropsWhile, ContextRepeats, SplitSkips,
  )

  // fraktor-added: the sites that pass three values over.
  pure val WITH_THREE: Set[Site] = Set(
    PartitionedSkips, BatchRestarts, AdjacentRestarts, StatefulRestarts,
  )

  // The sites behind which the upstream is asked for the next element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  pure val ASKING: Set[Site] = Set(
    MapAsyncSkips, MapAsyncSkipsLater, MapAsyncRefuses, UnorderedSkips, UnorderedSkipsLater, UnorderedRefuses,
    PartitionedSkips, PartitionedRefuses, AskSkips, AckSinkIgnores, PartitionLeavesOut, GroupForgets,
    SwitchLeaves, QueueSinkForgotten, UngrabbedPull, PushRefused, GrabMismatch, GrabWith, SubstreamRefused,
    ActorBecomes, ActorBecomesInside, BatchSkips, BatchRestarts, ExpandSkips, ExpandIteratorFails, ExpandEnds,
    AdjacentRestarts, AdjacentSkips, AdjacentKey, StatefulRestarts, StatefulEnds, ConcatSkips, ConcatExhausted,
    AggregateSkips, ForeachSkips, SubstreamSkips, ContextSkips, ContextFilters, ContextDrops, ContextDropsWhile,
    ContextCollects, ContextCollectsFirst, ContextRepeats, SplitSkips, SplitLeft, SplitLeftAtEnd,
  )

  // The sites behind which the downstream gets an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1409
  pure val SENDING: Set[Site] = Set(
    MapAsyncAnswers, MapAsyncAnswersLater, MapAsyncSkipsBehind, UnorderedAnswers, UnorderedAnswersLater,
    PartitionedAnswers, PartitionedAnswersLater, FutureAnswers, FutureMayAnswer, ActorGives, ActorLeavesOut,
    AckActorGives, GroupGives, LatestReplaces, LateCancel, BatchSkipsPending, ExpandReplaces, ExtrapolateSeed,
    ExtrapolateReplaces, ExtrapolateEnds, AdjacentHeavy, StatefulReplaces, TapDetached, IterableSkips,
    IterableRestarts, IteratorSkips, IteratorRestarts, IteratorCreatedAgain, RecoverSwitches, RecoverAnswers,
    RecoverAnswersLater,
  )

  // The sites where a call of the user returns, or its future is resolved.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:142-160
  pure val ANSWERING: Set[Site] = Set(
    QueueFailsTwice, MaybeSucceedsTwice, MaybeFailsTwice, SwitchAbortsTwice, QueueSourceLeft, CallbackGone,
    FeedbackGone, CallbackStopped,
  )

  // The sites behind which the downstream hears of the end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/AggregateWithBoundary.scala:127-150
  pure val ENDING: Set[Site] = Set(
    ActorDrains, AckActorDrains, BatchSkipsLast, AggregateSkipsLast, RecoverEnds, ContextCollectsWhile,
  )

  // The sites behind which the downstream hears of a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:746-775
  pure val FAILING: Set[Site] = Set(
    PartitionedFails, AskMismatch, SplitFails, SplitRefuses,
  )

  // The sites behind which the upstream is cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure val LEAVING: Set[Site] = Set(
    PartitionRefuses, PartitionUnknown, UngrabbedCancel, ForeachStops,
  )

  // fraktor-added: every site of the spec.
  pure val SITES: Set[Site] = Set(ASKING, SENDING, ANSWERING, ENDING, FAILING, LEAVING).flatten()

  // fraktor-added: the values that a site passes over.
  type Value = First | Second | Third

  // The operator, port, or handle, and what it does. `Skips` resumes after an error, `Restarts` starts anew after it,
  // `Refuses` is a function that fails for the element, `Later` is a future that is not ready at once, and `Last` is at
  // the end of the upstream. The replay describes each site at the variant of the same name. `GrabMismatch` and `GrabWith`
  // are fraktor-added, as a grab of Pekko only casts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  type Site =
    | MapAsyncAnswers
    | MapAsyncAnswersLater
    | MapAsyncSkips
    | MapAsyncSkipsLater
    | MapAsyncSkipsBehind
    | MapAsyncRefuses
    | UnorderedAnswers
    | UnorderedAnswersLater
    | UnorderedSkips
    | UnorderedSkipsLater
    | UnorderedRefuses
    | PartitionedAnswers
    | PartitionedAnswersLater
    | PartitionedSkips
    | PartitionedRefuses
    | PartitionedFails
    | AskMismatch
    | AskSkips
    | FutureAnswers
    | FutureMayAnswer
    | ActorGives
    | ActorLeavesOut
    | ActorDrains
    | AckActorGives
    | AckActorDrains
    | AckSinkIgnores
    | PartitionLeavesOut
    | PartitionRefuses
    | PartitionUnknown
    | GroupGives
    | GroupForgets
    | SwitchLeaves
    | LatestReplaces
    | QueueFailsTwice
    | MaybeSucceedsTwice
    | MaybeFailsTwice
    | SwitchAbortsTwice
    | QueueSourceLeft
    | QueueSinkForgotten
    | CallbackGone
    | FeedbackGone
    | CallbackStopped
    | UngrabbedPull
    | UngrabbedCancel
    | LateCancel
    | PushRefused
    | GrabMismatch
    | GrabWith
    | SubstreamRefused
    | ActorBecomes
    | ActorBecomesInside
    | BatchSkips
    | BatchRestarts
    | BatchSkipsPending
    | BatchSkipsLast
    | ExpandSkips
    | ExpandIteratorFails
    | ExpandReplaces
    | ExpandEnds
    | ExtrapolateSeed
    | ExtrapolateReplaces
    | ExtrapolateEnds
    | AdjacentRestarts
    | AdjacentSkips
    | AdjacentKey
    | AdjacentHeavy
    | StatefulRestarts
    | StatefulReplaces
    | StatefulEnds
    | ConcatSkips
    | ConcatExhausted
    | AggregateSkips
    | AggregateSkipsLast
    | ForeachSkips
    | ForeachStops
    | SubstreamSkips
    | TapDetached
    | IterableSkips
    | IterableRestarts
    | IteratorSkips
    | IteratorRestarts
    | IteratorCreatedAgain
    | RecoverSwitches
    | RecoverEnds
    | RecoverAnswers
    | RecoverAnswersLater
    | ContextSkips
    | ContextFilters
    | ContextDrops
    | ContextDropsWhile
    | ContextCollects
    | ContextCollectsFirst
    | ContextCollectsWhile
    | ContextRepeats
    | SplitSkips
    | SplitFails
    | SplitRefuses
    | SplitLeft
    | SplitLeftAtEnd

  // fraktor-added: what is heard behind the values: nothing yet, a demand, an element, a failure, the end, a
  // cancellation, the return of a call, or the panic of a destructor in place of one of them.
  type Signal = Unheard | Demand | Element | Failure | Completion | Cancellation | Answer | Panic

  // fraktor-added: the site has its values, passes them over, or has signalled.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares: the values that are released, those whose destructor panicked, what is
  // heard, and how many destructors would have panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], signal: Signal, met: int }

  // fraktor-added: one record. `brittle` has the values whose destructor panics, and `left` those still to go.
  type State = { seen: Seen, site: Site, brittle: Set[Value], phase: Phase, left: Set[Value] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ site: Site, brittle: Set[Value] })
    | PassOver
    | Release({ value: Value })
    | ReleasePanics({ value: Value })
    | Finish

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // A future and its error, an element and its context, a pair of an iterator and an error, or one value alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1429-1442
  pure def held(site: Site): Set[Value] =
    if (WITH_THREE.contains(site)) VALUES
    else if (WITH_TWO.contains(site)) Set(First, Second)
    else Set(First)

  // `pull`, `push`, `tryFailure`, `completeStage`, `failStage` or `cancel` comes behind the reference.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  pure def nextSignal(site: Site): Signal =
    if (ASKING.contains(site)) Demand
    else if (SENDING.contains(site)) Element
    else if (ANSWERING.contains(site)) Answer
    else if (ENDING.contains(site)) Completion
    else if (FAILING.contains(site)) Failure
    else Cancellation

  // fraktor-added: the site has its values.
  pure def initial(site: Site, brittle: Set[Value]): State = {
    seen: { released: Set(), panicked: Set(), signal: Unheard, met: 0 },
    site: site, brittle: brittle, phase: Open, left: held(site),
  }

  // One value goes, whatever the destructors before it did.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def without(s: State, value: Value, panics: bool): State = {
    seen: {
      released: s.seen.released.union(Set(value)),
      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,
      signal: Unheard,
      met: 0,
    },
    site: s.site, brittle: s.brittle, phase: Releasing, left: s.left.exclude(Set(value)),
  }

  // What is heard is what would be heard without a panic.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked,
      signal: nextSignal(s.site),
      met: s.seen.met,
    },
    site: s.site, brittle: s.brittle, phase: Over, left: s.left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:262-278
  action init: bool = {
    nondet site = SITES.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    initWith(site, brittle.intersect(held(site)))
  }

  // fraktor-added: `init` with a fixed choice, for the runs.
  action initWith(site: Site, brittle: Set[Value]): bool = all {
    state' = initial(site, brittle), lastAction' = Begin({ site: site, brittle: brittle }),
  }

  // fraktor-added: the next site has its turn.
  action begin(site: Site, brittle: Set[Value]): bool = all { state.phase == Over, initWith(site, brittle) }

  // The site goes on without its values: an answer, an error, a pull, a cancellation, or a call of the user.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1429-1442
  action passOver: bool = all { state.phase == Open, state' = { ...state, phase: Releasing }, lastAction' = PassOver }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  action finish: bool = all {
    state.phase == Releasing,
    state.left == Set(),
    state' = over(state),
    lastAction' = Finish,
  }

  // fraktor-added: the next site has its turn, whichever it is.
  action beginNext: bool = {
    nondet site = SITES.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    begin(site, brittle.intersect(held(site)))
  }

  // fraktor-added: the site goes on, a value goes, the signal is heard, or the next site has its turn.
  action step: bool = if (state.phase == Over) beginNext else {
    nondet value = VALUES.oneOf()
    any { passOver, release(value), releasePanics(value), finish }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  val aPanicKeepsNoOtherValue: bool = state.seen.released == held(state.site).exclude(state.left)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  val aPanicReplacesNoSignal: bool =
    state.seen.signal == (if (state.phase == Over) nextSignal(state.site) else Unheard)

  // fraktor-added: a destructor that panics has run, and its panic is no other one's.
  val onlyBrittleValuesPanic: bool = state.seen.panicked == state.seen.released.intersect(state.brittle)

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  val invariant: bool = and {
    aPanicKeepsNoOtherValue,
    aPanicReplacesNoSignal,
    onlyBrittleValuesPanic,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  run anAnswerOfMapAsyncPassesItsFutureTest =
    initWith(MapAsyncAnswers, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(MapAsyncAnswersLater, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(MapAsyncSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(MapAsyncSkipsLater, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(MapAsyncSkipsBehind, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(MapAsyncRefuses, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1592
  run anUnorderedAnswerPassesItsFutureTest =
    initWith(UnorderedAnswers, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(UnorderedAnswersLater, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(UnorderedSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(UnorderedSkipsLater, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(UnorderedRefuses, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:157-301
  run anAnswerOfAPartitionPassesItsFutureAndItsKeyTest =
    initWith(PartitionedAnswers, Set(First, Second)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(PartitionedAnswersLater, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(PartitionedSkips, VALUES)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(releasePanics(Third)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(PartitionedRefuses, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(PartitionedFails, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1517-1536
  run aReplyThatIsNoAnswerPassesTest =
    initWith(AskMismatch, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)
      .then(begin(AskSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:406-433
  run anAnswerOfASourcePassesItsFutureTest =
    initWith(FutureAnswers, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(FutureMayAnswer, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:98-194
  run aMessageToASourcePassesTest =
    initWith(ActorGives, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ActorLeavesOut, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ActorDrains, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:62-97
  run aMessageThatIsAcknowledgedPassesTest =
    initWith(AckActorGives, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(AckActorDrains, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-68
  run aReplyThatIsNoAcknowledgementPassesTest =
    initWith(AckSinkIgnores, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1348-1360
  run aHubPassesAnElementWithoutAConsumerTest =
    initWith(PartitionLeavesOut, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(PartitionRefuses, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Cancellation)
      .then(begin(PartitionUnknown, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Cancellation)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:474-520
  run aGroupPassesItsKeyTest =
    initWith(GroupGives, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(GroupForgets, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-95
  run aSwitchPassesAnElementThatWaitsTest =
    initWith(SwitchLeaves, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:113-123
  run aZipPassesItsLatestElementTest =
    initWith(LatestReplaces, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:142-160
  run aLateCompletionPassesItsValueTest =
    initWith(QueueFailsTwice, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)
      .then(begin(MaybeSucceedsTwice, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)
      .then(begin(MaybeFailsTwice, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)
      .then(begin(SwitchAbortsTwice, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  run aCancelledQueuePassesTheCauseTest =
    initWith(QueueSourceLeft, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:329-357
  run aPullThatNobodyWaitsForPassesTheElementTest =
    initWith(QueueSinkForgotten, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-584
  run anEventForAStoppedStagePassesTest =
    initWith(CallbackGone, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)
      .then(begin(FeedbackGone, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)
      .then(begin(CallbackStopped, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Answer)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-935
  run aPortPassesTheElementOfItsSlotTest =
    initWith(UngrabbedPull, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(UngrabbedCancel, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Cancellation)
      .then(begin(LateCancel, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(PushRefused, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(GrabMismatch, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(GrabWith, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1841-1845
  run aSubstreamPassesARefusedElementTest =
    initWith(SubstreamRefused, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:283-300
  run aStageActorPassesItsOldBehaviourTest =
    initWith(ActorBecomes, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ActorBecomesInside, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  run aBatchPassesWhatItSkipsTest =
    initWith(BatchSkips, Set(First, Second)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(BatchRestarts, VALUES)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(releasePanics(Third)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(BatchSkipsPending, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(BatchSkipsLast, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1237-1300
  run anExpansionPassesItsIteratorTest =
    initWith(ExpandSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ExpandIteratorFails, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ExpandReplaces, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ExpandEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ExtrapolateSeed, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ExtrapolateReplaces, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ExtrapolateEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GroupedAdjacentByWeighted.scala:61-157
  run anAdjacentGroupPassesItsKeyTest =
    initWith(AdjacentRestarts, VALUES).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(releasePanics(Third)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(AdjacentSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(AdjacentKey, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(AdjacentHeavy, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2567-2615
  run aConcatenationPassesItsIteratorTest =
    initWith(StatefulRestarts, VALUES).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(releasePanics(Third)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(StatefulReplaces, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(StatefulEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ConcatSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ConcatExhausted, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/AggregateWithBoundary.scala:81-150
  run anAggregationPassesItsErrorTest =
    initWith(AggregateSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(AggregateSkipsLast, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:68-82
  run aFunctionBehindAStagePassesItsErrorTest =
    initWith(ForeachSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ForeachStops, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Cancellation)
      .then(begin(SubstreamSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(TapDetached, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:46-90
  run aSourcePassesItsIteratorTest =
    initWith(IterableSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(IterableRestarts, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(IteratorSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(IteratorRestarts, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(IteratorCreatedAgain, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2373-2435
  run aRecoveryPassesTheFailureAndItsSourceTest =
    initWith(RecoverSwitches, Set(First, Second)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(RecoverEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)
      .then(begin(RecoverAnswers, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(RecoverAnswersLater, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:203-336
  run aFlowWithContextPassesAPairTest =
    initWith(ContextSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextFilters, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextDrops, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextDropsWhile, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextCollects, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextCollectsFirst, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ContextCollectsWhile, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)
      .then(begin(ContextRepeats, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-775
  run aSplitPassesItsElementTest =
    initWith(SplitSkips, Set(First, Second)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(SplitFails, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)
      .then(begin(SplitRefuses, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)
      .then(begin(SplitLeft, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(SplitLeftAtEnd, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // fraktor-added: one panic between two quiet values keeps none of them.
  run onePanicKeepsNoQuietValueTest = initWith(BatchRestarts, Set(Second))
    .then(passOver).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant and state.seen.released == VALUES and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:48-60
  run aQuietValueGoesWithoutAPanicTest = initWith(MapAsyncAnswers, Set())
    .then(passOver).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(finish).expect(invariant and state.seen.panicked == Set() and state.seen.signal == Element)
}
