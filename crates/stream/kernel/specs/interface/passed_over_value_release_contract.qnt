// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stage, a port, or a handle of a stream passes a user value over, and what is heard behind it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:68-82, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-175, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:251-265, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:447-462, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:528-574, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:865-878, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1237-1300, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1592, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1665-1680, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1786-1800, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2373-2435, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2567-2615, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-935, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnFirst.scala:51-71, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:59-80, stream/src/main/scala/org/apache/pekko/stream/impl/UnfoldResourceSourceAsync.scala:59-71, stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:74-91, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:889-905, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1310-1328, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:329-357, stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:142-160, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-775, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:98-194, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1348-1360
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:66-90, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala:60-72, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala:43-53, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogSpec.scala:153-160, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/UnfoldResourceAsyncSourceSpec.scala:231-298, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala:587-593, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:262-307, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala:201-259, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:92-99, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala:148-160, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:150-292, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:51-100, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:44-58, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:54-78, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala:1055-1066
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
//
// A site that asks the supervision strategy about an error of the user may have a decider that throws. That exception
// leaves the handler and fails the stage in place of the error. The values go as before, and the failure is heard.
//
// A step reads only the shape of its site: the values, and the signal behind them. `init` and `step` therefore choose
// among `TURNS`, which has every shape, and not among all sites. `everySiteHasTheShapeOfATurnTest` compares the two. The
// other runs, and with them the replay, take every site.
module passed_over_value_release_contract {
  // fraktor-added: the most values that a site passes over here.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: the sites that pass two values over.
  pure val WITH_TWO: Set[Site] = Set(
    MapAsyncSkips, MapAsyncSkipsLater, UnorderedSkips, UnorderedSkipsLater, PartitionedAnswers,
    PartitionedAnswersLater, PartitionedRefuses, BatchSkips, BatchSkipsPending, ExpandIteratorFails, AdjacentSkips,
    TapDetached, IteratorRestarts, RecoverSwitches, ContextFilters, ContextDrops, ContextDropsWhile, ContextRepeats,
    SplitSkips, FilterSkips, TakeWhileSkips, LimitWeightedSkips, LogSkips, LogWithMarkerSkips, DoOnFirstSkips,
    DoOnFirstRestarts, ThrottleSkips, GroupSkips, JunctionSkips,
  )

  // fraktor-added: the sites that pass three values over.
  pure val WITH_THREE: Set[Site] = Set(
    PartitionedSkips, BatchRestarts, AdjacentRestarts, StatefulRestarts,
  )

  // The sites behind which the upstream is asked for the next element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  pure val ASKING: Set[Site] = Set(
    MapAsyncSkips, MapAsyncSkipsLater, MapAsyncRefuses, UnorderedSkips, UnorderedSkipsLater, UnorderedRefuses,
    PartitionedSkips, PartitionedRefuses, AskSkips, AckSinkIgnores, PartitionLeavesOut, GroupForgets, SwitchLeaves,
    QueueSinkForgotten, UngrabbedPull, PushRefused, GrabMismatch, GrabWith, SubstreamRefused, ActorBecomes,
    ActorBecomesInside, BatchSkips, BatchRestarts, ExpandSkips, ExpandIteratorFails, ExpandEnds, AdjacentRestarts,
    AdjacentSkips, AdjacentKey, StatefulRestarts, StatefulEnds, ConcatSkips, ConcatExhausted, AggregateSkips,
    ForeachSkips, SubstreamSkips, ContextSkips, ContextFilters, ContextDrops, ContextDropsWhile, ContextCollects,
    ContextCollectsFirst, ContextRepeats, SplitSkips, SplitLeft, SplitLeftAtEnd, MapSkips, CollectSkips, ScanSkips,
    ScanAsyncRefuses, ScanAsyncSkips, ZipWithSkips, ZipWithNSkips, SplitLeaves, FilterLeavesOut, FilterSkips,
    TakeWhileSkips, LimitWeightedSkips, LogSkips, LogWithMarkerSkips, DoOnFirstSkips, DoOnFirstRestarts,
    ThrottleSkips, GroupSkips, JunctionSkips,
  )

  // The sites behind which the downstream gets an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1409
  pure val SENDING: Set[Site] = Set(
    MapAsyncAnswers, MapAsyncAnswersLater, MapAsyncSkipsBehind, UnorderedAnswers, UnorderedAnswersLater,
    PartitionedAnswers, PartitionedAnswersLater, FutureAnswers, FutureMayAnswer, ActorGives, ActorLeavesOut,
    AckActorGives, GroupGives, LatestReplaces, LateCancel, BatchSkipsPending, ExpandReplaces, ExtrapolateSeed,
    ExtrapolateReplaces, ExtrapolateEnds, AdjacentHeavy, StatefulReplaces, TapDetached, IterableSkips,
    IterableRestarts, IteratorSkips, IteratorRestarts, IteratorCreatedAgain, RecoverSwitches, RecoverAnswers,
    RecoverAnswersLater, ResourceSkips, ResourceRestarts,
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
    ActorDrains, AckActorDrains, BatchSkipsLast, AggregateSkipsLast, RecoverEnds, ContextCollectsWhile, TakeWhileEnds,
    IteratorEnds,
  )

  // The sites behind which the downstream hears of a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:746-775
  pure val FAILING: Set[Site] = Set(
    PartitionedFails, AskMismatch, SplitFails, SplitRefuses, LimitWeightedEnds,
  )

  // The sites behind which the upstream is cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure val LEAVING: Set[Site] = Set(
    PartitionRefuses, PartitionUnknown, UngrabbedCancel, ForeachStops,
  )

  // fraktor-added: the sites whose decider fails in the runs, apart from `ask`, which not every build has. They pass the
  // error alone over.
  pure val ERROR_ALONE: List[Site] = [
    MapAsyncRefuses, UnorderedRefuses, BatchSkipsLast, ExpandSkips, ConcatSkips, AggregateSkips, AggregateSkipsLast,
    ForeachSkips, IterableSkips, IterableRestarts, IteratorSkips, IteratorCreatedAgain, IteratorEnds, ContextSkips,
    SplitLeaves, MapSkips, CollectSkips, ScanSkips, ScanAsyncRefuses, ScanAsyncSkips, ZipWithSkips, ZipWithNSkips,
    ResourceSkips, ResourceRestarts,
  ]

  // fraktor-added: the same for the error and the element, or what the stage has for it.
  pure val ERROR_IN_PAIR: List[Site] = [
    MapAsyncSkips, MapAsyncSkipsLater, UnorderedSkips, UnorderedSkipsLater, PartitionedRefuses, BatchSkips,
    BatchSkipsPending, ExpandIteratorFails, AdjacentSkips, IteratorRestarts, SplitSkips, FilterSkips, TakeWhileSkips,
    LimitWeightedSkips, LogSkips, LogWithMarkerSkips, DoOnFirstSkips, DoOnFirstRestarts, ThrottleSkips, GroupSkips,
    JunctionSkips,
  ]

  // fraktor-added: the same for the error and two other values.
  pure val ERROR_IN_TRIPLE: List[Site] = [
    PartitionedSkips, BatchRestarts, AdjacentRestarts, StatefulRestarts,
  ]

  // The sites that ask the decider. `SubstreamSkips` is not here: `groupBy` goes on when the consumer of a substream
  // has failed, so that nothing is heard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:75-80
  pure val SUPERVISED: Set[Site] = Set(
    AskSkips, MapAsyncRefuses, UnorderedRefuses, BatchSkipsLast, ExpandSkips, ConcatSkips, AggregateSkips,
    AggregateSkipsLast, ForeachSkips, IterableSkips, IterableRestarts, IteratorSkips, IteratorCreatedAgain,
    IteratorEnds, ContextSkips, SplitLeaves, MapSkips, CollectSkips, ScanSkips, ScanAsyncRefuses, ScanAsyncSkips,
    ZipWithSkips, ZipWithNSkips, ResourceSkips, ResourceRestarts, MapAsyncSkips, MapAsyncSkipsLater, UnorderedSkips,
    UnorderedSkipsLater, PartitionedRefuses, BatchSkips, BatchSkipsPending, ExpandIteratorFails, AdjacentSkips,
    IteratorRestarts, SplitSkips, FilterSkips, TakeWhileSkips, LimitWeightedSkips, LogSkips, LogWithMarkerSkips,
    DoOnFirstSkips, DoOnFirstRestarts, ThrottleSkips, GroupSkips, JunctionSkips, PartitionedSkips, BatchRestarts,
    AdjacentRestarts, StatefulRestarts,
  )

  // fraktor-added: every site of the spec.
  pure val SITES: Set[Site] = Set(ASKING, SENDING, ANSWERING, ENDING, FAILING, LEAVING).flatten()

  // fraktor-added: what `init` and `step` choose from: a site of each shape, and the sites of the negative controls of the
  // replay. The shape stands here as a literal, so that a step looks no site up.
  pure val TURNS: Set[Turn] = Set(
    { site: QueueSinkForgotten, undecided: false, shape: { values: Set(First), signal: Demand } },
    { site: UngrabbedPull, undecided: false, shape: { values: Set(First), signal: Demand } },
    { site: MapAsyncAnswers, undecided: false, shape: { values: Set(First), signal: Element } },
    { site: UnorderedAnswers, undecided: false, shape: { values: Set(First), signal: Element } },
    { site: ActorGives, undecided: false, shape: { values: Set(First), signal: Element } },
    { site: QueueFailsTwice, undecided: false, shape: { values: Set(First), signal: Answer } },
    { site: QueueSourceLeft, undecided: false, shape: { values: Set(First), signal: Answer } },
    { site: ActorDrains, undecided: false, shape: { values: Set(First), signal: Completion } },
    { site: SplitFails, undecided: false, shape: { values: Set(First), signal: Failure } },
    { site: UngrabbedCancel, undecided: false, shape: { values: Set(First), signal: Cancellation } },
    { site: FilterSkips, undecided: false, shape: { values: Set(First, Second), signal: Demand } },
    { site: BatchSkipsPending, undecided: false, shape: { values: Set(First, Second), signal: Element } },
    { site: BatchRestarts, undecided: false, shape: { values: VALUES, signal: Demand } },
    { site: MapSkips, undecided: true, shape: { values: Set(First), signal: Failure } },
    { site: ForeachSkips, undecided: true, shape: { values: Set(First), signal: Cancellation } },
    { site: FilterSkips, undecided: true, shape: { values: Set(First, Second), signal: Failure } },
    { site: BatchRestarts, undecided: true, shape: { values: VALUES, signal: Failure } },
  )

  // fraktor-added: the values that a site passes over.
  type Value = First | Second | Third

  // The operator, port, or handle, and what it does. `Skips` resumes after an error, `Restarts` starts anew after it,
  // `Refuses` is a function that fails for the element, `Later` is a future that is not ready at once, `LeavesOut` and
  // `Ends` go on without an element, and `Last` is at the end of the upstream. The replay describes each site at the variant of the same name. `GrabMismatch` and `GrabWith`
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
    | MapSkips
    | CollectSkips
    | ScanSkips
    | ScanAsyncRefuses
    | ScanAsyncSkips
    | ZipWithSkips
    | ZipWithNSkips
    | FilterSkips
    | TakeWhileSkips
    | LimitWeightedSkips
    | LogSkips
    | LogWithMarkerSkips
    | DoOnFirstSkips
    | DoOnFirstRestarts
    | ThrottleSkips
    | GroupSkips
    | JunctionSkips
    | SplitLeaves
    | FilterLeavesOut
    | TakeWhileEnds
    | LimitWeightedEnds
    | IteratorEnds
    | ResourceSkips
    | ResourceRestarts

  // fraktor-added: what is heard behind the values: nothing yet, a demand, an element, a failure, the end, a
  // cancellation, the return of a call, or the panic of a destructor in place of one of them.
  type Signal = Unheard | Demand | Element | Failure | Completion | Cancellation | Answer | Panic

  // fraktor-added: the site has its values, passes them over, or has signalled.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares: the values that are released, those whose destructor panicked, what is
  // heard, and how many destructors would have panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], signal: Signal, met: int }

  // fraktor-added: what a step reads of a site: the values that it passes over, and the signal behind them.
  type Shape = { values: Set[Value], signal: Signal }

  // fraktor-added: a site with its shape. The decider of an `undecided` site throws.
  type Turn = { site: Site, undecided: bool, shape: Shape }

  // fraktor-added: one record. `brittle` has the values whose destructor panics, and `left` those still to go.
  type State = { seen: Seen, turn: Turn, brittle: Set[Value], phase: Phase, left: Set[Value] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ site: Site, brittle: Set[Value], undecided: bool })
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

  // `pull`, `push`, `tryFailure`, `completeStage`, `failStage` or `cancel` comes behind the reference. With a decider that
  // throws the stage fails: the downstream hears of it, or the upstream if the stage is in a sink.
  // Also `GraphInterpreter.scala:454-485`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  pure def nextSignal(site: Site, undecided: bool): Signal =
    if (undecided) { if (site == ForeachSkips) Cancellation else Failure }
    else if (ASKING.contains(site)) Demand
    else if (SENDING.contains(site)) Element
    else if (ANSWERING.contains(site)) Answer
    else if (ENDING.contains(site)) Completion
    else if (FAILING.contains(site)) Failure
    else Cancellation

  // The turn of a site whose decider answers, or throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:75-80
  pure def turnOf(site: Site, undecided: bool): Turn = {
    site: site, undecided: undecided, shape: { values: held(site), signal: nextSignal(site, undecided) },
  }

  // fraktor-added: the site has its values.
  pure def initial(turn: Turn, brittle: Set[Value]): State = {
    seen: { released: Set(), panicked: Set(), signal: Unheard, met: 0 },
    turn: turn, brittle: brittle, phase: Open, left: turn.shape.values,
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
    turn: s.turn, brittle: s.brittle, phase: Releasing, left: s.left.exclude(Set(value)),
  }

  // What is heard is what would be heard without a panic of a destructor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked,
      signal: s.turn.shape.signal,
      met: s.seen.met,
    },
    turn: s.turn, brittle: s.brittle, phase: Over, left: s.left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:262-278
  action init: bool = {
    nondet turn = TURNS.oneOf()
    nondet brittle = VALUES.powerset().oneOf()
    start(turn, brittle.intersect(turn.shape.values))
  }

  // fraktor-added: the site has its values.
  action start(turn: Turn, brittle: Set[Value]): bool = all {
    state' = initial(turn, brittle),
    lastAction' = Begin({ site: turn.site, brittle: brittle, undecided: turn.undecided }),
  }

  // fraktor-added: `init` with a fixed site, whichever it is, for the runs.
  action initWith(site: Site, brittle: Set[Value]): bool = start(turnOf(site, false), brittle)

  // The same with a decider that throws. Each of the values panics.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  action initUndecided(site: Site): bool = all { SUPERVISED.contains(site), start(turnOf(site, true), held(site)) }

  // fraktor-added: the next site has its turn.
  action begin(site: Site, brittle: Set[Value]): bool = all { state.phase == Over, initWith(site, brittle) }

  // The same with a decider that throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  action beginUndecided(site: Site): bool = all { state.phase == Over, initUndecided(site) }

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

  // fraktor-added: the next site has its turn, of whichever shape it is.
  action beginNext: bool = all { state.phase == Over, init }

  // fraktor-added: the site goes on, a value goes, the signal is heard, or the next site has its turn.
  action step: bool = if (state.phase == Over) beginNext else {
    nondet value = VALUES.oneOf()
    any { passOver, release(value), releasePanics(value), finish }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  val aPanicKeepsNoOtherValue: bool = state.seen.released == state.turn.shape.values.exclude(state.left)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1455
  val aPanicReplacesNoSignal: bool =
    state.seen.signal == (if (state.phase == Over) state.turn.shape.signal else Unheard)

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
      .then(beginUndecided(AskSkips)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)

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
      .then(begin(GroupSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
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
      .then(begin(IteratorEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)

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
      .then(begin(SplitLeaves, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Also `Ops.scala:257-265,453-462,528-574`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:75-80
  run aFunctionPassesItsErrorTest =
    initWith(MapSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(CollectSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ScanSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ScanAsyncRefuses, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ScanAsyncSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Also `Ops.scala:161-175,865-878,1665-1680,1786-1800`, `DoOnFirst.scala:51-71`, `Throttle.scala:74-91`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-125
  run aFunctionPassesItsErrorAndItsElementTest =
    initWith(FilterSkips, Set(First, Second)).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(TakeWhileSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(LimitWeightedSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(LogSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(LogWithMarkerSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(DoOnFirstSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(DoOnFirstRestarts, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ThrottleSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Also `Graph.scala:1310-1328`, `ZipWithApply.scala.template:53-76`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:889-905
  run aJunctionPassesItsErrorTest =
    initWith(ZipWithSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(ZipWithNSkips, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(JunctionSkips, Set(First, Second))).then(passOver)
      .then(releasePanics(First)).then(releasePanics(Second)).then(finish)
      .expect(invariant and state.seen.signal == Demand)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/UnfoldResourceSourceAsync.scala:59-71
  run aResourcePassesTheErrorOfItsReadTest =
    initWith(ResourceSkips, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)
      .then(begin(ResourceRestarts, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Element)

  // Also `Ops.scala:161-168,865-869`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:106-119
  run aRefusedElementPassesTest =
    initWith(FilterLeavesOut, Set(First)).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Demand)
      .then(begin(TakeWhileEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Completion)
      .then(begin(LimitWeightedEnds, Set(First))).then(passOver).then(releasePanics(First)).then(finish)
      .expect(invariant and state.seen.signal == Failure)

  // The error alone goes, and the exception of the decider is heard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aDeciderThatFailsPassesTheErrorTest = initUndecided(ERROR_ALONE[0])
    .then((4 * ERROR_ALONE.length() - 1).reps(before => {
      val at = (before + 1) % 4
      if (at == 0) beginUndecided(ERROR_ALONE[(before + 1) / 4])
      else if (at == 1) passOver
      else if (at == 2) releasePanics(First)
      else finish
    }))
    .expect(invariant and state.seen.signal == Failure)

  // The error and another value go, and the exception of the decider is heard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aDeciderThatFailsPassesTheErrorAndAnElementTest = initUndecided(ERROR_IN_PAIR[0])
    .then((5 * ERROR_IN_PAIR.length() - 1).reps(before => {
      val at = (before + 1) % 5
      if (at == 0) beginUndecided(ERROR_IN_PAIR[(before + 1) / 5])
      else if (at == 1) passOver
      else if (at == 2) releasePanics(First)
      else if (at == 3) releasePanics(Second)
      else finish
    }))
    .expect(invariant and state.seen.signal == Failure)

  // Three values go, and the exception of the decider is heard.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  run aDeciderThatFailsPassesThreeValuesTest = initUndecided(ERROR_IN_TRIPLE[0])
    .then((6 * ERROR_IN_TRIPLE.length() - 1).reps(before => {
      val at = (before + 1) % 6
      if (at == 0) beginUndecided(ERROR_IN_TRIPLE[(before + 1) / 6])
      else if (at == 1) passOver
      else if (at == 2) releasePanics(First)
      else if (at == 3) releasePanics(Second)
      else if (at == 4) releasePanics(Third)
      else finish
    }))
    .expect(invariant and state.seen.signal == Failure)

  // fraktor-added: `init` and `step` leave out no shape, and `TURNS` says of its sites what the sets above say.
  run everySiteHasTheShapeOfATurnTest = initWith(MapAsyncAnswers, Set()).expect(and {
    TURNS.forall(turn => turn == turnOf(turn.site, turn.undecided)),
    SITES.forall(site => TURNS.exists(turn => not(turn.undecided) and turn.shape == turnOf(site, false).shape)),
    SUPERVISED.forall(site => TURNS.exists(turn => turn.undecided and turn.shape == turnOf(site, true).shape)),
  })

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
