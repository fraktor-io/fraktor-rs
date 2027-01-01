// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stage or a boundary lets go of a buffer of elements when it is cancelled, fails or overflows.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:226-238, stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:173-173, stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195, stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1433-1444, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:712-723, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:891-946, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-535, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:584-587, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:517-525, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-958, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-973, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:974-984, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:137-144, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:184-186, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:100-106, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:86-92, stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:93-99, stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-74, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1260-1266, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:346-364, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:141-184, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:917-920, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:124-137, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:416-421, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:327-327, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:43-46, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:810-810, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GroupedAdjacentByWeighted.scala:53-53, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:87-94, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:361-366, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1374-1374, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1523-1523, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1522-1526, stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:113-113, stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:112-113, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1517-1528, stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:390-394, stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:141-165, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:517-538, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:741-743, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:580-580, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:33-33, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1731-1732
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala:150-180, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:112-122, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:222-248, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:180-191, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:427-442, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala:312-327, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncPartitionedSpec.scala:484-504, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala:196-200, stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:238-249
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
//
// What is given up before it has run goes in the same way: the materialized values and the handlers of a
// materialization that fails, which tells its caller of the failure, and the blueprint of a source.
module stream_buffer_release_contract {
  // fraktor-added: everything that the buffer holds.
  pure val VALUES: Set[Value] = Set(First, Second, Third)

  // fraktor-added: every buffer of the spec.
  pure val ROUTES: Set[Route] = Set(
    OutputElements, OutputParts, InputBoundary, BoundedBuffer, FixedBuffer, ActorRefSource, SourceQueue,
    BoundedQueue, PartitionHub, BroadcastHub, TakeLast, Sliding, Flatten, GroupBy, OutputFails, OutputAborts,
    OutputBadRequest, OutputCompletes, OutputDropped, InputDropped, BoundedBufferCancelled, FixedBufferCancelled,
    BufferDropsHead, BufferDropsTail, BoundedBufferDropsTail, ActorRefDropsTail, SourceQueuePending,
    SourceQueueFails, SourceQueuePendingFails, SourceQueueDropsBuffer, SourceQueueDropsHead, SourceQueueDropsTail,
    BoundedQueueCancelled, BoundedQueueStopped, PartitionConsumer, MergeHub, TakeLastStopped, SlidingSkips,
    FlattenConcat, GroupByCompletes, GroupByHeld, GroupByUnread, GroupByBooked, GroupByRetired,
    GroupByHandlers, GroupByStopped,
    SinkQueue, BackpressureSink, RecoverSource, GroupedWeighted, GroupedAdjacent, FlatMapPrefix, PrefixAndTail,
    MapAsync, MapAsyncUnordered, MapAsyncUnorderedRunning,
    MapAsyncPartitioned, MapAsyncPartitionedRunning, Ask, GroupedElements, GroupedContexts, RingDropped,
    RingReader, MatValueStack, MatSlots, StageInHandlers, StageOutHandlers, IterableDropped,
  )

  // The routes on which the owner has not run yet, and is abandoned: no cancellation, failure or overflow reaches it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:517-538
  pure val ABANDONED: Set[Route] = Set(MatValueStack, MatSlots, StageInHandlers, StageOutHandlers, IterableDropped)

  // The routes on which nobody is told that the owner has let go: a queue whose later offers are refused, `takeLast`
  // whose promise stays open when it is stopped, `groupBy` that is stopped, a source without an upstream, and an
  // object that is dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:141-184
  pure val SILENT: Set[Route] = Set(
    OutputDropped, InputDropped, BoundedQueueCancelled, BoundedQueueStopped, TakeLastStopped, RecoverSource,
    GroupByStopped, RingDropped, RingReader, IterableDropped,
  )

  // fraktor-added: the elements of the buffer.
  type Value = First | Second | Third

  // The buffer, and what makes its owner let go of it: the output boundary of an island that is cancelled with three
  // elements, the same with one element, its subscriber and its hook for the demand, the input boundary that is
  // cancelled, `buffer` and `Source.actorRef` that overflow with `dropBuffer`, a source queue that is cancelled, a
  // bounded one that fails, a hub whose producer fails before a consumer has come, `takeLast` and `sliding` whose
  // upstream fails, `flatMapMerge` that is cancelled, and `groupBy` whose upstream fails.
  // The routes from `OutputFails` to `PartitionConsumer` are other ways out of the same buffers. With `DropsHead` and
  // `DropsTail` three overflows let one element go each, and the signal is the one of the last overflow.
  // The routes behind them are the other operators that hold elements, keys, answers or futures of the user.
  // `Running` stands for futures that have not answered yet, `GroupByHeld` for an element that waits
  // for its substream, with its key, `GroupByUnread` for the first elements of substreams that nobody reads,
  // `GroupByBooked` for the keys of their timeouts, `GroupByRetired` for the keys of ended substreams,
  // `GroupByHandlers` and `GroupByStopped` for what the handlers of open substreams hold, and
  // `GroupedElements` and `GroupedContexts` for `grouped` of a flow with context.
  // The last five have not run: the materialized values of the stages in front of one that cannot be created, on the
  // stack of the traversal (`MatValueStack`) and in the slots of a graph builder (`MatSlots`), the handlers that a stage
  // has set for its inlets or its outlets when its creation fails, and a source of elements that is there already.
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
    | OutputFails
    | OutputAborts
    | OutputBadRequest
    | OutputCompletes
    | OutputDropped
    | InputDropped
    | BoundedBufferCancelled
    | FixedBufferCancelled
    | BufferDropsHead
    | BufferDropsTail
    | BoundedBufferDropsTail
    | ActorRefDropsTail
    | SourceQueuePending
    | SourceQueueFails
    | SourceQueuePendingFails
    | SourceQueueDropsBuffer
    | SourceQueueDropsHead
    | SourceQueueDropsTail
    | BoundedQueueCancelled
    | BoundedQueueStopped
    | PartitionConsumer
    | MergeHub
    | TakeLastStopped
    | SlidingSkips
    | FlattenConcat
    | GroupByCompletes
    | GroupByHeld
    | GroupByUnread
    | GroupByBooked
    | GroupByRetired
    | GroupByHandlers
    | GroupByStopped
    | SinkQueue
    | BackpressureSink
    | RecoverSource
    | GroupedWeighted
    | GroupedAdjacent
    | FlatMapPrefix
    | PrefixAndTail
    | MapAsync
    | MapAsyncUnordered
    | MapAsyncUnorderedRunning
    | MapAsyncPartitioned
    | MapAsyncPartitionedRunning
    | Ask
    | GroupedElements
    | GroupedContexts
    | RingDropped
    | RingReader
    | MatValueStack
    | MatSlots
    | StageInHandlers
    | StageOutHandlers
    | IterableDropped

  // fraktor-added: the owner is open, lets go of its elements, or is done with it.
  type Phase = Open | Releasing | Over

  // fraktor-added: what a replay compares, one step with one thing that has happened: the elements that are released,
  // those whose destructor panicked, whether the owner gave its last signal, and how many destructors would have
  // panicked while another panic was unwinding.
  type Seen = { released: Set[Value], panicked: Set[Value], ended: bool, met: int }

  // fraktor-added: one record. `brittle` has the elements whose destructor panics, and `left` those still to go.
  type State = { seen: Seen, route: Route, brittle: Set[Value], phase: Phase, left: Set[Value] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ route: Route, brittle: Set[Value] })
    | LetGo
    | Abandon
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

  // What the receiver of the last signal holds itself. It must be there to hear the signal, so this goes after it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:517-525
  pure def behindTheSignal(route: Route): Set[Value] = if (route == OutputCompletes) Set(Third) else Set()

  // fraktor-added: whether an element is one that goes next.
  pure def mayGo(s: State, value: Value): bool = and {
    s.phase != Open,
    s.left.contains(value),
    behindTheSignal(s.route).contains(value) == (s.phase == Over),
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
      ended: s.seen.ended,
      met: 0,
    },
    route: s.route, brittle: s.brittle, phase: s.phase, left: s.left.exclude(Set(value)),
  }

  // The last signal, which comes after the last element of the owner: it cancels its upstream, completes its promise, fails,
  // or goes on after an overflow. A silent owner has none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  pure def over(s: State): State = {
    seen: {
      released: s.seen.released, panicked: s.seen.panicked,
      ended: not(SILENT.contains(s.route)),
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
  action letGo: bool = all {
    state.phase == Open,
    not(ABANDONED.contains(state.route)),
    state' = lettingGo(state),
    lastAction' = LetGo,
  }

  // The materialization fails at a later stage or in the creation of the stage itself, or nobody runs the blueprint.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:517-538
  action abandon: bool = all {
    state.phase == Open,
    ABANDONED.contains(state.route),
    state' = lettingGo(state),
    lastAction' = Abandon,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  action release(value: Value): bool = all {
    mayGo(state, value),
    not(state.brittle.contains(value)),
    state' = without(state, value, false),
    lastAction' = Release({ value: value }),
  }

  // fraktor-added: the destructor of the element panics. The panic ends there.
  action releasePanics(value: Value): bool = all {
    mayGo(state, value),
    state.brittle.contains(value),
    state' = without(state, value, true),
    lastAction' = ReleasePanics({ value: value }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  action finish: bool = all {
    state.phase == Releasing,
    state.left == behindTheSignal(state.route),
    state' = over(state),
    lastAction' = Finish,
  }

  // fraktor-added: terminal stutter once everything is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.phase == Over,
    state.left == Set(),
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: the owner lets go of its buffer, of one element, or gives its last signal.
  action step: bool = {
    nondet value = VALUES.oneOf()
    any { letGo, abandon, release(value), releasePanics(value), finish, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  val aPanicKeepsNoOtherElement: bool = state.seen.released == VALUES.exclude(state.left)

  // fraktor-added: a destructor that panics has run, and its panic is no other one's.
  val onlyBrittleElementsPanic: bool = state.seen.panicked == state.seen.released.intersect(state.brittle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  val theOwnerGivesItsLastSignal: bool =
    state.seen.ended == (state.phase == Over and not(SILENT.contains(state.route)))

  // The last signal is behind every element, but for those that its receiver holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  val theSignalComesLast: bool = state.phase == Over implies state.left.subseteq(behindTheSignal(state.route))

  // fraktor-added: two panics that meet abort the process.
  val noTwoPanicsMeet: bool = state.seen.met == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  val invariant: bool = and {
    aPanicKeepsNoOtherElement,
    onlyBrittleElementsPanic,
    theOwnerGivesItsLastSignal,
    theSignalComesLast,
    noTwoPanicsMeet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  run aCancelReleasesEveryBatchedElementTest = initWith(OutputElements, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  run aCancelReleasesAnElementItsSubscriberAndItsHookTest = initWith(OutputParts, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:226-238
  run aCancelReleasesEveryPrefetchedElementTest = initWith(InputBoundary, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:173-173
  run anOverflowReleasesEveryElementOfABoundedBufferTest = initWith(BoundedBuffer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:108-112
  run anOverflowReleasesEveryElementOfAFixedBufferTest = initWith(FixedBuffer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152
  run anOverflowReleasesEveryMessageTest = initWith(ActorRefSource, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  run aCancelReleasesEveryOfferedElementTest = initWith(SourceQueue, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run aFailureReleasesEveryQueuedElementTest = initWith(BoundedQueue, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1433-1444
  run aFailureReleasesEveryPendingElementTest = initWith(PartitionHub, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:712-723
  run aFailureReleasesTheWholeRingTest = initWith(BroadcastHub, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177
  run aFailureReleasesTheLastElementsTest = initWith(TakeLast, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:891-946
  run aFailureReleasesTheOpenWindowTest = initWith(Sliding, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  run aCancelReleasesTheElementOfEveryInnerSourceTest = initWith(Flatten, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
  run aFailureReleasesTheKeyOfEverySubstreamTest = initWith(GroupBy, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-535
  run aFailureReleasesEveryBatchedElementTest = initWith(OutputFails, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
  run anAbortReleasesEveryBatchedElementTest = initWith(OutputAborts, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:584-587
  run aBadRequestReleasesEveryBatchedElementTest = initWith(OutputBadRequest, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:517-525
  run aCompletionReleasesTheHooksAndThenTheSubscriberTest = initWith(OutputCompletes, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(finish).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // fraktor-added: a boundary that nobody holds any more goes with its elements, its subscriber and its hooks.
  run aDroppedOutputBoundaryReleasesAllItsPartsTest = initWith(OutputDropped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // fraktor-added: the same for the other side of an island.
  run aDroppedInputBoundaryReleasesEveryElementTest = initWith(InputDropped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-958
  run aCancelReleasesEveryElementOfABoundedBufferTest = initWith(BoundedBufferCancelled, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-958
  run aCancelReleasesEveryElementOfAFixedBufferTest = initWith(FixedBufferCancelled, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-973
  run everyOverflowReleasesTheHeadTest = initWith(BufferDropsHead, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:974-984
  run everyOverflowReleasesTheTailTest = initWith(BufferDropsTail, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:974-984
  run everyOverflowReleasesTheTailOfABoundedBufferTest = initWith(BoundedBufferDropsTail, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:137-144
  run everyOverflowReleasesTheNewestMessageTest = initWith(ActorRefDropsTail, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  run aCancelReleasesEveryPendingOfferTest = initWith(SourceQueuePending, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:184-186
  run aFailureReleasesEveryOfferedElementTest = initWith(SourceQueueFails, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:184-186
  run aFailureReleasesEveryPendingOfferTest = initWith(SourceQueuePendingFails, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:100-106
  run anOverflowReleasesEveryOfferedElementTest = initWith(SourceQueueDropsBuffer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:86-92
  run everyOverflowReleasesTheOldestOfferTest = initWith(SourceQueueDropsHead, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:93-99
  run everyOverflowReleasesTheNewestOfferTest = initWith(SourceQueueDropsTail, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-74
  run aCancelReleasesEveryQueuedElementTest = initWith(BoundedQueueCancelled, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run aStopReleasesEveryQueuedElementTest = initWith(BoundedQueueStopped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1260-1266
  run aLeavingConsumerReleasesItsQueueTest = initWith(PartitionConsumer, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:346-364
  run aCancelReleasesEveryElementOfTheProducersTest = initWith(MergeHub, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:141-184
  run aStopReleasesTheLastElementsTest = initWith(TakeLastStopped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:917-920
  run aStepReleasesEveryElementOfTheWindowTest = initWith(SlidingSkips, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:124-137
  run aCancelReleasesTheFailureOfEveryInnerSourceTest = initWith(FlattenConcat, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-428
  run aCompletionReleasesTheKeyOfEverySubstreamTest = initWith(GroupByCompletes, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:416-421
  run aFailureReleasesAHeldElementAndItsKeyTest = initWith(GroupByHeld, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
  run aFailureReleasesTheElementOfEveryUnreadSubstreamTest = initWith(GroupByUnread, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
  run aFailureReleasesTheKeyOfEveryBookedTimeoutTest = initWith(GroupByBooked, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:400-402
  run aFailureReleasesTheKeyOfEveryRetiredSubstreamTest = initWith(GroupByRetired, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:437-440
  run aFailureReleasesTheKeyAndTheElementOfAHandlerTest = initWith(GroupByHandlers, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:399-399
  run aStopReleasesTheKeyOfEverySubstreamHandlerTest = initWith(GroupByStopped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:327-327
  run aCancelReleasesEveryElementOfASinkQueueTest = initWith(SinkQueue, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:101-105
  run aFailureReleasesEveryUnsentMessageTest = initWith(BackpressureSink, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:43-46
  run aCancelReleasesTheRestOfTheElementsTest = initWith(RecoverSource, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:810-810
  run aFailureReleasesTheOpenWeightedGroupTest = initWith(GroupedWeighted, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GroupedAdjacentByWeighted.scala:53-53
  run aFailureReleasesTheOpenAdjacentGroupTest = initWith(GroupedAdjacent, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:87-94
  run aFailureReleasesTheOpenPrefixOfAFlowTest = initWith(FlatMapPrefix, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:361-366
  run aFailureReleasesTheOpenPrefixTest = initWith(PrefixAndTail, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1374-1374
  run aCancelReleasesEveryOrderedAnswerTest = initWith(MapAsync, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1523-1523
  run aCancelReleasesEveryUnorderedAnswerTest = initWith(MapAsyncUnordered, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1522-1526
  run aCancelReleasesEveryRunningUnorderedAnswerTest = initWith(MapAsyncUnorderedRunning, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:113-113
  run aCancelReleasesEveryPartitionedAnswerTest = initWith(MapAsyncPartitioned, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:112-113
  run aCancelReleasesAPartitionAndItsRunningAnswersTest = initWith(MapAsyncPartitionedRunning, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1517-1528
  run aCancelReleasesEveryReplyTest = initWith(Ask, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:390-394
  run aFailureReleasesTheElementsOfAGroupWithContextTest = initWith(GroupedElements, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:390-394
  run aFailureReleasesTheContextsOfAGroupTest = initWith(GroupedContexts, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // fraktor-added: a ring that nobody holds any more goes with its elements.
  run aDroppedRingReleasesEveryElementTest = initWith(RingDropped, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:141-165
  run theLastReaderReleasesEveryElementTest = initWith(RingReader, VALUES)
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:517-538
  run anAbandonedMaterializationReleasesEveryValueTest = initWith(MatValueStack, VALUES)
    .then(abandon).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1731-1732
  run anAbandonedGraphReleasesEveryValueTest = initWith(MatSlots, VALUES)
    .then(abandon).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:580-580
  run aStageThatNeverRanReleasesEveryInHandlerTest = initWith(StageInHandlers, VALUES)
    .then(abandon).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:580-580
  run aStageThatNeverRanReleasesEveryOutHandlerTest = initWith(StageOutHandlers, VALUES)
    .then(abandon).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:33-33
  run aSourceThatNeverRanReleasesEveryElementTest = initWith(IterableDropped, VALUES)
    .then(abandon).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(releasePanics(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and not(state.seen.ended))

  // fraktor-added: one panic between two quiet elements keeps none of them.
  run onePanicKeepsNoQuietElementTest = initWith(BoundedBuffer, Set(Second))
    .then(letGo).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(releasePanics(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // fraktor-added: one panic does not end the process, but it must not keep the owner from its last signal.
  run onePanicKeepsNoLastSignalTest = initWith(SourceQueue, Set(First))
    .then(letGo).expect(invariant)
    .then(releasePanics(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run quietElementsGoWithoutAPanicTest = initWith(BoundedQueue, Set())
    .then(letGo).expect(invariant)
    .then(release(First)).expect(invariant)
    .then(release(Second)).expect(invariant)
    .then(release(Third)).expect(invariant)
    .then(finish).expect(invariant)
    .then(idle).expect(invariant and state.seen.released == VALUES and state.seen.ended)
}
