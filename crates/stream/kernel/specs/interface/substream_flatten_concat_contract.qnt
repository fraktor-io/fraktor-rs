// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users around `flatMapMerge`, `mergeAll` and `flatMapConcat` with a parallelism see of their two slots:
// the main stream, the receiver, and the inner sources. A source that shows what it has is read in its turn and
// never runs. Any other one runs, and gives an element only when a step tells it to. `Source.empty` is dropped.
//
// A merge emits what arrived first. A source that shows more than one element goes behind the others after each of
// them. A concatenation drains its first source, and a source behind it says nothing before its turn, not even that
// it failed.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:49-265, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-346, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/InflightSources.scala:43-180, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-443, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1703-1757, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2802-2863
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:230-416, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:58-230
// Differences: none.
//
// A source of a future that is not there yet has a slot of its own kind (`Pending`), because it can end without an
// element when its turn has come.
module substream_flatten_concat_contract {
  // fraktor-added: the breadth, or the parallelism, of the model.
  pure val CAPACITY = 2

  // fraktor-added: bound of the elements behind which no source gives another one.
  pure val MAX_EMITTED = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:49-51
  type Mode = Merge | Concat

  // A place for an inner source: free, one that runs, a future that is not there yet, one of a concatenation that is
  // over before its turn, without a failure or with one, or one that shows one or two more elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-346
  type Slot = Free | Runs | Pending | Ended | FailedInside | ShowsOne | ShowsTwo

  // `slot0` is the head, and `slot1` the source behind it. `requested0` and `requested1` say that a source was
  // asked and has not answered. `headHeld` and `tailHeld` say that an element of it is ready while the receiver
  // wants none, and `tailFirst` that the one of `slot1` came first. `headPromoted` says that the head of a
  // concatenation came from behind and has emitted nothing yet. `attachedCount` counts the sources that show
  // nothing, and `ranCount` those that the stage ran. `endedLeftEarly`, `servedOutOfTurn`, `emittedAfterFail` and
  // the counters other than `emittedCount` stay as they are unless a rule is broken.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:58-72
  type State = {
    mode: Mode, slot0: Slot, slot1: Slot, extraOverflowSlots: int, upstreamPulled: bool, upstreamClosed: bool,
    downstreamAvailable: bool, stageCompleted: bool, stageFailed: bool, droppedBeforeExecution: bool,
    emittedCount: int, outOfOrderEmitCount: int, nullPushCount: int, pushWithoutDemandCount: int,
    requested0: bool, requested1: bool, headPromoted: bool, endedLeftEarly: bool, headHeld: bool, tailHeld: bool,
    tailFirst: bool, servedOutOfTurn: bool, emittedAfterFail: bool, attachedCount: int, ranCount: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | SelectConcatOrderMode
    | DownstreamPull
    | AttachSubSinkSource
    | AddPendingFutureSource
    | AddEmptySource
    | AddWrappedEmptySource
    | AddSingleSource
    | AddIterableSource
    | AddEmptyIterableSource
    | AddFailedSource
    | InflightFutureSuccessNullCompletesSlot
    | EmitFromActiveSource
    | EmitAndKeepSource
    | WaitingSourceEnds
    | WaitingSourceFails
    | OnUpstreamFinish
    | StopOrFailCancelsAllInflight
    | DropQueuedInflightOnCancel
    | HeadHoldsElement
    | TailHoldsElement
    | HeadFailsWhileHoldingElement
    | Idle
    | BugExceedCapacity
    | BugConcatEmitsOutOfOrder
    | BugPushNullOnFutureNull
    | BugStopLeaksInflight
    | BugReentrantDoublePush
    | BugConcatReadsAhead
    | BugConcatAsksWaitingSource
    | BugConcatReleasesEndedSourceEarly
    | BugConcatFailsForWaitingSource
    | BugConcatForgetsPromotedSource
    | BugFailAfterEmittingHeldElement
    | BugMergeServesTheFirstSlot
    | BugShownSourceRuns
    | BugEmittedSingleKeepsItsSlot
    | BugMergeQueuesAShownFailure
    | BugConcatFailsForAShownFailureBehindAnother
    | BugMergeDrainsAShownSource
    | BugConcatSkipsAnEmptyIterable

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:58-72
  pure val initial: State = {
    mode: Merge, slot0: Free, slot1: Free, extraOverflowSlots: 0, upstreamPulled: false, upstreamClosed: false,
    downstreamAvailable: false, stageCompleted: false, stageFailed: false, droppedBeforeExecution: false,
    emittedCount: 0, outOfOrderEmitCount: 0, nullPushCount: 0, pushWithoutDemandCount: 0,
    requested0: false, requested1: false, headPromoted: false, endedLeftEarly: false, headHeld: false,
    tailHeld: false, tailFirst: false, servedOutOfTurn: false, emittedAfterFail: false, attachedCount: 0, ranCount: 0,
  }

  // fraktor-added: whether the stage is not over.
  pure def isOpen(s: State): bool = not(s.stageCompleted) and not(s.stageFailed)

  // `activeSources`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:61-63
  pure def occupied(s: State): int =
    (if (s.slot0 == Free) 0 else 1) + (if (s.slot1 == Free) 0 else 1)

  // Only a source that runs on can be asked for an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:253-253
  pure def canBeAsked(slot: Slot): bool = slot == Runs or slot == Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/InflightSources.scala:43-71
  pure def isShown(slot: Slot): bool = slot == ShowsOne or slot == ShowsTwo

  // A source that has nothing more to give than its end or its failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:234-242
  pure def isOver(slot: Slot): bool = slot == Ended or slot == FailedInside

  // `queue.nonEmpty`. The queue of a merge has the sources with an element, and the one of a concatenation has all.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:65-67
  pure def waits(s: State): bool = if (s.mode == Merge) s.headHeld or s.tailHeld else s.slot0 != Free

  // `if (activeSources < breadth) tryPull(in)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-111
  pure def asksUpstream(s: State): State =
    { ...s, upstreamPulled: s.upstreamPulled or (not(s.upstreamClosed) and occupied(s) < CAPACITY) }

  // `push(out, elem)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-93
  pure def emitted(s: State): State = { ...s, emittedCount: s.emittedCount + 1, downstreamAvailable: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  pure def completed(s: State): State =
    { ...s, stageCompleted: true, downstreamAvailable: false, upstreamPulled: false }

  // Whatever ends the stage, no source keeps its slot.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  pure def emptied(s: State): State = {
    ...s, slot0: Free, slot1: Free, extraOverflowSlots: 0, upstreamPulled: false, upstreamClosed: true,
    downstreamAvailable: false, requested0: false, requested1: false, headPromoted: false, headHeld: false,
    tailHeld: false, tailFirst: false,
  }

  // `failStage(ex)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:82-85
  pure def failed(s: State): State = { ...emptied(s), stageFailed: true }

  // `onDownstreamFinish`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:124-137
  pure def cancelled(s: State): State = { ...emptied(s), stageCompleted: true, droppedBeforeExecution: true }

  // The head leaves, and the source behind it takes its place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-246
  pure def withoutHead(s: State): State = {
    val rest = {
      ...s, slot0: s.slot1, slot1: Free, requested0: s.requested1, requested1: false, headHeld: s.tailHeld,
      tailHeld: false, tailFirst: false, headPromoted: s.mode == Concat and s.slot1 != Free,
    }
    asksUpstream(rest)
  }

  // The source behind the head leaves. That happens in a merge only.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-246
  pure def withoutTail(s: State): State = {
    val rest = { ...s, slot1: Free, requested1: false, tailHeld: false, tailFirst: false }
    asksUpstream(rest)
  }

  // `if (activeSources == 0 && isClosed(in)) completeStage()`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:245-245
  pure def completedIfDrained(s: State): State =
    if (s.upstreamClosed and occupied(s) == 0) completed(s) else s

  // The receiver wants nothing, so the new head of a concatenation is asked at most.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:318-343
  pure def promoted(s: State): State =
    if (s.mode == Concat and canBeAsked(s.slot0)) { ...s, requested0: true } else completedIfDrained(s)

  // A source that ended behind the head leaves as soon as the receiver wants an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:301-343
  pure def endedHeadLeaves(s: State): State = if (s.slot0 == Ended) withoutHead(s) else s

  // The receiver wants an element, and no source that ended is before the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:87-122
  pure def headTurn(s: State): State = {
    val behind = {
      val given = emitted(s)
      withoutHead(given)
    }
    match s.slot0 {
      | Free => if (s.upstreamClosed) completed(s) else asksUpstream(s)
      | FailedInside => failed(s)
      | ShowsOne => promoted(behind)
      | ShowsTwo => { ...emitted(s), slot0: ShowsOne, headPromoted: false }
      | _ => if (s.headHeld) { ...emitted(s), headHeld: false, headPromoted: false } else { ...s, requested0: true }
    }
  }

  // The turn of a concatenation goes past the sources that ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:301-343
  pure def concatTurn(s: State): State = {
    val first = endedHeadLeaves(s)
    val last = endedHeadLeaves(first)
    headTurn(last)
  }

  // `pushOut` for the element of `slot0`: the source is asked again, or goes behind the others, or leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-105
  pure def headServed(s: State): State = {
    val given = emitted(s)
    val rest = withoutHead(given)
    match s.slot0 {
      | ShowsTwo => { ...given, slot0: ShowsOne, tailFirst: s.tailHeld }
      | ShowsOne => completedIfDrained(rest)
      | _ => { ...given, headHeld: false, tailFirst: s.tailHeld, requested0: true }
    }
  }

  // `pushOut` for the element of `slot1`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-105
  pure def tailServed(s: State): State = {
    val given = emitted(s)
    val rest = withoutTail(given)
    match s.slot1 {
      | ShowsTwo => { ...given, slot1: ShowsOne, tailFirst: not(s.headHeld) }
      | ShowsOne => completedIfDrained(rest)
      | _ => { ...given, tailHeld: false, tailFirst: false, requested1: true }
    }
  }

  // A merge emits the element of `slot1` if `second`, and the one of `slot0` otherwise.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-105
  pure def served(s: State, second: bool): State = {
    val outOfTurn = s.headHeld and s.tailHeld and s.tailFirst != second
    { ...(if (second) tailServed(s) else headServed(s)), servedOutOfTurn: s.servedOutOfTurn or outOfTurn }
  }

  // The element that arrived first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-123
  pure def mergeTurn(s: State): State =
    if (waits(s)) served(s, s.tailHeld and (not(s.headHeld) or s.tailFirst)) else asksUpstream(s)

  // `onPull`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:87-102
  pure def pulled(s: State): State = {
    val asked = { ...s, downstreamAvailable: true }
    if (s.mode == Merge) mergeTurn(asked) else concatTurn(asked)
  }

  // Whether the main stream may give a source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-111
  pure def takesSource(s: State): bool = and {
    isOpen(s), not(s.upstreamClosed), s.upstreamPulled, occupied(s) < CAPACITY,
  }

  // `queue.enqueue(source)`. What a source shows is ready at once in a merge.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:152-172
  pure def enqueued(s: State, slot: Slot): State = {
    val ready = s.mode == Merge and isShown(slot)
    val placed =
      if (s.slot0 == Free) { ...s, slot0: slot, headHeld: ready, upstreamPulled: false }
      else { ...s, slot1: slot, tailHeld: ready, tailFirst: ready and not(s.headHeld), upstreamPulled: false }
    asksUpstream(placed)
  }

  // `attachAndMaterializeSource`. A merge asks the source at once, a concatenation only a head that is wanted.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-231
  pure def attached(s: State, slot: Slot): State = {
    val placed = enqueued(s, slot)
    if (s.slot0 == Free) { ...placed, requested0: s.mode == Merge or s.downstreamAvailable }
    else { ...placed, requested1: s.mode == Merge }
  }

  // The source runs as a stream of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-231
  pure def running(s: State): State =
    { ...attached(s, Runs), attachedCount: s.attachedCount + 1, ranCount: s.ranCount + 1 }

  // A source that shows one element. It takes no slot if the element is emitted at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:152-159
  pure def singleAdded(s: State): State =
    if (s.downstreamAvailable and not(waits(s))) emitted(s) else enqueued(s, ShowsOne)

  // A source that shows two elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:161-175
  pure def iterableAdded(s: State): State = {
    val given = emitted(s)
    if (s.downstreamAvailable and not(waits(s))) enqueued(given, ShowsOne) else enqueued(s, ShowsTwo)
  }

  // An iterator without an element. A merge looks with `hasNext` before it gives a slot. A concatenation looks only
  // when the element would go out at once, and enqueues the iterator otherwise.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:147-159
  pure def emptyIterableAdded(s: State): State =
    if (s.mode == Merge or (s.downstreamAvailable and not(waits(s)))) s else enqueued(s, Ended)

  // A source that shows a failure. Only a concatenation lets the sources before it go first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:195-216
  pure def failureAdded(s: State): State =
    if (s.mode == Merge or (s.downstreamAvailable and not(waits(s)))) failed(s) else enqueued(s, FailedInside)

  // `Success(null)` of a future that was not there: the source is over without an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:57-70
  pure def nullArrived(s: State): State = {
    val behindHead = withoutHead(s)
    val beforeTail = withoutTail(s)
    if (s.slot0 != Pending or s.headHeld) completedIfDrained(beforeTail)
    else if (s.mode == Concat and s.downstreamAvailable) concatTurn(behindHead)
    else promoted(behindHead)
  }

  // The source whose element a step brings. A merge does not wait for the future of its head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:74-87
  pure def tailEmits(s: State): bool = s.mode == Merge and s.slot0 == Pending and s.slot1 == Runs

  // A source gives its last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-246
  pure def lastElementGiven(s: State): State = {
    val given = emitted(s)
    val beforeTail = withoutTail(given)
    val behindHead = withoutHead(given)
    if (tailEmits(s)) completedIfDrained(beforeTail) else promoted(behindHead)
  }

  // The main stream ends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  pure def upstreamEnded(s: State): State = {
    val ended = { ...s, upstreamPulled: false, upstreamClosed: true }
    completedIfDrained(ended)
  }

  // fraktor-added: the step to `target`, named `name`.
  action moves(target: State, name: Action): bool = all { state' = target, lastAction' = name }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:58-72
  action init: bool = moves(initial, Init)

  // The stage is a concatenation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-44
  action selectConcatOrderMode: bool = all {
    isOpen(state), state.mode == Merge, not(state.upstreamPulled), not(state.upstreamClosed), occupied(state) == 0,
    moves({ ...state, mode: Concat }, SelectConcatOrderMode),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-123
  action downstreamPull: bool = all {
    isOpen(state), not(state.downstreamAvailable), moves(pulled(state), DownstreamPull),
  }

  // A source that shows nothing is run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:391-416
  action attachSubSinkSource: bool = all {
    takesSource(state), moves(running(state), AttachSubSinkSource),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:207-212
  action addPendingFutureSource: bool = all {
    takesSource(state), moves(attached(state, Pending), AddPendingFutureSource),
  }

  // `Source.empty` is dropped, and the next source is asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:145-145
  action addEmptySource: bool = all { takesSource(state), moves(state, AddEmptySource) }

  // `Source.empty` with attributes of its own is the same stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:403-443
  action addWrappedEmptySource: bool = all { takesSource(state), moves(state, AddWrappedEmptySource) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:152-159
  action addSingleSource: bool = all {
    takesSource(state), state.emittedCount < MAX_EMITTED, moves(singleAdded(state), AddSingleSource),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:161-175
  action addIterableSource: bool = all {
    takesSource(state), state.emittedCount < MAX_EMITTED, moves(iterableAdded(state), AddIterableSource),
  }

  // Unlike `Source.empty`, an iterator without an element can take a slot of a concatenation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:147-159
  action addEmptyIterableSource: bool = all {
    takesSource(state), moves(emptyIterableAdded(state), AddEmptyIterableSource),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:144-205
  action addFailedSource: bool = all { takesSource(state), moves(failureAdded(state), AddFailedSource) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:57-70
  action inflightFutureSuccessNullCompletesSlot: bool = all {
    isOpen(state),
    or {
      state.slot0 == Pending and not(state.headHeld),
      state.mode == Merge and state.slot1 == Pending and not(state.tailHeld),
    },
    moves(nullArrived(state), InflightFutureSuccessNullCompletesSlot),
  }

  // A source emits and is over with that element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-246
  action emitFromActiveSource: bool = all {
    isOpen(state), state.downstreamAvailable, state.emittedCount < MAX_EMITTED, canBeAsked(state.slot0),
    moves(lastElementGiven(state), EmitFromActiveSource),
  }

  // A source emits and goes on. A merge asks it again at once, and a concatenation with the next demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-224
  action emitAndKeepSource: bool = all {
    isOpen(state), state.downstreamAvailable, state.emittedCount < MAX_EMITTED,
    state.slot0 == Runs or tailEmits(state),
    moves(
      { ...emitted(state), requested0: state.requested0 and state.mode == Merge, headPromoted: false },
      EmitAndKeepSource
    ),
  }

  // A source behind the head of a concatenation ends. It keeps its slot.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:234-299
  action waitingSourceEnds: bool = all {
    isOpen(state), state.mode == Concat, canBeAsked(state.slot1),
    moves({ ...state, slot1: Ended }, WaitingSourceEnds),
  }

  // The failure of a source behind the head is only noted.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:235-242
  action waitingSourceFails: bool = all {
    isOpen(state), state.mode == Concat, canBeAsked(state.slot1),
    moves({ ...state, slot1: FailedInside }, WaitingSourceFails),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  action onUpstreamFinish: bool = all {
    isOpen(state), not(state.upstreamClosed), moves(upstreamEnded(state), OnUpstreamFinish),
  }

  // The main stream fails, or the head does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:82-85
  action stopOrFailCancelsAllInflight: bool = all {
    isOpen(state), not(state.upstreamClosed) or canBeAsked(state.slot0),
    moves(failed(state), StopOrFailCancelsAllInflight),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  action dropQueuedInflightOnCancel: bool = all {
    isOpen(state), occupied(state) > 0, moves(cancelled(state), DropQueuedInflightOnCancel),
  }

  // The element of the head comes while the receiver wants none, and stays in the `SubSinkInlet`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1714-1717
  action headHoldsElement: bool = all {
    isOpen(state), not(state.downstreamAvailable), state.requested0, canBeAsked(state.slot0), not(state.headHeld),
    state.emittedCount < MAX_EMITTED,
    moves({ ...state, requested0: false, headPromoted: false, headHeld: true }, HeadHoldsElement),
  }

  // The same for the second source of a merge, which goes to the end of the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-224
  action tailHoldsElement: bool = all {
    isOpen(state), not(state.downstreamAvailable), state.mode == Merge, state.requested1, canBeAsked(state.slot1),
    not(state.tailHeld), state.emittedCount < MAX_EMITTED,
    moves({ ...state, requested1: false, tailHeld: true, tailFirst: not(state.headHeld) }, TailHoldsElement),
  }

  // The element that waits is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1722-1725
  action headFailsWhileHoldingElement: bool = all {
    isOpen(state), state.headHeld, canBeAsked(state.slot0), moves(failed(state), HeadFailsWhileHoldingElement),
  }

  // fraktor-added: nothing happens.
  action idle: bool = moves(state, Idle)

  // fraktor-added: next-state relation of the model. It goes on only from a state that keeps the rules. That hides no
  // broken rule, because the checker judges each state before it takes a step from it, and it keeps the search short,
  // because the checker may rely on the rules of the state before (#4141).
  action step: bool = all {
    invariant,
    any {
      selectConcatOrderMode,
      downstreamPull,
      attachSubSinkSource,
      addPendingFutureSource,
      addEmptySource,
      addWrappedEmptySource,
      addSingleSource,
      addIterableSource,
      addEmptyIterableSource,
      addFailedSource,
      inflightFutureSuccessNullCompletesSlot,
      emitFromActiveSource,
      emitAndKeepSource,
      headHoldsElement,
      tailHoldsElement,
      headFailsWhileHoldingElement,
      waitingSourceEnds,
      waitingSourceFails,
      onUpstreamFinish,
      stopOrFailCancelsAllInflight,
      dropQueuedInflightOnCancel,
      idle,
    },
  }

  // fraktor-added: a source is taken although no slot is free.
  action bugExceedCapacity: bool = all {
    occupied(state) == CAPACITY,
    moves({ ...state, extraOverflowSlots: state.extraOverflowSlots + 1 }, BugExceedCapacity),
  }

  // fraktor-added: a concatenation emits an element of the second source while the first one waits for its future.
  action bugConcatEmitsOutOfOrder: bool = all {
    state.mode == Concat, state.slot0 == Pending, state.slot1 == Runs, state.downstreamAvailable,
    moves(
      { ...emitted(state), slot1: Free, outOfOrderEmitCount: state.outOfOrderEmitCount + 1 }, BugConcatEmitsOutOfOrder
    ),
  }

  // fraktor-added: the `null` of a future goes downstream.
  action bugPushNullOnFutureNull: bool = all {
    state.slot0 == Pending, state.downstreamAvailable,
    moves(
      {
        ...emitted(state), slot0: state.slot1, slot1: Free, requested0: canBeAsked(state.slot1), requested1: false,
        nullPushCount: state.nullPushCount + 1,
      },
      BugPushNullOnFutureNull
    ),
  }

  // fraktor-added: a cancellation does not reach the inner sources.
  action bugStopLeaksInflight: bool = all {
    isOpen(state), occupied(state) > 0,
    moves(
      { ...completed(state), upstreamClosed: true, droppedBeforeExecution: true }, BugStopLeaksInflight
    ),
  }

  // fraktor-added: an element goes downstream although nobody asked for it.
  action bugReentrantDoublePush: bool = all {
    not(state.downstreamAvailable), occupied(state) > 0,
    moves(
      { ...emitted(state), pushWithoutDemandCount: state.pushWithoutDemandCount + 1 }, BugReentrantDoublePush
    ),
  }

  // fraktor-added: a concatenation asks its source again right after an element, as a merge does.
  action bugConcatReadsAhead: bool = all {
    state.mode == Concat, state.slot0 == Runs, state.downstreamAvailable,
    moves({ ...emitted(state), requested0: true, headPromoted: false }, BugConcatReadsAhead),
  }

  // fraktor-added: a concatenation asks a source on arrival although another one is before it.
  action bugConcatAsksWaitingSource: bool = all {
    state.mode == Concat, state.slot0 != Free, state.slot1 == Free, state.upstreamPulled,
    moves({ ...running(state), requested1: true }, BugConcatAsksWaitingSource),
  }

  // fraktor-added: a source that ended behind the head leaves together with it.
  action bugConcatReleasesEndedSourceEarly: bool = all {
    state.mode == Concat, canBeAsked(state.slot0), state.slot1 == Ended, not(state.upstreamClosed),
    state.downstreamAvailable,
    moves({ ...withoutHead(withoutHead(emitted(state))), endedLeftEarly: true }, BugConcatReleasesEndedSourceEarly),
  }

  // fraktor-added: a concatenation fails as soon as a source behind the head does.
  action bugConcatFailsForWaitingSource: bool = all {
    state.mode == Concat, canBeAsked(state.slot0), canBeAsked(state.slot1),
    moves({ ...failed(state), endedLeftEarly: true }, BugConcatFailsForWaitingSource),
  }

  // fraktor-added: the next source becomes the head of a concatenation, and nobody asks it.
  action bugConcatForgetsPromotedSource: bool = all {
    isOpen(state), state.mode == Concat, canBeAsked(state.slot0), canBeAsked(state.slot1), state.downstreamAvailable,
    moves({ ...withoutHead(emitted(state)), requested0: false }, BugConcatForgetsPromotedSource),
  }

  // fraktor-added: the element that waits is emitted before the failure of its source counts.
  action bugFailAfterEmittingHeldElement: bool = all {
    isOpen(state), state.headHeld, canBeAsked(state.slot0),
    moves(
      { ...failed(state), emittedCount: state.emittedCount + 1, emittedAfterFail: true },
      BugFailAfterEmittingHeldElement
    ),
  }

  // fraktor-added: a merge looks for an element from its first slot on, so a fast source starves the other one.
  action bugMergeServesTheFirstSlot: bool = all {
    state.headHeld, state.tailHeld, state.tailFirst,
    moves(served({ ...state, downstreamAvailable: true }, false), BugMergeServesTheFirstSlot),
  }

  // fraktor-added: a source that shows its element is run all the same.
  action bugShownSourceRuns: bool = all {
    takesSource(state), moves({ ...singleAdded(state), ranCount: state.ranCount + 1 }, BugShownSourceRuns),
  }

  // fraktor-added: a merge has emitted the only element of a source at once, and the source keeps a slot.
  action bugEmittedSingleKeepsItsSlot: bool = all {
    takesSource(state), state.mode == Merge, state.downstreamAvailable, not(waits(state)),
    moves(enqueued(emitted(state), Ended), BugEmittedSingleKeepsItsSlot),
  }

  // fraktor-added: a merge lets the other sources go before a failure that it knows.
  action bugMergeQueuesAShownFailure: bool = all {
    takesSource(state), state.mode == Merge, moves(enqueued(state, FailedInside), BugMergeQueuesAShownFailure),
  }

  // fraktor-added: a concatenation fails at once for a source that shows its failure behind another one.
  action bugConcatFailsForAShownFailureBehindAnother: bool = all {
    takesSource(state), state.mode == Concat, state.slot0 != Free,
    moves({ ...failed(state), endedLeftEarly: true }, BugConcatFailsForAShownFailureBehindAnother),
  }

  // fraktor-added: a merge takes all elements that a source shows before it turns to the next one.
  action bugMergeDrainsAShownSource: bool = all {
    state.headHeld, state.tailHeld, state.tailFirst, isShown(state.slot0),
    moves(served({ ...state, downstreamAvailable: true }, false), BugMergeDrainsAShownSource),
  }

  // fraktor-added: a concatenation forgets an iterator without an element that waits, and is over one demand too early.
  action bugConcatSkipsAnEmptyIterable: bool = all {
    isOpen(state), state.mode == Concat, state.slot0 == ShowsOne, state.slot1 == Ended, state.upstreamClosed,
    moves(
      { ...completedIfDrained(withoutHead(withoutHead(emitted(state)))), endedLeftEarly: true },
      BugConcatSkipsAnEmptyIterable
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:75-84
  val activeSourcesWithinCapacity: bool = occupied(state) + state.extraOverflowSlots <= CAPACITY

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:229-233
  val concatPreservesHeadOrder: bool = state.outOfOrderEmitCount == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:354-368
  val noNullEmittedFromFutureSource: bool = state.nullPushCount == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  val stopDrainsAllInflightSources: bool =
    (not(isOpen(state)) or state.droppedBeforeExecution) implies occupied(state) == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-123
  val noReentrantDoublePush: bool = state.pushWithoutDemandCount == 0

  // The one source that a concatenation may ask is the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:254-258
  val concatAsksOnlyTheHead: bool = state.mode == Concat implies not(state.requested1)

  // A concatenation asks for a demand of the receiver, or once for a source that became the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:104-115
  val concatAsksOnRequestOrPromotion: bool =
    (state.mode == Concat and state.requested0) implies (state.downstreamAvailable or state.headPromoted)

  // A demand of the receiver reaches a source that runs, so the stage cannot stall.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:104-115
  val requestReachesTheHead: bool =
    (state.downstreamAvailable and canBeAsked(state.slot0)) implies state.requested0

  // A demand of the receiver never waits at a head that has something to say without being asked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:318-343
  val requestNeverWaitsAtAHeadThatIsReady: bool =
    state.downstreamAvailable implies or { state.slot0 == Free, canBeAsked(state.slot0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:235-242
  val endedSourceLeavesOnRequest: bool = not(state.endedLeftEarly)

  // Also without a demand of the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:318-343
  val promotedSourceIsAsked: bool =
    (state.headPromoted and canBeAsked(state.slot0)) implies state.requested0

  // An element that waits is never emitted once its source failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1722-1725
  val noEmitAfterHeadFailure: bool = not(state.emittedAfterFail)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1714-1717
  val headHeldConsistent: bool = state.headHeld implies and {
    canBeAsked(state.slot0) or isShown(state.slot0), not(state.downstreamAvailable), not(state.requested0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-224
  val tailHeldConsistent: bool = state.tailHeld implies and {
    state.mode == Merge, canBeAsked(state.slot1) or isShown(state.slot1), not(state.downstreamAvailable),
    not(state.requested1),
  }

  // The queue of a merge is first in, first out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:65-105
  val mergeServesArrivalOrder: bool = not(state.servedOutOfTurn)

  // Only the sources that show nothing are materialized.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:371-416
  val onlySourcesThatShowNothingRun: bool = state.ranCount == state.attachedCount

  // What a source shows is ready as soon as a merge has the source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:152-172
  val shownSourceOfAMergeIsReady: bool = state.mode == Merge implies and {
    isShown(state.slot0) implies state.headHeld, isShown(state.slot1) implies state.tailHeld,
  }

  // Nobody asks a source for what it shows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/InflightSources.scala:49-57
  val shownSourceIsNotAsked: bool = and {
    isShown(state.slot0) implies not(state.requested0), isShown(state.slot1) implies not(state.requested1),
  }

  // A merge has no slot for a source that is over, be it with a failure or without.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:144-205
  val mergeKeepsNoSourceThatIsOver: bool =
    state.mode == Merge implies and { not(isOver(state.slot0)), not(isOver(state.slot1)) }

  // fraktor-added: what the fields of `State` say about each other. With it, every step from a state
  // that keeps the rules leads to one that keeps them, so a step can be judged by the state before it alone.
  val fieldsAgree: bool = and {
    state.slot0 == Free implies state.slot1 == Free,
    state.extraOverflowSlots == 0,
    state.requested0 implies canBeAsked(state.slot0),
    state.requested1 implies canBeAsked(state.slot1),
    (state.mode == Merge and canBeAsked(state.slot0)) implies state.requested0 != state.headHeld,
    (state.mode == Merge and canBeAsked(state.slot1)) implies state.requested1 != state.tailHeld,
    state.headPromoted implies (state.mode == Concat and state.slot0 != Free),
    state.droppedBeforeExecution implies state.stageCompleted,
  }

  // fraktor-added: the safety property, which joins the rules above.
  val invariant: bool = and {
    fieldsAgree,
    activeSourcesWithinCapacity,
    concatPreservesHeadOrder,
    noNullEmittedFromFutureSource,
    stopDrainsAllInflightSources,
    noReentrantDoublePush,
    concatAsksOnlyTheHead,
    concatAsksOnRequestOrPromotion,
    requestReachesTheHead,
    requestNeverWaitsAtAHeadThatIsReady,
    endedSourceLeavesOnRequest,
    promotedSourceIsAsked,
    noEmitAfterHeadFailure,
    headHeldConsistent,
    tailHeldConsistent,
    mergeServesArrivalOrder,
    onlySourcesThatShowNothingRun,
    shownSourceOfAMergeIsReady,
    shownSourceIsNotAsked,
    mergeKeepsNoSourceThatIsOver,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:60-65
  run flattenMergeBreadthAndDrainTest = init
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .expect(invariant and not(state.upstreamPulled) and state.ranCount == 2)
    .then(onUpstreamFinish)
    .then(emitFromActiveSource)
    .then(downstreamPull)
    .then(emitFromActiveSource)
    .expect(invariant and state.stageCompleted and state.emittedCount == 2)

  // The future of the first source is `null`, so the second one becomes the head and keeps its place before the third.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:152-166
  run flattenConcatNullFutureAndOrderTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addPendingFutureSource)
    .then(addPendingFutureSource)
    .then(inflightFutureSuccessNullCompletesSlot)
    .then(attachSubSinkSource)
    .expect(invariant and state.slot0 == Pending and state.slot1 == Runs)
    .then(inflightFutureSuccessNullCompletesSlot)
    .then(emitFromActiveSource)
    .then(onUpstreamFinish)
    .expect(invariant and state.stageCompleted and state.emittedCount == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:132-158
  run stopCancelsAllInflightTest = init
    .then(downstreamPull)
    .then(addPendingFutureSource)
    .then(attachSubSinkSource)
    .then(stopOrFailCancelsAllInflight)
    .then(idle)
    .expect(invariant and state.stageFailed and occupied(state) == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:180-191
  run dropQueuedInflightOnCancelTest = init
    .then(downstreamPull)
    .then(addPendingFutureSource)
    .then(attachSubSinkSource)
    .then(dropQueuedInflightOnCancel)
    .then(idle)
    .expect(invariant and state.droppedBeforeExecution and state.stageCompleted)

  // Each source is asked once for each demand, and the second one as soon as it becomes the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:87-122
  run flattenConcatAsksOnRequestTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .expect(invariant and state.requested0 and not(state.requested1))
    .then(emitAndKeepSource)
    .expect(invariant and not(state.requested0) and state.slot0 == Runs)
    .then(downstreamPull)
    .expect(state.requested0)
    .then(emitFromActiveSource)
    .expect(invariant and state.requested0 and not(state.downstreamAvailable) and state.slot1 == Free)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-224
  run flattenMergeAsksAgainTest = init
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(emitAndKeepSource)
    .expect(invariant and state.requested0 and state.requested1 and not(state.downstreamAvailable))

  // Both sources have an element, and the one of the second source came first. Each demand takes the older element,
  // and only the source that it came from is asked again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-123
  run flattenMergeEmitsInArrivalOrderTest = init
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(emitAndKeepSource)
    .then(tailHoldsElement)
    .then(headHoldsElement)
    .expect(invariant and state.headHeld and state.tailHeld and not(state.requested0) and not(state.requested1))
    .then(downstreamPull)
    .expect(invariant and state.headHeld and not(state.tailHeld) and state.requested1 and state.emittedCount == 2)
    .then(downstreamPull)
    .expect(invariant and not(state.headHeld) and state.requested0 and state.emittedCount == 3)

  // The end of a source behind the head counts only with the next demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:293-343
  run flattenConcatEndedWaitingSourceTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(waitingSourceEnds)
    .then(onUpstreamFinish)
    .then(emitFromActiveSource)
    .expect(invariant and state.slot0 == Ended and not(state.stageCompleted))
    .then(downstreamPull)
    .expect(invariant and state.stageCompleted and state.emittedCount == 1)

  // A failure behind the head counts only with the next demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:117-122
  run flattenConcatFailedWaitingSourceTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(waitingSourceFails)
    .then(emitFromActiveSource)
    .expect(invariant and state.slot0 == FailedInside and not(state.stageFailed))
    .then(downstreamPull)
    .expect(invariant and state.stageFailed and state.emittedCount == 1)

  // The main stream has ended and so has the only source, so nothing can fail the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:235-242
  run flattenConcatCannotFailBehindEndedSourceTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(waitingSourceEnds)
    .then(onUpstreamFinish)
    .then(emitFromActiveSource)
    .expect(invariant and state.slot0 == Ended and state.slot1 == Free and state.upstreamClosed and isOpen(state))
    .then(stopOrFailCancelsAllInflight)
    .fail()

  // The element of a source waits for the receiver, and the source fails: the element is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1722-1725
  run flattenConcatHeadFailsWhileHoldingElementTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(attachSubSinkSource)
    .then(emitFromActiveSource)
    .then(headHoldsElement)
    .expect(invariant and state.headHeld and state.emittedCount == 1)
    .then(headFailsWhileHoldingElement)
    .expect(invariant and state.stageFailed and state.emittedCount == 1)

  // Nothing runs, and a source that is over with its first element takes no slot.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:294-309
  run flattenReadsShownSourcesTest = init
    .then(downstreamPull)
    .then(addEmptySource)
    .then(addWrappedEmptySource)
    .then(addSingleSource)
    .expect(invariant and state.emittedCount == 1 and occupied(state) == 0 and state.upstreamPulled)
    .then(addSingleSource)
    .then(addIterableSource)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == ShowsTwo and not(state.upstreamPulled))
    .then(onUpstreamFinish)
    .then(downstreamPull)
    .then(downstreamPull)
    .then(downstreamPull)
    .expect(invariant and state.stageCompleted and state.emittedCount == 4 and state.ranCount == 0)

  // A source that shows more elements goes behind the other one after each of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-105
  run flattenMergeRotatesShownSourcesTest = init
    .then(downstreamPull)
    .then(addSingleSource)
    .then(addIterableSource)
    .then(addIterableSource)
    .then(downstreamPull)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == ShowsTwo and state.tailFirst)
    .then(downstreamPull)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == ShowsOne and not(state.tailFirst))
    .then(downstreamPull)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == Free and state.upstreamPulled)

  // A concatenation takes all that its first source shows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:87-115
  run flattenConcatDrainsShownSourcesTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addIterableSource)
    .expect(invariant and state.slot0 == ShowsOne and state.emittedCount == 1)
    .then(addIterableSource)
    .then(downstreamPull)
    .expect(invariant and state.slot0 == ShowsTwo and state.slot1 == Free and state.upstreamPulled)
    .then(onUpstreamFinish)
    .then(downstreamPull)
    .then(downstreamPull)
    .expect(invariant and state.stageCompleted and state.emittedCount == 4 and state.ranCount == 0)

  // Sources that run and sources that show their elements stand in one queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala:391-416
  run flattenMergeMixesShownAndRunningSourcesTest = init
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(addSingleSource)
    .expect(invariant and state.slot0 == Runs and state.slot1 == Free and state.emittedCount == 1)
    .then(addSingleSource)
    .then(headHoldsElement)
    .then(downstreamPull)
    .expect(invariant and state.headHeld and state.slot1 == Free and state.emittedCount == 2)
    .then(downstreamPull)
    .expect(invariant and state.requested0 and state.emittedCount == 3 and state.ranCount == 1)

  // The only element of a source goes out at once, and the source gives its slot back: behind a source that runs on,
  // the stage asks for another one, without a new demand of the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-159
  run flattenMergeGivesBackTheSlotOfAnEmittedSingleTest = init
    .then(downstreamPull)
    .then(addSingleSource)
    .then(attachSubSinkSource)
    .expect(invariant and state.slot0 == Runs and state.upstreamPulled and not(state.downstreamAvailable))
    .then(attachSubSinkSource)
    .expect(invariant and state.slot1 == Runs and not(state.upstreamPulled) and state.emittedCount == 1)

  // A merge drops an iterator without an element, also behind another source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:174-175
  run flattenMergeDropsAnEmptyIterableTest = init
    .then(downstreamPull)
    .then(addIterableSource)
    .then(addEmptyIterableSource)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == Free and state.upstreamPulled)
    .then(onUpstreamFinish)
    .then(downstreamPull)
    .expect(invariant and state.stageCompleted and state.emittedCount == 2)

  // A concatenation drops it only if its element would go out at once. Behind another source it takes a slot, and the
  // stage is over with the demand after the last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:147-159
  run flattenConcatKeepsAnEmptyIterableUntilTheNextRequestTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addEmptyIterableSource)
    .expect(invariant and occupied(state) == 0 and state.upstreamPulled)
    .then(addIterableSource)
    .then(addEmptyIterableSource)
    .expect(invariant and state.slot0 == ShowsOne and state.slot1 == Ended and not(state.upstreamPulled))
    .then(onUpstreamFinish)
    .then(downstreamPull)
    .expect(invariant and state.slot0 == Ended and not(state.stageCompleted) and state.emittedCount == 2)
    .then(downstreamPull)
    .expect(invariant and state.stageCompleted and state.emittedCount == 2)

  // The source behind a shown one is asked as soon as it becomes the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:301-343
  run flattenConcatAsksTheSourceBehindAShownOneTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addSingleSource)
    .then(addSingleSource)
    .then(attachSubSinkSource)
    .expect(invariant and state.slot0 == ShowsOne and not(state.requested1))
    .then(downstreamPull)
    .expect(invariant and state.slot0 == Runs and state.requested0 and state.headPromoted)

  // A merge fails before the sources that came earlier are over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:188-205
  run flattenMergeFailsAtOnceForAShownFailureTest = init
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(addFailedSource)
    .expect(invariant and state.stageFailed and state.emittedCount == 0)

  // A concatenation lets the sources before the failure go first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:136-150
  run flattenConcatQueuesAShownFailureTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(attachSubSinkSource)
    .then(addFailedSource)
    .then(emitFromActiveSource)
    .expect(invariant and state.slot0 == FailedInside and not(state.stageFailed))
    .then(downstreamPull)
    .expect(invariant and state.stageFailed and state.emittedCount == 1)

  // The demand is still there when the failure becomes the head.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:168-183
  run flattenConcatShownFailureBehindANullFutureTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addPendingFutureSource)
    .then(addFailedSource)
    .expect(invariant and isOpen(state))
    .then(inflightFutureSuccessNullCompletesSlot)
    .expect(invariant and state.stageFailed and state.emittedCount == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:185-197
  run flattenConcatShownElementBehindANullFutureTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addPendingFutureSource)
    .then(addSingleSource)
    .then(onUpstreamFinish)
    .then(inflightFutureSuccessNullCompletesSlot)
    .expect(invariant and state.stageCompleted and state.emittedCount == 1)

  // With nothing before it, the failure ends a concatenation at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:210-215
  run flattenConcatFailsAtOnceForTheOnlySourceTest = init
    .then(selectConcatOrderMode)
    .then(downstreamPull)
    .then(addFailedSource)
    .expect(invariant and state.stageFailed)

  // fraktor-added: the negative control breaks the limit of the slots.
  run bugExceedCapacityTest = init
    .then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource).then(bugExceedCapacity)
    .expect(not(activeSourcesWithinCapacity) and not(invariant))

  // fraktor-added: the negative control breaks the order of a concatenation.
  run bugConcatEmitsOutOfOrderTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(addPendingFutureSource).then(addPendingFutureSource)
    .then(inflightFutureSuccessNullCompletesSlot).then(attachSubSinkSource).then(bugConcatEmitsOutOfOrder)
    .expect(not(concatPreservesHeadOrder) and not(invariant))

  // fraktor-added: the negative control emits `null`.
  run bugPushNullOnFutureNullTest = init
    .then(downstreamPull).then(addPendingFutureSource).then(bugPushNullOnFutureNull)
    .expect(not(noNullEmittedFromFutureSource) and not(invariant))

  // fraktor-added: the negative control leaves a source behind.
  run bugStopLeaksInflightTest = init
    .then(downstreamPull).then(addPendingFutureSource).then(bugStopLeaksInflight)
    .expect(not(stopDrainsAllInflightSources) and not(invariant))

  // fraktor-added: the negative control emits without a demand.
  run bugReentrantDoublePushTest = init
    .then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource).then(emitFromActiveSource)
    .then(bugReentrantDoublePush)
    .expect(not(noReentrantDoublePush) and not(invariant))

  // fraktor-added: the negative control asks without a demand.
  run bugConcatReadsAheadTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(bugConcatReadsAhead)
    .expect(not(concatAsksOnRequestOrPromotion) and not(invariant))

  // fraktor-added: the negative control asks a source that is not the head.
  run bugConcatAsksWaitingSourceTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(bugConcatAsksWaitingSource)
    .expect(not(concatAsksOnlyTheHead) and not(invariant))

  // fraktor-added: the negative control lets a source go before its turn.
  run bugConcatReleasesEndedSourceEarlyTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource)
    .then(waitingSourceEnds).then(bugConcatReleasesEndedSourceEarly)
    .expect(not(endedSourceLeavesOnRequest) and not(invariant))

  // fraktor-added: the negative control fails before the turn of the source.
  run bugConcatFailsForWaitingSourceTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource)
    .then(bugConcatFailsForWaitingSource)
    .expect(not(endedSourceLeavesOnRequest) and not(invariant))

  // fraktor-added: the negative control does not ask the new head.
  run bugConcatForgetsPromotedSourceTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource)
    .then(bugConcatForgetsPromotedSource)
    .expect(not(promotedSourceIsAsked) and not(invariant))

  // fraktor-added: the negative control serves the younger element.
  run bugMergeServesTheFirstSlotTest = init
    .then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource).then(emitAndKeepSource)
    .then(tailHoldsElement).then(headHoldsElement).then(bugMergeServesTheFirstSlot)
    .expect(not(mergeServesArrivalOrder) and not(invariant))

  // fraktor-added: the negative control emits an element of a source that failed.
  run bugFailAfterEmittingHeldElementTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource).then(attachSubSinkSource)
    .then(emitFromActiveSource).then(headHoldsElement).then(bugFailAfterEmittingHeldElement)
    .expect(not(noEmitAfterHeadFailure) and not(invariant))

  // fraktor-added: the negative control materializes a source that shows its element.
  run bugShownSourceRunsTest = init
    .then(downstreamPull).then(bugShownSourceRuns)
    .expect(not(onlySourcesThatShowNothingRun) and not(invariant))

  // fraktor-added: the negative control keeps the slot of a source that is over. The source that runs on has the other
  // slot, so the stage does not ask the main stream again.
  run bugEmittedSingleKeepsItsSlotTest = init
    .then(downstreamPull).then(attachSubSinkSource).then(bugEmittedSingleKeepsItsSlot)
    .expect(not(mergeKeepsNoSourceThatIsOver) and not(invariant) and not(state.upstreamPulled))

  // fraktor-added: the negative control lets a merge go on behind a failure.
  run bugMergeQueuesAShownFailureTest = init
    .then(downstreamPull).then(attachSubSinkSource).then(bugMergeQueuesAShownFailure)
    .expect(not(mergeKeepsNoSourceThatIsOver) and not(invariant))

  // fraktor-added: the negative control does not let the first source of a concatenation go on.
  run bugConcatFailsForAShownFailureBehindAnotherTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(attachSubSinkSource)
    .then(bugConcatFailsForAShownFailureBehindAnother)
    .expect(not(endedSourceLeavesOnRequest) and not(invariant))

  // fraktor-added: the negative control takes two elements in a row from one of two sources.
  run bugMergeDrainsAShownSourceTest = init
    .then(downstreamPull).then(addSingleSource).then(addIterableSource).then(addIterableSource).then(downstreamPull)
    .then(bugMergeDrainsAShownSource)
    .expect(not(mergeServesArrivalOrder) and not(invariant))

  // fraktor-added: the negative control completes before the demand that an iterator without an element waits for.
  run bugConcatSkipsAnEmptyIterableTest = init
    .then(selectConcatOrderMode).then(downstreamPull).then(addIterableSource).then(addEmptyIterableSource)
    .then(onUpstreamFinish).then(bugConcatSkipsAnEmptyIterable)
    .expect(not(endedSourceLeavesOnRequest) and not(invariant) and state.stageCompleted)
}
