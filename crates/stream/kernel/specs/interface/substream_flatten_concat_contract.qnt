// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of FlattenMerge (flatMapMerge / flatMapConcat),
// FlattenConcat (flatMapConcat with parallelism), concatAllLazy, and mergeAll:
// explicit 2-slot FIFO queue (head ordering preserved across F1->F2->S3),
// Success(null) empty FutureSource fast path, pull suppression & resume,
// distinct unexecuted Drop vs normal stop cleanup, real demand-checked callback push,
// and Rust 3-perspective abnormal transitions
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:49-265
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-340
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2802-2863, 3521-3532, 3718-3735
//
// Deliberate difference from Pekko: none in when an inner source is asked. The model does not have the
// value-presented sources that Pekko reads without materializing them.
module substream_flatten_concat {
  // The action that led to this state. The replay reads its name, because `quint test` records no
  // action for a run.
  type Action =
    | Init
    | SelectConcatOrderMode
    | DownstreamPull
    | AttachSubSinkSource
    | AddPendingFutureSource
    | InflightFutureSuccessNullCompletesSlot
    | EmitFromActiveSource
    | OnUpstreamFinish
    | StopOrFailCancelsAllInflight
    | DropQueuedInflightOnCancel
    | Idle
    | HeadHoldsElement
    | TailHoldsElement
    | HeadFailsWhileHoldingElement
    | BugExceedCapacity
    | BugConcatEmitsOutOfOrder
    | BugPushNullOnFutureNull
    | BugStopLeaksInflight
    | BugReentrantDoublePush
    | EmitAndKeepSource
    | WaitingSourceEnds
    | WaitingSourceFails
    | BugConcatReadsAhead
    | BugConcatAsksWaitingSource
    | BugConcatReleasesEndedSourceEarly
    | BugConcatFailsForWaitingSource
    | BugConcatForgetsPromotedSource
    | BugFailAfterEmittingHeldElement
    | BugMergeServesTheFirstSlot

  pure val CAPACITY = 2

  // Explicit FIFO slot states:
  // 0 = Empty, 1 = SubSinkReady, 2 = PendingFuture,
  // 3 = ended and 4 = failed while it waited behind the head of FlattenConcat
  pure val SLOT_EMPTY = 0
  pure val SLOT_SUBSINK = 1
  pure val SLOT_PENDING_FUTURE = 2
  pure val SLOT_ENDED = 3
  pure val SLOT_FAILED = 4

  // FlattenConcat.scala:87-115, 300-340 — the slots after a possible removal. A source that ended
  // while it waited leaves only when downstream requests, together with one that ended behind it.
  pure def releaseEnded(s0: int, s1: int, available: bool): (int, int) =
    if (not(available) or s0 != SLOT_ENDED) (s0, s1)
    else if (s1 != SLOT_ENDED) (s1, SLOT_EMPTY)
    else (SLOT_EMPTY, SLOT_EMPTY)

  // FlattenConcat.scala:117-122, 235-241 — a failure that waited counts when downstream requests and
  // no other source is left before it.
  pure def failureReached(s0: int, s1: int, available: bool): bool =
    available and (s0 == SLOT_FAILED or (s0 == SLOT_ENDED and s1 == SLOT_FAILED))

  // Only a source that is still running can be asked for an element.
  pure def canBeAsked(slot: int): bool = slot == SLOT_SUBSINK or slot == SLOT_PENDING_FUTURE

  // Pure domain decisions (FlattenMerge / FlattenConcat):
  // StreamOfStreams.scala:51, 63, 110, 234-245 & FlattenConcat.scala:41, 75, 80
  pure def isValidBreadth(b: int): bool = b >= 1

  pure def totalActiveSources(subSinks: int, pendingSingle: int, pendingInflight: int): int =
    subSinks + pendingSingle + pendingInflight

  pure def slotOccupancy(s0: int, s1: int): int =
    (if (s0 != SLOT_EMPTY) 1 else 0) + (if (s1 != SLOT_EMPTY) 1 else 0)

  pure def shouldResumePullAfterRemove(activeBeforeRemove: int, cap: int): bool =
    activeBeforeRemove == cap

  pure def shouldCompleteOnDrain(upstreamClosed: bool, activeAfterRemove: int): bool =
    upstreamClosed and (activeAfterRemove == 0)

  // Mode: 0 = FlattenMerge (breadth=CAPACITY), 1 = FlattenConcat (parallelism=CAPACITY, FIFO head order)
  var concatOrderMode: int
  // Explicit 2-slot FIFO queue: slot0 is head, slot1 is tail
  var slot0: int
  var slot1: int
  var extraOverflowSlots: int

  var upstreamPulled: bool
  var upstreamClosed: bool
  var downstreamAvailable: bool
  var stageCompleted: bool
  var stageFailed: bool
  var droppedBeforeExecution: bool
  var emittedCount: int

  // Real observation counters (no dummy booleans)
  var outOfOrderEmitCount: int
  var nullPushCount: int
  var pushWithoutDemandCount: int

  // The stage has asked this source for an element, and none has arrived yet.
  var requested0: bool
  var requested1: bool
  // The head of FlattenConcat came from behind and has not emitted yet.
  var headPromoted: bool
  // A source that ended while it waited was removed without a request from downstream.
  var endedLeftEarly: bool
  // The head SubSinkInlet holds an element delivered without downstream demand.
  var headHeld: bool
  // The second source of FlattenMerge holds an element delivered without downstream demand, and that
  // element arrived before the one that the first source holds, if any.
  var tailHeld: bool
  var tailFirst: bool
  // FlattenMerge emitted a held element before one that had arrived earlier.
  var servedOutOfTurn: bool
  // Bug flag: a held element was emitted even though the head source failed before downstream pulled.
  var emittedAfterFail: bool
  var lastAction: Action

  action init: bool = all {
    concatOrderMode' = 0,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = 0,
    upstreamPulled' = false,
    upstreamClosed' = false,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = false,
    droppedBeforeExecution' = false,
    emittedCount' = 0,
    outOfOrderEmitCount' = 0,
    nullPushCount' = 0,
    pushWithoutDemandCount' = 0,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = false,
    headHeld' = false,
    tailHeld' = false,
    tailFirst' = false,
    servedOutOfTurn' = false,
    emittedAfterFail' = false,
    lastAction' = Init,
  }

  // Select FlattenConcat ordered mode before processing
  action selectConcatOrderMode: bool = all {
    concatOrderMode == 0,
    not(upstreamPulled),
    not(upstreamClosed),
    slotOccupancy(slot0, slot1) == 0,
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode' = 1,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = SelectConcatOrderMode,
  }

  // Downstream requests an element. A held element is emitted at once, in FlattenMerge the one that
  // arrived first (StreamOfStreams.scala:89-93, 118-121), whose source is then asked again.
  action downstreamPull: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamAvailable),
    val holds = headHeld or tailHeld
    val servesTail = tailHeld and (not(headHeld) or tailFirst)
    val fails = not(holds) and failureReached(slot0, slot1, true)
    val slots =
      if (holds) (slot0, slot1)
      else if (fails) (SLOT_EMPTY, SLOT_EMPTY)
      else releaseEnded(slot0, slot1, true)
    val active = slotOccupancy(slots._1, slots._2)
    val released = not(holds) and active < slotOccupancy(slot0, slot1)
    val done = not(holds) and not(fails) and released and shouldCompleteOnDrain(upstreamClosed, active)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = slots._1,
      slot1' = slots._2,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (not(fails) and (upstreamPulled or (not(upstreamClosed) and active < CAPACITY))),
      upstreamClosed' = (upstreamClosed or fails),
      downstreamAvailable' = (not(holds) and not(done or fails)),
      stageCompleted' = done,
      stageFailed' = fails,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = if (holds) (emittedCount + 1) else emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' =
        if (servesTail) requested0
        else if (headHeld) (concatOrderMode == 0 and canBeAsked(slots._1))
        else (requested0 or canBeAsked(slots._1)),
      requested1' = (servesTail or (requested1 and canBeAsked(slots._2))),
      headPromoted' = (not(holds) and active > 0 and (headPromoted or released)),
      endedLeftEarly' = endedLeftEarly,
      headHeld' = (headHeld and servesTail),
      tailHeld' = (tailHeld and not(servesTail)),
      tailFirst' = (tailHeld and not(servesTail)),
      servedOutOfTurn' = (servedOutOfTurn or (headHeld and tailHeld and tailFirst != servesTail)),
      emittedAfterFail' = emittedAfterFail,
      lastAction' = DownstreamPull,
    }
  }

  // StreamOfStreams.scala:107-111, 214-231 — enqueue SubSinkInlet into FIFO tail within capacity.
  // FlattenMerge asks the new source at once (:227). FlattenConcat asks it only when nothing waits
  // before it and downstream has requested (FlattenConcat.scala:253-258).
  action attachSubSinkSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    upstreamPulled,
    slotOccupancy(slot0, slot1) < CAPACITY,
    val nextS0 = if (slot0 == SLOT_EMPTY) SLOT_SUBSINK else slot0
    val nextS1 = if (slot0 == SLOT_EMPTY) slot1 else SLOT_SUBSINK
    val nextTotal = slotOccupancy(nextS0, nextS1)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (nextTotal < CAPACITY),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = (requested0 or (slot0 == SLOT_EMPTY and (concatOrderMode == 0 or downstreamAvailable))),
      requested1' = (requested1 or (slot0 != SLOT_EMPTY and concatOrderMode == 0)),
      headPromoted' = headPromoted,
      endedLeftEarly' = endedLeftEarly,
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = AttachSubSinkSource,
    }
  }

  // Perspective 1: StreamOfStreams.scala:207-212 — enqueue pending FutureSource into FIFO tail
  action addPendingFutureSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    upstreamPulled,
    slotOccupancy(slot0, slot1) < CAPACITY,
    val nextS0 = if (slot0 == SLOT_EMPTY) SLOT_PENDING_FUTURE else slot0
    val nextS1 = if (slot0 == SLOT_EMPTY) slot1 else SLOT_PENDING_FUTURE
    val nextTotal = slotOccupancy(nextS0, nextS1)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (nextTotal < CAPACITY),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = (requested0 or (slot0 == SLOT_EMPTY and (concatOrderMode == 0 or downstreamAvailable))),
      requested1' = (requested1 or (slot0 != SLOT_EMPTY and concatOrderMode == 0)),
      headPromoted' = headPromoted,
      endedLeftEarly' = endedLeftEarly,
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = AddPendingFutureSource,
    }
  }

  // StreamOfStreams.scala:188-196 & FlattenConcat.scala:57-68 —
  // PendingFuture completes with Success(null):
  // - Head slot0 pops and shifts slot1 -> slot0 (preserving F2 head order in Concat)
  // - In Merge mode (concatOrderMode == 0), tail slot1 PendingFuture can also complete independently
  action inflightFutureSuccessNullCompletesSlot: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(headHeld or tailHeld),
    (slot0 == SLOT_PENDING_FUTURE or (concatOrderMode == 0 and slot1 == SLOT_PENDING_FUTURE)),
    val clearHead = (slot0 == SLOT_PENDING_FUTURE)
    val activeBefore = slotOccupancy(slot0, slot1)
    val follower = if (clearHead) slot1 else slot0
    val fails = failureReached(follower, SLOT_EMPTY, downstreamAvailable)
    val slots = if (fails) (SLOT_EMPTY, SLOT_EMPTY) else releaseEnded(follower, SLOT_EMPTY, downstreamAvailable)
    val nextS0 = slots._1
    val nextS1 = slots._2
    val activeAfter = slotOccupancy(nextS0, nextS1)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = not(fails) and shouldCompleteOnDrain(upstreamClosed, activeAfter)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (not(fails) and (upstreamPulled or resumePull)),
      upstreamClosed' = (upstreamClosed or fails),
      downstreamAvailable' = (downstreamAvailable and not(done or fails)),
      stageCompleted' = done,
      stageFailed' = fails,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = canBeAsked(nextS0),
      requested1' = false,
      headPromoted' = (concatOrderMode == 1 and activeAfter > 0),
      endedLeftEarly' =
        (endedLeftEarly or (not(downstreamAvailable) and follower == SLOT_ENDED and nextS0 != SLOT_ENDED)),
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = InflightFutureSuccessNullCompletesSlot,
    }
  }

  // StreamOfStreams.scala:74-86, 217-224 & FlattenConcat.scala:57-70 —
  // emit element:
  // - In Concat mode (concatOrderMode == 1), strictly head slot0 (slot1 never overtakes slot0)
  // - In Merge mode (concatOrderMode == 0), if slot0 is pending Future and slot1 is ready SubSink,
  //   slot1 can emit immediately while slot0 remains pending
  // The source ends with this element, so the slot is freed. FlattenConcat then asks the next source
  // even without a request from downstream (FlattenConcat.scala:334-337).
  // Perspective 3: requires downstreamAvailable and clears it immediately so re-entry cannot double-push
  action emitFromActiveSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    downstreamAvailable,
    emittedCount < 3,
    canBeAsked(slot0),
    val emitSlot =
      if (concatOrderMode == 1) 0
      else if (slot0 == SLOT_PENDING_FUTURE and slot1 == SLOT_SUBSINK) 1
      else 0
    val activeBefore = slotOccupancy(slot0, slot1)
    val follower = if (emitSlot == 0) slot1 else slot0
    val slots = releaseEnded(follower, SLOT_EMPTY, false)
    val nextS0 = slots._1
    val nextS1 = slots._2
    val activeAfter = slotOccupancy(nextS0, nextS1)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = shouldCompleteOnDrain(upstreamClosed, activeAfter)
    val violatedOrder = (concatOrderMode == 1 and emitSlot != 0 and slot0 != SLOT_EMPTY)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (upstreamPulled or resumePull),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = false,
      stageCompleted' = done,
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount + 1,
      outOfOrderEmitCount' = if (violatedOrder) (outOfOrderEmitCount + 1) else outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = canBeAsked(nextS0),
      requested1' = false,
      headPromoted' = (concatOrderMode == 1 and activeAfter > 0),
      endedLeftEarly' = (endedLeftEarly or (follower == SLOT_ENDED and nextS0 != SLOT_ENDED)),
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = EmitFromActiveSource,
    }
  }

  // StreamOfStreams.scala:216-221 & FlattenConcat.scala:229-233 — a source emits and goes on.
  // FlattenMerge asks it again at once. FlattenConcat waits for the next request from downstream.
  action emitAndKeepSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    downstreamAvailable,
    emittedCount < 3,
    slot0 == SLOT_SUBSINK or (concatOrderMode == 0 and slot1 == SLOT_SUBSINK),
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = (requested0 and concatOrderMode == 0),
    requested1' = requested1,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = EmitAndKeepSource,
  }

  // FlattenConcat.scala:235, 286-291 — a source that waits behind the head ends. It keeps its slot.
  action waitingSourceEnds: bool = all {
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode == 1,
    canBeAsked(slot1),
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = SLOT_ENDED,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = WaitingSourceEnds,
  }

  // FlattenConcat.scala:235-241 — the failure of a waiting source is only recorded.
  action waitingSourceFails: bool = all {
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode == 1,
    canBeAsked(slot1),
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = SLOT_FAILED,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = WaitingSourceFails,
  }

  // StreamOfStreams.scala:113 & FlattenConcat.scala:80 — upstream finish completes only when queue empty
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val active = slotOccupancy(slot0, slot1)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = slot0,
      slot1' = slot1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = false,
      upstreamClosed' = true,
      downstreamAvailable' = (downstreamAvailable and not(shouldCompleteOnDrain(true, active))),
      stageCompleted' = shouldCompleteOnDrain(true, active),
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = requested0,
      requested1' = requested1,
      headPromoted' = headPromoted,
      endedLeftEarly' = endedLeftEarly,
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = OnUpstreamFinish,
    }
  }

  // Perspective 2a: normal failure (upstream/substream failure) cancels all active & queued sources
  action stopOrFailCancelsAllInflight: bool = all {
    not(stageCompleted),
    not(stageFailed),
    // The outer source fails, or the first source does. A waiting source cannot fail the stage
    // (FlattenConcat.scala:235-241), see waitingSourceFails.
    not(upstreamClosed) or canBeAsked(slot0),
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = 0,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = true,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = false,
    tailHeld' = false,
    tailFirst' = false,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = StopOrFailCancelsAllInflight,
  }

  // Perspective 2b: unexecuted Drop (downstream cancel / postStop while queued sources never executed)
  // StreamOfStreams.scala:248-259 — cancels every queued InflightSource & SubSinkInlet cleanly
  action dropQueuedInflightOnCancel: bool = all {
    not(stageCompleted),
    not(stageFailed),
    slotOccupancy(slot0, slot1) > 0,
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = 0,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = true,
    stageFailed' = false,
    droppedBeforeExecution' = true,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = false,
    tailHeld' = false,
    tailFirst' = false,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = DropQueuedInflightOnCancel,
  }

  // FlattenConcat.scala:226-233, GraphStage.scala:1722-1725 — head SubSinkInlet receives an element
  // while downstream has no demand and holds it in the inlet.
  action headHoldsElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamAvailable),
    requested0,
    canBeAsked(slot0),
    not(headHeld),
    emittedCount < 3,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = requested1,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = true,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = HeadHoldsElement,
  }

  // StreamOfStreams.scala:216-224 — the second source of FlattenMerge gets an element while downstream
  // has no demand. The source goes to the end of the queue.
  action tailHoldsElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamAvailable),
    concatOrderMode == 0,
    requested1,
    canBeAsked(slot1),
    not(tailHeld),
    emittedCount < 3,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = true,
    tailFirst' = not(headHeld),
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = TailHoldsElement,
  }

  // FlattenConcat.scala:235-241, GraphStage.scala:1722-1725 — head SubSinkInlet fails while holding
  // an element: the stage fails at once without emitting the held element.
  action headFailsWhileHoldingElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    headHeld,
    canBeAsked(slot0),
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = 0,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = true,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = false,
    tailHeld' = false,
    tailFirst' = false,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = HeadFailsWhileHoldingElement,
  }

  action idle: bool = all {
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = Idle,
  }

  action step: bool = any {
    selectConcatOrderMode,
    downstreamPull,
    attachSubSinkSource,
    addPendingFutureSource,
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
  }

  // --- Invariants (all derived from real FIFO slots & counters) ---
  val activeSourcesWithinCapacity =
    (slotOccupancy(slot0, slot1) + extraOverflowSlots) <= CAPACITY

  val concatPreservesHeadOrder =
    outOfOrderEmitCount == 0

  val noNullEmittedFromFutureSource =
    nullPushCount == 0

  val stopDrainsAllInflightSources =
    (stageCompleted or stageFailed or droppedBeforeExecution) implies (slotOccupancy(slot0, slot1) == 0)

  val noReentrantDoublePush =
    pushWithoutDemandCount == 0

  // The one source that FlattenConcat may ask is the head.
  val concatAsksOnlyTheHead =
    concatOrderMode == 1 implies not(requested1)

  // FlattenConcat asks for a request from downstream, or once for a source that became the head.
  val concatAsksOnRequestOrPromotion =
    (concatOrderMode == 1 and requested0) implies (downstreamAvailable or headPromoted)

  // A request from downstream always reaches a running source, so the stage cannot stall.
  val requestReachesTheHead =
    (downstreamAvailable and canBeAsked(slot0)) implies requested0

  val endedSourceWaitsOnlyWithoutRequest =
    (slot0 == SLOT_ENDED or slot0 == SLOT_FAILED) implies not(downstreamAvailable)

  val endedSourceLeavesOnRequest = not(endedLeftEarly)

  // FlattenConcat.scala:334-337 — also without a request from downstream.
  val promotedSourceIsAsked =
    (headPromoted and canBeAsked(slot0)) implies requested0

  // GraphStage.scala:1722-1725 — a held element is never emitted once its source failed.
  val noEmitAfterHeadFailure = not(emittedAfterFail)

  val headHeldConsistent =
    headHeld implies (canBeAsked(slot0) and not(downstreamAvailable))

  val tailHeldConsistent =
    tailHeld implies (concatOrderMode == 0 and canBeAsked(slot1) and not(downstreamAvailable) and not(requested1))

  // StreamOfStreams.scala:67, 89-93 — the queue of FlattenMerge is first in, first out.
  val mergeServesArrivalOrder = not(servedOutOfTurn)

  val invariant = and {
    activeSourcesWithinCapacity,
    concatPreservesHeadOrder,
    noNullEmittedFromFutureSource,
    stopDrainsAllInflightSources,
    noReentrantDoublePush,
    concatAsksOnlyTheHead,
    concatAsksOnRequestOrPromotion,
    requestReachesTheHead,
    endedSourceWaitsOnlyWithoutRequest,
    endedSourceLeavesOnRequest,
    promotedSourceIsAsked,
    noEmitAfterHeadFailure,
    headHeldConsistent,
    tailHeldConsistent,
    mergeServesArrivalOrder,
  }

  // --- Negative-control bug actions ---
  // Bug 1: attach source ignoring breadth/parallelism capacity
  action bugExceedCapacity: bool = all {
    slotOccupancy(slot0, slot1) == CAPACITY,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots + 1,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugExceedCapacity,
  }

  // Bug 2 (Perspective 1): FlattenConcat emits slot1 (SubSink) while slot0 (PendingFuture) is still pending
  action bugConcatEmitsOutOfOrder: bool = all {
    concatOrderMode == 1,
    slot0 == SLOT_PENDING_FUTURE,
    slot1 == SLOT_SUBSINK,
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount + 1,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugConcatEmitsOutOfOrder,
  }

  // Bug 3: push null on FutureSource Success(null) instead of completing slot
  action bugPushNullOnFutureNull: bool = all {
    slot0 == SLOT_PENDING_FUTURE,
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    slot0' = slot1,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount + 1,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = canBeAsked(slot1),
    requested1' = false,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugPushNullOnFutureNull,
  }

  // Bug 4 (Perspective 2 - Drop leak): unexecuted Drop leaves queued FutureSource uncancelled
  action bugStopLeaksInflight: bool = all {
    slotOccupancy(slot0, slot1) > 0,
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = true,
    stageFailed' = false,
    droppedBeforeExecution' = true,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugStopLeaksInflight,
  }

  // Bug 5 (Perspective 3 - Re-entry): callback pushes while downstreamAvailable == false
  action bugReentrantDoublePush: bool = all {
    not(downstreamAvailable),
    slotOccupancy(slot0, slot1) > 0,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount + 1,
    requested0' = requested0,
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugReentrantDoublePush,
  }

  // Bug 6: FlattenConcat asks its source again right after an element, like FlattenMerge
  action bugConcatReadsAhead: bool = all {
    concatOrderMode == 1,
    slot0 == SLOT_SUBSINK,
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = true,
    requested1' = requested1,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugConcatReadsAhead,
  }

  // Bug 7: FlattenConcat asks a source on arrival although another one is before it
  action bugConcatAsksWaitingSource: bool = all {
    concatOrderMode == 1,
    slot0 != SLOT_EMPTY,
    slot1 == SLOT_EMPTY,
    upstreamPulled,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = SLOT_SUBSINK,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = false,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = requested0,
    requested1' = true,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugConcatAsksWaitingSource,
  }

  // Bug 8: the head ends with its element, and a source that ended behind it leaves with it
  action bugConcatReleasesEndedSourceEarly: bool = all {
    concatOrderMode == 1,
    canBeAsked(slot0),
    slot1 == SLOT_ENDED,
    not(upstreamClosed),
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = true,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = true,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugConcatReleasesEndedSourceEarly,
  }

  // The failure of a waiting source ends the stage at once, as in FlattenMerge.
  action bugConcatFailsForWaitingSource: bool = all {
    concatOrderMode == 1,
    canBeAsked(slot0),
    canBeAsked(slot1),
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = true,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = true,
    headHeld' = headHeld,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugConcatFailsForWaitingSource,
  }

  // The next source becomes the first and is not asked before downstream requests.
  action bugConcatForgetsPromotedSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode == 1,
    canBeAsked(slot1),
    downstreamAvailable,
    emittedCount < 3,
    canBeAsked(slot0),
    val emitSlot =
      if (concatOrderMode == 1) 0
      else if (slot0 == SLOT_PENDING_FUTURE and slot1 == SLOT_SUBSINK) 1
      else 0
    val activeBefore = slotOccupancy(slot0, slot1)
    val follower = if (emitSlot == 0) slot1 else slot0
    val slots = releaseEnded(follower, SLOT_EMPTY, false)
    val nextS0 = slots._1
    val nextS1 = slots._2
    val activeAfter = slotOccupancy(nextS0, nextS1)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = shouldCompleteOnDrain(upstreamClosed, activeAfter)
    val violatedOrder = (concatOrderMode == 1 and emitSlot != 0 and slot0 != SLOT_EMPTY)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (upstreamPulled or resumePull),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = false,
      stageCompleted' = done,
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount + 1,
      outOfOrderEmitCount' = if (violatedOrder) (outOfOrderEmitCount + 1) else outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
      requested0' = false,
      requested1' = false,
      headPromoted' = (concatOrderMode == 1 and activeAfter > 0),
      endedLeftEarly' = (endedLeftEarly or (follower == SLOT_ENDED and nextS0 != SLOT_ENDED)),
      headHeld' = headHeld,
      tailHeld' = tailHeld,
      tailFirst' = tailFirst,
      servedOutOfTurn' = servedOutOfTurn,
      emittedAfterFail' = emittedAfterFail,
      lastAction' = BugConcatForgetsPromotedSource,
    }
  }

  // Bug: head fails while holding an element, yet the stage emits the held element instead of failing at once.
  action bugFailAfterEmittingHeldElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    headHeld,
    canBeAsked(slot0),
    concatOrderMode' = concatOrderMode,
    slot0' = SLOT_EMPTY,
    slot1' = SLOT_EMPTY,
    extraOverflowSlots' = 0,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = true,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = false,
    requested1' = false,
    headPromoted' = false,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = false,
    tailHeld' = false,
    tailFirst' = false,
    servedOutOfTurn' = servedOutOfTurn,
    emittedAfterFail' = true,
    lastAction' = BugFailAfterEmittingHeldElement,
  }

  // Bug: FlattenMerge looks for a held element from its first slot on, so a fast first source starves
  // the second one.
  action bugMergeServesTheFirstSlot: bool = all {
    headHeld,
    tailHeld,
    tailFirst,
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount + 1,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
    requested0' = canBeAsked(slot0),
    requested1' = requested1,
    headPromoted' = headPromoted,
    endedLeftEarly' = endedLeftEarly,
    headHeld' = false,
    tailHeld' = tailHeld,
    tailFirst' = tailFirst,
    servedOutOfTurn' = true,
    emittedAfterFail' = emittedAfterFail,
    lastAction' = BugMergeServesTheFirstSlot,
  }

  action mutantStep: bool = any { step, bugStopLeaksInflight }

  // --- Positive witness runs ---
  run flattenMergeBreadthAndDrainTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(onUpstreamFinish)
      .then(emitFromActiveSource)
      .then(downstreamPull)
      .then(emitFromActiveSource)
      .expect(and {
        invariant,
        isValidBreadth(2),
        not(isValidBreadth(0)),
        totalActiveSources(1, 0, 1) == 2,
        shouldResumePullAfterRemove(2, 2),
        shouldCompleteOnDrain(true, 0),
        stageCompleted,
        emittedCount == 2,
      })

  // Explicitly exercises F1 -> F2 -> F1 Success(null) (slot0 stays F2!) -> S3 attaches at slot1 -> F2 completes -> S3 emits
  run flattenConcatNullFutureAndOrderTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(addPendingFutureSource)
      .then(inflightFutureSuccessNullCompletesSlot)
      .then(attachSubSinkSource)
      .expect(and {
        invariant,
        slot0 == SLOT_PENDING_FUTURE,
        slot1 == SLOT_SUBSINK,
      })
      .then(inflightFutureSuccessNullCompletesSlot)
      .then(emitFromActiveSource)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        stageCompleted,
        emittedCount == 1,
        slotOccupancy(slot0, slot1) == 0,
      })

  run stopCancelsAllInflightTest =
    init
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(attachSubSinkSource)
      .then(stopOrFailCancelsAllInflight)
      .then(idle)
      .expect(and {
        invariant,
        stageFailed,
        slotOccupancy(slot0, slot1) == 0,
      })

  run dropQueuedInflightOnCancelTest =
    init
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(attachSubSinkSource)
      .then(dropQueuedInflightOnCancel)
      .then(idle)
      .expect(and {
        invariant,
        droppedBeforeExecution,
        stageCompleted,
        slotOccupancy(slot0, slot1) == 0,
      })

  // One source, then the next one: each is asked once for each request, and the second one as soon
  // as it becomes the head.
  run flattenConcatAsksOnRequestTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .expect(and { invariant, requested0, not(requested1) })
      .then(emitAndKeepSource)
      .expect(and { invariant, not(requested0), slot0 == SLOT_SUBSINK })
      .then(downstreamPull)
      .expect(requested0)
      .then(emitFromActiveSource)
      .expect(and { invariant, requested0, not(downstreamAvailable), slot1 == SLOT_EMPTY })

  run flattenMergeAsksAgainTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitAndKeepSource)
      .expect(and { invariant, requested0, requested1, not(downstreamAvailable) })

  // Both sources hold an element, and the one of the second source came first. Each request emits the
  // older element, and only the source that it came from is asked again.
  run flattenMergeEmitsInArrivalOrderTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitAndKeepSource)
      .then(tailHoldsElement)
      .then(headHoldsElement)
      .expect(and { invariant, headHeld, tailHeld, not(requested0), not(requested1) })
      .then(downstreamPull)
      .expect(and { invariant, headHeld, not(tailHeld), not(requested0), requested1, emittedCount == 2 })
      .then(downstreamPull)
      .expect(and { invariant, not(headHeld), requested0, requested1, emittedCount == 3 })

  // The end of a waiting source counts only when downstream requests again.
  run flattenConcatEndedWaitingSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(waitingSourceEnds)
      .then(onUpstreamFinish)
      .then(emitFromActiveSource)
      .expect(and { invariant, slot0 == SLOT_ENDED, not(stageCompleted) })
      .then(downstreamPull)
      .expect(and { invariant, stageCompleted, emittedCount == 1 })

  // A failure counts only when downstream requests again, also behind a source that ended.
  run flattenConcatFailedWaitingSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(waitingSourceFails)
      .then(emitFromActiveSource)
      .expect(and { invariant, slot0 == SLOT_FAILED, not(stageFailed) })
      .then(downstreamPull)
      .expect(and { invariant, stageFailed, emittedCount == 1 })

  // With the outer source closed and the first one ended, nothing can fail the stage.
  run flattenConcatCannotFailBehindEndedSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(waitingSourceEnds)
      .then(onUpstreamFinish)
      .then(emitFromActiveSource)
      .expect(and { invariant, slot0 == SLOT_ENDED, slot1 == SLOT_EMPTY, upstreamClosed, not(stageCompleted), not(stageFailed) })
      .then(stopOrFailCancelsAllInflight)
      .fail()

  // --- Negative-control runs ---
  run bugExceedCapacityTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(bugExceedCapacity)
      .expect(not(activeSourcesWithinCapacity) and not(invariant))

  run bugConcatEmitsOutOfOrderTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(addPendingFutureSource)
      .then(inflightFutureSuccessNullCompletesSlot)
      .then(attachSubSinkSource)
      .then(bugConcatEmitsOutOfOrder)
      .expect(not(concatPreservesHeadOrder) and not(invariant))

  run bugPushNullOnFutureNullTest =
    init
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(bugPushNullOnFutureNull)
      .expect(not(noNullEmittedFromFutureSource) and not(invariant))

  run bugStopLeaksInflightTest =
    init
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(bugStopLeaksInflight)
      .expect(not(stopDrainsAllInflightSources) and not(invariant))

  run bugReentrantDoublePushTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitFromActiveSource)
      .then(bugReentrantDoublePush)
      .expect(not(noReentrantDoublePush) and not(invariant))

  run bugConcatReadsAheadTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(bugConcatReadsAhead)
      .expect(not(concatAsksOnRequestOrPromotion) and not(invariant))

  run bugConcatAsksWaitingSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(bugConcatAsksWaitingSource)
      .expect(not(concatAsksOnlyTheHead) and not(invariant))

  run bugConcatReleasesEndedSourceEarlyTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(waitingSourceEnds)
      .then(bugConcatReleasesEndedSourceEarly)
      .expect(not(endedSourceLeavesOnRequest) and not(invariant))

  run bugConcatFailsForWaitingSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(bugConcatFailsForWaitingSource)
      .expect(not(endedSourceLeavesOnRequest) and not(invariant))

  run bugConcatForgetsPromotedSourceTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(bugConcatForgetsPromotedSource)
      .expect(not(promotedSourceIsAsked) and not(invariant))

  // Head source holds an element without downstream demand and fails: stage fails at once without emitting.
  run flattenConcatHeadFailsWhileHoldingElementTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitFromActiveSource)
      .then(headHoldsElement)
      .expect(and { invariant, headHeld, not(downstreamAvailable), emittedCount == 1 })
      .then(headFailsWhileHoldingElement)
      .expect(and { invariant, stageFailed, not(headHeld), emittedCount == 1, slotOccupancy(slot0, slot1) == 0 })

  run bugMergeServesTheFirstSlotTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitAndKeepSource)
      .then(tailHoldsElement)
      .then(headHoldsElement)
      .then(bugMergeServesTheFirstSlot)
      .expect(not(mergeServesArrivalOrder) and not(invariant))

  run bugFailAfterEmittingHeldElementTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(emitFromActiveSource)
      .then(headHoldsElement)
      .then(bugFailAfterEmittingHeldElement)
      .expect(not(noEmitAfterHeadFailure) and not(invariant))
}
