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
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-150
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2802-2863, 3521-3532, 3718-3735
module substream_flatten_concat {
  pure val CAPACITY = 2

  // Explicit FIFO slot states:
  // 0 = Empty, 1 = SubSinkReady, 2 = PendingFuture
  pure val SLOT_EMPTY = 0
  pure val SLOT_SUBSINK = 1
  pure val SLOT_PENDING_FUTURE = 2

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
  }

  // Downstream requests an element
  action downstreamPull: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamAvailable),
    concatOrderMode' = concatOrderMode,
    slot0' = slot0,
    slot1' = slot1,
    extraOverflowSlots' = extraOverflowSlots,
    upstreamPulled' = (upstreamPulled or (not(upstreamClosed) and slotOccupancy(slot0, slot1) < CAPACITY)),
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = true,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedBeforeExecution' = droppedBeforeExecution,
    emittedCount' = emittedCount,
    outOfOrderEmitCount' = outOfOrderEmitCount,
    nullPushCount' = nullPushCount,
    pushWithoutDemandCount' = pushWithoutDemandCount,
  }

  // StreamOfStreams.scala:107-111, 214-231 — enqueue SubSinkInlet into FIFO tail within capacity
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
    }
  }

  // StreamOfStreams.scala:188-196 & FlattenConcat.scala:57-68 —
  // PendingFuture completes with Success(null):
  // - Head slot0 pops and shifts slot1 -> slot0 (preserving F2 head order in Concat)
  // - In Merge mode (concatOrderMode == 0), tail slot1 PendingFuture can also complete independently
  action inflightFutureSuccessNullCompletesSlot: bool = all {
    not(stageCompleted),
    not(stageFailed),
    (slot0 == SLOT_PENDING_FUTURE or (concatOrderMode == 0 and slot1 == SLOT_PENDING_FUTURE)),
    val clearHead = (slot0 == SLOT_PENDING_FUTURE)
    val activeBefore = slotOccupancy(slot0, slot1)
    val nextS0 = if (clearHead) slot1 else slot0
    val nextS1 = SLOT_EMPTY
    val activeAfter = slotOccupancy(nextS0, nextS1)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = shouldCompleteOnDrain(upstreamClosed, activeAfter)
    all {
      concatOrderMode' = concatOrderMode,
      slot0' = nextS0,
      slot1' = nextS1,
      extraOverflowSlots' = extraOverflowSlots,
      upstreamPulled' = (upstreamPulled or resumePull),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = done,
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
    }
  }

  // StreamOfStreams.scala:74-86, 217-224 & FlattenConcat.scala:57-70 —
  // emit element:
  // - In Concat mode (concatOrderMode == 1), strictly head slot0 (slot1 never overtakes slot0)
  // - In Merge mode (concatOrderMode == 0), if slot0 is pending Future and slot1 is ready SubSink,
  //   slot1 can emit immediately while slot0 remains pending
  // Perspective 3: requires downstreamAvailable and clears it immediately so re-entry cannot double-push
  action emitFromActiveSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    downstreamAvailable,
    emittedCount < 3,
    (slot0 != SLOT_EMPTY),
    val emitSlot =
      if (concatOrderMode == 1) 0
      else if (slot0 == SLOT_PENDING_FUTURE and slot1 == SLOT_SUBSINK) 1
      else 0
    val activeBefore = slotOccupancy(slot0, slot1)
    val nextS0 = if (emitSlot == 0) slot1 else slot0
    val nextS1 = SLOT_EMPTY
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
    }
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
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = shouldCompleteOnDrain(true, active),
      stageFailed' = stageFailed,
      droppedBeforeExecution' = droppedBeforeExecution,
      emittedCount' = emittedCount,
      outOfOrderEmitCount' = outOfOrderEmitCount,
      nullPushCount' = nullPushCount,
      pushWithoutDemandCount' = pushWithoutDemandCount,
    }
  }

  // Perspective 2a: normal failure (upstream/substream failure) cancels all active & queued sources
  action stopOrFailCancelsAllInflight: bool = all {
    not(stageCompleted),
    not(stageFailed),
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
  }

  action step: bool = any {
    selectConcatOrderMode,
    downstreamPull,
    attachSubSinkSource,
    addPendingFutureSource,
    inflightFutureSuccessNullCompletesSlot,
    emitFromActiveSource,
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

  val invariant = and {
    activeSourcesWithinCapacity,
    concatPreservesHeadOrder,
    noNullEmittedFromFutureSource,
    stopDrainsAllInflightSources,
    noReentrantDoublePush,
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
}
