// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of AsyncCallback and MapAsync / MapAsyncUnordered /
// MapAsyncPartitioned / FoldAsync / ScanAsync / Sink.foreachAsync
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1433-1530
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:468-756,1321-1635
//   - stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:72-315
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-375
//
// AsyncCallbackPhase maps PreStart, Running and Stopped to cbPhase 0, 1 and 2.
module async_callback_map {
  pure val MAX_PARALLELISM = 2
  pure val MAX_PRESTART = 2

  // Ops.scala:1357 — parallelism configuration domain rule
  pure def isValidParallelism(p: int): bool = p >= 1

  // AsyncCallback lifecycle: 0 = PreStart, 1 = Initialized, 2 = Stopped
  var cbPhase: int
  var preStartQueued: int
  var preStartDelivered: int
  var runningDelivered: int
  var handlerCalledAfterStop: bool
  var runningDeliveredBeforePreStart: bool
  var detachedFeedbackCount: int

  // Operator mode: 0 = OrderedMap, 1 = UnorderedMap, 2 = ScanAsync, 3 = FoldAsync
  var opMode: int
  // Per-slot tracking: headPart / secondPart in {-1 (empty), 0, 1}
  var inFlight: int
  var headPart: int
  var secondPart: int
  var headSeq: int
  var secondSeq: int
  var nextSeq: int
  var lastOrderedEmittedSeq: int
  var headReady: bool
  var secondReady: bool
  var samePartConcurrent: bool
  var emittedOutOfOrder: bool
  var deciderEvaluationsForHead: int
  var stageFailed: bool
  var scanZeroEmitted: bool
  var scanElemBeforeZero: bool
  var foldFinalEmitted: bool
  var upstreamDone: bool

  def partBusy(p: int): bool = (headPart == p) or (secondPart == p)

  action init: bool = all {
    cbPhase' = 0,
    preStartQueued' = 0,
    preStartDelivered' = 0,
    runningDelivered' = 0,
    handlerCalledAfterStop' = false,
    runningDeliveredBeforePreStart' = false,
    detachedFeedbackCount' = 0,
    opMode' = 0,
    inFlight' = 0,
    headPart' = -1,
    secondPart' = -1,
    headSeq' = 0,
    secondSeq' = 0,
    nextSeq' = 1,
    lastOrderedEmittedSeq' = 0,
    headReady' = false,
    secondReady' = false,
    samePartConcurrent' = false,
    emittedOutOfOrder' = false,
    deciderEvaluationsForHead' = 0,
    stageFailed' = false,
    scanZeroEmitted' = false,
    scanElemBeforeZero' = false,
    foldFinalEmitted' = false,
    upstreamDone' = false,
  }

  // Select operator mode before any element is pushed
  action selectUnorderedMode: bool = all {
    opMode == 0,
    inFlight == 0,
    nextSeq == 1,
    not(stageFailed),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = 1,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action selectScanMode: bool = all {
    opMode == 0,
    inFlight == 0,
    nextSeq == 1,
    not(stageFailed),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = 2,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1462-1530 — invoke before onStart queues event
  action cbInvokePreStart: bool = all {
    cbPhase == 0,
    preStartQueued < MAX_PRESTART,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued + 1,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1467-1478 — onStart flushes queued events before entering Initialized
  action cbOnStartFlush: bool = all {
    cbPhase == 0,
    cbPhase' = 1,
    preStartQueued' = 0,
    preStartDelivered' = preStartDelivered + preStartQueued,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1507 — invoke while Initialized delivers after preStart events
  action cbInvokeRunning: bool = all {
    cbPhase == 1,
    runningDelivered < 3,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = (runningDeliveredBeforePreStart or (preStartQueued > 0)),
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1483-1506 — stop callback; subsequent invokeWithFeedback yields StreamDetachedException
  action cbStop: bool = all {
    cbPhase != 2,
    cbPhase' = 2,
    preStartQueued' = 0,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action cbInvokeAfterStopFeedback: bool = all {
    cbPhase == 2,
    detachedFeedbackCount < 3,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount + 1,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1415-1475, MapAsyncPartitioned.scala:157-172 — push records slot partition & seq
  action mapPushPartition0: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight < MAX_PARALLELISM,
    not(partBusy(0)),
    nextSeq < 6,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight + 1,
    headPart' = if (inFlight == 0) 0 else headPart,
    secondPart' = if (inFlight == 1) 0 else secondPart,
    headSeq' = if (inFlight == 0) nextSeq else headSeq,
    secondSeq' = if (inFlight == 1) nextSeq else secondSeq,
    nextSeq' = nextSeq + 1,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = (samePartConcurrent or partBusy(0)),
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action mapPushPartition1: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight < MAX_PARALLELISM,
    not(partBusy(1)),
    nextSeq < 6,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight + 1,
    headPart' = if (inFlight == 0) 1 else headPart,
    secondPart' = if (inFlight == 1) 1 else secondPart,
    headSeq' = if (inFlight == 0) nextSeq else headSeq,
    secondSeq' = if (inFlight == 1) nextSeq else secondSeq,
    nextSeq' = nextSeq + 1,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = (samePartConcurrent or partBusy(1)),
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Second slot completes before head slot
  action completeSecondSlot: bool = all {
    not(stageFailed),
    inFlight == 2,
    not(secondReady),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = true,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Head slot completes normally
  action completeHeadSlot: bool = all {
    not(stageFailed),
    inFlight >= 1,
    not(headReady),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = true,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ordered emit pops head slot, releases ONLY head's partition, shifts second -> head,
  // and enforces ScanAsync zero-first rule when opMode == 2.
  action emitHeadOrdered: bool = all {
    not(stageFailed),
    opMode != 1,
    (opMode != 2) or scanZeroEmitted,
    inFlight >= 1,
    headReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight - 1,
    headPart' = if (inFlight == 2) secondPart else -1,
    secondPart' = -1,
    headSeq' = if (inFlight == 2) secondSeq else 0,
    secondSeq' = 0,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = headSeq,
    headReady' = if (inFlight == 2) secondReady else false,
    secondReady' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = (emittedOutOfOrder or (headSeq <= lastOrderedEmittedSeq)),
    deciderEvaluationsForHead' = 0,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = (scanElemBeforeZero or (opMode == 2 and not(scanZeroEmitted))),
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1503-1620 — Unordered emit (only in opMode == 1) pops second slot and releases ONLY secondPart
  action emitUnordered: bool = all {
    not(stageFailed),
    opMode == 1,
    inFlight == 2,
    secondReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight - 1,
    headPart' = headPart,
    secondPart' = -1,
    headSeq' = headSeq,
    secondSeq' = 0,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1503-1620 — Unordered emit of head slot (opMode == 1), without ordered-sequence check
  action emitHeadUnordered: bool = all {
    not(stageFailed),
    opMode == 1,
    inFlight >= 1,
    headReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight - 1,
    headPart' = if (inFlight == 2) secondPart else -1,
    secondPart' = -1,
    headSeq' = if (inFlight == 2) secondSeq else 0,
    secondSeq' = 0,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = if (inFlight == 2) secondReady else false,
    secondReady' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 0,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1329-1337,1403-1408 — Fail-fast on Stop with single cached decider evaluation
  action failSlotStop: bool = all {
    not(stageFailed),
    inFlight >= 1,
    deciderEvaluationsForHead == 0,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 1,
    stageFailed' = true,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:468-589 — ScanAsync emits zero BEFORE any element is emitted
  action emitScanZero: bool = all {
    not(stageFailed),
    opMode == 2,
    not(scanZeroEmitted),
    lastOrderedEmittedSeq == 0,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = true,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:660-756 — FoldAsync emits final only after upstreamDone and inFlight == 0
  action completeUpstreamAndFold: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight == 0,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = true,
    upstreamDone' = true,
  }

  action idle: bool = all {
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action step: bool = any {
    selectUnorderedMode,
    selectScanMode,
    cbInvokePreStart,
    cbOnStartFlush,
    cbInvokeRunning,
    cbStop,
    cbInvokeAfterStopFeedback,
    mapPushPartition0,
    mapPushPartition1,
    completeSecondSlot,
    completeHeadSlot,
    emitHeadOrdered,
    emitUnordered,
    emitHeadUnordered,
    failSlotStop,
    emitScanZero,
    completeUpstreamAndFold,
    idle,
  }

  // --- Invariants ---
  val preStartDeliveredBeforeRunning = not(runningDeliveredBeforePreStart)
  val noHandlerAfterStop = not(handlerCalledAfterStop)
  val inFlightLeqParallelism = inFlight >= 0 and inFlight <= MAX_PARALLELISM
  val orderedOutputPreservesSeq = not(emittedOutOfOrder)
  val partitionExclusivity = not(samePartConcurrent) and ((inFlight == 2) implies (headPart != secondPart))
  val deciderCalledAtMostOncePerSlot = deciderEvaluationsForHead <= 1
  val scanZeroBeforeElems = not(scanElemBeforeZero) and ((opMode == 2 and lastOrderedEmittedSeq > 0) implies scanZeroEmitted)
  val foldEmitsOnlyWhenDrained = foldFinalEmitted implies (upstreamDone and inFlight == 0)

  val invariant = and {
    preStartDeliveredBeforeRunning,
    noHandlerAfterStop,
    inFlightLeqParallelism,
    orderedOutputPreservesSeq,
    partitionExclusivity,
    deciderCalledAtMostOncePerSlot,
    scanZeroBeforeElems,
    foldEmitsOnlyWhenDrained,
  }

  // --- Negative-control bug actions (not in step) ---
  action bugSkipPreStartFlushOrder: bool = all {
    cbPhase == 0,
    preStartQueued > 0,
    cbPhase' = 1,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = preStartQueued > 0,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugInvokeAfterStop: bool = all {
    cbPhase == 2,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = (cbPhase == 2),
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugExceedParallelism: bool = all {
    inFlight == MAX_PARALLELISM,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight + 1,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ordered mode erroneously emits secondSeq before headSeq -> derived from sequence check
  action bugEmitOutOfOrder: bool = all {
    opMode == 0,
    inFlight == 2,
    not(headReady),
    secondReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight - 1,
    headPart' = headPart,
    secondPart' = -1,
    headSeq' = headSeq,
    secondSeq' = 0,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = secondSeq,
    headReady' = headReady,
    secondReady' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = (emittedOutOfOrder or (secondSeq > headSeq)),
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Push into partition 0 while partition 0 is already occupied
  action bugStartSamePartitionConcurrently: bool = all {
    inFlight == 1,
    partBusy(0),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight + 1,
    headPart' = headPart,
    secondPart' = 0,
    headSeq' = headSeq,
    secondSeq' = nextSeq,
    nextSeq' = nextSeq + 1,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = partBusy(0),
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugCallDeciderTwice: bool = all {
    deciderEvaluationsForHead == 1,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 2,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugScanEmitBeforeZero: bool = all {
    opMode == 2,
    not(scanZeroEmitted),
    inFlight >= 1,
    headReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight - 1,
    headPart' = -1,
    secondPart' = -1,
    headSeq' = 0,
    secondSeq' = 0,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = headSeq,
    headReady' = false,
    secondReady' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = not(scanZeroEmitted),
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugFoldEmitWhileInFlight: bool = all {
    inFlight >= 1,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    opMode' = opMode,
    inFlight' = inFlight,
    headPart' = headPart,
    secondPart' = secondPart,
    headSeq' = headSeq,
    secondSeq' = secondSeq,
    nextSeq' = nextSeq,
    lastOrderedEmittedSeq' = lastOrderedEmittedSeq,
    headReady' = headReady,
    secondReady' = secondReady,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    scanElemBeforeZero' = scanElemBeforeZero,
    foldFinalEmitted' = true,
    upstreamDone' = upstreamDone,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  run asyncCallbackOrderAndStopTest =
    init
      .then(cbInvokePreStart)
      .then(cbOnStartFlush)
      .then(cbInvokeRunning)
      .then(cbStop)
      .then(cbInvokeAfterStopFeedback)
      .expect(and {
        invariant,
        preStartDelivered == 1,
        runningDelivered == 1,
        detachedFeedbackCount == 1,
      })

  run mapAsyncOrderedAndReversePartitionTest =
    init
      .then(mapPushPartition1)
      .then(mapPushPartition0)
      .then(completeSecondSlot)
      .then(completeHeadSlot)
      .then(emitHeadOrdered)
      .then(emitHeadOrdered)
      .then(completeUpstreamAndFold)
      .expect(and {
        invariant,
        inFlight == 0,
        lastOrderedEmittedSeq == 2,
        foldFinalEmitted,
      })

  run scanAsyncZeroBeforeElemsTest =
    init
      .then(selectScanMode)
      .then(emitScanZero)
      .then(mapPushPartition0)
      .then(completeHeadSlot)
      .then(emitHeadOrdered)
      .expect(and {
        invariant,
        scanZeroEmitted,
        lastOrderedEmittedSeq == 1,
      })

  run mapAsyncUnorderedAndFailFastTest =
    init
      .then(selectUnorderedMode)
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(completeSecondSlot)
      .then(emitUnordered)
      .then(completeHeadSlot)
      .then(emitHeadUnordered)
      .then(mapPushPartition0)
      .then(failSlotStop)
      .expect(and {
        invariant,
        isValidParallelism(MAX_PARALLELISM),
        not(isValidParallelism(0)),
        stageFailed,
        deciderEvaluationsForHead == 1,
      })

  // --- Negative-control runs ---
  run bugSkipPreStartFlushOrderTest =
    init
      .then(cbInvokePreStart)
      .then(bugSkipPreStartFlushOrder)
      .expect(not(preStartDeliveredBeforeRunning) and not(invariant))

  run bugInvokeAfterStopTest =
    init
      .then(cbStop)
      .then(bugInvokeAfterStop)
      .expect(not(noHandlerAfterStop) and not(invariant))

  run bugExceedParallelismTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(bugExceedParallelism)
      .expect(not(inFlightLeqParallelism) and not(invariant))

  run bugEmitOutOfOrderTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(completeSecondSlot)
      .then(bugEmitOutOfOrder)
      .expect(not(orderedOutputPreservesSeq) and not(invariant))

  run bugStartSamePartitionConcurrentlyTest =
    init
      .then(mapPushPartition0)
      .then(bugStartSamePartitionConcurrently)
      .expect(not(partitionExclusivity) and not(invariant))

  run bugCallDeciderTwiceTest =
    init
      .then(mapPushPartition0)
      .then(failSlotStop)
      .then(bugCallDeciderTwice)
      .expect(not(deciderCalledAtMostOncePerSlot) and not(invariant))

  run bugScanEmitBeforeZeroTest =
    init
      .then(selectScanMode)
      .then(mapPushPartition0)
      .then(completeHeadSlot)
      .then(bugScanEmitBeforeZero)
      .expect(not(scanZeroBeforeElems) and not(invariant))

  run bugFoldEmitWhileInFlightTest =
    init
      .then(mapPushPartition0)
      .then(bugFoldEmitWhileInFlight)
      .expect(not(foldEmitsOnlyWhenDrained) and not(invariant))
}
