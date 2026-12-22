// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of rate-decoupling operators:
// Buffer (OverflowStrategy 5 modes), Batch (unit & heavy cost), Conflate (zero cost),
// and Expand/Extrapolate (Ops.scala:1245-1293 exact pull & completion semantics)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/OverflowStrategy.scala:34-98
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-1319
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2428-2615
module rate_buffer_ops {
  // Mode fixed at init: 0 = Buffer, 1 = Batch, 2 = Conflate (cost=0), 3 = Expand/Extrapolate
  var opMode: int
  // Overflow strategy (for Buffer): 0=DropHead, 1=DropTail, 2=DropBuffer, 3=Backpressure, 4=Fail
  var overflow: int
  // Stage phase: 0 = Running, 1 = Completed, 2 = Failed
  var phase: int
  // Buffer state (capacity = 2)
  var bufLen: int
  var outAvailable: bool
  var inPulled: bool
  var upstreamDone: bool
  // Batch/Conflate state (max = 2)
  var batchLeft: int
  var hasAgg: bool
  var hasPending: bool
  var pendingCost: int
  // Expand/Extrapolate state (Ops.scala:1254-1289)
  var expandIterRem: int
  var expanded: bool
  // Defect flags (only for actions whose violation isn't directly visible in post-state)
  var droppedPendingOnFlush: bool
  var directBypassViolated: bool

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2, 3))
    nondet ov = oneOf(Set(0, 1, 2, 3, 4))
    all {
      opMode' = mode,
      overflow' = ov,
      phase' = 0,
      bufLen' = 0,
      outAvailable' = false,
      inPulled' = true,
      upstreamDone' = false,
      batchLeft' = 2,
      hasAgg' = false,
      hasPending' = false,
      pendingCost' = 0,
      expandIterRem' = 0,
      expanded' = false,
      droppedPendingOnFlush' = false,
      directBypassViolated' = false,
    }

  // Ops.scala:1023-1033 — Buffer direct passthrough when out is already available.
  action bufPushDirect: bool = all {
    opMode == 0, phase == 0, inPulled, outAvailable, bufLen == 0,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = 0,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:961-1017 — Buffer enqueue with 5 OverflowStrategy modes (cap = 2).
  action bufEnqueue: bool = all {
    opMode == 0, phase == 0, inPulled, not(outAvailable),
    opMode' = opMode, overflow' = overflow,
    phase' = if (overflow == 4 and bufLen == 2) 2 else 0,
    bufLen' =
      if (bufLen < 2) bufLen + 1
      else if (overflow == 2) 1
      else if (overflow == 0 or overflow == 1) 2
      else bufLen,
    outAvailable' = false,
    inPulled' =
      if (overflow == 4 and bufLen == 2) false
      else if (overflow == 3 and bufLen + 1 >= 2) false
      else true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1036-1043 — Buffer downstream pull drains one element or marks outAvailable.
  action bufPull: bool = all {
    opMode == 0, phase == 0,
    opMode' = opMode, overflow' = overflow,
    phase' = if (upstreamDone and bufLen <= 1) 1 else 0,
    bufLen' = if (bufLen > 0) bufLen - 1 else 0,
    outAvailable' = if (bufLen == 0 and not(upstreamDone)) true else false,
    inPulled' = if (upstreamDone) false else true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1045-1047 — Buffer upstream completion completes only when buffer is empty.
  action bufUpstreamComplete: bool = all {
    opMode == 0, phase == 0, not(upstreamDone),
    opMode' = opMode, overflow' = overflow,
    phase' = if (bufLen == 0) 1 else 0,
    bufLen' = bufLen, outAvailable' = outAvailable, inPulled' = false,
    upstreamDone' = true, batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1109-1195 — Batch seeds or aggregates with cost in {1, 3}; pulls while pending == null (Ops.scala:1165).
  action batchPushAggregate: bool = all {
    opMode == 1, phase == 0, inPulled, not(hasPending),
    nondet cost = oneOf(Set(1, 3))
    all {
      (not(hasAgg) or batchLeft >= cost),
      opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
      outAvailable' = outAvailable,
      inPulled' = true,
      upstreamDone' = upstreamDone,
      batchLeft' = batchLeft - cost,
      hasAgg' = true, hasPending' = false, pendingCost' = 0,
      expandIterRem' = expandIterRem, expanded' = expanded,
      droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
    },
  }

  // Ops.scala:1160-1195 — Batch defers element (saving pendingCost) and backpressures when cost > left.
  action batchPushDeferPending: bool = all {
    opMode == 1, phase == 0, inPulled, hasAgg, not(hasPending),
    nondet cost = oneOf(Set(1, 3))
    all {
      cost > batchLeft,
      opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
      outAvailable' = outAvailable, inPulled' = false, upstreamDone' = upstreamDone,
      batchLeft' = batchLeft, hasAgg' = true, hasPending' = true, pendingCost' = cost,
      expandIterRem' = expandIterRem, expanded' = expanded,
      droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
    },
  }

  // Ops.scala:1079-1105 — Batch flushes agg on pull and reseeds with left = max - pendingCost.
  action batchPullFlush: bool = all {
    opMode == 1, phase == 0, hasAgg,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = if (hasPending) 2 - pendingCost else 2,
    hasAgg' = hasPending, hasPending' = false, pendingCost' = 0,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Flow.scala:2428-2431 — Conflate is Batch(1, cost=0): never defers to pending or backpressures.
  action conflatePush: bool = all {
    opMode == 2, phase == 0, inPulled,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = outAvailable, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = 1, hasAgg' = true, hasPending' = false, pendingCost' = 0,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Flow.scala:2428-2431 — Conflate emits aggregated value on downstream pull.
  action conflatePull: bool = all {
    opMode == 2, phase == 0, hasAgg,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = 1, hasAgg' = false, hasPending' = false, pendingCost' = 0,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1254-1261 — Expand receives upstream element, installs iterator of length 2, expanded = false.
  action expandPush: bool = all {
    opMode == 3, phase == 0, inPulled, not(upstreamDone),
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = outAvailable, inPulled' = false, upstreamDone' = false,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = 2, expanded' = false,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1274-1289 — First pull sets expanded=true and pulls upstream (or completes if upstream closed).
  action expandPullFromIter: bool = all {
    opMode == 3, phase == 0, expandIterRem > 0,
    opMode' = opMode, overflow' = overflow,
    phase' = if (not(expanded) and upstreamDone) 1 else 0,
    bufLen' = bufLen, outAvailable' = false,
    inPulled' = if (not(expanded) and not(upstreamDone)) true else inPulled,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem - 1,
    expanded' = true,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1266-1272 — Expand onUpstreamFinish waits ONLY if iterator.hasNext && !expanded; else completes immediately.
  action expandUpstreamComplete: bool = all {
    opMode == 3, phase == 0, not(upstreamDone),
    opMode' = opMode, overflow' = overflow,
    phase' = if (expandIterRem > 0 and not(expanded)) 0 else 1,
    bufLen' = bufLen, outAvailable' = outAvailable, inPulled' = false,
    upstreamDone' = true, batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  action idle: bool = all {
    phase != 0,
    opMode' = opMode, overflow' = overflow, phase' = phase, bufLen' = bufLen,
    outAvailable' = outAvailable, inPulled' = inPulled, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = droppedPendingOnFlush, directBypassViolated' = directBypassViolated,
  }

  action step = any {
    bufPushDirect,
    bufEnqueue,
    bufPull,
    bufUpstreamComplete,
    batchPushAggregate,
    batchPushDeferPending,
    batchPullFlush,
    conflatePush,
    conflatePull,
    expandPush,
    expandPullFromIter,
    expandUpstreamComplete,
    idle,
  }

  // --- Leaf invariants ---

  val bufferSizeNeverExceedsCap: bool =
    (opMode == 0) implies (bufLen >= 0 and bufLen <= 2)

  val bufferDirectPassthrough: bool = not(directBypassViolated)

  val bufferDrainsBeforeComplete: bool =
    (opMode == 0 and phase == 1) implies (bufLen == 0)

  val backpressureStopsPullWhenFull: bool =
    (opMode == 0 and overflow == 3 and bufLen == 2) implies not(inPulled)

  val batchPendingBackpressures: bool =
    (opMode == 1 and hasPending) implies not(inPulled)

  val batchPreservesPendingOnFlush: bool = not(droppedPendingOnFlush)

  val conflateNeverBackpressures: bool =
    (opMode == 2 and phase == 0) implies (inPulled and not(hasPending))

  val expandCompletesWhenExpandedAndUpstreamDone: bool =
    (opMode == 3 and upstreamDone and expanded) implies (phase == 1)

  val invariant = and {
    bufferSizeNeverExceedsCap,
    bufferDirectPassthrough,
    bufferDrainsBeforeComplete,
    backpressureStopsPullWhenFull,
    batchPendingBackpressures,
    batchPreservesPendingOnFlush,
    conflateNeverBackpressures,
    expandCompletesWhenExpandedAndUpstreamDone,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugBufferEnqueueWhenOutAvailable: bool = all {
    opMode == 0, outAvailable,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen + 1,
    outAvailable' = true, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = false, directBypassViolated' = true,
  }

  action bugBackpressurePullsWhenFull: bool = all {
    opMode == 0, overflow == 3, bufLen == 2,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = 2,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = false, directBypassViolated' = false,
  }

  action bugBufferCompleteDropsQueued: bool = all {
    opMode == 0, bufLen > 0,
    opMode' = opMode, overflow' = overflow, phase' = 1, bufLen' = bufLen,
    outAvailable' = false, inPulled' = false, upstreamDone' = true,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = false, directBypassViolated' = false,
  }

  action bugBatchDropsPendingOnFlush: bool = all {
    opMode == 1, hasPending,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
    expandIterRem' = expandIterRem, expanded' = expanded,
    droppedPendingOnFlush' = true, directBypassViolated' = false,
  }

  action bugExpandStaysRunningAfterExpandedComplete: bool = all {
    opMode == 3, expanded, expandIterRem > 0,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = false, upstreamDone' = true,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending, pendingCost' = pendingCost,
    expandIterRem' = expandIterRem, expanded' = true,
    droppedPendingOnFlush' = false, directBypassViolated' = false,
  }

  // --- Witness runs ---

  run bufferBackpressureAndDrainTest =
    all {
      opMode' = 0, overflow' = 3, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bufPull)
      .then(bufPushDirect)
      .then(bufEnqueue)
      .then(bufEnqueue)
      .expect(not(inPulled) and bufLen == 2 and invariant)
      .then(bufUpstreamComplete)
      .then(bufPull)
      .then(bufPull)
      .expect(phase == 1 and bufLen == 0 and invariant)

  run batchDeferAndReseedTest =
    all {
      opMode' = 1, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(batchPushAggregate)
      .then(batchPushDeferPending)
      .expect(hasPending and not(inPulled) and invariant)
      .then(batchPullFlush)
      .expect(hasAgg and not(hasPending) and invariant)

  run conflateZeroCostTest =
    all {
      opMode' = 2, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 1, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(conflatePush)
      .then(conflatePush)
      .then(conflatePush)
      .expect(inPulled and not(hasPending) and hasAgg and invariant)
      .then(conflatePull)
      .expect(not(hasAgg) and invariant)

  run expandPullAndCompleteTest =
    all {
      opMode' = 3, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(expandPush)
      .then(expandPullFromIter)
      .expect(expanded and inPulled and phase == 0 and invariant)
      .then(expandUpstreamComplete)
      .expect(phase == 1 and invariant)

  // Ops.scala:1266-1289 — upstream completing before the first pull leaves the stage waiting; the
  // pull then emits from the iterator and completes.
  run expandWaitsForPullBeforeCompleteTest =
    all {
      opMode' = 3, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(expandPush)
      .then(expandUpstreamComplete)
      .expect(phase == 0 and upstreamDone and not(expanded) and invariant)
      .then(expandPullFromIter)
      .expect(phase == 1 and expanded and invariant)

  // --- Negative-control runs ---

  run bugBufferEnqueueWhenOutAvailableTest =
    all {
      opMode' = 0, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = true, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBufferEnqueueWhenOutAvailable)
      .expect(not(bufferDirectPassthrough))

  run bugBackpressurePullsWhenFullTest =
    all {
      opMode' = 0, overflow' = 3, phase' = 0, bufLen' = 2,
      outAvailable' = false, inPulled' = false, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBackpressurePullsWhenFull)
      .expect(not(backpressureStopsPullWhenFull))

  run bugBufferCompleteDropsQueuedTest =
    all {
      opMode' = 0, overflow' = 0, phase' = 0, bufLen' = 1,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBufferCompleteDropsQueued)
      .expect(not(bufferDrainsBeforeComplete))

  run bugBatchDropsPendingOnFlushTest =
    all {
      opMode' = 1, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = false, upstreamDone' = false,
      batchLeft' = 0, hasAgg' = true, hasPending' = true, pendingCost' = 1,
      expandIterRem' = 0, expanded' = false,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBatchDropsPendingOnFlush)
      .expect(not(batchPreservesPendingOnFlush))

  run bugExpandStaysRunningAfterExpandedCompleteTest =
    all {
      opMode' = 3, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, pendingCost' = 0,
      expandIterRem' = 1, expanded' = true,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugExpandStaysRunningAfterExpandedComplete)
      .expect(not(expandCompletesWhenExpandedAndUpstreamDone))
}
