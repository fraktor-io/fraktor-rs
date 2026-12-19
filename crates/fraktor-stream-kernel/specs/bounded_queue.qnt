// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Source.queue (BoundedSourceQueue and the
// backpressured QueueSource with watchCompletion)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:29-183
//   - stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:42-237
//   - stream/src/main/scala/org/apache/pekko/stream/QueueOfferResult.scala
//
// BoundedSourceQueue with capacity 2; QueueSource with maxBuffer = 1 and
// maxConcurrentOffers = 1 in Backpressure or Fail overflow mode.
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: an offer that finds the stage parked (NeedsActivation) clears
//       it and schedules the async callback; offers to QueueSource wait in the
//       callback inbox before the stage processes them.
//   (2) Drop: when the stage stops, BoundedSourceQueue drops its queued elements
//       only on failure/cancel, and QueueSource resolves every offer still in the
//       inbox (StreamDetachedException) instead of leaving it unresolved.
//   (3) re-entry: an offer issued from inside an offer-result callback goes to
//       the inbox; the stage never processes two offers nested.
module bounded_queue {
  pure val BCAP = 2
  pure val BOUND = 3

  // bState: 0 = Running, 1 = NeedsActivation, 2 = Done(QueueClosed), 3 = Done(Failure)
  // qMode:  0 = Backpressure, 1 = Fail
  // qDone:  0 = running, 1 = completed (complete or downstream cancel), 2 = failed
  // qWatch: 0 = pending, 1 = Done, 2 = Failure
  type State = {
    bState: int, bQueued: int, bDemand: bool, bActivation: bool, bStopped: bool, bCancelled: bool,
    bEnqueued: int, bDelivered: int, bDiscarded: int, bDropped: int,
    bDoneSets: int, bErrors: int,
    qMode: int, qBuf: int, qPend: int, qInbox: int, qDemand: bool,
    qTerminating: bool, qDone: int, qWatch: int, qDelivered: int,
    qDepth: int, qRejected: int, qOffered: int, qResolved: int, qDroppedRes: int,
  }

  var st: State

  pure val initial: State = {
    bState: 0, bQueued: 0, bDemand: false, bActivation: false, bStopped: false, bCancelled: false,
    bEnqueued: 0, bDelivered: 0, bDiscarded: 0, bDropped: 0, bDoneSets: 0, bErrors: 0,
    qMode: 0, qBuf: 0, qPend: 0, qInbox: 0, qDemand: false,
    qTerminating: false, qDone: 0, qWatch: 0, qDelivered: 0, qDepth: 0, qRejected: 0,
    qOffered: 0, qResolved: 0, qDroppedRes: 0,
  }

  // BoundedSourceQueue.scala:43, QueueSource.scala:49 — construction checks.
  pure def validBoundedBufferSize(bufferSize: int): bool = bufferSize > 0
  pure def validMaxConcurrentOffers(maxConcurrentOffers: int): bool = maxConcurrentOffers > 0

  action init: bool = st' = initial

  // ===== BoundedSourceQueue =====
  // BoundedSourceQueue.scala:117-129 — offer adds while capacity remains; an
  // offer that finds NeedsActivation clears it and schedules the callback.
  action boundedOffer: bool = all {
    st.bState <= 1, st.bQueued < BCAP, st.bEnqueued < BOUND,
    st' = { ...st, bQueued: st.bQueued + 1, bEnqueued: st.bEnqueued + 1,
            bState: 0, bActivation: st.bActivation or st.bState == 1 },
  }

  // BoundedSourceQueue.scala:128-130 — a full queue answers Dropped; a done
  // queue answers its stored result.
  action boundedOfferRejected: bool = all {
    st.bState >= 2 or st.bQueued == BCAP, st.bDropped < BOUND,
    st' = { ...st, bDropped: st.bDropped + 1 },
  }

  action boundedDownstreamPull: bool = all {
    not(st.bStopped), not(st.bDemand),
    st' = { ...st, bDemand: true },
  }

  // BoundedSourceQueue.scala:86-109 — run() pushes the next element (also
  // after QueueClosed, which drains the queue before completing).
  action boundedEmit: bool = all {
    not(st.bStopped), st.bDemand, st.bQueued > 0, st.bState == 0 or st.bState == 2,
    st' = { ...st, bQueued: st.bQueued - 1, bDelivered: st.bDelivered + 1, bDemand: false },
  }

  // BoundedSourceQueue.scala:89-98 — an empty queue under demand parks the stage.
  action boundedPark: bool = all {
    not(st.bStopped), st.bDemand, st.bQueued == 0, st.bState == 0,
    st' = { ...st, bState: 1 },
  }

  // BoundedSourceQueue.scala:57-60 — the scheduled callback runs (a no-op once
  // the stage has stopped: the callback is dropped).
  action boundedActivate: bool = all {
    st.bActivation,
    st' = { ...st, bActivation: false },
  }

  // BoundedSourceQueue.scala:133-147, :153-160 — complete/fail win setDone once
  // and schedule the callback.
  action boundedSetDone(result: int): bool =
    st' = { ...st, bState: result, bDoneSets: st.bDoneSets + 1, bActivation: true }

  action boundedComplete: bool = all {
    st.bState <= 1, not(st.bStopped),
    boundedSetDone(2),
  }

  action boundedFail: bool = all {
    st.bState <= 1, not(st.bStopped),
    boundedSetDone(3),
  }

  // BoundedSourceQueue.scala:134-135, :143-144 — a second complete/fail throws.
  action boundedCompleteTwice: bool = all {
    st.bState >= 2, st.bErrors < 2,
    st' = { ...st, bErrors: st.bErrors + 1 },
  }

  // BoundedSourceQueue.scala:103-105 — QueueClosed with an empty queue completes.
  action boundedCompleteStage: bool = all {
    not(st.bStopped), st.bState == 2, st.bQueued == 0,
    st' = { ...st, bStopped: true },
  }

  // BoundedSourceQueue.scala:111, :69-74 — a failed queue fails the stage;
  // postStop drops the queued elements.
  action boundedStopOnFailure: bool = all {
    not(st.bStopped), st.bState == 3,
    st' = { ...st, bStopped: true, bDiscarded: st.bDiscarded + st.bQueued, bQueued: 0 },
  }

  // BoundedSourceQueue.scala:64-67, :69-74 — downstream cancel sets the Failure
  // result if none is set yet; postStop drops the queued elements.
  action boundedDownstreamCancel: bool = all {
    not(st.bStopped),
    st' = { ...st, bStopped: true, bCancelled: true,
            bState: if (st.bState <= 1) 3 else st.bState,
            bDoneSets: if (st.bState <= 1) st.bDoneSets + 1 else st.bDoneSets,
            bDiscarded: st.bDiscarded + st.bQueued, bQueued: 0 },
  }

  // ===== QueueSource =====
  // QueueSource.scala:107-112, :157-166 — select the Fail overflow strategy.
  action queueSelectFailMode: bool = all {
    st.qMode == 0, st.qDone == 0, st.qBuf == 0, st.qPend == 0, st.qInbox == 0, st.qDelivered == 0,
    st' = { ...st, qMode: 1 },
  }

  // QueueSource.scala:219-228 — offer goes through invokeWithFeedback.
  action queueOffer: bool = all {
    st.qDone == 0, st.qInbox < 2, st.qOffered < BOUND + 1,
    st' = { ...st, qInbox: st.qInbox + 1, qOffered: st.qOffered + 1 },
  }

  // QueueSource.scala:76-125, :127-134 — the stage processes one offer. A
  // terminating stage answers Dropped (:128-129); a buffered offer answers
  // Enqueued; a waiting one stays pending; a rejected or overflowing one answers
  // its failure, and the Fail overflow detaches the offers still in the inbox.
  pure def processOffer(s: State): State =
    if (s.qTerminating) { ...s, qResolved: s.qResolved + 1, qDroppedRes: s.qDroppedRes + 1 }
    else if (s.qBuf == 0)
      (if (s.qDemand) { ...s, qDelivered: s.qDelivered + 1, qDemand: false, qResolved: s.qResolved + 1 }
       else { ...s, qBuf: 1, qResolved: s.qResolved + 1 })
    else if (s.qMode == 0)
      (if (s.qPend == 0) { ...s, qPend: 1 }
       else { ...s, qRejected: s.qRejected + 1, qResolved: s.qResolved + 1 })
    else { ...s, qDone: 2, qWatch: 2, qInbox: 0, qResolved: s.qResolved + 1 + s.qInbox }

  action queueProcessOffer: bool = all {
    st.qDone == 0, st.qInbox > 0, st.qDepth == 0,
    st' = processOffer({ ...st, qInbox: st.qInbox - 1, qDepth: 1 }),
  }

  action queueEndProcess: bool = all {
    st.qDepth == 1,
    st' = { ...st, qDepth: 0 },
  }

  // QueueSource.scala:223-227 — an offer made from inside a result callback is
  // a new async invocation, queued after the current one.
  action queueReentrantOffer: bool = all {
    st.qDepth == 1, st.qDone == 0, st.qInbox < 2, st.qOffered < BOUND + 1,
    st' = { ...st, qInbox: st.qInbox + 1, qOffered: st.qOffered + 1 },
  }

  // QueueSource.scala:197-216 — onPull pushes the buffered element, admits a
  // pending offer, and completes a terminating stage once drained.
  action queueDownstreamPull: bool = all {
    st.qDone == 0, st.qDepth == 0, not(st.qDemand), st.qDelivered < BOUND,
    st' = if (st.qBuf == 0) { ...st, qDemand: true }
          else if (st.qPend > 0) { ...st, qDelivered: st.qDelivered + 1, qPend: 0, qResolved: st.qResolved + 1 }
          else if (st.qTerminating)
            { ...st, qDelivered: st.qDelivered + 1, qBuf: 0, qDone: 1, qWatch: 1,
              qInbox: 0, qResolved: st.qResolved + st.qInbox }
          else { ...st, qDelivered: st.qDelivered + 1, qBuf: 0 },
  }

  // QueueSource.scala:177-182, :229 — Completion is an async input queued after
  // the earlier offers; it waits until buffer and pending drain.
  action queueComplete: bool = all {
    st.qDone == 0, st.qDepth == 0, not(st.qTerminating), st.qInbox == 0,
    st' = if (st.qBuf > 0 or st.qPend > 0) { ...st, qTerminating: true }
          else { ...st, qDone: 1, qWatch: 1 },
  }

  // QueueSource.scala:184-186, :71-74 — fail fails the stage; offers still in the
  // inbox fail with StreamDetachedException. A pending offer is left as it is
  // (the original does not answer pendingOffers on fail).
  action queueFail: bool = all {
    st.qDone == 0, st.qDepth == 0,
    st' = { ...st, qDone: 2, qWatch: 2, qInbox: 0, qResolved: st.qResolved + st.qInbox },
  }

  // QueueSource.scala:191-195 — downstream cancel answers pending offers with
  // QueueClosed and completes watchCompletion.
  action queueDownstreamCancel: bool = all {
    st.qDone == 0, st.qDepth == 0,
    st' = { ...st, qDone: 1, qWatch: 1, qPend: 0, qBuf: 0, qInbox: 0,
            qResolved: st.qResolved + st.qPend + st.qInbox },
  }

  // QueueSource.scala:71-74 — an abrupt stop (materializer shutdown) fails
  // watchCompletion in postStop.
  action queueAbruptStop: bool = all {
    st.qDone == 0, st.qDepth == 0,
    st' = { ...st, qDone: 2, qWatch: 2, qInbox: 0, qResolved: st.qResolved + st.qInbox },
  }

  action idle: bool = st' = st

  action step: bool = any {
    boundedOffer,
    boundedOfferRejected,
    boundedDownstreamPull,
    boundedEmit,
    boundedPark,
    boundedActivate,
    boundedComplete,
    boundedFail,
    boundedCompleteTwice,
    boundedCompleteStage,
    boundedStopOnFailure,
    boundedDownstreamCancel,
    queueSelectFailMode,
    queueOffer,
    queueProcessOffer,
    queueEndProcess,
    queueReentrantOffer,
    queueDownstreamPull,
    queueComplete,
    queueFail,
    queueDownstreamCancel,
    queueAbruptStop,
    idle,
  }

  // --- Invariants ---
  val boundedCapacity = st.bQueued <= BCAP
  val boundedNoLostWakeup = st.bState == 1 implies (st.bQueued == 0 and st.bDemand)
  val boundedEnqueuedAccounted = st.bEnqueued == st.bDelivered + st.bQueued + st.bDiscarded
  val boundedDiscardOnlyOnFailure = st.bDiscarded > 0 implies (st.bState == 3 or st.bCancelled)
  val boundedStopClearsQueue = st.bStopped implies st.bQueued == 0
  val boundedDoneOnce = st.bDoneSets <= 1
  val queueBounded = st.qBuf <= 1 and st.qPend <= 1
  val queuePendingOnlyWhenFull = st.qPend > 0 implies st.qBuf == 1
  val queueStopResolvesInbox = st.qDone != 0 implies st.qInbox == 0
  val queueCompletionMatchesWatch = and {
    st.qDone == 0 iff st.qWatch == 0,
    st.qDone == 1 implies st.qWatch == 1,
    st.qDone == 2 implies st.qWatch == 2,
  }
  val queueCompletesAfterDrain = st.qWatch == 1 implies (st.qBuf == 0 and st.qPend == 0)
  val queueNoNestedProcessing = st.qDepth <= 1
  val queueOffersAccounted = st.qOffered == st.qResolved + st.qPend + st.qInbox

  val invariant = and {
    boundedCapacity,
    boundedNoLostWakeup,
    boundedEnqueuedAccounted,
    boundedDiscardOnlyOnFailure,
    boundedStopClearsQueue,
    boundedDoneOnce,
    queueBounded,
    queuePendingOnlyWhenFull,
    queueStopResolvesInbox,
    queueCompletionMatchesWatch,
    queueCompletesAfterDrain,
    queueNoNestedProcessing,
    queueOffersAccounted,
  }

  // --- Negative-control bug actions ---
  action bugOfferBeyondCapacity: bool = all {
    st.bState <= 1, st.bQueued == BCAP,
    st' = { ...st, bQueued: st.bQueued + 1, bEnqueued: st.bEnqueued + 1 },
  }

  // The offer enqueues but leaves the stage parked without scheduling it.
  action bugOfferKeepsNeedsActivation: bool = all {
    st.bState == 1, st.bQueued < BCAP,
    st' = { ...st, bQueued: st.bQueued + 1, bEnqueued: st.bEnqueued + 1 },
  }

  // QueueClosed drops the queued elements instead of draining them.
  action bugCompleteDiscardsQueued: bool = all {
    not(st.bStopped), st.bState == 2, st.bQueued > 0,
    st' = { ...st, bStopped: true, bDiscarded: st.bDiscarded + st.bQueued, bQueued: 0 },
  }

  // postStop forgets to drop the queued elements.
  action bugStopKeepsQueue: bool = all {
    not(st.bStopped), st.bState == 3, st.bQueued > 0,
    st' = { ...st, bStopped: true },
  }

  // A second complete/fail overwrites the first result.
  action bugSecondCompleteOverrides: bool = all {
    st.bState >= 2, not(st.bStopped),
    boundedSetDone(5 - st.bState),
  }

  // A second concurrent offer is accepted beyond maxConcurrentOffers.
  action bugSecondConcurrentOfferAccepted: bool = all {
    st.qDone == 0, st.qInbox > 0, st.qMode == 0, st.qBuf == 1, st.qPend == 1,
    st' = { ...st, qInbox: st.qInbox - 1, qPend: 2 },
  }

  // complete() completes while an element is still buffered.
  action bugCompleteWithBuffered: bool = all {
    st.qDone == 0, st.qBuf > 0,
    st' = { ...st, qDone: 1, qWatch: 1 },
  }

  // Downstream cancel leaves offers in the inbox unresolved.
  action bugStopLeavesInbox: bool = all {
    st.qDone == 0, st.qInbox > 0,
    st' = { ...st, qDone: 1, qWatch: 1, qPend: 0, qBuf: 0 },
  }

  // An abrupt stop never completes watchCompletion.
  action bugAbruptStopLeavesWatchPending: bool = all {
    st.qDone == 0,
    st' = { ...st, qDone: 2, qInbox: 0 },
  }

  // An offer made inside a result callback is processed inline (nested).
  // An offer reaching a terminating stage is taken from the inbox without an answer.
  action bugTerminatingOfferVanishes: bool = all {
    st.qDone == 0, st.qInbox > 0, st.qDepth == 0, st.qTerminating,
    st' = { ...st, qInbox: st.qInbox - 1, qDepth: 1 },
  }

  action bugReentrantOfferProcessedInline: bool = all {
    st.qDepth == 1, st.qDone == 0,
    st' = { ...st, qDepth: 2 },
  }

  action mutantStep: bool = any { step, bugOfferKeepsNeedsActivation }

  // --- Positive witness runs ---
  run boundedOfferAndDeliverTest =
    init
      .then(boundedDownstreamPull)
      .then(boundedPark)
      .then(boundedOffer)
      .then(boundedActivate)
      .then(boundedEmit)
      .then(boundedOffer)
      .then(boundedOffer)
      .then(boundedOfferRejected)
      .expect(and { invariant, st.bDelivered == 1, st.bQueued == 2, st.bDropped == 1,
                    validBoundedBufferSize(1), not(validBoundedBufferSize(0)) })

  run boundedCompleteDrainsQueueTest =
    init
      .then(boundedOffer)
      .then(boundedComplete)
      .then(boundedCompleteTwice)
      .then(boundedOfferRejected)
      .then(boundedActivate)
      .then(boundedDownstreamPull)
      .then(boundedEmit)
      .then(boundedCompleteStage)
      .expect(and { invariant, st.bStopped, st.bDelivered == 1, st.bDiscarded == 0, st.bErrors == 1 })

  run boundedFailDropsQueueTest =
    init
      .then(boundedOffer)
      .then(boundedOffer)
      .then(boundedFail)
      .then(boundedStopOnFailure)
      .then(boundedActivate)
      .expect(and { invariant, st.bStopped, st.bDiscarded == 2, st.bDoneSets == 1 })

  run queueBackpressureTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueOffer)
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueDownstreamPull)
      .then(queueDownstreamPull)
      .expect(and { invariant, st.qDelivered == 2, st.qRejected == 1, st.qPend == 0, st.qBuf == 0,
                    validMaxConcurrentOffers(1), not(validMaxConcurrentOffers(0)) })

  run queueOfferWhileTerminatingDroppedTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueComplete)
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueDownstreamPull)
      .expect(and { invariant, st.qDroppedRes == 1, st.qDone == 1, st.qOffered == 2, st.qResolved == 2 })

  run queueCompleteAfterDrainTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueReentrantOffer)
      .then(queueEndProcess)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueComplete)
      .then(queueDownstreamPull)
      .then(queueDownstreamPull)
      .expect(and { invariant, st.qDone == 1, st.qWatch == 1, st.qDelivered == 2 })

  run queueFailModeOverflowTest =
    init
      .then(queueSelectFailMode)
      .then(queueOffer)
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .expect(and { invariant, st.qDone == 2, st.qWatch == 2 })

  run queueCancelResolvesOffersTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueOffer)
      .then(queueDownstreamCancel)
      .expect(and { invariant, st.qDone == 1, st.qWatch == 1, st.qInbox == 0, st.qPend == 0 })

  run queueFailAndAbruptStopTest =
    init
      .then(queueOffer)
      .then(queueOffer)
      .then(queueFail)
      .expect(and { invariant, st.qDone == 2, st.qWatch == 2, st.qInbox == 0 })

  run boundedCancelWhileClosedDropsQueueTest =
    init
      .then(boundedOffer)
      .then(boundedComplete)
      .then(boundedDownstreamCancel)
      .expect(and { invariant, st.bStopped, st.bState == 2, st.bDiscarded == 1, st.bCancelled })

  run queueAbruptStopFailsWatchTest =
    init
      .then(queueOffer)
      .then(queueAbruptStop)
      .expect(and { invariant, st.qDone == 2, st.qWatch == 2 })

  // --- Negative-control runs ---
  run bugOfferBeyondCapacityTest =
    init
      .then(boundedOffer)
      .then(boundedOffer)
      .then(bugOfferBeyondCapacity)
      .expect(not(boundedCapacity) and not(invariant))

  run bugOfferKeepsNeedsActivationTest =
    init
      .then(boundedDownstreamPull)
      .then(boundedPark)
      .then(bugOfferKeepsNeedsActivation)
      .expect(not(boundedNoLostWakeup) and not(invariant))

  run bugCompleteDiscardsQueuedTest =
    init
      .then(boundedOffer)
      .then(boundedComplete)
      .then(bugCompleteDiscardsQueued)
      .expect(not(boundedDiscardOnlyOnFailure) and not(invariant))

  run bugStopKeepsQueueTest =
    init
      .then(boundedOffer)
      .then(boundedFail)
      .then(bugStopKeepsQueue)
      .expect(not(boundedStopClearsQueue) and not(invariant))

  run bugSecondCompleteOverridesTest =
    init
      .then(boundedComplete)
      .then(bugSecondCompleteOverrides)
      .expect(not(boundedDoneOnce) and not(invariant))

  run bugSecondConcurrentOfferAcceptedTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueOffer)
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(bugSecondConcurrentOfferAccepted)
      .expect(not(queueBounded) and not(invariant))

  run bugCompleteWithBufferedTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(bugCompleteWithBuffered)
      .expect(not(queueCompletesAfterDrain) and not(invariant))

  run bugStopLeavesInboxTest =
    init
      .then(queueOffer)
      .then(bugStopLeavesInbox)
      .expect(not(queueStopResolvesInbox) and not(invariant))

  run bugAbruptStopLeavesWatchPendingTest =
    init
      .then(bugAbruptStopLeavesWatchPending)
      .expect(not(queueCompletionMatchesWatch) and not(invariant))

  run bugTerminatingOfferVanishesTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(queueEndProcess)
      .then(queueComplete)
      .then(queueOffer)
      .then(bugTerminatingOfferVanishes)
      .expect(not(queueOffersAccounted) and not(invariant))

  run bugReentrantOfferProcessedInlineTest =
    init
      .then(queueOffer)
      .then(queueProcessOffer)
      .then(bugReentrantOfferProcessedInline)
      .expect(not(queueNoNestedProcessing) and not(invariant))
}
