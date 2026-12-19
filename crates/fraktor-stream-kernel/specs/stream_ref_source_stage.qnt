// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the SourceRef receiving stage
// (SourceRefStageImpl: handshake, sequenced elements, watermark demand,
// cancellation exchange, partner termination deadline, subscription timeout)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// SourceRefStage.state maps SourceRefState to st. A stop command supplies
// the terminal outcome only after the stage reaches Stopped.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SourceRefImpl.scala:47-571
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/StreamRefsProtocol.scala:24-87
//   - stream/src/main/resources/reference.conf:162-196
//
// Rust-specific abnormal transitions (owner-approved 2026-12-10 checklist):
//   (1) in-flight: an element popped from the stage actor inbox (`holding`) is
//       finished before any other message or timer is handled; elements and the
//       final signal may still be in flight after a cancel or after Terminated.
//   (2) queued then dropped: once the stage is terminal (subscription timeout,
//       partner death, cancel deadline) late messages and timers are discarded.
//   (3) re-entry: handling an element never nests the handling of another one.
module stream_ref_source_stage {
  // reference.conf:169 buffer-capacity scaled down for model checking
  pure val CAP = 2
  pure val HIGH_WATERMARK = 2
  // SourceRefImpl.scala:71 — lowWatermark = max(1, highWatermark / 2)
  pure val LOW_WATERMARK = 1
  pure val MAX_ELEMS = 3

  // SourceRefImpl.scala:87-103 — State
  pure val AWAITING_PARTNER = 0
  pure val AWAITING_SUBSCRIPTION = 1
  pure val RUNNING = 2
  pure val WAITING_CANCEL_ACK = 3
  pure val UPSTREAM_COMPLETED = 4
  pure val UPSTREAM_TERMINATED = 5
  pure val COMPLETED = 6
  pure val FAILED = 7
  pure val CANCELLED = 8

  // SourceRefImpl.scala:63-85 — WatermarkRequestStrategy
  pure def lowWatermarkOf(high: int): int = if (high / 2 > 1) high / 2 else 1

  pure def requestDemand(remainingRequested: int): int =
    if (remainingRequested < LOW_WATERMARK) HIGH_WATERMARK - remainingRequested else 0

  // SourceRefImpl.scala:483-489 — demand is only added while remaining capacity exceeds outstanding requests
  pure def demandToAdd(bufUsed: int, remaining: int): int =
    if ((CAP - bufUsed) - remaining > 0) requestDemand(bufUsed + remaining) else 0

  // SourceRefImpl.scala:558-559
  pure def isInvalidSequenceNr(seqNr: int, expecting: int): bool = seqNr != expecting

  pure def isTerminal(st: int): bool = st >= COMPLETED

  // SourceRefImpl.scala:88-103 — UpstreamTerminated is not a WeKnowPartner
  pure def knowsPartner(st: int): bool = st >= AWAITING_SUBSCRIPTION and st <= UPSTREAM_COMPLETED

  // SourceRefImpl.scala:497-510 — demand is sent only in Running and AwaitingSubscription
  pure def sendsDemand(st: int): bool = st == RUNNING or st == AWAITING_SUBSCRIPTION

  type SourceStage = {
    st: int,
    expSeq: int,
    partnerSent: int,
    cumDemand: int,
    remaining: int,
    bufUsed: int,
    outAvail: bool,
    emitted: int,
    dropped: int,
    holding: bool,
    subTimer: bool,
    termTimer: bool,
    cancelTimer: bool,
    redeliveryTimer: bool,
    watching: bool,
    partnerFinal: bool,
    partnerDead: bool,
    downCancelled: bool,
    cancelSent: bool,
    cancelWithFailure: bool,
    gapAccepted: bool,
    subTimeoutFailedRunning: bool,
    timeoutIgnored: bool,
    emittedWhileCancelling: bool,
    impostorAccepted: bool,
    appliedAfterTerminal: bool,
    reentered: bool,
  }

  var s: SourceStage

  pure def initial(origin: bool): SourceStage = {
    st: if (origin) AWAITING_PARTNER else AWAITING_SUBSCRIPTION,
    expSeq: 0,
    partnerSent: 0,
    cumDemand: 0,
    remaining: 0,
    bufUsed: 0,
    outAvail: false,
    emitted: 0,
    dropped: 0,
    holding: false,
    // SourceRefImpl.scala:198-210 — subscription timer armed in preStart for both roles
    subTimer: true,
    termTimer: false,
    cancelTimer: false,
    redeliveryTimer: false,
    // SourceRefImpl.scala:179-187 — the remote role watches the partner immediately
    watching: not(origin),
    partnerFinal: false,
    partnerDead: false,
    downCancelled: false,
    cancelSent: false,
    cancelWithFailure: false,
    gapAccepted: false,
    subTimeoutFailedRunning: false,
    timeoutIgnored: false,
    emittedWhileCancelling: false,
    impostorAccepted: false,
    appliedAfterTerminal: false,
    reentered: false,
  }

  // SourceRefImpl.scala:483-514 — triggerCumulativeDemand
  pure def triggerDemand(x: SourceStage): SourceStage =
    val add = demandToAdd(x.bufUsed, x.remaining)
    if (add > 0 and sendsDemand(x.st))
      { ...x, cumDemand: x.cumDemand + add, remaining: x.remaining + add, redeliveryTimer: true }
    else x

  // SourceRefImpl.scala:516-524 — tryPush
  pure def tryPush(x: SourceStage): SourceStage =
    if (x.bufUsed > 0 and x.outAvail)
      { ...x, bufUsed: x.bufUsed - 1, emitted: x.emitted + 1, outAvail: false }
    else if (x.bufUsed == 0 and x.st == UPSTREAM_COMPLETED)
      { ...x, st: COMPLETED }
    else x

  // SourceRefImpl.scala:526-538 — onReceiveElement
  pure def receiveElement(x: SourceStage): SourceStage =
    val y = { ...x, remaining: x.remaining - 1, holding: false }
    if (y.bufUsed == 0 and y.outAvail)
      { ...y, emitted: y.emitted + 1, outAvail: false }
    else if (y.bufUsed == CAP)
      { ...y, st: FAILED, dropped: y.dropped + 1 }
    else
      { ...y, bufUsed: y.bufUsed + 1 }

  pure def ready(x: SourceStage): bool = not(isTerminal(x.st)) and not(x.holding)

  action initWith(origin: bool): bool = s' = initial(origin)

  action init: bool = {
    nondet origin = Set(true, false).oneOf()
    initWith(origin)
  }

  // SourceRefImpl.scala:212-215 — onPull: tryPush then triggerCumulativeDemand
  action downstreamPull: bool = all {
    ready(s),
    not(s.outAvail),
    not(s.downCancelled),
    s' = triggerDemand(tryPush({ ...s, outAvail: true })),
  }

  // SourceRefImpl.scala:218-243 — OnSubscribeHandshake in AwaitingPartner / AwaitingSubscription
  action deliverHandshake: bool = all {
    ready(s),
    s.st == AWAITING_PARTNER or (s.st == AWAITING_SUBSCRIPTION and s.cumDemand > 0),
    s' = triggerDemand({ ...s, st: RUNNING, subTimer: false, watching: true }),
  }

  // SourceRefImpl.scala:245-259,264-270,277-280 — SequencedOnNext is validated before the state match,
  // so expectingSeqNr advances even for elements dropped while waiting for the cancel ack.
  // The popped element is held until completeElement finishes handling it.
  action deliverElement: bool = all {
    ready(s),
    not(s.partnerFinal),
    s.partnerSent < s.cumDemand,
    s.partnerSent < MAX_ELEMS,
    s.st == AWAITING_SUBSCRIPTION or s.st == RUNNING or s.st == WAITING_CANCEL_ACK or s.st == UPSTREAM_TERMINATED,
    not(isInvalidSequenceNr(s.partnerSent, s.expSeq)),
    s' = { ...s,
      st: if (s.st == AWAITING_SUBSCRIPTION) RUNNING else s.st,
      expSeq: s.expSeq + 1,
      partnerSent: s.partnerSent + 1,
      holding: true,
    },
  }

  // SourceRefImpl.scala:248-282 — finish handling the popped element
  action completeElement: bool = all {
    not(isTerminal(s.st)),
    s.holding,
    s' = if (s.st == WAITING_CANCEL_ACK)
           { ...s, holding: false, dropped: s.dropped + 1 }
         else if (s.st == RUNNING)
           triggerDemand(receiveElement(s))
         else
           receiveElement(s),
  }

  // SourceRefImpl.scala:550-556 — a gap in the sequence fails the stage with InvalidSequenceNumberException
  action deliverSequenceGap: bool = all {
    ready(s),
    not(s.partnerFinal),
    s.st != AWAITING_PARTNER,
    s' = { ...s, st: FAILED },
  }

  // SourceRefImpl.scala:284-307 — RemoteStreamCompleted
  action deliverRemoteCompleted: bool = all {
    ready(s),
    not(s.partnerFinal),
    s.st == RUNNING or s.st == WAITING_CANCEL_ACK or s.st == UPSTREAM_TERMINATED,
    not(isInvalidSequenceNr(s.partnerSent, s.expSeq)),
    val y = { ...s, expSeq: s.expSeq + 1, partnerFinal: true }
    s' = if (s.st == RUNNING)
           tryPush({ ...y, st: UPSTREAM_COMPLETED, watching: false })
         else if (s.st == WAITING_CANCEL_ACK)
           y
         else
           { ...y, st: FAILED },
  }

  // SourceRefImpl.scala:95,309-321 — RemoteStreamFailure fails the stage in AwaitingSubscription/Running/WaitingForCancelAck/UpstreamTerminated
  action deliverRemoteFailure: bool = all {
    ready(s),
    not(s.partnerFinal),
    s.st == AWAITING_SUBSCRIPTION or s.st == RUNNING or s.st == WAITING_CANCEL_ACK or s.st == UPSTREAM_TERMINATED,
    s' = { ...s, st: FAILED, partnerFinal: true, subTimer: false },
  }

  // SourceRefImpl.scala:540-547 — verifyPartner
  action deliverImpostor: bool = all {
    ready(s),
    knowsPartner(s.st),
    s' = { ...s, st: FAILED },
  }

  // SourceRefImpl.scala:323-331 — Ack completes the cancellation exchange
  action deliverAck: bool = all {
    ready(s),
    s.st == WAITING_CANCEL_ACK,
    s.cancelSent,
    not(s.partnerFinal),
    s' = { ...s, st: CANCELLED, cancelTimer: false },
  }

  // SourceRefImpl.scala:333-353 — Terminated(partner) starts the final termination deadline
  action deliverTerminated: bool = all {
    ready(s),
    s.watching,
    not(s.partnerDead),
    knowsPartner(s.st),
    s' = { ...s, st: UPSTREAM_TERMINATED, termTimer: true, partnerDead: true },
  }

  // SourceRefImpl.scala:421-481, GraphInterpreter.scala:663-673,752-762 — onDownstreamFinish
  // In AwaitingPartner, setKeepGoing(true) is not called, so GraphInterpreter finalizes the stage
  // (stopping the stage actor and cancelling all timers) as soon as the sole outlet closes.
  action downstreamFinish(failure: bool): bool = all {
    ready(s),
    not(s.downCancelled),
    val y = { ...s, downCancelled: true, outAvail: false, cancelWithFailure: failure }
    s' = if (s.st == RUNNING or s.st == AWAITING_SUBSCRIPTION)
           { ...y, st: WAITING_CANCEL_ACK, cancelSent: true, watching: false, cancelTimer: true }
         else if (s.st == AWAITING_PARTNER)
           { ...y, st: CANCELLED, subTimer: false, termTimer: false }
         else if (s.st == UPSTREAM_COMPLETED)
           { ...y, st: if (failure) FAILED else COMPLETED, dropped: y.dropped + y.bufUsed, bufUsed: 0 }
         else if (s.bufUsed == 0)
           { ...y, st: FAILED }
         else y,
  }

  // SourceRefImpl.scala:360-372 — subscription timeout fails only before the partner subscribed
  action subTimerFires: bool = all {
    ready(s),
    s.subTimer,
    s' = if (s.st == AWAITING_PARTNER or s.st == AWAITING_SUBSCRIPTION)
           { ...s, st: FAILED, subTimer: false }
         else { ...s, subTimer: false },
  }

  // SourceRefImpl.scala:374-383 — demand redelivery resends the same cumulative value in Running only
  action redeliverDemand: bool = all {
    ready(s),
    s.redeliveryTimer,
    s' = if (s.st == RUNNING) s else { ...s, redeliveryTimer: false },
  }

  // SourceRefImpl.scala:385-402 — termination deadline
  action termTimerFires: bool = all {
    ready(s),
    s.termTimer,
    s' = { ...s, termTimer: false, st: FAILED },
  }

  // SourceRefImpl.scala:404-416 — cancellation deadline (scheduled with subscriptionTimeout, line 479)
  action cancelTimerFires: bool = all {
    ready(s),
    s.cancelTimer,
    s.st == WAITING_CANCEL_ACK,
    s' = { ...s, st: CANCELLED, cancelTimer: false },
  }

  // GraphStage.scala:1654-1658,1966-1975,1986-1992 — after the stage stopped its stage actor is removed and
  // its timers cancelled, so late protocol messages and stale timers are discarded without effect
  action lateMessageDropped: bool = all {
    isTerminal(s.st),
    s' = s,
  }

  action step: bool = any {
    downstreamPull,
    deliverHandshake,
    deliverElement,
    completeElement,
    deliverSequenceGap,
    deliverRemoteCompleted,
    deliverRemoteFailure,
    deliverImpostor,
    deliverAck,
    deliverTerminated,
    { nondet failure = Set(true, false).oneOf() downstreamFinish(failure) },
    subTimerFires,
    redeliverDemand,
    termTimerFires,
    cancelTimerFires,
    lateMessageDropped,
  }

  // --- Invariants ---
  val noSequenceGap = not(s.gapAccepted)
  val elementsConserved =
    s.emitted + s.bufUsed + s.dropped + (if (s.holding) 1 else 0) == s.partnerSent
  val demandBoundedByBuffer = and {
    s.bufUsed >= 0,
    s.bufUsed <= CAP,
    s.remaining >= 0,
    s.bufUsed + s.remaining <= CAP,
    s.partnerSent <= s.cumDemand,
  }
  val subscriptionTimeoutNeverFailsRunning = not(s.subTimeoutFailedRunning)
  val subscriptionTimeoutFailsUnsubscribed = not(s.timeoutIgnored)
  val cancellingNeverEmits = not(s.emittedWhileCancelling)
  val cancelExchangeArmsDeadline = (s.st == WAITING_CANCEL_ACK) implies s.cancelTimer
  val completionDrainsBuffer = (s.st == COMPLETED and not(s.downCancelled)) implies s.bufUsed == 0
  val terminatedArmsDeadline = (s.st == UPSTREAM_TERMINATED) implies s.termTimer
  val impostorRejected = not(s.impostorAccepted)
  val noEffectAfterTerminal = not(s.appliedAfterTerminal)
  val noNestedHandling = not(s.reentered)

  val invariant = and {
    noSequenceGap,
    elementsConserved,
    demandBoundedByBuffer,
    subscriptionTimeoutNeverFailsRunning,
    subscriptionTimeoutFailsUnsubscribed,
    cancellingNeverEmits,
    cancelExchangeArmsDeadline,
    completionDrainsBuffer,
    terminatedArmsDeadline,
    impostorRejected,
    noEffectAfterTerminal,
    noNestedHandling,
  }

  // --- Negative-control bug actions ---
  action bugAcceptSequenceGap: bool = all {
    ready(s),
    s.st == RUNNING,
    s' = { ...s, expSeq: s.expSeq + 2, gapAccepted: true },
  }

  action bugDemandIgnoresBuffer: bool = all {
    ready(s),
    s.st == RUNNING,
    s' = { ...s, cumDemand: s.cumDemand + CAP, remaining: s.remaining + CAP },
  }

  action bugSubscriptionTimeoutFailsRunning: bool = all {
    ready(s),
    s.st == RUNNING,
    s' = { ...s, st: FAILED, subTimer: false, subTimeoutFailedRunning: true },
  }

  action bugIgnoreSubscriptionTimeout: bool = all {
    ready(s),
    s.subTimer,
    s.st == AWAITING_PARTNER or s.st == AWAITING_SUBSCRIPTION,
    s' = { ...s, subTimer: false, timeoutIgnored: true },
  }

  action bugEmitWhileCancelling: bool = all {
    not(isTerminal(s.st)),
    s.holding,
    s.st == WAITING_CANCEL_ACK,
    s' = { ...s, holding: false, emitted: s.emitted + 1, emittedWhileCancelling: true },
  }

  action bugCompleteWithBufferedElements: bool = all {
    ready(s),
    s.st == RUNNING,
    s.bufUsed > 0,
    s' = { ...s, st: COMPLETED, expSeq: s.expSeq + 1, partnerFinal: true },
  }

  action bugTerminatedWithoutDeadline: bool = all {
    ready(s),
    s.watching,
    knowsPartner(s.st),
    s' = { ...s, st: UPSTREAM_TERMINATED, termTimer: false, partnerDead: true },
  }

  action bugAcceptImpostor: bool = all {
    ready(s),
    knowsPartner(s.st),
    s' = { ...s, impostorAccepted: true },
  }

  action bugApplyAfterTerminal: bool = all {
    isTerminal(s.st),
    s' = { ...s, emitted: s.emitted + 1, partnerSent: s.partnerSent + 1, appliedAfterTerminal: true },
  }

  action bugReenterWhileHolding: bool = all {
    not(isTerminal(s.st)),
    s.holding,
    s.partnerSent < s.cumDemand,
    s' = { ...s, expSeq: s.expSeq + 1, partnerSent: s.partnerSent + 1, reentered: true },
  }

  action mutantStep: bool = any { step, bugDemandIgnoresBuffer }

  // --- Positive witness runs ---
  run sourceOrderedFlowTest =
    initWith(true)
      .then(deliverHandshake)
      .then(downstreamPull)
      .then(deliverElement)
      .then(completeElement)
      .then(deliverElement)
      .then(completeElement)
      .then(deliverRemoteCompleted)
      .then(downstreamPull)
      .then(downstreamPull)
      .expect(and {
        invariant,
        s.st == COMPLETED,
        s.emitted == 2,
        s.bufUsed == 0,
        s.expSeq == 3,
        lowWatermarkOf(HIGH_WATERMARK) == LOW_WATERMARK,
        lowWatermarkOf(32) == 16,
        requestDemand(0) == HIGH_WATERMARK,
        requestDemand(1) == 0,
        demandToAdd(CAP, 0) == 0,
        isInvalidSequenceNr(2, 1),
        not(isInvalidSequenceNr(1, 1)),
      })

  run sourceCancelExchangeTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverHandshake)
      .then(deliverElement)
      .then(completeElement)
      .then(downstreamFinish(false))
      .then(deliverElement)
      .then(completeElement)
      .then(deliverAck)
      .expect(and {
        invariant,
        s.st == CANCELLED,
        s.emitted == 1,
        s.dropped == 1,
        s.expSeq == 2,
      })

  run sourceCancelDeadlineTest =
    initWith(true)
      .then(deliverHandshake)
      .then(downstreamFinish(true))
      .then(deliverRemoteCompleted)
      .then(cancelTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == CANCELLED, s.cancelWithFailure })

  run sourceCancelBeforePartnerTest =
    initWith(true)
      .then(downstreamFinish(false))
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == CANCELLED, not(s.subTimer), not(s.termTimer), s.cumDemand == 0 })

  run sourceSubscriptionTimeoutTest =
    initWith(true)
      .then(subTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == FAILED })

  run sourceStaleSubscriptionTimerTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverElement)
      .then(completeElement)
      .then(subTimerFires)
      .then(redeliverDemand)
      .expect(and { invariant, s.st == RUNNING, s.emitted == 1, not(s.subTimer) })

  run sourceTerminatedDeadlineTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverHandshake)
      .then(deliverTerminated)
      .then(deliverElement)
      .then(completeElement)
      .then(termTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == FAILED, s.emitted == 1 })

  run sourceLateFinalSignalAfterTerminatedTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverTerminated)
      .then(deliverRemoteCompleted)
      .expect(and { invariant, s.st == FAILED })

  run sourceRemoteFailureTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverRemoteFailure)
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == FAILED })

  run sourceRemoteFailureBeforeHandshakeTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverRemoteFailure)
      .then(lateMessageDropped)
      .expect(and { invariant, s.st == FAILED, not(s.subTimer) })

  run sourceImpostorTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverImpostor)
      .expect(and { invariant, s.st == FAILED })

  run sourceSequenceGapTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverSequenceGap)
      .expect(and { invariant, s.st == FAILED, s.emitted == 0 })

  // --- Negative-control runs ---
  run bugAcceptSequenceGapTest =
    initWith(true)
      .then(deliverHandshake)
      .then(bugAcceptSequenceGap)
      .expect(not(noSequenceGap) and not(invariant))

  run bugDemandIgnoresBufferTest =
    initWith(true)
      .then(deliverHandshake)
      .then(bugDemandIgnoresBuffer)
      .expect(not(demandBoundedByBuffer) and not(invariant))

  run bugSubscriptionTimeoutFailsRunningTest =
    initWith(true)
      .then(deliverHandshake)
      .then(bugSubscriptionTimeoutFailsRunning)
      .expect(not(subscriptionTimeoutNeverFailsRunning) and not(invariant))

  run bugIgnoreSubscriptionTimeoutTest =
    initWith(true)
      .then(bugIgnoreSubscriptionTimeout)
      .expect(not(subscriptionTimeoutFailsUnsubscribed) and not(invariant))

  run bugEmitWhileCancellingTest =
    initWith(true)
      .then(deliverHandshake)
      .then(downstreamFinish(false))
      .then(deliverElement)
      .then(bugEmitWhileCancelling)
      .expect(not(cancellingNeverEmits) and not(invariant))

  run bugCompleteWithBufferedElementsTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverElement)
      .then(completeElement)
      .then(bugCompleteWithBufferedElements)
      .expect(not(completionDrainsBuffer) and not(invariant))

  run bugTerminatedWithoutDeadlineTest =
    initWith(true)
      .then(deliverHandshake)
      .then(bugTerminatedWithoutDeadline)
      .expect(not(terminatedArmsDeadline) and not(invariant))

  run bugAcceptImpostorTest =
    initWith(true)
      .then(deliverHandshake)
      .then(bugAcceptImpostor)
      .expect(not(impostorRejected) and not(invariant))

  run bugApplyAfterTerminalTest =
    initWith(true)
      .then(subTimerFires)
      .then(bugApplyAfterTerminal)
      .expect(not(noEffectAfterTerminal) and not(invariant))

  run bugReenterWhileHoldingTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverElement)
      .then(bugReenterWhileHolding)
      .expect(not(noNestedHandling) and not(invariant))
}
