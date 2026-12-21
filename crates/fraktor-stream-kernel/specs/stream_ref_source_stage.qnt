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
  pure def demandToAdd(used: int, rem: int): int =
    if ((CAP - used) - rem > 0) requestDemand(used + rem) else 0

  // SourceRefImpl.scala:558-559
  pure def isInvalidSequenceNr(seqNr: int, expecting: int): bool = seqNr != expecting

  pure def isTerminal(state: int): bool = state >= COMPLETED

  // SourceRefImpl.scala:88-103 — UpstreamTerminated is not a WeKnowPartner
  pure def knowsPartner(state: int): bool = state >= AWAITING_SUBSCRIPTION and state <= UPSTREAM_COMPLETED

  // SourceRefImpl.scala:497-510 — demand is sent only in Running and AwaitingSubscription
  pure def sendsDemand(state: int): bool = state == RUNNING or state == AWAITING_SUBSCRIPTION

  var st: int
  var expSeq: int
  var partnerSent: int
  var cumDemand: int
  var remaining: int
  var bufUsed: int
  var outAvail: bool
  var emitted: int
  var dropped: int
  var holding: bool
  var subTimer: bool
  var termTimer: bool
  var cancelTimer: bool
  var redeliveryTimer: bool
  var watching: bool
  var partnerFinal: bool
  var partnerDead: bool
  var downCancelled: bool
  var cancelSent: bool
  var cancelWithFailure: bool
  var gapAccepted: bool
  var subTimeoutFailedRunning: bool
  var timeoutIgnored: bool
  var emittedWhileCancelling: bool
  var impostorAccepted: bool
  var appliedAfterTerminal: bool
  var reentered: bool

  val isReady = not(isTerminal(st)) and not(holding)

  action keepDefects: bool = all {
    gapAccepted' = gapAccepted,
    subTimeoutFailedRunning' = subTimeoutFailedRunning,
    timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling,
    impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal,
    reentered' = reentered,
  }

  action initWith(origin: bool): bool = all {
    st' = if (origin) AWAITING_PARTNER else AWAITING_SUBSCRIPTION,
    expSeq' = 0,
    partnerSent' = 0,
    cumDemand' = 0,
    remaining' = 0,
    bufUsed' = 0,
    outAvail' = false,
    emitted' = 0,
    dropped' = 0,
    holding' = false,
    // SourceRefImpl.scala:198-210 — subscription timer armed in preStart for both roles
    subTimer' = true,
    termTimer' = false,
    cancelTimer' = false,
    redeliveryTimer' = false,
    // SourceRefImpl.scala:179-187 — the remote role watches the partner immediately
    watching' = not(origin),
    partnerFinal' = false,
    partnerDead' = false,
    downCancelled' = false,
    cancelSent' = false,
    cancelWithFailure' = false,
    gapAccepted' = false,
    subTimeoutFailedRunning' = false,
    timeoutIgnored' = false,
    emittedWhileCancelling' = false,
    impostorAccepted' = false,
    appliedAfterTerminal' = false,
    reentered' = false,
  }

  action init: bool = {
    nondet origin = Set(true, false).oneOf()
    initWith(origin)
  }

  // SourceRefImpl.scala:212-215 — onPull: tryPush then triggerCumulativeDemand
  action downstreamPull: bool = all {
    isReady,
    not(outAvail),
    not(downCancelled),
    val canPush = bufUsed > 0
    val nextSt = if (not(canPush) and st == UPSTREAM_COMPLETED) COMPLETED else st
    val nextBuf = if (canPush) bufUsed - 1 else bufUsed
    val add = if (sendsDemand(nextSt)) demandToAdd(nextBuf, remaining) else 0
    all {
      st' = nextSt,
      expSeq' = expSeq, partnerSent' = partnerSent,
      cumDemand' = cumDemand + add, remaining' = remaining + add,
      bufUsed' = nextBuf, outAvail' = not(canPush),
      emitted' = if (canPush) emitted + 1 else emitted, dropped' = dropped,
      holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
      cancelTimer' = cancelTimer, redeliveryTimer' = (redeliveryTimer or add > 0),
      watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
      downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
      keepDefects,
    },
  }

  // SourceRefImpl.scala:218-243 — OnSubscribeHandshake in AwaitingPartner / AwaitingSubscription
  action deliverHandshake: bool = all {
    isReady,
    st == AWAITING_PARTNER or (st == AWAITING_SUBSCRIPTION and cumDemand > 0),
    val add = demandToAdd(bufUsed, remaining)
    all {
      st' = RUNNING,
      expSeq' = expSeq, partnerSent' = partnerSent,
      cumDemand' = cumDemand + add, remaining' = remaining + add,
      bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
      holding' = holding, subTimer' = false, termTimer' = termTimer,
      cancelTimer' = cancelTimer, redeliveryTimer' = (redeliveryTimer or add > 0),
      watching' = true, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
      downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
      keepDefects,
    },
  }

  // SourceRefImpl.scala:245-259,264-270,277-280 — SequencedOnNext is validated before the state match,
  // so expectingSeqNr advances even for elements dropped while waiting for the cancel ack.
  // The popped element is held until completeElement finishes handling it.
  action deliverElement: bool = all {
    isReady,
    not(partnerFinal),
    partnerSent < cumDemand,
    partnerSent < MAX_ELEMS,
    st == AWAITING_SUBSCRIPTION or st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED,
    not(isInvalidSequenceNr(partnerSent, expSeq)),
    st' = if (st == AWAITING_SUBSCRIPTION) RUNNING else st,
    expSeq' = expSeq + 1, partnerSent' = partnerSent + 1,
    cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = true, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:248-282 — finish handling the popped element
  action completeElement: bool = all {
    not(isTerminal(st)),
    holding,
    val cancelling = st == WAITING_CANCEL_ACK
    val emitDirect = not(cancelling) and bufUsed == 0 and outAvail
    val overflow = not(cancelling) and not(emitDirect) and bufUsed == CAP
    val nextSt = if (overflow) FAILED else st
    val nextBuf = if (cancelling or emitDirect or overflow) bufUsed else bufUsed + 1
    val rem1 = if (cancelling) remaining else remaining - 1
    val add = if (st == RUNNING and sendsDemand(nextSt)) demandToAdd(nextBuf, rem1) else 0
    all {
      st' = nextSt,
      expSeq' = expSeq, partnerSent' = partnerSent,
      cumDemand' = cumDemand + add, remaining' = rem1 + add,
      bufUsed' = nextBuf, outAvail' = if (emitDirect) false else outAvail,
      emitted' = if (emitDirect) emitted + 1 else emitted,
      dropped' = if (cancelling or overflow) dropped + 1 else dropped,
      holding' = false, subTimer' = subTimer, termTimer' = termTimer,
      cancelTimer' = cancelTimer, redeliveryTimer' = (redeliveryTimer or add > 0),
      watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
      downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
      keepDefects,
    },
  }

  // SourceRefImpl.scala:550-556 — a gap in the sequence fails the stage with InvalidSequenceNumberException
  action deliverSequenceGap: bool = all {
    isReady,
    not(partnerFinal),
    st != AWAITING_PARTNER,
    st' = FAILED,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:284-307 — RemoteStreamCompleted
  action deliverRemoteCompleted: bool = all {
    isReady,
    not(partnerFinal),
    st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED,
    not(isInvalidSequenceNr(partnerSent, expSeq)),
    val wasRunning = st == RUNNING
    val pushOne = wasRunning and bufUsed > 0 and outAvail
    val doneNow = wasRunning and bufUsed == 0
    all {
      st' = if (doneNow) COMPLETED
            else if (wasRunning) UPSTREAM_COMPLETED
            else if (st == WAITING_CANCEL_ACK) st
            else FAILED,
      expSeq' = expSeq + 1, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
      bufUsed' = if (pushOne) bufUsed - 1 else bufUsed,
      outAvail' = if (pushOne) false else outAvail,
      emitted' = if (pushOne) emitted + 1 else emitted,
      dropped' = dropped, holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
      cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
      watching' = if (wasRunning) false else watching,
      partnerFinal' = true, partnerDead' = partnerDead,
      downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
      keepDefects,
    },
  }

  // SourceRefImpl.scala:95,309-321 — RemoteStreamFailure fails the stage in AwaitingSubscription/Running/WaitingForCancelAck/UpstreamTerminated
  action deliverRemoteFailure: bool = all {
    isReady,
    not(partnerFinal),
    st == AWAITING_SUBSCRIPTION or st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED,
    st' = FAILED,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = false, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = true, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:540-547 — verifyPartner
  action deliverImpostor: bool = all {
    isReady,
    knowsPartner(st),
    st' = FAILED,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:323-331 — Ack completes the cancellation exchange
  action deliverAck: bool = all {
    isReady,
    st == WAITING_CANCEL_ACK,
    cancelSent,
    not(partnerFinal),
    st' = CANCELLED,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = false, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:333-353 — Terminated(partner) starts the final termination deadline
  action deliverTerminated: bool = all {
    isReady,
    watching,
    not(partnerDead),
    knowsPartner(st),
    st' = UPSTREAM_TERMINATED,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = true,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = true,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:421-481, GraphInterpreter.scala:663-673,752-762 — onDownstreamFinish
  // In AwaitingPartner, setKeepGoing(true) is not called, so GraphInterpreter finalizes the stage
  // (stopping the stage actor and cancelling all timers) as soon as the sole outlet closes.
  action downstreamFinish(failure: bool): bool = all {
    isReady,
    not(downCancelled),
    val waitAck = st == RUNNING or st == AWAITING_SUBSCRIPTION
    val beforePartner = st == AWAITING_PARTNER
    val upDone = st == UPSTREAM_COMPLETED
    all {
      st' = if (waitAck) WAITING_CANCEL_ACK
            else if (beforePartner) CANCELLED
            else if (upDone) (if (failure) FAILED else COMPLETED)
            else if (bufUsed == 0) FAILED
            else st,
      expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
      bufUsed' = if (upDone) 0 else bufUsed,
      outAvail' = false, emitted' = emitted,
      dropped' = if (upDone) dropped + bufUsed else dropped,
      holding' = holding,
      subTimer' = if (beforePartner) false else subTimer,
      termTimer' = if (beforePartner) false else termTimer,
      cancelTimer' = if (waitAck) true else cancelTimer,
      redeliveryTimer' = redeliveryTimer,
      watching' = if (waitAck) false else watching,
      partnerFinal' = partnerFinal, partnerDead' = partnerDead,
      downCancelled' = true,
      cancelSent' = if (waitAck) true else cancelSent,
      cancelWithFailure' = failure,
      keepDefects,
    },
  }

  // SourceRefImpl.scala:360-372 — subscription timeout fails only before the partner subscribed
  action subTimerFires: bool = all {
    isReady,
    subTimer,
    st' = if (st == AWAITING_PARTNER or st == AWAITING_SUBSCRIPTION) FAILED else st,
    expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = false, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:374-383 — demand redelivery resends the same cumulative value in Running only
  action redeliverDemand: bool = all {
    isReady,
    redeliveryTimer,
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = (st == RUNNING),
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:385-402 — termination deadline
  action termTimerFires: bool = all {
    isReady,
    termTimer,
    st' = FAILED, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = false,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // SourceRefImpl.scala:404-416 — cancellation deadline (scheduled with subscriptionTimeout, line 479)
  action cancelTimerFires: bool = all {
    isReady,
    cancelTimer,
    st == WAITING_CANCEL_ACK,
    st' = CANCELLED, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = false, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // GraphStage.scala:1654-1658,1966-1975,1986-1992 — after the stage stopped its stage actor is removed and
  // its timers cancelled, so late protocol messages and stale timers are discarded without effect
  action lateMessageDropped: bool = all {
    isTerminal(st),
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  // Single flat-scalar symbolic transition covering all 16 stage actions (with downstreamFinish
  // failure=false/true) without 16-way transition disjunctions or nested 27-field record spreads.
  action step: bool = {
    nondet op = 0.to(16).oneOf()
    val f0 = op == 0 and isReady and not(outAvail) and not(downCancelled)
    val f1 = op == 1 and isReady and (st == AWAITING_PARTNER or (st == AWAITING_SUBSCRIPTION and cumDemand > 0))
    val f2 = op == 2 and isReady and not(partnerFinal) and partnerSent < cumDemand and partnerSent < MAX_ELEMS and
             (st == AWAITING_SUBSCRIPTION or st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED) and
             not(isInvalidSequenceNr(partnerSent, expSeq))
    val f3 = op == 3 and not(isTerminal(st)) and holding
    val f4 = op == 4 and isReady and not(partnerFinal) and st != AWAITING_PARTNER
    val f5 = op == 5 and isReady and not(partnerFinal) and
             (st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED) and
             not(isInvalidSequenceNr(partnerSent, expSeq))
    val f6 = op == 6 and isReady and not(partnerFinal) and
             (st == AWAITING_SUBSCRIPTION or st == RUNNING or st == WAITING_CANCEL_ACK or st == UPSTREAM_TERMINATED)
    val f7 = op == 7 and isReady and knowsPartner(st)
    val f8 = op == 8 and isReady and st == WAITING_CANCEL_ACK and cancelSent and not(partnerFinal)
    val f9 = op == 9 and isReady and watching and not(partnerDead) and knowsPartner(st)
    val f10 = (op == 10 or op == 11) and isReady and not(downCancelled)
    val dfFail = op == 11
    val f12 = op == 12 and isReady and subTimer
    val f13 = op == 13 and isReady and redeliveryTimer
    val f14 = op == 14 and isReady and termTimer
    val f15 = op == 15 and isReady and cancelTimer and st == WAITING_CANCEL_ACK
    // Derived intermediate flags for compound transitions f0 (pull), f3 (completeElement), f5 (remoteCompleted), f10 (downstreamFinish)
    val pullPush = f0 and bufUsed > 0
    val pullComplete = f0 and bufUsed == 0 and st == UPSTREAM_COMPLETED
    val pullBuf = if (pullPush) bufUsed - 1 else bufUsed
    val pullSt = if (pullComplete) COMPLETED else st
    val pullAdd = if (f0 and sendsDemand(pullSt)) demandToAdd(pullBuf, remaining) else 0
    val hsAdd = if (f1) demandToAdd(bufUsed, remaining) else 0
    val ceCancel = f3 and st == WAITING_CANCEL_ACK
    val ceEmit = f3 and not(ceCancel) and bufUsed == 0 and outAvail
    val ceOver = f3 and not(ceCancel) and not(ceEmit) and bufUsed == CAP
    val ceBuf = if (f3 and not(ceCancel) and not(ceEmit) and not(ceOver)) bufUsed + 1 else bufUsed
    val ceSt = if (ceOver) FAILED else st
    val ceRem = if (f3 and not(ceCancel)) remaining - 1 else remaining
    val ceAdd = if (f3 and st == RUNNING and sendsDemand(ceSt)) demandToAdd(ceBuf, ceRem) else 0
    val rcRun = f5 and st == RUNNING
    val rcPush = rcRun and bufUsed > 0 and outAvail
    val rcDone = rcRun and bufUsed == 0
    val dfWait = f10 and (st == RUNNING or st == AWAITING_SUBSCRIPTION)
    val dfPartner = f10 and st == AWAITING_PARTNER
    val dfUpDone = f10 and st == UPSTREAM_COMPLETED
    val add = pullAdd + hsAdd + ceAdd
    all {
      st' = if (pullComplete or rcDone) COMPLETED
            else if (f1 or (f2 and st == AWAITING_SUBSCRIPTION)) RUNNING
            else if (ceOver or f4 or f6 or f7 or f14) FAILED
            else if (rcRun) UPSTREAM_COMPLETED
            else if (f5 and st == UPSTREAM_TERMINATED) FAILED
            else if (f8 or f15 or dfPartner) CANCELLED
            else if (f9) UPSTREAM_TERMINATED
            else if (dfWait) WAITING_CANCEL_ACK
            else if (dfUpDone) (if (dfFail) FAILED else COMPLETED)
            else if (f10 and bufUsed == 0) FAILED
            else if (f12 and (st == AWAITING_PARTNER or st == AWAITING_SUBSCRIPTION)) FAILED
            else st,
      expSeq' = if (f2 or f5) expSeq + 1 else expSeq,
      partnerSent' = if (f2) partnerSent + 1 else partnerSent,
      cumDemand' = cumDemand + add,
      remaining' = ceRem + add,
      bufUsed' = if (pullPush or rcPush) bufUsed - 1
                 else if (f3 and not(ceCancel) and not(ceEmit) and not(ceOver)) bufUsed + 1
                 else if (dfUpDone) 0
                 else bufUsed,
      outAvail' = if (f0) not(pullPush)
                  else if (ceEmit or rcPush or f10) false
                  else outAvail,
      emitted' = if (pullPush or ceEmit or rcPush) emitted + 1 else emitted,
      dropped' = if (ceCancel or ceOver) dropped + 1
                 else if (dfUpDone) dropped + bufUsed
                 else dropped,
      holding' = if (f2) true else if (f3) false else holding,
      subTimer' = if (f1 or f6 or dfPartner or f12) false else subTimer,
      termTimer' = if (f9) true else if (dfPartner or f14) false else termTimer,
      cancelTimer' = if (dfWait) true else if (f8 or f15) false else cancelTimer,
      redeliveryTimer' = if (f13) (st == RUNNING) else (redeliveryTimer or add > 0),
      watching' = if (f1) true else if (rcRun or dfWait) false else watching,
      partnerFinal' = (partnerFinal or f5 or f6),
      partnerDead' = (partnerDead or f9),
      downCancelled' = (downCancelled or f10),
      cancelSent' = (cancelSent or dfWait),
      cancelWithFailure' = if (f10) dfFail else cancelWithFailure,
      keepDefects,
    }
  }

  // --- Invariants ---
  val noSequenceGap = not(gapAccepted)
  val elementsConserved =
    emitted + bufUsed + dropped + (if (holding) 1 else 0) == partnerSent
  val demandBoundedByBuffer = and {
    bufUsed >= 0,
    bufUsed <= CAP,
    remaining >= 0,
    bufUsed + remaining <= CAP,
    partnerSent <= cumDemand,
  }
  val subscriptionTimeoutNeverFailsRunning = not(subTimeoutFailedRunning)
  val subscriptionTimeoutFailsUnsubscribed = not(timeoutIgnored)
  val cancellingNeverEmits = not(emittedWhileCancelling)
  val cancelExchangeArmsDeadline = (st == WAITING_CANCEL_ACK) implies cancelTimer
  val completionDrainsBuffer = (st == COMPLETED and not(downCancelled)) implies bufUsed == 0
  val terminatedArmsDeadline = (st == UPSTREAM_TERMINATED) implies termTimer
  val impostorRejected = not(impostorAccepted)
  val noEffectAfterTerminal = not(appliedAfterTerminal)
  val noNestedHandling = not(reentered)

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
    isReady,
    st == RUNNING,
    st' = st, expSeq' = expSeq + 2, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = true, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = reentered,
  }

  action bugDemandIgnoresBuffer: bool = all {
    isReady,
    st == RUNNING,
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent,
    cumDemand' = cumDemand + CAP, remaining' = remaining + CAP,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  action bugSubscriptionTimeoutFailsRunning: bool = all {
    isReady,
    st == RUNNING,
    st' = FAILED, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = false, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = true, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = reentered,
  }

  action bugIgnoreSubscriptionTimeout: bool = all {
    isReady,
    subTimer,
    st == AWAITING_PARTNER or st == AWAITING_SUBSCRIPTION,
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = false, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = true,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = reentered,
  }

  action bugEmitWhileCancelling: bool = all {
    not(isTerminal(st)),
    holding,
    st == WAITING_CANCEL_ACK,
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted + 1, dropped' = dropped,
    holding' = false, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = true, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = reentered,
  }

  action bugCompleteWithBufferedElements: bool = all {
    isReady,
    st == RUNNING,
    bufUsed > 0,
    st' = COMPLETED, expSeq' = expSeq + 1, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = true, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  action bugTerminatedWithoutDeadline: bool = all {
    isReady,
    watching,
    knowsPartner(st),
    st' = UPSTREAM_TERMINATED, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand,
    remaining' = remaining, bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = false,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = true,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    keepDefects,
  }

  action bugAcceptImpostor: bool = all {
    isReady,
    knowsPartner(st),
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = true,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = reentered,
  }

  action bugApplyAfterTerminal: bool = all {
    isTerminal(st),
    st' = st, expSeq' = expSeq, partnerSent' = partnerSent + 1, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted + 1, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = true, reentered' = reentered,
  }

  action bugReenterWhileHolding: bool = all {
    not(isTerminal(st)),
    holding,
    partnerSent < cumDemand,
    st' = st, expSeq' = expSeq + 1, partnerSent' = partnerSent + 1, cumDemand' = cumDemand, remaining' = remaining,
    bufUsed' = bufUsed, outAvail' = outAvail, emitted' = emitted, dropped' = dropped,
    holding' = holding, subTimer' = subTimer, termTimer' = termTimer,
    cancelTimer' = cancelTimer, redeliveryTimer' = redeliveryTimer,
    watching' = watching, partnerFinal' = partnerFinal, partnerDead' = partnerDead,
    downCancelled' = downCancelled, cancelSent' = cancelSent, cancelWithFailure' = cancelWithFailure,
    gapAccepted' = gapAccepted, subTimeoutFailedRunning' = subTimeoutFailedRunning, timeoutIgnored' = timeoutIgnored,
    emittedWhileCancelling' = emittedWhileCancelling, impostorAccepted' = impostorAccepted,
    appliedAfterTerminal' = appliedAfterTerminal, reentered' = true,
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
        st == COMPLETED,
        emitted == 2,
        bufUsed == 0,
        expSeq == 3,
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
        st == CANCELLED,
        emitted == 1,
        dropped == 1,
        expSeq == 2,
      })

  run sourceCancelDeadlineTest =
    initWith(true)
      .then(deliverHandshake)
      .then(downstreamFinish(true))
      .then(deliverRemoteCompleted)
      .then(cancelTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, st == CANCELLED, cancelWithFailure })

  run sourceCancelBeforePartnerTest =
    initWith(true)
      .then(downstreamFinish(false))
      .then(lateMessageDropped)
      .expect(and { invariant, st == CANCELLED, not(subTimer), not(termTimer), cumDemand == 0 })

  run sourceSubscriptionTimeoutTest =
    initWith(true)
      .then(subTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, st == FAILED })

  run sourceStaleSubscriptionTimerTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverElement)
      .then(completeElement)
      .then(subTimerFires)
      .then(redeliverDemand)
      .expect(and { invariant, st == RUNNING, emitted == 1, not(subTimer) })

  run sourceTerminatedDeadlineTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverHandshake)
      .then(deliverTerminated)
      .then(deliverElement)
      .then(completeElement)
      .then(termTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, st == FAILED, emitted == 1 })

  run sourceLateFinalSignalAfterTerminatedTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverTerminated)
      .then(deliverRemoteCompleted)
      .expect(and { invariant, st == FAILED })

  run sourceRemoteFailureTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverRemoteFailure)
      .then(lateMessageDropped)
      .expect(and { invariant, st == FAILED })

  run sourceRemoteFailureBeforeHandshakeTest =
    initWith(false)
      .then(downstreamPull)
      .then(deliverRemoteFailure)
      .then(lateMessageDropped)
      .expect(and { invariant, st == FAILED, not(subTimer) })

  run sourceImpostorTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverImpostor)
      .expect(and { invariant, st == FAILED })

  run sourceSequenceGapTest =
    initWith(true)
      .then(deliverHandshake)
      .then(deliverSequenceGap)
      .expect(and { invariant, st == FAILED, emitted == 0 })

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
