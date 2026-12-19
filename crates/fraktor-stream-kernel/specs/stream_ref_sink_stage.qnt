// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the SinkRef sending stage
// (SinkRefStageImpl: partner discovery, cumulative demand, sequenced sends,
// completion before the partner connected, awaiting partner termination,
// partner cancellation with Ack, subscription timeout)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// SinkRefStage.termination maps SinkRefState to st, awaiting and termTimer.
// The stop command distinguishes completion, failure and cancellation.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/SinkRefImpl.scala:34-346
//   - stream/src/main/scala/org/apache/pekko/stream/impl/streamref/StreamRefsProtocol.scala:24-87
//
// Rust-specific abnormal transitions (owner-approved 2026-12-10 checklist):
//   (1) in-flight: a final signal or a demand may still arrive after Terminated
//       overtook it on the system-message lane (SinkRefImpl.scala:179-192).
//   (2) queued then dropped: once the stage is terminal (subscription timeout,
//       partner death, partner cancel) late demand and timers have no effect.
//   (3) re-entry: onPush advances the consumed counter before the send and the
//       tryPull that may re-enter onPush (SinkRefImpl.scala:233-238,269-273).
module stream_ref_sink_stage {
  pure val MAX_DEMAND = 3
  pure val MAX_ELEMS = 3

  pure val ACTIVE = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val CANCELLED = 3

  // outcome of upstream or of the final signal: 0 none, 1 success, 2 failure
  pure val NONE = 0
  pure val SUCCESS = 1
  pure val FAILURE = 2

  // SinkRefImpl.scala:198-200 — only a larger cumulative demand replaces the received one
  pure def mergeCumulativeDemand(received: int, incoming: int): int =
    if (received < incoming) incoming else received

  // SinkRefImpl.scala:240-243 — tryPull predicate
  pure def shouldPull(consumed: int, received: int, pulled: bool, closed: bool): bool =
    consumed < received and not(pulled) and not(closed)

  // StreamRefsProtocol.scala:75-77 — CumulativeDemand must be positive
  pure def isValidCumulativeDemand(seqNr: int): bool = seqNr > 0

  type SinkStage = {
    st: int,
    partnerKnown: bool,
    subTimer: bool,
    termTimer: bool,
    demandRecv: int,
    consumed: int,
    pulled: bool,
    upClosed: bool,
    pendingOutcome: int,
    awaiting: int,
    finalSent: bool,
    finalSeq: int,
    partnerTerminated: bool,
    partnerSignalled: bool,
    ackSent: bool,
    subTimeoutFired: bool,
    demandDecreased: bool,
    dupSeq: bool,
    sentAfterTerminal: bool,
    timeoutIgnored: bool,
  }

  var k: SinkStage

  pure def initial(origin: bool): SinkStage = {
    st: ACTIVE,
    // SinkRefImpl.scala:138-161 — with an initial partner the handshake is sent in preStart,
    // otherwise the subscription timer is armed
    partnerKnown: not(origin),
    subTimer: origin,
    termTimer: false,
    demandRecv: 0,
    consumed: 0,
    pulled: false,
    upClosed: false,
    pendingOutcome: NONE,
    awaiting: NONE,
    finalSent: false,
    finalSeq: 0,
    partnerTerminated: false,
    partnerSignalled: false,
    ackSent: false,
    subTimeoutFired: false,
    demandDecreased: false,
    dupSeq: false,
    sentAfterTerminal: false,
    timeoutIgnored: false,
  }

  pure def tryPull(x: SinkStage): SinkStage =
    if (shouldPull(x.consumed, x.demandRecv, x.pulled, x.upClosed)) { ...x, pulled: true } else x

  // SinkRefImpl.scala:305-337 — observeAndValidateSender: first sender becomes the partner,
  // the handshake is sent, the subscription timer cancelled, and a pending outcome replayed
  pure def connect(x: SinkStage): SinkStage =
    if (x.partnerKnown) x
    else if (x.pendingOutcome == NONE)
      { ...x, partnerKnown: true, subTimer: false }
    else
      { ...x, partnerKnown: true, subTimer: false, finalSent: true, finalSeq: x.consumed, awaiting: x.pendingOutcome }

  pure def active(x: SinkStage): bool = x.st == ACTIVE

  action initWith(origin: bool): bool = k' = initial(origin)

  action init: bool = {
    nondet origin = Set(true, false).oneOf()
    initWith(origin)
  }

  // SinkRefImpl.scala:194-207 — CumulativeDemand (may be re-delivered or arrive late)
  action receiveDemand(d: int): bool = all {
    active(k),
    isValidCumulativeDemand(d),
    d <= MAX_DEMAND,
    val y = connect(k)
    k' = tryPull({ ...y, demandRecv: mergeCumulativeDemand(y.demandRecv, d) }),
  }

  // SinkRefImpl.scala:233-238,269-273 — onPush: consumed advances before the send and before tryPull
  action upstreamPush: bool = all {
    active(k),
    k.pulled,
    k.consumed < MAX_ELEMS,
    k' = tryPull({ ...k, consumed: k.consumed + 1, pulled: false }),
  }

  // SinkRefImpl.scala:275-303 — upstream completion or failure
  action upstreamFinish(failure: bool): bool = all {
    active(k),
    not(k.upClosed),
    val outcome = if (failure) FAILURE else SUCCESS
    val y = { ...k, upClosed: true, pulled: false }
    k' = if (k.partnerKnown)
           { ...y, finalSent: true, finalSeq: k.consumed, awaiting: outcome }
         else
           { ...y, pendingOutcome: outcome },
  }

  // SinkRefImpl.scala:209-227 — the partner cancelled or failed downstream.
  // observeAndValidateSender is not called here; when finishedWithAwaitingPartnerTermination is empty,
  // cancelStage stops the stage (cancelling timers including subTimer/termTimer) and replies Ack.
  action partnerCancel: bool = all {
    active(k),
    not(k.partnerSignalled),
    k' = if (k.awaiting == NONE)
           { ...k, partnerSignalled: true, st: CANCELLED, ackSent: true, subTimer: false, termTimer: false }
         else
           { ...k, partnerSignalled: true },
  }

  // SinkRefImpl.scala:166-192 — Terminated(partner)
  action partnerTerminates: bool = all {
    active(k),
    k.partnerKnown,
    not(k.partnerTerminated),
    val y = { ...k, partnerTerminated: true }
    k' = if (k.awaiting == FAILURE) { ...y, st: FAILED }
         else if (k.awaiting == SUCCESS) { ...y, st: COMPLETED }
         else { ...y, termTimer: true },
  }

  // SinkRefImpl.scala:255-264
  action termTimerFires: bool = all {
    active(k),
    k.termTimer,
    k' = { ...k, st: FAILED, termTimer: false },
  }

  // SinkRefImpl.scala:246-253
  action subTimerFires: bool = all {
    active(k),
    k.subTimer,
    k' = { ...k, st: FAILED, subTimer: false, subTimeoutFired: true },
  }

  // GraphStage.scala:1654-1658,1966-1975,1986-1992 — stage actor removed and timers cancelled after stop
  action lateMessageDropped: bool = all {
    not(active(k)),
    k' = k,
  }

  action step: bool = any {
    { nondet d = 1.to(MAX_DEMAND).oneOf() receiveDemand(d) },
    upstreamPush,
    { nondet failure = Set(true, false).oneOf() upstreamFinish(failure) },
    partnerCancel,
    partnerTerminates,
    termTimerFires,
    subTimerFires,
    lateMessageDropped,
  }

  // --- Invariants ---
  val consumedWithinDemand = k.consumed <= k.demandRecv
  val demandMonotone = not(k.demandDecreased)
  val sequenceNumbersAdvance = not(k.dupSeq) and (k.finalSent implies k.finalSeq <= k.consumed)
  val pendingOutcomeReplayed = (k.partnerKnown and k.pendingOutcome != NONE) implies k.finalSent
  val stopsOnlyAfterPartnerSignal =
    (k.st == COMPLETED implies k.partnerTerminated)
      and ((k.st != ACTIVE) implies (k.partnerTerminated or k.partnerSignalled or k.subTimeoutFired))
  val terminatedWithoutFinalArmsDeadline =
    (k.st == ACTIVE and k.partnerTerminated and k.awaiting == NONE) implies k.termTimer
  val subscriptionTimerOnlyWithoutPartner = k.subTimer implies not(k.partnerKnown)
  val unconnectedTimeoutFails = not(k.timeoutIgnored)
  val partnerCancelAcked = (k.st == CANCELLED) implies k.ackSent
  val noSendAfterTerminal = not(k.sentAfterTerminal)

  val invariant = and {
    consumedWithinDemand,
    demandMonotone,
    sequenceNumbersAdvance,
    pendingOutcomeReplayed,
    stopsOnlyAfterPartnerSignal,
    terminatedWithoutFinalArmsDeadline,
    subscriptionTimerOnlyWithoutPartner,
    unconnectedTimeoutFails,
    partnerCancelAcked,
    noSendAfterTerminal,
  }

  // --- Negative-control bug actions ---
  action bugPushWithoutDemand: bool = all {
    active(k),
    not(k.upClosed),
    k.consumed == k.demandRecv,
    k' = { ...k, consumed: k.consumed + 1 },
  }

  action bugDemandOverwrite: bool = all {
    active(k),
    k.demandRecv > 1,
    k' = { ...k, demandRecv: k.demandRecv - 1, demandDecreased: true },
  }

  action bugSeqNotAdvancedBeforeReentry: bool = all {
    active(k),
    k.pulled,
    k' = { ...k, pulled: k.consumed < k.demandRecv, dupSeq: true },
  }

  action bugDropPendingOutcome: bool = all {
    active(k),
    not(k.partnerKnown),
    k.pendingOutcome != NONE,
    k' = { ...k, partnerKnown: true, subTimer: false },
  }

  action bugStopOnLateDemand: bool = all {
    active(k),
    k.awaiting != NONE,
    k' = { ...k, st: COMPLETED },
  }

  action bugTerminatedWithoutDeadline: bool = all {
    active(k),
    k.partnerKnown,
    not(k.partnerTerminated),
    k.awaiting == NONE,
    k' = { ...k, partnerTerminated: true },
  }

  action bugKeepSubscriptionTimer: bool = all {
    active(k),
    not(k.partnerKnown),
    k' = { ...k, partnerKnown: true },
  }

  action bugIgnoreSubscriptionTimeout: bool = all {
    active(k),
    k.subTimer,
    k' = { ...k, subTimer: false, timeoutIgnored: true },
  }

  action bugCancelWithoutAck: bool = all {
    active(k),
    k.partnerKnown,
    k.awaiting == NONE,
    k' = { ...k, partnerSignalled: true, st: CANCELLED },
  }

  action bugSendAfterTerminal: bool = all {
    not(active(k)),
    k' = { ...k, consumed: k.consumed + 1, demandRecv: k.demandRecv + 1, sentAfterTerminal: true },
  }

  action mutantStep: bool = any { step, bugStopOnLateDemand }

  // --- Positive witness runs ---
  run sinkDemandFlowTest =
    initWith(true)
      .then(receiveDemand(2))
      .then(upstreamPush)
      .then(receiveDemand(1))
      .then(upstreamPush)
      .then(upstreamFinish(false))
      .then(partnerTerminates)
      .then(lateMessageDropped)
      .expect(and {
        invariant,
        k.st == COMPLETED,
        k.consumed == 2,
        k.finalSeq == 2,
        k.demandRecv == 2,
        mergeCumulativeDemand(3, 2) == 3,
        mergeCumulativeDemand(1, 2) == 2,
        shouldPull(0, 1, false, false),
        not(shouldPull(1, 1, false, false)),
        not(shouldPull(0, 1, true, false)),
        not(shouldPull(0, 1, false, true)),
        not(isValidCumulativeDemand(0)),
      })

  run sinkEagerDemandAfterCompleteTest =
    initWith(false)
      .then(receiveDemand(3))
      .then(upstreamPush)
      .then(upstreamPush)
      .then(upstreamFinish(false))
      .then(receiveDemand(3))
      .then(partnerTerminates)
      .expect(and { invariant, k.st == COMPLETED, k.consumed == 2, k.finalSeq == 2 })

  run sinkCompletedBeforeConnectTest =
    initWith(true)
      .then(upstreamFinish(true))
      .then(receiveDemand(1))
      .then(partnerTerminates)
      .expect(and { invariant, k.st == FAILED, k.finalSent, k.finalSeq == 0, not(k.subTimer) })

  run sinkSubscriptionTimeoutTest =
    initWith(true)
      .then(subTimerFires)
      .then(lateMessageDropped)
      .expect(and { invariant, k.st == FAILED, k.consumed == 0 })

  run sinkRemoteCancelTest =
    initWith(false)
      .then(receiveDemand(2))
      .then(upstreamPush)
      .then(partnerCancel)
      .then(lateMessageDropped)
      .expect(and { invariant, k.st == CANCELLED, k.ackSent, k.consumed == 1 })

  run sinkRemoteCancelBeforeDemandTest =
    initWith(true)
      .then(partnerCancel)
      .then(lateMessageDropped)
      .expect(and { invariant, k.st == CANCELLED, k.ackSent, not(k.subTimer), k.consumed == 0 })

  run sinkPartnerTerminatedDeadlineTest =
    initWith(false)
      .then(receiveDemand(1))
      .then(partnerTerminates)
      .then(partnerCancel)
      .expect(and { invariant, k.st == CANCELLED })

  run sinkPartnerTerminatedTimeoutTest =
    initWith(false)
      .then(receiveDemand(1))
      .then(partnerTerminates)
      .then(termTimerFires)
      .expect(and { invariant, k.st == FAILED })

  // --- Negative-control runs ---
  run bugPushWithoutDemandTest =
    initWith(false)
      .then(bugPushWithoutDemand)
      .expect(not(consumedWithinDemand) and not(invariant))

  run bugDemandOverwriteTest =
    initWith(false)
      .then(receiveDemand(3))
      .then(bugDemandOverwrite)
      .expect(not(demandMonotone) and not(invariant))

  run bugSeqNotAdvancedBeforeReentryTest =
    initWith(false)
      .then(receiveDemand(2))
      .then(bugSeqNotAdvancedBeforeReentry)
      .expect(not(sequenceNumbersAdvance) and not(invariant))

  run bugDropPendingOutcomeTest =
    initWith(true)
      .then(upstreamFinish(false))
      .then(bugDropPendingOutcome)
      .expect(not(pendingOutcomeReplayed) and not(invariant))

  run bugStopOnLateDemandTest =
    initWith(false)
      .then(receiveDemand(1))
      .then(upstreamFinish(false))
      .then(bugStopOnLateDemand)
      .expect(not(stopsOnlyAfterPartnerSignal) and not(invariant))

  run bugTerminatedWithoutDeadlineTest =
    initWith(false)
      .then(bugTerminatedWithoutDeadline)
      .expect(not(terminatedWithoutFinalArmsDeadline) and not(invariant))

  run bugKeepSubscriptionTimerTest =
    initWith(true)
      .then(bugKeepSubscriptionTimer)
      .expect(not(subscriptionTimerOnlyWithoutPartner) and not(invariant))

  run bugIgnoreSubscriptionTimeoutTest =
    initWith(true)
      .then(bugIgnoreSubscriptionTimeout)
      .expect(not(unconnectedTimeoutFails) and not(invariant))

  run bugCancelWithoutAckTest =
    initWith(false)
      .then(bugCancelWithoutAck)
      .expect(not(partnerCancelAcked) and not(invariant))

  run bugSendAfterTerminalTest =
    initWith(true)
      .then(subTimerFires)
      .then(bugSendAfterTerminal)
      .expect(not(noSendAfterTerminal) and not(invariant))
}
