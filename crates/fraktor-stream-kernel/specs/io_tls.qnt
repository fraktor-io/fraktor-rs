// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Clean-room Quint specification of the TLS graph stage: the phase machine, TLSClosing
// (EagerClose / IgnoreCancel / IgnoreComplete / IgnoreBoth), draining accepted plaintext on
// output cancellation, inbound truncation reporting, the inline unwrap re-entry bound and
// the transport buffer lifecycle (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:65-842
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:29-90
//   - stream/src/main/scala/org/apache/pekko/stream/SslTlsOptions.scala:94-159
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:94-107
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) plaintext accepted into the user batch but not yet wrapped is drained before the
//       outbound side closes (accepted / batch timer pending),
//   (2) the transport buffers held when the stage stops are returned to the pool once,
//   (3) an unwrap that asks for a wrap re-enters the pump at most MAX_REENTRIES times.
// spec-kind: impl
module io_tls {
  pure val MAX_ACCEPTED = 2
  pure val MAX_REENTRIES = 2

  // TlsPhase in tls_stage_core.rs. Each engine action fixes a TlsEngineStatus and
  // TlsHandshakeStatus input from fraktor-stream-port. The stage chooses the outcome.
  // peerCloseNotify supplies Closed. bufferOverflow supplies BufferOverflow.
  // partialUnderflow and underflowWithPlaintext supply BufferUnderflow.
  // Ok pairs with Finished (handshakeFinished), NeedWrap (unwrapNeedsWrap),
  // NeedUnwrap, NeedTask or NotHandshaking (partialOk and flushToUser).
  pure val BIDIRECTIONAL = 0
  pure val FLUSHING_OUTBOUND = 1
  pure val OUTBOUND_CLOSED = 3
  pure val INBOUND_CLOSED = 4
  pure val TRANSPORT_OUTPUT_CANCELLED = 5
  pure val COMPLETED = 6

  // TlsEngineHelpers.scala:31-35
  pure def shouldReportInboundTruncation(sessionEstablished: bool, inboundClosed: bool, userOutputClosed: bool): bool =
    sessionEstablished and not(inboundClosed) and not(userOutputClosed)

  // TlsEngineHelpers.scala:37-44
  pure def transportOutputCancellationReady(userOutputDemand: bool, transportInputPending: bool,
      sessionEstablished: bool, inboundClosed: bool, userOutputClosed: bool): bool =
    userOutputDemand or not(transportInputPending) or
      not(shouldReportInboundTruncation(sessionEstablished, inboundClosed, userOutputClosed))

  // TlsEngineHelpers.scala:69-84 — a buffer holds a complete record (or a non-TLS prefix)
  pure def hasCompleteTlsRecord(remaining: int, majorVersion: int, contentType: int, packetLength: int, capacity: int): bool =
    if (remaining < 5) false
    else if (majorVersion != 3 or contentType < 20 or contentType > 23) true
    else (packetLength + 5 > capacity) or (remaining >= packetLength + 5)

  // TLS.scala:94-95 — a non-blank system property overrides the configured engine name
  // 1 = the property wins, 0 = the configured value wins
  pure def configuredEngineSource(propertyPresent: bool, propertyBlank: bool): int =
    if (propertyPresent and not(propertyBlank)) 1 else 0

  type TlsState = {
    phase: int,
    ignoreCancel: bool,
    ignoreComplete: bool,
    sessionEstablished: bool,
    accepted: int,
    wrapped: int,
    plaintext: int,
    outboundDone: bool,
    inboundDone: bool,
    closeInboundCalls: int,
    userInDepleted: bool,
    userOutCancelled: bool,
    transportOutCancelled: bool,
    truncationPending: bool,
    truncationReported: bool,
    stageClosed: bool,
    failed: bool,
    reentries: int,
    bufferReleases: int,
  }

  var st: TlsState

  val running: bool = not(st.stageClosed)

  action init: bool = st' = {
    phase: BIDIRECTIONAL, ignoreCancel: false, ignoreComplete: false, sessionEstablished: false,
    accepted: 0, wrapped: 0, plaintext: 0, outboundDone: false, inboundDone: false, closeInboundCalls: 0, userInDepleted: false,
    userOutCancelled: false, transportOutCancelled: false, truncationPending: false,
    truncationReported: false, stageClosed: false, failed: false, reentries: 0, bufferReleases: 0,
  }

  // SslTlsOptions.scala:94-159 — the closing mode is fixed when the stage is created
  action selectIgnoreCancel: bool = all {
    running, st.phase == BIDIRECTIONAL, not(st.sessionEstablished), not(st.ignoreCancel),
    st' = { ...st, ignoreCancel: true },
  }

  action selectIgnoreComplete: bool = all {
    running, st.phase == BIDIRECTIONAL, not(st.sessionEstablished), not(st.ignoreComplete),
    st' = { ...st, ignoreComplete: true },
  }

  // TlsGraphStage.scala:591-612 — the handshake finishes and plaintext is allowed
  action handshakeFinished: bool = all {
    running, st.phase == BIDIRECTIONAL, not(st.sessionEstablished),
    st' = { ...st, sessionEstablished: true, reentries: 0 },
  }

  // TlsGraphStage.scala:857-871 — plaintext is accepted into the user batch
  action userPush: bool = all {
    running, st.sessionEstablished, not(st.userInDepleted), not(st.outboundDone),
    st.phase == BIDIRECTIONAL or (st.phase == INBOUND_CLOSED and st.ignoreCancel), st.accepted < MAX_ACCEPTED,
    st' = { ...st, accepted: st.accepted + 1 },
  }

  // TlsGraphStage.scala:447-477 — the accepted batch is wrapped into cipher bytes
  action wrapAccepted: bool = all {
    running, st.accepted > 0, not(st.transportOutCancelled), not(st.outboundDone),
    st.phase == BIDIRECTIONAL or st.phase == INBOUND_CLOSED,
    st' = { ...st, accepted: st.accepted - 1, wrapped: st.wrapped + 1 },
  }

  // TlsGraphStage.scala:873-878 — the plaintext input completes
  action userInFinish: bool = all {
    running, not(st.userInDepleted),
    st' = { ...st, userInDepleted: true },
  }

  // TlsGraphStage.scala:263-265, 398-408 — a drained, finished user input closes the outbound side
  // unless IgnoreComplete keeps it open while the inbound side is still open; with the inbound
  // side already closed (InboundClosed phase or close_notify received) the stage moves on to completion
  action closeOutboundOnUserFinish: bool = all {
    running, st.userInDepleted, st.accepted == 0,
    st.phase == BIDIRECTIONAL or (st.phase == INBOUND_CLOSED and st.ignoreCancel),
    st' = { ...st,
            outboundDone: st.phase == INBOUND_CLOSED or st.inboundDone or not(st.ignoreComplete),
            phase: if (st.inboundDone) COMPLETED else OUTBOUND_CLOSED },
  }

  // TlsGraphStage.scala:359-373 — the plaintext output cancels: IgnoreCancel keeps going,
  // accepted plaintext is drained first, otherwise the outbound side closes
  action userOutCancel: bool = all {
    running, not(st.userOutCancelled), st.phase == BIDIRECTIONAL,
    if (st.ignoreCancel)
      st' = { ...st, userOutCancelled: true, phase: INBOUND_CLOSED }
    else if (st.sessionEstablished and st.accepted > 0)
      st' = { ...st, userOutCancelled: true, phase: INBOUND_CLOSED }
    else
      st' = { ...st, userOutCancelled: true, phase: FLUSHING_OUTBOUND, outboundDone: true },
  }

  // TlsGraphStage.scala:374-379, 423-424 — once drained, the cancelled side closes outbound
  action drainFinished: bool = all {
    running, st.phase == INBOUND_CLOSED, st.userOutCancelled, not(st.ignoreCancel), st.accepted == 0,
    st' = { ...st, phase: FLUSHING_OUTBOUND, outboundDone: true },
  }

  // TlsGraphStage.scala:246-248, 341-347 — close_notify is flushed and the pump finishes
  action flushCloseNotify: bool = all {
    running, st.phase == FLUSHING_OUTBOUND,
    st' = { ...st, phase: COMPLETED },
  }

  // TlsGraphStage.scala:256-262 — the peer close_notify ends the inbound side
  action peerCloseNotify: bool = all {
    running, not(st.inboundDone), st.phase != COMPLETED, st.phase != TRANSPORT_OUTPUT_CANCELLED,
    // TlsGraphStage.scala:256-262, 341-347 — in OutboundClosed a closed inbound side runs
    // completeOrFlush: completed when the outbound side is done, otherwise flush close_notify
    st' = { ...st, inboundDone: true, reentries: 0,
            outboundDone: st.outboundDone or st.phase == OUTBOUND_CLOSED,
            phase: if (st.phase == OUTBOUND_CLOSED) (if (st.outboundDone) COMPLETED else FLUSHING_OUTBOUND)
                   else st.phase },
  }

  // Transport EOF after the handshake. Without close_notify the engine rejects close_inbound.
  action transportInFinish: bool = all {
    running, st.sessionEstablished, not(st.userOutCancelled), st.accepted == 0,
    st.phase == BIDIRECTIONAL or st.phase == OUTBOUND_CLOSED,
    if (st.inboundDone) st' = st
    else st' = { ...st, closeInboundCalls: st.closeInboundCalls + 1, truncationReported: true,
                 outboundDone: true, phase: if (not(st.outboundDone)) FLUSHING_OUTBOUND else COMPLETED },
  }

  // TlsGraphStage.scala:409-410 — the transport output cancels
  action transportOutCancel: bool = all {
    running, not(st.transportOutCancelled), st.phase != COMPLETED,
    st' = { ...st, transportOutCancelled: true, phase: TRANSPORT_OUTPUT_CANCELLED },
  }

  // TlsGraphStage.scala:235-240, 758-761 — the cancelled transport reports truncation if due
  action runTransportOutputCancelled: bool = all {
    running, st.phase == TRANSPORT_OUTPUT_CANCELLED,
    st' = { ...st, phase: COMPLETED,
            truncationPending: shouldReportInboundTruncation(st.sessionEstablished, st.inboundDone, st.userOutCancelled) },
  }

  // TlsGraphStage.scala:763-769 — a plaintext output cancelled while the truncation report waits
  // drops the report and lets the stage complete
  action cancelWhileTruncationPending: bool = all {
    running, st.phase == COMPLETED, st.truncationPending, not(st.userOutCancelled),
    st' = { ...st, userOutCancelled: true, truncationPending: false },
  }

  // TlsGraphStage.scala:763-769 — SessionTruncated is delivered before the output completes
  action deliverTruncation: bool = all {
    running, st.truncationPending, not(st.userOutCancelled),
    st' = { ...st, truncationPending: false, truncationReported: true },
  }

  // TlsGraphStage.scala:771-789, 791-793 — the stage completes when nothing is pending and
  // postStop returns the buffers
  action completeStage: bool = all {
    running, st.phase == COMPLETED, not(st.truncationPending),
    st' = { ...st, stageClosed: true, bufferReleases: st.bufferReleases + 1 },
  }

  // TlsGraphStage.scala:719-729, 791-793 — a failure closes the stage and returns the buffers
  action failTls: bool = all {
    running,
    st' = { ...st, failed: true, stageClosed: true, accepted: 0, truncationPending: false,
            bufferReleases: st.bufferReleases + 1 },
  }

  // TlsGraphStage.scala:512-522 — an unwrap that needs a wrap re-enters the pump; past the
  // bound the stage fails ("Stuck in unwrap loop")
  action unwrapNeedsWrap: bool = all {
    running, st.phase != COMPLETED,
    if (st.reentries + 1 > MAX_REENTRIES)
      st' = { ...st, failed: true, stageClosed: true, accepted: 0, truncationPending: false,
              bufferReleases: st.bufferReleases + 1 }
    else
      st' = { ...st, reentries: st.reentries + 1 },
  }

  // TlsGraphStage.scala:679-685 — flushing resets re-entry even when cancellation suppresses delivery.
  action flushToUser: bool = all {
    running, st.reentries > 0,
    st' = { ...st, reentries: 0, plaintext: if (st.userOutCancelled) st.plaintext else st.plaintext + 1 },
  }

  // TlsGraphStage.scala:376-560. The first unwrap consumes one of two bytes
  // without output. Only Ok lets the pump unwrap the second byte immediately.
  val canUnwrap = running and st.phase == BIDIRECTIONAL and not(st.inboundDone)
  action deliverPlaintext: bool = all {
    canUnwrap,
    st' = { ...st, reentries: 0, plaintext: st.plaintext + 1 },
  }

  action partialOk: bool = deliverPlaintext
  action partialUnderflow: bool = all { canUnwrap, st' = { ...st, reentries: 0 } }

  // BufferUnderflow still delivers any plaintext the engine produced.
  action underflowWithPlaintext: bool = deliverPlaintext
  action bufferOverflow: bool = all { canUnwrap, failTls }

  // Ok with NeedUnwrap or NeedTask flushes plaintext without finishing the handshake.
  action needUnwrap: bool = deliverPlaintext
  action needTask: bool = deliverPlaintext

  action idle: bool = st' = st

  action step: bool = any {
    selectIgnoreCancel,
    selectIgnoreComplete,
    handshakeFinished,
    userPush,
    wrapAccepted,
    userInFinish,
    closeOutboundOnUserFinish,
    userOutCancel,
    drainFinished,
    flushCloseNotify,
    peerCloseNotify,
    transportInFinish,
    transportOutCancel,
    runTransportOutputCancelled,
    deliverTruncation,
    cancelWhileTruncationPending,
    completeStage,
    failTls,
    unwrapNeedsWrap,
    flushToUser,
    partialOk,
    partialUnderflow,
    underflowWithPlaintext,
    bufferOverflow,
    needUnwrap,
    needTask,
    idle,
  }

  // --- Invariants ---
  val acceptedPlaintextDrainedBeforeClose = (st.outboundDone and not(st.failed)) implies st.accepted == 0
  val ignoreCancelKeepsOutboundOpen =
    (st.ignoreCancel and st.userOutCancelled and not(st.userInDepleted) and not(st.failed)
      and not(st.transportOutCancelled)) implies not(st.outboundDone)
  val ignoreCompleteKeepsOutboundOpen =
    (st.ignoreComplete and st.phase == OUTBOUND_CLOSED and not(st.userOutCancelled)) implies not(st.outboundDone)
  val truncationOnlyForEstablishedSession = (st.truncationPending or st.truncationReported) implies st.sessionEstablished
  val noCompletionWithPendingTruncation = (st.stageClosed and not(st.failed)) implies not(st.truncationPending)
  val closeInboundAttemptReportsTruncation = st.closeInboundCalls == 0 or st.truncationReported
  val buffersReleasedOnce = st.bufferReleases <= 1 and (st.stageClosed implies st.bufferReleases == 1)
  val reentriesBounded = st.reentries <= MAX_REENTRIES

  val invariant = and {
    acceptedPlaintextDrainedBeforeClose,
    ignoreCancelKeepsOutboundOpen,
    ignoreCompleteKeepsOutboundOpen,
    truncationOnlyForEstablishedSession,
    noCompletionWithPendingTruncation,
    buffersReleasedOnce,
    st.closeInboundCalls <= 1,
    closeInboundAttemptReportsTruncation,
    reentriesBounded,
  }

  // --- Negative-control bug actions ---
  action bugCloseOutboundDroppingAccepted: bool = all {
    running, st.phase == BIDIRECTIONAL, not(st.userOutCancelled), st.accepted > 0,
    st' = { ...st, userOutCancelled: true, phase: FLUSHING_OUTBOUND, outboundDone: true },
  }

  action bugIgnoreCancelClosesOutbound: bool = all {
    running, st.ignoreCancel, st.phase == BIDIRECTIONAL, not(st.userOutCancelled), not(st.userInDepleted),
    st' = { ...st, userOutCancelled: true, phase: FLUSHING_OUTBOUND, outboundDone: true },
  }

  action bugIgnoreCompleteClosesOutbound: bool = all {
    running, st.ignoreComplete, st.phase == BIDIRECTIONAL, st.userInDepleted, st.accepted == 0,
    st' = { ...st, phase: OUTBOUND_CLOSED, outboundDone: true },
  }

  action bugTruncationBeforeHandshake: bool = all {
    running, st.phase == TRANSPORT_OUTPUT_CANCELLED, not(st.sessionEstablished),
    st' = { ...st, phase: COMPLETED, truncationPending: true },
  }

  action bugCompleteWithPendingTruncation: bool = all {
    running, st.phase == COMPLETED, st.truncationPending,
    st' = { ...st, stageClosed: true, bufferReleases: st.bufferReleases + 1 },
  }

  action bugReleaseBuffersTwice: bool = all {
    st.stageClosed,
    st' = { ...st, bufferReleases: st.bufferReleases + 1 },
  }

  action bugUnboundedUnwrapReentry: bool = all {
    running, st.reentries == MAX_REENTRIES,
    st' = { ...st, reentries: st.reentries + 1 },
  }

  action mutantStep: bool = any { step, bugCloseOutboundDroppingAccepted }

  // --- Positive witness runs ---
  run eagerCloseDrainsAcceptedPlaintextTest =
    init
      .then(handshakeFinished)
      .then(userPush)
      .then(userPush)
      .then(userOutCancel)
      .then(wrapAccepted)
      .then(wrapAccepted)
      .then(drainFinished)
      .then(flushCloseNotify)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.wrapped == 2, st.bufferReleases == 1 })

  run ignoreCancelKeepsSendingTest =
    init
      .then(selectIgnoreCancel)
      .then(handshakeFinished)
      .then(userOutCancel)
      .then(userPush)
      .then(wrapAccepted)
      .expect(and { invariant, not(st.outboundDone), st.wrapped == 1, st.phase == INBOUND_CLOSED })

  run transportEofFirstTest =
    init.then(handshakeFinished).then(transportInFinish)
      .then(flushCloseNotify).then(completeStage)
      .expect(and { invariant, st.truncationReported, st.closeInboundCalls == 1, st.stageClosed })

  run transportEofAfterLocalCloseTest =
    init.then(handshakeFinished).then(userInFinish).then(closeOutboundOnUserFinish)
      .then(transportInFinish).then(completeStage)
      .expect(and { invariant, st.truncationReported, st.closeInboundCalls == 1, st.stageClosed })

  run transportEofAfterPeerCloseTest =
    init.then(handshakeFinished).then(peerCloseNotify).then(transportInFinish)
      .then(userInFinish).then(closeOutboundOnUserFinish).then(completeStage)
      .expect(and { invariant, not(st.truncationReported), st.closeInboundCalls == 0, st.stageClosed })

  run userFinishClosesOutboundTest =
    init
      .then(handshakeFinished)
      .then(userPush)
      .then(wrapAccepted)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(peerCloseNotify)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.outboundDone, st.inboundDone })

  run ignoreCompleteKeepsOutboundTest =
    init
      .then(selectIgnoreComplete)
      .then(handshakeFinished)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .expect(and { invariant, not(st.outboundDone), st.phase == OUTBOUND_CLOSED })

  run ignoreCompletePeerCloseAfterUserFinishTest =
    init
      .then(selectIgnoreComplete)
      .then(handshakeFinished)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(peerCloseNotify)
      .then(flushCloseNotify)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.outboundDone, st.inboundDone })

  run transportCancelReportsTruncationTest =
    init
      .then(handshakeFinished)
      .then(transportOutCancel)
      .then(runTransportOutputCancelled)
      .then(deliverTruncation)
      .then(completeStage)
      .expect(and {
        invariant,
        st.truncationReported,
        st.stageClosed,
        shouldReportInboundTruncation(true, false, false),
        not(shouldReportInboundTruncation(false, false, false)),
        transportOutputCancellationReady(false, false, true, false, false),
        not(transportOutputCancellationReady(false, true, true, false, false)),
      })

  run transportCancelBeforeHandshakeTest =
    init
      .then(transportOutCancel)
      .then(runTransportOutputCancelled)
      .then(completeStage)
      .expect(and {
        invariant,
        not(st.truncationReported),
        st.stageClosed,
        hasCompleteTlsRecord(10, 3, 23, 5, 64),
        not(hasCompleteTlsRecord(8, 3, 23, 5, 64)),
        hasCompleteTlsRecord(5, 1, 23, 100, 64),
        hasCompleteTlsRecord(5, 3, 23, 100, 64),
        not(hasCompleteTlsRecord(4, 3, 23, 0, 64)),
      })

  run ignoreCancelThenUserFinishClosesOutboundTest =
    init
      .then(selectIgnoreCancel)
      .then(handshakeFinished)
      .then(userOutCancel)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(peerCloseNotify)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.outboundDone })

  run peerCloseBeforeUserFinishCompletesTest =
    init
      .then(handshakeFinished)
      .then(peerCloseNotify)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.phase == COMPLETED })

  run ignoreCompletePeerCloseFirstTest =
    init
      .then(selectIgnoreComplete)
      .then(handshakeFinished)
      .then(peerCloseNotify)
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, st.outboundDone, st.inboundDone })

  run cancelWhileTruncationPendingTest =
    init
      .then(handshakeFinished)
      .then(transportOutCancel)
      .then(runTransportOutputCancelled)
      .then(cancelWhileTruncationPending)
      .then(completeStage)
      .expect(and { invariant, st.stageClosed, not(st.truncationReported) })

  run unwrapReentryBoundTest =
    init
      .then(unwrapNeedsWrap)
      .then(unwrapNeedsWrap)
      .then(unwrapNeedsWrap)
      .expect(and { invariant, st.failed, st.bufferReleases == 1 })

  run unwrapReentryResetTest =
    init
      .then(unwrapNeedsWrap)
      .then(flushToUser)
      .then(unwrapNeedsWrap)
      .then(handshakeFinished)
      .expect(and { invariant, not(st.failed), st.reentries == 0 })

  run unwrapResetAfterCancelTest =
    init
      .then(selectIgnoreCancel)
      .then(handshakeFinished)
      .then(userOutCancel)
      .then(unwrapNeedsWrap)
      .then(flushToUser)
      .expect(and { invariant, st.phase == INBOUND_CLOSED, st.reentries == 0, st.plaintext == 0 })

  run partialOkTest =
    init
      .then(partialOk)
      .expect(invariant and st.plaintext == 1)

  run partialUnderflowTest =
    init
      .then(unwrapNeedsWrap)
      .then(partialUnderflow)
      .expect(invariant and st.plaintext == 0 and st.reentries == 0)

  run underflowWithPlaintextTest =
    init
      .then(underflowWithPlaintext)
      .expect(invariant and st.plaintext == 1)

  run bufferOverflowTest =
    init
      .then(handshakeFinished)
      .then(userPush)
      .then(bufferOverflow)
      .expect(invariant and st.failed and st.accepted == 0 and st.stageClosed)

  run needUnwrapTest =
    init
      .then(unwrapNeedsWrap)
      .then(needUnwrap)
      .expect(invariant and not(st.sessionEstablished) and st.reentries == 0 and st.plaintext == 1)

  run needTaskTest =
    init
      .then(unwrapNeedsWrap)
      .then(needTask)
      .expect(invariant and not(st.sessionEstablished) and st.reentries == 0 and st.plaintext == 1)

  run peerClosePhaseTest =
    init
      .then(userInFinish)
      .then(closeOutboundOnUserFinish)
      .then(peerCloseNotify)
      .expect(invariant and st.phase == COMPLETED)

  run engineSelectionTest =
    init
      .then(failTls)
      .expect(and {
        invariant,
        st.failed,
        configuredEngineSource(true, false) == 1,
        configuredEngineSource(true, true) == 0,
        configuredEngineSource(false, false) == 0,
      })

  // --- Negative-control runs ---
  action bugCompleteBeforeFlush: bool =
    st' = { ...st, closeInboundCalls: 1, truncationReported: true, outboundDone: true, phase: COMPLETED }

  action bugCloseAfterPeerNotify: bool = st' = { ...st, closeInboundCalls: 1 }

  run bugCompleteBeforeFlushTest =
    init.then(handshakeFinished).then(bugCompleteBeforeFlush)

  run bugCloseAfterPeerNotifyTest =
    init.then(handshakeFinished).then(peerCloseNotify).then(bugCloseAfterPeerNotify)

  run bugCloseOutboundDroppingAcceptedTest =
    init
      .then(handshakeFinished)
      .then(userPush)
      .then(bugCloseOutboundDroppingAccepted)
      .expect(not(acceptedPlaintextDrainedBeforeClose) and not(invariant))

  run bugIgnoreCancelClosesOutboundTest =
    init
      .then(selectIgnoreCancel)
      .then(handshakeFinished)
      .then(bugIgnoreCancelClosesOutbound)
      .expect(not(ignoreCancelKeepsOutboundOpen) and not(invariant))

  run bugIgnoreCompleteClosesOutboundTest =
    init
      .then(selectIgnoreComplete)
      .then(userInFinish)
      .then(bugIgnoreCompleteClosesOutbound)
      .expect(not(ignoreCompleteKeepsOutboundOpen) and not(invariant))

  run bugTruncationBeforeHandshakeTest =
    init
      .then(transportOutCancel)
      .then(bugTruncationBeforeHandshake)
      .expect(not(truncationOnlyForEstablishedSession) and not(invariant))

  run bugCompleteWithPendingTruncationTest =
    init
      .then(handshakeFinished)
      .then(transportOutCancel)
      .then(runTransportOutputCancelled)
      .then(bugCompleteWithPendingTruncation)
      .expect(not(noCompletionWithPendingTruncation) and not(invariant))

  run bugReleaseBuffersTwiceTest =
    init
      .then(failTls)
      .then(bugReleaseBuffersTwice)
      .expect(not(buffersReleasedOnce) and not(invariant))

  run bugUnboundedUnwrapReentryTest =
    init
      .then(unwrapNeedsWrap)
      .then(unwrapNeedsWrap)
      .then(bugUnboundedUnwrapReentry)
      .expect(not(reentriesBounded) and not(invariant))
}
