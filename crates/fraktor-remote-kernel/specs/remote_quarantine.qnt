// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_quarantine {
  // ArteryTransport.scala:108-229,961-991, Association.scala:289-341,399-411,549-678,1210-1263,
  // and InboundQuarantineCheck.scala:43-83. One address, two UIDs, and three inbound lanes.
  // A stop tick is the stop-quarantined-after-idle callback. Two unused ticks stand for the
  // registry's remove-quarantined-association-after deadline; the timers have separate effects.
  type Lane = Control | Ordinary | Large
  type Kind = Payload | Heartbeat | Quarantined
  type Packet = { uid: int, lane: Lane, kind: Kind, propagateHarmless: bool }
  type OriginPolicy = { known: bool, marked: bool, harmless: bool }
  type Origin = CurrentAssociation | RemovedAssociation(OriginPolicy)
  type Envelope = { packet: Packet, origin: Origin }
  type Frame = NoFrame | PendingFrame(Envelope)
  // Every mode except Normal exists only for the mutation checks; RequireKnownOrigin drops
  // pre-handshake envelopes, which InboundQuarantineCheck.scala:74-76 forwards.
  type CheckMode = Normal | BypassMarker | BypassReplyRules | UseReplacement | RequireKnownOrigin
  type Notice = NoNotice | PendingNotice(int) | PublishingNotice({ uid: int, harmless: bool })
  type Streams = Active | Idle | Removed
  type Outcome =
    | NoOutcome | OrdinarySent(int) | ProbeSent | ControlSent | SendDropped
    | Checked({ envelope: Envelope, delivered: bool, replied: bool })
    | NoticeHandled({ addressMatches: bool, localUid: int, targetUid: int, published: bool })
  type Association = {
    uid: int, incarnation: int, known: Set[int], quarantined: Set[int], harmless: Set[int],
    retained: Set[int], streams: Streams, stopArmed: bool, unusedTicks: int,
    frame: Frame, notice: Notice, outcome: Outcome,
  }

  var association: Association

  pure val removeAfter = 2
  pure val fresh: Association = {
    uid: 0, incarnation: 1, known: Set(), quarantined: Set(), harmless: Set(),
    retained: Set(), streams: Active, stopArmed: false, unusedTicks: 0,
    frame: NoFrame, notice: NoNotice, outcome: NoOutcome,
  }

  pure def gated(a: Association): bool = a.quarantined.contains(a.uid)

  action init = association' = fresh

  // Completing another handshake changes the current UID, while preserving every UID marker.
  action handshakeWith(uid: int, keepMarkers: bool): bool = {
    val a = association
    val changed = a.uid != 0 and a.uid != uid
    all {
      a.streams != Removed,
      association' = {
        ...a, uid: uid, incarnation: if (changed) a.incarnation + 1 else a.incarnation,
        known: a.known.union(Set(uid)), unusedTicks: 0,
        stopArmed: a.stopArmed and not(changed),
        quarantined: if (keepMarkers) a.quarantined else Set(),
        harmless: if (keepMarkers) a.harmless else Set(),
        outcome: NoOutcome,
      },
    }
  }

  action handshake(uid: int): bool = handshakeWith(uid, true)

  action requestQuarantineWith(uid: int, harmless: bool, closeBeforeNotice: bool): bool = {
    val a = association
    val mark = a.streams != Removed and uid != 0 and uid == a.uid and not(gated(a))
    all {
      a.notice == NoNotice,
      association' = if (mark) {
        ...a, retained: a.retained.union(Set(uid)), notice: PendingNotice(uid),
        stopArmed: true, unusedTicks: 0, outcome: NoOutcome,
        quarantined: if (closeBeforeNotice) a.quarantined.union(Set(uid)) else a.quarantined,
        harmless: if (harmless and closeBeforeNotice) a.harmless.union(Set(uid)) else a.harmless,
      } else a,
    }
  }

  action requestQuarantine(uid: int, harmless: bool): bool = requestQuarantineWith(uid, harmless, true)

  action beginNotice = match association.notice {
    | PendingNotice(uid) => association' = {
      ...association, notice: PublishingNotice({ uid: uid, harmless: association.harmless.contains(uid) }),
    }
    | _ => all { false, association' = association }
  }

  pure def sendOrdinary(a: Association, bypassGate: bool): Association =
    if (a.streams != Removed and a.uid != 0 and (bypassGate or not(gated(a))))
      { ...a, streams: Active, outcome: OrdinarySent(a.uid) }
    else { ...a, outcome: SendDropped }

  action offerOrdinary = association' = sendOrdinary(association, false)

  action reentrantOffer(bypassGate: bool): bool = match association.notice {
    | PublishingNotice(_) => association' = sendOrdinary(association, bypassGate)
    | _ => all { false, association' = association }
  }

  action reentrantSend = reentrantOffer(false)

  action finishNotice = match association.notice {
    | PublishingNotice(_) => association' = { ...association, notice: NoNotice }
    | _ => all { false, association' = association }
  }

  action sendProbe = {
    val a = association
    association' = if (a.streams == Removed) { ...a, outcome: SendDropped }
      else { ...a, streams: Active, stopArmed: gated(a), outcome: ProbeSent }
  }

  action sendControl = {
    val a = association
    association' = if (a.streams == Removed) { ...a, outcome: SendDropped }
      else { ...a, streams: Active, stopArmed: gated(a), outcome: ControlSent }
  }

  // A removed instance is detached from the registry, so it parks no new inbound envelope.
  action deferInboundWith(packet: Packet, acceptRemoved: bool): bool = all {
    association.frame == NoFrame,
    association' = if (association.streams != Removed or acceptRemoved)
      { ...association, frame: PendingFrame({ packet: packet, origin: CurrentAssociation }) }
    else association,
  }

  action deferInbound(packet: Packet): bool = deferInboundWith(packet, false)

  pure def currentPolicy(a: Association, uid: int): OriginPolicy = {
    known: a.known.contains(uid), marked: a.quarantined.contains(uid), harmless: a.harmless.contains(uid),
  }

  pure def originPolicy(a: Association, envelope: Envelope): OriginPolicy = match envelope.origin {
    | CurrentAssociation => currentPolicy(a, envelope.packet.uid)
    | RemovedAssociation(policy) => policy
  }

  pure def detachedFrame(a: Association): Frame = match a.frame {
    | PendingFrame(envelope) =>
        if (envelope.origin == CurrentAssociation)
          PendingFrame({ ...envelope, origin: RemovedAssociation(currentPolicy(a, envelope.packet.uid)) })
        else a.frame
    | NoFrame => NoFrame
  }

  pure def canReply(policy: OriginPolicy, packet: Packet): bool =
    packet.kind == Payload and (packet.propagateHarmless or not(policy.harmless))

  // InboundQuarantineCheck.scala:43-77 reads the envelope's association after it leaves the queue
  // and forwards every envelope whose origin UID is not quarantined, including unknown origins.
  action checkInboundWith(mode: CheckMode): bool = match association.frame {
    | PendingFrame(envelope) => {
      val a = association
      val current = currentPolicy(a, envelope.packet.uid)
      val policy = if (mode == UseReplacement) current else originPolicy(a, envelope)
      all {
        mode != UseReplacement or (current.known and envelope.origin != CurrentAssociation),
        association' = {
          ...a, frame: NoFrame, outcome: Checked({
            envelope: envelope,
            delivered: (mode == BypassMarker or not(policy.marked)) and (mode != RequireKnownOrigin or policy.known),
            replied: policy.marked and (mode == BypassReplyRules or canReply(policy, envelope.packet)),
          }),
        },
      }
    }
    | NoFrame => all { false, association' = association }
  }

  action checkInbound = checkInboundWith(Normal)

  // ArteryTransport.scala:591-599 publishes ThisActorSystemQuarantinedEvent only when an inbound
  // Quarantined control notice matches both the local system's address and incarnation UID.
  action receiveQuarantinedNoticeWith(
    addressMatches: bool, localUid: int, targetUid: int, checkAddress: bool, checkUid: bool
  ): bool = {
    val published = (not(checkAddress) or addressMatches) and (not(checkUid) or targetUid == localUid)
    association' = {
      ...association,
      outcome: NoticeHandled({
        addressMatches: addressMatches, localUid: localUid, targetUid: targetUid, published: published,
      }),
    }
  }

  action receiveQuarantinedNotice(addressMatches: bool, localUid: int, targetUid: int): bool =
    receiveQuarantinedNoticeWith(addressMatches, localUid, targetUid, true, true)

  action tickUnused = all {
    association.streams != Removed and association.unusedTicks < removeAfter,
    association' = { ...association, unusedTicks: association.unusedTicks + 1 },
  }

  action stopWith(keepMarkers: bool): bool = {
    val a = association
    all {
      a.streams == Active and a.stopArmed and gated(a),
      association' = {
        ...a, streams: Idle, stopArmed: false, outcome: NoOutcome,
        quarantined: if (keepMarkers) a.quarantined else Set(),
        harmless: if (keepMarkers) a.harmless else Set(),
      },
    }
  }

  action stopIdleLanes = stopWith(true)

  action removeWith(waitForExpiry: bool): bool = {
    val a = association
    all {
      a.streams != Removed and (gated(a) or a.uid == 0),
      not(waitForExpiry) or a.unusedTicks == removeAfter,
      association' = {
        ...fresh, streams: Removed, unusedTicks: a.unusedTicks, frame: detachedFrame(a),
      },
    }
  }

  action removeUnused = removeWith(true)

  action recreate = all {
    association.streams == Removed,
    association' = { ...fresh, frame: association.frame },
  }

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet targetUid = Set(1, 2).oneOf()
    nondet lane = Set(Control, Ordinary, Large).oneOf()
    nondet kind = Set(Payload, Heartbeat, Quarantined).oneOf()
    nondet setting = Bool.oneOf()
    any {
      handshake(uid), requestQuarantine(uid, setting), beginNotice, offerOrdinary, reentrantSend,
      finishNotice, sendProbe, sendControl, deferInbound({ uid: uid, lane: lane, kind: kind, propagateHarmless: setting }),
      checkInbound, receiveQuarantinedNotice(setting, uid, targetUid),
      tickUnused, stopIdleLanes, removeUnused, recreate,
    }
  }

  // Retention is an obligation set by quarantine and discharged only by registry removal.
  val markerLifetime =
    association.quarantined == association.retained and association.harmless.subseteq(association.quarantined)

  val markerInstalledBeforeNotice = match association.notice {
    | PendingNotice(uid) => association.quarantined.contains(uid)
    | PublishingNotice(event) => association.quarantined.contains(event.uid) and
        event.harmless == association.harmless.contains(event.uid)
    | NoNotice => true
  }

  val ordinarySendRespectsGate = match association.outcome {
    | OrdinarySent(uid) => association.streams != Removed and not(association.quarantined.contains(uid))
    | _ => true
  }

  val deliveryRespectsOrigin = match association.outcome {
    | Checked(result) => {
      val policy = originPolicy(association, result.envelope)
      result.delivered == not(policy.marked)
    }
    | _ => true
  }

  val replyRespectsKind = match association.outcome {
    | Checked(result) => {
      val policy = originPolicy(association, result.envelope)
      result.replied == (policy.marked and canReply(policy, result.envelope.packet))
    }
    | _ => true
  }

  val inboundQuarantinedTargetMatches = match association.outcome {
    | NoticeHandled(result) => result.published == (result.addressMatches and result.targetUid == result.localUid)
    | _ => true
  }

  val removalRequiresExpiry =
    association.streams == Removed implies
      association.unusedTicks >= removeAfter and association.known == Set() and not(association.stopArmed)

  val removedInstanceCannotSend =
    association.streams == Removed implies
      Set(NoOutcome, SendDropped).contains(association.outcome) or
        match association.outcome {
          | Checked(result) => result.envelope.origin != CurrentAssociation or not(result.delivered or result.replied)
          | NoticeHandled(_) => true
          | _ => false
        }

  val removedInstanceParksNoInbound =
    association.streams == Removed implies match association.frame {
      | PendingFrame(envelope) => envelope.origin != CurrentAssociation
      | NoFrame => true
    }

  val safetyProperties = and {
    markerLifetime, markerInstalledBeforeNotice, ordinarySendRespectsGate, deliveryRespectsOrigin,
    replyRespectsKind, inboundQuarantinedTargetMatches, removalRequiresExpiry, removedInstanceCannotSend,
    removedInstanceParksNoInbound,
  }

  // Check the clauses together in one solver query.
  val invariant = Set(safetyProperties).forall(holds => holds)

  action mutantEarlyNoticeStep = any { step, requestQuarantineWith(1, false, false) }
  action mutantBypassInboundStep = any { step, checkInboundWith(BypassMarker) }
  action mutantReentrantSendStep = any { step, reentrantOffer(true) }
  action mutantForgetOnStopStep = any { step, stopWith(false) }
  action mutantForgetOnHandshakeStep = any { step, handshakeWith(2, false) }
  action mutantEchoQuarantineStep = any { step, checkInboundWith(BypassReplyRules) }
  action mutantEarlyRemoveStep = any { step, removeWith(false) }
  action mutantUseReplacementAssociationStep = any { step, checkInboundWith(UseReplacement) }
  action mutantAcceptRemovedInboundStep = any { step, deferInboundWith(parkedPacket, true) }
  action mutantDropPreHandshakeInboundStep = any { step, checkInboundWith(RequireKnownOrigin) }
  action mutantPublishWrongUidNoticeStep = any { step, receiveQuarantinedNoticeWith(true, 1, 2, true, false) }
  action mutantPublishWrongAddressNoticeStep = any { step, receiveQuarantinedNoticeWith(false, 1, 1, false, true) }

  pure def packet(uid: int, lane: Lane, kind: Kind, propagate: bool): Packet =
    { uid: uid, lane: lane, kind: kind, propagateHarmless: propagate }

  pure def checked(input: Packet, delivered: bool, replied: bool): Outcome =
    Checked({ envelope: { packet: input, origin: CurrentAssociation }, delivered: delivered, replied: replied })

  action quarantineFirst = init.then(handshake(1)).then(requestQuarantine(1, false))
  action publishFirst = quarantineFirst.then(beginNotice).then(finishNotice)
  action removeFirst = publishFirst.then(tickUnused).then(tickUnused).then(removeUnused)
  pure val parkedPacket = { uid: 1, lane: Ordinary, kind: Payload, propagateHarmless: false }
  action reestablishWithFrameWaiting =
    init.then(handshake(1)).then(deferInbound(parkedPacket)).then(requestQuarantine(1, false))
      .then(tickUnused).then(tickUnused).then(removeUnused).then(recreate).then(handshake(1))

  run onlyMatchingKnownUidTest =
    init.then(requestQuarantine(1, false)).expect(association.notice == NoNotice)
      .then(handshake(1)).then(requestQuarantine(2, true)).expect(association.quarantined == Set())
      .then(requestQuarantine(1, false)).then(beginNotice)
      .expect(association.notice == PublishingNotice({ uid: 1, harmless: false }) and gated(association))
      .then(finishNotice).then(requestQuarantine(1, true))
      .expect(association.notice == NoNotice and association.harmless == Set())

  run probeCannotReleaseSameUidTest =
    publishFirst.then(stopIdleLanes).then(sendProbe).expect(association.outcome == ProbeSent)
      .then(sendControl).expect(association.outcome == ControlSent)
      .then(handshake(1)).then(offerOrdinary)
      .expect(association.incarnation == 1 and gated(association) and association.outcome == SendDropped)

  run newUidReleasesGateButKeepsOldMarkerTest =
    publishFirst.then(handshake(2)).then(offerOrdinary)
      .expect(association.incarnation == 2 and not(association.stopArmed) and association.outcome == OrdinarySent(2))
      .then(deferInbound(packet(1, Control, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Payload, false), false, true))
      .then(deferInbound(packet(1, Ordinary, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, true))
      .then(deferInbound(packet(1, Large, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Large, Payload, false), false, true))
      .then(deferInbound(packet(2, Large, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(2, Large, Payload, false), true, false))

  run inFlightAndReentrantSendAreGatedTest =
    init.then(handshake(1)).then(deferInbound(packet(1, Ordinary, Payload, false)))
      .then(requestQuarantine(1, false)).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, true))
      .then(beginNotice).then(reentrantSend).expect(association.outcome == SendDropped)
      .then(finishNotice)

  run idleStopPreservesMarkerUntilRemovalTest =
    publishFirst.then(stopIdleLanes)
      .expect(association.streams == Idle and gated(association) and not(association.stopArmed))
      .then(tickUnused).then(tickUnused).then(removeUnused)
      .expect(association.known == Set() and association.streams == Removed)
      .then(sendProbe).expect(association.outcome == SendDropped)
      .then(sendControl).expect(association.outcome == SendDropped)
      .then(offerOrdinary).expect(association.outcome == SendDropped)
      .then(recreate).then(handshake(2)).then(offerOrdinary).expect(association.outcome == OrdinarySent(2))

  run parkedFrameUsesRemovedAssociationTest =
    reestablishWithFrameWaiting.then(checkInbound).expect(association.outcome == Checked({
      envelope: { packet: parkedPacket, origin: RemovedAssociation({ known: true, marked: true, harmless: false }) },
      delivered: false, replied: true,
    }))
      .then(deferInbound(parkedPacket)).then(checkInbound)
      .expect(association.outcome == checked(parkedPacket, true, false))

  run unknownOriginIsDeliveredTest =
    init.then(deferInbound(packet(2, Control, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(2, Control, Payload, false), true, false))

  run removedAssociationRejectsInboundTest =
    removeFirst.then(deferInbound(parkedPacket)).expect(association.frame == NoFrame)
      .then(recreate).then(handshake(1)).expect(association.frame == NoFrame)

  run harmlessAndControlReplyRulesTest =
    init.then(handshake(1)).then(requestQuarantine(1, true)).then(beginNotice)
      .expect(association.notice == PublishingNotice({ uid: 1, harmless: true }))
      .then(finishNotice)
      .then(deferInbound(packet(1, Ordinary, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, false))
      .then(deferInbound(packet(1, Ordinary, Payload, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, true), false, true))
      .then(deferInbound(packet(1, Control, Heartbeat, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Heartbeat, true), false, false))
      .then(deferInbound(packet(1, Control, Quarantined, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Quarantined, true), false, false))

  run inboundQuarantinedNoticeTargetMatchingTest =
    init.then(receiveQuarantinedNotice(true, 1, 1))
      .expect(association.outcome == NoticeHandled({ addressMatches: true, localUid: 1, targetUid: 1, published: true }))
      .then(receiveQuarantinedNotice(true, 1, 2))
      .expect(association.outcome == NoticeHandled({ addressMatches: true, localUid: 1, targetUid: 2, published: false }))
      .then(receiveQuarantinedNotice(false, 1, 1))
      .expect(association.outcome == NoticeHandled({ addressMatches: false, localUid: 1, targetUid: 1, published: false }))

  run bugPublishBeforeInstallingMarkerTest =
    init.then(handshake(1)).then(requestQuarantineWith(1, false, false)).expect(not(markerInstalledBeforeNotice))

  run bugForwardParkedFrameAfterQuarantineTest =
    init.then(handshake(1)).then(deferInbound(packet(1, Large, Payload, false)))
      .then(requestQuarantine(1, false)).then(checkInboundWith(BypassMarker)).expect(not(deliveryRespectsOrigin))

  run bugReentrantSendBypassesGateTest =
    quarantineFirst.then(beginNotice).then(reentrantOffer(true)).expect(not(ordinarySendRespectsGate))

  run bugIdleStopErasesMarkerTest = publishFirst.then(stopWith(false)).expect(not(markerLifetime))

  run bugHandshakeErasesOldMarkerTest = publishFirst.then(handshakeWith(2, false)).expect(not(markerLifetime))

  run bugReplyToQuarantineNoticeTest =
    publishFirst.then(deferInbound(packet(1, Control, Quarantined, false)))
      .then(checkInboundWith(BypassReplyRules)).expect(not(replyRespectsKind))

  run bugRemoveBeforeUnusedDeadlineTest = publishFirst.then(removeWith(false)).expect(not(removalRequiresExpiry))

  run bugAcceptInboundOnRemovedAssociationTest =
    removeFirst.then(deferInboundWith(parkedPacket, true)).expect(not(removedInstanceParksNoInbound))

  run bugCheckParkedFrameAgainstReplacementTest =
    reestablishWithFrameWaiting.then(checkInboundWith(UseReplacement)).expect(not(deliveryRespectsOrigin))

  run bugDropPreHandshakeInboundTest =
    init.then(deferInbound(packet(1, Control, Payload, false)))
      .then(checkInboundWith(RequireKnownOrigin)).expect(not(deliveryRespectsOrigin))

  run bugPublishQuarantinedNoticeWrongUidTest =
    init.then(receiveQuarantinedNoticeWith(true, 1, 2, true, false)).expect(not(inboundQuarantinedTargetMatches))

  run bugPublishQuarantinedNoticeWrongAddressTest =
    init.then(receiveQuarantinedNoticeWith(false, 1, 1, false, true)).expect(not(inboundQuarantinedTargetMatches))
}
