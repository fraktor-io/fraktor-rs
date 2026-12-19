// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_system_message {
  // delivery.phase tracks fraktor_remote_kernel_domain::system_message::DeliveryPhase.
  // SystemMessageDelivery.scala:51-76,96-326,351-412 and Association.scala:584-594,709-735.
  // One sending stage and one receiving stage with two sender UIDs. The wire is a lossy,
  // unordered set of copies; copies may arrive more than once. The send buffer and the
  // waiting-reply queue each hold two entries. Sequence numbers 1..3 exercise holes and overflow.
  type Phase = Open | Draining | Stopped
  type ReplyKind = Ack | Nack
  type Reply = { kind: ReplyKind, uid: int, seq: int }
  type AdmittedReply = { reply: Reply, peerAtReceipt: int }
  type Callback = NoCallback | Applying({ admitted: AdmittedReply, retryHead: int })
  type ReplyRule = Cumulative | TrustFuture | SkipAckThree
  type Decision = NoDecision | AppliedReply({ before: int, highest: int, seq: int }) | Expired
  type Reception =
    | NoReception | Received({ from: int, seq: int, before: int, kind: ReplyKind, reply: int, delivered: bool })
  type Delivery = {
    peer: int, peerQuarantined: bool, incarnation: int, phase: Phase,
    highest: int, acked: int, pending: Set[int], retryHead: int,
    idle: bool, ackAge: int, deadLetters: int, quarantineOnStop: bool, decision: Decision,
    waitingReplies: List[AdmittedReply], callback: Callback, clearNotices: Set[int],
    firstSender: int, otherSender: int, reception: Reception,
  }

  var delivery: Delivery
  var wire: Set[int]

  pure val sequenceNumbers = Set(1, 2, 3)
  pure val capacity = 2
  pure val replyCapacity = 2
  pure val giveUpAge = 2

  pure def fresh(peer: int): Delivery = {
    peer: peer, peerQuarantined: false, incarnation: peer, phase: Open,
    highest: 0, acked: 0, pending: Set(), retryHead: 0, idle: false,
    ackAge: 0, deadLetters: 0, quarantineOnStop: false, decision: NoDecision,
    waitingReplies: List(), callback: NoCallback, clearNotices: Set(),
    firstSender: 0, otherSender: 0, reception: NoReception,
  }

  pure def running(d: Delivery): bool = d.phase == Open or d.phase == Draining
  pure def inCallback(d: Delivery): bool = d.callback != NoCallback

  action init = all { delivery' = fresh(1), wire' = Set() }

  pure def clearQueues(d: Delivery): Delivery = {
    ...d, deadLetters: d.deadLetters + d.highest - d.acked, incarnation: d.peer,
    highest: 0, acked: 0, pending: Set(), retryHead: 0, ackAge: 0, decision: NoDecision,
  }

  pure def deadlineExpired(d: Delivery): bool =
    d.pending != Set() and d.ackAge == giveUpAge

  pure def stoppedStage(d: Delivery): Delivery = {
    ...d, phase: Stopped, retryHead: 0, waitingReplies: List(), callback: NoCallback, clearNotices: Set(),
  }

  pure def discardAndStop(d: Delivery): Delivery = {
    ...stoppedStage(clearQueues(d)), quarantineOnStop: d.pending != Set(),
  }

  pure def endExpired(d: Delivery): Delivery = { ...discardAndStop(d), decision: Expired }

  pure def queueClear(d: Delivery, incarnation: int): Delivery = {
    ...d, clearNotices: d.clearNotices.union(Set(incarnation)),
  }

  pure def quarantinePeer(d: Delivery): Delivery =
    if (d.peerQuarantined) d else { ...queueClear(d, d.peer), peerQuarantined: true }

  // onPush consumes an envelope already admitted to the association's control queue.
  action offerWith(enforceCapacity: bool, retainOnSend: bool, checkDeadline: bool): bool = {
    val full = enforceCapacity and delivery.highest - delivery.acked >= capacity
    val d = if (not(full) and delivery.incarnation != delivery.peer) clearQueues(delivery) else delivery
    val seq = d.highest + 1
    val expired = not(full) and deadlineExpired(d)
    val ends = expired and checkDeadline
    val sendNow = not(d.idle) and d.retryHead == 0
    all {
      d.phase == Open and not(inCallback(d)) and (full or ends or sequenceNumbers.contains(seq)),
      delivery' = if (full) { ...quarantinePeer(d), deadLetters: d.deadLetters + 1 }
      else if (ends) endExpired(d)
      else {
        ...d, highest: seq,
        pending: if (retainOnSend or not(sendNow)) d.pending.union(Set(seq)) else d.pending,
        retryHead: if (d.idle and d.retryHead == 0) seq else d.retryHead,
        ackAge: if (d.pending == Set()) 0 else d.ackAge,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else if (sendNow and not(full)) wire.union(Set(seq)) else wire,
    }
  }

  action offer = offerWith(true, true, true)

  action loseCopy(seq: int): bool = all {
    wire.contains(seq),
    delivery' = delivery,
    wire' = wire.exclude(Set(seq)),
  }

  action receiveWith(from: int, seq: int, deduplicate: bool, useSenderKey: bool): bool = {
    val d = delivery
    val before = if (from == 1 or not(useSenderKey)) d.firstSender else d.otherSender
    val expected = before + 1
    val deliver = seq == expected or (not(deduplicate) and seq < expected)
    all {
      from != 1 or wire.contains(seq),
      delivery' = {
        ...d, firstSender: if (from == 1 and deliver) seq else d.firstSender,
        otherSender: if (from == 2 and deliver) seq else d.otherSender,
        reception: Received({
          from: from, seq: seq, before: if (from == 1) d.firstSender else d.otherSender,
          kind: if (seq > expected) Nack else Ack,
          reply: if (seq == expected) seq else before, delivered: deliver,
        }),
      },
      wire' = wire,
    }
  }

  action receive(from: int, seq: int): bool = receiveWith(from, seq, true, true)

  action deferReplyWith(reply: Reply, checkUid: bool): bool = all {
    delivery.phase != Stopped and delivery.waitingReplies.length() < replyCapacity,
    delivery' = if (reply.uid == delivery.peer or not(checkUid))
      { ...delivery, waitingReplies: delivery.waitingReplies.append({ reply: reply, peerAtReceipt: delivery.peer }) }
      else delivery,
    wire' = wire,
  }

  action deferReply(reply: Reply): bool = deferReplyWith(reply, true)

  action acceptReply = match delivery.reception {
    | Received(r) => all {
      r.from == 1,
      deferReply({ kind: r.kind, uid: delivery.peer, seq: r.reply }),
    }
    | NoReception => all { false, delivery' = delivery, wire' = wire }
  }

  action untrustedReply(reply: Reply): bool = all {
    reply.uid != delivery.peer or reply.seq > delivery.highest,
    deferReply(reply),
  }

  action beginReply = all {
    delivery.phase != Stopped and not(inCallback(delivery)) and delivery.waitingReplies != List(),
    delivery' = {
      ...delivery, waitingReplies: delivery.waitingReplies.tail(),
      callback: Applying({ admitted: delivery.waitingReplies.head(), retryHead: delivery.retryHead }),
    },
    wire' = wire,
  }

  pure def prefix(acked: int, highest: int, seq: int): int =
    if (seq <= highest and seq > acked) seq else acked

  // notify checks the UID before queuing the callback. The stage applies its sequence number.
  action completeReplyWith(rule: ReplyRule): bool = match delivery.callback {
    | Applying(entry) => {
      val d = delivery
      val reply = entry.admitted.reply
      val acked = if (rule == TrustFuture and reply.seq > d.highest) d.highest
        else if (rule == SkipAckThree and reply.kind == Ack and reply.seq == 3) d.acked
        else prefix(d.acked, d.highest, reply.seq)
      val done = d.phase == Draining and acked > d.acked and acked == d.highest
      val updated = {
        ...d, acked: acked, pending: d.pending.filter(seq => seq > acked),
        ackAge: if (reply.kind == Ack or reply.seq <= d.highest) 0 else d.ackAge,
        callback: NoCallback, decision: AppliedReply({ before: d.acked, highest: d.highest, seq: reply.seq }),
      }
      all {
        delivery' = if (done) stoppedStage(updated) else updated,
        wire' = wire,
      }
    }
    | _ => all { false, delivery' = delivery, wire' = wire }
  }

  action completeReply = completeReplyWith(Cumulative)

  action resendTickWith(checkDeadline: bool): bool = {
    val d = delivery
    val expired = deadlineExpired(d)
    val ends = expired and checkDeadline
    all {
      running(d) and not(inCallback(d)) and d.pending != Set() and (d.retryHead == 0 or expired),
      delivery' = if (ends) endExpired(d) else {
        ...d, retryHead: if (d.retryHead == 0) d.acked + 1 else d.retryHead,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else wire,
    }
  }

  action resendTick = resendTickWith(true)

  action resendWith(allowReentry: bool): bool = {
    val d = delivery
    val changed = d.incarnation != d.peer
    all {
      running(d) and not(d.idle) and d.retryHead != 0,
      allowReentry or not(inCallback(d)),
      delivery' = if (changed) clearQueues(d)
        else { ...d, retryHead: if (d.retryHead == d.highest) 0 else d.retryHead + 1 },
      wire' = if (changed) wire else wire.union(Set(d.retryHead)),
    }
  }

  action resend = resendWith(false)

  action reentrantResend = all {
    inCallback(delivery) and delivery.retryHead != 0,
    delivery' = delivery,
    wire' = wire,
  }

  action idleTransport = all {
    running(delivery) and not(delivery.idle),
    delivery' = { ...delivery, idle: true },
    wire' = Set(),
  }

  action resumeTransport = all {
    running(delivery) and delivery.idle,
    delivery' = { ...delivery, idle: false },
    wire' = wire,
  }

  action upstreamFinished = all {
    delivery.phase == Open and not(inCallback(delivery)),
    delivery' = if (delivery.pending == Set())
      stoppedStage(delivery)
      else { ...delivery, phase: Draining },
    wire' = wire,
  }

  action waitWithoutAck = all {
    running(delivery) and delivery.pending != Set() and delivery.ackAge < giveUpAge,
    delivery' = { ...delivery, ackAge: delivery.ackAge + 1 },
    wire' = wire,
  }

  action stopWith(clean: bool): bool = all {
    delivery.phase != Stopped,
    delivery' = if (clean) discardAndStop(delivery) else { ...delivery, phase: Stopped },
    wire' = Set(),
  }

  action stopStage = stopWith(true)

  // Association.scala:584-606 sends a clear for quarantine or a prior incarnation.
  action requestClear(incarnation: int): bool = all {
    delivery.phase != Stopped,
    if (incarnation == delivery.peer) not(delivery.peerQuarantined) else incarnation == delivery.peer - 1,
    not(delivery.clearNotices.contains(incarnation)),
    delivery' = if (incarnation == delivery.peer) quarantinePeer(delivery) else queueClear(delivery, incarnation),
    wire' = wire,
  }

  // SystemMessageDelivery.scala:278-283 compares it with the stage's last observed incarnation.
  action clearDelivery(incarnation: int): bool = {
    val d = { ...delivery, clearNotices: delivery.clearNotices.exclude(Set(incarnation)) }
    all {
      delivery.phase != Stopped and not(inCallback(delivery)),
      delivery.clearNotices.contains(incarnation),
      delivery' = if (incarnation <= delivery.incarnation) clearQueues(d) else d,
      wire' = wire,
    }
  }

  // The stage notices the new association on send or resend. Queued replies stay on the stage.
  action newIncarnation = all {
    delivery.phase != Stopped and delivery.peer == 1,
    delivery' = {
      ...delivery, peer: 2, peerQuarantined: false, idle: false,
      reception: NoReception, firstSender: 0, otherSender: 0, decision: NoDecision,
    },
    wire' = Set(),
  }

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet seq = sequenceNumbers.oneOf()
    nondet kind = Set(Ack, Nack).oneOf()
    any {
      offer, loseCopy(seq), receive(uid, seq), acceptReply,
      untrustedReply({ kind: kind, uid: uid, seq: seq }), beginReply, completeReply,
      resendTick, resend, reentrantResend, idleTransport, resumeTransport, upstreamFinished,
      waitWithoutAck, stopStage, requestClear(uid), clearDelivery(uid), newIncarnation,
    }
  }

  val retainsUnacknowledged =
    delivery.pending == sequenceNumbers.filter(n => delivery.acked < n and n <= delivery.highest)

  val withinCapacity = delivery.highest - delivery.acked <= capacity

  val receiptIsInOrder = match delivery.reception {
    | Received(r) => {
      val after = if (r.from == 1) delivery.firstSender else delivery.otherSender
      and {
        r.delivered == (r.seq == r.before + 1),
        r.kind == (if (r.seq > r.before + 1) Nack else Ack),
        r.reply == (if (r.delivered) r.seq else r.before),
        after == (if (r.delivered) r.seq else r.before),
      }
    }
    | NoReception => true
  }

  val replyReleasesOnlyPrefix = match delivery.decision {
    | AppliedReply(a) =>
      if (a.before < a.seq and a.seq <= a.highest) delivery.acked == a.seq
      else delivery.acked == a.before
    | _ => true
  }

  pure def admittedFromPeer(admitted: AdmittedReply): bool =
    admitted.reply.uid == admitted.peerAtReceipt

  val checksUidAtReceipt = and {
    delivery.waitingReplies.indices().forall(i => admittedFromPeer(delivery.waitingReplies[i])),
    match delivery.callback {
      | Applying(entry) => admittedFromPeer(entry.admitted)
      | NoCallback => true
    },
  }

  val retryWaitsForCallback = match delivery.callback {
    | Applying(entry) => delivery.retryHead == entry.retryHead
    | _ => true
  }

  val stoppedStageClean = delivery.phase == Stopped implies
    delivery.pending == Set() and delivery.retryHead == 0 and delivery.callback == NoCallback and
      delivery.waitingReplies == List() and delivery.clearNotices == Set()

  val expiredEventEndsDelivery = delivery.decision == Expired implies
    delivery.phase == Stopped and delivery.quarantineOnStop

  val safetyProperties = and {
    retainsUnacknowledged, withinCapacity, receiptIsInOrder, replyReleasesOnlyPrefix,
    checksUidAtReceipt, retryWaitsForCallback, stoppedStageClean, expiredEventEndsDelivery,
  }

  // Check the clauses together in one solver query.
  val invariant = Set(safetyProperties).forall(holds => holds)

  action mutantForgetInFlightStep = any { step, offerWith(true, false, true) }
  action mutantOverflowStep = any { step, offerWith(false, true, true) }
  action mutantDuplicateStep = any { step, receiveWith(2, 1, false, true) }
  action mutantSharedSequenceStep = any { step, receiveWith(2, 1, true, false) }
  action mutantStaleReplyStep = any { step, deferReplyWith({ kind: Ack, uid: 2, seq: 1 }, false) }
  action mutantFutureReplyStep = any { step, completeReplyWith(TrustFuture) }
  action mutantSkipAckThreeStep = any { step, completeReplyWith(SkipAckThree) }
  action mutantResendInAckStep = any { step, resendWith(true) }
  action mutantKeepOnStopStep = any { step, stopWith(false) }
  action mutantSkipOfferDeadlineStep = any { step, offerWith(true, true, false) }
  action mutantSkipRetryDeadlineStep = any { step, resendTickWith(false) }

  pure def reply(kind: ReplyKind, uid: int, seq: int): Reply = { kind: kind, uid: uid, seq: seq }

  action offerTwo = init.then(offer).then(offer)
  action applyReply = beginReply.then(completeReply)
  action pastDeadline = init.then(offer).then(waitWithoutAck).then(waitWithoutAck)
  action twoWaitingReplies = offerTwo.then(receive(1, 1)).then(acceptReply).then(receive(1, 2)).then(acceptReply)

  action readyToApplyAckThree =
    offerTwo.then(receive(1, 1)).then(acceptReply).then(applyReply).then(offer)
      .then(receive(1, 2)).then(receive(1, 3)).then(acceptReply).then(beginReply)

  pure val ackThreeInFlight = {
    ...fresh(1), highest: 3, acked: 1, pending: Set(2, 3), firstSender: 3,
    callback: Applying({ admitted: { reply: reply(Ack, 1, 3), peerAtReceipt: 1 }, retryHead: 0 }),
    decision: AppliedReply({ before: 0, highest: 2, seq: 1 }),
    reception: Received({ from: 1, seq: 3, before: 2, kind: Ack, reply: 3, delivered: true }),
  }

  // bugSkipAckThreeTest reaches this state through the ordinary actions before applying the mutation.
  action initForAckThree = all { delivery' = ackThreeInFlight, wire' = sequenceNumbers }

  run inFlightAndCumulativeAckTest =
    offerTwo.expect(delivery.pending == Set(1, 2) and wire == Set(1, 2))
      .then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(receive(1, 2)).then(acceptReply).expect(delivery.waitingReplies.length() == 1)
      .then(completeReply).expect(delivery.pending == Set(2))
      .then(applyReply).expect(delivery.pending == Set())
      .then(readyToApplyAckThree).expect(delivery.acked == 1 and delivery.highest == 3)
      .then(completeReply).expect(delivery.acked == 3 and delivery.pending == Set())

  run duplicateGapAndSenderIsolationTest =
    offerTwo.then(receive(1, 2))
      .expect(delivery.reception == Received({ from: 1, seq: 2, before: 0, kind: Nack, reply: 0, delivered: false }))
      .then(receive(1, 1)).then(receive(1, 2)).then(receive(1, 1))
      .expect(delivery.reception == Received({ from: 1, seq: 1, before: 2, kind: Ack, reply: 2, delivered: false }))
      .then(receive(2, 1))
      .expect(delivery.firstSender == 2 and delivery.otherSender == 1 and receiptIsInOrder)

  run nackLeavesSuffixForRetryTest =
    offerTwo.then(receive(1, 1)).then(loseCopy(2))
      .then(upstreamFinished).then(resendTick).then(resend).then(resend)
      .then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.phase == Stopped and stoppedStageClean)
      .then(offerTwo).then(loseCopy(1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set(1, 2) and delivery.retryHead == 0)
      .then(loseCopy(2)).then(resendTick).expect(delivery.retryHead == 1)
      .then(resend).expect(delivery.retryHead == 2 and wire == Set(1))
      .then(resend).expect(delivery.retryHead == 0 and wire == Set(1, 2))

  run staleAndFutureRepliesCannotReleaseTest =
    init.then(offer).then(newIncarnation).then(offer)
      .then(untrustedReply(reply(Ack, 1, 1)))
      .expect(delivery.waitingReplies == List() and delivery.pending == Set(1))
      .then(untrustedReply(reply(Nack, 2, 3))).then(applyReply).expect(delivery.pending == Set(1))
      .then(untrustedReply(reply(Ack, 2, 3))).then(applyReply).expect(delivery.pending == Set(1))
      .then(receive(1, 1)).then(acceptReply).then(applyReply).expect(delivery.pending == Set())

  run admittedReplySurvivesIncarnationTest =
    twoWaitingReplies.then(resendTick).then(newIncarnation)
      .expect(delivery.peer == 2 and delivery.incarnation == 1 and delivery.waitingReplies.length() == 2)
      .then(resend).then(offer).then(offer)
      .expect(delivery.incarnation == 2 and delivery.pending == Set(1, 2) and delivery.deadLetters == 2)
      .then(applyReply).expect(delivery.pending == Set(2) and delivery.waitingReplies.length() == 1)
      .then(applyReply).expect(delivery.pending == Set() and delivery.acked == 2)

  run noOpAckLeavesStageDrainingTest =
    init.then(offer).then(receive(1, 1)).then(acceptReply)
      .then(upstreamFinished).then(resendTick).then(newIncarnation).then(resend)
      .expect(delivery.phase == Draining and delivery.pending == Set())
      .then(applyReply).expect(delivery.phase == Draining and delivery.acked == 0)

  run retryWaitsDuringAckCallbackTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(reentrantResend).expect(delivery.retryHead == 1)
      .then(completeReply).expect(delivery.pending == Set(2))
      .then(resend).then(resend).then(receive(1, 1)).expect(delivery.firstSender == 1 and receiptIsInOrder)

  run overflowQuarantinesAndClearsTest =
    offerTwo.then(waitWithoutAck).then(waitWithoutAck).then(offer)
      .expect(delivery.phase == Open and delivery.peerQuarantined and delivery.deadLetters == 1)
      .then(offer)
      .expect(delivery.pending == Set(1, 2) and delivery.deadLetters == 2 and delivery.clearNotices == Set(1))
      .then(clearDelivery(1))
      .expect(delivery.pending == Set() and delivery.deadLetters == 4 and delivery.clearNotices == Set())

  run stageChecksAnnouncedIncarnationTest =
    init.then(offer).then(requestClear(1))
      .expect(delivery.phase == Open and delivery.pending == Set(1) and delivery.clearNotices == Set(1))
      .then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.deadLetters == 1)
      .then(offerTwo).then(newIncarnation).then(offer)
      .expect(delivery.phase == Open and delivery.peerQuarantined and delivery.incarnation == 1 and delivery.peer == 2)
      .then(clearDelivery(2)).expect(delivery.pending == Set(1, 2) and delivery.incarnation == 1)
      .then(requestClear(1)).then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.incarnation == 2)
      .then(requestClear(1)).then(clearDelivery(1)).expect(delivery.deadLetters == 3)
      .then(init).then(offer).then(requestClear(1)).then(newIncarnation).then(offer).then(clearDelivery(1))
      .expect(delivery.pending == Set() and delivery.incarnation == 2)

  run abruptStopAndGiveUpTest =
    twoWaitingReplies.then(resendTick).then(requestClear(1)).then(stopStage)
      .expect(stoppedStageClean and delivery.phase == Stopped and delivery.deadLetters == 2 and delivery.quarantineOnStop)
      .then(pastDeadline).then(requestClear(1)).then(offer)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(init).then(offer).then(resendTick).then(waitWithoutAck).then(waitWithoutAck).then(resendTick)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(offerTwo).then(waitWithoutAck).then(receive(1, 1)).then(acceptReply).then(applyReply)
      .expect(delivery.ackAge == 0 and delivery.pending == Set(2))
      .then(waitWithoutAck).then(resendTick).expect(delivery.phase == Open and delivery.retryHead == 2)

  run stoppedStageDoesNotReopenTest =
    init.then(offer).then(stopStage).expect(delivery.quarantineOnStop).then(newIncarnation).fail()

  run idleOnlyStopsTransportTest =
    offerTwo.then(idleTransport).expect(wire == Set() and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resendTick).then(resend).then(resend)
      .then(receive(1, 1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set() and delivery.phase == Open)
      .then(init).then(offer).then(idleTransport).then(offer)
      .expect(delivery.retryHead == 2 and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resend).expect(wire == Set(2))
      .then(receive(1, 2)).then(acceptReply).then(applyReply).expect(delivery.pending == Set(1, 2))
      .then(resendTick).then(resend).expect(wire == Set(1, 2) and delivery.retryHead == 2)

  run bugForgetSentBeforeAckTest = init.then(offerWith(true, false, true)).expect(not(retainsUnacknowledged))

  run bugOverflowWithoutQuarantineTest = offerTwo.then(offerWith(false, true, true)).expect(not(withinCapacity))

  run bugDeliverDuplicateTest =
    init.then(receive(2, 1)).then(receiveWith(2, 1, false, true)).expect(not(receiptIsInOrder))

  run bugShareSequenceAcrossSendersTest =
    init.then(offer).then(receive(1, 1)).then(receiveWith(2, 1, true, false)).expect(not(receiptIsInOrder))

  run bugAcceptOldUidReplyTest =
    init.then(offer).then(deferReplyWith(reply(Ack, 2, 1), false)).expect(not(checksUidAtReceipt))

  run bugAcceptFutureReplyTest =
    init.then(offer).then(untrustedReply(reply(Ack, 1, 2))).then(beginReply)
      .then(completeReplyWith(TrustFuture)).expect(not(replyReleasesOnlyPrefix))

  run bugSkipAckThreeTest =
    readyToApplyAckThree.expect(delivery == ackThreeInFlight and wire == sequenceNumbers)
      .then(completeReplyWith(SkipAckThree)).expect(not(replyReleasesOnlyPrefix))

  run bugRetryInsideAckCallbackTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(resendWith(true)).expect(not(retryWaitsForCallback))

  run bugKeepUnexecutedOnStopTest = twoWaitingReplies.then(stopWith(false)).expect(not(stoppedStageClean))

  run bugOfferAfterDeadlineTest =
    pastDeadline.then(offerWith(true, true, false)).expect(not(expiredEventEndsDelivery))

  run bugRetryAfterDeadlineTest = pastDeadline.then(resendTickWith(false)).expect(not(expiredEventEndsDelivery))
}
