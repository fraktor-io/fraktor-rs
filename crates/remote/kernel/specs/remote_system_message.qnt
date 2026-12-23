// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Reliable delivery of system messages: numbering, acknowledgement, resend, and clearing (#441).
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - SystemMessageDelivery.scala:243-293 -> `offer`, `clearDelivery`
// - SystemMessageDelivery.scala:147-158 -> `resendTick`
// - SystemMessageDelivery.scala:215-236 -> `resend`
// - SystemMessageDelivery.scala:163-213 -> `untrustedReply`, `acceptReply`, `beginReply`, `completeReply`
// - SystemMessageDelivery.scala:131-145 -> `stopStage`, `upstreamFinished`
// - SystemMessageDelivery.scala:295-316 -> `offer` (the deadline), `clearQueues`
// - SystemMessageDelivery.scala:351-412 -> `receive`
// - Association.scala:554-606           -> `requestClear`
// - ArteryTransport.scala:203-221       -> `newIncarnation` (the number grows by one, and quarantined
//                                          UIDs stay quarantined), `quarantinePeer`
// `loseCopy` and `reentrantResend` are events of the environment and have no counterpart in the code.
//
// Deliberate differences from Pekko:
// - Pekko puts the clear notices in the control queue behind other messages, twice if it is asked
//   twice. `clearNotices` holds each number once, and the caller handles it when it chooses.
// - Pekko runs a reply in an asynchronous callback of the stage. `beginReply` and `completeReply` are its
//   start and end, so that the model can show that nothing is resent in between.
// - Only system messages take this way. The other control messages, which wait behind a running resend
//   in Pekko (274-291), are not here (docs/pekko-differences/453-control-message-order.yaml).
// - `untrustedReply` compares the UID only. Pekko compares the address while the UID is not known yet;
//   here the UID of the peer is known from the start.
// - The waiting replies are bounded here (`replyCapacity`); the callbacks of Pekko's stage are not.
// - Time is counted in ticks (`ackAge`), not nanoseconds.
// - `decision`, `reception`, `deadLetters`, `lastClear`, and the retry head in `callback` exist only to
//   observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on: every action of `step` calls the method of the same
// name on `SystemMessageDelivery`, except `receive` (`SystemMessageAcker::receive`), `acceptReply` and
// `untrustedReply` (`defer_reply`), `stopStage` (`stop`), and `loseCopy` (the wire of the replay).
module remote_system_message {
  // delivery.phase tracks fraktor_remote_kernel_domain::system_message::DeliveryPhase.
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
    // `peer` is a UID, which says nothing about order. `peerIncarnation` counts the peers of the
    // association, and `incarnation` is the last count the stage noticed.
    peer: int, peerIncarnation: int, peerQuarantined: bool, quarantined: Set[int], incarnation: int, phase: Phase,
    highest: int, acked: int, pending: Set[int], retryHead: int,
    idle: bool, ackAge: int, deadLetters: int, quarantineOnStop: bool, decision: Decision,
    waitingReplies: List[AdmittedReply], callback: Callback, clearNotices: Set[int],
    firstSender: int, otherSender: int, reception: Reception,
  }

  var delivery: Delivery
  var wire: Set[int]
  // The last handled clear notice, the incarnation the stage had noticed, and whether it cleared.
  var lastClear: { notice: int, noticed: int, cleared: bool }

  pure val sequenceNumbers = Set(1, 2, 3)
  pure val capacity = 2
  pure val replyCapacity = 2
  pure val giveUpAge = 2

  pure def fresh(peer: int): Delivery = {
    peer: peer, peerIncarnation: 1, peerQuarantined: false, quarantined: Set(), incarnation: 1, phase: Open,
    highest: 0, acked: 0, pending: Set(), retryHead: 0, idle: false,
    ackAge: 0, deadLetters: 0, quarantineOnStop: false, decision: NoDecision,
    waitingReplies: List(), callback: NoCallback, clearNotices: Set(),
    firstSender: 0, otherSender: 0, reception: NoReception,
  }

  pure def running(d: Delivery): bool = d.phase == Open or d.phase == Draining
  pure def inCallback(d: Delivery): bool = d.callback != NoCallback

  pure val noClear = { notice: 0, noticed: 0, cleared: true }

  action initWith(uid: int): bool = all { delivery' = fresh(uid), wire' = Set(), lastClear' = noClear }

  // The UID of the restarted peer is the larger one in some walks and the smaller one in others.
  action init = {
    nondet firstUid = Set(1, 2).oneOf()
    initWith(firstUid)
  }

  action start = initWith(1)

  pure def clearQueues(d: Delivery): Delivery = {
    ...d, deadLetters: d.deadLetters + d.highest - d.acked, incarnation: d.peerIncarnation,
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
    if (d.peerQuarantined) d
    else { ...queueClear(d, d.peerIncarnation), peerQuarantined: true, quarantined: d.quarantined.union(Set(d.peer)) }

  // onPush consumes an envelope already admitted to the association's control queue.
  action offerWith(enforceCapacity: bool, retainOnSend: bool, checkDeadline: bool): bool = {
    val full = enforceCapacity and delivery.highest - delivery.acked >= capacity
    val d = if (not(full) and delivery.incarnation != delivery.peerIncarnation) clearQueues(delivery) else delivery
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
      wire' = if (ends) Set() else if (sendNow and not(full)) wire.union(Set(seq)) else wire, lastClear' = lastClear,
    }
  }

  action offer = offerWith(true, true, true)

  action loseCopy(seq: int): bool = all {
    wire.contains(seq),
    delivery' = delivery,
    wire' = wire.exclude(Set(seq)), lastClear' = lastClear,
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
      wire' = wire, lastClear' = lastClear,
    }
  }

  action receive(from: int, seq: int): bool = receiveWith(from, seq, true, true)

  action deferReplyWith(reply: Reply, checkUid: bool): bool = all {
    delivery.phase != Stopped and delivery.waitingReplies.length() < replyCapacity,
    delivery' = if (reply.uid == delivery.peer or not(checkUid))
      { ...delivery, waitingReplies: delivery.waitingReplies.append({ reply: reply, peerAtReceipt: delivery.peer }) }
      else delivery,
    wire' = wire, lastClear' = lastClear,
  }

  action deferReply(reply: Reply): bool = deferReplyWith(reply, true)

  action acceptReply = match delivery.reception {
    | Received(r) => all {
      r.from == 1,
      deferReply({ kind: r.kind, uid: delivery.peer, seq: r.reply }),
    }
    | NoReception => all { false, delivery' = delivery, wire' = wire, lastClear' = lastClear }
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
    wire' = wire, lastClear' = lastClear,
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
        wire' = wire, lastClear' = lastClear,
      }
    }
    | _ => all { false, delivery' = delivery, wire' = wire, lastClear' = lastClear }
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
      wire' = if (ends) Set() else wire, lastClear' = lastClear,
    }
  }

  action resendTick = resendTickWith(true)

  // A resend that notices a new incarnation clears the queues, but still sends the message it took
  // from them, with a number of the earlier incarnation.
  action resendWith(allowReentry: bool, sendsTaken: bool): bool = {
    val d = delivery
    val changed = d.incarnation != d.peerIncarnation
    all {
      running(d) and not(d.idle) and d.retryHead != 0,
      allowReentry or not(inCallback(d)),
      delivery' = if (changed) clearQueues(d)
        else { ...d, retryHead: if (d.retryHead == d.highest) 0 else d.retryHead + 1 },
      wire' = if (changed and not(sendsTaken)) wire else wire.union(Set(d.retryHead)), lastClear' = lastClear,
    }
  }

  action resend = resendWith(false, true)

  action reentrantResend = all {
    inCallback(delivery) and delivery.retryHead != 0,
    delivery' = delivery,
    wire' = wire, lastClear' = lastClear,
  }

  action idleTransport = all {
    running(delivery) and not(delivery.idle),
    delivery' = { ...delivery, idle: true },
    wire' = Set(), lastClear' = lastClear,
  }

  action resumeTransport = all {
    running(delivery) and delivery.idle,
    delivery' = { ...delivery, idle: false },
    wire' = wire, lastClear' = lastClear,
  }

  action upstreamFinished = all {
    delivery.phase == Open and not(inCallback(delivery)),
    delivery' = if (delivery.pending == Set())
      stoppedStage(delivery)
      else { ...delivery, phase: Draining },
    wire' = wire, lastClear' = lastClear,
  }

  action waitWithoutAck = all {
    running(delivery) and delivery.pending != Set() and delivery.ackAge < giveUpAge,
    delivery' = { ...delivery, ackAge: delivery.ackAge + 1 },
    wire' = wire, lastClear' = lastClear,
  }

  action stopWith(clean: bool): bool = all {
    delivery.phase != Stopped,
    delivery' = if (clean) discardAndStop(delivery) else { ...delivery, phase: Stopped },
    wire' = Set(), lastClear' = lastClear,
  }

  action stopStage = stopWith(true)

  // Association.scala:584-606 clears the current incarnation if its UID is quarantined, and the one
  // before it if any other UID is.
  action requestClear(uid: int): bool = all {
    delivery.phase != Stopped,
    if (uid == delivery.peer) not(delivery.peerQuarantined)
    else not(delivery.clearNotices.contains(delivery.peerIncarnation - 1)),
    delivery' = if (uid == delivery.peer) quarantinePeer(delivery)
      else queueClear(delivery, delivery.peerIncarnation - 1),
    wire' = wire, lastClear' = lastClear,
  }

  pure def uidOf(incarnation: int, d: Delivery): int =
    if ((d.peerIncarnation - incarnation) % 2 == 0) d.peer else 3 - d.peer

  // SystemMessageDelivery.scala:278-283 compares it with the stage's last observed incarnation.
  action clearDeliveryWith(incarnation: int, compareUids: bool): bool = {
    val d = { ...delivery, clearNotices: delivery.clearNotices.exclude(Set(incarnation)) }
    val clears = if (compareUids) uidOf(incarnation, d) <= uidOf(d.incarnation, d)
      else incarnation <= d.incarnation
    all {
      delivery.phase != Stopped and not(inCallback(delivery)),
      delivery.clearNotices.contains(incarnation),
      delivery' = if (clears) clearQueues(d) else d,
      wire' = wire,
      lastClear' = { notice: incarnation, noticed: d.incarnation, cleared: clears },
    }
  }

  action clearDelivery(incarnation: int): bool = clearDeliveryWith(incarnation, false)

  // The stage notices the new association on send or resend. Queued replies stay on the stage. A late
  // handshake can bring an earlier UID back.
  action newIncarnationWith(keepQuarantined: bool): bool = all {
    delivery.phase != Stopped and delivery.peerIncarnation < 3,
    delivery' = {
      ...delivery, peer: 3 - delivery.peer, peerIncarnation: delivery.peerIncarnation + 1, idle: false,
      peerQuarantined: keepQuarantined and delivery.quarantined.contains(3 - delivery.peer),
      reception: NoReception, firstSender: 0, otherSender: 0, decision: NoDecision,
    },
    wire' = Set(), lastClear' = lastClear,
  }

  action newIncarnation = newIncarnationWith(true)

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet seq = sequenceNumbers.oneOf()
    nondet kind = Set(Ack, Nack).oneOf()
    nondet incarnation = Set(0, 1, 2, 3).oneOf()
    any {
      offer, loseCopy(seq), receive(uid, seq), acceptReply,
      untrustedReply({ kind: kind, uid: uid, seq: seq }), beginReply, completeReply,
      resendTick, resend, reentrantResend, idleTransport, resumeTransport, upstreamFinished,
      waitWithoutAck, stopStage, requestClear(uid), clearDelivery(incarnation), newIncarnation,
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

  // A notice clears exactly the incarnations up to the one it names, whatever their UIDs are.
  val clearsOnlyNoticedIncarnation = lastClear.cleared == (lastClear.notice <= lastClear.noticed)

  val safetyProperties = and {
    retainsUnacknowledged, withinCapacity, receiptIsInOrder, replyReleasesOnlyPrefix,
    checksUidAtReceipt, retryWaitsForCallback, stoppedStageClean, expiredEventEndsDelivery,
    clearsOnlyNoticedIncarnation,
  }

  // Check the clauses together in one solver query.
  val invariant = Set(safetyProperties).forall(holds => holds)

  // Each broken action keeps its name, so that the replay sees which one it took.
  action forgetInFlight = offerWith(true, false, true)
  action overflow = offerWith(false, true, true)
  action duplicate = receiveWith(2, 1, false, true)
  action sharedSequence = receiveWith(2, 1, true, false)
  action staleReply = deferReplyWith({ kind: Ack, uid: 3 - delivery.peer, seq: 1 }, false)
  action futureReply = completeReplyWith(TrustFuture)
  action skipAckThree = completeReplyWith(SkipAckThree)
  action resendInAck = resendWith(true, true)
  action dropTaken = all { delivery.incarnation != delivery.peerIncarnation, resendWith(false, false) }
  action keepOnStop = stopWith(false)
  action skipOfferDeadline = offerWith(true, true, false)
  action skipRetryDeadline = resendTickWith(false)
  action clearByUid = {
    nondet notice = Set(0, 1, 2, 3).oneOf()
    clearDeliveryWith(notice, true)
  }

  action mutantForgetInFlightStep = any { step, forgetInFlight }
  action mutantOverflowStep = any { step, overflow }
  action mutantDuplicateStep = any { step, duplicate }
  action mutantSharedSequenceStep = any { step, sharedSequence }
  action mutantStaleReplyStep = any { step, staleReply }
  action mutantFutureReplyStep = any { step, futureReply }
  action mutantSkipAckThreeStep = any { step, skipAckThree }
  action mutantResendInAckStep = any { step, resendInAck }
  action forgetQuarantine = all { delivery.quarantined.contains(3 - delivery.peer), newIncarnationWith(false) }
  action mutantForgetQuarantineStep = any { step, forgetQuarantine }
  action mutantDropTakenStep = any { step, dropTaken }
  action mutantKeepOnStopStep = any { step, keepOnStop }
  action mutantSkipOfferDeadlineStep = any { step, skipOfferDeadline }
  action mutantSkipRetryDeadlineStep = any { step, skipRetryDeadline }
  action mutantClearByUidStep = any { step, clearByUid }

  pure def reply(kind: ReplyKind, uid: int, seq: int): Reply = { kind: kind, uid: uid, seq: seq }

  action offerTwo = start.then(offer).then(offer)
  action applyReply = beginReply.then(completeReply)
  action pastDeadline = start.then(offer).then(waitWithoutAck).then(waitWithoutAck)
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
  action initForAckThree = all { delivery' = ackThreeInFlight, wire' = sequenceNumbers, lastClear' = noClear }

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
    start.then(offer).then(newIncarnation).then(offer)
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

  // The restarted peer takes the old number 1 for the first message of the new incarnation.
  run resendAfterNewIncarnationTest =
    offerTwo.then(resendTick).then(newIncarnation).expect(wire == Set())
      .then(resend).expect(wire == Set(1) and delivery.deadLetters == 2 and delivery.incarnation == 2)
      .expect(delivery.pending == Set() and delivery.highest == 0 and delivery.retryHead == 0)
      .then(receive(1, 1)).expect(delivery.firstSender == 1)
      .then(offer).then(receive(1, 1)).expect(delivery.firstSender == 1 and delivery.pending == Set(1))

  // A quarantined UID that comes back is still quarantined, so no second notice is sent for it.
  run quarantineOutlivesTheIncarnationTest =
    start.then(requestClear(1)).then(newIncarnation).expect(not(delivery.peerQuarantined))
      .then(newIncarnation).expect(delivery.peer == 1 and delivery.peerIncarnation == 3 and delivery.peerQuarantined)
      .then(requestClear(1)).fail()

  run noOpAckLeavesStageDrainingTest =
    start.then(offer).then(receive(1, 1)).then(acceptReply)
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
    start.then(offer).then(requestClear(1))
      .expect(delivery.phase == Open and delivery.pending == Set(1) and delivery.clearNotices == Set(1))
      .then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.deadLetters == 1)
      .then(offerTwo).then(newIncarnation).then(offer)
      .expect(delivery.phase == Open and delivery.peerQuarantined and delivery.incarnation == 1 and delivery.peer == 2)
      .then(clearDelivery(2)).expect(delivery.pending == Set(1, 2) and delivery.incarnation == 1)
      .then(requestClear(1)).then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.incarnation == 2)
      .then(requestClear(1)).then(clearDelivery(1)).expect(delivery.deadLetters == 3)
      .then(start).then(offer).then(requestClear(1)).then(newIncarnation).then(offer).then(clearDelivery(1))
      .expect(delivery.pending == Set() and delivery.incarnation == 2)

  // The same steps with the UIDs in descending order. A quarantine of a UID that is not the current
  // one announces the incarnation before it.
  run clearComparesIncarnationsNotUidsTest =
    initWith(2).then(offer).then(newIncarnation).then(requestClear(1)).then(clearDelivery(2))
      .expect(delivery.pending == Set(1) and delivery.incarnation == 1)
      .then(offer).expect(delivery.incarnation == 2 and delivery.deadLetters == 1)
      .then(requestClear(2)).then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.deadLetters == 2)

  run abruptStopAndGiveUpTest =
    twoWaitingReplies.then(resendTick).then(requestClear(1)).then(stopStage)
      .expect(stoppedStageClean and delivery.phase == Stopped and delivery.deadLetters == 2 and delivery.quarantineOnStop)
      .then(pastDeadline).then(requestClear(1)).then(offer)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(start).then(offer).then(resendTick).then(waitWithoutAck).then(waitWithoutAck).then(resendTick)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(offerTwo).then(waitWithoutAck).then(receive(1, 1)).then(acceptReply).then(applyReply)
      .expect(delivery.ackAge == 0 and delivery.pending == Set(2))
      .then(waitWithoutAck).then(resendTick).expect(delivery.phase == Open and delivery.retryHead == 2)

  run stoppedStageDoesNotReopenTest =
    start.then(offer).then(stopStage).expect(delivery.quarantineOnStop).then(newIncarnation).fail()

  run idleOnlyStopsTransportTest =
    offerTwo.then(idleTransport).expect(wire == Set() and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resendTick).then(resend).then(resend)
      .then(receive(1, 1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set() and delivery.phase == Open)
      .then(start).then(offer).then(idleTransport).then(offer)
      .expect(delivery.retryHead == 2 and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resend).expect(wire == Set(2))
      .then(receive(1, 2)).then(acceptReply).then(applyReply).expect(delivery.pending == Set(1, 2))
      .then(resendTick).then(resend).expect(wire == Set(1, 2) and delivery.retryHead == 2)

  run bugForgetSentBeforeAckTest = start.then(offerWith(true, false, true)).expect(not(retainsUnacknowledged))

  run bugOverflowWithoutQuarantineTest = offerTwo.then(offerWith(false, true, true)).expect(not(withinCapacity))

  run bugDeliverDuplicateTest =
    start.then(receive(2, 1)).then(receiveWith(2, 1, false, true)).expect(not(receiptIsInOrder))

  run bugShareSequenceAcrossSendersTest =
    start.then(offer).then(receive(1, 1)).then(receiveWith(2, 1, true, false)).expect(not(receiptIsInOrder))

  run bugAcceptOldUidReplyTest =
    start.then(offer).then(deferReplyWith(reply(Ack, 2, 1), false)).expect(not(checksUidAtReceipt))

  run bugAcceptFutureReplyTest =
    start.then(offer).then(untrustedReply(reply(Ack, 1, 2))).then(beginReply)
      .then(completeReplyWith(TrustFuture)).expect(not(replyReleasesOnlyPrefix))

  run bugSkipAckThreeTest =
    readyToApplyAckThree.expect(delivery == ackThreeInFlight and wire == sequenceNumbers)
      .then(completeReplyWith(SkipAckThree)).expect(not(replyReleasesOnlyPrefix))

  run bugRetryInsideAckCallbackTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(resendWith(true, true)).expect(not(retryWaitsForCallback))

  run bugClearByUidTest = initWith(2).then(offer).then(newIncarnation).then(requestClear(1))
    .then(clearDeliveryWith(2, true)).expect(not(clearsOnlyNoticedIncarnation))

  run bugKeepUnexecutedOnStopTest = twoWaitingReplies.then(stopWith(false)).expect(not(stoppedStageClean))

  run bugOfferAfterDeadlineTest =
    pastDeadline.then(offerWith(true, true, false)).expect(not(expiredEventEndsDelivery))

  run bugRetryAfterDeadlineTest = pastDeadline.then(resendTickWith(false)).expect(not(expiredEventEndsDelivery))
}
