// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Reliable delivery of system messages: numbering, acknowledgement, resend, and clearing (#441).
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - Association.scala:392-476           -> `send` (393-396: a full control queue)
// - Association.scala:549-620           -> `requestClear`, `quarantinePeer` (607-620: before the handshake)
// - Association.scala:289-330           -> `completeHandshake`, `newIncarnation`
// - Handshake.scala:134-165             -> `mayTake` (nothing is taken before the handshake)
// - SystemMessageDelivery.scala:243-293 -> `takeMessage`, `takeClear`
// - SystemMessageDelivery.scala:319-326 -> `pullInput`, `mayTake` (when the stage asks for the next entry)
// - SystemMessageDelivery.scala:147-158 -> `resendTick`
// - SystemMessageDelivery.scala:215-236 -> `resend`
// - SystemMessageDelivery.scala:163-213 -> `untrustedReply`, `acceptReply`, `applyReply`
// - SystemMessageDelivery.scala:131-145 -> `stopStage`, `upstreamFinished`
// - SendQueue.scala:112-125, Association.scala:793-798 -> `endQueue`
// - SystemMessageDelivery.scala:295-316 -> `takeMessage` (the deadline), `clearQueues`
// - SystemMessageDelivery.scala:351-412 -> `receive`
// - ArteryTransport.scala:203-221       -> `newIncarnation` (the number grows by one, and quarantined
//                                          UIDs stay quarantined), `quarantinePeer`
// `loseCopy` is an event of the environment and has no counterpart in the code.
//
// Deliberate differences from Pekko:
// - Only system messages and clear notices take this way. The other control messages, which wait behind a running resend
//   in Pekko (274-291), are not here (docs/pekko-differences/453-control-message-order.yaml).
// - `untrustedReply` compares the UID only. Pekko compares the address while the UID is not known yet.
//   Here such a reply is refused. No message has been sent before the handshake, so it has nothing to release.
// - When the control stream fails, Pekko quarantines the peer even if no message is left, except after a
//   handshake timeout or a stop because of a quarantine (Association.scala:1040-1048). The stage does not
//   see why its stream ends, so the caller does that with `request_clear`. Here `quarantineOnStop` covers
//   the messages that are left.
// - Pekko starts a new stage by itself when the association gets the next message after the stream has
//   ended (Association.scala:965-1000). Here the caller does that with `restart`.
// - Time is counted in ticks (`ackAge`), not nanoseconds. Pekko starts its resend timer again with every
//   message (261); here the caller has the timer and calls `resend_tick`, and a tick may come at any time.
// - `deadLetters` counts what waits for the caller, which takes it with `takeDeadLetters`. Pekko sends each
//   message to the dead letters at once (268-273,311-315).
// - `decision`, `reception`, and `last` exist only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on: every action of `step` calls the method of the same
// name on `SystemMessageDelivery`, except `takeMessage`, `takeClear`, and `pullInput` (`take_next`),
// `receive` (`SystemMessageAcker::receive`), `acceptReply` and `untrustedReply` (`defer_reply`),
// `completeHandshake` and `newIncarnation` (`complete_handshake`),
// `stopStage` (`stop`), and `loseCopy` (the wire of the replay).
//
// Model bounds: the send buffer and the control queue hold two entries, as in the replay. The walk stops
// adding replies at three (`replyBound`); the code has no such limit.
module remote_system_message {
  // delivery.phase tracks fraktor_remote_kernel_domain::system_message::DeliveryPhase.
  // One sending stage and one receiving stage with two sender UIDs. The wire is a lossy,
  // unordered set of copies; copies may arrive more than once. Sequence numbers 1..3 exercise holes and
  // overflow.
  type Phase = Open | Draining | Stopped
  type ReplyKind = Ack | Nack
  type Reply = { kind: ReplyKind, uid: int, seq: int }
  type Queued = System | Clear(int)
  type AdmittedReply = { reply: Reply, peerAtReceipt: int }
  type ReplyRule = Cumulative | TrustFuture | SkipAckThree | ResendOnNack
  type Decision = NoDecision | AppliedReply({ before: int, highest: int, seq: int }) | Expired
  type Reception =
    | NoReception | Received({ from: int, seq: int, before: int, kind: ReplyKind, reply: int, delivered: bool })
  type Delivery = {
    // `peer` is a UID, which says nothing about order, or 0 before the handshake. `peerIncarnation` counts
    // the peers of the association, and `incarnation` is the last count the stage noticed.
    peer: int, peerIncarnation: int, peerQuarantined: bool, quarantined: Set[int], incarnation: int, phase: Phase,
    highest: int, acked: int, pending: Set[int], retryHead: int,
    idle: bool, ackAge: int, deadLetters: int, quarantineOnStop: bool, decision: Decision,
    waitingReplies: List[AdmittedReply],
    // The control queue, and whether the stage has asked for its next entry already.
    queue: List[Queued], demand: bool,
    firstSender: int, otherSender: int, reception: Reception,
  }

  var delivery: Delivery
  var wire: Set[int]
  // What the last events of three kinds did. A clear notice: its number, the incarnation the stage had
  // noticed, whether it cleared, and how many entries of the queue it overtook. A reply: the head of the
  // resend before and after it. A full control queue: the peer that the refused message was for.
  type Last = {
    notice: int, noticed: int, cleared: bool, overtook: int, headBefore: int, headAfter: int, overflowed: int,
  }
  var last: Last

  pure val sequenceNumbers = Set(1, 2, 3)
  pure val capacity = 2
  pure val queueCapacity = 2
  pure val replyBound = 3
  pure val giveUpAge = 2

  pure def fresh(peer: int): Delivery = {
    peer: peer, peerIncarnation: 1, peerQuarantined: false, quarantined: Set(), incarnation: 1, phase: Open,
    highest: 0, acked: 0, pending: Set(), retryHead: 0, idle: false,
    ackAge: 0, deadLetters: 0, quarantineOnStop: false, decision: NoDecision,
    waitingReplies: List(), queue: List(), demand: true,
    firstSender: 0, otherSender: 0, reception: NoReception,
  }

  pure def running(d: Delivery): bool = d.phase == Open or d.phase == Draining

  pure val nothingYet: Last = {
    notice: 0, noticed: 0, cleared: true, overtook: 0, headBefore: 0, headAfter: 0, overflowed: 0,
  }

  action initWith(uid: int): bool = all { delivery' = fresh(uid), wire' = Set(), last' = nothingYet }

  // The UID of the restarted peer is the larger one in some walks and the smaller one in others. The walks
  // from 0 start before the handshake.
  action init = {
    nondet firstUid = Set(0, 1, 2).oneOf()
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
    ...d, phase: Stopped, retryHead: 0, waitingReplies: List(),
  }

  // The queue ends with the stream. The peer is quarantined for the system messages left in it.
  pure def endQueue(d: Delivery): Delivery = {
    val left = d.queue.select(entry => entry == System).length()
    { ...d, queue: List(), deadLetters: d.deadLetters + left, quarantineOnStop: d.quarantineOnStop or left > 0 }
  }

  pure def discardAndStop(d: Delivery): Delivery = {
    val ended = endQueue(clearQueues(d))
    { ...stoppedStage(ended), quarantineOnStop: ended.quarantineOnStop or d.pending != Set() }
  }

  pure def endExpired(d: Delivery): Delivery = { ...discardAndStop(d), decision: Expired }

  pure def queueFull(d: Delivery): bool = d.queue.length() >= queueCapacity

  pure def enqueue(d: Delivery, entry: Queued): Delivery =
    if (d.phase != Open or queueFull(d)) d else { ...d, queue: d.queue.append(entry) }

  pure def quarantinePeer(d: Delivery): Delivery =
    if (d.peer == 0 or d.peerQuarantined) d
    else {
      val marked = { ...d, peerQuarantined: true, quarantined: d.quarantined.union(Set(d.peer)) }
      enqueue(marked, Clear(d.peerIncarnation))
    }

  // Association.send. A quarantined peer gets no message. A full queue refuses the message and quarantines
  // the peer, unless its UID is not known yet.
  action sendWith(checkQuarantine: bool, quarantinesWhenFull: bool): bool = {
    val refused = checkQuarantine and delivery.peerQuarantined
    val overflows = not(refused) and queueFull(delivery)
    all {
      delivery.phase == Open,
      delivery' = if (refused) delivery
        else if (not(overflows)) enqueue(delivery, System)
        else if (quarantinesWhenFull) quarantinePeer(delivery)
        else delivery,
      wire' = wire,
      last' = if (overflows) { ...last, overflowed: delivery.peer } else last,
    }
  }

  action send = sendWith(true, true)

  // onPull asks for an entry only while no resend waits. An entry asked for earlier is still taken. The
  // handshake in front of the stage holds every entry back until the UID of the peer is known.
  pure def mayTake(d: Delivery, waitsForResend: bool): bool = and {
    d.phase == Open,
    d.peer != 0,
    d.demand or not(d.idle) and d.retryHead == 0 or not(waitsForResend),
  }

  pure def entryAt(d: Delivery, position: int): Queued =
    if (d.queue.length() > position) d.queue[position] else System

  pure def withoutHead(d: Delivery): List[Queued] = if (d.queue == List()) List() else d.queue.tail()

  // The queue is empty. The next entry is taken when it comes.
  action pullInput = all {
    mayTake(delivery, true) and not(delivery.demand) and delivery.queue == List(),
    delivery' = { ...delivery, demand: true },
    wire' = wire, last' = last,
  }

  action takeMessageWith(
    enforceCapacity: bool, retainOnSend: bool, checkDeadline: bool, waitsForResend: bool
  ): bool = {
    val full = enforceCapacity and delivery.highest - delivery.acked >= capacity
    // The stage asks again at once after an overflow.
    val taken = { ...delivery, queue: withoutHead(delivery), demand: full }
    val d = if (not(full) and taken.incarnation != taken.peerIncarnation) clearQueues(taken) else taken
    val seq = d.highest + 1
    val expired = not(full) and deadlineExpired(d)
    val ends = expired and checkDeadline
    val sendNow = not(d.idle) and d.retryHead == 0
    all {
      mayTake(delivery, waitsForResend),
      delivery.queue != List() and entryAt(delivery, 0) == System,
      full or ends or sequenceNumbers.contains(seq),
      delivery' = if (full) { ...quarantinePeer(d), deadLetters: d.deadLetters + 1 }
      else if (ends) endExpired(d)
      else {
        ...d, highest: seq,
        pending: if (retainOnSend or not(sendNow)) d.pending.union(Set(seq)) else d.pending,
        retryHead: if (d.idle and d.retryHead == 0) seq else d.retryHead,
        ackAge: if (d.pending == Set()) 0 else d.ackAge,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else if (sendNow and not(full)) wire.union(Set(seq)) else wire, last' = last,
    }
  }

  action takeMessage = takeMessageWith(true, true, true, true)

  action loseCopy(seq: int): bool = all {
    wire.contains(seq),
    delivery' = delivery,
    wire' = wire.exclude(Set(seq)), last' = last,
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
      wire' = wire, last' = last,
    }
  }

  action receive(from: int, seq: int): bool = receiveWith(from, seq, true, true)

  action deferReplyWith(reply: Reply, checkUid: bool, limited: bool): bool = all {
    delivery.phase != Stopped and delivery.waitingReplies.length() < replyBound,
    delivery' = if ((reply.uid == delivery.peer or not(checkUid))
        and not(limited and delivery.waitingReplies.length() >= 2))
      { ...delivery, waitingReplies: delivery.waitingReplies.append({ reply: reply, peerAtReceipt: delivery.peer }) }
      else delivery,
    wire' = wire, last' = last,
  }

  action deferReply(reply: Reply): bool = deferReplyWith(reply, true, false)

  action acceptReply = match delivery.reception {
    | Received(r) => all {
      r.from == 1,
      deferReply({ kind: r.kind, uid: delivery.peer, seq: r.reply }),
    }
    | NoReception => all { false, delivery' = delivery, wire' = wire, last' = last }
  }

  action untrustedReply(reply: Reply): bool = all {
    reply.uid != delivery.peer or reply.seq > delivery.highest,
    deferReply(reply),
  }

  pure def prefix(acked: int, highest: int, seq: int): int =
    if (seq <= highest and seq > acked) seq else acked

  // notify checks the UID before queuing the callback. The callback applies the whole reply at once.
  action applyReplyWith(rule: ReplyRule): bool = {
    val d = delivery
    val waits = d.waitingReplies != List()
    val reply = if (waits) d.waitingReplies.head().reply else { kind: Ack, uid: 0, seq: 0 }
    val acked = if (rule == TrustFuture and reply.seq > d.highest) d.highest
      else if (rule == SkipAckThree and reply.kind == Ack and reply.seq == 3) d.acked
      else prefix(d.acked, d.highest, reply.seq)
    val done = d.phase == Draining and acked > d.acked and acked == d.highest
    val resends = rule == ResendOnNack and reply.kind == Nack and d.retryHead == 0 and acked < d.highest
    val updated = {
      ...d, acked: acked, pending: d.pending.filter(seq => seq > acked),
      ackAge: if (reply.kind == Ack or reply.seq <= d.highest) 0 else d.ackAge,
      retryHead: if (resends) acked + 1 else d.retryHead,
      waitingReplies: if (waits) d.waitingReplies.tail() else List(),
      decision: AppliedReply({ before: d.acked, highest: d.highest, seq: reply.seq }),
    }
    all {
      d.phase != Stopped and waits,
      delivery' = if (done) stoppedStage(updated) else updated,
      wire' = wire, last' = { ...last, headBefore: d.retryHead, headAfter: updated.retryHead },
    }
  }

  action applyReply = applyReplyWith(Cumulative)

  action resendTickWith(checkDeadline: bool): bool = {
    val d = delivery
    val expired = deadlineExpired(d)
    val ends = expired and checkDeadline
    all {
      running(d) and d.pending != Set() and (d.retryHead == 0 or expired),
      delivery' = if (ends) endExpired(d) else {
        ...d, retryHead: if (d.retryHead == 0) d.acked + 1 else d.retryHead,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else wire, last' = last,
    }
  }

  action resendTick = resendTickWith(true)

  // A resend that notices a new incarnation clears the queues, but still sends the message it took
  // from them, with a number of the earlier incarnation.
  action resendWith(sendsTaken: bool): bool = {
    val d = delivery
    val changed = d.incarnation != d.peerIncarnation
    all {
      running(d) and not(d.idle) and d.retryHead != 0,
      delivery' = if (changed) clearQueues(d)
        else { ...d, retryHead: if (d.retryHead == d.highest) 0 else d.retryHead + 1 },
      wire' = if (changed and not(sendsTaken)) wire else wire.union(Set(d.retryHead)), last' = last,
    }
  }

  action resend = resendWith(true)

  action idleTransport = all {
    running(delivery) and not(delivery.idle),
    delivery' = { ...delivery, idle: true },
    wire' = Set(), last' = last,
  }

  action resumeTransport = all {
    running(delivery) and delivery.idle,
    delivery' = { ...delivery, idle: false },
    wire' = wire, last' = last,
  }

  action upstreamFinishedWith(endsQueue: bool): bool = all {
    delivery.phase == Open,
    delivery' = {
      val ended = if (endsQueue) endQueue(delivery) else delivery
      if (delivery.pending == Set()) stoppedStage(ended) else { ...ended, phase: Draining }
    },
    wire' = wire, last' = last,
  }

  action upstreamFinished = upstreamFinishedWith(true)

  action waitWithoutAck = all {
    running(delivery) and delivery.pending != Set() and delivery.ackAge < giveUpAge,
    delivery' = { ...delivery, ackAge: delivery.ackAge + 1 },
    wire' = wire, last' = last,
  }

  action stopWith(clean: bool): bool = all {
    delivery.phase != Stopped,
    delivery' = if (clean) discardAndStop(delivery) else { ...delivery, phase: Stopped },
    wire' = Set(), last' = last,
  }

  action stopStage = stopWith(true)

  // Association.scala:554-620 clears the current incarnation if its UID is quarantined, and the one
  // before it if any other UID is. The notice waits in the control queue behind the messages before it,
  // and is lost if the queue is full or has ended. Before the handshake the request is ignored.
  action requestClear(uid: int): bool = all {
    delivery' = if (delivery.peer == 0) delivery
      else if (uid == delivery.peer) quarantinePeer(delivery)
      else enqueue(delivery, Clear(delivery.peerIncarnation - 1)),
    wire' = wire, last' = last,
  }

  pure def uidOf(incarnation: int, d: Delivery): int =
    if ((d.peerIncarnation - incarnation) % 2 == 0) d.peer else 3 - d.peer

  // SystemMessageDelivery.scala:278-283 compares it with the stage's last observed incarnation.
  action takeClearWith(position: int, compareUids: bool): bool = match entryAt(delivery, position) {
    | Clear(incarnation) => {
      val d = {
        ...delivery, demand: true,
        queue: if (position == 0) withoutHead(delivery) else delivery.queue.slice(0, position),
      }
      val clears = if (compareUids) uidOf(incarnation, d) <= uidOf(d.incarnation, d)
        else incarnation <= d.incarnation
      all {
        mayTake(delivery, true),
        delivery' = if (clears) clearQueues(d) else d,
        wire' = wire,
        last' = {
          ...last, notice: incarnation, noticed: d.incarnation, cleared: clears, overtook: position,
        },
      }
    }
    | System => all { false, delivery' = delivery, wire' = wire, last' = last }
  }

  action takeClear = takeClearWith(0, false)

  // The first UID of the peer belongs to the first incarnation.
  action completeHandshake(uid: int): bool = all {
    delivery.peer == 0,
    delivery' = { ...delivery, peer: uid },
    wire' = wire, last' = last,
  }

  // The stage notices the new association on send or resend. Queued replies stay on the stage. A late
  // handshake can bring an earlier UID back.
  action newIncarnationWith(keepQuarantined: bool): bool = all {
    delivery.peer != 0 and delivery.peerIncarnation < 3,
    delivery' = {
      ...delivery, peer: 3 - delivery.peer, peerIncarnation: delivery.peerIncarnation + 1, idle: false,
      peerQuarantined: keepQuarantined and delivery.quarantined.contains(3 - delivery.peer),
      reception: NoReception, firstSender: 0, otherSender: 0, decision: NoDecision,
    },
    wire' = Set(), last' = last,
  }

  action newIncarnation = newIncarnationWith(true)

  // The next message after the stop starts a new stage of the same association.
  action restartWith(keepQuarantined: bool): bool = all {
    delivery.phase == Stopped,
    delivery' = {
      ...clearQueues(delivery), phase: Open, idle: false, demand: true, quarantineOnStop: false,
      peerQuarantined: keepQuarantined and delivery.peerQuarantined,
    },
    wire' = wire, last' = last,
  }

  action restart = restartWith(true)

  action takeDeadLetters = all {
    delivery.deadLetters != 0,
    delivery' = { ...delivery, deadLetters: 0 },
    wire' = wire, last' = last,
  }

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet seq = sequenceNumbers.oneOf()
    nondet kind = Set(Ack, Nack).oneOf()
    any {
      send, takeMessage, takeClear, pullInput, loseCopy(seq), receive(uid, seq), acceptReply,
      untrustedReply({ kind: kind, uid: uid, seq: seq }), applyReply,
      resendTick, resend, idleTransport, resumeTransport, upstreamFinished,
      waitWithoutAck, stopStage, restart, takeDeadLetters, requestClear(uid), completeHandshake(uid), newIncarnation,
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

  val checksUidAtReceipt =
    delivery.waitingReplies.indices().forall(i => admittedFromPeer(delivery.waitingReplies[i]))

  // Only the timer starts a resend, and only the free outlet advances it.
  val repliesLeaveTheResendAlone = last.headBefore == last.headAfter

  val stoppedStageClean = delivery.phase == Stopped implies
    delivery.pending == Set() and delivery.retryHead == 0 and delivery.waitingReplies == List()

  val queueEndsWithTheStream = and {
    delivery.queue.length() <= queueCapacity,
    delivery.phase != Open implies delivery.queue == List(),
  }

  val expiredEventEndsDelivery = delivery.decision == Expired implies
    delivery.phase == Stopped and delivery.quarantineOnStop

  val handlesNoticesInQueueOrder = last.overtook == 0

  val remembersQuarantine = delivery.peerQuarantined == delivery.quarantined.contains(delivery.peer)

  val fullQueueQuarantinesThePeer = last.overflowed == 0 or delivery.quarantined.contains(last.overflowed)

  val quarantinesOnlyAfterTheHandshake = delivery.peer == 0 implies and {
    delivery.quarantined == Set(), delivery.pending == Set(),
    delivery.queue.select(entry => entry != System) == List(),
  }

  // A notice clears exactly the incarnations up to the one it names, whatever their UIDs are.
  val clearsOnlyNoticedIncarnation = last.cleared == (last.notice <= last.noticed)

  val safetyProperties = and {
    retainsUnacknowledged, withinCapacity, receiptIsInOrder, replyReleasesOnlyPrefix,
    checksUidAtReceipt, repliesLeaveTheResendAlone, stoppedStageClean, expiredEventEndsDelivery,
    clearsOnlyNoticedIncarnation, queueEndsWithTheStream, handlesNoticesInQueueOrder, remembersQuarantine,
    fullQueueQuarantinesThePeer, quarantinesOnlyAfterTheHandshake,
  }

  // Check the clauses together in one solver query.
  val invariant = Set(safetyProperties).forall(holds => holds)

  // Each broken action keeps its name, so that the replay sees which one it took.
  action forgetInFlight = takeMessageWith(true, false, true, true)
  action overflow = takeMessageWith(false, true, true, true)
  action duplicate = receiveWith(2, 1, false, true)
  action sharedSequence = receiveWith(2, 1, true, false)
  action staleReply = deferReplyWith({ kind: Ack, uid: 3 - delivery.peer, seq: 1 }, false, false)
  action futureReply = applyReplyWith(TrustFuture)
  action skipAckThree = applyReplyWith(SkipAckThree)
  action resendOnNack = applyReplyWith(ResendOnNack)
  // A tick that comes while replies wait is lost.
  action loseTick = all {
    delivery.waitingReplies != List(), running(delivery) and delivery.pending != Set(),
    delivery.retryHead == 0 and not(deadlineExpired(delivery)),
    delivery' = delivery, wire' = wire, last' = last,
  }
  action fullQueueKeepsPeer = all {
    queueFull(delivery) and delivery.peer != 0 and not(delivery.peerQuarantined), sendWith(true, false),
  }
  action quarantineUnknown = all {
    delivery.phase == Open and delivery.peer == 0 and queueFull(delivery),
    delivery' = { ...delivery, peerQuarantined: true, quarantined: Set(0) },
    wire' = wire, last' = last,
  }
  action dropTaken = all { delivery.incarnation != delivery.peerIncarnation, resendWith(false) }
  action keepOnStop = stopWith(false)
  action skipOfferDeadline = takeMessageWith(true, true, false, true)
  action skipRetryDeadline = resendTickWith(false)
  action clearByUid = takeClearWith(0, true)
  // A notice overtakes the message in front of it.
  action clearJumps = all { entryAt(delivery, 0) == System, takeClearWith(1, false) }
  action forgetRepeatedClear = all {
    delivery.phase == Open and delivery.queue == List(Clear(delivery.peerIncarnation - 1)),
    delivery' = delivery, wire' = wire, last' = last,
  }
  action takeInResend = all { not(mayTake(delivery, true)), takeMessageWith(true, true, true, false) }
  action sendToQuarantined = all { delivery.peerQuarantined and not(queueFull(delivery)), sendWith(false, true) }
  action restartForgetsQuarantine = all { delivery.peerQuarantined, restartWith(false) }
  action keepDeadLetters = all { delivery.deadLetters != 0, delivery' = delivery, wire' = wire, last' = last }
  action keepQueue = all { delivery.queue != List(), upstreamFinishedWith(false) }
  action limitReplies = all {
    delivery.waitingReplies.length() == 2,
    deferReplyWith({ kind: Ack, uid: delivery.peer, seq: 1 }, true, true),
  }

  action mutantForgetInFlightStep = any { step, forgetInFlight }
  action mutantOverflowStep = any { step, overflow }
  action mutantDuplicateStep = any { step, duplicate }
  action mutantSharedSequenceStep = any { step, sharedSequence }
  action mutantStaleReplyStep = any { step, staleReply }
  action mutantFutureReplyStep = any { step, futureReply }
  action mutantSkipAckThreeStep = any { step, skipAckThree }
  action mutantResendOnNackStep = any { step, resendOnNack }
  action mutantLoseTickStep = any { step, loseTick }
  action mutantFullQueueKeepsPeerStep = any { step, fullQueueKeepsPeer }
  action mutantQuarantineUnknownStep = any { step, quarantineUnknown }
  action forgetQuarantine = all { delivery.quarantined.contains(3 - delivery.peer), newIncarnationWith(false) }
  action mutantForgetQuarantineStep = any { step, forgetQuarantine }
  action mutantDropTakenStep = any { step, dropTaken }
  action mutantKeepOnStopStep = any { step, keepOnStop }
  action mutantSkipOfferDeadlineStep = any { step, skipOfferDeadline }
  action mutantSkipRetryDeadlineStep = any { step, skipRetryDeadline }
  action mutantClearByUidStep = any { step, clearByUid }
  action mutantClearJumpsStep = any { step, clearJumps }
  action mutantKeepDeadLettersStep = any { step, keepDeadLetters }
  action mutantKeepQueueStep = any { step, keepQueue }
  action mutantForgetRepeatedClearStep = any { step, forgetRepeatedClear }
  action mutantTakeInResendStep = any { step, takeInResend }
  action mutantSendToQuarantinedStep = any { step, sendToQuarantined }
  action mutantRestartForgetsQuarantineStep = any { step, restartForgetsQuarantine }
  action mutantLimitRepliesStep = any { step, limitReplies }

  pure def reply(kind: ReplyKind, uid: int, seq: int): Reply = { kind: kind, uid: uid, seq: seq }

  action offer = send.then(takeMessage)
  action offerTwo = start.then(offer).then(offer)
  action pastDeadline = start.then(offer).then(waitWithoutAck).then(waitWithoutAck)
  action twoWaitingReplies = offerTwo.then(receive(1, 1)).then(acceptReply).then(receive(1, 2)).then(acceptReply)

  action readyToApplyAckThree =
    offerTwo.then(receive(1, 1)).then(acceptReply).then(applyReply).then(offer)
      .then(receive(1, 2)).then(receive(1, 3)).then(acceptReply)

  pure val ackThreeWaits = {
    ...fresh(1), highest: 3, acked: 1, pending: Set(2, 3), demand: false, firstSender: 3,
    waitingReplies: List({ reply: reply(Ack, 1, 3), peerAtReceipt: 1 }),
    decision: AppliedReply({ before: 0, highest: 2, seq: 1 }),
    reception: Received({ from: 1, seq: 3, before: 2, kind: Ack, reply: 3, delivered: true }),
  }

  // bugSkipAckThreeTest reaches this state through the ordinary actions before applying the mutation.
  action initForAckThree = all { delivery' = ackThreeWaits, wire' = sequenceNumbers, last' = nothingYet }

  pure val replyWaitsInResend = {
    ...fresh(1), highest: 2, pending: Set(1, 2), demand: false, retryHead: 1, firstSender: 1,
    waitingReplies: List({ reply: reply(Ack, 1, 1), peerAtReceipt: 1 }),
    reception: Received({ from: 1, seq: 1, before: 0, kind: Ack, reply: 1, delivered: true }),
  }

  // repliesAndTheResendTest reaches this state through the ordinary actions.
  action initForRetry = all { delivery' = replyWaitsInResend, wire' = Set(1, 2), last' = nothingYet }

  pure val sendPastDeadline = {
    ...fresh(1), highest: 1, pending: Set(1), ackAge: giveUpAge, demand: false, queue: List(System),
  }

  // bugOfferAfterDeadlineTest reaches this state through the ordinary actions.
  action initPastDeadline = all { delivery' = sendPastDeadline, wire' = Set(1), last' = nothingYet }

  run inFlightAndCumulativeAckTest =
    offerTwo.expect(delivery.pending == Set(1, 2) and wire == Set(1, 2))
      .then(receive(1, 1)).then(acceptReply).then(receive(1, 2)).then(acceptReply)
      .then(applyReply).expect(delivery.pending == Set(2) and delivery.waitingReplies.length() == 1)
      .then(applyReply).expect(delivery.pending == Set())
      .then(readyToApplyAckThree).expect(delivery.acked == 1 and delivery.highest == 3)
      .then(applyReply).expect(delivery.acked == 3 and delivery.pending == Set())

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

  // The restarted peer takes the old number 1 for the first message of the new incarnation. As in Pekko,
  // the first message that is really from the new incarnation is then acknowledged but not delivered.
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
      .then(requestClear(1)).expect(delivery.queue == List(Clear(1)))

  run noOpAckLeavesStageDrainingTest =
    start.then(offer).then(receive(1, 1)).then(acceptReply)
      .then(upstreamFinished).then(resendTick).then(newIncarnation).then(resend)
      .expect(delivery.phase == Draining and delivery.pending == Set())
      .then(applyReply).expect(delivery.phase == Draining and delivery.acked == 0)

  // A reply neither starts nor advances a resend, and a tick or the end of the upstream between two
  // replies is handled.
  run repliesAndTheResendTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply)
      .expect(delivery == replyWaitsInResend and wire == Set(1, 2))
      .then(applyReply).expect(delivery.pending == Set(2) and delivery.retryHead == 1)
      .then(resend).then(resend).then(receive(1, 1)).expect(delivery.firstSender == 1 and receiptIsInOrder)
      .then(twoWaitingReplies).then(applyReply).then(resendTick).expect(delivery.retryHead == 2)
      .then(applyReply).expect(delivery.pending == Set() and delivery.retryHead == 2)
      .then(twoWaitingReplies).then(applyReply).then(upstreamFinished).expect(delivery.phase == Draining)
      .then(applyReply).expect(delivery.phase == Stopped)

  // Without a UID there is nobody to quarantine, so a full queue refuses only the message at hand.
  run unknownPeerIsNotQuarantinedTest =
    initWith(0).then(requestClear(1)).then(send).then(send).then(send)
      .expect(not(delivery.peerQuarantined) and delivery.queue == List(System, System))
      .expect(not(mayTake(delivery, true)))
      .then(completeHandshake(1)).expect(delivery.peerIncarnation == 1)
      .then(takeMessage).expect(delivery.pending == Set(1) and wire == Set(1))
      .then(send).then(send).expect(delivery.peerQuarantined and delivery.queue == List(System, System))

  run overflowQuarantinesAndClearsTest =
    offerTwo.then(waitWithoutAck).then(waitWithoutAck).then(send).then(send).then(takeMessage)
      .expect(delivery.phase == Open and delivery.peerQuarantined and delivery.deadLetters == 1)
      .expect(delivery.queue == List(System, Clear(1)))
      .then(takeMessage)
      .expect(delivery.pending == Set(1, 2) and delivery.deadLetters == 2 and delivery.queue == List(Clear(1)))
      .then(send).expect(delivery.queue == List(Clear(1)))
      .then(takeClear)
      .expect(delivery.pending == Set() and delivery.deadLetters == 4 and delivery.queue == List())

  run stageChecksAnnouncedIncarnationTest =
    start.then(offer).then(requestClear(1))
      .expect(delivery.phase == Open and delivery.pending == Set(1) and delivery.queue == List(Clear(1)))
      .then(takeClear).expect(delivery.pending == Set() and delivery.deadLetters == 1)
      .then(offerTwo).then(newIncarnation).then(offer)
      .expect(delivery.phase == Open and delivery.peerQuarantined and delivery.incarnation == 1 and delivery.peer == 2)
      .then(takeClear).expect(delivery.pending == Set(1, 2) and delivery.incarnation == 1)
      .then(requestClear(1)).then(takeClear).expect(delivery.pending == Set() and delivery.incarnation == 2)
      .then(requestClear(1)).then(takeClear).expect(delivery.deadLetters == 3)

  // A notice and the messages around it are handled in the order they were queued in, and a repeated
  // notice is queued again.
  run controlQueueKeepsItsOrderTest =
    start.then(offer).then(newIncarnation).then(requestClear(1)).then(send)
      .expect(delivery.queue == List(Clear(1), System) and delivery.pending == Set(1))
      .then(takeClear).expect(delivery.pending == Set() and delivery.deadLetters == 1 and delivery.incarnation == 2)
      .then(takeMessage).expect(delivery.pending == Set(1) and delivery.deadLetters == 1)
      .then(start).then(send).then(requestClear(2)).then(takeMessage).expect(delivery.pending == Set(1))
      .then(requestClear(2)).expect(delivery.queue == List(Clear(0), Clear(0)))
      .then(send).expect(delivery.peerQuarantined and delivery.queue == List(Clear(0), Clear(0)))
      .then(takeClear).then(takeClear).expect(delivery.pending == Set() and delivery.queue == List())

  // An entry that the stage asked for before the resend is taken; the one after it waits.
  run entriesWaitBehindTheResendTest =
    start.then(offer).then(pullInput).then(resendTick).then(send).then(takeMessage)
      .expect(delivery.pending == Set(1, 2) and delivery.retryHead == 1 and wire == Set(1))
      .then(send).expect(not(mayTake(delivery, true)))
      .then(resend).then(resend).then(takeMessage).expect(delivery.peerQuarantined and delivery.deadLetters == 1)
      .then(start).then(offer).then(pullInput).then(resendTick).then(newIncarnation).then(requestClear(2))
      .then(takeClear).expect(delivery.retryHead == 1 and delivery.demand)

  // The same steps with the UIDs in descending order. A quarantine of a UID that is not the current
  // one announces the incarnation before it.
  run clearComparesIncarnationsNotUidsTest =
    initWith(2).then(offer).then(newIncarnation).then(requestClear(1)).then(takeClear)
      .expect(delivery.pending == Set(1) and delivery.incarnation == 1)
      .then(requestClear(2)).then(takeClear)
      .expect(delivery.pending == Set() and delivery.deadLetters == 1 and delivery.incarnation == 2)

  run abruptStopAndGiveUpTest =
    twoWaitingReplies.then(resendTick).then(requestClear(1)).then(stopStage)
      .expect(stoppedStageClean and delivery.phase == Stopped)
      .expect(delivery.deadLetters == 2 and delivery.quarantineOnStop)
      .then(offerTwo).then(send).then(stopStage).expect(delivery.deadLetters == 3 and delivery.quarantineOnStop)
      .then(pastDeadline).then(offer)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(start).then(offer).then(resendTick).then(waitWithoutAck).then(waitWithoutAck).then(resendTick)
      .expect(expiredEventEndsDelivery and stoppedStageClean and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(offerTwo).then(waitWithoutAck).then(receive(1, 1)).then(acceptReply).then(applyReply)
      .expect(delivery.ackAge == 0 and delivery.pending == Set(2))
      .then(waitWithoutAck).then(resendTick).expect(delivery.phase == Open and delivery.retryHead == 2)

  run upstreamEndEndsTheQueueTest =
    start.then(offer).then(send).then(upstreamFinished)
      .expect(delivery.phase == Draining and delivery.queue == List() and delivery.deadLetters == 1)
      .expect(delivery.quarantineOnStop).then(send).fail()

  run stoppedStageDoesNotReopenTest =
    start.then(offer).then(stopStage).expect(delivery.quarantineOnStop)
      .then(newIncarnation).expect(delivery.phase == Stopped and delivery.peer == 2 and delivery.incarnation == 1)
      .then(requestClear(2)).expect(delivery.peerQuarantined and delivery.queue == List())
      .then(newIncarnation).then(takeDeadLetters).then(restart).expect(delivery.deadLetters == 0)
      .expect(delivery.phase == Open and delivery.incarnation == 3 and delivery.quarantined == Set(2))
      .then(offer).expect(delivery.pending == Set(1) and wire == Set(1))

  run idleOnlyStopsTransportTest =
    offerTwo.then(idleTransport).expect(wire == Set() and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resendTick).then(resend).then(resend)
      .then(receive(1, 1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set() and delivery.phase == Open)
      .then(start).then(offer).then(pullInput).then(idleTransport).then(offer)
      .expect(delivery.retryHead == 2 and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resend).expect(wire == Set(2))
      .then(receive(1, 2)).then(acceptReply).then(applyReply).expect(delivery.pending == Set(1, 2))
      .then(resendTick).then(resend).expect(wire == Set(1, 2) and delivery.retryHead == 2)

  run bugForgetSentBeforeAckTest = start.then(send).then(forgetInFlight).expect(not(retainsUnacknowledged))

  run bugOverflowWithoutQuarantineTest = offerTwo.then(send).then(overflow).expect(not(withinCapacity))

  run bugDeliverDuplicateTest =
    start.then(receive(2, 1)).then(receiveWith(2, 1, false, true)).expect(not(receiptIsInOrder))

  run bugShareSequenceAcrossSendersTest =
    start.then(offer).then(receive(1, 1)).then(receiveWith(2, 1, true, false)).expect(not(receiptIsInOrder))

  run bugAcceptOldUidReplyTest =
    start.then(offer).then(deferReplyWith(reply(Ack, 2, 1), false, false)).expect(not(checksUidAtReceipt))

  run bugAcceptFutureReplyTest =
    start.then(offer).then(untrustedReply(reply(Ack, 1, 2)))
      .then(applyReplyWith(TrustFuture)).expect(not(replyReleasesOnlyPrefix))

  run bugSkipAckThreeTest =
    readyToApplyAckThree.expect(delivery == ackThreeWaits and wire == sequenceNumbers)
      .then(applyReplyWith(SkipAckThree)).expect(not(replyReleasesOnlyPrefix))

  run bugResendOnNackTest =
    start.then(offer).then(untrustedReply(reply(Nack, 1, 2))).then(resendOnNack)
      .expect(not(repliesLeaveTheResendAlone))

  run bugFullQueueKeepsPeerTest =
    start.then(send).then(send).then(fullQueueKeepsPeer).expect(not(fullQueueQuarantinesThePeer))

  run bugQuarantineUnknownPeerTest =
    initWith(0).then(send).then(send).then(quarantineUnknown).expect(not(quarantinesOnlyAfterTheHandshake))

  run bugClearByUidTest = initWith(2).then(offer).then(newIncarnation).then(requestClear(1))
    .then(clearByUid).expect(not(clearsOnlyNoticedIncarnation))

  run bugKeepUnexecutedOnStopTest = twoWaitingReplies.then(stopWith(false)).expect(not(stoppedStageClean))

  run bugOfferAfterDeadlineTest =
    pastDeadline.then(send).expect(delivery == sendPastDeadline and wire == Set(1)).then(skipOfferDeadline).expect(not(expiredEventEndsDelivery))

  run bugRetryAfterDeadlineTest = pastDeadline.then(resendTickWith(false)).expect(not(expiredEventEndsDelivery))

  run bugClearOvertakesTest =
    start.then(send).then(requestClear(1)).then(clearJumps).expect(not(handlesNoticesInQueueOrder))

  run bugKeepQueueAtEndTest = start.then(send).then(keepQueue).expect(not(queueEndsWithTheStream))

  run bugRestartForgetsQuarantineTest =
    start.then(stopStage).then(requestClear(1)).then(restartForgetsQuarantine).expect(not(remembersQuarantine))
}
