// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Reliable Delivery loss recovery, gap detection, retry timers, initial
// single-message send on consumer registration, and late-confirmation
// preservation (#2394, #2795).
//
// Pekko v2.0.0 source, in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala:223-263 (`RetryTimer`), :317-340 (gap
//   detection -> `Resend`, duplicate `first` -> `retryRequest`), :432-496
//   (`resending`), :609-619 (bounded stash), :656-665 (`receiveRetry`),
//   :722-738 (`retryRequest`).
// - ProducerControllerImpl.scala:422 (`ResendFirst` timer), :481-484
//   (`receiveRequest` resend on `viaTimeout` or `firstSeqNr`), :529-531
//   (`receiveAck` resend on `firstSeqNr`), :645-653 (`receiveResend`),
//   :674-712 (`receiveResendFirst`, `receiveRegisterConsumer`).
//
// Full resend before the association, read at the v2.0.0 commit
// 9fbd2283b1cf701c90a1223bf621942c191db61f:
// - ConsumerControllerImpl.scala:392-402 (a non-first message while
//   `receivedSeqNr == 0`: `Resend(0)`, `stashBuffer.clear()`, `resending`),
//   :434-463 (`resending`), :376-391 (the first message associates and is
//   delivered); ProducerControllerImpl.scala:645-653 (`Resend(0)` resends all
//   unconfirmed messages and marks the head as first).
// - ConsumerControllerSpec.scala:440-457 ("handle first message when waiting
//   for lost (resending)": messages stashed before `Start`, then `Resend(0)`).
// The Spec plays the producer by a probe and hands over the resent messages one
// by one. Added by fraktor: the route from the producer to the consumer keeps
// the resent messages back, so that a real producer answers `Resend(0)` while
// `resending`, the cleared stash, and the end of `resending` are seen apart.
//
// CAUTION (2026-12-23, #2394): Pekko v2.0.0 drops `unconfirmed` in `onAck`
// (`ProducerControllerImpl.scala:544`) even when a late confirmation from a
// replaced consumer arrives before the new consumer confirms `firstSeqNr`,
// which stops delivery to the new consumer. Fraktor preserves `unconfirmed`
// from `firstSeqNr` onward until `firstSeqNr` is confirmed so the new consumer
// receives every unconfirmed message in order.
module typed_delivery_retry {
  pure val WINDOW: int = 4
  pure val HALF: int = WINDOW / 2

  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  pure def nextRequestFlag(curRequested: bool, curThrough: int, curSent: int, newThrough: int): bool =
    if (newThrough > curThrough)
      curRequested or (newThrough > curSent and newThrough - curSent > 1)
    else
      curRequested

  var sent: int
  var delivered: int
  var received: int
  var confirmed: int
  var first: int
  var unconfirmedFrom: int
  var holding: bool
  var lost: int
  var resending: bool
  var consumerThrough: int
  var through: int
  var requested: bool
  // Head of the full resend that is on its way, marked as first; 0 if there is none.
  var resentFirst: int
  // The messages after that head are still on their way.
  var restHeld: bool

  action init = all {
    sent' = 0,
    delivered' = 0,
    received' = 0,
    confirmed' = 0,
    first' = 1,
    unconfirmedFrom' = 1,
    holding' = false,
    lost' = 0,
    resending' = false,
    consumerThrough' = 0,
    through' = 1,
    requested' = true,
    resentFirst' = 0,
    restHeld' = false,
  }

  // No full resend is under way.
  val settled = not(resending) and not(restHeld)

  // Producer sends the next message within the flow-control window and it arrives.
  action send = all {
    settled,
    requested,
    sent < through,
    not(holding),
    val seq = sent + 1
    val afterSendRequested = seq < through
    val associates = consumerThrough == 0 and delivered == 0 and lost == 0
    val nextConsumerThrough = if (associates) first - 1 + WINDOW else consumerThrough
    val nextThrough = if (associates) maxInt(through, nextConsumerThrough) else through
    val nextRequested = if (associates) nextRequestFlag(afterSendRequested, through, seq, nextConsumerThrough)
                        else afterSendRequested
    // If a prior message was lost and this arrives after it while consumer is idle,
    // consumer detects the gap and triggers Resend(expected), recovering immediately.
    val triggersGap = lost > 0 and seq > lost and delivered == 0
    all {
      sent' = seq,
      delivered' = if (delivered == 0 and lost == 0) seq
                   else if (triggersGap) lost
                   else delivered,
      received' = if (delivered == 0 and lost == 0) seq
                  else if (triggersGap) lost
                  else received,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = false,
      lost' = if (triggersGap) 0 else lost,
      resending' = false,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      requested' = nextRequested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // Producer sends the next message within the window and transport drops it.
  action sendAndDrop = all {
    settled,
    requested,
    sent < through,
    not(holding),
    lost == 0,
    val seq = sent + 1
    all {
      sent' = seq,
      delivered' = delivered,
      received' = received,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = false,
      lost' = seq,
      resending' = resending,
      consumerThrough' = consumerThrough,
      through' = through,
      requested' = seq < through,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // Consumer confirms the message in flight.
  action confirm = all {
    settled,
    delivered > 0,
    val n = delivered
    val confirmedFirst = n == first
    val nextHolding = if (confirmedFirst) false else holding
    val extendsWindow = not(confirmedFirst) and n <= consumerThrough and consumerThrough - n == HALF
    val advertises = confirmedFirst or extendsWindow
    val nextUnconfirmed = if (advertises and unconfirmedFrom <= n) n + 1 else unconfirmedFrom
    val nextConsumerThrough = if (extendsWindow) consumerThrough + HALF else consumerThrough
    val nextThrough = if (extendsWindow) maxInt(through, nextConsumerThrough) else through
    val nextRequested = if (extendsWindow) nextRequestFlag(requested, through, sent, nextConsumerThrough)
                        else requested
    // If a gap is ahead (lost == n + 1) and a later message was already stashed
    // (sent > lost), deliver_stashed detects the gap and triggers Resend(n + 1).
    // Confirming `first` also sends `Request(firstSeqNr)` to the producer, which
    // immediately calls `resendUnconfirmed` with all messages after `first`
    // (`ProducerControllerImpl.scala:481-484`), recovering the lost one among them.
    val triggersGap = lost == n + 1 and sent > lost
    val firstAckResends = confirmedFirst and lost > n
    val recoversLost = triggersGap or firstAckResends
    val hasNext = n < sent and lost != n + 1 and (not(holding) or nextUnconfirmed <= sent)
    val nextDelivered = if (hasNext or recoversLost) n + 1 else 0
    val nextReceived = if (hasNext or recoversLost) n + 1 else received
    all {
      sent' = sent,
      delivered' = nextDelivered,
      received' = nextReceived,
      confirmed' = n,
      first' = first,
      unconfirmedFrom' = nextUnconfirmed,
      holding' = nextHolding,
      lost' = if (recoversLost) 0 else lost,
      resending' = false,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      requested' = nextRequested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // Timer fires (`ResendFirst` for lost == first, or consumer `Retry` sending
  // `Request(viaTimeout = true)` / `Resend(expected)`), recovering the lost message.
  action retryTimer = all {
    settled,
    lost > 0,
    delivered == 0,
    val associates = consumerThrough == 0
    val nextConsumerThrough = if (associates) first - 1 + WINDOW else consumerThrough
    val nextThrough = if (associates) maxInt(through, nextConsumerThrough) else through
    val nextRequested = if (associates) nextRequestFlag(requested, through, sent, nextConsumerThrough)
                        else requested
    val nextUnconfirmed = if (not(associates) and not(holding) and unconfirmedFrom <= confirmed) confirmed + 1
                          else unconfirmedFrom
    all {
      sent' = sent,
      delivered' = lost,
      received' = lost,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = nextUnconfirmed,
      holding' = holding,
      lost' = 0,
      resending' = false,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      requested' = nextRequested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // A new consumer registers while unconfirmed messages exist: producer sends
  // only the first unconfirmed message (`unconfirmedFrom`) and holds the rest
  // until that first message is confirmed.
  action replaceConsumer = all {
    settled,
    unconfirmedFrom <= sent,
    not(holding),
    lost == 0,
    val nextConsumerThrough = unconfirmedFrom - 1 + WINDOW
    val nextThrough = maxInt(through, nextConsumerThrough)
    val nextRequested = nextRequestFlag(requested, through, sent, nextConsumerThrough)
    all {
      sent' = sent,
      delivered' = unconfirmedFrom,
      received' = unconfirmedFrom,
      confirmed' = unconfirmedFrom - 1,
      first' = unconfirmedFrom,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = true,
      lost' = 0,
      resending' = false,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      requested' = nextRequested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // A replaced consumer sends a late confirmation for a higher sequence while
  // the new consumer has not confirmed `first` yet: producer keeps `unconfirmedFrom`
  // intact so the new consumer will still receive every remaining message (#2394).
  action lateConfirmFromOldConsumer = all {
    settled,
    holding,
    sent > first,
    val preservedUnconfirmedFrom = unconfirmedFrom
    all {
      sent' = sent,
      delivered' = delivered,
      received' = received,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = preservedUnconfirmedFrom,
      holding' = holding,
      lost' = lost,
      resending' = resending,
      consumerThrough' = consumerThrough,
      through' = through,
      requested' = requested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  // The path to the consumer leads to a new consumer controller that the producer
  // does not know, as in sharding. Two messages, neither of them first, wait in
  // its stash until `Start`. The one at the head asks for a full resend; the other
  // one is dropped with the stash. `received` and `confirmed` stay those of the
  // former consumer until the new one is associated.
  action rerouteBeforeAssociation = all {
    settled,
    requested,
    delivered == 0,
    lost == 0,
    not(holding),
    sent > 0,
    confirmed == sent,
    unconfirmedFrom == sent + 1,
    sent + 2 <= through,
    val headSeq = sent + 1
    val deliveredOnArrival = 0
    val resentHead = headSeq
    all {
      sent' = sent + 2,
      delivered' = deliveredOnArrival,
      received' = received,
      confirmed' = confirmed,
      first' = headSeq,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = false,
      lost' = 0,
      resending' = true,
      consumerThrough' = 0,
      through' = through,
      requested' = sent + 2 < through,
      resentFirst' = resentHead,
      restHeld' = true,
    },
  }

  // The resent head is marked as first: it associates the consumer, ends
  // `resending`, and is delivered.
  action resentFirstArrives = all {
    resending,
    val headSeq = resentFirst
    val recovered = headSeq
    val nextConsumerThrough = headSeq - 1 + WINDOW
    all {
      sent' = sent,
      delivered' = recovered,
      received' = recovered,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = false,
      lost' = 0,
      resending' = false,
      consumerThrough' = nextConsumerThrough,
      through' = maxInt(through, nextConsumerThrough),
      requested' = nextRequestFlag(requested, through, sent, nextConsumerThrough),
      resentFirst' = 0,
      restHeld' = true,
    },
  }

  // The consumer confirms the head before the rest arrives. The stash was cleared,
  // so nothing follows from it.
  action confirmWhileRestIsHeld = all {
    restHeld,
    delivered > 0,
    val nextFromStash = 0
    all {
      sent' = sent,
      delivered' = nextFromStash,
      received' = received,
      confirmed' = delivered,
      first' = first,
      unconfirmedFrom' = delivered + 1,
      holding' = false,
      lost' = 0,
      resending' = false,
      consumerThrough' = consumerThrough,
      through' = through,
      requested' = requested,
      resentFirst' = 0,
      restHeld' = true,
    },
  }

  // The rest arrives. It is delivered at once, or stashed behind the head in flight.
  action resentRestArrives = all {
    restHeld,
    not(resending),
    val nextSeq = if (delivered == 0) confirmed + 1 else delivered
    all {
      sent' = sent,
      delivered' = nextSeq,
      received' = nextSeq,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = false,
      lost' = 0,
      resending' = false,
      consumerThrough' = consumerThrough,
      through' = through,
      requested' = requested,
      resentFirst' = 0,
      restHeld' = false,
    },
  }

  action step = any {
    send,
    sendAndDrop,
    confirm,
    retryTimer,
    replaceConsumer,
    lateConfirmFromOldConsumer,
    rerouteBeforeAssociation,
    resentFirstArrives,
    confirmWhileRestIsHeld,
    resentRestArrives,
  }

  val invariant = all {
    received <= sent,
    confirmed <= received,
    sent <= through,
    delivered == 0 or delivered == received,
    unconfirmedFrom >= 1 and unconfirmedFrom <= sent + 1,
    holding implies unconfirmedFrom == first,
    // A full resend starts at the first unconfirmed message, and nothing is
    // delivered until that message has arrived.
    resending implies restHeld and delivered == 0,
    resending implies resentFirst == unconfirmedFrom and first == unconfirmedFrom,
    not(resending) implies resentFirst == 0,
    restHeld implies lost == 0 and not(holding) and sent == first + 1,
  }

  run sendAndConfirmTest =
    init
      .then(send)
      .then(confirm)
      .then(send)
      .then(confirm)
      .expect(confirmed == 2 and invariant)

  run dropAndGapRecoverTest =
    init
      .then(send)
      .then(confirm)
      .then(sendAndDrop)
      .then(send)
      .then(confirm)
      .expect(confirmed == 2 and lost == 0 and invariant)

  run firstConfirmationRecoversLaterLossTest =
    init
      .then(send)
      .then(send)
      .then(sendAndDrop)
      .then(confirm)
      .expect(delivered == 2 and lost == 0 and invariant)
      .then(confirm)
      .expect(delivered == 3 and invariant)

  run fullResendBeforeAssociationTest =
    init
      .then(send)
      .then(confirm)
      .then(rerouteBeforeAssociation)
      .expect(resending and resentFirst == 2 and delivered == 0 and invariant)
      .then(resentFirstArrives)
      .expect(not(resending) and delivered == 2 and invariant)
      .then(confirmWhileRestIsHeld)
      .expect(confirmed == 2 and delivered == 0 and invariant)
      .then(resentRestArrives)
      .then(confirm)
      .expect(confirmed == 3 and sent == 3 and invariant)

  run fullResendStashedBehindHeadTest =
    init
      .then(send)
      .then(confirm)
      .then(rerouteBeforeAssociation)
      .then(resentFirstArrives)
      .then(resentRestArrives)
      .expect(delivered == 2 and invariant)
      .then(confirm)
      .then(confirm)
      .expect(confirmed == 3 and invariant)
}
