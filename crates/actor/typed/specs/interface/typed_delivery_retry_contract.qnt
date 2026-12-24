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
//   (`receiveAck` resend on `firstSeqNr`), :645-652 (`receiveResend`),
//   :674-712 (`receiveResendFirst`, `receiveRegisterConsumer`).
//
// CAUTION (2026-12-23, #2394): Pekko v2.0.0 drops `unconfirmed` in `onAck`
// (`ProducerControllerImpl.scala:544`) even when a late confirmation from a
// replaced consumer arrives before the new consumer confirms `firstSeqNr`,
// which stops delivery to the new consumer. Fraktor preserves `unconfirmed`
// from `firstSeqNr` onward until `firstSeqNr` is confirmed so the new consumer
// receives every unconfirmed message in order.
module typed_delivery_retry {
  pure val WINDOW: int = 4

  var sent: int
  var delivered: int
  var received: int
  var confirmed: int
  var first: int
  var unconfirmedFrom: int
  var holding: bool
  var lost: int
  var resending: bool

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
  }

  // Producer sends the next message within the flow-control window and it arrives.
  action send = all {
    sent < confirmed + WINDOW,
    not(holding),
    val seq = sent + 1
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
    },
  }

  // Producer sends the next message within the window and transport drops it.
  action sendAndDrop = all {
    sent < confirmed + WINDOW,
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
    },
  }

  // Consumer confirms the message in flight.
  action confirm = all {
    delivered > 0,
    val n = delivered
    val confirmedFirst = n == first
    val nextHolding = if (confirmedFirst) false else holding
    val nextUnconfirmed = if (unconfirmedFrom <= n) n + 1 else unconfirmedFrom
    // If a gap is ahead (lost == n + 1) and a later message was already stashed
    // (sent > lost), deliver_stashed detects the gap and triggers Resend(n + 1).
    val triggersGap = lost == n + 1 and sent > lost
    val hasNext = n < sent and lost != n + 1
    val nextDelivered = if (hasNext or triggersGap) n + 1 else 0
    val nextReceived = if (hasNext or triggersGap) n + 1 else received
    all {
      sent' = sent,
      delivered' = nextDelivered,
      received' = nextReceived,
      confirmed' = n,
      first' = first,
      unconfirmedFrom' = nextUnconfirmed,
      holding' = nextHolding,
      lost' = if (triggersGap) 0 else lost,
      resending' = false,
    },
  }

  // Timer fires (`ResendFirst` for lost == first, or consumer `Retry` sending
  // `Request(viaTimeout = true)` / `Resend(expected)`), recovering the lost message.
  action retryTimer = all {
    lost > 0,
    delivered == 0,
    all {
      sent' = sent,
      delivered' = lost,
      received' = lost,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = holding,
      lost' = 0,
      resending' = false,
    },
  }

  // A new consumer registers while unconfirmed messages exist: producer sends
  // only the first unconfirmed message (`unconfirmedFrom`) and holds the rest
  // until that first message is confirmed.
  action replaceConsumer = all {
    unconfirmedFrom <= sent,
    not(holding),
    lost == 0,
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
    },
  }

  // A replaced consumer sends a late confirmation for a higher sequence while
  // the new consumer has not confirmed `first` yet: producer keeps `unconfirmedFrom`
  // intact so the new consumer will still receive every remaining message (#2394).
  action lateConfirmFromOldConsumer = all {
    holding,
    sent > first,
    all {
      sent' = sent,
      delivered' = delivered,
      received' = received,
      confirmed' = confirmed,
      first' = first,
      unconfirmedFrom' = unconfirmedFrom,
      holding' = holding,
      lost' = lost,
      resending' = resending,
    },
  }

  action step = any {
    send,
    sendAndDrop,
    confirm,
    retryTimer,
    replaceConsumer,
    lateConfirmFromOldConsumer,
  }

  val invariant = all {
    received <= sent,
    confirmed <= received,
    delivered == 0 or delivered == received,
    unconfirmedFrom >= 1 and unconfirmedFrom <= sent + 1,
    holding implies unconfirmedFrom == first,
  }
}
