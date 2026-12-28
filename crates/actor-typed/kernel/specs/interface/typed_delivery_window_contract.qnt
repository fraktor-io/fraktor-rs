// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Reliable Delivery flow-control window bounds, window-0 confirmation failure,
// and replacement window-1 repeated-request failure (#2615).
//
// Pekko v2.0.0 source, in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery:
// - ConsumerController.scala:217,239-245 (accepts flowControlWindow = 0)
// - internal/ConsumerControllerImpl.scala:379-388 (initial Request on first SequencedMessage),
//   :565-584 (confirming first message unconditionally sends Request without seqNr <= requestedSeqNr),
//   :722-734 (retryRequest sends Request(confirmedSeqNr, requestedSeqNr))
// - internal/ProducerControllerImpl.scala:102-108 (Request requires confirmedSeqNr <= requestUpToSeqNr)
module typed_delivery_window {
  pure def maxInt(a: int, b: int): int = if (a >= b) a else b

  var windowSize: int
  var sent: int
  var delivered: int
  var confirmed: int
  var first: int
  var consumerThrough: int
  var through: int
  var consumerFailed: bool

  action initWith(winSize: int): bool = all {
    windowSize' = winSize,
    sent' = 0,
    delivered' = 0,
    confirmed' = 0,
    first' = 1,
    consumerThrough' = 0,
    through' = 1,
    consumerFailed' = false,
  }

  action init = initWith(4)

  action initWindowZero = initWith(0)

  // Producer sends the next message within its limit.
  action send = all {
    not(consumerFailed),
    windowSize != 1,
    sent < through,
    val seq = sent + 1
    val associates = consumerThrough == 0 and first == 1 and seq == 1
    val nextConsumerThrough = if (associates) first - 1 + windowSize else consumerThrough
    val nextThrough = if (associates) maxInt(through, nextConsumerThrough) else through
    all {
      windowSize' = windowSize,
      sent' = seq,
      delivered' = if (delivered == 0) seq else delivered,
      confirmed' = confirmed,
      first' = first,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      consumerFailed' = false,
    },
  }

  // Consumer confirms the message in flight. Confirming `first` unconditionally
  // constructs `Request(confirmedSeqNr = n, requestUpToSeqNr = consumerThrough)`,
  // which fails with IllegalArgumentException when n > consumerThrough (window 0).
  action confirm = all {
    not(consumerFailed),
    delivered > 0,
    val n = delivered
    val confirmedFirst = n == first
    val half = windowSize / 2
    val extendsWindow = not(confirmedFirst) and n <= consumerThrough and consumerThrough - n == half
    val advertises = confirmedFirst or extendsWindow
    val nextConsumerThrough = if (extendsWindow) consumerThrough + half else consumerThrough
    val fails = advertises and n > nextConsumerThrough
    val nextThrough = if (not(fails) and extendsWindow) maxInt(through, nextConsumerThrough) else through
    val nextDelivered = if (fails) 0 else if (n < sent) n + 1 else 0
    all {
      windowSize' = windowSize,
      sent' = sent,
      delivered' = nextDelivered,
      confirmed' = n,
      first' = first,
      consumerThrough' = nextConsumerThrough,
      through' = nextThrough,
      consumerFailed' = fails,
    },
  }

  // A replacement consumer controller with window 1 registers while 2 unconfirmed
  // messages exist on the producer; producer resends from seq 1.
  action replaceWithWindowOne = all {
    not(consumerFailed),
    windowSize == 4,
    sent == 2,
    confirmed == 0,
    all {
      windowSize' = 1,
      sent' = sent,
      delivered' = 1,
      confirmed' = 0,
      first' = 1,
      consumerThrough' = 1,
      through' = through,
      consumerFailed' = false,
    },
  }

  // Retry timer fires while idle after confirming past `consumerThrough`:
  // constructs `Request(confirmedSeqNr = confirmed, requestUpToSeqNr = consumerThrough)`,
  // which fails with IllegalArgumentException when confirmed > consumerThrough.
  action retryRequest = all {
    not(consumerFailed),
    delivered == 0,
    confirmed > 0,
    val fails = confirmed > consumerThrough
    all {
      windowSize' = windowSize,
      sent' = sent,
      delivered' = 0,
      confirmed' = confirmed,
      first' = first,
      consumerThrough' = consumerThrough,
      through' = through,
      consumerFailed' = fails,
    },
  }

  // Once the consumer controller fails with IllegalArgumentException it stops
  // and no further transitions alter the observed state.
  action idleAfterFailure = all {
    consumerFailed,
    windowSize' = windowSize,
    sent' = sent,
    delivered' = delivered,
    confirmed' = confirmed,
    first' = first,
    consumerThrough' = consumerThrough,
    through' = through,
    consumerFailed' = consumerFailed,
  }

  action step = any {
    send,
    confirm,
    replaceWithWindowOne,
    retryRequest,
    idleAfterFailure,
  }

  action stepZero = any {
    send,
    confirm,
    idleAfterFailure,
  }

  val invariant = all {
    sent >= 0,
    confirmed >= 0,
    confirmed <= sent,
    delivered >= 0,
    delivered <= sent,
    consumerFailed implies (delivered == 0 and confirmed > consumerThrough),
  }

  run windowZeroFailsOnFirstConfirmTest =
    initWindowZero
      .then(send)
      .then(confirm)
      .expect(consumerFailed and confirmed == 1 and consumerThrough == 0 and delivered == 0)

  run windowOneReplacementFailsOnRetryTest =
    init
      .then(send)
      .then(send)
      .then(replaceWithWindowOne)
      .then(confirm)
      .then(confirm)
      .then(retryRequest)
      .expect(consumerFailed and confirmed == 2 and consumerThrough == 1 and delivered == 0)

  run windowFourRenewsDemandTest =
    init
      .then(send)
      .then(send)
      .then(confirm)
      .then(confirm)
      .expect(not(consumerFailed) and consumerThrough == 6 and through == 6)
}
