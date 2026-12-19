// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec and ConsumerControllerSpec.
// Fill a four-message window before confirming. Only one delivery can be outstanding.
// A replacement consumer resumes at the first unconfirmed sequence.
module typed_delivery {
  var sent: int
  var confirmed: int
  var advertised: int
  var limit: int
  var requested: int
  var acknowledged: int
  var delivered: int
  var first: int

  action init = all {
    sent' = 0, confirmed' = 0, advertised' = 0, limit' = 1,
    requested' = 1, acknowledged' = 0, delivered' = 0, first' = 1,
  }

  action send = all {
    requested > 0,
    val seq = sent + 1
    val end = if (seq == 1) 4 else limit
    all {
      sent' = seq, confirmed' = confirmed, advertised' = advertised, limit' = end,
      requested' = if (seq < end) seq + 1 else 0,
      acknowledged' = acknowledged,
      delivered' = if (seq == 1) 1 else delivered,
      first' = first,
    },
  }

  action confirm = all {
    requested == 0, delivered > confirmed,
    val n = confirmed + 1
    val extend = limit - n == 2
    val firstConfirm = n == first
    all {
      sent' = sent, confirmed' = n, advertised' = if (firstConfirm or extend) n else advertised,
      limit' = if (extend) limit + 2 else limit,
      requested' = if (extend) sent + 1 else 0,
      acknowledged' = if (extend) n else acknowledged,
      delivered' = delivered + 1,
      first' = first,
    },
  }

  action restart = all {
    requested == 0, sent == advertised + 4,
    all {
      sent' = sent, confirmed' = advertised, advertised' = advertised,
      limit' = advertised + 4, requested' = 0, acknowledged' = acknowledged,
      delivered' = advertised + 1, first' = advertised + 1,
    },
  }

  action step = any { send, confirm, restart }
  val invariant = and {
    confirmed <= delivered, delivered <= sent, delivered <= confirmed + 1,
    delivered == 0 iff sent == 0,
    sent <= limit, limit <= confirmed + 4,
    requested == (if (sent < limit) sent + 1 else 0),
    acknowledged <= advertised, advertised <= confirmed,
    first <= confirmed + 1,
  }

  run windowTest = init.then(send).then(send).then(send).then(send)
    .expect(requested == 0 and delivered == 1)
    .then(confirm).expect(requested == 0 and delivered == 2)
    .then(confirm).expect(requested == 5 and acknowledged == 2 and delivered == 3)

  run restartTest = init.then(send).then(send).then(send).then(send)
    .expect(sent == 4 and requested == 0 and delivered == 1)
    .then(confirm).expect(confirmed == 1 and advertised == 1 and acknowledged == 0 and delivered == 2)
    .then(confirm).expect(limit == 6 and requested == 5 and acknowledged == 2 and advertised == 2 and delivered == 3)
    .then(send).then(send).expect(sent == 6 and requested == 0 and delivered == 3)
    .then(confirm).expect(confirmed == 3 and advertised == 2 and delivered == 4)
    .then(restart).expect(first == 3 and confirmed == 2 and limit == 6 and delivered == 3 and requested == 0 and acknowledged == 2)
    .then(confirm).expect(confirmed == 3 and advertised == 3 and delivered == 4 and requested == 0 and acknowledged == 2)
    .then(confirm).expect(confirmed == 4 and advertised == 4 and limit == 8 and delivered == 5 and requested == 7 and acknowledged == 4)
}
