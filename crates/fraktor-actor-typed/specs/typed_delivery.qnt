// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec and ConsumerControllerSpec.
// Fill a four-message window before confirming. Only one delivery can be outstanding.
module typed_delivery {
  var sent: int
  var confirmed: int
  var limit: int
  var requested: int
  var acknowledged: int
  var delivered: int

  action init = all {
    sent' = 0, confirmed' = 0, limit' = 1,
    requested' = 1, acknowledged' = 0, delivered' = 0,
  }

  action send = all {
    requested > 0,
    val seq = sent + 1
    val end = if (seq == 1) 4 else limit
    all {
      sent' = seq, confirmed' = confirmed, limit' = end,
      requested' = if (seq < end) seq + 1 else 0,
      acknowledged' = acknowledged,
      delivered' = if (seq == 1) 1 else delivered,
    },
  }

  action confirm = all {
    requested == 0, delivered > confirmed,
    val n = confirmed + 1
    val extend = limit - n == 2
    all {
      sent' = sent, confirmed' = n, limit' = if (extend) limit + 2 else limit,
      requested' = if (extend) sent + 1 else 0,
      acknowledged' = if (extend) n else acknowledged,
      delivered' = delivered + 1,
    },
  }

  action step = any { send, confirm }
  val invariant = and {
    confirmed <= delivered, delivered <= sent, delivered <= confirmed + 1,
    delivered == 0 iff sent == 0,
    sent <= limit, limit <= confirmed + 4,
    requested == (if (sent < limit) sent + 1 else 0),
    acknowledged <= confirmed,
  }

  run windowTest = init.then(send).then(send).then(send).then(send)
    .expect(requested == 0 and delivered == 1)
    .then(confirm).expect(requested == 0 and delivered == 2)
    .then(confirm).expect(requested == 5 and acknowledged == 2 and delivered == 3)
}
