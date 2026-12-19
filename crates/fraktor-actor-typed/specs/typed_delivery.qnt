// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec, ConsumerControllerSpec and ProducerControllerImpl.
// A four-message window. Only one delivery can be outstanding.
// A replacement consumer resumes at the first unconfirmed sequence, or at the next
// sequence when every message was confirmed. A replaced consumer's Request grants no demand.
module typed_delivery {
  var sent: int
  var confirmed: int
  var advertised: int
  var limit: int
  var requested: int
  var acknowledged: int
  var delivered: int
  var first: int
  // The consumer has not received the first message of its session yet.
  var fresh: bool
  // Through of the Request the replaced consumer sends when it confirms its held delivery; 0 when none.
  var stale: int

  action init = all {
    sent' = 0, confirmed' = 0, advertised' = 0, limit' = 1,
    requested' = 1, acknowledged' = 0, delivered' = 0, first' = 1,
    fresh' = true, stale' = 0,
  }

  action send = all {
    requested > 0,
    val seq = sent + 1
    val opens = fresh and seq == first
    val end = if (opens) first + 3 else limit
    all {
      sent' = seq, confirmed' = confirmed, advertised' = advertised, limit' = end,
      requested' = if (seq < end) seq + 1 else 0,
      acknowledged' = if (seq < end) advertised else acknowledged,
      delivered' = if (delivered == 0 and (opens or not(fresh))) seq else delivered,
      first' = first, fresh' = (fresh and not(opens)), stale' = stale,
    },
  }

  action confirm = all {
    delivered > 0,
    val n = delivered
    val extend = limit - n == 2
    val firstConfirm = n == first
    val renewed = extend and requested == 0
    all {
      sent' = sent, confirmed' = n, advertised' = if (firstConfirm or extend) n else advertised,
      limit' = if (extend) limit + 2 else limit,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) n else acknowledged,
      delivered' = if (n < sent) n + 1 else 0,
      first' = first, fresh' = fresh, stale' = stale,
    },
  }

  action restart = all {
    sent > 0,
    val resend = sent > advertised
    val end = if (resend) advertised + 4 else limit
    val renewed = requested == 0 and sent < end
    all {
      sent' = sent, confirmed' = advertised, advertised' = advertised,
      limit' = end,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) advertised else acknowledged,
      delivered' = if (resend) advertised + 1 else 0,
      first' = if (resend) advertised + 1 else sent + 1,
      fresh' = not(resend),
      stale' = if (delivered > 0 and delivered == first) limit
        else if (delivered > 0 and limit - delivered == 2) limit + 2 else 0,
    },
  }

  action replaced = all {
    stale > 0,
    val applied = limit
    val renewed = requested == 0 and sent < applied
    all {
      sent' = sent, confirmed' = confirmed, advertised' = advertised,
      limit' = applied,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) advertised else acknowledged,
      delivered' = delivered, first' = first, fresh' = fresh, stale' = 0,
    },
  }

  action step = any { send, confirm, restart, replaced }
  val invariant = and {
    confirmed <= sent, delivered <= sent,
    delivered == 0 or delivered == confirmed + 1,
    delivered == 0 iff confirmed == sent,
    sent <= limit, limit <= advertised + 4,
    requested == (if (sent < limit) sent + 1 else 0),
    acknowledged <= advertised, advertised <= confirmed,
    first <= confirmed + 1,
    fresh implies sent == confirmed,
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
    .then(restart).expect(first == 3 and confirmed == 2 and limit == 6 and delivered == 3 and requested == 0 and acknowledged == 2 and stale == 8)
    .then(replaced).expect(limit == 6 and requested == 0 and stale == 0)
    .then(confirm).expect(confirmed == 3 and advertised == 3 and delivered == 4 and requested == 0 and acknowledged == 2)
    .then(confirm).expect(confirmed == 4 and advertised == 4 and limit == 8 and delivered == 5 and requested == 7 and acknowledged == 4)

  run idleRestartTest = init.then(send).expect(requested == 2 and delivered == 1)
    .then(confirm).expect(confirmed == 1 and advertised == 1 and delivered == 0 and requested == 2)
    .then(restart).expect(first == 2 and fresh and delivered == 0 and requested == 2 and stale == 0)
    .then(send).expect(delivered == 2 and limit == 5 and requested == 3 and acknowledged == 1 and not(fresh))
    .then(confirm).expect(advertised == 2 and delivered == 0)
}
