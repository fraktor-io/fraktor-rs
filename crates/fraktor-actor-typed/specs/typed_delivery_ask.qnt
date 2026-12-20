// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec "illustrate point-to-point usage with ask",
// ProducerControllerImpl and ConsumerControllerImpl.
// A message sent through askNextTo carries the ack flag. Confirming it without a Request
// sends Ack (ConsumerControllerImpl L564-592), and the producer replies to every asked
// sequence up to the highest confirmation it received (ProducerControllerImpl L535-559).
// One consumer replacement resends the unconfirmed messages with their flags, so an asked
// message confirmed by the replacement is still replied to.
// A four-message window. Only one delivery can be outstanding.
module typed_delivery_ask {
  var sent: int
  // Sequence held by the destination; 0 when none.
  var delivered: int
  // Sequence the current consumer requested up to.
  var window: int
  // Highest sequence the producer was requested to send by any consumer.
  var limit: int
  // Highest confirmation the producer received through Request or Ack.
  var advertised: int
  var requested: int
  var acknowledged: int
  var first: int
  // Sequences sent with MessageWithConfirmation.
  var asked: Set[int]
  // Sequences the producer replied to.
  var replied: Set[int]
  var restarted: bool

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def repliesUpTo(a: Set[int], adv: int): Set[int] = a.filter(s => s <= adv)

  action init = all {
    sent' = 0, delivered' = 0, window' = 0, limit' = 1, advertised' = 0, requested' = 1,
    acknowledged' = 0, first' = 1, asked' = Set(), replied' = Set(), restarted' = false,
  }

  action sendWith(ack: bool): bool = all {
    requested > 0,
    val seq = sent + 1
    val w = if (seq == 1) 4 else window
    val end = max(limit, w)
    all {
      sent' = seq, window' = w, limit' = end, advertised' = advertised,
      requested' = if (seq < end) seq + 1 else 0,
      acknowledged' = if (seq < end) advertised else acknowledged,
      delivered' = if (delivered == 0) seq else delivered,
      first' = first, asked' = if (ack) asked.union(Set(seq)) else asked, replied' = replied,
      restarted' = restarted,
    },
  }

  action send = sendWith(false)

  action ask = sendWith(true)

  action confirm = all {
    delivered > 0,
    val n = delivered
    val extend = window - n == 2
    val w = if (extend) window + 2 else window
    val end = max(limit, w)
    val acked = asked.contains(n)
    val adv = if (n == first or extend or acked) max(advertised, n) else advertised
    val renewed = requested == 0 and sent < end
    all {
      sent' = sent, window' = w, limit' = end, advertised' = adv,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) adv else acknowledged,
      delivered' = if (n < sent) n + 1 else 0,
      first' = first, asked' = asked, replied' = repliesUpTo(asked, adv), restarted' = restarted,
    },
  }

  // The replaced consumer holds its delivery unconfirmed; the replacement receives the
  // unconfirmed messages again from the first one, which opens its window.
  action restart = all {
    not(restarted), sent > advertised,
    val w = advertised + 4
    val end = max(limit, w)
    val renewed = requested == 0 and sent < end
    all {
      sent' = sent, window' = w, limit' = end, advertised' = advertised,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) advertised else acknowledged,
      delivered' = advertised + 1, first' = advertised + 1,
      asked' = asked, replied' = replied, restarted' = true,
    },
  }

  val windowBounds = and {
    delivered <= sent, delivered == 0 or delivered > advertised,
    sent <= limit, window <= limit, limit <= advertised + 4,
    requested == (if (sent < limit) sent + 1 else 0),
    acknowledged <= advertised,
    first <= advertised + 1,
    asked.forall(s => 1 <= s and s <= sent),
  }

  val invariant = windowBounds and replied == repliesUpTo(asked, advertised)

  // Check these bounds at init and after every action, then reuse them at the
  // next step so the solver need not derive them from the full send history.
  action step = all {
    assert(windowBounds),
    any { send, ask, confirm, restart },
  }

  // Sequence 1 is replied to through the Request after the first confirmation, 2 is not
  // asked, and 3 is confirmed without a Request, so it is replied to through Ack.
  run askTest = init.then(ask).then(send).then(ask)
    .expect(asked == Set(1, 3) and replied == Set())
    .then(confirm).expect(advertised == 1 and replied == Set(1))
    .then(confirm).expect(advertised == 2 and window == 6 and replied == Set(1))
    .then(confirm).expect(advertised == 3 and replied == Set(1, 3) and delivered == 0)

  // The replacement confirms 2 and 3 through Requests and 4 through Ack, because the
  // resent message 4 still carries the ack flag.
  run restartAckTest = init.then(ask).then(ask).then(ask).then(ask)
    .expect(sent == 4 and requested == 0 and delivered == 1)
    .then(confirm).expect(advertised == 1 and replied == Set(1))
    .then(restart).expect(first == 2 and delivered == 2 and window == 5 and requested == 5 and acknowledged == 1)
    .then(confirm).expect(advertised == 2 and replied == Set(1, 2))
    .then(confirm).expect(advertised == 3 and window == 7)
    .then(confirm).expect(advertised == 4 and replied == Set(1, 2, 3, 4) and delivered == 0)
}
