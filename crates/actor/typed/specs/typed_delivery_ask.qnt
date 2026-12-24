// spec-kind: impl
// Messages sent through askNextTo, their replies, and a message sent without demand.
//
// Pekko v2.0.0 source, in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala L555-605 (`waitingForConfirmation`: Request or Ack).
// - ProducerControllerImpl.scala L405-447 and L449-455 (`onMsg`, `checkOnMsgRequestedState`),
//   L463-559 (`receiveRequest`, `receiveAck`, `onAck`), L696-711 (`receiveRegisterConsumer`).
//
// A message sent through askNextTo carries the ack flag. Confirming it without a Request sends
// Ack, and the producer replies to every asked sequence up to the highest confirmation it
// received. One consumer replacement resends the unconfirmed messages with their flags, so an
// asked message confirmed by the replacement is still replied to. A message without demand fails
// the producer controller. The consumer still confirms what it holds, and nobody is replied to.
//
// Deliberate differences of the model, and why:
// - No message is lost and no timer runs. The controllers have no recovery from losses and no
//   timers yet (#433, #2394).
// - A replacement receives every unconfirmed message at once. Pekko sends the first one and
//   waits for its confirmation (#2394). The consumer receives the same sequence.
// - The mailboxes are not in the state. A step runs until the controllers are idle, which is
//   what the replay observes.
// - A failed producer controller only stops. Supervision is not modeled, nor two producers that
//   answer the same RequestNext (L686-694). `reliable_delivery_producer_test.rs` covers both.
// - `restarted` has no counterpart in Pekko. It limits a trace to one replacement.
// - A window of five messages. It is odd, so half of it is rounded down (L575-576). The other two
//   delivery models use a window of four.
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
  // The producer controller failed, because a message arrived without demand.
  var failed: bool

  pure val WINDOW = 5
  // What the consumer requests more, and what is left when it does.
  pure val HALF = WINDOW / 2
  pure def max(a: int, b: int): int = if (a > b) a else b
  // ProducerControllerImpl L499-512: a Request asks the producer again only when it raises the
  // limit past the next sequence.
  pure def renews(asked: int, last: int, before: int, after: int): bool =
    asked == 0 and after > before and after > last + 1
  pure def repliesUpTo(a: Set[int], adv: int): Set[int] = a.filter(s => s <= adv)

  action init = all {
    sent' = 0, delivered' = 0, window' = 0, limit' = 1, advertised' = 0, requested' = 1,
    acknowledged' = 0, first' = 1, asked' = Set(), replied' = Set(), restarted' = false,
    failed' = false,
  }

  action sendWith(ack: bool): bool = all {
    requested > 0,
    val seq = sent + 1
    val w = if (seq == 1) WINDOW else window
    val end = max(limit, w)
    val room = seq < limit
    val renewed = not(room) and renews(0, seq, limit, end)
    all {
      sent' = seq, window' = w, limit' = end, advertised' = advertised,
      requested' = if (room or renewed) seq + 1 else 0,
      acknowledged' = if (room) advertised else if (renewed) 0 else acknowledged,
      delivered' = if (delivered == 0) seq else delivered,
      first' = first, asked' = if (ack) asked.union(Set(seq)) else asked, replied' = replied,
      restarted' = restarted, failed' = failed,
    },
  }

  action send = sendWith(false)

  action ask = sendWith(true)

  action confirm = all {
    delivered > 0,
    val n = delivered
    val extend = window - n == HALF
    val w = if (extend) window + HALF else window
    val end = if (failed) limit else max(limit, w)
    val acked = asked.contains(n)
    val adv = if (not(failed) and (n == first or extend or acked)) max(advertised, n) else advertised
    val renewed = not(failed) and renews(requested, sent, limit, end)
    all {
      sent' = sent, window' = w, limit' = end, advertised' = adv,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) n else acknowledged,
      delivered' = if (n < sent) n + 1 else 0,
      first' = first, asked' = asked, replied' = repliesUpTo(asked, adv), restarted' = restarted,
      failed' = failed,
    },
  }

  // The replaced consumer holds its delivery unconfirmed; the replacement receives the
  // unconfirmed messages again from the first one, which opens its window.
  action restart = all {
    not(failed), not(restarted), sent > advertised,
    val w = advertised + WINDOW
    val end = max(limit, w)
    val renewed = renews(requested, sent, limit, end)
    all {
      sent' = sent, window' = w, limit' = end, advertised' = advertised,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) 0 else acknowledged,
      delivered' = advertised + 1, first' = advertised + 1,
      asked' = asked, replied' = replied, restarted' = true, failed' = failed,
    },
  }

  // ProducerControllerImpl L449-455: one message for each RequestNext. Another one fails the
  // producer controller instead of being dropped.
  action overrun = all {
    requested == 0, not(failed),
    failed' = true,
    sent' = sent, delivered' = delivered, window' = window, limit' = limit, advertised' = advertised,
    requested' = requested, acknowledged' = acknowledged, first' = first, asked' = asked, replied' = replied,
    restarted' = restarted,
  }

  val windowBounds = and {
    delivered <= sent, delivered == 0 or delivered > advertised,
    sent <= limit, failed or window <= limit, limit <= advertised + WINDOW,
    requested == 0 or (requested == sent + 1 and sent < limit),
    sent + 1 < limit implies requested > 0,
    acknowledged <= advertised,
    first <= advertised + 1,
    asked.forall(s => 1 <= s and s <= sent),
  }

  val invariant = windowBounds and replied == repliesUpTo(asked, advertised)

  // Check these bounds at init and after every action, then reuse them at the
  // next step so the solver need not derive them from the full send history.
  action step = all {
    assert(windowBounds),
    any { send, ask, confirm, restart, overrun },
  }

  // Without `overrun`, so that a replay follows the replies for longer.
  action demandStep = all {
    assert(windowBounds),
    any { send, ask, confirm, restart },
  }

  // Sequence 1 is replied to through the Request after the first confirmation, 2 is confirmed
  // without a Request, so it is replied to through Ack, and 3 is not asked. The Request after 3
  // raises the limit by 2, so two more messages follow and then none.
  run askTest = init.then(ask).then(ask).then(send)
    .expect(asked == Set(1, 2) and replied == Set())
    .then(confirm).expect(advertised == 1 and replied == Set(1))
    .then(confirm).expect(advertised == 2 and window == 5 and replied == Set(1, 2))
    .then(confirm).expect(advertised == 3 and window == 7 and replied == Set(1, 2) and delivered == 0)
    .then(send).then(send).then(send).expect(requested == 7).then(send).expect(requested == 0)

  // The replacement confirms 2 and 4 through Requests, and 3 and 5 through Ack, because the
  // resent messages still carry the ack flag.
  run restartAckTest = init.then(ask).then(ask).then(ask).then(ask).then(ask)
    .expect(sent == 5 and requested == 0 and delivered == 1)
    .then(confirm).expect(advertised == 1 and replied == Set(1))
    .then(restart).expect(first == 2 and delivered == 2 and window == 6 and requested == 0 and acknowledged == 0)
    .then(confirm).expect(advertised == 2 and replied == Set(1, 2))
    .then(confirm).expect(advertised == 3 and window == 6 and requested == 0)
    .then(confirm).expect(advertised == 4 and window == 8 and requested == 6 and acknowledged == 4)
    .then(confirm).expect(advertised == 5 and replied == Set(1, 2, 3, 4, 5) and delivered == 0)

  // Five messages use up the demand, so another one fails the producer controller. The consumer
  // still receives what was sent, and no confirmation is replied to.
  run overrunTest = init.then(ask).then(ask).then(ask).then(ask).then(ask).expect(requested == 0)
    .then(overrun).expect(failed and delivered == 1 and sent == 5)
    .then(confirm).then(confirm).expect(delivered == 3 and requested == 0 and replied == Set())
}
