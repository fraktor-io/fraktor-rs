// spec-kind: impl
// One producer controller and the consumer controllers that replace each other.
//
// Pekko v2.0.0 source, in actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal:
// - ConsumerControllerImpl.scala L299-322, L373-392 (delivery and the first message), L555-629
//   (`waitingForConfirmation`), L635-637 and L668-681 (`Start` again), L737-741 (`postStop`).
// - ProducerControllerImpl.scala L463-533 (`receiveRequest`, `receiveAck`), L696-711
//   (`receiveRegisterConsumer`).
//
// A replacement consumer resumes at the first unconfirmed sequence, or at the next sequence when
// every message was confirmed. The producer keeps the highest requested sequence and the highest
// confirmation from any consumer. A RequestNext that follows a Request carries the confirmation
// of that Request, which is 0 for the first one of a consumer. The consumer accepts the next
// expected sequence even past its own window. A replaced consumer either stays alive (`restart`)
// and may confirm late (`replaced`), or stops first (`stop`) and acknowledges its last
// confirmation.
//
// Deliberate differences of the model, and why:
// - No message is lost and no timer runs. The controllers have no recovery
//   from losses and no timers yet (#433, #2394).
// - A replacement receives every unconfirmed message at once. Pekko sends the first one and
//   waits for its confirmation (#2394). The consumer receives the same sequence.
// - The mailboxes are not in the state. A step runs until the controllers are idle, which is
//   what the replay observes.
// - Which destination is watched is not modeled, nor that the controller stops with it
//   (ConsumerControllerImpl.scala L677-678, L711-714). `a_replaced_destination_may_stop` covers it.
// - Each delivery is confirmed once. In Pekko and here `Confirmed` carries no sequence, so a late one
//   from the previous destination confirms the message then in flight (L556-605), and one with
//   nothing in flight is unhandled (L716-719). `reliable_delivery_consumer_test.rs` covers both.
// - `staleSeq` and `staleThrough` have no counterpart in Pekko. They hold the Request that a
//   replaced consumer sends later, which in Pekko is a message not sent yet. Only the consumer
//   replaced last is followed.
// - A four-message window.
module typed_delivery {
  var sent: int
  var confirmed: int
  // Highest confirmation the producer received from any consumer.
  var advertised: int
  // Highest sequence the producer was requested to send by any consumer.
  var limit: int
  // Sequence the current consumer requested up to.
  var window: int
  var requested: int
  var acknowledged: int
  var delivered: int
  // Highest sequence the current consumer accepted.
  var received: int
  var first: int
  // The consumer has not received the first message of its session yet.
  var fresh: bool
  // The Request the replaced consumer sends when it confirms its held delivery; 0 when none.
  var staleSeq: int
  var staleThrough: int

  pure def max(a: int, b: int): int = if (a > b) a else b

  // ProducerControllerImpl L499-512: a Request asks the producer again only when it raises the
  // limit past the next sequence.
  pure def renews(asked: int, last: int, before: int, after: int): bool =
    asked == 0 and after > before and after > last + 1

  action init = all {
    sent' = 0, confirmed' = 0, advertised' = 0, limit' = 1, window' = 0,
    requested' = 1, acknowledged' = 0, delivered' = 0, received' = 0, first' = 1,
    fresh' = true, staleSeq' = 0, staleThrough' = 0,
  }

  action send = all {
    requested > 0,
    val seq = sent + 1
    val opens = fresh and seq == first
    val accepted = opens or not(fresh)
    val w = if (opens) first + 3 else window
    val end = max(limit, w)
    val room = seq < limit
    val renewed = not(room) and renews(0, seq, limit, end)
    all {
      sent' = seq, confirmed' = confirmed, advertised' = advertised, limit' = end, window' = w,
      requested' = if (room or renewed) seq + 1 else 0,
      acknowledged' = if (room) advertised else if (renewed) 0 else acknowledged,
      delivered' = if (delivered == 0 and accepted) seq else delivered,
      received' = if (accepted) seq else received,
      first' = first, fresh' = (fresh and not(opens)), staleSeq' = staleSeq, staleThrough' = staleThrough,
    },
  }

  action confirm = all {
    delivered > 0,
    val n = delivered
    val extend = window - n == 2
    val w = if (extend) window + 2 else window
    val end = max(limit, w)
    val adv = if (n == first or extend) max(advertised, n) else advertised
    val renewed = renews(requested, sent, limit, end)
    all {
      sent' = sent, confirmed' = n, advertised' = adv, limit' = end, window' = w,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) n else acknowledged,
      delivered' = if (n < received) n + 1 else 0, received' = received,
      first' = first, fresh' = fresh, staleSeq' = staleSeq, staleThrough' = staleThrough,
    },
  }

  // `reported` is the highest confirmation the producer knows when the replacement registers.
  action replace(reported: int, lateSeq: int, lateThrough: int): bool = {
    val resend = sent > reported
    val w = if (resend) reported + 4 else window
    val end = max(limit, w)
    val renewed = renews(requested, sent, limit, end)
    all {
      sent' = sent, confirmed' = reported, advertised' = reported, limit' = end, window' = w,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) 0 else acknowledged,
      delivered' = if (resend) reported + 1 else 0, received' = sent,
      first' = if (resend) reported + 1 else sent + 1,
      fresh' = not(resend),
      staleSeq' = lateSeq, staleThrough' = lateThrough,
    }
  }

  action restart = all {
    sent > 0,
    val held = delivered > 0
    replace(
      advertised,
      if (held and (delivered == first or window - delivered == 2)) delivered else 0,
      if (held and delivered == first) window else if (held and window - delivered == 2) window + 2 else 0,
    ),
  }

  // ConsumerControllerImpl L737-741: a consumer that stops acknowledges its last confirmation,
  // so its replacement does not receive a confirmed message again.
  action stop = all {
    sent > 0,
    replace(max(advertised, confirmed), 0, 0),
  }

  // ConsumerControllerImpl L635-637: a destination that starts again receives the delivery in
  // flight again. Nothing else changes.
  action start = all {
    delivered > 0,
    delivered' = delivered,
    sent' = sent, confirmed' = confirmed, advertised' = advertised, limit' = limit, window' = window,
    requested' = requested, acknowledged' = acknowledged, received' = received, first' = first,
    fresh' = fresh, staleSeq' = staleSeq, staleThrough' = staleThrough,
  }

  action replaced = all {
    staleSeq > 0,
    val adv = max(advertised, staleSeq)
    val end = max(limit, staleThrough)
    val renewed = renews(requested, sent, limit, end)
    all {
      sent' = sent, confirmed' = confirmed, advertised' = adv, limit' = end, window' = window,
      requested' = if (renewed) sent + 1 else requested,
      acknowledged' = if (renewed) staleSeq else acknowledged,
      delivered' = delivered, received' = received, first' = first, fresh' = fresh, staleSeq' = 0, staleThrough' = 0,
    },
  }

  // A late Request from a replaced consumer may raise the producer's demand past the
  // current consumer's window (Pekko keeps the highest requestedSeqNr), so the bound
  // is on the highest confirmation the producer received, not on the current
  // consumer's window. `advertised` may also exceed the current consumer's confirmation.
  val windowBounds = and {
    confirmed <= sent, advertised <= sent, staleSeq <= sent,
    sent <= limit, window <= limit, limit <= advertised + 4,
    staleThrough <= staleSeq + 4,
    requested == 0 or (requested == sent + 1 and sent < limit),
    sent + 1 < limit implies requested > 0,
    acknowledged <= advertised,
    first <= confirmed + 1,
    fresh implies sent == confirmed,
  }

  // The consumer still accepts every sequence in order, even past its own window.
  val invariant = and {
    windowBounds,
    received == sent, delivered <= sent,
    delivered == 0 or delivered == confirmed + 1,
    delivered == 0 iff confirmed == sent,
  }

  // Reuse the current state's bounds so Apalache need not reconstruct the history
  // of restarts and late requests. The invariant checks init and every successor.
  action step = all {
    assert(windowBounds),
    any { send, confirm, restart, stop, start, replaced },
  }

  // Without `start` and `stop`, a late Request that grants demand past the window is common enough for
  // a replay of 20 steps to reach it.
  action replacementStep = all {
    assert(windowBounds),
    any { send, confirm, restart, replaced },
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
    .then(restart).expect(first == 3 and confirmed == 2 and limit == 6 and delivered == 3 and requested == 0 and staleThrough == 8)
    .then(replaced).expect(advertised == 4 and limit == 8 and requested == 7 and acknowledged == 4)
    .then(send).expect(sent == 7 and window == 6 and delivered == 3)
    .then(confirm).then(confirm).then(confirm).then(confirm)
    .expect(confirmed == 6 and delivered == 7)
    .then(confirm).expect(confirmed == 7 and delivered == 0)

  // The counterexample from review: the replaced consumer's late Request(2, 6) grants
  // sequence 6 past the current consumer's window (5), and 6 is still delivered.
  // The Request(0, 5) of the replacement leaves room for the next message only, so it asks for none.
  run lateRequestTest = init.then(send).then(send).then(send).then(send)
    .then(confirm).expect(advertised == 1 and delivered == 2)
    .then(restart).expect(first == 2 and window == 5 and limit == 5 and requested == 0 and staleSeq == 2 and staleThrough == 6)
    .then(replaced).expect(advertised == 2 and limit == 6 and requested == 5 and acknowledged == 2)
    .then(send).then(send).expect(sent == 6 and window == 5 and requested == 0 and delivered == 2)
    .then(confirm).then(confirm).expect(confirmed == 3 and window == 7 and requested == 0 and delivered == 4)
    .then(confirm).then(confirm).expect(confirmed == 5 and limit == 9 and requested == 7 and acknowledged == 5)
    .then(confirm).expect(confirmed == 6 and delivered == 0)

  run idleRestartTest = init.then(send).expect(requested == 2 and delivered == 1)
    .then(confirm).expect(confirmed == 1 and advertised == 1 and delivered == 0 and requested == 2)
    .then(restart).expect(first == 2 and fresh and delivered == 0 and requested == 2 and staleSeq == 0)
    .then(send).expect(delivered == 2 and limit == 5 and requested == 3 and acknowledged == 1 and not(fresh))
    .then(confirm).expect(advertised == 2 and delivered == 0)

  // The delivery in flight comes again, and one confirmation of it is enough.
  run startTest = init.then(send).then(send).then(confirm).expect(delivered == 2)
    .then(start).expect(delivered == 2 and confirmed == 1 and requested == 3)
    .then(confirm).expect(delivered == 0 and confirmed == 2)

  // Only the consumer knows that 3 is confirmed until it stops. 4 is in flight and comes again.
  run stopTest = init.then(send).then(send).then(send).then(send).then(confirm).then(confirm)
    .then(confirm).expect(confirmed == 3 and advertised == 2 and delivered == 4)
    .then(start).expect(delivered == 4 and confirmed == 3)
    .then(stop).expect(advertised == 3 and first == 4 and delivered == 4 and staleSeq == 0)
    .then(confirm).then(stop).expect(advertised == 4 and delivered == 0 and fresh and first == 5)
}
