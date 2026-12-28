// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec "allow replacement of producer",
// ConsumerControllerImpl L267-388, L564-616, L675-690 and ProducerControllerImpl L696-711.
// One consumer and two producers, named by their role: `current` is the producer the
// consumer is associated with, and `other` is the one it may switch to. A switch swaps the
// roles, so the two producers need no separate actions. The trace starts when the first
// message of the first producer arrived; typed_delivery.qnt covers the steps before it.
// The consumer switches when the first message of `other` arrives. `connect` registers from
// the consumer side, which discards the messages of `current` at once. `attach` registers
// from the producer side, which keeps them until the switch.
// A delivery in flight is confirmed to the producer that sent it, and messages that arrive
// meanwhile wait in the stash. The messages of one producer are contiguous, so `upto` and
// `waiting` stand for the stash. A four-message window.
module typed_delivery_producer_change {
  type Producer = {
    sent: int,
    // Highest sequence the consumer requested.
    limit: int,
    // The producer was asked for its next message and has not sent it.
    requested: bool,
    // Highest confirmation the producer received.
    confirmed: int,
    // Confirmation carried by the last RequestNext.
    acknowledged: int,
    // Sequence the destination confirmed last. The producer does not see it.
    processed: int,
  }
  type Consumer = {
    // Highest sequence delivered from `current`; not confirmed yet while `held`.
    received: int,
    held: bool,
    first: int,
    window: int,
    // Highest sequence of `current` in the stash before the first message of `other`;
    // `received` when none waits.
    upto: int,
    // The first message of `other` waits in the stash, followed by its later ones.
    waiting: bool,
    // Registered to `other` from the consumer side and not switched yet.
    registering: bool,
  }

  var current: Producer
  var other: Producer
  var consumer: Consumer
  // `other` has registered a consumer, so it has asked for its first message.
  var met: bool
  // The next message of `other` is marked first: it registered with nothing unconfirmed.
  var fresh: bool
  // What the steps did, for the invariant only. `at` is `received` when the consumer
  // registered to `other`; `skipped` is a switch that left stashed messages without it.
  var history: { at: int, skipped: bool }

  pure def max(a: int, b: int): int = if (a > b) a else b

  // ProducerControllerImpl L463-522: a request that raises the limit past the next sequence asks
  // the producer again. That RequestNext carries the confirmation of the request.
  pure def request(p: Producer, n: int, through: int): Producer = {
    val renewed = not(p.requested) and through > p.limit and through > p.sent + 1
    {
      ...p, confirmed: max(p.confirmed, n), limit: max(p.limit, through), requested: p.requested or renewed,
      acknowledged: if (renewed) n else p.acknowledged,
    }
  }

  pure def sendOne(p: Producer): Producer = {
    ...p, sent: p.sent + 1, requested: p.sent + 1 < p.limit,
    acknowledged: if (p.sent + 1 < p.limit) p.confirmed else p.acknowledged,
  }

  action init = all {
    current' = { sent: 1, limit: 4, requested: true, confirmed: 0, acknowledged: 0, processed: 0 },
    other' = { sent: 0, limit: 1, requested: true, confirmed: 0, acknowledged: 0, processed: 0 },
    consumer' = { received: 1, held: true, first: 1, window: 4, upto: 1, waiting: false, registering: false },
    met' = false,
    fresh' = true,
    history' = { at: 0, skipped: false },
  }

  // ConsumerControllerImpl L397-417: a new window opens at the first unconfirmed message,
  // and the roles change. `left` and `joined` are the producers after this step.
  action switchTo(left: Producer, joined: Producer): bool = {
    val seq = joined.confirmed + 1
    all {
      current' = request(joined, 0, seq + 3),
      other' = left,
      consumer' = {
        received: seq, held: true, first: seq, window: seq + 3, upto: joined.sent, waiting: false, registering: false,
      },
      met' = true,
      fresh' = false,
      history' = {
        ...history, skipped: history.skipped or (not(consumer.registering) and left.processed < consumer.upto),
      },
    }
  }

  action keep(c1: Producer, c2: Producer, c: Consumer, marked: bool): bool = all {
    current' = c1, other' = c2, consumer' = c, met' = met, fresh' = marked, history' = history,
  }

  // ConsumerControllerImpl L267-388: stash while a delivery is in flight, discard while
  // registering, else deliver.
  action send = all {
    current.requested,
    val seq = current.sent + 1
    val stepped =
      if (consumer.held) { ...consumer, upto: if (consumer.waiting) consumer.upto else seq }
      else if (consumer.registering) consumer
      else { ...consumer, received: seq, held: true, upto: seq }
    keep(sendOne(current), other, stepped, fresh),
  }

  // Only a message marked first makes the consumer switch.
  action sendOther = all {
    met, other.requested,
    if (fresh and not(consumer.held)) switchTo(current, sendOne(other))
    else keep(current, sendOne(other), { ...consumer, waiting: consumer.waiting or fresh }, false),
  }

  // ConsumerControllerImpl L564-616: the confirmation goes to the producer that sent the
  // delivery, before the stashed messages are taken one at a time.
  action confirm = all {
    consumer.held,
    val n = consumer.received
    val extend = consumer.window - n == 2
    val window = if (extend) consumer.window + 2 else consumer.window
    val counted = { ...current, processed: n }
    val told = if (n == consumer.first or extend) request(counted, n, window) else counted
    if (consumer.upto > n and not(consumer.registering))
      keep(told, other, { ...consumer, received: n + 1, window: window }, fresh)
    else if (consumer.waiting) switchTo(told, other)
    else keep(told, other, { ...consumer, held: false, window: window, upto: n }, fresh),
  }

  // ProducerControllerImpl L696-711: the first unconfirmed sequence, or the next one, is
  // marked first, and the unconfirmed messages are sent again.
  action register(fromConsumer: bool): bool = {
    val unconfirmed = other.sent > other.confirmed
    if (unconfirmed and not(consumer.held)) switchTo(current, other)
    else all {
      current' = current,
      other' = other,
      consumer' = {
        ...consumer, waiting: consumer.waiting or unconfirmed, registering: consumer.registering or fromConsumer,
      },
      met' = true,
      fresh' = not(unconfirmed),
      history' = { ...history, at: if (fromConsumer) consumer.received else history.at },
    }
  }

  action connect = register(true)

  action attach = register(false)

  // Nothing of `current` is lost unless the consumer registers to `other`: every message
  // after `received` waits in the stash. A delivery follows what the destination already
  // confirmed without a gap, and a confirmation is never one the destination did not give.
  val invariant = and {
    current.confirmed <= current.processed, other.confirmed <= other.processed,
    current.processed == (if (consumer.held) consumer.received - 1 else consumer.received)
      or (consumer.held and consumer.received == consumer.first and consumer.first == current.confirmed + 1),
    consumer.waiting or consumer.registering or consumer.upto == current.sent,
    // Registering discards the stash, and a switch without it drains the stash first.
    consumer.registering implies consumer.received == history.at,
    not(history.skipped),
    consumer.waiting implies (consumer.held and other.confirmed < other.sent and not(fresh)),
    if (consumer.held) consumer.received <= consumer.upto else consumer.received == consumer.upto,
    consumer.upto <= current.sent,
    current.sent <= current.limit, other.sent <= other.limit,
    current.requested implies current.sent < current.limit, other.requested implies other.sent < other.limit,
    current.sent + 1 < current.limit implies current.requested,
    other.sent + 1 < other.limit implies other.requested,
    current.limit == consumer.window, current.limit <= current.confirmed + 4,
    fresh implies other.sent == other.confirmed,
  }

  // The assertion repeats what the previous step established, so the solver need not
  // derive it from the history.
  action step = all {
    assert(invariant),
    any { send, sendOther, confirm, connect, attach },
  }

  // The upstream case: two messages from each producer.
  run replacementTest = init.then(confirm).then(send).then(confirm)
    .expect(consumer.received == 2 and not(consumer.held) and current.confirmed == 2)
    .then(attach).expect(met and fresh and consumer.received == 2)
    .then(sendOther).expect(current.sent == 1 and other.sent == 2 and consumer.received == 1 and consumer.held)
    .then(confirm).then(send).then(confirm)
    .expect(current.confirmed == 2 and other.confirmed == 2)

  // The confirmation of 1 goes to the previous producer, 2 is discarded, and the consumer
  // that returns receives 2 again.
  run discardTest = init.then(send).then(connect)
    .expect(consumer.registering and consumer.held and consumer.upto == 2)
    .then(confirm).expect(current.confirmed == 1 and not(consumer.held) and consumer.received == 1)
    .then(sendOther).expect(other.sent == 2 and current.sent == 1 and consumer.received == 1)
    .then(connect).then(confirm)
    .expect(other.confirmed == 1 and current.sent == 2 and consumer.received == 2 and consumer.held)

  // Attached from the producer side, the stashed 2 is delivered before the switch.
  run attachTest = init.then(send).then(attach).then(sendOther)
    .then(confirm).expect(current.sent == 2 and consumer.received == 2 and consumer.held)
    .then(confirm).expect(other.sent == 2 and current.sent == 1 and consumer.received == 1 and consumer.held)
}
