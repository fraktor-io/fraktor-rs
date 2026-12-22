// spec-kind: impl
// Pekko v2.0.0 ReliableDeliverySpec "allow replacement of producer",
// ConsumerControllerImpl L267-388, L564-616, L675-690 and ProducerControllerImpl L696-711.
// One consumer and two producers. The consumer switches when the first message of the
// other producer arrives. `connect` registers from the consumer side, which discards the
// messages of the previous producer at once. `attach` registers from the producer side,
// which keeps them until the switch.
// A delivery in flight is confirmed to the producer that sent it, and messages that
// arrive meanwhile wait in the stash. The messages of one producer are contiguous, so two
// numbers stand for the stash. A four-message window.
module typed_delivery_producer_change {
  type Producer = {
    sent: int,
    // Highest sequence the consumer requested.
    limit: int,
    // Highest confirmation the producer received.
    confirmed: int,
    // Sequence marked as the first of the registration.
    first: int,
    registered: bool,
    // An unanswered RequestNext, and the confirmation the last one carried.
    requested: bool,
    acknowledged: int,
    // Highest sequence the destination confirmed. The producer does not see it.
    processed: int,
  }
  type Consumer = {
    // The associated producer; 0 when none.
    producer: int,
    // The producer the consumer registered to and waits for; 0 when none.
    registering: int,
    // Highest sequence delivered from the associated producer.
    received: int,
    // `received` is not confirmed yet.
    held: bool,
    first: int,
    window: int,
    // Highest sequence of the associated producer that waits in the stash before the
    // first message of the other one; `received` when none waits.
    upto: int,
    // Sequence of the other producer's first message in the stash; 0 when none waits.
    // Its later messages, up to the last one it sent, follow it.
    next: int,
  }
  type World = { p1: Producer, p2: Producer, c: Consumer }

  var producer1: Producer
  var producer2: Producer
  var consumer: Consumer

  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def producerOf(w: World, i: int): Producer = if (i == 1) w.p1 else w.p2
  pure def withProducer(w: World, i: int, p: Producer): World =
    if (i == 1) { ...w, p1: p } else { ...w, p2: p }

  pure def renew(p: Producer): Producer =
    if (p.registered and not(p.requested) and p.sent < p.limit)
      { ...p, requested: true, acknowledged: p.confirmed }
    else p

  // ProducerControllerImpl L463-522: the highest confirmation and demand are kept.
  pure def request(w: World, i: int, confirmed: int, through: int): World = {
    val p = producerOf(w, i)
    withProducer(w, i, renew({ ...p, confirmed: max(p.confirmed, confirmed), limit: max(p.limit, through) }))
  }

  // ConsumerControllerImpl L397-417: a new window opens at the first message.
  pure def switchTo(w: World, i: int, seq: int): World = {
    val c = {
      producer: i, registering: if (w.c.registering == i) 0 else w.c.registering,
      received: seq, held: true, first: seq, window: seq + 3, upto: producerOf(w, i).sent, next: 0,
    }
    request({ ...w, c: c }, i, 0, seq + 3)
  }

  // ConsumerControllerImpl L267-388: stash while a delivery is in flight, switch on the
  // first message of another producer, discard while registering, else deliver the next.
  // The messages are `seq` and every later one the producer sent.
  pure def arrive(w: World, i: int, seq: int, first: bool): World = {
    val c = w.c
    val sent = producerOf(w, i).sent
    if (i != c.producer) {
      if (not(first)) w
      else if (c.held) { ...w, c: { ...c, next: if (c.next == 0) seq else c.next } }
      else switchTo(w, i, seq)
    }
    else if (c.held) { ...w, c: { ...c, upto: if (c.next == 0 and seq == c.upto + 1) sent else c.upto } }
    else if (c.registering == 0 and seq == c.received + 1)
      { ...w, c: { ...c, received: seq, held: true, upto: sent } }
    else w
  }

  pure def sendFrom(w: World, i: int): World = {
    val p = producerOf(w, i)
    val seq = p.sent + 1
    arrive(withProducer(w, i, renew({ ...p, sent: seq, requested: false })), i, seq, seq == p.first)
  }

  // ConsumerControllerImpl L564-616: the confirmation goes to the producer that sent the
  // delivery, before the stashed messages are taken one at a time.
  pure def confirmed(w: World): World = {
    val c = w.c
    val n = c.received
    val extend = c.window - n == 2
    val window = if (extend) c.window + 2 else c.window
    val p = producerOf(w, c.producer)
    val counted = withProducer(w, c.producer, { ...p, processed: max(p.processed, n) })
    val told = if (n == c.first or extend) request(counted, c.producer, n, window) else counted
    if (c.registering == 0 and c.upto > n) { ...told, c: { ...c, received: n + 1, window: window } }
    else if (c.next != 0) switchTo(told, 3 - c.producer, c.next)
    else { ...told, c: { ...c, held: false, window: window, upto: n } }
  }

  // ProducerControllerImpl L696-711: the first unconfirmed sequence, or the next one, is
  // marked first, and the unconfirmed messages are sent again.
  pure def register(w: World, i: int): World = {
    val p = producerOf(w, i)
    val first = p.confirmed + 1
    val again = if (p.registered) { ...p, first: if (p.sent > p.confirmed) first else p.sent + 1 } else p
    val registered = withProducer(w, i, renew({ ...again, registered: true }))
    if (p.sent > p.confirmed) arrive(registered, i, first, true) else registered
  }

  pure val newProducer: Producer = {
    sent: 0, limit: 1, confirmed: 0, first: 1, registered: false, requested: false, acknowledged: 0, processed: 0,
  }

  val world = { p1: producer1, p2: producer2, c: consumer }

  action become(w: World): bool = all {
    producer1' = w.p1,
    producer2' = w.p2,
    consumer' = w.c,
  }

  action init = become(register({
    p1: newProducer, p2: newProducer,
    c: { producer: 0, registering: 1, received: 0, held: false, first: 1, window: 0, upto: 0, next: 0 },
  }, 1))

  action send1 = all { producer1.requested, become(sendFrom(world, 1)) }

  action send2 = all { producer2.requested, become(sendFrom(world, 2)) }

  action confirm = all { consumer.held, become(confirmed(world)) }

  // ConsumerControllerImpl L675-690: registering to the associated producer is ignored.
  action connect1 = all {
    consumer.producer != 1,
    become(register({ ...world, c: { ...consumer, registering: 1 } }, 1)),
  }

  action connect2 = all {
    consumer.producer != 2,
    become(register({ ...world, c: { ...consumer, registering: 2 } }, 2)),
  }

  action attach1 = all { consumer.producer != 1, become(register(world, 1)) }

  action attach2 = all { consumer.producer != 2, become(register(world, 2)) }


  // A confirmation never reaches a producer for a message its consumer did not confirm.
  pure def confirmationIsReal(p: Producer): bool =
    and { p.confirmed <= p.processed, p.processed <= p.sent, p.sent <= p.limit, p.limit <= p.confirmed + 4 }

  // Without a registration in progress nothing of the associated producer is lost: every
  // message after `received` waits in the stash. The other producer's first message in the
  // stash is its first unconfirmed one.
  val nothingLost = and {
    (consumer.producer != 0 and consumer.registering == 0 and consumer.next == 0) implies
      consumer.upto == producerOf(world, consumer.producer).sent,
    consumer.next != 0 implies {
      val other = producerOf(world, 3 - consumer.producer)
      consumer.held and consumer.next == other.confirmed + 1 and consumer.next <= other.sent
    },
    consumer.received <= consumer.upto,
    not(consumer.held) implies consumer.upto == consumer.received,
  }

  // A delivery follows the messages the destination already confirmed, without a gap.
  val inOrder = consumer.producer != 0 implies {
    val processed = producerOf(world, consumer.producer).processed
    if (consumer.held) consumer.received <= processed + 1 else consumer.received <= processed
  }

  val invariant = and {
    confirmationIsReal(producer1), confirmationIsReal(producer2),
    nothingLost, inOrder,
  }

  // The assertion repeats what the previous step established, so the solver need not
  // derive it from the history.
  action step = all {
    assert(invariant),
    any { send1, send2, confirm, connect1, connect2, attach1, attach2 },
  }

  // The upstream case: two messages from each producer.
  run replacementTest = init.then(send1).then(confirm).then(send1).then(confirm)
    .expect(consumer.received == 2 and not(consumer.held) and producer1.confirmed == 2)
    .then(attach2).expect(producer2.requested and consumer.producer == 1)
    .then(send2).expect(consumer.producer == 2 and consumer.received == 1 and consumer.held)
    .then(confirm).then(send2).then(confirm)
    .expect(producer2.confirmed == 2 and producer1.confirmed == 2)

  // The confirmation of 1 goes to the previous producer, 2 is discarded, and the consumer
  // that returns receives 2 again.
  run discardTest = init.then(send1).then(send1).then(connect2)
    .expect(consumer.registering == 2 and consumer.held)
    .then(confirm).expect(producer1.confirmed == 1 and not(consumer.held) and consumer.received == 1)
    .then(send2).expect(consumer.producer == 2 and consumer.registering == 0 and consumer.received == 1)
    .then(connect1).then(confirm)
    .expect(producer2.confirmed == 1 and consumer.producer == 1 and consumer.received == 2 and consumer.held)

  // Attached from the producer side, the stashed 2 is delivered before the switch.
  run attachTest = init.then(send1).then(send1).then(attach2).then(send2)
    .then(confirm).expect(consumer.producer == 1 and consumer.received == 2 and consumer.held)
    .then(confirm).expect(consumer.producer == 2 and consumer.received == 1 and consumer.held)
}
