// spec-kind: impl

// Checks mailbox_contract.qnt on the default queue as unbounded_queue.qnt describes it.
//
// unbounded_queue.qnt models the steps of a sender without a lock, the buffer of the consumer and the
// drain of a close. It is imported as it is. This module adds the mailbox around the queue, step by step
// as in Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f), below
// actor/src/main/scala/org/apache/pekko/dispatch/:
//
// - a run takes one message and hands it to the actor: Mailbox.scala:277-294;
// - a stop drains the queue once no handler runs: AbstractDispatcher.scala:279-285;
// - the queue gives a message back to a sender that comes after the drain, and the mailbox makes it a
//   dead letter (`Mailbox` in crates/actor/kernel/src/kernel/dispatch/mailbox.rs). In Pekko such a
//   message is lost or a dead letter, as mailbox_contract_pekko_stop.qnt shows.
//
// What the internal model decides: the order of the messages, that none is lost or given out twice, and
// what the drain hands to the dead letters. The rest comes from the steps in this file, because a queue
// knows no handler, no suspension and no stop: mailbox_contract_scheduling.qnt checks these. A publication
// asks for nothing, so no send can wait here, and `fireAndForget` cannot fail. Each sender of the internal
// model sends one message, so the order of one sender's messages is not put to the test either.
module mailbox_contract_unbounded_queue {
  import mailbox_rules.* from "./mailbox_contract"
  import unbounded_queue as queue from "./unbounded_queue"

  var s: Contract

  action init = all { queue::init, s' = fresh }

  pure def message(sender: int): Message =
    { from: if (sender == 1) "1" else if (sender == 2) "2" else "3", nth: 0 }

  action queueStays = all {
    queue::lastAction' = queue::lastAction, queue::front' = queue::front,
    queue::e1' = queue::e1, queue::e2' = queue::e2, queue::e3' = queue::e3,
    queue::published' = queue::published, queue::moved' = queue::moved, queue::gone' = queue::gone,
    queue::look' = queue::look, queue::sawEmpty' = queue::sawEmpty, queue::wasDrained' = queue::wasDrained,
  }

  // The envelopes as the consumer finds them in its buffer.
  def inBuffer(sender: int, mode: int): queue::Envelope = queue::buffered(queue::envelope(sender), mode)
  // What `queue::publish` asks for: nothing but a linked node.
  def canPublish(sender: int): bool = queue::envelope(sender).stage == queue::Linked

  val canBegin = mayBegin(s) and queue::published > queue::gone
  val canDrain = mayStop(s) and not(queue::wasDrained)
  val canTell = mayStop(s) and queue::wasDrained
  val quiet = and {
    not(canBegin), not(canDrain), not(canTell), queue::SENDERS.forall(x => not(canPublish(x))),
  }

  // A sender links its node, and then tries to publish it until it succeeds or finds the queue closed.
  action sendBegins(sender: int, address: int): bool =
    all { queue::link(sender, address), s' = callSend(s, message(sender)) }

  action sendGoesOn(sender: int, mode: int): bool = {
    val envelope = queue::envelope(sender)
    val returned = returnSend(accept(s, message(sender)), message(sender))
    all {
      queue::publish(sender, mode),
      s' = if (envelope.earlier == queue::Closed) toDeadLetters(returned, message(sender))
        else if (envelope.earlier == queue::front or mode == queue::IgnoreAChangedFront) returned
        else s,
    }
  }

  action messageBegins(mode: int): bool = {
    val refills = queue::moved == queue::gone
    val first = queue::SENDERS.filter(x => {
      val envelope = if (refills) inBuffer(x, mode) else queue::envelope(x)
      envelope.stage == queue::Buffered and envelope.place == queue::gone + 1
    })
    all {
      canBegin, queue::dequeue(mode),
      nondet sender = first.oneOf()
      s' = begin(s, message(sender)),
    }
  }

  action drains(mode: int): bool = {
    val left = [1, 2, 3].foldl(List(), (letters, place) => letters.concat([1, 2, 3].select(x =>
      queue::drained(queue::envelope(x), mode).stage == queue::Drained
        and queue::envelope(x).stage != queue::Drained and inBuffer(x, mode).place == place)))
    all { canDrain, queue::drain(mode), s' = left.foldl(s, (c, x) => toDeadLetters(c, message(x))) }
  }

  action watcherHears = all { canTell, queueStays, s' = stop(s) }
  action somebodyCounts = all { queue::count(queue::Normal), s' = s }

  action handlerReturns = all { isRunning(s), queueStays, s' = endHandler(s) }
  action stopAskedFor = all { not(s.stopAsked), queueStays, s' = askStop(s) }

  action step = any {
    {
      nondet sender = queue::SENDERS.oneOf()
      nondet address = queue::ADDRESSES.oneOf()
      any {
        all { queue::linksNext(sender, address), sendBegins(sender, address) },
        sendGoesOn(sender, queue::Normal),
      }
    },
    messageBegins(queue::Normal), drains(queue::Normal), watcherHears, somebodyCounts,
    handlerReturns, stopAskedFor,
  }

  val invariant = contractHolds(s, quiet)

  // The second sender finds a changed front and tries again. Both messages are handled in the order in
  // which they got on the queue.
  run handledInTheOrderOfThePublicationsTest =
    init.then(sendBegins(1, 1)).then(sendBegins(2, 2)).then(sendGoesOn(2, queue::Normal))
      .then(sendGoesOn(1, queue::Normal))
      .expect(invariant and not(quiet) and s.observed.sending == Set(message(1)))
      .then(sendGoesOn(1, queue::Normal)).then(messageBegins(queue::Normal)).then(handlerReturns)
      .then(messageBegins(queue::Normal))
      .expect(invariant and quiet and s.observed.handled == List(message(2), message(1)))

  // The drain takes the buffer and the list. The third send overlaps the stop.
  run theRestBecomesDeadLettersTest =
    init.then(sendBegins(1, 1)).then(sendGoesOn(1, queue::Normal)).then(somebodyCounts)
      .then(sendBegins(2, 2)).then(sendGoesOn(2, queue::Normal)).then(sendBegins(3, 3))
      .then(stopAskedFor).then(drains(queue::Normal)).then(watcherHears)
      .expect(invariant and s.observed.deadLetters == List(message(1), message(2)))
      .then(sendGoesOn(3, queue::Normal)).then(sendGoesOn(3, queue::Normal))
      .expect(invariant and quiet and s.overlapping == Set(message(3)))

  // Broken versions of the queue, which unbounded_queue.qnt names. `step` has none of them.
  run drainBugLeavesTheListTest =
    init.then(sendBegins(1, 1)).then(sendGoesOn(1, queue::Normal)).then(stopAskedFor)
      .then(drains(queue::DrainTheBufferOnly)).then(watcherHears)
      .expect(sequentialProcessing(s) and not(stopIsFinal(s)))

  run beginBugLatestFirstTest =
    init.then(sendBegins(1, 1)).then(sendGoesOn(1, queue::Normal))
      .then(sendBegins(2, 2)).then(sendGoesOn(2, queue::Normal))
      .then(messageBegins(queue::LatestFirst))
      .expect(not(sendOrderKept(s)))

  // The first sender's front leaves out the second one's message.
  run publishBugLosesAMessageTest =
    init.then(sendBegins(1, 1)).then(sendBegins(2, 2)).then(sendGoesOn(2, queue::Normal))
      .then(sendGoesOn(1, queue::IgnoreAChangedFront))
      .then(messageBegins(queue::Normal)).expect(not(sendOrderKept(s)))
}
