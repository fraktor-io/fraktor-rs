// spec-kind: interface

// Shows that mailbox_contract.qnt claims no more than Pekko does when a send overlaps the stop.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f), below
// actor/src/main/scala/org/apache/pekko/dispatch/. The steps are those of its code:
//
// - callTo      : `dispatch` reads which mailbox the actor has: Dispatcher.scala:81;
// - enqueues    : it puts the message there and returns: Dispatcher.scala:82-83. The mailbox of the
//                 dead letters publishes it at once: Mailboxes.scala:54-73;
// - looks       : a run looks for system messages: Mailbox.scala:265 and 290;
// - messageBegins : it takes the next user message: Mailbox.scala:283-289;
// - swaps       : the stop gives the actor the mailbox of the dead letters: AbstractDispatcher.scala:282;
// - drains      : and takes each message out of the old one: AbstractDispatcher.scala:284,
//                 Mailbox.scala:542-550;
// - watcherHears: actor/dungeon/FaultHandling.scala:259-266.
//
// Changed on purpose: `returns` is a part of `enqueues`, because nobody sees the time between them. A
// failure and a suspension are left out, because they have no part in the overlap.
module mailbox_contract_pekko_stop {
  import mailbox_rules.* from "./mailbox_contract"

  pure val Senders = Set("a", "b")
  pure val MaxSends = 4

  // Swapped: the actor has the mailbox of the dead letters. Drained: the old one was seen empty.
  type Phase = Open | Swapped | Drained | Over

  type Pekko = {
    queue: List[Message],
    phase: Phase,
    // Sends that found the mailbox of the actor, and those that found that of the dead letters.
    toQueue: Set[Message],
    toDead: Set[Message],
    // The run has looked for system messages and takes a user message next.
    looked: bool,
  }

  var s: Contract
  var pekko: Pekko

  action init = all {
    s' = fresh, pekko' = { queue: List(), phase: Open, toQueue: Set(), toDead: Set(), looked: false },
  }

  action callTo(from: str): bool = {
    val message = nextOf(s, from)
    all {
      s.observed.sending.forall(m => m.from != from),
      s' = callSend(s, message),
      pekko' = if (pekko.phase == Open) { ...pekko, toQueue: pekko.toQueue.union(Set(message)) }
        else { ...pekko, toDead: pekko.toDead.union(Set(message)) },
    }
  }

  // A send that has found a mailbox can always put its message there. Nothing else is asked.
  def canEnqueue(message: Message): bool = message.in(pekko.toQueue) or message.in(pekko.toDead)

  action enqueues(message: Message): bool = {
    val taken = returnSend(accept(s, message), message)
    all {
      canEnqueue(message),
      if (message.in(pekko.toQueue)) all {
        s' = taken,
        pekko' = {
          ...pekko, toQueue: pekko.toQueue.exclude(Set(message)), queue: pekko.queue.append(message),
        },
      } else all {
        s' = toDeadLetters(taken, message),
        pekko' = { ...pekko, toDead: pekko.toDead.exclude(Set(message)) },
      },
    }
  }

  val betweenMessages = pekko.phase == Open and not(isRunning(s)) and not(pekko.looked)
  val canLook = betweenMessages and not(s.stopAsked) and pekko.queue.length() > 0
  val canBegin = pekko.looked
  val canSwap = betweenMessages and s.stopAsked
  val canDrain = pekko.phase == Swapped
  val canTell = pekko.phase == Drained
  // No step of the system is possible: each condition is the one that its step asks for.
  val quiet = and {
    not(canLook), not(canBegin), not(canSwap), not(canDrain), not(canTell),
    s.observed.sending.forall(message => not(canEnqueue(message))),
  }

  action looks = all { canLook, s' = s, pekko' = { ...pekko, looked: true } }
  action messageBegins = all {
    canBegin,
    s' = begin(s, pekko.queue.head()),
    pekko' = { ...pekko, looked: false, queue: pekko.queue.tail() },
  }
  action swaps = all { canSwap, s' = s, pekko' = { ...pekko, phase: Swapped } }
  action drains = all {
    canDrain,
    if (pekko.queue.length() == 0) all { s' = s, pekko' = { ...pekko, phase: Drained } }
    else all {
      s' = toDeadLetters(s, pekko.queue.head()), pekko' = { ...pekko, queue: pekko.queue.tail() },
    },
  }
  action watcherHears = all { canTell, s' = stop(s), pekko' = { ...pekko, phase: Over } }

  action handlerReturns = all { isRunning(s), s' = endHandler(s), pekko' = pekko }
  action stopAskedFor = all { not(s.stopAsked), s' = askStop(s), pekko' = pekko }

  action step = any {
    {
      nondet from = Senders.oneOf()
      all { s.called.size() < MaxSends, callTo(from) }
    },
    { nondet message = s.observed.sending.oneOf() enqueues(message) },
    looks, messageBegins, swaps, drains, watcherHears, handlerReturns, stopAskedFor,
  }

  val invariant = contractHolds(s, quiet)

  pure def a(n: int): Message = { from: "a", nth: n }
  pure def b(n: int): Message = { from: "b", nth: n }

  // Two messages wait, and a third comes after the swap.
  run deadLetterOvertakesTheOlderOnesTest =
    init.then(callTo("a")).then(enqueues(a(0))).then(callTo("a")).then(enqueues(a(1)))
      .then(stopAskedFor).then(swaps).then(callTo("b")).then(enqueues(b(0)))
      .then(drains).then(drains).then(drains).then(watcherHears)
      .expect(invariant and s.observed.deadLetters == List(b(0), a(0), a(1)))

  run sendIntoTheEmptiedMailboxIsLostTest =
    init.then(callTo("a")).then(enqueues(a(0))).then(callTo("b"))
      .then(stopAskedFor).then(swaps).then(drains).then(drains).then(enqueues(b(0)))
      .then(watcherHears)
      .expect(invariant and quiet and s.observed.deadLetters == List(a(0))
        and pekko.queue == List(b(0)))

  // The stop has been asked for, but it waits for the handler. So this send does not overlap it.
  run sendDuringTheLastHandlerKeepsItsPlaceTest =
    init.then(callTo("a")).then(enqueues(a(0))).then(looks).then(messageBegins).then(stopAskedFor)
      .then(callTo("a")).then(enqueues(a(1))).then(callTo("b")).then(enqueues(b(0)))
      .then(handlerReturns).then(swaps).then(drains).then(drains).then(drains).then(watcherHears)
      .expect(invariant and s.overlapping == Set() and s.observed.deadLetters == List(a(1), b(0)))

  run stopAfterTheLookLetsOneBeginTest =
    init.then(callTo("a")).then(enqueues(a(0))).then(callTo("a")).then(enqueues(a(1)))
      .then(looks).then(stopAskedFor).then(messageBegins).then(handlerReturns)
      .expect(invariant and not(canLook) and canSwap)

  // With the drain left out, the same steps break the contract.
  action stopBugDrainsNothing = all {
    canDrain, s' = s, pekko' = { ...pekko, queue: List(), phase: Drained },
  }

  run stopBugDrainsNothingTest =
    init.then(callTo("a")).then(enqueues(a(0))).then(stopAskedFor).then(swaps)
      .then(stopBugDrainsNothing).then(watcherHears)
      .expect(not(stopIsFinal(s)))
}
