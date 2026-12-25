// spec-kind: interface

// Whose messages an actor handles: its own, unless it shares a mailbox with a balancing team.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/, documentation paths below docs/src/main/paradox/.
//
// What another model imports: the module `mailbox_ownership_rules`, used like `mailbox_rules` of
// mailbox_contract.qnt. Carry `var s: Contract`, which starts as `start(..)`, tell it what happens, and
// check `contractHolds(s, quiet)`.
//
// An ordinary actor:
//
// - "each actor has exactly one mailbox to which all senders enqueue their messages":
//   general/actors.md:128-130, mailboxes.md:21-22; a Dispatcher and a PinnedDispatcher create one
//   mailbox per actor: typed/dispatchers.md:101 and 113;
// - every actor gets a new mailbox with a new queue: dispatch/Dispatcher.scala:123-125,
//   dispatch/Mailbox.scala:681-682 and 740-741. The capacity of a bounded mailbox counts that one
//   queue, and the suspension is a state of that one mailbox: dispatch/Mailbox.scala:138-140;
// - an actor that stops empties only its own mailbox, and the dead letters name it as the
//   recipient: dispatch/AbstractDispatcher.scala:279-285, dispatch/Mailbox.scala:542-550,
//   dispatch/Mailboxes.scala:69-72.
//
// A team on one BalancingDispatcher, which a user gets as a BalancingPool:
//
// - all members share one mailbox, and any of them may handle a message that was sent to one of
//   them: routing.md:341-353, dispatch/BalancingDispatcher.scala:29-34, 73-76 and 92-93;
// - the queue is common, but each member has its own suspension, so the others go on while one is
//   suspended: dispatch/BalancingDispatcher.scala:92-93 and 106-124;
// - a member that stops leaves the queue to the others and makes no dead letter of it:
//   dispatch/BalancingDispatcher.scala:78-89 and 100-104.
//
// What Pekko does not promise, and what is therefore not stated:
//
// - time. Actors on one dispatcher share its threads, and a handler that blocks can keep the others
//   from running (typed/dispatchers.md:205). Only their messages are separate;
// - an outcome for a message that waits when the last member of a team stops. It stays in the queue
//   and is no dead letter (dispatch/BalancingDispatcher.scala:78-89). `teamKeepsEveryMessage` asks
//   for nothing then;
// - which member handles a message, and the order between two members that handle at the same time;
// - separate queues for a mailbox type that a user writes: `MailboxType.create` can return any queue.
//
// Changed on purpose: nothing a user can observe. The order, the suspension and the stop of one
// actor are stated in detail in mailbox_contract.qnt. Here a handler asks for the stop of its own
// actor and returns, as one step. A send to a stopped actor is left to
// mailbox_dead_letter_routing.qnt. A failure of a parent suspends its children, and a parent that
// stops takes them along; the actors here are no relatives.
//
// The replays are separate_mailboxes.rs and balancing_team.rs in
// crates/actor/bundle/tests/mailbox_contract/. They run `settledStep` and `settledTeamStep` on
// systems with a fork-join pool or a thread pool, which nothing else drives.

// The contract as pure functions. This is the module to import.
module mailbox_ownership_rules {
  // The `nth` message sent to `recipient`.
  type Message = { recipient: str, nth: int }

  // What can be seen from outside.
  type Observation = {
    // What the handler of each actor has begun, in that order.
    handled: str -> List[Message],
    // Dead letters by the recipient they name.
    deadLetters: str -> List[Message],
  }

  // An ordinary actor that has the system for itself and sees only its own events.
  type Alone = { waiting: List[Message], handled: List[Message], deadLetters: List[Message] }

  type Contract = {
    observed: Observation,
    // What users have set up: actors with a mailbox of their own that holds `capacity` messages, and
    // the members of one balancing team.
    ordinary: Set[str],
    team: Set[str],
    capacity: int,
    // What users have done.
    sends: str -> int,
    running: Set[str],
    suspended: Set[str],
    stopped: Set[str],
    // What the rules remember.
    alone: str -> Alone,
  }

  pure def start(ordinary: Set[str], team: Set[str], capacity: int): Contract = {
    observed: {
      handled: ordinary.union(team).mapBy(_ => List()), deadLetters: ordinary.union(team).mapBy(_ => List()),
    },
    ordinary: ordinary, team: team, capacity: capacity,
    sends: ordinary.union(team).mapBy(_ => 0), running: Set(), suspended: Set(), stopped: Set(),
    alone: ordinary.mapBy(_ => { waiting: List(), handled: List(), deadLetters: List() }),
  }

  pure def isFree(c: Contract, actor: str): bool =
    not(actor.in(c.running)) and not(actor.in(c.suspended)) and not(actor.in(c.stopped))

  pure def updateAlone(c: Contract, actor: str, change: Alone => Alone): str -> Alone =
    c.alone.keys().mapBy(x => if (x == actor) change(c.alone.get(x)) else c.alone.get(x))

  // What users do. When a mailbox has no room, the system shows the dead letter in the same step.
  pure def nextOf(c: Contract, actor: str): Message = { recipient: actor, nth: c.sends.get(actor) }

  pure def tell(c: Contract, message: Message): Contract = {
    ...c, sends: c.sends.setBy(message.recipient, n => n + 1),
    alone: updateAlone(c, message.recipient, view =>
      if (view.waiting.length() >= c.capacity)
        { ...view, deadLetters: view.deadLetters.append(message) }
      else { ...view, waiting: view.waiting.append(message) }),
  }

  pure def endHandler(c: Contract, actor: str): Contract =
    { ...c, running: c.running.exclude(Set(actor)) }
  pure def failActor(c: Contract, actor: str): Contract =
    { ...endHandler(c, actor), suspended: c.suspended.union(Set(actor)) }
  pure def resume(c: Contract, actor: str): Contract =
    { ...c, suspended: c.suspended.exclude(Set(actor)) }
  pure def stop(c: Contract, actor: str): Contract = {
    ...endHandler(c, actor), stopped: c.stopped.union(Set(actor)),
    alone: updateAlone(c, actor, view =>
      { ...view, waiting: List(), deadLetters: view.deadLetters.concat(view.waiting) }),
  }

  // What the system shows.
  pure def begin(c: Contract, actor: str, message: Message): Contract = {
    ...c, running: c.running.union(Set(actor)),
    observed: {
      ...c.observed, handled: c.observed.handled.setBy(actor, items => items.append(message)),
    },
    alone: updateAlone(c, actor, view =>
      if (view.waiting.length() == 0) view
      else {
        ...view, waiting: view.waiting.tail(), handled: view.handled.append(view.waiting.head()),
      }),
  }

  pure def toDeadLetters(c: Contract, recipient: str, message: Message): Contract = {
    ...c, observed: {
      ...c.observed,
      deadLetters: c.observed.deadLetters.setBy(recipient, items => items.append(message)),
    },
  }

  // The promises.
  pure def onlyFor(items: List[Message], recipients: Set[str]): bool =
    items.indices().forall(i => items[i].recipient.in(recipients))

  // A message is handled by its recipient or by a member of the recipient's team, and a dead letter
  // names the recipient.
  pure def ownMessagesOnly(c: Contract): bool = and {
    c.ordinary.forall(x => and {
      onlyFor(c.observed.handled.get(x), Set(x)),
      onlyFor(c.observed.deadLetters.get(x), Set(x)),
    }),
    c.team.forall(x => onlyFor(c.observed.handled.get(x), c.team)),
  }

  // Backlog, suspension, overflow and stop of one ordinary actor change nothing for another one: it
  // shows what it would show alone, and it goes on by itself.
  pure def asIfAlone(c: Contract, quiet: bool): bool = c.ordinary.forall(x => {
    val view = c.alone.get(x)
    and {
      c.observed.handled.get(x) == view.handled,
      c.observed.deadLetters.get(x) == view.deadLetters,
      (quiet and isFree(c, x)) implies view.waiting == List(),
    }
  })

  // A message to the team is handled at most once and is never a dead letter, and nobody handles one that
  // was not sent. When the system can do
  // nothing more by itself and a member is free, every message has been handled.
  pure def teamKeepsEveryMessage(c: Contract, quiet: bool): bool = {
    val taken = c.team.fold(List(), (all_, x) => all_.concat(c.observed.handled.get(x)))
    and {
      taken.indices().forall(i => taken.indices().forall(j => i != j implies taken[i] != taken[j])),
      taken.indices().forall(i => c.team.exists(x =>
        taken[i].recipient == x and 0 <= taken[i].nth and taken[i].nth < c.sends.get(x))),
      c.team.forall(x => c.observed.deadLetters.get(x) == List()),
      (quiet and c.team.exists(x => isFree(c, x))) implies
        taken.length() == c.team.fold(0, (n, x) => n + c.sends.get(x)),
    }
  }

  pure def contractHolds(c: Contract, quiet: bool): bool =
    ownMessagesOnly(c) and asIfAlone(c, quiet) and teamKeepsEveryMessage(c, quiet)
}

// The simplest system that keeps the contract: named mailboxes, one for each ordinary actor and one for
// the team.
module mailbox_ownership {
  import mailbox_ownership_rules.*

  pure val Ordinary = Set("a", "b")
  pure val Team = Set("p", "q")
  pure val Actors = Ordinary.union(Team)
  // The mailboxes of ordinary actors are bounded, so that a backlog can overflow.
  pure val Capacity = 1
  pure val MaxSends = 4

  var s: Contract
  // Which mailbox an actor has. Two actors share a mailbox when both map to the same name.
  var mailboxOf: str -> str
  var waiting: str -> List[Message]

  def mailbox(actor: str): List[Message] = waiting.get(mailboxOf.get(actor))
  def canBegin(actor: str): bool = isFree(s, actor) and mailbox(actor).length() > 0
  val quiet = Actors.forall(x => not(canBegin(x)))

  action initWith(mailboxes: str -> str): bool = all {
    s' = start(Ordinary, Team, Capacity), mailboxOf' = mailboxes,
    waiting' = mailboxes.keys().map(x => mailboxes.get(x)).mapBy(_ => List()),
  }
  action init = initWith(Map("a" -> "a", "b" -> "b", "p" -> "team", "q" -> "team"))

  action change(after: Contract, left: str -> List[Message]): bool =
    all { s' = after, waiting' = left, mailboxOf' = mailboxOf }

  // What the system does by itself.
  action beginMessage(actor: str): bool = all {
    canBegin(actor),
    change(begin(s, actor, mailbox(actor).head()), waiting.setBy(mailboxOf.get(actor), items => items.tail())),
  }
  action messageBegins = { nondet actor = Actors.oneOf() beginMessage(actor) }

  // What users do.
  action sendTo(actor: str): bool = {
    val message = nextOf(s, actor)
    val told = tell(s, message)
    all {
      not(actor.in(s.stopped)),
      if (actor.in(Ordinary) and mailbox(actor).length() >= Capacity)
        change(toDeadLetters(told, actor, message), waiting)
      else change(told, waiting.setBy(mailboxOf.get(actor), items => items.append(message))),
    }
  }
  action sendMessage = {
    nondet actor = Actors.oneOf()
    all { Actors.fold(0, (n, x) => n + s.sends.get(x)) < MaxSends, sendTo(actor) }
  }
  action returnFrom(actor: str): bool = all { actor.in(s.running), change(endHandler(s, actor), waiting) }
  action handlerReturns = { nondet actor = Actors.oneOf() returnFrom(actor) }
  action failIn(actor: str): bool = all { actor.in(s.running), change(failActor(s, actor), waiting) }
  action handlerFails = { nondet actor = Actors.oneOf() failIn(actor) }
  action resumeActor(actor: str): bool = all { actor.in(s.suspended), change(resume(s, actor), waiting) }
  action supervisorResumes = { nondet actor = Actors.oneOf() resumeActor(actor) }

  // Only an ordinary actor empties its mailbox. The mailbox of a team belongs to the others too.
  action stopIn(actor: str): bool = all {
    actor.in(s.running),
    if (actor.in(Team)) change(stop(s, actor), waiting)
    else change(
      mailbox(actor).foldl(stop(s, actor), (c, m) => toDeadLetters(c, actor, m)),
      waiting.set(mailboxOf.get(actor), List()),
    ),
  }
  action handlerStopsActor = { nondet actor = Actors.oneOf() stopIn(actor) }

  action step = any {
    messageBegins, sendMessage, handlerReturns, handlerFails, supervisorResumes, handlerStopsActor,
  }

  // The part of `step` with one possible outcome: ordinary actors only, and users act when the system
  // has no step of its own left.
  action settledStep = {
    nondet actor = Ordinary.oneOf()
    any {
      beginMessage(actor),
      all {
        Ordinary.forall(x => not(canBegin(x))),
        any {
          all { Ordinary.fold(0, (n, x) => n + s.sends.get(x)) < 2 * MaxSends, sendTo(actor) },
          returnFrom(actor), failIn(actor), resumeActor(actor), stopIn(actor),
        },
      },
    }
  }

  // The same for the team. Users send only while at most one member is free, so that it is known who
  // takes the message. Before the first message any member may take it. The members have one
  // supervisor, which decides one failure at a time.
  action settledTeamStep = {
    nondet actor = Team.oneOf()
    any {
      beginMessage(actor),
      all {
        Team.forall(x => not(canBegin(x))),
        any {
          all {
            val sends = Team.fold(0, (n, x) => n + s.sends.get(x))
            sends == 0 or (sends < 2 * MaxSends and Team.filter(x => isFree(s, x)).size() <= 1),
            sendTo(actor),
          },
          returnFrom(actor), resumeActor(actor), stopIn(actor),
          all { s.suspended == Set(), failIn(actor) },
        },
      },
    }
  }

  val invariant = contractHolds(s, quiet)

  // Broken versions, not part of `init` or `step`. In the first, two ordinary actors share one queue.
  action initBugOrdinaryActorsShare =
    initWith(Map("a" -> "shared", "b" -> "shared", "p" -> "team", "q" -> "team"))

  // Each member of the team has a mailbox of its own.
  action initBugMembersApart = initWith(Map("a" -> "a", "b" -> "b", "p" -> "p", "q" -> "q"))

  action stopBugEmptiesTheTeam = {
    nondet actor = Team.oneOf()
    all {
      actor.in(s.running), Team.forall(x => not(canBegin(x))),
      change(stop(s, actor), waiting.set("team", List())),
    }
  }

  // The member handles the message and leaves it in the mailbox.
  action beginBugLeavesTheMessage = {
    nondet actor = Team.oneOf()
    all { canBegin(actor), change(begin(s, actor, mailbox(actor).head()), waiting) }
  }

  // The member handles a message that nobody has sent instead of the one in the mailbox.
  action beginBugChangesTheMessage = {
    nondet actor = Team.oneOf()
    all {
      canBegin(actor),
      change(
        begin(s, actor, { ...mailbox(actor).head(), nth: 2 * MaxSends }),
        waiting.setBy(mailboxOf.get(actor), items => items.tail()),
      ),
    }
  }

  pure def message(recipient: str, n: int): Message = { recipient: recipient, nth: n }

  run backlogOfOneLeavesTheOtherTest =
    init.then(sendTo("a")).then(beginMessage("a")).then(sendTo("a")).then(sendTo("a"))
      .then(sendTo("b")).then(beginMessage("b"))
      .expect(invariant
        and s.observed.deadLetters.get("a") == List(message("a", 2))
        and s.observed.handled.get("b") == List(message("b", 0)))

  run suspensionOfOneLeavesTheOtherTest =
    init.then(sendTo("a")).then(beginMessage("a")).then(sendTo("a")).then(failIn("a"))
      .expect(not(canBegin("a")))
      .then(sendTo("b")).then(beginMessage("b"))
      .expect(invariant)
      .then(resumeActor("a")).then(beginMessage("a"))
      .expect(invariant and s.observed.handled.get("a") == List(message("a", 0), message("a", 1)))

  run stopOfOneLeavesTheOtherTest =
    init.then(sendTo("a")).then(beginMessage("a")).then(sendTo("b")).then(beginMessage("b"))
      .then(sendTo("a")).then(sendTo("b")).then(stopIn("a"))
      .then(returnFrom("b")).then(beginMessage("b"))
      .expect(invariant
        and s.observed.deadLetters.get("a") == List(message("a", 1))
        and s.observed.handled.get("b") == List(message("b", 0), message("b", 1)))

  run teamMemberTakesTheMessageOfABusyOneTest =
    init.then(sendTo("p")).then(beginMessage("p")).then(sendTo("p")).then(beginMessage("q"))
      .expect(invariant and s.observed.handled.get("q") == List(message("p", 1)))

  run teamMemberTakesTheMessageOfASuspendedOneTest =
    init.then(sendTo("p")).then(beginMessage("p")).then(sendTo("p")).then(failIn("p"))
      .then(beginMessage("q"))
      .expect(invariant and s.observed.handled.get("q") == List(message("p", 1)))

  run teamMemberTakesTheMessageOfAStoppedOneTest =
    init.then(sendTo("p")).then(beginMessage("p")).then(sendTo("p")).then(stopIn("p"))
      .then(beginMessage("q"))
      .expect(invariant and s.observed.handled.get("q") == List(message("p", 1)))

  run sharedMailboxTakesAMessageTest =
    initBugOrdinaryActorsShare.then(sendTo("b")).then(beginMessage("a"))
      .expect(not(ownMessagesOnly(s)) and not(asIfAlone(s, quiet)))

  run sharedMailboxOverflowsForTheOtherTest =
    initBugOrdinaryActorsShare.then(sendTo("a")).then(beginMessage("a")).then(sendTo("a"))
      .then(sendTo("b"))
      .expect(ownMessagesOnly(s) and not(asIfAlone(s, quiet)))

  run sharedMailboxIsEmptiedByTheOtherTest =
    initBugOrdinaryActorsShare.then(sendTo("a")).then(beginMessage("a")).then(sendTo("b"))
      .then(stopIn("a"))
      .expect(not(ownMessagesOnly(s)) and not(asIfAlone(s, quiet)))

  run membersApartLeaveTheMessageTest =
    initBugMembersApart.then(sendTo("p")).then(beginMessage("p")).then(sendTo("p"))
      .expect(not(canBegin("q")) and not(teamKeepsEveryMessage(s, quiet)))

  run stopBugEmptiesTheTeamTest =
    init.then(sendTo("p")).then(beginMessage("p")).then(sendTo("q")).then(beginMessage("q"))
      .then(sendTo("q")).then(stopBugEmptiesTheTeam).then(handlerReturns)
      .expect(not(teamKeepsEveryMessage(s, quiet)))

  run beginBugLeavesTheMessageTest =
    init.then(sendTo("p")).then(beginBugLeavesTheMessage).then(messageBegins)
      .expect(not(teamKeepsEveryMessage(s, quiet)))

  run beginBugChangesTheMessageTest =
    init.then(sendTo("p")).then(beginBugChangesTheMessage)
      .expect(ownMessagesOnly(s) and not(teamKeepsEveryMessage(s, quiet)))
}
