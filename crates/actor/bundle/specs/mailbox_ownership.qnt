// spec-kind: interface

// Whose messages an actor handles: its own, unless it shares a mailbox with a balancing team.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/, documentation paths below docs/src/main/paradox/.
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
//   and is no dead letter (dispatch/BalancingDispatcher.scala:78-89). `teamKeepsEveryMessage` counts
//   it as waiting;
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
// crates/actor/bundle/tests/mailbox_contract/. They run `settledStep` and `oneBusyMemberStep` on
// systems with a fork-join pool or a thread pool, which nothing else drives.
//
// Where fraktor differs today:
//
// - The members of a BalancingPool have a mailbox each, so a free member leaves the message of a busy
//   one. This is a defect (#19, #70). `settledTeamStep` states the promise, and the test
//   `known_defect_70_a_free_member_leaves_the_message_of_a_busy_one` shows the difference.
// - The built-in guardians have no mailbox or cell of their own; the executor does their work. A
//   guardian that the user supplies is an ordinary actor. This describes the code as it is now and is
//   no decision to keep it.
module mailbox_ownership {
  // The `nth` message sent to `recipient`.
  type Message = { recipient: str, nth: int }

  type Observation = {
    // What the handler of each actor has begun, in that order.
    handled: str -> List[Message],
    // Dead letters by the recipient they name.
    deadLetters: str -> List[Message],
  }

  // An ordinary actor that has the system for itself and sees only its own events.
  type Alone = { waiting: List[Message], handled: List[Message], deadLetters: List[Message] }

  type State = {
    // Which mailbox an actor has. Two actors share a mailbox when both map to the same name.
    mailboxOf: str -> str,
    waiting: str -> List[Message],
    sends: str -> int,
    running: Set[str],
    suspended: Set[str],
    stopped: Set[str],
    observed: Observation,
    alone: str -> Alone,
  }

  pure val Ordinary = Set("a", "b")
  pure val Team = Set("p", "q")
  pure val Actors = Ordinary.union(Team)
  // The mailboxes of ordinary actors are bounded, so that a backlog can overflow.
  pure val Capacity = 1
  pure val MaxSends = 4

  var s: State

  pure def onlyFor(items: List[Message], recipients: Set[str]): bool =
    items.indices().forall(i => items[i].recipient.in(recipients))

  pure def mailbox(st: State, actor: str): List[Message] = st.waiting.get(st.mailboxOf.get(actor))
  pure def isFree(st: State, actor: str): bool =
    not(actor.in(st.running)) and not(actor.in(st.suspended)) and not(actor.in(st.stopped))
  pure def canBegin(st: State, actor: str): bool = isFree(st, actor) and mailbox(st, actor).length() > 0

  pure def start(mailboxOf: str -> str): State = {
    mailboxOf: mailboxOf,
    waiting: mailboxOf.keys().map(x => mailboxOf.get(x)).mapBy(_ => List()),
    sends: Actors.mapBy(_ => 0),
    running: Set(), suspended: Set(), stopped: Set(),
    observed: { handled: Actors.mapBy(_ => List()), deadLetters: Actors.mapBy(_ => List()) },
    alone: Ordinary.mapBy(_ => { waiting: List(), handled: List(), deadLetters: List() }),
  }

  pure def updateAlone(st: State, actor: str, change: Alone => Alone): str -> Alone =
    st.alone.keys().mapBy(x => if (x == actor) change(st.alone.get(x)) else st.alone.get(x))

  pure def tell(st: State, actor: str): State = {
    val message = { recipient: actor, nth: st.sends.get(actor) }
    val isFull = actor.in(Ordinary) and mailbox(st, actor).length() >= Capacity
    {
      ...st,
      sends: st.sends.setBy(actor, n => n + 1),
      waiting: if (isFull) st.waiting
        else st.waiting.setBy(st.mailboxOf.get(actor), items => items.append(message)),
      observed: if (isFull) {
        ...st.observed,
        deadLetters: st.observed.deadLetters.setBy(actor, items => items.append(message)),
      } else st.observed,
      alone: updateAlone(st, actor, view =>
        if (view.waiting.length() >= Capacity) { ...view, deadLetters: view.deadLetters.append(message) }
        else { ...view, waiting: view.waiting.append(message) }),
    }
  }

  pure def begin(st: State, actor: str): State = {
    ...st,
    waiting: st.waiting.setBy(st.mailboxOf.get(actor), items => items.tail()),
    running: st.running.union(Set(actor)),
    observed: {
      ...st.observed,
      handled: st.observed.handled.setBy(actor, items => items.append(mailbox(st, actor).head())),
    },
    alone: updateAlone(st, actor, view =>
      if (view.waiting.length() == 0) view
      else { ...view, waiting: view.waiting.tail(), handled: view.handled.append(view.waiting.head()) }),
  }

  pure def endHandler(st: State, actor: str): State = { ...st, running: st.running.exclude(Set(actor)) }

  // Only an ordinary actor empties its mailbox. The mailbox of a team belongs to the others too.
  pure def stop(st: State, actor: str): State = {
    val left = endHandler({ ...st, stopped: st.stopped.union(Set(actor)) }, actor)
    if (actor.in(Team)) left
    else {
      ...left,
      waiting: st.waiting.set(st.mailboxOf.get(actor), List()),
      observed: {
        ...st.observed,
        deadLetters: st.observed.deadLetters.setBy(actor, items => items.concat(mailbox(st, actor))),
      },
      alone: updateAlone(st, actor, view =>
        { ...view, waiting: List(), deadLetters: view.deadLetters.concat(view.waiting) }),
    }
  }

  pure val ownMailboxes = Map("a" -> "a", "b" -> "b", "p" -> "team", "q" -> "team")

  action init = s' = start(ownMailboxes)

  // What the system does by itself.
  action beginMessage(actor: str): bool = all { canBegin(s, actor), s' = begin(s, actor) }
  action messageBegins = { nondet actor = Actors.oneOf() beginMessage(actor) }

  // What users do.
  action sendTo(actor: str): bool = all { not(actor.in(s.stopped)), s' = tell(s, actor) }
  action sendMessage = {
    nondet actor = Actors.oneOf()
    all { Actors.fold(0, (n, x) => n + s.sends.get(x)) < MaxSends, sendTo(actor) }
  }
  action returnFrom(actor: str): bool = all { actor.in(s.running), s' = endHandler(s, actor) }
  action handlerReturns = { nondet actor = Actors.oneOf() returnFrom(actor) }
  action failIn(actor: str): bool = all {
    actor.in(s.running),
    s' = { ...endHandler(s, actor), suspended: s.suspended.union(Set(actor)) },
  }
  action handlerFails = { nondet actor = Actors.oneOf() failIn(actor) }
  action resumeActor(actor: str): bool = all {
    actor.in(s.suspended), s' = { ...s, suspended: s.suspended.exclude(Set(actor)) },
  }
  action supervisorResumes = { nondet actor = Actors.oneOf() resumeActor(actor) }
  action stopIn(actor: str): bool = all { actor.in(s.running), s' = stop(s, actor) }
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
        Ordinary.forall(x => not(canBegin(s, x))),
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
        Team.forall(x => not(canBegin(s, x))),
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

  // The part of `settledTeamStep` that needs no shared mailbox: users send only while no member handles
  // or is suspended, and the recipient takes the message itself.
  action oneBusyMemberStep = {
    nondet actor = Team.oneOf()
    any {
      all { canBegin(s, actor), mailbox(s, actor).head().recipient == actor, beginMessage(actor) },
      all {
        mailbox(s, actor) == List(),
        any {
          all {
            s.running == Set(),
            s.suspended == Set(),
            Team.fold(0, (n, x) => n + s.sends.get(x)) < 2 * MaxSends,
            sendTo(actor),
          },
          returnFrom(actor), failIn(actor), resumeActor(actor), stopIn(actor),
        },
      },
    }
  }

  // A message is handled by its recipient or by a member of the recipient's team, and a dead letter
  // names the recipient.
  val ownMessagesOnly = and {
    Ordinary.forall(x => and {
      onlyFor(s.observed.handled.get(x), Set(x)),
      onlyFor(s.observed.deadLetters.get(x), Set(x)),
    }),
    Team.forall(x => onlyFor(s.observed.handled.get(x), Team)),
  }

  // Backlog, suspension, overflow and stop of one ordinary actor change nothing for another one.
  val asIfAlone = Ordinary.forall(x => {
    val view = s.alone.get(x)
    and {
      s.observed.handled.get(x) == view.handled,
      s.observed.deadLetters.get(x) == view.deadLetters,
      canBegin(s, x) == (isFree(s, x) and view.waiting.length() > 0),
    }
  })

  // A message to the team waits or is handled, once, by one member. It is never a dead letter.
  val teamKeepsEveryMessage = {
    val taken = Team.fold(List(), (all_, x) => all_.concat(s.observed.handled.get(x)))
      .concat(mailbox(s, "p"))
    and {
      taken.length() == Team.fold(0, (n, x) => n + s.sends.get(x)),
      taken.indices().forall(i => taken.indices().forall(j => i != j implies taken[i] != taken[j])),
      Team.forall(x => s.observed.deadLetters.get(x) == List()),
    }
  }

  val invariant = ownMessagesOnly and asIfAlone and teamKeepsEveryMessage

  // Broken versions, not part of `init` or `step`. In the first, two ordinary actors share one queue.
  action initBugOrdinaryActorsShare =
    s' = start(Map("a" -> "shared", "b" -> "shared", "p" -> "team", "q" -> "team"))

  action stopBugEmptiesTheTeam = {
    nondet actor = Team.oneOf()
    all {
      actor.in(s.running),
      s' = { ...stop(s, actor), waiting: s.waiting.set("team", List()) },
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
      .expect(not(canBegin(s, "a")))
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
      .expect(not(ownMessagesOnly) and not(asIfAlone))

  run sharedMailboxOverflowsForTheOtherTest =
    initBugOrdinaryActorsShare.then(sendTo("a")).then(beginMessage("a")).then(sendTo("a"))
      .then(sendTo("b"))
      .expect(ownMessagesOnly and not(asIfAlone))

  run sharedMailboxIsEmptiedByTheOtherTest =
    initBugOrdinaryActorsShare.then(sendTo("a")).then(beginMessage("a")).then(sendTo("b"))
      .then(stopIn("a"))
      .expect(not(ownMessagesOnly) and not(asIfAlone))

  run stopBugEmptiesTheTeamTest =
    init.then(sendTo("p")).then(beginMessage("p")).then(sendTo("q")).then(stopBugEmptiesTheTeam)
      .expect(not(teamKeepsEveryMessage))
}
