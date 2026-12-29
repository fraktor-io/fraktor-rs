// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary

// The watches a test asks of its test kit: what `watch` and `unwatch` of `TestKit` and
// `TestProbe` tell the test actor, and when it acts on them (#2410).
//
// Pekko v2.0.0, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:
// - `watch` and `unwatch` of `TestKitBase` (:222-233) tell the test actor `TestActor.Watch(ref)`
//   and `TestActor.UnWatch(ref)` (:54-55).
// - `TestActor.receive` (:126-142) calls `context.watch(ref)` and `context.unwatch(ref)` for them
//   (:128-129). They come before the pilot, the filter, and the queue of the test.
// Both are normal messages, so the rest is what holds for every message
// (actor/src/main/scala/org/apache/pekko/):
// - They wait in the mailbox behind what the test sent before (dispatch/Mailbox.scala:277-294).
// - A test actor that stops leaves them to dead letters (dispatch/AbstractDispatcher.scala:279-285,
//   dispatch/Mailbox.scala:366-367), and so does one that has stopped (dispatch/Mailboxes.scala:55,
//   69-72). They have no `DeadLetterSuppression`, so they are ordinary dead letters.
// - `context.watch` and `context.unwatch` send `Watch` and `Unwatch` to the target
//   (actor/dungeon/DeathWatch.scala:36-50, 68-80), and `Terminated` waits in the mailbox like any
//   other message (:100-116).
// The two ways to stop an actor here take effect at an exact place in this order:
// - `system.stop` of a target sends it `Terminate` at once, because the targets are children of
//   another actor (actor/ActorSystem.scala:970-979). A child of a guardian, as a test actor is, gets
//   it from the guardian in a later turn.
// - `PoisonPill` is a message, too. The test actor stops when it takes it (actor/ActorCell.scala:595)
//   and before it takes the next one (dispatch/Mailbox.scala:277-294).
//
// Changed on purpose, to keep the model small:
// - Pekko runs the test actor on the calling-thread dispatcher (:188-198), so it handles a message
//   of the test before the call returns. The model keeps the message in the mailbox until a wait,
//   which is what fraktor does in a system without that dispatcher. In a system with it, a `drive`
//   follows every message, and the model has those walks too.
// - A wait of the test (`drive`) lets the test actor handle its whole mailbox, then ends the targets
//   that it stopped, then hands their `Terminated` over. Pekko handles `throughput` messages at a
//   time, so a target can end while the test actor still has messages. `Terminated` goes behind
//   those messages, also behind a `PoisonPill`, so the test sees no difference.
// - A test asks for one watch, one unwatch, and one stop of a target at most, and unwatches no
//   target whose end it has heard of. death_watch.qnt of the actor bundle covers the repeated
//   requests, the messages between the two actors, and their order.
//
// | Model            | Pekko                                    | fraktor                                      |
// |------------------|------------------------------------------|----------------------------------------------|
// | send             | testActor ! message                      | ActorRef::tell to TestKitBase::test_actor    |
// | sendStop         | the same, and the pilot calls            | the same, and the pilot calls                |
// |                  | system.stop(target) for it               | WeakActorSystem::stop for it                 |
// | watch, unwatch   | TestKit.scala:222-233                    | TestKitBase::watch, TestKitBase::unwatch     |
// | drive            | a wait such as `receiveOne` (:844-863)   | ActorSystem::run_until_idle                  |
// | stopTestActor    | testActor ! PoisonPill                   | ActorRef::tell with a PoisonPill             |
// | handle           | TestActor.receive (:126-142)             | TestActor::receive                           |
// | notices          | Terminated in the queue of the test      | Terminated in TestActorQueue                 |
// | letters          | DeadLetter(Watch), DeadLetter(UnWatch)   | DeadLetter with Watch, DeadLetter with       |
// |                  | on the event stream                      | UnWatch on the event stream                  |
module test_actor_watch {
  // What the test sends to its test actor: `n` is the number of a `Plain`, and the target of the
  // others. The pilot of the test actor stops the target of a `StopTarget` while the test actor
  // handles that message. This is no sum type, because Apalache 0.62.4 often fails to print a
  // counterexample that has one in a list.
  type Message = { kind: str, n: int }

  pure def Plain(n: int): Message = { kind: "Plain", n: n }
  pure def StopTarget(t: int): Message = { kind: "StopTarget", n: t }
  pure def Watch(t: int): Message = { kind: "Watch", n: t }
  pure def UnWatch(t: int): Message = { kind: "UnWatch", n: t }
  pure val PoisonPill: Message = { kind: "PoisonPill", n: 0 }

  type TestActor = {
    // The targets it watches, each with whether the `Watch` reached the target before its end.
    watching: Set[(int, bool)],
    // The targets that it stopped.
    stopped: Set[int],
    // The messages in the queue of the test, and the `Terminated` of each target there with its
    // `existenceConfirmed`.
    messages: List[Message],
    notices: int -> List[bool],
    // The requests that it has acted on.
    done: List[Message],
  }

  pure val TARGETS = 1.to(3)
  pure val NUMBERS = 1.to(2)

  var open: bool
  var mailbox: List[Message]
  var actor: TestActor
  // The requests that went to dead letters.
  var letters: List[Message]
  // Everything the test sent, in its order.
  var asked: List[Message]

  pure def isRequest(message: Message): bool = message.kind == "Watch" or message.kind == "UnWatch"

  pure def requestsOf(messages: List[Message]): List[Message] = messages.select(message => isRequest(message))

  // A request takes its place behind everything that waits already.
  pure def queued(messages: List[Message], message: Message): List[Message] = messages.append(message)

  // What a stopped test actor leaves to dead letters: a request that comes after its end, and the
  // requests that waited in its mailbox.
  pure def refused(message: Message): List[Message] = requestsOf([message])
  pure def leftBehind(messages: List[Message]): List[Message] = requestsOf(messages)

  // What the test actor takes out of its mailbox: everything, or what waits ahead of a `PoisonPill`.
  pure def taken(messages: List[Message]): List[Message] =
    messages.foldl((true, []), (seen, message) =>
      if (seen._1 and message.kind != "PoisonPill") (true, seen._2.append(message))
      else (false, seen._2)
    )._2

  pure def withoutWatch(watching: Set[(int, bool)], t: int): Set[(int, bool)] =
    watching.filter(entry => entry._1 != t)

  pure def handle(a: TestActor, message: Message): TestActor =
    if (message.kind == "Watch") {
      ...a,
      watching: a.watching.union(Set((message.n, not(message.n.in(a.stopped))))),
      done: a.done.append(message),
    } else if (message.kind == "UnWatch") {
      ...a, watching: withoutWatch(a.watching, message.n), done: a.done.append(message),
    } else if (message.kind == "StopTarget") {
      ...a, messages: a.messages.append(message), stopped: a.stopped.union(Set(message.n)),
    } else { ...a, messages: a.messages.append(message) }

  // Every target that the test actor stopped ends, and the test hears of those it watches.
  pure def hearOfTheEnds(a: TestActor): TestActor = {
    ...a,
    watching: a.watching.filter(entry => not(entry._1.in(a.stopped))),
    notices: TARGETS.mapBy(t =>
      if (not(t.in(a.stopped))) a.notices.get(t)
      else if (a.watching.contains((t, true))) a.notices.get(t).append(true)
      else if (a.watching.contains((t, false))) a.notices.get(t).append(false)
      else a.notices.get(t)
    ),
  }

  def wasAsked(message: Message): bool = asked.indices().exists(i => asked[i] == message)

  def askedInOrder(first: Message, second: Message): bool =
    asked.indices().exists(i => asked.indices().exists(j =>
      i < j and asked[i] == first and asked[j] == second))

  action tell(message: Message): bool = all {
    mailbox' = if (open) queued(mailbox, message) else mailbox,
    letters' = if (open) letters else letters.concat(refused(message)),
    asked' = asked.append(message),
    open' = open,
    actor' = actor,
  }

  action init = all {
    open' = true,
    mailbox' = [],
    actor' = {
      watching: Set(), stopped: Set(), messages: [], notices: TARGETS.mapBy(_ => []), done: [],
    },
    letters' = [],
    asked' = [],
  }

  action send = {
    nondet n = NUMBERS.oneOf()
    tell(Plain(n))
  }

  action sendStop = {
    nondet t = TARGETS.oneOf()
    all { open, not(wasAsked(StopTarget(t))), tell(StopTarget(t)) }
  }

  action watch = {
    nondet t = TARGETS.oneOf()
    all { not(wasAsked(Watch(t))), tell(Watch(t)) }
  }

  action unwatch = {
    nondet t = TARGETS.oneOf()
    all { not(wasAsked(UnWatch(t))), actor.notices.get(t) == [], tell(UnWatch(t)) }
  }

  // A test actor that takes a `PoisonPill` has ended before it would hear of the targets that it
  // stopped.
  action drive = {
    val messages = taken(mailbox)
    val left = mailbox.slice(messages.length(), mailbox.length())
    val handled = messages.foldl(actor, (a, message) => handle(a, message))
    all {
      open,
      mailbox.length() > 0,
      open' = (left == []),
      actor' = if (left == []) hearOfTheEnds(handled) else handled,
      letters' = letters.concat(leftBehind(left)),
      mailbox' = [],
      asked' = asked,
    }
  }

  // The test can stop the test actor at any time, and the model checker takes every such stop. A
  // random walk takes one in four, because nothing is left to compare soon after it.
  action stopTestActor = {
    nondet turn = 1.to(4).oneOf()
    all { turn == 1, open, not(wasAsked(PoisonPill)), tell(PoisonPill) }
  }

  action step = any { send, sendStop, watch, unwatch, drive, stopTestActor }

  // The order of the test is the order of the effects: a notice confirms that the target existed
  // exactly when the test asked for the watch before it sent the message that stops the target.
  val noticesFollowTheOrderAsked = TARGETS.forall(t =>
    val notices = actor.notices.get(t)
    notices.indices().forall(i => notices[i] == askedInOrder(Watch(t), StopTarget(t))))

  // Each request is waiting, was acted on, or is a dead letter.
  val everyRequestIsAccountedFor =
    requestsOf(asked) == actor.done.concat(requestsOf(mailbox)).concat(letters)

  // An unwatch withdraws the watch asked before it.
  val anUnwatchedTargetGivesNoNotice = TARGETS.forall(t =>
    askedInOrder(Watch(t), UnWatch(t)) implies actor.notices.get(t) == [])

  val invariant = and {
    noticesFollowTheOrderAsked,
    everyRequestIsAccountedFor,
    anUnwatchedTargetGivesNoNotice,
  }

  run watchBehindTheStopIsNotConfirmedTest =
    init.then(tell(StopTarget(1))).then(tell(Watch(1))).then(drive)
      .expect(actor.notices.get(1) == [false] and actor.messages == [StopTarget(1)] and invariant)

  run watchAheadOfTheStopIsConfirmedTest =
    init.then(tell(Watch(1))).then(tell(StopTarget(1))).then(drive)
      .expect(actor.notices.get(1) == [true] and actor.messages == [StopTarget(1)] and invariant)

  run watchAfterTheEndIsNotConfirmedTest =
    init.then(tell(StopTarget(1))).then(drive).then(tell(Watch(1))).then(drive)
      .expect(actor.notices.get(1) == [false] and invariant)

  run unwatchWithdrawsTheWatchTest =
    init.then(tell(Watch(1))).then(tell(StopTarget(1))).then(tell(UnWatch(1))).then(drive)
      .expect(actor.notices.get(1) == [] and actor.done == [Watch(1), UnWatch(1)] and invariant)

  run stoppedTestActorLeavesRequestsToDeadLettersTest =
    init.then(tell(Watch(1))).then(drive).then(tell(PoisonPill)).then(tell(Plain(1)))
      .then(tell(UnWatch(1))).then(drive).then(tell(Watch(2)))
      .expect(and {
        actor.done == [Watch(1)], letters == [UnWatch(1), Watch(2)], not(open), invariant,
      })

  run stoppedTestActorHearsOfNoEndTest =
    init.then(tell(Watch(1))).then(tell(StopTarget(1))).then(tell(PoisonPill)).then(drive)
      .expect(and {
        actor.notices.get(1) == [], actor.messages == [StopTarget(1)], not(open), invariant,
      })
}
