// spec-kind: interface

// What a user can rely on from the mailbox of one actor.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/, documentation paths below docs/src/main/paradox/.
//
// - Sequential processing (`sequentialProcessing`). One message at a time: general/actors.md:58-62,
//   general/jmm.md:43-49. Messages that one actor sends directly to another keep their order:
//   general/message-delivery-reliability.md:108-131.
// - The default mailbox handles the messages of all senders in the order of the sends
//   (`sendOrderKept`): general/actors.md:129-139, dispatch/Mailbox.scala:412-420.
// - Fire and forget (`fireAndForget`). A send returns right away, whatever the receiver does, and
//   tells the sender nothing about the handling: typed/interaction-patterns.md:26-30,
//   actors.md:652-655, dispatch/Dispatcher.scala:80-84. A send to an actor that has stopped returns
//   too, and its message is a dead letter: dispatch/Mailboxes.scala:54-73.
// - Nothing is handled while the actor is suspended. Its own failure suspends it until the
//   supervisor decides: general/supervision.md:130-133, actor/dungeon/FaultHandling.scala:215-234.
//   A failure of its parent suspends it too, and each reason has to end on its own:
//   actor/dungeon/FaultHandling.scala:120-153, dispatch/Mailbox.scala:160-193.
// - A stop or a suspension that is sent while a message is handled takes effect before the next
//   message: actors.md:937-940, dispatch/Mailbox.scala:283-292 and 303-317.
// - A restart keeps the messages that wait and does not hand over the failed message again:
//   actors.md:489-494, general/supervision.md:125-126.
// - What still waits when the actor stops becomes a dead letter, in the order of the sends:
//   general/actors.md:170-175, actors.md:937-945, dispatch/AbstractDispatcher.scala:279-285,
//   dispatch/Mailbox.scala:422-428. A watcher hears of the stop after that:
//   actor/dungeon/FaultHandling.scala:259-266.
// - Work that has been sent is handled without a call that drives the system:
//   typed/dispatchers.md:24, dispatch/Dispatcher.scala:80-84 and 146-171. A resumed actor goes on
//   by itself: dispatch/AbstractDispatcher.scala:328-332.
//
// Where Pekko promises less than one might expect:
//
// - The order of the messages of one sender is the order in the mailbox. Handling differs from it
//   with a priority mailbox (general/message-delivery-reliability.md:133-141,
//   general/actors.md:139-144, dispatch/Mailbox.scala:752-848), with a control-aware mailbox
//   (dispatch/Mailbox.scala:898-912) and after an unstash, which puts messages at the front
//   (actors.md:1093-1097, actor/Stash.scala:244-247 and 270-271). `oneAtATime` holds for them all.
// - System messages, such as the failure of a child, have no order with user messages:
//   general/message-delivery-reliability.md:172-186, dispatch/Mailbox.scala:265 and 290.
// - A BalancingPool may hand a message to another member: routing.md:349-353, mailbox_ownership.qnt.
// - The order is not transitive. A message that goes through a third actor has no order with one that
//   was sent directly: general/message-delivery-reliability.md:142-156.
// - A send to a full bounded mailbox with a push timeout blocks the sender until there is room or the
//   time is over, and for ever with a negative timeout (dispatch/Mailbox.scala:564-570 and 584-592,
//   actor/src/main/resources/reference.conf:691-694). So `fireAndForget` is a promise of the unbounded
//   mailbox and of a bounded one with a timeout of zero. bounded_push_wait.qnt states the wait.
// - Pekko looks for system messages and then takes the next user message, as two separate steps
//   (dispatch/Mailbox.scala:283-290). A stop or a suspension that is sent while no message is
//   handled can fall between them, so one more message may begin. `hold` allows exactly that.
// - A send that overlaps the end of the actor can be lost: it reads the mailbox, the actor closes
//   and empties it, and then the send puts its message there (dispatch/Dispatcher.scala:80-84,
//   dispatch/AbstractDispatcher.scala:279-285). The documentation calls dead letters best effort
//   (general/message-delivery-reliability.md:317-321). A send here is one step, so the model
//   states only what holds for a send that has returned before the actor stops.
//
// Changed on purpose: nothing a user can observe. The model has the default unbounded mailbox, and
// one level of parent. It leaves out what other specs state:
//
// - that an actor handles its own messages only, whatever happens to others: mailbox_ownership.qnt;
// - a full bounded mailbox, and which kind of dead letter a refused message is:
//   mailbox_dead_letter_routing.qnt;
// - system messages to an actor that has stopped: closed_mailbox_routing.qnt;
// - how many messages one actor handles before another gets the thread: mailbox_throughput.qnt;
// - what a parent that is stopped or restarted does to its children. That is supervision; here it
//   is one more way to ask for the stop.
//
// The replay is crates/actor/bundle/tests/mailbox_contract/one_actor.rs. It runs `settledStep` on
// systems whose default dispatcher is a fork-join pool or a thread pool. Nothing in it drives the
// system: it waits on channels of the standard library. The rest of `step` has more than one possible
// outcome, so only the model states it.
//
// Where fraktor differs today:
//
// - A system without a pool handles a message only when its caller drives it, so the promise of
//   handling without a driver does not hold there (caller_driven_system.rs beside the replay, #1229,
//   docs/pekko-differences/item-2226-terminate-progress.yaml). Every Pekko dispatcher has threads.
// - A watcher can hear of a stop before the dead letters of the actor. In Pekko a dead letter is
//   published on the thread that raises it (actor/ActorRef.scala:705-715). fraktor publishes through
//   one queue for all threads, so a letter waits while another thread is publishing
//   (crates/actor/kernel/src/kernel/actor/shared_trampoline.rs). This is a defect:
//   dead_letter_order.rs beside the replay shows it. The systems of the replay install
//   `SenderThreadTrampoline`, which publishes as Pekko does and which a user has to ask for.
// - The built-in guardians have no mailbox or cell of their own; the executor does their work
//   (crates/actor/kernel/src/kernel/executor/executor_value.rs). A guardian that the user supplies is
//   an ordinary actor. So this contract is not claimed for the built-in guardians. This describes
//   the code as it is now and is no decision to keep it.

// What is observed. A model of an implementation can import this module and compare.
module mailbox_observation {
  // The `nth` message of the sender `from`.
  type Message = { from: str, nth: int }

  type Observation = {
    // Messages whose send has been called and has not returned. A sender sees nothing else.
    sending: Set[Message],
    // Messages whose handler has begun and has not ended.
    running: Set[Message],
    // Messages whose handler has begun, in that order.
    handled: List[Message],
    deadLetters: List[Message],
    // A watcher has been told that the actor stopped.
    stopped: bool,
  }

  pure val nothingObserved: Observation =
    { sending: Set(), running: Set(), handled: List(), deadLetters: List(), stopped: false }

  pure def outcomes(o: Observation): List[Message] = o.handled.concat(o.deadLetters)

  pure def oneAtATime(o: Observation): bool = o.running.size() <= 1

  // Strict, so it also rejects a message that has two outcomes.
  pure def senderOrderKept(o: Observation): bool = {
    val out = outcomes(o)
    out.indices().forall(i => out.indices().forall(j =>
      (i < j and out[i].from == out[j].from) implies out[i].nth < out[j].nth))
  }

  pure def sequentialProcessing(o: Observation): bool = oneAtATime(o) and senderOrderKept(o)

  // Only the default mailbox promises this. A mailbox with priorities has `oneAtATime` alone.
  pure def sendOrderKept(o: Observation, sent: List[Message]): bool = {
    val out = outcomes(o)
    out.length() <= sent.length() and out.indices().forall(i => out[i] == sent[i])
  }

  pure def everySendHasAnOutcome(o: Observation, sent: List[Message]): bool = {
    val out = outcomes(o)
    sent.indices().forall(i => out.indices().exists(j => out[j] == sent[i]))
  }

  // A send can be called in every state, so this says that the state of the receiver never holds a
  // sender back.
  pure def fireAndForget(o: Observation): bool = o.sending == Set()

  pure def stopIsFinal(o: Observation, sent: List[Message]): bool =
    o.stopped implies (o.running == Set() and everySendHasAnOutcome(o, sent))
}

// The contract as pure functions, so that another model can carry its state.
module mailbox_rules {
  import mailbox_observation.*

  // How many messages may have begun in total.
  type Allowance = NoLimit | UpTo(int)

  type State = {
    sent: List[Message],
    waiting: List[Message],
    // The actor failed and its supervisor has not decided yet.
    failed: bool,
    // The parent failed and has not been resumed yet.
    parentFailed: bool,
    stopAsked: bool,
    allowance: Allowance,
    observed: Observation,
  }

  pure val fresh: State = {
    sent: List(), waiting: List(), failed: false, parentFailed: false, stopAsked: false,
    allowance: NoLimit, observed: nothingObserved,
  }

  pure def isRunning(st: State): bool = st.observed.running != Set()
  pure def reasonToHold(st: State): bool = st.failed or st.parentFailed or st.stopAsked
  pure def begun(st: State): int = st.observed.handled.length()

  pure def allowed(st: State): bool = match st.allowance {
    | NoLimit => true
    | UpTo(n) => begun(st) < n
  }

  // Steps the system takes by itself. The caller does nothing for them.
  pure def canBegin(st: State): bool =
    not(isRunning(st)) and not(st.observed.stopped) and st.waiting.length() > 0 and allowed(st)
  pure def canStop(st: State): bool =
    not(isRunning(st)) and not(st.observed.stopped) and st.stopAsked
  pure def settled(st: State): bool = not(canBegin(st)) and not(canStop(st))

  // From here on nothing begins. The one exception is a hold that arrives while no message is
  // handled: one more may begin.
  pure def hold(st: State): State = {
    val limit = begun(st) + (if (isRunning(st) or st.failed) 0 else 1)
    val lower = match st.allowance {
      | NoLimit => limit
      | UpTo(n) => if (n < limit) n else limit
    }
    { ...st, allowance: UpTo(lower) }
  }

  pure def release(st: State): State =
    if (reasonToHold(st)) st else { ...st, allowance: NoLimit }

  pure def nextOf(st: State, from: str): Message =
    { from: from, nth: st.sent.select(m => m.from == from).length() }

  pure def tell(st: State, from: str): State = {
    val message = nextOf(st, from)
    val called = { ...st, sent: st.sent.append(message) }
    if (st.observed.stopped) {
      ...called,
      observed: { ...st.observed, deadLetters: st.observed.deadLetters.append(message) },
    } else { ...called, waiting: st.waiting.append(message) }
  }

  pure def beginWith(st: State, message: Message, rest: List[Message]): State = {
    ...st, waiting: rest, observed: {
      ...st.observed,
      running: st.observed.running.union(Set(message)),
      handled: st.observed.handled.append(message),
    },
  }

  pure def begin(st: State): State = beginWith(st, st.waiting.head(), st.waiting.tail())

  pure def endHandler(st: State): State =
    { ...st, observed: { ...st.observed, running: Set() } }

  pure def failActor(st: State): State = endHandler({ ...hold(st), failed: true })
  pure def resume(st: State): State = release({ ...st, failed: false })
  pure def askStop(st: State): State = { ...hold(st), stopAsked: true }
  pure def failParent(st: State): State = { ...hold(st), parentFailed: true }
  pure def resumeParent(st: State): State = release({ ...st, parentFailed: false })

  pure def stop(st: State): State = {
    ...st, waiting: List(), observed: {
      ...st.observed, stopped: true, deadLetters: st.observed.deadLetters.concat(st.waiting),
    },
  }

  pure def holdObeyed(st: State): bool = match st.allowance {
    | NoLimit => not(reasonToHold(st))
    | UpTo(n) => begun(st) <= n and (st.failed implies begun(st) == n)
  }

  // When the system has no step of its own left, a message without an outcome waits for a user:
  // for a handler to return or for a failure to be decided. It never waits for a driver.
  pure def nothingWaitsForADriver(st: State): bool =
    (settled(st) and not(isRunning(st)) and not(st.failed) and not(st.parentFailed)) implies
      everySendHasAnOutcome(st.observed, st.sent)

  pure def contractHolds(st: State): bool = and {
    sequentialProcessing(st.observed),
    sendOrderKept(st.observed, st.sent),
    fireAndForget(st.observed),
    stopIsFinal(st.observed, st.sent),
    holdObeyed(st),
    nothingWaitsForADriver(st),
  }
}

module mailbox_contract {
  import mailbox_observation.*
  import mailbox_rules.*

  pure val Senders = Set("a", "b")
  pure val MaxSends = 3

  var s: State

  action init = s' = fresh

  // What the system does by itself.
  action messageBegins = all { canBegin(s), s' = begin(s) }
  action actorStops = all { canStop(s), s' = stop(s) }

  // What users do.
  action sendMessage = {
    nondet from = Senders.oneOf()
    all { s.sent.length() < MaxSends, s' = tell(s, from) }
  }
  action handlerReturns = all { isRunning(s), s' = endHandler(s) }
  action handlerFails = all { isRunning(s), s' = failActor(s) }

  // A decision about an actor that is already asked to stop changes nothing, and a parent that
  // failed itself does not decide before it is resumed.
  val undecided = s.failed and not(s.parentFailed) and not(s.stopAsked)
  action supervisorResumes = all { undecided, s' = resume(s) }
  action supervisorRestarts = all { undecided, s' = resume(s) }
  action supervisorStops = all { undecided, s' = askStop(s) }

  action actorStopsItself = all { isRunning(s), not(s.stopAsked), s' = askStop(s) }
  action parentStopsActor = all { not(s.parentFailed), not(s.stopAsked), s' = askStop(s) }
  action parentFails = all { not(s.parentFailed), not(s.observed.stopped), s' = failParent(s) }
  action parentResumes = all { s.parentFailed, s' = resumeParent(s) }

  action step = any {
    messageBegins, actorStops,
    sendMessage, handlerReturns, handlerFails,
    supervisorResumes, supervisorRestarts, supervisorStops,
    actorStopsItself, parentStopsActor, parentFails, parentResumes,
  }

  // The part of `step` with one possible outcome. Users act only when the system has no step of its
  // own left, and a hold never arrives at an actor at rest, where one more message may or may not
  // begin. A parent that is deciding a failure does nothing else meanwhile.
  action settledStep = any {
    messageBegins,
    actorStops,
    all {
      settled(s),
      any {
        sendMessage,
        handlerReturns,
        all { not(s.stopAsked), handlerFails },
        supervisorResumes, supervisorRestarts, supervisorStops,
        actorStopsItself,
        all { not(s.failed), parentStopsActor },
        all { isRunning(s), parentFails },
        parentResumes,
      },
    },
  }

  val invariant = contractHolds(s)

  // Broken versions. None is part of `step`; each run below names what catches it.
  // A send that returns only when the receiver is ready to handle messages.
  pure def tellAndWait(st: State, from: str): State =
    { ...st, observed: { ...st.observed, sending: st.observed.sending.union(Set(nextOf(st, from))) } }

  action sendBugWaitsForHandler = {
    nondet from = Senders.oneOf()
    all { isRunning(s), s' = tellAndWait(s, from) }
  }

  action sendBugWaitsForSupervisor = {
    nondet from = Senders.oneOf()
    all { s.failed, not(s.observed.stopped), s' = tellAndWait(s, from) }
  }

  action beginBugSecondHandler = all { isRunning(s), s.waiting.length() > 0, s' = begin(s) }

  action beginBugNewestFirst = all {
    canBegin(s),
    val last = s.waiting.length() - 1
    s' = beginWith(s, s.waiting[last], s.waiting.slice(0, last)),
  }

  action beginBugOtherSenderFirst = all {
    canBegin(s),
    val others = s.waiting.select(m => m.from != s.waiting.head().from)
    all {
      others.length() > 0,
      s' = beginWith(s, others.head(), s.waiting.select(m => m != others.head())),
    },
  }

  action beginBugIgnoresHold = all {
    not(isRunning(s)), s.waiting.length() > 0, s' = begin(s),
  }

  action failBugAllowsOneMore = all {
    isRunning(s),
    s' = { ...endHandler({ ...s, failed: true }), allowance: UpTo(begun(s) + 1) },
  }

  action restartBugHandsOverAgain = all {
    undecided,
    val last = s.observed.handled[s.observed.handled.length() - 1]
    s' = { ...resume(s), waiting: List(last).concat(s.waiting) },
  }

  action restartBugEmptiesMailbox = all { undecided, s' = { ...resume(s), waiting: List() } }

  action resumeBugStaysAsleep = all { undecided, s' = { ...s, failed: false } }

  action parentResumesBugEndsBothReasons = all {
    s.parentFailed, s' = { ...s, parentFailed: false, allowance: NoLimit },
  }

  action stopBugDropsWaiting = all {
    canStop(s),
    s' = { ...s, waiting: List(), observed: { ...s.observed, stopped: true } },
  }

  action stopBugDuringHandler = all { isRunning(s), s.stopAsked, s' = stop(s) }

  action sendFrom(from: str): bool = s' = tell(s, from)

  pure def a(n: int): Message = { from: "a", nth: n }
  pure def b(n: int): Message = { from: "b", nth: n }

  run handledInTheOrderOfTheSendsTest =
    init.then(sendFrom("a")).then(sendFrom("b")).then(sendFrom("a"))
      .then(messageBegins).then(handlerReturns)
      .then(messageBegins).then(handlerReturns)
      .then(messageBegins).then(handlerReturns)
      .expect(invariant and settled(s) and s.observed.handled == List(a(0), b(0), a(1)))

  run suspendedUntilResumedTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .expect(invariant and settled(s) and s.observed.handled == List(a(0)))
      .then(supervisorResumes).then(messageBegins)
      .expect(invariant and s.observed.handled == List(a(0), a(1)))

  run restartKeepsTheMailboxTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(sendFrom("b")).then(supervisorRestarts)
      .then(messageBegins).then(handlerReturns).then(messageBegins).then(handlerReturns)
      .expect(invariant and s.observed.handled == List(a(0), a(1), b(0)))

  run supervisorStopTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(supervisorStops).then(actorStops)
      .expect(invariant and s.observed.handled == List(a(0)) and s.observed.deadLetters == List(a(1)))

  run stopWhileHandlingTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(parentStopsActor)
      .then(sendFrom("b")).then(handlerReturns)
      .expect(not(canBegin(s)))
      .then(actorStops)
      .expect(invariant and s.observed.deadLetters == List(a(1), b(0)))

  run actorStopsItselfTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(actorStopsItself)
      .then(handlerReturns).then(actorStops)
      .expect(invariant and s.observed.handled == List(a(0)) and s.observed.deadLetters == List(a(1)))

  run stopAtRestMayLetOneMoreBeginTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(parentStopsActor)
      .then(messageBegins).then(handlerReturns)
      .expect(not(canBegin(s)))
      .then(actorStops)
      .expect(invariant and s.observed.handled == List(a(0)) and s.observed.deadLetters == List(a(1)))

  run stopAtRestMayTakeEffectAtOnceTest =
    init.then(sendFrom("a")).then(parentStopsActor).then(actorStops)
      .expect(invariant and s.observed.handled == List() and s.observed.deadLetters == List(a(0)))

  run bothReasonsHaveToEndTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a"))
      .then(parentFails).then(handlerFails).then(parentResumes)
      .expect(invariant and settled(s) and s.observed.handled == List(a(0)))
      .then(supervisorResumes).then(messageBegins)
      .expect(invariant and s.observed.handled == List(a(0), a(1)))

  run sendReturnsInEveryStateTest =
    init.then(sendFrom("a")).expect(fireAndForget(s.observed))
      .then(messageBegins).then(sendFrom("a")).expect(isRunning(s) and fireAndForget(s.observed))
      .then(handlerFails).then(sendFrom("a")).expect(s.failed and fireAndForget(s.observed))
      .then(supervisorStops).then(sendFrom("a")).expect(s.stopAsked and fireAndForget(s.observed))
      .then(actorStops).then(sendFrom("a"))
      .expect(invariant and s.observed.deadLetters == List(a(1), a(2), a(3), a(4)))

  run sendBugWaitsForHandlerTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendBugWaitsForHandler)
      .expect(sequentialProcessing(s.observed) and not(fireAndForget(s.observed)))

  run sendBugWaitsForSupervisorTest =
    init.then(sendFrom("a")).then(messageBegins).then(handlerFails).then(sendBugWaitsForSupervisor)
      .expect(sequentialProcessing(s.observed) and not(fireAndForget(s.observed)))

  run beginBugSecondHandlerTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(beginBugSecondHandler)
      .expect(not(oneAtATime(s.observed)) and not(sequentialProcessing(s.observed)))

  run beginBugNewestFirstTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(beginBugNewestFirst).then(handlerReturns)
      .then(messageBegins)
      .expect(oneAtATime(s.observed) and not(sequentialProcessing(s.observed)))

  run beginBugOtherSenderFirstTest =
    init.then(sendFrom("a")).then(sendFrom("b")).then(beginBugOtherSenderFirst)
      .expect(sequentialProcessing(s.observed) and not(sendOrderKept(s.observed, s.sent)))

  run beginBugIgnoresFailureTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(handlerFails)
      .then(beginBugIgnoresHold)
      .expect(not(holdObeyed(s)))

  run beginBugIgnoresStopTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(parentStopsActor)
      .then(handlerReturns).then(beginBugIgnoresHold)
      .expect(not(holdObeyed(s)))

  run failBugAllowsOneMoreTest =
    init.then(sendFrom("a")).then(messageBegins).then(failBugAllowsOneMore)
      .expect(not(holdObeyed(s)))

  run parentResumesBugEndsBothReasonsTest =
    init.then(sendFrom("a")).then(messageBegins).then(parentFails).then(handlerFails)
      .then(parentResumesBugEndsBothReasons)
      .expect(not(holdObeyed(s)))

  run restartBugHandsOverAgainTest =
    init.then(sendFrom("a")).then(messageBegins).then(handlerFails)
      .then(restartBugHandsOverAgain).then(messageBegins)
      .expect(not(senderOrderKept(s.observed)))

  run restartBugEmptiesMailboxTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(restartBugEmptiesMailbox)
      .expect(not(nothingWaitsForADriver(s)))

  run resumeBugStaysAsleepTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(resumeBugStaysAsleep)
      .expect(not(nothingWaitsForADriver(s)))

  run stopBugDropsWaitingTest =
    init.then(sendFrom("a")).then(parentStopsActor).then(stopBugDropsWaiting)
      .expect(not(stopIsFinal(s.observed, s.sent)))

  run stopBugDuringHandlerTest =
    init.then(sendFrom("a")).then(messageBegins).then(parentStopsActor).then(stopBugDuringHandler)
      .expect(not(stopIsFinal(s.observed, s.sent)))
}
