// spec-kind: interface

// What a user can rely on from the mailbox of one actor.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// actor/src/main/scala/org/apache/pekko/, documentation paths below docs/src/main/paradox/.
//
// What another model imports: the module `mailbox_rules`, and nothing else.
//
//   import mailbox_rules.* from "./mailbox_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh`.
// 2. Tell it what happens, with the functions under "What users do" and "What the system shows". A
//    step in which nothing of this happens keeps `s`. Pass the messages that your own queue takes and
//    gives out, never those that `s` expects.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left, whatever users
//    have still to do. The way of a send to its return is a step of the system. Write `quiet` from the
//    conditions of your own steps, never as "no send is under way": then `fireAndForget` says nothing.
//
// `mailbox_contract` below uses the rules in this way.
//
// The promises:
//
// - `sequentialProcessing`. One message at a time: general/actors.md:58-62, general/jmm.md:43-49.
//   Messages that one actor sends directly to another keep their order:
//   general/message-delivery-reliability.md:108-131. A parent may send to a child right after it has
//   created it, and the message does not come too early: lines 151-168 of the same file.
// - `sendOrderKept`. The default mailbox handles the messages of all senders in the order in which it
//   accepted them: general/actors.md:129-139. The classic default is a ConcurrentLinkedQueue
//   (dispatch/Mailbox.scala:559-562 and 677-688, actor/src/main/resources/reference.conf:682), the
//   typed one an AbstractNodeQueue (dispatch/Mailbox.scala:412-420,
//   actor-typed/src/main/resources/reference.conf:30-32).
// - `onlySentMessages`. What is handled or becomes a dead letter has been sent. A send puts its message
//   into the mailbox, and a run handles what it takes from there: dispatch/Dispatcher.scala:80-84,
//   dispatch/Mailbox.scala:277-294.
// - `localSendsAreAccepted`. A local send that has returned has been accepted:
//   dispatch/Dispatcher.scala:80-84. A send to another node promises less
//   (general/message-delivery-reliability.md:185-194), so a model of one leaves this promise out. The
//   others are about accepted messages only.
// - `fireAndForget`. A send returns whatever the receiver does, and tells the sender nothing about the
//   handling: typed/interaction-patterns.md:26-30, actors.md:652-655, dispatch/Dispatcher.scala:80-84.
//   A send to an actor that has stopped returns too, and its message is a dead letter:
//   dispatch/Mailboxes.scala:54-73.
// - `holdObeyed`. Nothing is handled while the actor is suspended. Its own failure suspends it until
//   the supervisor decides: general/supervision.md:130-133, actor/dungeon/FaultHandling.scala:215-234.
//   A failure of its parent suspends it too, and each reason has to end on its own:
//   actor/dungeon/FaultHandling.scala:120-153, dispatch/Mailbox.scala:160-193. A stop or a suspension
//   that is sent while a message is handled takes effect before the next message:
//   actors.md:937-940, dispatch/Mailbox.scala:283-292 and 303-317.
// - `nothingWaitsForADriver`. An accepted message is handled without a call that drives the system:
//   typed/dispatchers.md:24, dispatch/Dispatcher.scala:80-84 and 146-171. A resumed actor goes on by
//   itself: dispatch/AbstractDispatcher.scala:328-332. A restart keeps the messages that wait and does
//   not hand over the failed message again: actors.md:489-494, general/supervision.md:125-126.
// - `stopIsFinal`. What still waits when the actor stops becomes a dead letter, in the same order:
//   general/actors.md:170-175, actors.md:937-945, dispatch/AbstractDispatcher.scala:279-285,
//   dispatch/Mailbox.scala:542-550 (classic default) and 422-428 (typed default). A watcher hears of
//   the stop after that: actor/dungeon/FaultHandling.scala:259-266.
//
// Where Pekko promises less than one might expect:
//
// - A send that overlaps the stop. Pekko first gives the actor the mailbox of the dead letters and
//   then empties the old one (dispatch/AbstractDispatcher.scala:282-284). A send in between is a dead
//   letter before the older messages are. A send that found the old mailbox and puts its message there
//   after it was emptied is lost; dead letters are best effort
//   (general/message-delivery-reliability.md:317-321). So order and outcome are promised for a send
//   that returned before the stop could begin, and for one called after the watcher heard of it. The
//   stop can begin once it has been asked for and no handler runs. `overlapping` holds the sends that
//   were under way at such a moment. Even they have at most one outcome. A user cannot see which of them
//   Pekko would lose, so the rules make no difference between them.
// - Pekko looks for system messages and then takes the next user message, as two separate steps
//   (dispatch/Mailbox.scala:283-290). A stop or a suspension can fall between them, so one more
//   message may begin. `hold` allows it whenever no handler runs. That is a little weaker than Pekko:
//   a mailbox at rest looks for system messages first (dispatch/Mailbox.scala:265).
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
// - The CallingThreadDispatcher of the testkit runs an actor on the thread that sends. The dispatchers
//   of pekko-actor have threads of their own, and the contract is about them.
//
// Changed on purpose: nothing a user can observe. The model has the default unbounded mailbox, and
// one level of parent. A PoisonPill is a message that lets the actor stop itself
// (`actorStopsItself`). The model leaves out what other specs state:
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
// outcome, so only the model states it. docs/pekko-differences/ says where fraktor differs today.

// The contract as pure functions. This is the module to import.
module mailbox_rules {
  // The `nth` message of the sender `from`.
  type Message = { from: str, nth: int }

  // What can be seen from outside.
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

  // How many messages may have begun in total.
  type Allowance = NoLimit | UpTo(int)

  type Contract = {
    observed: Observation,
    // What users have done. The actor failed and its supervisor has not decided yet; the parent failed
    // and has not been resumed yet; somebody asked for the stop.
    failed: bool,
    parentFailed: bool,
    stopAsked: bool,
    // What the rules remember. All messages ever sent, those that a mailbox or the dead letters took,
    // in that order, and those whose send overlaps the stop.
    called: Set[Message],
    accepted: List[Message],
    overlapping: Set[Message],
    allowance: Allowance,
  }

  pure val fresh: Contract = {
    observed: { sending: Set(), running: Set(), handled: List(), deadLetters: List(), stopped: false },
    failed: false, parentFailed: false, stopAsked: false,
    called: Set(), accepted: List(), overlapping: Set(), allowance: NoLimit,
  }

  pure def isRunning(c: Contract): bool = c.observed.running != Set()
  pure def reasonToHold(c: Contract): bool = c.failed or c.parentFailed or c.stopAsked
  pure def begun(c: Contract): int = c.observed.handled.length()

  // Whether the rules let the next message begin, and whether they let the actor stop.
  pure def mayBegin(c: Contract): bool = {
    val allowed = match c.allowance {
      | NoLimit => true
      | UpTo(n) => begun(c) < n
    }
    not(isRunning(c)) and not(c.observed.stopped) and allowed
  }
  pure def mayStop(c: Contract): bool = c.stopAsked and not(isRunning(c)) and not(c.observed.stopped)

  // A send that is under way while the actor may stop overlaps the stop.
  pure def markOverlap(c: Contract): Contract =
    if (mayStop(c)) { ...c, overlapping: c.overlapping.union(c.observed.sending) } else c

  // From here on nothing begins. The one exception is a hold that arrives while no message is
  // handled: one more may begin.
  pure def hold(c: Contract): Contract = {
    val limit = begun(c) + (if (isRunning(c) or c.failed) 0 else 1)
    val lower = match c.allowance {
      | NoLimit => limit
      | UpTo(n) => if (n < limit) n else limit
    }
    { ...c, allowance: UpTo(lower) }
  }

  pure def release(c: Contract): Contract = if (reasonToHold(c)) c else { ...c, allowance: NoLimit }

  // What users do. A handler returns or fails, a supervisor resumes or restarts the actor, somebody
  // asks for its stop, and the parent fails and is resumed.
  pure def nextOf(c: Contract, from: str): Message =
    { from: from, nth: c.called.filter(m => m.from == from).size() }

  pure def callSend(c: Contract, message: Message): Contract = markOverlap({
    ...c, called: c.called.union(Set(message)),
    observed: { ...c.observed, sending: c.observed.sending.union(Set(message)) },
  })

  pure def endHandler(c: Contract): Contract =
    markOverlap({ ...c, observed: { ...c.observed, running: Set() } })
  pure def failActor(c: Contract): Contract = endHandler({ ...hold(c), failed: true })
  pure def resume(c: Contract): Contract = release({ ...c, failed: false })
  pure def askStop(c: Contract): Contract = markOverlap({ ...hold(c), stopAsked: true })
  pure def failParent(c: Contract): Contract = { ...hold(c), parentFailed: true }
  pure def resumeParent(c: Contract): Contract = release({ ...c, parentFailed: false })

  // What the system shows. A message is accepted when it gets its place among the messages that wait,
  // or, after the stop, when it becomes a dead letter. Users do not see that moment, but it lies
  // between the call of a local send and its return.
  pure def accept(c: Contract, message: Message): Contract =
    { ...c, accepted: c.accepted.append(message) }

  pure def returnSend(c: Contract, message: Message): Contract =
    { ...c, observed: { ...c.observed, sending: c.observed.sending.exclude(Set(message)) } }

  pure def begin(c: Contract, message: Message): Contract = {
    ...c, observed: {
      ...c.observed,
      running: c.observed.running.union(Set(message)),
      handled: c.observed.handled.append(message),
    },
  }

  pure def toDeadLetters(c: Contract, message: Message): Contract =
    { ...c, observed: { ...c.observed, deadLetters: c.observed.deadLetters.append(message) } }

  // The watcher hears of the stop.
  pure def stop(c: Contract): Contract = { ...c, observed: { ...c.observed, stopped: true } }

  // The promises.
  pure def isIn(items: List[Message], message: Message): bool =
    items.indices().exists(i => items[i] == message)

  pure def outcomes(c: Contract): List[Message] = c.observed.handled.concat(c.observed.deadLetters)

  // The outcomes that have an order. A message that was handled had its place in the mailbox, so only a
  // dead letter can be out of order.
  pure def orderedOutcomes(c: Contract): List[Message] =
    c.observed.handled.concat(c.observed.deadLetters.select(m => not(m.in(c.overlapping))))

  pure def oneAtATime(c: Contract): bool = c.observed.running.size() <= 1

  pure def senderOrderKept(c: Contract): bool = {
    val out = orderedOutcomes(c)
    out.indices().forall(i => out.indices().forall(j =>
      (i < j and out[i].from == out[j].from) implies out[i].nth < out[j].nth))
  }

  pure def sequentialProcessing(c: Contract): bool = oneAtATime(c) and senderOrderKept(c)

  pure def atMostOneOutcome(c: Contract): bool = {
    val out = outcomes(c)
    out.indices().forall(i => out.indices().forall(j => i != j implies out[i] != out[j]))
  }

  pure def onlySentMessages(c: Contract): bool = {
    val out = outcomes(c)
    out.indices().forall(i => out[i].in(c.called))
  }

  // Only the default mailbox promises this. A mailbox with priorities has `oneAtATime` alone.
  pure def sendOrderKept(c: Contract): bool = {
    val out = orderedOutcomes(c)
    val due = c.accepted.select(m => not(m.in(c.overlapping)) or isIn(c.observed.handled, m))
    out.length() <= due.length() and out.indices().forall(i => out[i] == due[i])
  }

  pure def everyMessageHasAnOutcome(c: Contract): bool = {
    val out = outcomes(c)
    c.accepted.indices().forall(i => c.accepted[i].in(c.overlapping) or isIn(out, c.accepted[i]))
  }

  pure def localSendsAreAccepted(c: Contract): bool =
    c.called.exclude(c.observed.sending).forall(m => isIn(c.accepted, m))

  // When the system can do nothing more by itself, no sender is still held back.
  pure def fireAndForget(c: Contract, quiet: bool): bool = quiet implies c.observed.sending == Set()

  pure def holdObeyed(c: Contract): bool = match c.allowance {
    | NoLimit => not(reasonToHold(c))
    | UpTo(n) => begun(c) <= n and (c.failed implies begun(c) == n)
  }

  // Then a message without an outcome waits for a user as well: for a handler to return or for a
  // failure to be decided. A stop that has been asked for waits for the handler only.
  pure def nothingWaitsForADriver(c: Contract, quiet: bool): bool = (quiet and not(isRunning(c))) implies and {
    c.stopAsked implies c.observed.stopped,
    not(reasonToHold(c)) implies everyMessageHasAnOutcome(c),
  }

  pure def stopIsFinal(c: Contract): bool = c.observed.stopped implies and {
    c.stopAsked, not(isRunning(c)), everyMessageHasAnOutcome(c),
  }

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    sequentialProcessing(c),
    atMostOneOutcome(c),
    onlySentMessages(c),
    sendOrderKept(c),
    localSendsAreAccepted(c),
    fireAndForget(c, quiet),
    holdObeyed(c),
    nothingWaitsForADriver(c, quiet),
    stopIsFinal(c),
  }
}

// The simplest system that keeps the contract: one list of messages that wait.
module mailbox_contract {
  import mailbox_rules.*

  pure val Senders = Set("a", "b")
  pure val MaxSends = 3

  var s: Contract
  var waiting: List[Message]
  // Sends that this system does not let return. Only a broken version holds one back.
  var heldBack: Set[Message]

  action init = all { s' = fresh, waiting' = List(), heldBack' = Set() }

  val canBegin = mayBegin(s) and waiting.length() > 0
  val canReturn = s.observed.sending.exclude(heldBack)
  val quiet = not(canBegin) and not(mayStop(s)) and canReturn == Set()

  action change(after: Contract, left: List[Message]): bool =
    all { s' = after, waiting' = left, heldBack' = heldBack }

  // What the system does by itself.
  action messageBegins = all { canBegin, change(begin(s, waiting.head()), waiting.tail()) }

  pure def stopWith(c: Contract, letters: List[Message]): Contract =
    stop(letters.foldl(c, (x, m) => toDeadLetters(x, m)))
  action actorStops = all { mayStop(s), change(stopWith(s, waiting), List()) }

  action arrive(c: Contract, message: Message): bool = {
    val taken = returnSend(accept(c, message), message)
    if (c.observed.stopped) change(toDeadLetters(taken, message), waiting)
    else change(taken, waiting.append(message))
  }
  action returnOf(message: Message): bool = all { message.in(canReturn), arrive(s, message) }
  action sendReturns = { nondet message = canReturn.oneOf() returnOf(message) }

  // What users do. `sendMessage` calls the send and lets it return in one step.
  val maySend = s.called.size() < MaxSends
  action callFrom(from: str): bool = all {
    s.observed.sending.forall(m => m.from != from), change(callSend(s, nextOf(s, from)), waiting),
  }
  action sendBegins = { nondet from = Senders.oneOf() all { maySend, callFrom(from) } }
  action sendFrom(from: str): bool = arrive(callSend(s, nextOf(s, from)), nextOf(s, from))
  action sendMessage = { nondet from = Senders.oneOf() all { maySend, sendFrom(from) } }

  action handlerReturns = all { isRunning(s), change(endHandler(s), waiting) }
  action handlerFails = all { isRunning(s), change(failActor(s), waiting) }

  // A decision about an actor that is already asked to stop changes nothing, and a parent that
  // failed itself does not decide before it is resumed.
  val undecided = s.failed and not(s.parentFailed) and not(s.stopAsked)
  action supervisorResumes = all { undecided, change(resume(s), waiting) }
  action supervisorRestarts = all { undecided, change(resume(s), waiting) }
  action supervisorStops = all { undecided, change(askStop(s), waiting) }

  action actorStopsItself = all { isRunning(s), not(s.stopAsked), change(askStop(s), waiting) }
  action parentStopsActor =
    all { not(s.parentFailed), not(s.stopAsked), change(askStop(s), waiting) }
  action parentFails =
    all { not(s.parentFailed), not(s.observed.stopped), change(failParent(s), waiting) }
  action parentResumes = all { s.parentFailed, change(resumeParent(s), waiting) }

  action step = any {
    messageBegins, actorStops, sendReturns,
    sendBegins, handlerReturns, handlerFails,
    supervisorResumes, supervisorRestarts, supervisorStops,
    actorStopsItself, parentStopsActor, parentFails, parentResumes,
  }

  // The part of `step` with one possible outcome. Users act only when the system has no step of its
  // own left, and a hold never arrives at an actor at rest, where one more message may or may not
  // begin. A parent that is deciding a failure does nothing else meanwhile, so a handler does not fail
  // once a stop has been asked for: the failure would ask for a decision that nobody waits for
  // (actor/dungeon/FaultHandling.scala:215-234, dispatch/Mailbox.scala:290).
  action settledStep = any {
    messageBegins,
    actorStops,
    all {
      not(canBegin), not(mayStop(s)),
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

  val invariant = contractHolds(s, quiet)

  // Broken versions. None is part of `step`; each run below names what catches it. Like users in
  // `settledStep`, they do not act while a stop is under way.
  // A send that returns only when the receiver is ready to handle messages.
  action holdBack(from: str): bool = {
    val message = nextOf(s, from)
    all { s' = callSend(s, message), waiting' = waiting, heldBack' = heldBack.union(Set(message)) }
  }

  action sendBugWaitsForHandler = {
    nondet from = Senders.oneOf()
    all { isRunning(s), holdBack(from) }
  }

  action sendBugWaitsForSupervisor = {
    nondet from = Senders.oneOf()
    all { s.failed, not(s.stopAsked), holdBack(from) }
  }

  action sendBugToTheStoppedIsSilent = {
    nondet from = Senders.oneOf()
    val message = nextOf(s, from)
    all {
      s.observed.stopped, maySend,
      change(returnSend(accept(callSend(s, message), message), message), waiting),
    }
  }

  // The mailbox takes a second message, which nobody has sent.
  action sendBugAddsAMessage = {
    nondet from = Senders.oneOf()
    val message = nextOf(s, from)
    val added = { from: from, nth: MaxSends }
    all {
      maySend, not(canBegin), not(mayStop(s)), not(s.observed.stopped),
      change(
        returnSend(accept(accept(callSend(s, message), message), added), message),
        waiting.append(message).append(added),
      ),
    }
  }

  action beginBugSecondHandler =
    all { isRunning(s), waiting.length() > 0, change(begin(s, waiting.head()), waiting.tail()) }

  action beginBugNewestFirst = all {
    canBegin,
    val last = waiting.length() - 1
    change(begin(s, waiting[last]), waiting.slice(0, last)),
  }

  action beginBugOtherSenderFirst = all {
    canBegin,
    val others = waiting.select(m => m.from != waiting.head().from)
    all {
      others.length() > 0,
      change(begin(s, others.head()), waiting.select(m => m != others.head())),
    },
  }

  action beginBugIgnoresHold =
    all { not(isRunning(s)), waiting.length() > 0, change(begin(s, waiting.head()), waiting.tail()) }

  action failBugAllowsOneMore = all {
    isRunning(s),
    change({ ...endHandler({ ...s, failed: true }), allowance: UpTo(begun(s) + 1) }, waiting),
  }

  action restartBugHandsOverAgain = all {
    undecided, change(resume(s), List(s.observed.handled[begun(s) - 1]).concat(waiting)),
  }

  action restartBugEmptiesMailbox = all { undecided, change(resume(s), List()) }

  action resumeBugStaysAsleep = all { undecided, change({ ...s, failed: false }, waiting) }

  action parentResumesBugEndsBothReasons = all {
    s.parentFailed, not(mayStop(s)),
    change({ ...s, parentFailed: false, allowance: NoLimit }, waiting),
  }

  action stopBugDropsWaiting = all { mayStop(s), change(stop(s), List()) }

  action stopBugReversesLetters = all {
    mayStop(s), waiting.length() > 1,
    change(stopWith(s, waiting.foldl(List(), (l, m) => List(m).concat(l))), List()),
  }

  action stopBugDuringHandler =
    all { isRunning(s), s.stopAsked, change(stopWith(s, waiting), List()) }

  pure def a(n: int): Message = { from: "a", nth: n }
  pure def b(n: int): Message = { from: "b", nth: n }

  run handledInTheOrderOfTheSendsTest =
    init.then(sendFrom("a")).then(sendFrom("b")).then(sendFrom("a"))
      .then(messageBegins).then(handlerReturns)
      .then(messageBegins).then(handlerReturns)
      .then(messageBegins).then(handlerReturns)
      .expect(invariant and quiet and s.observed.handled == List(a(0), b(0), a(1)))

  run suspendedUntilResumedTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .expect(invariant and quiet and s.observed.handled == List(a(0)))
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
      .expect(not(canBegin))
      .then(actorStops)
      .expect(invariant and s.observed.deadLetters == List(a(1), b(0)))

  run actorStopsItselfTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(actorStopsItself)
      .then(handlerReturns).then(actorStops)
      .expect(invariant and s.observed.handled == List(a(0)) and s.observed.deadLetters == List(a(1)))

  run stopAtRestMayLetOneMoreBeginTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(parentStopsActor)
      .then(messageBegins).then(handlerReturns)
      .expect(not(canBegin))
      .then(actorStops)
      .expect(invariant and s.observed.handled == List(a(0)) and s.observed.deadLetters == List(a(1)))

  run stopAtRestMayTakeEffectAtOnceTest =
    init.then(sendFrom("a")).then(parentStopsActor).then(actorStops)
      .expect(invariant and s.observed.handled == List() and s.observed.deadLetters == List(a(0)))

  run bothReasonsHaveToEndTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a"))
      .then(parentFails).then(handlerFails).then(parentResumes)
      .expect(invariant and quiet and s.observed.handled == List(a(0)))
      .then(supervisorResumes).then(messageBegins)
      .expect(invariant and s.observed.handled == List(a(0), a(1)))

  run sendReturnsInEveryStateTest =
    init.then(sendFrom("a")).expect(fireAndForget(s, quiet))
      .then(messageBegins).then(sendFrom("a")).expect(isRunning(s) and fireAndForget(s, quiet))
      .then(handlerFails).then(sendFrom("a")).expect(s.failed and fireAndForget(s, quiet))
      .then(supervisorStops).then(sendFrom("a")).expect(s.stopAsked and fireAndForget(s, quiet))
      .then(actorStops).then(sendFrom("a"))
      .expect(invariant and s.observed.deadLetters == List(a(1), a(2), a(3), a(4)))

  // The same with a send whose call and return are two steps.
  run sendUnderWayReturnsInEveryStateTest =
    init.then(sendFrom("a")).then(messageBegins).then(callFrom("b"))
      .expect(invariant and not(quiet) and s.observed.sending == Set(b(0)))
      .then(returnOf(b(0))).expect(invariant and quiet and isRunning(s))
      .then(handlerFails).then(callFrom("b")).then(returnOf(b(1)))
      .expect(invariant and quiet and s.failed)

  run sendMayOverlapTheStopTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(callFrom("b"))
      .then(parentStopsActor).expect(s.overlapping == Set())
      .then(handlerReturns).expect(s.overlapping == Set(b(0)))
      .then(actorStops).then(returnOf(b(0)))
      .expect(invariant and s.observed.deadLetters == List(a(1), b(0)))

  run sendBugWaitsForHandlerTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendBugWaitsForHandler)
      .expect(sequentialProcessing(s) and not(fireAndForget(s, quiet)))

  run sendBugWaitsForSupervisorTest =
    init.then(sendFrom("a")).then(messageBegins).then(handlerFails).then(sendBugWaitsForSupervisor)
      .expect(sequentialProcessing(s) and not(fireAndForget(s, quiet)))

  run beginBugSecondHandlerTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(beginBugSecondHandler)
      .expect(not(oneAtATime(s)) and not(sequentialProcessing(s)))

  run beginBugNewestFirstTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(beginBugNewestFirst).then(handlerReturns)
      .then(messageBegins)
      .expect(oneAtATime(s) and not(sequentialProcessing(s)))

  run beginBugOtherSenderFirstTest =
    init.then(sendFrom("a")).then(sendFrom("b")).then(beginBugOtherSenderFirst)
      .expect(sequentialProcessing(s) and not(sendOrderKept(s)))

  run sendBugAddsAMessageTest =
    init.then(sendBugAddsAMessage).then(messageBegins).then(handlerReturns).expect(invariant)
      .then(messageBegins)
      .expect(sequentialProcessing(s) and atMostOneOutcome(s) and sendOrderKept(s) and not(onlySentMessages(s)))

  run beginBugIgnoresFailureTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(handlerFails)
      .then(beginBugIgnoresHold)
      .expect(not(holdObeyed(s)))

  run beginBugIgnoresStopTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(messageBegins).then(parentStopsActor)
      .then(handlerReturns).then(beginBugIgnoresHold)
      .expect(not(holdObeyed(s)))

  // A hold at rest allows one more message, not two.
  run beginBugTwoAfterAHoldAtRestTest =
    init.then(sendFrom("a")).then(sendFrom("a")).then(parentStopsActor)
      .then(messageBegins).then(handlerReturns).expect(invariant)
      .then(beginBugIgnoresHold)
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
      .expect(not(senderOrderKept(s)))

  run restartBugGivesTwoOutcomesTest =
    init.then(sendFrom("a")).then(messageBegins).then(handlerFails)
      .then(restartBugHandsOverAgain).then(messageBegins)
      .expect(not(atMostOneOutcome(s)))

  // The replay cannot see when a message is accepted, so this has no action of its own.
  run sendBugReturnsUnacceptedTest =
    init.then(callFrom("a")).then(change(returnSend(s, a(0)), waiting))
      .expect(not(localSendsAreAccepted(s)))

  run restartBugEmptiesMailboxTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(restartBugEmptiesMailbox)
      .expect(not(nothingWaitsForADriver(s, quiet)))

  run resumeBugStaysAsleepTest =
    init.then(sendFrom("a")).then(messageBegins).then(sendFrom("a")).then(handlerFails)
      .then(resumeBugStaysAsleep)
      .expect(not(nothingWaitsForADriver(s, quiet)))

  run stopBugDropsWaitingTest =
    init.then(sendFrom("a")).then(parentStopsActor).then(stopBugDropsWaiting)
      .expect(not(stopIsFinal(s)))

  run stopBugReversesLettersTest =
    init.then(sendFrom("a")).then(sendFrom("b")).then(parentStopsActor).then(stopBugReversesLetters)
      .expect(sequentialProcessing(s) and stopIsFinal(s) and not(sendOrderKept(s)))

  run sendBugToTheStoppedIsSilentTest =
    init.then(parentStopsActor).then(actorStops).then(sendBugToTheStoppedIsSilent)
      .expect(not(stopIsFinal(s)))

  run stopBugDuringHandlerTest =
    init.then(sendFrom("a")).then(messageBegins).then(parentStopsActor).then(stopBugDuringHandler)
      .expect(not(stopIsFinal(s)))
}
