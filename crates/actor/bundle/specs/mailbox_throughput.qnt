// spec-kind: interface

// How many messages one actor handles before another actor on the same thread gets its turn.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Paths without a directory are below
// actor/src/main/scala/org/apache/pekko/dispatch/.
//
// What another model imports: the module `mailbox_throughput_rules`, used like `mailbox_rules` of
// mailbox_contract.qnt. Carry `var s: Contract`, which starts as `start(..)`, tell it what happens, and
// check `contractHolds(s, quiet)`. A model of a thread pool with one thread checks
// `neverPassedOverMoreThanATurn(s)` as well.
//
// With every executor:
//
// - `turnEndsInTime`. The setting `throughput` is "the maximum number of messages to be processed per
//   actor before the thread jumps to the next actor":
//   docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala:79-82, shown by
//   docs/src/main/paradox/typed/dispatchers.md:121, and actor/src/main/resources/reference.conf:620-622.
//   `Mailbox.scala:277-294` counts the messages of a turn;
// - `nobodyIsForgotten`. An actor that still has messages at the end of its turn asks for a new one:
//   Mailbox.scala:262-272. This says that its turn stays asked for, not when it comes.
//
// With one thread of a thread-pool executor also:
//
// - `neverPassedOverMoreThanATurn`. The actors get the thread in the order in which they asked,
//   because its tasks wait in one LinkedBlockingQueue by default: ThreadPoolBuilder.scala:59 and 131,
//   actor/src/main/resources/reference.conf:574-578.
//
// With a fork-join pool Pekko intends that no actor starves, but does not reach it everywhere. An
// actor that goes on submits to the local queue of its worker, and so it can pass an actor that was
// woken from outside. The test for this,
// actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:64-86 ("not
// starve tasks arriving from external dispatchers under high internal traffic"), is pending on JDK 17
// and later (lines 65-67). The FIFO of `task-peeking-mode` (reference.conf:488-490) orders one local
// queue only. `turnBeginsOutOfOrder` stands for such an executor.
//
// In the model two actors share one thread, because only then can a user see the limit. With a free
// thread for each actor it has no visible effect. Pekko promises a maximum. An actor may give the
// thread up earlier, for example at the deadline of `throughput-deadline-time`
// (reference.conf:624-625), and `turnEnds` allows it.
//
// Changed on purpose: nothing. The order and the fate of the messages of one actor are stated in
// mailbox_contract.qnt, so this model only counts them.
//
// The replay is crates/actor/bundle/tests/mailbox_contract/shared_thread.rs. It runs `settledStep` on
// systems with a dispatcher of one thread, from a thread pool, that nothing else drives. A fork-join
// pool is not replayed, because the order of its turns is open; fork_join_pool_starvation_spec.rs
// checks that fraktor's pool starves nobody. A system without a pool is not replayed: there the caller
// drives the actors.

// The contract as pure functions. This is the module to import.
module mailbox_throughput_rules {
  type Contract = {
    // What can be seen from outside: the actors in the order in which they began to handle a message.
    observed: List[str],
    // What users have set up and done: the setting, and the messages that wait for each actor.
    throughput: int,
    waiting: str -> int,
    // Actors whose handler runs.
    running: Set[str],
    // What the rules remember: the messages an actor began in its latest turn, and those the others
    // began while it had a message waiting.
    inTurn: str -> int,
    passedOver: str -> int,
  }

  pure def start(actors: Set[str], throughput: int): Contract = {
    observed: List(), throughput: throughput, waiting: actors.mapBy(_ => 0), running: Set(),
    inTurn: actors.mapBy(_ => 0), passedOver: actors.mapBy(_ => 0),
  }

  pure def waits(c: Contract, actor: str): bool = c.waiting.get(actor) > 0

  // What users do.
  pure def tell(c: Contract, actor: str): Contract =
    { ...c, waiting: c.waiting.setBy(actor, n => n + 1) }
  pure def endHandler(c: Contract, actor: str): Contract =
    { ...c, running: c.running.exclude(Set(actor)) }

  // What the system shows. A turn begins when the actor gets a thread that it had to ask for.
  pure def beginTurn(c: Contract, actor: str): Contract = { ...c, inTurn: c.inTurn.set(actor, 0) }

  pure def begin(c: Contract, actor: str): Contract = {
    ...c, observed: c.observed.append(actor), running: c.running.union(Set(actor)),
    waiting: c.waiting.setBy(actor, n => n - 1),
    inTurn: c.inTurn.setBy(actor, n => n + 1),
    passedOver: c.passedOver.keys().mapBy(x =>
      if (x != actor and waits(c, x)) c.passedOver.get(x) + 1 else 0),
  }

  // The promises.
  pure def turnEndsInTime(c: Contract): bool = c.inTurn.keys().forall(x => c.inTurn.get(x) <= c.throughput)

  // `quiet` says that the system has no step left, whatever users have still to do.
  pure def nobodyIsForgotten(c: Contract, quiet: bool): bool =
    (quiet and c.running == Set()) implies c.waiting.keys().forall(x => not(waits(c, x)))

  pure def contractHolds(c: Contract, quiet: bool): bool = turnEndsInTime(c) and nobodyIsForgotten(c, quiet)

  // Only for two actors on one thread of a thread pool.
  pure def neverPassedOverMoreThanATurn(c: Contract): bool =
    c.passedOver.keys().forall(x => c.passedOver.get(x) <= c.throughput)
}

// The simplest system that keeps the contract: two actors on one thread.
module mailbox_throughput {
  import mailbox_throughput_rules.*

  pure val Actors = Set("a", "b")
  pure val Nobody = "nobody"
  pure val Throughput = 2
  pure val MaxSends = 6

  type Thread = {
    // The actor that has the thread, or Nobody.
    turn: str,
    // Messages that its turn still allows.
    left: int,
    // Actors that wait for the thread, in the order in which they asked.
    line: List[str],
  }

  var s: Contract
  var thread: Thread
  var sends: int

  val isRunning = s.running != Set()
  def hasMessage(actor: str): bool = Actors.exists(x => x == actor and waits(s, x))

  // Steps the system takes by itself. A turn handles at least one message (Mailbox.scala:277-287).
  val canBeginTurn = thread.turn == Nobody and thread.line.length() > 0
  val canBeginMessage = not(isRunning) and thread.left > 0 and hasMessage(thread.turn)
  val canEndTurn = thread.turn != Nobody and not(isRunning) and thread.left < Throughput
  val quiet = not(canBeginTurn) and not(canBeginMessage) and not(canEndTurn)

  action init = all {
    s' = start(Actors, Throughput), thread' = { turn: Nobody, left: 0, line: List() }, sends' = 0,
  }

  action change(after: Contract, next_: Thread): bool = all { s' = after, thread' = next_, sends' = sends }

  // What the system does by itself. With messages left in the turn, `turnEnds` is an early end.
  action turnOf(actor: str): bool = change(
    beginTurn(s, actor),
    { turn: actor, left: Throughput, line: thread.line.select(x => x != actor) },
  )
  action turnBegins = all { canBeginTurn, turnOf(thread.line.head()) }
  action messageBegins = all {
    canBeginMessage, change(begin(s, thread.turn), { ...thread, left: thread.left - 1 }),
  }
  action turnEnds = all {
    canEndTurn,
    change(s, {
      turn: Nobody, left: 0,
      line: if (hasMessage(thread.turn)) thread.line.append(thread.turn) else thread.line,
    }),
  }

  // What users do.
  action sendTo(actor: str): bool = all {
    s' = tell(s, actor), sends' = sends + 1,
    thread' = if (waits(s, actor) or thread.turn == actor) thread
      else { ...thread, line: thread.line.append(actor) },
  }
  action sendMessage = { nondet receiver = Actors.oneOf() all { sends < MaxSends, sendTo(receiver) } }
  action handlerReturns = all { isRunning, change(endHandler(s, thread.turn), thread) }

  action step = any { sendMessage, handlerReturns, turnBegins, messageBegins, turnEnds }

  // An executor that promises no order between the actors that wait for a thread.
  action turnBeginsOutOfOrder = {
    nondet actor = Actors.oneOf()
    all { canBeginTurn, thread.line.indices().exists(i => thread.line[i] == actor), turnOf(actor) }
  }
  action anyExecutorStep = any { step, turnBeginsOutOfOrder }

  // The part of `step` with one possible outcome. No turn ends early, and nobody sends to actors at
  // rest after the first message, because a message can then still join the turn that just ends.
  action settledStep = any {
    turnBegins,
    messageBegins,
    all { not(canBeginMessage), turnEnds },
    all { quiet, handlerReturns },
    all { quiet, isRunning or sends == 0, sendMessage },
  }

  // `everyExecutor` holds for `anyExecutorStep` too.
  val everyExecutor = contractHolds(s, quiet)
  val inTheOrderOfTheRequests = neverPassedOverMoreThanATurn(s)
  val invariant = everyExecutor and inTheOrderOfTheRequests

  // Broken versions, not part of `step`.
  // The turn goes on after its last message, while the other actor waits.
  action turnBugHasNoLimit = all {
    canEndTurn, thread.left == 0, thread.line != List(), hasMessage(thread.turn),
    change(begin(s, thread.turn), thread),
  }

  action turnBugForgetsActor = all { canEndTurn, change(s, { ...thread, turn: Nobody, left: 0 }) }

  run otherActorGetsItsTurnTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins)
      .then(sendTo("a")).then(sendTo("a")).then(sendTo("b"))
      .then(handlerReturns).then(messageBegins).then(handlerReturns).then(turnEnds)
      .then(turnBegins).then(messageBegins).then(handlerReturns).then(turnEnds)
      .then(turnBegins).then(messageBegins)
      .expect(invariant and s.observed == List("a", "a", "b", "a"))

  run aloneActorGoesOnTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins)
      .then(sendTo("a")).then(sendTo("a"))
      .then(handlerReturns).then(messageBegins).then(handlerReturns).then(turnEnds)
      .then(turnBegins).then(messageBegins)
      .expect(invariant and s.observed == List("a", "a", "a"))

  run turnMayEndEarlyTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins)
      .then(sendTo("a")).then(sendTo("b"))
      .then(handlerReturns).then(turnEnds).then(turnBegins).then(messageBegins)
      .expect(invariant and s.observed == List("a", "b"))

  run turnBugHasNoLimitTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins)
      .then(sendTo("a")).then(sendTo("a")).then(sendTo("a")).then(sendTo("b"))
      .then(handlerReturns).then(messageBegins).expect(invariant)
      .then(handlerReturns).then(turnBugHasNoLimit)
      .expect(not(turnEndsInTime(s)) and neverPassedOverMoreThanATurn(s))
      .then(handlerReturns).then(turnBugHasNoLimit)
      .expect(not(neverPassedOverMoreThanATurn(s)))

  // Without an order of the turns, one actor can pass the other again and again.
  run otherActorMayWaitLongerTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins)
      .then(sendTo("a")).then(sendTo("a")).then(sendTo("b"))
      .then(handlerReturns).then(messageBegins).then(handlerReturns).then(turnEnds)
      .then(all { canBeginTurn, turnOf("a") }).then(messageBegins)
      .expect(everyExecutor and s.observed == List("a", "a", "a") and s.passedOver.get("b") == 2)
      .then(sendTo("a")).then(handlerReturns).then(messageBegins)
      .expect(everyExecutor and not(neverPassedOverMoreThanATurn(s)))

  run turnBugForgetsActorTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins).then(sendTo("a"))
      .then(handlerReturns).then(turnBugForgetsActor)
      .expect(not(nobodyIsForgotten(s, quiet)))
}
