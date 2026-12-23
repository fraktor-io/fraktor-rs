// spec-kind: interface

// How many messages one actor handles before another actor on the same thread gets its turn.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//
// - the setting `throughput` is "the maximum number of messages to be processed per actor before
//   the thread jumps to the next actor":
//   docs/src/test/scala/docs/dispatcher/DispatcherDocSpec.scala:79-82, shown by
//   docs/src/main/paradox/typed/dispatchers.md:121, and actor/src/main/resources/reference.conf:620-622;
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-294 counts the messages of a
//   turn and then asks for a new turn;
// - with the thread-pool executor, the actors that wait for a thread get it in the order in which they
//   asked: its tasks wait in one LinkedBlockingQueue by default
//   (actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:59 and 131).
//
// The model is about that executor. Pekko does not promise the same with a fork-join pool: an actor
// that goes on submits to the local queue of its worker, and so it can pass an actor that was woken
// from outside again and again (ForkJoinPoolStarvationSpec.scala says "they can starve external
// submissions"). The FIFO of `task-peeking-mode` (reference.conf:488-490) orders one such queue only.
//
// Two actors share one thread, because only then can a user see the limit. With a free thread for
// each actor the limit has no visible effect.
//
// Pekko promises a maximum. An actor may give the thread up earlier, for example at the deadline of
// `throughput-deadline-time` (reference.conf:624-625), and `turnEnds` allows it.
//
// Changed on purpose: nothing. The order and the fate of the messages of one actor are stated in
// mailbox_contract.qnt, so this model only counts them.
//
// The replay is crates/actor/bundle/tests/mailbox_contract/shared_thread.rs. It runs `settledStep` on
// systems with a dispatcher of one thread, from a thread pool, that nothing else drives. A fork-join
// pool is not replayed, for the reason above; fork_join_pool_starvation_spec.rs checks that fraktor's
// pool starves nobody. A system without a pool is not replayed: there the caller drives the actors.
module mailbox_throughput {
  type State = {
    waiting: str -> int,
    // The actor that has the thread, or Nobody.
    turn: str,
    // Messages that its turn still allows.
    left: int,
    // The handler of that actor runs now.
    running: bool,
    // Actors that wait for the thread, in the order in which they asked.
    line: List[str],
    // Messages the other actor began while this one had a message waiting.
    passedOver: str -> int,
    // The actors in the order in which they began to handle a message.
    observed: List[str],
  }

  pure val Actors = Set("a", "b")
  pure val Nobody = "nobody"
  pure val Throughput = 2
  pure val MaxSends = 6

  var s: State
  var sends: int

  pure def other(actor: str): str = if (actor == "a") "b" else "a"

  pure val fresh: State = {
    waiting: Actors.mapBy(_ => 0), turn: Nobody, left: 0, running: false, line: List(),
    passedOver: Actors.mapBy(_ => 0), observed: List(),
  }

  pure def waits(st: State, actor: str): bool = Actors.exists(x => x == actor and st.waiting.get(x) > 0)

  pure def tell(st: State, actor: str): State = {
    ...st,
    waiting: st.waiting.setBy(actor, n => n + 1),
    line: if (waits(st, actor) or st.turn == actor) st.line else st.line.append(actor),
  }

  // Steps the system takes by itself.
  pure def canBeginTurn(st: State): bool = st.turn == Nobody and st.line.length() > 0
  pure def canBeginMessage(st: State): bool = not(st.running) and st.left > 0 and waits(st, st.turn)
  // A turn handles at least one message (Mailbox.scala:278 and 283-287).
  pure def canEndTurn(st: State): bool =
    st.turn != Nobody and not(st.running) and st.left < Throughput
  pure def settled(st: State): bool =
    not(canBeginTurn(st)) and not(canBeginMessage(st)) and not(canEndTurn(st))

  pure def beginTurn(st: State): State =
    { ...st, turn: st.line.head(), left: Throughput, line: st.line.tail() }

  pure def beginMessage(st: State): State = {
    ...st,
    waiting: st.waiting.setBy(st.turn, n => n - 1),
    running: true,
    left: st.left - 1,
    passedOver: Actors.mapBy(x =>
      if (x == st.turn) 0
      else if (st.waiting.get(x) > 0) st.passedOver.get(x) + 1
      else 0),
    observed: st.observed.append(st.turn),
  }

  pure def endTurn(st: State): State = {
    ...st, turn: Nobody, left: 0,
    line: if (waits(st, st.turn)) st.line.append(st.turn) else st.line,
  }

  action init = all { s' = fresh, sends' = 0 }

  action sendMessage = {
    nondet receiver = Actors.oneOf()
    all { sends < MaxSends, s' = tell(s, receiver), sends' = sends + 1 }
  }

  action handlerReturns = all { s.running, s' = { ...s, running: false }, sends' = sends }

  action turnBegins = all { canBeginTurn(s), s' = beginTurn(s), sends' = sends }
  action messageBegins = all { canBeginMessage(s), s' = beginMessage(s), sends' = sends }
  // With messages left in the turn this is an early end.
  action turnEnds = all { canEndTurn(s), s' = endTurn(s), sends' = sends }

  action step = any { sendMessage, handlerReturns, turnBegins, messageBegins, turnEnds }

  // The part of `step` with one possible outcome. No turn ends early, and nobody sends to actors at
  // rest after the first message, because a message can then still join the turn that just ends.
  action settledStep = any {
    turnBegins,
    messageBegins,
    all { not(canBeginMessage(s)), turnEnds },
    all { settled(s), handlerReturns },
    all { settled(s), s.running or sends == 0, sendMessage },
  }

  val neverPassedOverMoreThanATurn = Actors.forall(x => s.passedOver.get(x) <= Throughput)

  // When the system has no step of its own left and no handler runs, no message waits.
  val nobodyIsForgotten =
    (settled(s) and not(s.running)) implies Actors.forall(x => s.waiting.get(x) == 0)

  val invariant = neverPassedOverMoreThanATurn and nobodyIsForgotten

  // Broken versions, not part of `step`.
  action turnBugHasNoLimit = all {
    canEndTurn(s), waits(s, s.turn), s' = beginMessage(s), sends' = sends,
  }

  action turnBugForgetsActor = all {
    canEndTurn(s), s' = { ...endTurn(s), line: s.line }, sends' = sends,
  }

  action sendTo(actor: str): bool = all { s' = tell(s, actor), sends' = sends + 1 }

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
      .then(handlerReturns).then(turnBugHasNoLimit)
      .then(handlerReturns).then(turnBugHasNoLimit)
      .expect(neverPassedOverMoreThanATurn)
      .then(handlerReturns).then(turnBugHasNoLimit)
      .expect(not(neverPassedOverMoreThanATurn))

  run turnBugForgetsActorTest =
    init.then(sendTo("a")).then(turnBegins).then(messageBegins).then(sendTo("a"))
      .then(handlerReturns).then(turnBugForgetsActor)
      .expect(not(nobodyIsForgotten))
}
