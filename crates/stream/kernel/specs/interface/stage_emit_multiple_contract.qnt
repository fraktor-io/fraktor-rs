// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a stage with one outlet and its receiver see of `emitMultiple(out, elems, andThen)`, for an iterator and
// for a spliterator.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1224, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1376
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:111-135, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:207-217
// Differences: none.
//
// Every step runs until the graph rests. A call of the stage gets the next number, and its elements carry it.
// An `andThen` emits at most one element, so the emissions that wait are a plain queue. What several elements
// of one `andThen` do to that queue is in `stage_emit_callback_contract.qnt`.
module stage_emit_multiple_contract {
  // fraktor-added: bound of the calls in one run of the model.
  pure val MAX_CALLS = 3

  // `EmittingSpliterator` has no `hasNext`, so it learns of the end only when it is pulled again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1382
  type Emitting = OfIterator | OfSpliterator | OfCompletion

  // What `andThen` does. An element that an `andThen` emits has none itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:118-132
  type Then = Absent | Counts | EmitsOne

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  type Outlet = Open | Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1278-1281
  type Entry = { emitting: Emitting, number: int, left: int, andThen: Then }

  // fraktor-added: what a replay compares: the elements that the receiver has got, the last of them, and how
  // many `andThen` have run.
  type Seen = { got: int, last: int, called: int, outlet: Outlet }

  // fraktor-added: one record. `made` is the last number, `calls` counts the `emitMultiple`, `asks` the pulls,
  // and `emptyEnd` says that this step ended a spliterator and that nothing emitted since.
  type State = {
    seen: Seen, demand: bool, queue: List[Entry],
    made: int, calls: int, asks: int, completing: bool, emptyEnd: bool, pushed: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | EmitAll({ count: int, andThen: Then })
    | EmitSplit({ count: int, andThen: Then })
    | Complete
    | Ask
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1278-1281
  pure val initial: State = {
    seen: { got: 0, last: 0, called: 0, outlet: Open }, demand: false, queue: List(),
    made: 0, calls: 0, asks: 0, completing: false, emptyEnd: false, pushed: false,
  }

  // The state once `andThen` has run, with `queue` behind it. Its element takes a demand that is left, or
  // waits at the end. A completion lets everything pass that waits behind it, and otherwise completes at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1329
  pure def followedUp(
    s: State, calls: int, asks: int, pushed: bool, number: int, made: int, demand: bool, queue: List[Entry],
    andThen: Then, ended: Emitting,
  ): State = {
    val emits = andThen == EmitsOne
    val got = s.seen.got + (if (pushed) 1 else 0) + (if (emits and demand) 1 else 0)
    val single = { emitting: OfIterator, number: made + 1, left: 1, andThen: Absent }
    val waiting = if (emits and not(demand)) queue.append(single) else queue
    val completionIsNext = waiting.length() > 0 and waiting[0].emitting == OfCompletion
    val completes = completionIsNext and waiting.length() == 1
    {
      seen: {
        got: got,
        last: if (emits and demand) made + 1 else if (pushed) number else s.seen.last,
        called: s.seen.called + (if (andThen == Absent) 0 else 1),
        outlet: if (completes) Completed else s.seen.outlet,
      },
      demand: demand and not(emits) and not(completes),
      queue: if (completes) List() else if (completionIsNext) waiting.tail().append(waiting[0]) else waiting,
      made: made + (if (emits) 1 else 0), calls: calls, asks: asks, completing: s.completing,
      emptyEnd: ended == OfSpliterator and not(emits), pushed: got > s.seen.got,
    }
  }

  // The state once a call or a pull has pushed at most one element, without an `andThen`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1224
  pure def emitted(
    s: State, calls: int, asks: int, pushed: bool, number: int, made: int, demand: bool, queue: List[Entry],
  ): State = {
    seen: {
      got: s.seen.got + (if (pushed) 1 else 0), last: if (pushed) number else s.seen.last,
      called: s.seen.called, outlet: s.seen.outlet,
    },
    demand: demand, queue: queue,
    made: made, calls: calls, asks: asks, completing: s.completing, emptyEnd: false, pushed: pushed,
  }

  // Without an element `andThen` runs at once, whether there is a demand or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1202
  pure def afterEmitAll(s: State, count: int, andThen: Then): State = {
    val number = s.made + 1
    val sent = if (s.demand and count > 0) 1 else 0
    val rest = { emitting: OfIterator, number: number, left: count - sent, andThen: andThen }
    if (count == sent)
      followedUp(
        s, s.calls + 1, s.asks, sent == 1, number, number, s.demand and sent == 0, s.queue, andThen, OfIterator,
      )
    else emitted(s, s.calls + 1, s.asks, sent == 1, number, number, false, s.queue.append(rest))
  }

  // Only a demand shows whether there is an element. After a push the rest waits, also if nothing is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1213-1224
  pure def afterEmitSplit(s: State, count: int, andThen: Then): State = {
    val number = s.made + 1
    val sent = if (s.demand and count > 0) 1 else 0
    val rest = { emitting: OfSpliterator, number: number, left: count - sent, andThen: andThen }
    if (s.demand and count == 0)
      followedUp(s, s.calls + 1, s.asks, false, number, number, true, s.queue, andThen, OfSpliterator)
    else emitted(s, s.calls + 1, s.asks, sent == 1, number, number, false, s.queue.append(rest))
  }

  // The pull that finds the end of a spliterator pushes nothing. The next emission only takes its place, and
  // the demand stays for what the stage emits next.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1376
  pure def afterAsk(s: State): State =
    if (s.queue.length() == 0) emitted(s, s.calls, s.asks + 1, false, 0, s.made, true, s.queue)
    else {
      val first = s.queue[0]
      val rest = { emitting: first.emitting, number: first.number, left: first.left - 1, andThen: first.andThen }
      if (first.left == 0)
        followedUp(
          s, s.calls, s.asks + 1, false, first.number, s.made, true, s.queue.tail(), first.andThen, OfSpliterator,
        )
      else if (first.left == 1 and first.emitting == OfIterator)
        followedUp(s, s.calls, s.asks + 1, true, first.number, s.made, false, s.queue.tail(), first.andThen, OfIterator)
      else emitted(s, s.calls, s.asks + 1, true, first.number, s.made, false, List(rest).concat(s.queue.tail()))
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:207-217
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1202
  action emitAll(count: int, andThen: Then): bool = all {
    state.calls < MAX_CALLS, not(state.completing),
    state' = afterEmitAll(state, count, andThen),
    lastAction' = EmitAll({ count: count, andThen: andThen }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1213-1224
  action emitSplit(count: int, andThen: Then): bool = all {
    state.calls < MAX_CALLS, not(state.completing),
    state' = afterEmitSplit(state, count, andThen),
    lastAction' = EmitSplit({ count: count, andThen: andThen }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  action complete: bool = all {
    not(state.completing),
    state' = {
      seen: {
        got: state.seen.got, last: state.seen.last, called: state.seen.called,
        outlet: if (state.queue.length() == 0) Completed else Open,
      },
      demand: state.demand and state.queue.length() > 0,
      queue:
        if (state.queue.length() == 0) List()
        else state.queue.append({ emitting: OfCompletion, number: 0, left: 0, andThen: Absent }),
      made: state.made, calls: state.calls, asks: state.asks, completing: true, emptyEnd: false, pushed: false,
    },
    lastAction' = Complete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1376
  action ask: bool = all {
    state.seen.outlet == Open, not(state.demand),
    state' = afterAsk(state),
    lastAction' = Ask,
  }

  // fraktor-added: terminal stutter once the stage has completed the outlet, so that Apalache reports no
  // deadlock there.
  action idle: bool = all { state.completing, state' = state, lastAction' = Idle }

  // fraktor-added: one of the calls of the stage, or a pull of the receiver.
  action step: bool = {
    nondet count = 0.to(2).oneOf()
    nondet andThen = Set(Counts, EmitsOne).oneOf()
    any { emitAll(count, andThen), emitSplit(count, andThen), complete, ask, idle }
  }

  // An emission of an iterator is there for an element, and only that of a spliterator may have none left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1202
  val anIteratorWaitsWithAnElement: bool =
    state.queue.select(e => e.emitting == OfIterator and e.left == 0).length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1213-1224
  val everyAndThenRunsOrWaits: bool =
    state.calls == state.seen.called + state.queue.select(e => e.andThen != Absent).length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1363-1376
  val everyPullPushesOrWaits: bool =
    state.seen.outlet == Open implies state.asks == state.seen.got + (if (state.demand) 1 else 0)

  // The end of a spliterator pushes nothing by itself, neither its last element nor one of the next emission.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1363-1376
  val theEndOfASpliteratorPushesNothing: bool = not(state.emptyEnd and state.pushed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1301-1306
  val aCompletionWaitsOnlyBehindAnEmission: bool =
    state.queue.length() > 0 implies state.queue[0].emitting != OfCompletion

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1376
  val invariant: bool = and {
    anIteratorWaitsWithAnElement,
    everyAndThenRunsOrWaits,
    everyPullPushesOrWaits,
    theEndOfASpliteratorPushesNothing,
    aCompletionWaitsOnlyBehindAnEmission,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:207-211
  run andThenRunsAfterNoElementTest = init
    .then(ask).then(emitAll(0, EmitsOne))
    .expect(state.seen.got == 1 and state.seen.called == 1 and not(state.demand) and invariant)
    .then(emitAll(0, Counts)).expect(state.seen.called == 2 and state.queue.length() == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:213-217
  run aSpliteratorEndsAtThePullBehindItTest = init
    .then(ask).then(emitSplit(2, EmitsOne)).expect(state.seen.got == 1 and invariant)
    .then(ask).expect(state.seen.got == 2 and state.seen.called == 0 and invariant)
    .then(ask).expect(state.seen.got == 3 and state.seen.last == 2 and state.seen.called == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1202
  run anIteratorEndsWithItsLastElementTest = init
    .then(ask).then(emitAll(2, Counts)).expect(state.seen.got == 1 and state.seen.called == 0 and invariant)
    .then(ask).expect(state.seen.got == 2 and state.seen.called == 1 and invariant)
    .then(emitAll(1, EmitsOne)).then(ask).expect(state.seen.last == 2 and state.seen.called == 2 and invariant)
    .then(ask).expect(state.seen.last == 3 and state.seen.got == 4 and invariant)

  // Without a demand the end of an empty spliterator does not show yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1213-1224
  run anEmptySpliteratorWaitsForAPullTest = init
    .then(emitSplit(0, Counts)).expect(state.seen.called == 0 and state.queue.length() == 1 and invariant)
    .then(ask).expect(state.seen.called == 1 and state.seen.got == 0 and state.demand and invariant)
    .then(emitSplit(0, EmitsOne)).expect(state.seen.called == 2 and state.seen.got == 1 and invariant)

  // The pull that ended the spliterator is no pull of the next emission, so a later one overtakes that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1295-1309
  run theNextEmissionMissesThePullTest = init
    .then(emitSplit(1, Counts)).then(emitAll(1, Counts))
    .then(ask).then(ask).expect(state.seen.last == 1 and state.seen.called == 1 and state.demand and invariant)
    .then(emitAll(1, Counts)).expect(state.seen.last == 3 and state.seen.got == 2 and invariant)
    .then(ask).expect(state.seen.last == 2 and state.seen.got == 3 and state.seen.called == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1301-1306
  run aCompletionFollowsTheEndOfASpliteratorTest = init
    .then(emitSplit(1, Counts)).then(complete).then(ask).expect(state.seen.outlet == Open and invariant)
    .then(ask).expect(state.seen.outlet == Completed and state.seen.got == 1 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1301-1306
  run aCompletionLetsTheElementOfAndThenPassTest = init
    .then(emitAll(1, EmitsOne)).then(complete).then(ask).expect(state.seen.outlet == Open and invariant)
    .then(ask).expect(state.seen.outlet == Completed and state.seen.last == 2 and invariant)
}
