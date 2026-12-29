// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a stage with one outlet and its receiver see of `emit(out, elem, andThen)`, `emitMultiple` and `complete`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1147-1157, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1382
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:30-86, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:193-205
// Differences: none.
//
// Every step runs until the graph rests. A call of the stage gets the next number, and its elements carry it.
// The handlers of suspended calls are linked as in Pekko: `next` is `followUps`, and `tail` is
// `followUpsTail`, which only counts at the head. What a callback emits has no callback of its own, and
// the model ends when a completion has taken a pull.
module stage_emit_callback_contract {
  // fraktor-added: the number of calls that the model follows.
  pure val CALLS = 9

  // fraktor-added: no call.
  pure val NONE = 0

  // What the callback of an emission does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  type Then = Nothing | EmitsOne | EmitsThree | EmitsMultiple | Completes

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  type Outlet = Open | Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1278-1382
  type State = {
    // fraktor-added: what a replay compares.
    got: int, last: int, called: int, outlet: Outlet,
    // The demand, the handler of the outlet, the elements that each call has left (none for a completion),
    // its callback, and the links.
    demand: bool, head: int, left: int -> int, callback: int -> Then, next: int -> int, tail: int -> int,
    // fraktor-added: the last number, the calls so far, how many callbacks were due, the call that was added
    // to the queue last, and whether a callback has completed the outlet.
    made: int, calls: int, due: int, newest: int, completedByCallback: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | Emit({ callback: Then })
    | EmitMultiple
    | Complete
    | Ask
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1278-1281
  pure def initial: State = {
    got: 0, last: NONE, called: 0, outlet: Open,
    demand: false, head: NONE,
    left: NONE.to(CALLS).mapBy(_ => 0), callback: NONE.to(CALLS).mapBy(_ => Nothing),
    next: NONE.to(CALLS).mapBy(_ => NONE), tail: NONE.to(CALLS).mapBy(_ => NONE),
    made: 0, calls: 0, due: 0, newest: NONE, completedByCallback: false,
  }

  // How many calls a callback makes that emit.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:30-42
  pure def callsOf(callback: Then): int = match callback {
    | Nothing => 0
    | EmitsOne => 1
    | EmitsThree => 3
    | EmitsMultiple => 1
    | Completes => 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1147-1157
  pure def elementsOf(callback: Then): int = if (callback == EmitsMultiple) 3 else 1

  // How many callbacks run once the element of a call is pushed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  pure def runs(callback: Then): int = if (callback == Nothing) 0 else 1

  // The new call becomes the handler, or hangs behind the tail of the one that is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1314-1321
  pure def suspended(s: State, elements: int, callback: Then): State = {
    val call = s.made + 1
    val alone = s.head == NONE
    val before = if (s.next.get(s.head) == NONE) s.head else s.tail.get(s.head)
    {
      ...s, made: call, calls: s.calls + 1,
      head: if (alone) call else s.head,
      left: s.left.set(call, elements), callback: s.callback.set(call, callback),
      next: if (alone) s.next else s.next.set(before, call),
      tail: if (alone) s.tail else s.tail.set(s.head, call),
      newest: if (alone) s.newest else call,
    }
  }

  // A demand that waits takes the element, and the callback runs at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1244
  pure def pushedAtOnce(s: State): State =
    { ...s, demand: false, got: s.got + 1, last: s.made + 1, made: s.made + 1, calls: s.calls + 1 }

  // The callback runs after the push, with no handler of an emission in place. What it emits links up
  // from there: the first call is the new handler, and its tail is the last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1285
  pure def calledBack(s: State, callback: Then): State = {
    val entries = callsOf(callback)
    val first = s.made + 1
    val elements = elementsOf(callback)
    val closes = callback == Completes
    {
      ...s, called: s.called + runs(callback),
      head: if (entries == 0) NONE else first,
      made: s.made + entries, calls: s.calls + callsOf(callback),
      left: if (entries == 0) s.left
        else if (entries == 1) s.left.set(first, elements)
        else s.left.set(first, 1).set(first + 1, 1).set(first + 2, 1),
      next: if (entries < 3) s.next else s.next.set(first, first + 1).set(first + 1, first + 2),
      tail: if (entries < 3) s.tail else s.tail.set(first, first + 2),
      newest: if (entries < 3) s.newest else first + 2,
      outlet: if (closes) Completed else s.outlet,
      completedByCallback: closes,
    }
  }

  // What the callback has put in place joins the queue of the pushed call: only its first call becomes the tail.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1294
  pure def joined(s: State, pushed: int): State = {
    val added = s.head
    if (added == NONE) s
    else { ...s, next: s.next.set(s.tail.get(pushed), added), tail: s.tail.set(pushed, added), newest: added }
  }

  // The next call takes over with the tail of the pushed one. A completion that has calls behind it hangs
  // itself behind the tail of the first of them, and one that has none completes the outlet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1295-1329
  pure def dequeued(s: State, pushed: int): State = {
    val following = s.next.get(pushed)
    val passed = s.next.get(following)
    val handed = s.tail.get(pushed)
    val behind = if (s.next.get(passed) == NONE) passed else handed
    if (s.left.get(following) > 0) { ...s, head: following, tail: s.tail.set(following, handed) }
    else if (passed == NONE) { ...s, head: NONE, outlet: Completed }
    else {
      ...s, head: passed, newest: following,
      next: s.next.set(behind, following).set(following, NONE), tail: s.tail.set(passed, following),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1312
  pure def followedUp(s: State, pushed: int): State = {
    val after = calledBack(s, s.callback.get(pushed))
    val linked = joined(after, pushed)
    if (after.outlet == Completed or s.next.get(pushed) == NONE) after else dequeued(linked, pushed)
  }

  // A completion that handles a pull finds itself in place when it completes the outlet. It only adds
  // another one behind itself, which nothing ever reaches, and the demand stays.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1345-1382
  pure def pulled(s: State): State = {
    val call = s.head
    val waits = s.left.get(call)
    val callback = s.callback.get(call)
    val sent = { ...s, got: s.got + 1, last: call, left: s.left.set(call, waits - 1) }
    val emitted = { ...sent, due: s.due + runs(callback) }
    val settled = followedUp(emitted, call)
    if (call == NONE or waits == 0) { ...s, demand: true }
    else if (waits > 1) sent
    else settled
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  pure def afterEmit(s: State, callback: Then): State = {
    val sent = { ...pushedAtOnce(s), due: s.due + runs(callback) }
    if (s.demand) calledBack(sent, callback) else suspended(s, 1, callback)
  }

  // A demand that waits takes the first of two elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1147-1157
  pure def afterEmitMultiple(s: State): State = {
    val waiting = suspended(s, if (s.demand) 1 else 2, Nothing)
    if (s.demand) { ...waiting, demand: false, got: s.got + 1, last: waiting.made } else waiting
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  pure def afterComplete(s: State): State =
    if (s.head == NONE) { ...s, outlet: Completed, made: s.made + 1, calls: s.calls + 1 }
    else suspended(s, 0, Nothing)

  // fraktor-added: the model goes on: a completion has not taken a pull, and there are numbers left for a
  // callback.
  pure def goesOn(s: State): bool =
    s.outlet == Open and not(s.demand and s.head != NONE) and s.made <= CALLS - 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:30-42
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  action emit(callback: Then): bool = all {
    goesOn(state), state.made + 1 <= CALLS - 3,
    state' = afterEmit(state, callback), lastAction' = Emit({ callback: callback }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1147-1157
  action emitMultiple: bool = all {
    goesOn(state), state.made + 1 <= CALLS - 3,
    state' = afterEmitMultiple(state), lastAction' = EmitMultiple,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  action complete: bool = all {
    goesOn(state), state.made + 1 <= CALLS - 3,
    state' = afterComplete(state), lastAction' = Complete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1345-1382
  action ask: bool = all {
    goesOn(state), not(state.demand),
    state' = pulled(state), lastAction' = Ask,
  }

  // fraktor-added: terminal stutter once the outlet is completed, a completion has taken a pull, or the
  // numbers have run out, so that Apalache reports no deadlock there.
  action idle: bool = all {
    not(goesOn(state)) or state.made + 1 > CALLS - 3,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: one of the calls of the stage, or a pull of the receiver.
  action step: bool = {
    nondet callback = Set(Nothing, EmitsOne, EmitsThree, EmitsMultiple, Completes).oneOf()
    any { emit(callback), emitMultiple, complete, ask, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  val aDemandWaitsOnlyBehindNoElement: bool = state.demand implies state.left.get(state.head) == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1301-1306
  val aCompletedOutletHasNoQueue: bool = state.outlet == Completed implies state.head == NONE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1285
  val everyDueCallbackRuns: bool = state.called == state.due

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1147-1157
  val aCallIsOneEntry: bool = state.made == state.calls

  // What hangs behind the tail is cut off by the next call.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1314-1321
  val theLastAddedIsTheTail: bool =
    state.next.get(state.head) != NONE implies state.tail.get(state.head) == state.newest

  // The handler of the emission is gone while its callback runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1285
  val aCompletionByACallbackDoesNotWait: bool = state.completedByCallback implies state.outlet == Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1382
  val invariant: bool = and {
    aDemandWaitsOnlyBehindNoElement,
    aCompletedOutletHasNoQueue,
    everyDueCallbackRuns,
    aCallIsOneEntry,
    theLastAddedIsTheTail,
    aCompletionByACallbackDoesNotWait,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:193-205
  run emitsAllThingsBeforeCompletingTest = init
    .then(emit(EmitsOne)).then(emit(EmitsOne)).then(complete)
    .then(ask).expect(state.last == 1 and state.called == 1 and invariant)
    .then(ask).expect(state.last == 2 and state.called == 2 and invariant)
    .then(ask).expect(state.last == 4 and state.outlet == Open and invariant)
    .then(ask).expect(state.last == 5 and state.got == 4 and state.outlet == Completed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1244
  run aWaitingDemandRunsTheCallbackAtOnceTest = init
    .then(ask).then(emit(EmitsThree)).expect(state.last == 1 and state.called == 1 and invariant)
    .then(ask).then(ask).then(ask).expect(state.last == 4 and state.got == 4 and invariant)
    .then(ask).then(emitMultiple).expect(state.last == 5 and state.got == 5 and invariant)
    .then(ask).expect(state.last == 5 and state.got == 6 and state.head == NONE and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1286-1294
  run theCallbackEmitsBehindTheWaitingCallsTest = init
    .then(emit(EmitsOne)).then(emitMultiple)
    .then(ask).expect(state.last == 1 and invariant)
    .then(ask).then(ask).expect(state.last == 2 and state.got == 3 and invariant)
    .then(ask).expect(state.last == 3 and state.got == 4 and invariant)

  // The elements of one `emitMultiple` wait in one entry, and the completion moves behind all of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1323-1329
  run aCompletionPassesAWholeEmitMultipleTest = init
    .then(emit(EmitsMultiple)).then(complete)
    .then(ask).then(ask).then(ask).expect(state.last == 3 and state.outlet == Open and invariant)
    .then(ask).expect(state.last == 3 and state.got == 4 and state.outlet == Completed and invariant)

  // The completion hangs itself behind the first call of the callback, which cuts off the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1323-1329
  run aCompletionCutsOffTheOtherCallsTest = init
    .then(emit(EmitsThree)).then(complete)
    .then(ask).expect(state.outlet == Open and invariant)
    .then(ask).expect(state.last == 3 and state.got == 2 and state.outlet == Completed and invariant)

  // Only the first call of the callback becomes the tail, so the next call replaces the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1314-1321
  run aLaterCallReplacesWhatHangsBehindTheTailTest = init
    .then(emit(EmitsThree)).then(emit(Nothing)).then(ask).then(emit(Nothing))
    .then(ask).expect(state.last == 2 and invariant)
    .then(ask).expect(state.last == 3 and invariant)
    .then(ask).expect(state.last == 6 and state.got == 4 and state.head == NONE and invariant)

  // The tail has left the queue, so nothing leads to the completion, and the outlet stays open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1336-1340
  run aCompletionBehindATailThatIsGoneIsLostTest = init
    .then(emit(EmitsThree)).then(emit(Nothing)).then(ask).then(ask).then(ask)
    .expect(state.last == 3 and invariant)
    .then(complete).then(ask).then(ask).expect(state.last == 5 and state.got == 5 and invariant)
    .then(ask).expect(state.outlet == Open and state.head == NONE and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1283-1285
  run aCompletionByTheCallbackDropsTheQueueTest = init
    .then(emit(Completes)).then(emit(Nothing))
    .then(ask).expect(state.got == 1 and state.called == 1 and state.outlet == Completed and invariant)

  // The second completion handles the pull, and the outlet stays open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1379-1382
  run twoCompletionsNeverCompleteTest = init
    .then(emit(Nothing)).then(complete).then(complete)
    .then(ask).expect(state.got == 1 and state.outlet == Open and invariant)
    .then(ask).expect(state.outlet == Open and state.demand and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:910-914
  run anEmptyQueueCompletesAtOnceTest = init
    .then(ask).then(complete).expect(state.got == 0 and state.outlet == Completed and invariant)
}
