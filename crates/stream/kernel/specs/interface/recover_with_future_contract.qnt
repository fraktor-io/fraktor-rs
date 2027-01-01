// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a receiver sees behind `recoverWithRetries` when the alternatives are `Source.future`, `Source.empty`, or
// a source whose materialization fails: a future that is complete is read at once, and one that is not complete
// is run as a source of its own. The empty source completes the stream, and a failed materialization fails it
// with its own error, which is not recovered again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2355-2441
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:60-98, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:273-283, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:305-355, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:395-415, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:487-561, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:601-617, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:638-655
// Differences: none.
//
// The sender fails without an element. One failure reaches some futures that have failed already and then
// one last answer of the partial function.
module recover_with_future_contract {
  // fraktor-added: bound of the futures that have failed already, for one failure.
  pure val MAX_FAILED = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:273-355
  pure val LIMITS = Set(-1, 0, 1, 2)

  // `EmptySource` is `Source.empty`, and `BrokenSource` a source whose materialization fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2376-2412
  type Answer = Resolved | Unresolved | NoMatch | EmptySource | BrokenSource

  // `FailedToStart` is a failure with the error of the materialization, `Failed` one with any other error.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2373-2438
  type Phase = Running | Completed | Failed | FailedToStart | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2376-2395
  type Answers = { failed: int, last: Answer }

  // fraktor-added: what a replay compares: the elements of the receiver, the calls of the partial function,
  // the end that the receiver sees, and whether the stream still holds an unresolved future.
  type Seen = { got: int, handled: int, phase: Phase, waiting: bool }

  // `chosen` is what the partial function gave last, or `NoMatch` before that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2364-2441
  type State = { seen: Seen, limit: int, attempts: int, asked: bool, held: bool, chosen: Answer }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ limit: int })
    | Request
    | UpstreamFails(Answers)
    | PromiseSucceeds
    | PromiseFails(Answers)
    | DownstreamLeaves
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2364
  pure def initial(limit: int): State = {
    seen: { got: 0, handled: 0, phase: Running, waiting: false },
    limit: limit, attempts: 0, asked: false, held: false, chosen: NoMatch,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2375
  pure def mayTry(s: State): bool = s.limit < 0 or s.attempts < s.limit

  // fraktor-added: the sender is open until its failure, which leaves the stream over, or with an element or a
  // future.
  pure def senderIsOpen(s: State): bool = s.seen.phase == Running and not(s.held) and not(s.seen.waiting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2416-2417
  pure def failed(s: State): State = { ...s, seen: { ...s.seen, phase: Failed } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2388
  pure def emitted(s: State): State =
    if (s.asked) { ...s, asked: false, held: false, seen: { ...s.seen, got: s.seen.got + 1, phase: Completed } }
    else { ...s, held: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2376
  pure def handled(s: State): State = { ...s, seen: { ...s.seen, handled: s.seen.handled + 1 } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2390
  pure def counted(s: State): State = { ...s, attempts: s.attempts + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2389-2391
  pure def triedAFailedFuture(s: State): State = if (mayTry(s)) counted(handled(s)) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2392-2394
  pure def switched(s: State): State = { ...counted(s), seen: { ...s.seen, waiting: true } }

  // Without an attempt and without a demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2378-2379
  pure def completedByTheEmptySource(s: State): State = { ...s, seen: { ...s.seen, phase: Completed } }

  // `switchTo` throws inside the handler, so the interpreter fails the stage with that error
  // (GraphInterpreter.scala:454-472).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2410-2432
  pure def failedToStart(s: State): State = counted({ ...s, seen: { ...s.seen, phase: FailedToStart } })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2375-2417
  pure def answered(s: State, last: Answer): State =
    if (not(mayTry(s))) failed(s)
    else {
      val asked = { ...handled(s), chosen: last }
      match last {
        | Resolved => emitted(asked)
        | Unresolved => switched(asked)
        | NoMatch => failed(asked)
        | EmptySource => completedByTheEmptySource(asked)
        | BrokenSource => failedToStart(asked)
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2372-2418
  pure def recovered(s: State, answers: Answers): State = {
    // Apalache takes a range with constant bounds only.
    val triedAll = 1.to(MAX_FAILED).filter(n => n <= answers.failed).fold(s, (tried, _) => triedAFailedFuture(tried))
    answered(triedAll, answers.last)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2422-2424
  pure def resolved(s: State): State = { ...s, seen: { ...s.seen, waiting: false } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2427
  pure def left(s: State): State = { ...s, asked: false, held: false, seen: { ...s.seen, phase: Left, waiting: false } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2356
  action begin(limit: int): bool = all { state' = initial(limit), lastAction' = Begin({ limit: limit }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2356
  action init: bool = {
    nondet limit = LIMITS.oneOf()
    begin(limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2426
  action request: bool = all {
    state.seen.phase == Running, not(state.asked),
    state' = if (state.held) emitted({ ...state, asked: true }) else { ...state, asked: true },
    lastAction' = Request,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2367
  action upstreamFailsWith(answers: Answers): bool = all {
    senderIsOpen(state),
    state' = recovered(state, answers), lastAction' = UpstreamFails(answers),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2367
  action upstreamFails: bool = {
    nondet failed = 0.to(MAX_FAILED).oneOf()
    nondet last = Set(Resolved, Unresolved, NoMatch, EmptySource, BrokenSource).oneOf()
    upstreamFailsWith({ failed: failed, last: last })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2422-2423
  action promiseSucceeds: bool = all {
    state.seen.waiting,
    state' = emitted(resolved(state)), lastAction' = PromiseSucceeds,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2424
  action promiseFailsWith(answers: Answers): bool = all {
    state.seen.waiting,
    state' = recovered(resolved(state), answers), lastAction' = PromiseFails(answers),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2424
  action promiseFails: bool = {
    nondet failed = 0.to(MAX_FAILED).oneOf()
    nondet last = Set(Resolved, Unresolved, NoMatch, EmptySource, BrokenSource).oneOf()
    promiseFailsWith({ failed: failed, last: last })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2427
  action downstreamLeaves: bool = all {
    state.seen.phase == Running,
    state' = left(state), lastAction' = DownstreamLeaves,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.seen.phase != Running,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { request, upstreamFails, promiseSucceeds, promiseFails, downstreamLeaves, idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2375
  val theLimitHolds: bool = state.limit >= 0 implies state.seen.handled <= state.limit

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2392-2394
  val anUnresolvedFutureCounts: bool = state.seen.waiting implies state.attempts == state.seen.handled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2388
  val completesWithTheElement: bool =
    state.seen.got == (if (state.seen.phase == Completed and state.chosen != EmptySource) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2378-2379
  val theEmptySourceCompletes: bool = state.chosen == EmptySource implies state.seen.phase == Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:395-415
  val aBrokenSourceFailsWithItsError: bool = state.chosen == BrokenSource iff state.seen.phase == FailedToStart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2420-2435
  val waitsOnlyWhileRunning: bool = state.seen.waiting implies state.seen.phase == Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2355-2441
  val invariant: bool = and {
    theLimitHolds,
    anUnresolvedFutureCounts,
    completesWithTheElement,
    theEmptySourceCompletes,
    aBrokenSourceFailsWithItsError,
    waitsOnlyWhileRunning,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:73-80
  run resolvedFutureTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Resolved }))
    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:305-323
  run failedFuturesThenAResolvedOneTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 2, last: Resolved }))
    .expect(state.seen.handled == 3 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:341-355
  run failedFuturesUseUpTheLimitTest = begin(2)
    .then(request).then(upstreamFailsWith({ failed: 2, last: Resolved }))
    .expect(state.seen.handled == 2 and state.seen.phase == Failed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:487-499
  run unresolvedFutureTest = begin(-1)
    .then(upstreamFailsWith({ failed: 0, last: Unresolved })).then(request)
    .expect(state.seen.waiting and state.seen.phase == Running and invariant)
    .then(promiseSucceeds)
    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)

  // fraktor-added: the elements of a resolved future and of one that resolves later wait for the demand.
  run elementsWaitForTheDemandTest = begin(-1)
    .then(upstreamFailsWith({ failed: 1, last: Unresolved })).then(promiseSucceeds)
    .expect(state.seen.got == 0 and state.seen.phase == Running and invariant)
    .then(request)
    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)

  // fraktor-added: the same for a future that is complete already.
  run resolvedFutureWaitsForTheDemandTest = begin(1)
    .then(upstreamFailsWith({ failed: 0, last: Resolved }))
    .expect(state.held and state.seen.phase == Running and invariant)
    .then(request)
    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2392-2394
  run unresolvedFutureCountsTest = begin(1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(promiseFailsWith({ failed: 0, last: Resolved }))
    .expect(state.seen.handled == 1 and state.seen.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2424
  run unresolvedFuturesFollowEachOtherTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(promiseFailsWith({ failed: 1, last: Unresolved }))
    .expect(state.seen.handled == 3 and state.seen.waiting and invariant)
    .then(promiseSucceeds)
    .expect(state.seen.got == 1 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2377
  run noMatchForAFailedPromiseTest = begin(2)
    .then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(promiseFailsWith({ failed: 0, last: NoMatch }))
    .expect(state.seen.handled == 2 and state.seen.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2427
  run leavingLetsTheFutureGoTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(downstreamLeaves)
    .expect(not(state.seen.waiting) and state.seen.phase == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2416-2417
  run noAttemptIsAllowedTest = begin(0)
    .then(upstreamFailsWith({ failed: 0, last: Resolved }))
    .expect(state.seen.handled == 0 and state.seen.phase == Failed and invariant)

  // The demand of the receiver is not needed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:60-71
  run emptySourceTest = begin(-1)
    .then(upstreamFailsWith({ failed: 0, last: EmptySource }))
    .expect(state.seen.got == 0 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:601-617
  run failedFuturesThenTheEmptySourceTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 2, last: EmptySource }))
    .expect(state.seen.handled == 3 and state.seen.got == 0 and state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2424
  run theEmptySourceFollowsAFailedPromiseTest = begin(2)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(promiseFailsWith({ failed: 0, last: EmptySource }))
    .expect(state.seen.handled == 2 and state.seen.phase == Completed and invariant)

  // The limit is used up before the partial function can give the empty source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2416-2417
  run noAttemptIsLeftForTheEmptySourceTest = begin(1)
    .then(request).then(upstreamFailsWith({ failed: 1, last: EmptySource }))
    .expect(state.seen.handled == 1 and state.seen.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala:395-415
  run brokenSourceTest = begin(1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: BrokenSource }))
    .expect(state.seen.handled == 1 and state.seen.phase == FailedToStart and invariant)

  // The partial function is not asked about the error of the materialization, although attempts are left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2410-2432
  run aBrokenSourceIsNotRecoveredTest = begin(-1)
    .then(upstreamFailsWith({ failed: 1, last: BrokenSource }))
    .expect(state.seen.handled == 2 and state.seen.phase == FailedToStart and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2424
  run aBrokenSourceFollowsAFailedPromiseTest = begin(-1)
    .then(request).then(upstreamFailsWith({ failed: 0, last: Unresolved }))
    .then(promiseFailsWith({ failed: 0, last: BrokenSource }))
    .expect(state.seen.handled == 2 and state.seen.phase == FailedToStart and invariant)
}
