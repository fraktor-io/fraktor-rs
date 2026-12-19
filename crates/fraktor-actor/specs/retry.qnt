// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// One retry_with future with zero to two additional attempts and a two-tick wait.
// A positive result accepts the current attempt number. A negative result asks
// to retry that attempt. The Rust RetrySpec covers other wait lengths, immediate
// waits, and errors from the attempt factory.
module retry {
  type Phase = Unpolled | Attempting | Waiting | Completed(int) | Dropped
  type Wait = { number: int, deadline: int }
  type RetryState = {
    phase: Phase,
    additionalAttempts: int,
    now: int,
    startedAt: List[int],
    waits: List[Wait],
  }

  var state: RetryState

  action initWith(additionalAttempts: int): bool = state' = {
    phase: Unpolled,
    additionalAttempts: additionalAttempts,
    now: 0,
    startedAt: List(),
    waits: List(),
  }

  action init = {
    nondet budget = 0.to(2).oneOf()
    initWith(budget)
  }

  action start = all {
    state.phase == Unpolled,
    state' = { ...state, phase: Attempting, startedAt: List(state.now) },
  }

  pure def finish(s: RetryState, result: int): RetryState = {
    val number = s.startedAt.length()
    if (result < 0 and number <= s.additionalAttempts)
      { ...s, phase: Waiting, waits: s.waits.append({ number: number, deadline: s.now + 2 }) }
    else
      { ...s, phase: Completed(result) }
  }

  action finishAttempt(result: int): bool = all {
    state.phase == Attempting,
    state' = finish(state, result),
  }

  action accept = finishAttempt(state.startedAt.length())
  action reject = finishAttempt(-state.startedAt.length())

  pure def advance(s: RetryState): RetryState = {
    val now = s.now + 1
    val wait = s.waits[s.waits.length() - 1]
    if (now == wait.deadline)
      { ...s, now: now, phase: Attempting, startedAt: s.startedAt.append(now) }
    else
      { ...s, now: now }
  }

  action tick = all {
    state.phase == Waiting,
    state' = advance(state),
  }

  action cancel = all {
    Set(Unpolled, Attempting, Waiting).contains(state.phase),
    state' = { ...state, phase: Dropped },
  }

  action step = any { start, accept, reject, tick, cancel }

  val firstAttemptIsImmediate = state.startedAt.length() == 0 or state.startedAt[0] == 0
  val withinBudget = state.startedAt.length() <= state.additionalAttempts + 1
    and state.waits.length() <= state.additionalAttempts
  val noEarlyRetries = state.startedAt.indices().filter(i => i > 0).forall(i =>
    if (i > state.waits.length()) false else state.startedAt[i] >= state.waits[i - 1].deadline)
  val sequentialWaitNumbers = state.waits.indices().forall(i => state.waits[i].number == i + 1)
  val invariant = firstAttemptIsImmediate and withinBudget and noEarlyRetries and sequentialWaitNumbers

  val started = state.startedAt.length() == 1
  val accepted = state.phase == Completed(state.startedAt.length())
  val waiting = state.phase == Waiting
  val startedAfterWait = state.phase == Attempting and state.startedAt.length() > 1
  val exhausted = state.phase == Completed(-state.startedAt.length())
  val dropped = state.phase == Dropped

  run retryWaitsUntilDeadlineTest =
    initWith(2)
      .then(start).expect(state.startedAt == List(0) and state.waits == List())
      .then(reject).expect(state.waits == List({ number: 1, deadline: 2 }))
      .then(tick).expect(waiting and state.startedAt == List(0))
      .then(tick).expect(startedAfterWait and state.startedAt == List(0, 2))
      .then(accept).expect(state.phase == Completed(2))
      .then(step).fail()

  run lastFailureAtExhaustionTest =
    initWith(2)
      .then(start).then(reject).then(tick).then(tick)
      .then(reject).then(tick).then(tick)
      .then(reject).expect(state.phase == Completed(-3) and state.startedAt == List(0, 2, 4) and invariant)
      .then(step).fail()

  run zeroBudgetTest =
    initWith(0).then(start).then(reject)
      .expect(state.phase == Completed(-1) and state.waits == List())
      .then(step).fail()

  run cancelBeforeFirstPollTest =
    initWith(2).then(cancel).expect(dropped and state.startedAt == List())
      .then(step).fail()

  run cancelAttemptTest =
    initWith(2).then(start).then(cancel).expect(dropped and state.startedAt == List(0))
      .then(step).fail()

  run cancelWaitTest =
    initWith(2).then(start).then(reject).then(tick).then(cancel)
      .expect(dropped and state.startedAt == List(0))
      .then(step).fail()
}
