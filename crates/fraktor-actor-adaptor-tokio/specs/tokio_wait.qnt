// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Clean-room boundary specification for `fraktor-actor-adaptor-tokio` wait
// (`crates/fraktor-actor-adaptor-tokio/src/wait.rs`: `block_until`, `deadline_after`).
//
// Contract:
//   - If a deadline is set and `now >= deadline`, `block_until` returns `None`
//     immediately without polling the future, even when the future is ready.
//   - Otherwise it polls the future; if `Poll::Ready`, it returns `Some`.
//   - If `Poll::Pending`, it parks the thread (with timeout when a deadline is
//     set, indefinitely when `deadline` is `None`).
//   - A spurious unpark re-checks the deadline and re-polls without returning
//     early. A wake from another thread unparks the caller so the next poll
//     observes readiness.
//
// Broken modes (negative controls):
//   PollBeforeDeadlineCheck : polls a ready future before checking `now >= deadline`
//   IgnoreSpuriousUnpark    : returns `None` on spurious unpark before deadline
//   DropWakeWithoutDeadline : returns `None` instead of waking when `deadline == None`
//   DropSelfWakeInPoll      : loses a re-entrant self-wake issued inside `Future::poll`
module tokio_wait {
  type Mode =
    | Fixed
    | PollBeforeDeadlineCheck
    | IgnoreSpuriousUnpark
    | DropWakeWithoutDeadline
    | DropSelfWakeInPoll

  type Phase =
    | Running
    | Parked
    | ReturnedSome
    | ReturnedNone

  type State = {
    mode: Mode,
    hasDeadline: bool,
    deadline: int,
    now: int,
    futureReady: bool,
    woken: bool,
    phase: Phase,
    polls: int,
    readyAtReturn: bool,
    futureDropped: bool,
  }

  var s: State

  action initWith(
      mode: Mode,
      hasDeadline: bool,
      deadline: int,
      futureReady: bool): bool =
    s' = {
      mode: mode,
      hasDeadline: hasDeadline,
      deadline: deadline,
      now: 0,
      futureReady: futureReady,
      woken: false,
      phase: Running,
      polls: 0,
      readyAtReturn: false,
      futureDropped: false,
    }

  action initForMode(mode: Mode): bool = {
    nondet hd = oneOf(Set(false, true))
    nondet dl = oneOf(Set(0, 1, 2))
    nondet rdy = oneOf(Set(false, true))
    initWith(mode, hd, if (hd) dl else 0, rdy)
  }

  action init = initForMode(Fixed)
  action initPollBeforeDeadlineCheck = initForMode(PollBeforeDeadlineCheck)
  action initIgnoreSpuriousUnpark = initForMode(IgnoreSpuriousUnpark)
  action initDropWakeWithoutDeadline = initForMode(DropWakeWithoutDeadline)
  action initDropSelfWakeInPoll = initForMode(DropSelfWakeInPoll)

  action checkAndPoll = all {
    s.phase == Running,
    if (s.mode == PollBeforeDeadlineCheck) {
      if (s.futureReady) {
        s' = { ...s, phase: ReturnedSome, polls: s.polls + 1, readyAtReturn: true, futureDropped: true }
      } else if (s.hasDeadline and s.now >= s.deadline) {
        s' = { ...s, phase: ReturnedNone, readyAtReturn: false, futureDropped: true }
      } else if (s.woken) {
        s' = { ...s, polls: s.polls + 1, woken: false }
      } else {
        s' = { ...s, phase: Parked, polls: s.polls + 1 }
      }
    } else {
      if (s.hasDeadline and s.now >= s.deadline) {
        s' = { ...s, phase: ReturnedNone, readyAtReturn: s.futureReady, futureDropped: true }
      } else if (s.futureReady) {
        s' = { ...s, phase: ReturnedSome, polls: s.polls + 1, readyAtReturn: true, futureDropped: true }
      } else if (s.woken) {
        s' = { ...s, polls: s.polls + 1, woken: false }
      } else {
        s' = { ...s, phase: Parked, polls: s.polls + 1 }
      }
    }
  }

  action selfWakeInPoll = all {
    s.phase == Running,
    not(s.futureReady),
    not(s.woken),
    not(s.hasDeadline and s.now >= s.deadline),
    s.polls < 3,
    if (s.mode == DropSelfWakeInPoll) {
      s' = { ...s, futureReady: true, woken: false, phase: Parked, polls: s.polls + 1 }
    } else {
      s' = { ...s, futureReady: true, woken: true, phase: Running, polls: s.polls + 1 }
    }
  }

  action wakeFuture = all {
    s.phase == Parked,
    not(s.futureReady),
    if (s.mode == DropWakeWithoutDeadline and not(s.hasDeadline)) {
      s' = { ...s, futureReady: true, woken: false, phase: ReturnedNone, readyAtReturn: true, futureDropped: true }
    } else {
      s' = { ...s, futureReady: true, woken: false, phase: Running }
    }
  }

  action spuriousUnpark = all {
    s.phase == Parked,
    not(s.futureReady),
    if (s.mode == IgnoreSpuriousUnpark) {
      s' = { ...s, phase: ReturnedNone, readyAtReturn: false, futureDropped: true }
    } else {
      s' = { ...s, phase: Running }
    }
  }

  action advanceTime = all {
    s.phase == Parked,
    s.hasDeadline,
    s.now < s.deadline,
    val nextNow = s.now + 1
    if (nextNow >= s.deadline) {
      s' = { ...s, now: nextNow, phase: Running }
    } else {
      s' = { ...s, now: nextNow }
    }
  }

  action idle = all {
    s.phase == ReturnedSome or s.phase == ReturnedNone,
    s' = s,
  }

  action step = any {
    checkAndPoll,
    selfWakeInPoll,
    wakeFuture,
    spuriousUnpark,
    advanceTime,
    idle,
  }

  val expiredDeadlineReturnsNone =
    (s.phase == ReturnedSome and s.hasDeadline) implies (s.now < s.deadline)
  val returnedSomeRequiresReady =
    s.phase == ReturnedSome implies s.readyAtReturn
  val returnedNoneRequiresExpiredDeadline =
    s.phase == ReturnedNone implies (s.hasDeadline and s.now >= s.deadline)
  val noDeadlineNeverReturnsNone =
    not(s.hasDeadline) implies s.phase != ReturnedNone
  val expiredBeforeFirstPollNeverPolls =
    (s.phase == ReturnedNone and s.hasDeadline and s.deadline == 0) implies s.polls == 0
  val returnedDropsFuture =
    (s.phase == ReturnedSome or s.phase == ReturnedNone) implies s.futureDropped
  val selfWakeDoesNotPark =
    not(s.phase == Parked and s.futureReady)

  val invariant =
    expiredDeadlineReturnsNone
      and returnedSomeRequiresReady
      and returnedNoneRequiresExpiredDeadline
      and noDeadlineNeverReturnsNone
      and expiredBeforeFirstPollNeverPolls
      and returnedDropsFuture
      and selfWakeDoesNotPark

  run readyBeforeDeadlineReturnsSomeTest =
    initWith(Fixed, true, 2, true)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and s.polls == 1 and invariant)

  run expiredDeadlineReturnsNoneEvenIfReadyTest =
    initWith(Fixed, true, 0, true)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedNone and s.polls == 0 and invariant)

  run pendingFutureTimesOutAtDeadlineTest =
    initWith(Fixed, true, 1, false)
      .then(checkAndPoll)
      .then(advanceTime)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedNone and s.polls == 1 and invariant)

  run wakeFromAnotherThreadEndsBlockTest =
    initWith(Fixed, true, 2, false)
      .then(checkAndPoll)
      .then(wakeFuture)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and s.polls == 2 and invariant)

  run spuriousUnparkRepollsUntilWakeTest =
    initWith(Fixed, true, 2, false)
      .then(checkAndPoll)
      .then(spuriousUnpark)
      .then(checkAndPoll)
      .then(wakeFuture)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and s.polls == 3 and invariant)

  run withoutDeadlineWaitsForWakeTest =
    initWith(Fixed, false, 0, false)
      .then(checkAndPoll)
      .then(wakeFuture)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and s.polls == 2 and s.futureDropped and invariant)

  run selfWakeInPollRepollsWithoutParkingTest =
    initWith(Fixed, false, 0, false)
      .then(selfWakeInPoll)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and s.polls == 2 and s.futureDropped and invariant)

  // Negative controls
  run pollBeforeDeadlineCheckViolatesInvariantTest =
    initWith(PollBeforeDeadlineCheck, true, 0, true)
      .then(checkAndPoll)
      .expect(s.phase == ReturnedSome and not(expiredDeadlineReturnsNone) and not(invariant))

  run ignoreSpuriousUnparkViolatesInvariantTest =
    initWith(IgnoreSpuriousUnpark, true, 2, false)
      .then(checkAndPoll)
      .then(spuriousUnpark)
      .expect(s.phase == ReturnedNone and not(returnedNoneRequiresExpiredDeadline) and not(invariant))

  run dropWakeWithoutDeadlineViolatesInvariantTest =
    initWith(DropWakeWithoutDeadline, false, 0, false)
      .then(checkAndPoll)
      .then(wakeFuture)
      .expect(s.phase == ReturnedNone and not(noDeadlineNeverReturnsNone) and not(invariant))

  run dropSelfWakeInPollViolatesInvariantTest =
    initWith(DropSelfWakeInPoll, false, 0, false)
      .then(selfWakeInPoll)
      .expect(s.phase == Parked and s.futureReady and not(selfWakeDoesNotPark) and not(invariant))
}
