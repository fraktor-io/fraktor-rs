// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// The classic circuit breaker (#1775), written from Pekko v2.0.0
// actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala alone.
//
// - A call runs through the state it was admitted in: its completion calls
//   `callSucceeds`/`callFails` of that state, not of the current one
//   (`State.callThrough`, CircuitBreaker.scala:804-857). `succeed()` and
//   `fail()` use the current state (:445-456).
// - `transition(from, to)` enters `to` only while the breaker is still in
//   `from` (:651-655, the compare-and-set of `swapState`).
// - Closed counts failures and trips when the count reaches `maxFailures`
//   exactly (`incrementAndGet() == maxFailures`, :935). A success sets the
//   count to 0 (:927). Entering Closed sets it to 0 (:942-945); tripping
//   keeps it (`currentFailureCount` reads Closed's counter, :643).
// - Half-open lets one call through (`compareAndSet(true, false)`, :966-974);
//   entering it makes the probe available again (:994). Its success closes
//   the breaker, its failure opens it (:980, :987).
// - Open rejects every call and ignores `succeed()`/`fail()` (:1007-1045);
//   entering it schedules the one reset timer that moves it to half-open
//   (:1052-1057). Each rejected call notifies the breaker-open listeners.
// - With a call timeout, the call races its timer for one completion
//   (`Promise.tryFailure`/`trySuccess`, :823-853). The completion is judged
//   by `defineFailureFn`, which also sees the timeout. A failed body notifies
//   the failure listeners, a success judged as success notifies the success
//   listeners, a timeout notifies the timeout listeners. With a zero call
//   timeout there is no timer and the body's own success or failure decides,
//   without `defineFailureFn` (:810-822).
// - Entering Open schedules the reset with the current reset timeout, then
//   moves the current timeout to `current * exponentialBackoffFactor * rnd`
//   when that is below `maxResetTimeout` (:1052-1065). `remainingDuration`
//   reads the moved timeout (:1025-1030). Entering Closed returns to the
//   configured timeout (:942-945). The model takes `randomFactor` as 0, so
//   `rnd` is 1; the Rust kernel computes the product and the domain clamps it.
// - The scheduler may refuse a timer (a delay beyond its range, or a
//   scheduler that has shut down). The call timer's delay never changes, so
//   its refusal is a constant of the run. The reset timer's delay grows with
//   the backoff, so the scheduler refuses each reset whose delay is above
//   `resetLimit`: an early reset may be scheduled and a later, longer one
//   refused (0 refuses every reset). A refused call timer throws before the body is
//   evaluated (:837-843): the call ends at once, its body never runs, and a
//   half-open probe it took stays taken, as nothing will settle it. A refused
//   reset timer throws out of `Open._enter` (:1052-1057): the breaker stays
//   open, its reset timeout does not move, `enter` never notifies the
//   transition listeners (:897-900), and the throw is reported.
// - A backed-off timeout that is finite but beyond `Long.MaxValue`
//   nanoseconds throws in Scala's `Duration.fromNanos`, after the reset was
//   scheduled (:1058-1062): the reset stays armed, and the timeout, the
//   listeners and the report go as for a refused reset. Units are whole seconds.
//
// Rust adds the following abnormal transitions, which the Rust MBT drives:
// - In flight: a call is admitted (the probe taken, the timer armed) before
//   its body completes; the body and the timer race to settle it once.
// - Drop: the caller may drop a call that has not settled. Its timer stays
//   armed, so a dropped half-open probe still resolves as a timeout, as a
//   Pekko future that never completes does. With a zero call timeout there is
//   no timer and the probe stays taken, as in Pekko.
// - Re-entry: the transition and call listeners run after the breaker's lock
//   is released, so a listener may call back into the breaker; every action
//   here may follow any transition. The MBT's transition listeners run inline
//   and read the breaker's state back. A success listener may also fail the
//   breaker inline, between the success notification and `callSucceeds`
//   (:816-817, :832-833): `completeReentrant`. A failure listener may
//   succeed the breaker inline: with a call timeout the failure is judged and
//   counted first (the promise's callback runs inside `tryFailure`, :828-834, :848-849),
//   without one the listener runs before `callFails` (:818-820):
//   `completeFailReentrant`. `step` includes `completeReentrant` via
//   `completeInStep`; `completeFailReentrant` is verified by its dedicated runs
//   (`reentrantSucceedAfterTimedFailureTest`,
//   `reentrantSucceedBeforeUntimedFailureTest`, and `bugNotifiesFailureFirstTest`).
// - Clock read: `Open._enter` reads `System.nanoTime` once the breaker is
//   open and before it schedules the reset (:1052-1055), so the time left a
//   refusal reports counts from the instant the reset was scheduled. The
//   Rust kernel reads its clock outside the state lock: a thread may be held
//   up between reading the clock and taking the lock. `manualFailStalled`
//   holds the failing thread up by `d` there. `now` is the clock, `openedAt`
//   the time the breaker recorded for its opening, `enteredAt` the time it
//   opened and scheduled its reset.
module circuit_breaker {
  type Phase = Closed | Open | HalfOpen

  // Fixed is the breaker. The other modes are the negative controls.
  type Mode =
    | Fixed
    | ProbeTwice
    | KeepCountOnClose
    | DoubleSettle
    | DropCancelsTimer
    | ArmsRefusedReset
    | NotifiesQuietOpen
    | NotifiesFailureFirst
    | StampsBeforeTransition
    | NotifiesTimeoutFirst
    | NotifiesOpenBeforeReset

  type TransitionNote = { notified: Phase, readBack: Phase }

  // A call the breaker admitted. One whose call timer the scheduler refused
  // is recorded too: it ended at once, so it is neither alive nor armed.
  type Call = {
    origin: Phase,
    // The half-open epoch (`halfOpens`) when the call was admitted.
    epoch: int,
    deadline: int,
    predicatePanicked: bool,
    settles: int,
    alive: bool,
    timerArmed: bool,
  }

  type Breaker = {
    mode: Mode,
    maxFailures: int,
    hasCallTimeout: bool,
    refusesCallTimer: bool,
    resetLimit: int,
    backoffFactor: int,
    baseResetTimeout: int,
    maxResetTimeout: int,
    currentResetTimeout: int,
    scheduledResetTimeout: int,
    phase: Phase,
    failureCount: int,
    probeAvailable: bool,
    resetTimerArmed: bool,
    calls: List[Call],
    opens: int,
    halfOpens: int,
    closes: int,
    breakerOpenNotes: int,
    successNotes: int,
    failureNotes: int,
    timeoutNotes: int,
    unscheduledCalls: int,
    resetRefusals: int,
    backoffOverflowReports: int,
    earlyFailureNotes: int,
    earlyTimeoutNotes: int,
    rejectedTimeout: int,
    now: int,
    // How long the thread taking the current action was held up between
    // reading the clock and taking the lock; 0 outside `manualFailStalled`.
    stall: int,
    openedAt: int,
    enteredAt: int,
    resetNotes: List[TransitionNote],
  }

  var cb: Breaker

  pure val MAX_CALLS = 3
  pure val BASE_RESET_TIMEOUT = 1
  pure val MAX_RESET_TIMEOUT = 5

  // Largest whole-second delay representable in signed 64-bit nanoseconds.
  pure def overflowsNanos(b: Breaker): bool =
    b.currentResetTimeout * b.backoffFactor > 9223372036

  pure def advanceResetTimeout(current: int, candidate: int, maxReset: int): int =
    if (maxReset <= candidate) current else candidate

  // `remainingDuration`: the current reset timeout less the time since opening, at least 0.
  pure def remainingAfter(current: int, elapsed: int): int =
    if (current <= elapsed) 0 else current - elapsed

  // `State.enter`: the entered state's `_enter`, then its transition listeners.
  pure def enter(b: Breaker, target: Phase): Breaker = match target {
    | Closed => { ...b,
      phase: Closed,
      failureCount: if (b.mode == KeepCountOnClose) b.failureCount else 0,
      currentResetTimeout: b.baseResetTimeout,
      closes: b.closes + 1,
    }
    | Open =>
      // `_enter` throws when the scheduler refuses the reset, or when the
      // backed-off timeout overflows after the reset was scheduled.
      val refused = b.currentResetTimeout > b.resetLimit
      val overflows = not(refused) and overflowsNanos(b)
      val failed = refused or overflows
      val quiet = failed and b.mode != NotifiesQuietOpen
      { ...b,
        phase: Open,
        // Fixed reads the clock once open; the negative control keeps the
        // time read before the thread was held up.
        openedAt: if (b.mode == StampsBeforeTransition) b.now - b.stall else b.now,
        enteredAt: b.now,
        resetTimerArmed: not(refused) or b.mode == ArmsRefusedReset,
        scheduledResetTimeout: if (refused) b.scheduledResetTimeout else b.currentResetTimeout,
        resetRefusals: if (refused) b.resetRefusals + 1 else b.resetRefusals,
        backoffOverflowReports: if (overflows) b.backoffOverflowReports + 1 else b.backoffOverflowReports,
        currentResetTimeout:
          if (failed) b.currentResetTimeout
          else advanceResetTimeout(b.currentResetTimeout, b.currentResetTimeout * b.backoffFactor, b.maxResetTimeout),
        opens: if (quiet) b.opens else b.opens + 1,
      }
    | HalfOpen => { ...b, phase: HalfOpen, probeAvailable: true, halfOpens: b.halfOpens + 1 }
  }

  pure def transition(b: Breaker, from: Phase, target: Phase): Breaker =
    if (b.phase == from) enter(b, target) else b

  pure def tripsAt(count: int, maxFailures: int): bool = count == maxFailures

  // Applies a call success or failure outcome in one flat record update so
  // Apalache avoids nested record-level ITE trees across `callFails`/`enter`.
  pure def applyOutcome(
    b: Breaker,
    isFail: bool,
    origin: Phase,
    nextNow: int,
    stall: int,
    resetCountAfter: bool,
  ): Breaker = {
    val closing = not(isFail) and origin == HalfOpen and b.phase == HalfOpen
    val nextCount =
      if (isFail) (if (origin == Closed) b.failureCount + 1 else b.failureCount)
      else if (origin == Closed) 0
      else if (closing) (if (b.mode == KeepCountOnClose) b.failureCount else 0)
      else b.failureCount
    val tripping =
      isFail and (
        (origin == Closed and b.phase == Closed and tripsAt(nextCount, b.maxFailures))
        or (origin == HalfOpen and b.phase == HalfOpen)
      )
    val refused = b.currentResetTimeout > b.resetLimit
    val overflows = not(refused) and overflowsNanos(b)
    val failed = refused or overflows
    val quiet = failed and b.mode != NotifiesQuietOpen
    { ...b,
      phase: if (tripping) Open else if (closing) Closed else b.phase,
      failureCount: if (resetCountAfter) 0 else nextCount,
      resetTimerArmed: if (tripping) (not(refused) or b.mode == ArmsRefusedReset) else b.resetTimerArmed,
      scheduledResetTimeout: if (tripping and not(refused)) b.currentResetTimeout else b.scheduledResetTimeout,
      resetRefusals: if (tripping and refused) b.resetRefusals + 1 else b.resetRefusals,
      backoffOverflowReports: if (tripping and overflows) b.backoffOverflowReports + 1 else b.backoffOverflowReports,
      currentResetTimeout:
        if (tripping) (
          if (failed) b.currentResetTimeout
          else advanceResetTimeout(b.currentResetTimeout, b.currentResetTimeout * b.backoffFactor, b.maxResetTimeout)
        ) else if (closing) b.baseResetTimeout
        else b.currentResetTimeout,
      opens: if (tripping and not(quiet)) b.opens + 1 else b.opens,
      closes: if (closing) b.closes + 1 else b.closes,
      now: nextNow,
      openedAt: if (tripping) (if (b.mode == StampsBeforeTransition) nextNow - stall else nextNow) else b.openedAt,
      enteredAt: if (tripping) nextNow else b.enteredAt,
    }
  }

  pure def callSucceeds(b: Breaker, origin: Phase): Breaker =
    applyOutcome(b, false, origin, b.now, 0, false)

  pure def callFails(b: Breaker, origin: Phase): Breaker =
    applyOutcome(b, true, origin, b.now, b.stall, false)

  // Whether a call made in `phase` runs: Closed always, half-open only while
  // the probe is available, Open never.
  pure def admits(phase: Phase, probeAvailable: bool): bool = match phase {
    | Closed => true
    | HalfOpen => probeAvailable
    | Open => false
  }

  pure def admit(b: Breaker): Breaker = {
    val refused = b.hasCallTimeout and b.refusesCallTimer
    val call = {
      origin: b.phase,
      epoch: b.halfOpens,
      deadline: b.now + 100,
      predicatePanicked: false,
      settles: 0,
      alive: not(refused),
      timerArmed: b.hasCallTimeout and not(refused),
    }
    val taken = if (b.phase == HalfOpen) { ...b, probeAvailable: false } else b
    val counted = if (refused) { ...taken, unscheduledCalls: taken.unscheduledCalls + 1 } else taken
    { ...counted, calls: counted.calls.append(call) }
  }

  // An open breaker reports the time left on its current reset timeout
  // (`remainingDuration`, :1025-1030), a half-open one zero (:971-972).
  pure def reject(b: Breaker): Breaker = { ...b,
    breakerOpenNotes: b.breakerOpenNotes + 1,
    rejectedTimeout:
      if (b.phase == Open) remainingAfter(b.currentResetTimeout, b.now - b.openedAt)
      else 0,
  }

  pure def settle(b: Breaker, i: int): Breaker = {
    val call = b.calls[i]
    { ...b, calls: b.calls.replaceAt(i, { ...call, settles: call.settles + 1, timerArmed: false }) }
  }

  // Unified completion helper covering both normal body completion and
  // reentrant success-listener failure without duplicating `applyOutcome`.
  pure def completeBodyChoice(b: Breaker, i: int, isErr: bool, defined: bool, reentrant: bool): Breaker = {
    val origin = b.calls[i].origin
    val settled = settle(b, i)
    val judgedFail = b.hasCallTimeout and defined
    val isFail = if (reentrant) true else (if (b.hasCallTimeout) defined else isErr)
    val outcomeOrigin = if (reentrant and not(judgedFail)) b.phase else origin
    val resetAfter = reentrant and not(judgedFail) and origin == Closed
    val addSuccess = if (reentrant) not(judgedFail) else not(isFail)
    val addFailure = not(reentrant) and isErr
    val noted = {
      ...settled,
      failureNotes: if (addFailure) settled.failureNotes + 1 else settled.failureNotes,
      successNotes: if (addSuccess) settled.successNotes + 1 else settled.successNotes,
    }
    applyOutcome(noted, isFail, outcomeOrigin, noted.now, 0, resetAfter)
  }

  // The body completes call `i`: `isErr` is its own failure, `defined` the
  // verdict of `defineFailureFn`.
  pure def completeBody(b: Breaker, i: int, isErr: bool, defined: bool): Breaker =
    completeBodyChoice(b, i, isErr, defined, false)

  // The body of call `i` succeeds, and a success listener fails the breaker
  // inline before the call's own success is applied. A success judged as a
  // failure notifies no success listener.
  pure def completeBodyReentrant(b: Breaker, i: int, defined: bool): Breaker =
    completeBodyChoice(b, i, false, defined, true)

  // The body of call `i` fails, and a failure listener succeeds the breaker
  // inline. With a call timer the failure is judged and counted before the
  // listener runs; without one the listener runs before `callFails`.
  pure def completeBodyFailReentrant(b: Breaker, i: int, defined: bool): Breaker = {
    val origin = b.calls[i].origin
    val settled = settle(b, i)
    if (not(b.hasCallTimeout)) {
      val noted = { ...settled, failureNotes: settled.failureNotes + 1 }
      callFails(callSucceeds(noted, noted.phase), origin)
    } else if (b.mode == NotifiesFailureFirst) {
      val noted = { ...settled, failureNotes: settled.failureNotes + 1, earlyFailureNotes: settled.earlyFailureNotes + 1 }
      val listened = callSucceeds(noted, noted.phase)
      if (defined) callFails(listened, origin)
      else callSucceeds({ ...listened, successNotes: listened.successNotes + 1 }, origin)
    } else {
      val judged =
        if (defined) callFails(settled, origin)
        else callSucceeds({ ...settled, successNotes: settled.successNotes + 1 }, origin)
      callSucceeds({ ...judged, failureNotes: judged.failureNotes + 1 }, judged.phase)
    }
  }

  // Firing one timer leaves every other overdue timer pending.
  pure def atDeadline(b: Breaker, i: int): Breaker =
    if (b.now < b.calls[i].deadline) { ...b, now: b.calls[i].deadline } else b

  pure def completeTimeout(b: Breaker, i: int, defined: bool): Breaker = {
    val origin = b.calls[i].origin
    val settled = settle(atDeadline(b, i), i)
    val noted = {
      ...settled,
      timeoutNotes: settled.timeoutNotes + 1,
      successNotes: if (defined) settled.successNotes else settled.successNotes + 1,
    }
    applyOutcome(noted, defined, origin, noted.now, 0, false)
  }

  pure def initialBreaker(
    maxFailures: int,
    hasCallTimeout: bool,
    refusesCallTimer: bool,
    resetLimit: int,
    backoffFactor: int,
    mode: Mode,
  ): Breaker = {
    mode: mode,
    maxFailures: maxFailures,
    hasCallTimeout: hasCallTimeout,
    refusesCallTimer: refusesCallTimer,
    resetLimit: resetLimit,
    backoffFactor: backoffFactor,
    baseResetTimeout: BASE_RESET_TIMEOUT,
    maxResetTimeout: MAX_RESET_TIMEOUT,
    currentResetTimeout: BASE_RESET_TIMEOUT,
    scheduledResetTimeout: 0,
    phase: Closed,
    failureCount: 0,
    probeAvailable: true,
    resetTimerArmed: false,
    calls: List(),
    opens: 0,
    halfOpens: 0,
    closes: 0,
    breakerOpenNotes: 0,
    successNotes: 0,
    failureNotes: 0,
    timeoutNotes: 0,
    unscheduledCalls: 0,
    resetRefusals: 0,
    backoffOverflowReports: 0,
    earlyFailureNotes: 0,
    earlyTimeoutNotes: 0,
    rejectedTimeout: 0,
    now: 0,
    stall: 0,
    openedAt: 0,
    enteredAt: 0,
    resetNotes: List(),
  }

  action initWith(
    maxFailures: int,
    hasCallTimeout: bool,
    refusesCallTimer: bool,
    resetLimit: int,
    backoffFactor: int,
    mode: Mode,
  ): bool = cb' = initialBreaker(
    maxFailures, hasCallTimeout, refusesCallTimer, resetLimit, backoffFactor, mode
  )

  action initResetOrdering(delay: int, mode: Mode): bool = {
    val b = initialBreaker(1, false, false, MAX_RESET_TIMEOUT, 1, mode)
    cb' = { ...b, baseResetTimeout: delay, currentResetTimeout: delay }
  }

  action initMode(mode: Mode): bool = {
    nondet maxFailures = 1.to(2).oneOf()
    nondet hasCallTimeout = Set(true, false).oneOf()
    nondet refusesCallTimer = Set(true, false).oneOf()
    nondet resetLimit = Set(0, MAX_RESET_TIMEOUT).oneOf()
    nondet backoffFactor = 1.to(2).oneOf()
    initWith(maxFailures, hasCallTimeout, refusesCallTimer, resetLimit, backoffFactor, mode)
  }

  action init = initMode(Fixed)
  action initProbeTwice = initMode(ProbeTwice)
  action initKeepCountOnClose = initMode(KeepCountOnClose)
  action initDoubleSettle = initMode(DoubleSettle)
  action initDropCancelsTimer = initMode(DropCancelsTimer)
  action initArmsRefusedReset = initMode(ArmsRefusedReset)
  action initNotifiesQuietOpen = initMode(NotifiesQuietOpen)
  action initNotifiesFailureFirst = initMode(NotifiesFailureFirst)
  action initStampsBeforeTransition = initMode(StampsBeforeTransition)

  action invoke = {
    val runs = admits(cb.phase, cb.probeAvailable or cb.mode == ProbeTwice)
    all {
      not(runs) or cb.calls.length() < MAX_CALLS,
      cb' = if (runs) admit(cb) else reject(cb),
    }
  }

  action complete(i: int, isErr: bool, defined: bool): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].alive,
    cb.calls[i].settles == 0 or (cb.mode == DoubleSettle and cb.calls[i].settles == 1),
    cb' = completeBody(cb, i, isErr, defined),
  }

  action completeReentrant(i: int, defined: bool): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].alive,
    cb.calls[i].settles == 0,
    cb' = completeBodyReentrant(cb, i, defined),
  }

  action completeFailReentrant(i: int, defined: bool): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].alive,
    cb.calls[i].settles == 0,
    cb' = completeBodyFailReentrant(cb, i, defined),
  }

  action timeout(i: int, defined: bool): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].timerArmed,
    cb' = completeTimeout(cb, i, defined),
  }

  // Run-only. The timeout wins the promise before its listener calls succeed().
  action timeoutReentrant(i: int): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].timerArmed,
    val judged = completeTimeout(cb, i, true)
    val early = { ...cb, earlyTimeoutNotes: cb.earlyTimeoutNotes + 1 }
    cb' = if (cb.mode == NotifiesTimeoutFirst) completeTimeout(callSucceeds(early, cb.phase), i, true)
      else callSucceeds(judged, judged.phase),
  }

  // The judgment fails: it returns `Err`, or panics on a host that catches
  // panics. The executor reports the failure and the probe remains taken.
  action timeoutPanic(i: int): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].timerArmed,
    val b = settle(atDeadline(cb, i), i)
    cb' = { ...b, timeoutNotes: b.timeoutNotes + 1,
      calls: b.calls.replaceAt(i, { ...b.calls[i], predicatePanicked: true }) },
  }

  action dropCall(i: int): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].alive,
    cb.calls[i].settles == 0,
    val call = cb.calls[i]
    cb' = { ...cb, calls: cb.calls.replaceAt(i, {
      ...call,
      alive: false,
      timerArmed: if (cb.mode == DropCancelsTimer) false else call.timerArmed,
    }) },
  }

  action resetTimerFires = all {
    cb.resetTimerArmed,
    val due = cb.enteredAt + cb.scheduledResetTimeout
    cb' = transition({ ...cb, resetTimerArmed: false, now: if (cb.now < due) due else cb.now }, Open, HalfOpen),
  }

  pure def recordResetNote(b: Breaker, notified: Phase): Breaker =
    { ...b, resetNotes: b.resetNotes.append({ notified: notified, readBack: b.phase }) }

  pure def resetWithListener(b: Breaker): Breaker = {
    val halfOpen = transition({ ...b, resetTimerArmed: false }, Open, HalfOpen)
    val noted = recordResetNote(halfOpen, HalfOpen)
    recordResetNote(callSucceeds(noted, noted.phase), Closed)
  }

  // CircuitBreaker.scala:1052-1057, :897-899. A zero-delay reset can run
  // inside the reservation. Its HalfOpen listener calls succeed() before
  // Open's listeners run. Only the named runs exercise this schedule.
  action failWithResetListener = {
    val opened = callFails(cb, cb.phase)
    cb' = if (opened.scheduledResetTimeout > 0) recordResetNote(opened, Open)
      else if (opened.mode == NotifiesOpenBeforeReset) resetWithListener(recordResetNote(opened, Open))
      else recordResetNote(resetWithListener(opened), Open)
  }

  action delayedResetWithListener = all {
    cb.resetTimerArmed,
    cb' = resetWithListener(cb),
  }

  action manualSucceed = cb' = callSucceeds(cb, cb.phase)

  action manualFail = cb' = callFails(cb, cb.phase)

  // `fail()` on a thread held up for `d` after any clock read it made before
  // taking the lock.
  action manualFailStalled(d: int): bool = all {
    d > 0,
    cb' = applyOutcome(cb, true, cb.phase, cb.now + d, d, false),
  }

  action completeInStep(i: int, isErr: bool, defined: bool, reentrant: bool): bool = all {
    0 <= i,
    i < cb.calls.length(),
    cb.calls[i].alive,
    cb.calls[i].settles == 0 or (not(reentrant) and cb.mode == DoubleSettle and cb.calls[i].settles == 1),
    cb' = completeBodyChoice(cb, i, isErr, defined, reentrant),
  }

  action step = {
    nondet i = 0.to(MAX_CALLS - 1).oneOf()
    nondet isErr = Set(true, false).oneOf()
    nondet defined = Set(true, false).oneOf()
    nondet reentrant = Set(true, false).oneOf()
    any {
      invoke,
      completeInStep(i, isErr, defined, reentrant),
      timeout(i, defined),
      dropCall(i),
      resetTimerFires,
      manualSucceed,
      // `manualFail` with the thread held up after its clock read; it covers
      // every state `manualFail` reaches, with the clock moved on.
      manualFailStalled(1),
    }
  }

  pure def probesIn(b: Breaker): int =
    b.calls.foldl(0, (n, c) => if (c.origin == HalfOpen and c.epoch == b.halfOpens) n + 1 else n)

  pure def resolvableProbeIn(b: Breaker): bool =
    b.calls.foldl(false, (found, c) =>
      found or (c.origin == HalfOpen and c.epoch == b.halfOpens and
        (c.predicatePanicked or (c.settles == 0 and (c.alive or c.timerArmed)))))

  // Closed has not reached the limit: reaching it trips the breaker, and
  // entering Closed starts the count again.
  val closedBelowMax = cb.phase == Closed implies cb.failureCount < cb.maxFailures

  // Exactly one reset timer is pending while the breaker is open, none
  // otherwise; none once the scheduler refused one, which leaves the breaker
  // open for good.
  val resetTimerIffOpen = cb.resetTimerArmed == (cb.phase == Open and cb.resetRefusals == 0)

  // A timed call's failure is judged and counted before its failure
  // listeners run, so a listener that re-enters sees the counted failure.
  val failureNotedAfterJudgment = cb.earlyFailureNotes == 0

  // Half-open lets one call of its epoch through, and only once the probe is taken.
  val singleProbe = cb.phase == HalfOpen implies probesIn(cb) == (if (cb.probeAvailable) 0 else 1)

  // The body and the timer settle a call once between them.
  val settledOnce = cb.calls.foldl(true, (ok, c) => ok and c.settles <= 1)

  // A reported predicate panic leaves only manual recovery for a taken probe.
  val probeResolvable =
    (cb.hasCallTimeout and not(cb.refusesCallTimer) and cb.phase == HalfOpen and not(cb.probeAvailable))
      implies resolvableProbeIn(cb)

  // The reset timeout only grows below its maximum, and an opening waits at
  // most the timeout it was scheduled with.
  val resetTimeoutBounded = all {
    cb.currentResetTimeout == cb.baseResetTimeout or cb.currentResetTimeout < cb.maxResetTimeout,
    cb.phase == Open implies cb.scheduledResetTimeout <= cb.currentResetTimeout,
  }

  // The transition listeners are notified once per entered state, in the
  // cycle Closed -> Open -> HalfOpen -> (Closed | Open), except for an
  // opening whose `_enter` threw, which is reported instead.
  val transitionAccounting = {
    val opened = cb.opens + cb.resetRefusals + cb.backoffOverflowReports
    all {
      if (cb.phase == Open) opened == cb.halfOpens + 1 else opened == cb.halfOpens,
      cb.closes <= cb.halfOpens,
    }
  }

  // The breaker records the time it opened and scheduled its reset, so the
  // time left a refusal reports counts down to that reset.
  val openedAtMatchesReset = cb.phase == Open implies cb.openedAt == cb.enteredAt

  val timeoutJudgedFirst = cb.earlyTimeoutNotes == 0

  val inlineOrder = cb.baseResetTimeout != 0 or cb.resetNotes.length() == 0 or cb.resetNotes[0].notified == HalfOpen

  val invariant = all {
    timeoutJudgedFirst,
    inlineOrder,
    closedBelowMax,
    resetTimerIffOpen,
    singleProbe,
    settledOnce,
    probeResolvable,
    transitionAccounting,
    resetTimeoutBounded,
    failureNotedAfterJudgment,
    openedAtMatchesReset,
  }

  action initGrowingBackoff = {
    val b = initialBreaker(1, false, false, 100000, 100000, Fixed)
    cb' = { ...b, maxResetTimeout: 100001 }
  }

  run laterOverflowTest =
    initGrowingBackoff
      .then(manualFail)
      .expect(cb.opens == 1 and cb.currentResetTimeout == 100000 and cb.backoffOverflowReports == 0)
      .then(resetTimerFires)
      .then(manualFail)
      .expect(cb.opens == 1 and cb.scheduledResetTimeout == 100000 and cb.backoffOverflowReports == 1 and invariant)
      .then(resetTimerFires)
      .expect(cb.halfOpens == 2 and invariant)

  run timeoutListenerTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(manualFail)
      .then(invoke)
      .then(timeoutReentrant(0))
      .expect(cb.phase == Open and cb.failureCount == 2 and cb.timeoutNotes == 1 and invariant)

  run panicHoldsProbeTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(timeoutPanic(0))
      .expect(cb.phase == HalfOpen and cb.timeoutNotes == 1 and not(cb.probeAvailable) and invariant)
      .then(invoke)
      .expect(cb.breakerOpenNotes == 1 and cb.calls.length() == 1)
      .then(manualSucceed)
      .expect(cb.phase == Closed and cb.failureCount == 0 and invariant)

  run expiredOpenTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(manualFail)
      .then(timeout(0, true))
      .then(invoke)
      .expect(cb.phase == Open and cb.now == 100 and cb.rejectedTimeout == 0 and cb.breakerOpenNotes == 1 and invariant)

  run bugNotifiesTimeoutFirstTest =
    initWith(2, true, false, 5, 1, NotifiesTimeoutFirst)
      .then(manualFail)
      .then(invoke)
      .then(timeoutReentrant(0))
      .expect(cb.phase == Closed and cb.failureCount == 1 and not(timeoutJudgedFirst))

  run tripsAtMaxFailuresTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(complete(0, true, true))
      .expect(cb.phase == Closed and cb.failureCount == 1 and cb.failureNotes == 1)
      .then(invoke)
      .then(complete(1, true, true))
      .expect(cb.phase == Open and cb.failureCount == 2 and cb.opens == 1 and cb.resetTimerArmed)
      .then(invoke)
      .expect(cb.breakerOpenNotes == 1 and cb.calls.length() == 2 and invariant)

  run successResetsCountTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(complete(0, true, true))
      .then(invoke)
      .then(complete(1, false, false))
      .expect(cb.phase == Closed and cb.failureCount == 0 and cb.successNotes == 1)
      .then(manualFail)
      .then(manualSucceed)
      .expect(cb.failureCount == 0 and invariant)

  run definedVerdictTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(complete(0, false, true))
      .expect(cb.failureCount == 1 and cb.successNotes == 0 and cb.failureNotes == 0)
      .then(invoke)
      .then(complete(1, true, false))
      .expect(cb.failureCount == 0 and cb.successNotes == 1 and cb.failureNotes == 1 and invariant)

  run zeroCallTimeoutIgnoresDefinitionTest =
    initWith(2, false, false, 5, 1, Fixed)
      .then(invoke)
      .then(complete(0, false, true))
      .expect(cb.failureCount == 0 and cb.successNotes == 1)
      .then(invoke)
      .then(complete(1, true, false))
      .expect(cb.failureCount == 1 and cb.failureNotes == 1 and invariant)

  run halfOpenSingleProbeTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(manualFail)
      .expect(cb.phase == Open and cb.failureCount == 1)
      .then(manualSucceed)
      .then(manualFail)
      .expect(cb.phase == Open and cb.opens == 1)
      .then(resetTimerFires)
      .expect(cb.phase == HalfOpen and cb.probeAvailable and cb.halfOpens == 1)
      .then(invoke)
      .then(invoke)
      .expect(cb.calls.length() == 1 and cb.breakerOpenNotes == 1 and not(cb.probeAvailable))
      .then(complete(0, false, false))
      .expect(cb.phase == Closed and cb.closes == 1 and cb.failureCount == 0 and invariant)

  run halfOpenProbeFailureReopensTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(complete(0, true, true))
      .then(resetTimerFires)
      .then(invoke)
      .then(complete(1, true, true))
      .expect(cb.phase == Open and cb.opens == 2 and cb.resetTimerArmed and cb.failureCount == 1 and invariant)

  run callTimeoutCountsFailureTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(timeout(0, true))
      .expect(cb.phase == Open and cb.timeoutNotes == 1 and cb.failureCount == 1 and cb.calls[0].settles == 1)
      .then(resetTimerFires)
      .then(invoke)
      .then(timeout(1, false))
      .expect(cb.phase == Closed and cb.timeoutNotes == 2 and cb.successNotes == 1 and invariant)

  run staleClosedFailureWhileOpenTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(invoke)
      .then(complete(0, true, true))
      .expect(cb.phase == Open and cb.failureCount == 1)
      .then(complete(1, true, true))
      .expect(cb.phase == Open and cb.failureCount == 2 and cb.opens == 1 and invariant)

  run droppedProbeTimesOutTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(dropCall(0))
      .expect(cb.phase == HalfOpen and not(cb.calls[0].alive) and cb.calls[0].timerArmed)
      .then(timeout(0, true))
      .expect(cb.phase == Open and cb.opens == 2 and cb.timeoutNotes == 1 and invariant)

  run staleProbeClosesLaterEpochTest =
    initWith(1, true, false, 5, 1, Fixed)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(manualFail)
      .then(resetTimerFires)
      .expect(cb.phase == HalfOpen and cb.probeAvailable and cb.halfOpens == 2)
      .then(complete(0, false, false))
      .expect(cb.phase == Closed and cb.closes == 1 and invariant)

  run backoffGrowsBelowMaxTest =
    initWith(1, true, false, 5, 2, Fixed)
      .then(manualFail)
      .expect(cb.scheduledResetTimeout == 1 and cb.currentResetTimeout == 2 and remainingAfter(cb.currentResetTimeout, 0) == 2)
      .then(resetTimerFires)
      .then(manualFail)
      .expect(cb.scheduledResetTimeout == 2 and cb.currentResetTimeout == 4)
      .then(resetTimerFires)
      .then(manualFail)
      .expect(cb.scheduledResetTimeout == 4 and cb.currentResetTimeout == 4 and remainingAfter(cb.currentResetTimeout, 5) == 0)
      .then(resetTimerFires)
      .then(manualSucceed)
      .expect(cb.phase == Closed and cb.currentResetTimeout == 1 and invariant)
      .then(manualFail)
      .expect(cb.phase == Open and cb.scheduledResetTimeout == 1 and cb.currentResetTimeout == 2 and invariant)

  run reentrantFailBeforeSuccessTest =
    initWith(2, false, false, 5, 1, Fixed)
      .then(manualFail)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(completeReentrant(0, false))
      .expect(cb.phase == Open and cb.opens == 2 and cb.closes == 0 and cb.successNotes == 1 and invariant)

  run reentrantFailInClosedTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(invoke)
      .then(completeReentrant(0, false))
      .expect(cb.phase == Closed and cb.failureCount == 0 and cb.successNotes == 1)
      .then(invoke)
      .then(completeReentrant(1, true))
      .expect(cb.phase == Closed and cb.failureCount == 1 and cb.successNotes == 1 and invariant)

  run refusedCallTimerSkipsBodyTest =
    initWith(1, true, true, 5, 1, Fixed)
      .then(invoke)
      .expect(cb.unscheduledCalls == 1 and cb.phase == Closed and cb.failureCount == 0 and not(cb.calls[0].alive))
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(invoke)
      .expect(cb.phase == HalfOpen and not(cb.probeAvailable) and cb.unscheduledCalls == 2 and cb.breakerOpenNotes == 1)
      .then(manualSucceed)
      .expect(cb.phase == Closed and cb.closes == 1 and invariant)

  run refusedResetStaysOpenTest =
    initWith(1, false, false, 0, 2, Fixed)
      .then(invoke)
      .then(complete(0, true, true))
      .expect(all {
        cb.phase == Open,
        not(cb.resetTimerArmed),
        cb.resetRefusals == 1,
        cb.scheduledResetTimeout == 0,
        cb.opens == 0,
        cb.currentResetTimeout == 1,
      })
      .then(invoke)
      .expect(cb.rejectedTimeout == 1)
      .then(manualSucceed)
      .expect(cb.phase == Open and cb.breakerOpenNotes == 1 and invariant)

  run laterResetRefusedTest =
    initWith(1, false, false, 1, 2, Fixed)
      .then(manualFail)
      .expect(cb.phase == Open and cb.resetTimerArmed and cb.scheduledResetTimeout == 1 and cb.currentResetTimeout == 2)
      .then(resetTimerFires)
      .then(manualFail)
      .expect(all {
        cb.phase == Open,
        not(cb.resetTimerArmed),
        cb.resetRefusals == 1,
        cb.opens == 1,
        cb.scheduledResetTimeout == 1,
        cb.currentResetTimeout == 2,
        invariant,
      })
      .then(invoke)
      .expect(cb.rejectedTimeout == 2 and cb.breakerOpenNotes == 1)

  run backoffOverflowKeepsResetTest =
    initWith(1, false, false, 5, 10000000000, Fixed)
      .then(manualFail)
      .expect(all {
        cb.phase == Open,
        cb.resetTimerArmed,
        cb.scheduledResetTimeout == 1,
        cb.currentResetTimeout == 1,
        cb.opens == 0,
        cb.backoffOverflowReports == 1,
      })
      .then(resetTimerFires)
      .then(manualFail)
      .expect(cb.phase == Open and cb.halfOpens == 1 and cb.backoffOverflowReports == 2 and cb.opens == 0 and invariant)

  run reentrantSucceedAfterTimedFailureTest =
    initWith(2, true, false, 5, 1, Fixed)
      .then(manualFail)
      .then(invoke)
      .then(completeFailReentrant(0, true))
      .expect(cb.phase == Open and cb.failureCount == 2 and cb.opens == 1 and cb.failureNotes == 1 and invariant)

  run reentrantSucceedBeforeUntimedFailureTest =
    initWith(2, false, false, 5, 1, Fixed)
      .then(manualFail)
      .then(invoke)
      .then(completeFailReentrant(0, true))
      .expect(cb.phase == Closed and cb.failureCount == 1 and cb.opens == 0 and cb.failureNotes == 1 and invariant)

  run stalledOpeningTest =
    initWith(1, false, false, 5, 2, Fixed)
      .then(manualFailStalled(1))
      .expect(all {
        cb.phase == Open,
        cb.now == 1,
        cb.openedAt == 1,
        cb.scheduledResetTimeout == 1,
        cb.currentResetTimeout == 2,
        invariant,
      })
      .then(invoke)
      .expect(cb.rejectedTimeout == 2)
      .then(manualFailStalled(1))
      .then(invoke)
      .expect(cb.now == 2 and cb.rejectedTimeout == 1 and remainingAfter(cb.currentResetTimeout, cb.now - cb.openedAt) == 1)
      .then(resetTimerFires)
      .then(manualFailStalled(1))
      .expect(cb.phase == Open and cb.openedAt == 3 and cb.opens == 2 and invariant)
      .then(invoke)
      .expect(cb.rejectedTimeout == 4 and invariant)

  pure val inlineResetNotes = List(
    { notified: HalfOpen, readBack: HalfOpen },
    { notified: Closed, readBack: Closed },
    { notified: Open, readBack: Closed },
  )

  pure val delayedOpenNote = { notified: Open, readBack: Open }
  pure val openFirstNotes = List(
    delayedOpenNote,
    { notified: HalfOpen, readBack: HalfOpen },
    { notified: Closed, readBack: Closed },
  )

  run inlineResetBeforeOpenNotificationTest =
    initResetOrdering(0, Fixed)
      .then(failWithResetListener)
      .expect(cb.phase == Closed and cb.resetNotes == inlineResetNotes and invariant)

  run delayedResetAfterOpenNotificationTest =
    initResetOrdering(1, Fixed)
      .then(failWithResetListener)
      .expect(cb.phase == Open and cb.resetTimerArmed and cb.resetNotes == List(delayedOpenNote) and invariant)
      .then(delayedResetWithListener)
      .expect(cb.phase == Closed and cb.resetNotes == openFirstNotes and invariant)

  run bugNotifiesOpenBeforeResetTest =
    initResetOrdering(0, NotifiesOpenBeforeReset)
      .then(failWithResetListener)
      .expect(cb.phase == Closed and cb.resetNotes == openFirstNotes and not(inlineOrder))

  run bugProbeTwiceTest =
    initWith(1, true, false, 5, 1, ProbeTwice)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(invoke)
      .expect(not(singleProbe))

  run bugKeepCountOnCloseTest =
    initWith(1, true, false, 5, 1, KeepCountOnClose)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(complete(0, false, false))
      .expect(not(closedBelowMax))

  run bugDoubleSettleTest =
    initWith(2, true, false, 5, 1, DoubleSettle)
      .then(invoke)
      .then(timeout(0, true))
      .then(complete(0, true, true))
      .expect(not(settledOnce))

  run bugDropCancelsTimerTest =
    initWith(1, true, false, 5, 1, DropCancelsTimer)
      .then(manualFail)
      .then(resetTimerFires)
      .then(invoke)
      .then(dropCall(0))
      .expect(not(probeResolvable))

  run bugNotifiesQuietOpenTest =
    initWith(1, false, false, 0, 2, NotifiesQuietOpen)
      .then(manualFail)
      .expect(not(transitionAccounting) and cb.currentResetTimeout == BASE_RESET_TIMEOUT)

  run bugNotifiesFailureFirstTest =
    initWith(2, true, false, 5, 1, NotifiesFailureFirst)
      .then(manualFail)
      .then(invoke)
      .then(completeFailReentrant(0, true))
      .expect(cb.phase == Closed and cb.failureCount == 1 and cb.opens == 0 and not(failureNotedAfterJudgment))

  run bugArmsRefusedResetTest =
    initWith(1, false, false, 0, 1, ArmsRefusedReset)
      .then(manualFail)
      .expect(not(resetTimerIffOpen))

  run bugStampsBeforeTransitionTest =
    initWith(1, false, false, 5, 2, StampsBeforeTransition)
      .then(manualFailStalled(1))
      .expect(cb.phase == Open and cb.openedAt == 0 and cb.enteredAt == 1 and not(openedAtMatchesReset))
      .then(invoke)
      .expect(cb.rejectedTimeout == 1)
}
