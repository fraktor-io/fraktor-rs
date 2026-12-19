// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `fraktor-actor-adaptor-tokio` signal
// (`crates/fraktor-actor-adaptor-tokio/src/dispatch.rs`: `TokioSignal`).
//
// Contract (`WakeSignal` + `AsyncWakeSignal`):
//   - `notify` raises the flag (`SeqCst`) and wakes all waiting callers.
//     A `notify` before a `wait`/`wait_async` is not lost.
//   - `wait` / `wait_async` creates `Notify::notified()` BEFORE reading and
//     clearing `raised`, so a `notify` racing between the flag check and
//     parking still wakes the waiter.
//   - Exactly one waiter consumes a raised flag; when two waiters are parked
//     concurrently, `notify` wakes both, and only the first to swap `raised`
//     consumes it while the other observes `false` on timeout.
//   - When `block_until` times out, `wait` performs a final `raised.swap(false)`
//     recheck so a concurrent `notify` at the deadline is not lost.
//
// Broken modes (negative controls):
//   LosePreWaitNotify  : fails to arm `notified` before checking `raised`
//   DoubleConsume      : reads `raised` without lowering it, letting two waits consume one notify
//   SkipTimeoutRecheck : omits final `raised.swap(false)` when `block_until` returns `None`
//   WakeOnlyOneWaiter  : wakes only the first waiter on `notify`, leaving the second waiter unnotified
//   ConsumeOnCancel    : clears `raised` when a parked `wait_async` waiter is dropped/cancelled
module tokio_signal {
  type Mode =
    | Fixed
    | LosePreWaitNotify
    | DoubleConsume
    | SkipTimeoutRecheck
    | WakeOnlyOneWaiter
    | ConsumeOnCancel

  type Waiter =
    | Idle
    | Armed
    | Parked
    | GotTrue
    | GotFalse

  type State = {
    mode: Mode,
    raised: bool,
    hasPendingNotified: bool,
    waiter: Waiter,
    secondHasPendingNotified: bool,
    secondWaiter: Waiter,
    notifyCount: int,
    raiseCount: int,
    consumeCount: int,
    raisedAtFalseReturn: bool,
    missedWaiterNotify: bool,
    consumedOnCancel: bool,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      raised: false,
      hasPendingNotified: false,
      waiter: Idle,
      secondHasPendingNotified: false,
      secondWaiter: Idle,
      notifyCount: 0,
      raiseCount: 0,
      consumeCount: 0,
      raisedAtFalseReturn: false,
      missedWaiterNotify: false,
      consumedOnCancel: false,
    }

  action init = initWith(Fixed)
  action initLosePreWaitNotify = initWith(LosePreWaitNotify)
  action initDoubleConsume = initWith(DoubleConsume)
  action initSkipTimeoutRecheck = initWith(SkipTimeoutRecheck)
  action initWakeOnlyOneWaiter = initWith(WakeOnlyOneWaiter)
  action initConsumeOnCancel = initWith(ConsumeOnCancel)

  action notify = all {
    s.notifyCount < 4,
    val wakesFirst =
      if (s.mode == LosePreWaitNotify and s.waiter == Armed) {
        s.hasPendingNotified
      } else {
        s.hasPendingNotified or s.waiter == Armed or s.waiter == Parked
      }
    val wakesSecond =
      if (s.mode == WakeOnlyOneWaiter) {
        s.secondHasPendingNotified
      } else if (s.mode == LosePreWaitNotify and s.secondWaiter == Armed) {
        s.secondHasPendingNotified
      } else {
        s.secondHasPendingNotified or s.secondWaiter == Armed or s.secondWaiter == Parked
      }
    val firstExpected = s.waiter == Armed or s.waiter == Parked
    val secondExpected = s.secondWaiter == Armed or s.secondWaiter == Parked
    val missedNow =
      (firstExpected and not(wakesFirst))
        or (secondExpected and not(wakesSecond))
    val nextRaiseCount = if (not(s.raised)) s.raiseCount + 1 else s.raiseCount
    s' = {
      ...s,
      raised: true,
      hasPendingNotified: wakesFirst,
      secondHasPendingNotified: wakesSecond,
      notifyCount: s.notifyCount + 1,
      raiseCount: nextRaiseCount,
      missedWaiterNotify: s.missedWaiterNotify or missedNow,
    }
  }

  action beginWait = all {
    s.waiter == Idle or s.waiter == GotTrue or s.waiter == GotFalse,
    if (s.raised) {
      val nextRaised = if (s.mode == DoubleConsume) true else false
      s' = {
        ...s,
        raised: nextRaised,
        hasPendingNotified: false,
        waiter: GotTrue,
        consumeCount: s.consumeCount + 1,
      }
    } else {
      s' = {
        ...s,
        hasPendingNotified: false,
        waiter: Armed,
      }
    }
  }

  action parkWaiter = all {
    s.waiter == Armed,
    if (s.hasPendingNotified) {
      if (s.raised) {
        val nextRaised = if (s.mode == DoubleConsume) true else false
        s' = {
          ...s,
          raised: nextRaised,
          hasPendingNotified: false,
          waiter: GotTrue,
          consumeCount: s.consumeCount + 1,
        }
      } else {
        s' = { ...s, hasPendingNotified: false, waiter: Armed }
      }
    } else {
      s' = { ...s, waiter: Parked }
    }
  }

  action wakeParked = all {
    s.waiter == Parked,
    s.hasPendingNotified,
    if (s.raised) {
      val nextRaised = if (s.mode == DoubleConsume) true else false
      s' = {
        ...s,
        raised: nextRaised,
        hasPendingNotified: false,
        waiter: GotTrue,
        consumeCount: s.consumeCount + 1,
      }
    } else {
      s' = { ...s, hasPendingNotified: false, waiter: Armed }
    }
  }

  action timeoutWaiter = all {
    s.waiter == Parked,
    if (s.mode == SkipTimeoutRecheck) {
      s' = {
        ...s,
        hasPendingNotified: false,
        waiter: GotFalse,
        raisedAtFalseReturn: s.raised,
      }
    } else if (s.raised) {
      s' = {
        ...s,
        raised: false,
        hasPendingNotified: false,
        waiter: GotTrue,
        consumeCount: s.consumeCount + 1,
        raisedAtFalseReturn: false,
      }
    } else {
      s' = {
        ...s,
        hasPendingNotified: false,
        waiter: GotFalse,
        raisedAtFalseReturn: false,
      }
    }
  }

  action beginSecondWait = all {
    s.secondWaiter == Idle or s.secondWaiter == GotTrue or s.secondWaiter == GotFalse,
    if (s.raised) {
      val nextRaised = if (s.mode == DoubleConsume) true else false
      s' = {
        ...s,
        raised: nextRaised,
        secondHasPendingNotified: false,
        secondWaiter: GotTrue,
        consumeCount: s.consumeCount + 1,
      }
    } else {
      s' = {
        ...s,
        secondHasPendingNotified: false,
        secondWaiter: Armed,
      }
    }
  }

  action parkSecondWaiter = all {
    s.secondWaiter == Armed,
    if (s.secondHasPendingNotified) {
      if (s.raised) {
        val nextRaised = if (s.mode == DoubleConsume) true else false
        s' = {
          ...s,
          raised: nextRaised,
          secondHasPendingNotified: false,
          secondWaiter: GotTrue,
          consumeCount: s.consumeCount + 1,
        }
      } else {
        s' = { ...s, secondHasPendingNotified: false, secondWaiter: Armed }
      }
    } else {
      s' = { ...s, secondWaiter: Parked }
    }
  }

  action wakeSecondParked = all {
    s.secondWaiter == Parked,
    s.secondHasPendingNotified,
    if (s.raised) {
      val nextRaised = if (s.mode == DoubleConsume) true else false
      s' = {
        ...s,
        raised: nextRaised,
        secondHasPendingNotified: false,
        secondWaiter: GotTrue,
        consumeCount: s.consumeCount + 1,
      }
    } else {
      s' = { ...s, secondHasPendingNotified: false, secondWaiter: Armed }
    }
  }

  action timeoutSecondWaiter = all {
    s.secondWaiter == Parked,
    if (s.mode == SkipTimeoutRecheck) {
      s' = {
        ...s,
        secondHasPendingNotified: false,
        secondWaiter: GotFalse,
        raisedAtFalseReturn: s.raised,
      }
    } else if (s.raised) {
      s' = {
        ...s,
        raised: false,
        secondHasPendingNotified: false,
        secondWaiter: GotTrue,
        consumeCount: s.consumeCount + 1,
        raisedAtFalseReturn: false,
      }
    } else {
      s' = {
        ...s,
        secondHasPendingNotified: false,
        secondWaiter: GotFalse,
        raisedAtFalseReturn: false,
      }
    }
  }

  action cancelWaiter = all {
    s.waiter == Parked,
    if (s.mode == ConsumeOnCancel and s.raised) {
      s' = {
        ...s,
        raised: false,
        hasPendingNotified: false,
        waiter: Idle,
        consumedOnCancel: true,
      }
    } else {
      s' = {
        ...s,
        hasPendingNotified: false,
        waiter: Idle,
      }
    }
  }

  action step = any {
    notify,
    beginWait,
    parkWaiter,
    wakeParked,
    timeoutWaiter,
    cancelWaiter,
    beginSecondWait,
    parkSecondWaiter,
    wakeSecondParked,
    timeoutSecondWaiter,
  }

  val noOverConsume = s.consumeCount <= s.raiseCount
  val noLostWakeOnTimeout = not(s.raisedAtFalseReturn)
  val cancelDoesNotConsumeSignal = not(s.consumedOnCancel)
  val parkedWithRaisedMustHaveNotified =
    ((s.waiter == Parked and s.raised) implies s.hasPendingNotified)
      and ((s.secondWaiter == Parked and s.raised) implies s.secondHasPendingNotified)
      and not(s.missedWaiterNotify)

  val invariant =
    noOverConsume
      and noLostWakeOnTimeout
      and cancelDoesNotConsumeSignal
      and parkedWithRaisedMustHaveNotified

  run notifyBeforeWaitConsumesOnceTest =
    init
      .then(notify)
      .then(beginWait)
      .then(beginWait)
      .then(parkWaiter)
      .then(timeoutWaiter)
      .expect(s.waiter == GotFalse and s.consumeCount == 1 and invariant)

  run notifyBetweenArmAndParkIsNotLostTest =
    init
      .then(beginWait)
      .then(notify)
      .then(parkWaiter)
      .expect(s.waiter == GotTrue and not(s.raised) and s.consumeCount == 1 and invariant)

  run notifyWhileParkedWakesWaiterTest =
    init
      .then(beginWait)
      .then(parkWaiter)
      .then(notify)
      .then(wakeParked)
      .expect(s.waiter == GotTrue and not(s.raised) and s.consumeCount == 1 and invariant)

  run timeoutRecheckCapturesConcurrentNotifyTest =
    init
      .then(beginWait)
      .then(parkWaiter)
      .then(notify)
      .then(timeoutWaiter)
      .expect(s.waiter == GotTrue and not(s.raised) and s.consumeCount == 1 and invariant)

  run twoParkedWaitersBothWakeAndOneConsumesTest =
    init
      .then(beginWait)
      .then(parkWaiter)
      .then(beginSecondWait)
      .then(parkSecondWaiter)
      .then(notify)
      .then(wakeParked)
      .then(wakeSecondParked)
      .then(parkSecondWaiter)
      .then(timeoutSecondWaiter)
      .expect(s.waiter == GotTrue and s.secondWaiter == GotFalse and s.consumeCount == 1 and invariant)

  run cancelParkedWaiterPreservesSignalForNextWaiterTest =
    init
      .then(beginWait)
      .then(parkWaiter)
      .then(notify)
      .then(cancelWaiter)
      .then(beginWait)
      .expect(s.waiter == GotTrue and not(s.raised) and s.consumeCount == 1 and invariant)

  // Negative controls
  run losePreWaitNotifyViolatesInvariantTest =
    initLosePreWaitNotify
      .then(beginWait)
      .then(notify)
      .then(parkWaiter)
      .expect(s.waiter == Parked and s.raised and not(parkedWithRaisedMustHaveNotified) and not(invariant))

  run doubleConsumeViolatesInvariantTest =
    initDoubleConsume
      .then(notify)
      .then(beginWait)
      .then(beginWait)
      .expect(s.consumeCount == 2 and not(noOverConsume) and not(invariant))

  run skipTimeoutRecheckViolatesInvariantTest =
    initSkipTimeoutRecheck
      .then(beginWait)
      .then(parkWaiter)
      .then(notify)
      .then(timeoutWaiter)
      .expect(s.waiter == GotFalse and s.raised and not(noLostWakeOnTimeout) and not(invariant))

  run wakeOnlyOneWaiterViolatesInvariantTest =
    initWakeOnlyOneWaiter
      .then(beginWait)
      .then(parkWaiter)
      .then(beginSecondWait)
      .then(parkSecondWaiter)
      .then(notify)
      .expect(s.hasPendingNotified and not(s.secondHasPendingNotified) and not(parkedWithRaisedMustHaveNotified) and not(invariant))

  run consumeOnCancelViolatesInvariantTest =
    initConsumeOnCancel
      .then(beginWait)
      .then(parkWaiter)
      .then(notify)
      .then(cancelWaiter)
      .expect(not(s.raised) and s.consumedOnCancel and not(cancelDoesNotConsumeSignal) and not(invariant))
}
