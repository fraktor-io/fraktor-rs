// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-pair: tokio_signal.qnt
// Clean-room specification of how `TokioSignal` (`fraktor-actor-adaptor-tokio`)
// waits, behind the contract in `tokio_signal.qnt`. Each step below is a phase
// inside one `wait` call that no caller can trigger on its own.
//
//   - `wait` creates `Notify::notified()` BEFORE it reads and clears `raised`,
//     so a `notify` racing between the read and parking still wakes it.
//   - `notify` wakes every parked waiter; the first to swap `raised` consumes
//     it and the other parks again and returns `false` at its bound.
//   - When the bounded wait times out, `wait` swaps `raised` once more, so a
//     `notify` at the bound is not lost.
//
// Broken modes, each started by a mutant of `init` (quint-fixtures/tokio_signal_wait.json):
//   LosePreWaitNotify  : fails to arm `notified` before checking `raised`
//   SkipTimeoutRecheck : omits the final `raised.swap(false)` when the wait times out
//   WakeOnlyOneWaiter  : wakes only the first waiter on `notify`, leaving the second unnotified
module tokio_signal_wait {
  type Mode =
    | Fixed
    | LosePreWaitNotify
    | SkipTimeoutRecheck
    | WakeOnlyOneWaiter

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
    }

  action init = initWith(Fixed)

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
      s' = {
        ...s,
        raised: false,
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
        s' = {
          ...s,
          raised: false,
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
      s' = {
        ...s,
        raised: false,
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
      s' = {
        ...s,
        raised: false,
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
        s' = {
          ...s,
          raised: false,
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
      s' = {
        ...s,
        raised: false,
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

  action step = any {
    notify,
    beginWait,
    parkWaiter,
    wakeParked,
    timeoutWaiter,
    beginSecondWait,
    parkSecondWaiter,
    wakeSecondParked,
    timeoutSecondWaiter,
  }

  val noOverConsume = s.consumeCount <= s.raiseCount
  val noLostWakeOnTimeout = not(s.raisedAtFalseReturn)
  val parkedWithRaisedMustHaveNotified =
    ((s.waiter == Parked and s.raised) implies s.hasPendingNotified)
      and ((s.secondWaiter == Parked and s.raised) implies s.secondHasPendingNotified)
      and not(s.missedWaiterNotify)

  val invariant =
    noOverConsume
      and noLostWakeOnTimeout
      and parkedWithRaisedMustHaveNotified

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

  // The run the wake_only_one_waiter mutant replays: the second waiter is not
  // woken, so the run stops at `notify`.
  run twoParkedWaitersThenNotifyTest =
    init
      .then(beginWait)
      .then(parkWaiter)
      .then(beginSecondWait)
      .then(parkSecondWaiter)
      .then(notify)
}
