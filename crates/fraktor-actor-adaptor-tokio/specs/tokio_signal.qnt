// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-pair: tokio_signal_wait.qnt
// Clean-room specification of `TokioSignal` (`fraktor-actor-adaptor-tokio`) as
// a caller of `WakeSignal` and `AsyncWakeSignal` sees it. The caller notifies,
// waits with a bound (`wait`), awaits (`wait_async`), and may drop a pending
// `wait_async` future. What it observes is what each wait returns.
//
// Contract:
//   - A notify before a wait is not lost: the next wait returns `true` at once.
//   - One notify is consumed by one wait: the wait after it blocks and returns
//     `false` at its bound.
//   - A notify while a wait is blocked makes that wait return `true`. With
//     two waits blocked, one returns `true` and the other `false` at its
//     bound; which one is not part of the contract.
//   - Dropping a pending `wait_async` future leaves the notify for the next
//     wait.
//
// How `wait` arms its notification before it reads the flag, wakes every
// parked waiter, and rechecks the flag at its bound is the mechanism specified
// in `tokio_signal_wait.qnt`.
//
// Mutants (quint-fixtures/tokio_signal.json):
//   double_consume    : a wait returns `true` without lowering the flag
//   consume_on_cancel : dropping a pending `wait_async` lowers the flag
module tokio_signal {
  // A notify no wait has consumed yet.
  var raised: bool
  // `wait` calls that have not returned, and whether a polled `wait_async`
  // future is pending.
  var blocked: int
  var pending: bool
  // Waits that returned `true` and `false`, and notifies that found the flag
  // low.
  var trues: int
  var falses: int
  var raises: int

  action init = all {
    raised' = false,
    blocked' = 0,
    pending' = false,
    trues' = 0,
    falses' = 0,
    raises' = 0,
  }

  action notify = all {
    raises < 3,
    raised' = true,
    blocked' = blocked,
    pending' = pending,
    trues' = trues,
    falses' = falses,
    raises' = if (raised) raises else raises + 1,
  }

  action beginWait = all {
    blocked < 2,
    not(pending),
    if (raised) all {
      raised' = false,
      blocked' = blocked,
      trues' = trues + 1,
    } else all {
      raised' = raised,
      blocked' = blocked + 1,
      trues' = trues,
    },
    pending' = pending,
    falses' = falses,
    raises' = raises,
  }

  action wake = all {
    blocked > 0,
    raised,
    raised' = false,
    blocked' = blocked - 1,
    pending' = pending,
    trues' = trues + 1,
    falses' = falses,
    raises' = raises,
  }

  action timeout = all {
    blocked > 0,
    not(raised),
    raised' = raised,
    blocked' = blocked - 1,
    pending' = pending,
    trues' = trues,
    falses' = falses + 1,
    raises' = raises,
  }

  action beginWaitAsync = all {
    blocked == 0,
    not(pending),
    not(raised),
    raised' = raised,
    blocked' = blocked,
    pending' = true,
    trues' = trues,
    falses' = falses,
    raises' = raises,
  }

  action cancel = all {
    pending,
    raised' = raised,
    blocked' = blocked,
    pending' = false,
    trues' = trues,
    falses' = falses,
    raises' = raises,
  }

  action step = any { notify, beginWait, wake, timeout, beginWaitAsync, cancel }

  val noOverConsume = trues <= raises
  val noLostNotify = raised == (trues < raises)
  val invariant = noOverConsume and noLostNotify

  run notifyBeforeWaitConsumesOnceTest =
    init
      .then(notify)
      .then(beginWait)
      .then(beginWait)
      .then(timeout)
      .expect(trues == 1 and falses == 1 and blocked == 0 and invariant)

  run notifyWhileBlockedWakesWaiterTest =
    init
      .then(beginWait)
      .then(notify)
      .then(wake)
      .expect(trues == 1 and blocked == 0 and invariant)

  run twoBlockedWaitsConsumeOneNotifyTest =
    init
      .then(beginWait)
      .then(beginWait)
      .then(notify)
      .then(wake)
      .then(timeout)
      .expect(trues == 1 and falses == 1 and blocked == 0 and invariant)

  run cancelPendingWaitKeepsNotifyTest =
    init
      .then(beginWaitAsync)
      .then(notify)
      .then(cancel)
      .then(beginWait)
      .expect(trues == 1 and not(pending) and invariant)

  // The run the double_consume mutant replays: with the flag left high, the
  // second wait returns `true` instead of blocking, so `timeout` cannot follow.
  run notifyThenTwoWaitsTest =
    init
      .then(notify)
      .then(beginWait)
      .then(beginWait)
}
