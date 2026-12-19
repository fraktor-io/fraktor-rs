// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification of the one-shot completion signal the
// standard library's host makes for a typed extension registration (#2598):
//   - `StdExecutionHost::new_completion_signal`
//     (`crates/fraktor-actor-adaptor-std/src/host.rs`) returns a
//     `CondvarCompletionSignal`
//     (`crates/fraktor-actor-adaptor-std/src/condvar/completion_signal.rs`).
//   - `CompletionSignal` (`crates/fraktor-actor-port/src/completion_signal.rs`):
//     a notification sent before the wait is retained, and once notified the
//     signal stays ready, since the operation's completion is permanent. A
//     wait has no deadline.
//
// Rust-specific transitions:
//   (1) in-flight : a waiter blocked on one thread while another thread
//       notifies.
//   (2) deferred callback : a notification that lands before anyone waits.
//   (3) re-entry : a later wait on a signal that already woke a waiter.
//
// Broken modes (negative controls):
//   ForgetEarlyNotify : (2) a notification before the wait is lost
//   OneShotWake       : (3) the first wait consumes the notification
//   WakeWithoutNotify : (1) a wait returns before any notification
module std_completion_signal {
  type Mode =
    | Fixed
    | ForgetEarlyNotify
    | OneShotWake
    | WakeWithoutNotify

  type State = {
    mode: Mode,
    latched: bool,
    notifies: int,
    waiting: bool,
    returned: int,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = { mode: mode, latched: false, notifies: 0, waiting: false, returned: 0 }

  action init = initWith(Fixed)

  // One thread notifies; a blocked waiter wakes and returns.
  action notify = all {
    s.notifies < 3,
    val latched = s.waiting or s.mode != ForgetEarlyNotify
    s' = { ...s,
      latched: latched,
      notifies: s.notifies + 1,
      waiting: false,
      returned: if (s.waiting) s.returned + 1 else s.returned,
    },
  }

  // A new thread waits; it returns at once if the signal is ready.
  action beginWait = all {
    not(s.waiting),
    s.returned < 3,
    val ready = s.latched or s.mode == WakeWithoutNotify
    val consumed = s.mode == OneShotWake and ready
    s' = { ...s,
      latched: s.latched and not(consumed),
      waiting: not(ready),
      returned: if (ready) s.returned + 1 else s.returned,
    },
  }

  action idle = s' = s

  action step = any { notify, beginWait, idle }

  // (1) a wait returns only after a notification.
  val returnsOnlyAfterNotify = s.returned > 0 implies s.notifies > 0
  // (2) (3) once notified, no wait blocks.
  val notifiedNeverBlocks = s.notifies > 0 implies not(s.waiting)

  val invariant = returnsOnlyAfterNotify and notifiedNeverBlocks

  run waitBlocksUntilNotifyTest =
    initWith(Fixed)
      .then(beginWait)
      .expect(s.waiting and s.returned == 0 and invariant)
      .then(notify)
      .expect(not(s.waiting) and s.returned == 1 and invariant)

  run notifyBeforeWaitIsKeptTest =
    initWith(Fixed)
      .then(notify)
      .then(beginWait)
      .expect(not(s.waiting) and s.returned == 1 and invariant)

  run laterWaitsReturnTest =
    initWith(Fixed)
      .then(beginWait)
      .then(notify)
      .then(beginWait)
      .then(beginWait)
      .expect(not(s.waiting) and s.returned == 3 and invariant)

  // Negative controls
  run forgetEarlyNotifyViolatesInvariantTest =
    initWith(ForgetEarlyNotify)
      .then(notify)
      .then(beginWait)
      .expect(s.waiting and not(notifiedNeverBlocks) and not(invariant))

  run oneShotWakeViolatesInvariantTest =
    initWith(OneShotWake)
      .then(notify)
      .then(beginWait)
      .then(beginWait)
      .expect(s.waiting and not(notifiedNeverBlocks) and not(invariant))

  run wakeWithoutNotifyViolatesInvariantTest =
    initWith(WakeWithoutNotify)
      .then(beginWait)
      .expect(s.returned == 1 and not(returnsOnlyAfterNotify) and not(invariant))
}
