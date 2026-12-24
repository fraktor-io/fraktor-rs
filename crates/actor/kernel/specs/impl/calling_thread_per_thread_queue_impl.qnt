// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of per-thread calling-thread mailbox queues with two
// sending threads (`crates/actor/kernel/src/kernel/dispatch/calling_thread/per_thread_queue.rs`,
// `crates/actor/kernel/src/kernel/dispatch/calling_thread/lock.rs`,
// #2613, #2399, Apache Pekko v2.0.0 `testkit/.../CallingThreadDispatcher.scala:117-133`,
// `:209-221`, `:232-246`, `:308-338`, `:349-376`):
//   - Each sending thread (1, 2) enqueues into its own queue.
//   - While thread 1 holds `ctdLock` and runs the actor, thread 2's send
//     enqueues into queue 2, registers a host `CompletionSignal` waiter
//     (`waiterRegistered`), and blocks in `wait_for_release` instead of
//     returning early.
//   - When thread 1 finishes its own queue and calls `release` (`t1Release`),
//     it drains registered waiters and notifies thread 2 (`waiterNotified`),
//     without stealing queue 2.
//   - Thread 2 wakes (`t2WakeAndProcess`), acquires `ctdLock`, and handles
//     queue 2 on thread 2.
//   - When suspended, both threads' sends enqueue and return; `resume` on
//     thread 1 gathers queue 2 into queue 1 and handles all messages on thread 1.
//
// Broken modes (negative controls):
//   - `OneSharedQueue`: thread 2's send returns immediately while thread 1
//     runs, and thread 1 handles thread 2's message on thread 1.
//   - `SpinOnly`: thread 2 waits via spin-loop fallback without registering a
//     `CompletionSignal` waiter (`waiterRegistered` remains false).
//   - `LostNotification`: thread 1 releases `ctdLock` and clears registered
//     waiters without notifying thread 2 (`waiterNotified` remains false).
module calling_thread_per_thread_queue_impl {
  import calling_thread_per_thread_queue_rules as contract from "../boundary/calling_thread_per_thread_queue_boundary"

  type Mode = Fixed | OneSharedQueue | SpinOnly | LostNotification

  type State = {
    mode: Mode,
    suspended: bool,
    t1Running: bool,
    t2Waiting: bool,
    t2ReturnedEarly: bool,
    waiterRegistered: bool,
    waiterNotified: bool,
    q1: int,
    q2: int,
    handledByT1: int,
    handledByT2: int,
  }

  var s: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    s' = {
      mode: mode,
      suspended: false,
      t1Running: false,
      t2Waiting: false,
      t2ReturnedEarly: false,
      waiterRegistered: false,
      waiterNotified: false,
      q1: 0,
      q2: 0,
      handledByT1: 0,
      handledByT2: 0,
    },
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  action initOneSharedQueue = initWith(OneSharedQueue)

  action initSpinOnly = initWith(SpinOnly)

  action initLostNotification = initWith(LostNotification)

  action t1StartSend: bool = all {
    not(s.suspended),
    not(s.t1Running),
    not(s.t2Waiting),
    s.handledByT1 + s.handledByT2 < 2,
    s' = { ...s, t1Running: true, q1: s.q1 + 1 },
    seen' = seen,
  }

  action t2SendWhileT1Runs: bool = all {
    s.t1Running,
    not(s.t2Waiting),
    s.q2 == 0,
    if (s.mode == OneSharedQueue) {
      all {
        s' = { ...s, q1: s.q1 + 1, t2ReturnedEarly: true },
        seen' = contract::observe(seen, true),
      }
    } else if (s.mode == SpinOnly) {
      all {
        s' = { ...s, q2: s.q2 + 1, t2Waiting: true, waiterRegistered: false },
        seen' = contract::observe(seen, false),
      }
    } else {
      all {
        s' = { ...s, q2: s.q2 + 1, t2Waiting: true, waiterRegistered: true },
        seen' = contract::observe(seen, false),
      }
    },
  }

  action t1Release: bool = all {
    s.t1Running,
    if (s.t2Waiting) {
      val notified =
        if (s.mode == LostNotification or s.mode == SpinOnly) false
        else s.waiterRegistered
      s' = {
        ...s,
        t1Running: false,
        q1: 0,
        handledByT1: s.handledByT1 + s.q1,
        waiterRegistered: false,
        waiterNotified: notified,
      }
    } else {
      s' = {
        ...s,
        t1Running: false,
        q1: 0,
        handledByT1: s.handledByT1 + s.q1,
      }
    },
    seen' = seen,
  }

  action t2WakeAndProcess: bool = all {
    not(s.t1Running),
    s.t2Waiting,
    s.waiterNotified,
    s' = {
      ...s,
      t2Waiting: false,
      waiterNotified: false,
      q2: 0,
      handledByT2: s.handledByT2 + s.q2,
    },
    seen' = seen,
  }

  action suspendActor: bool = all {
    not(s.suspended),
    not(s.t1Running),
    not(s.t2Waiting),
    s' = { ...s, suspended: true },
    seen' = seen,
  }

  action sendWhileSuspended(thread: int): bool = all {
    s.suspended,
    s.q1 + s.q2 < 2,
    if (thread == 1) {
      s' = { ...s, q1: s.q1 + 1 }
    } else {
      s' = { ...s, q2: s.q2 + 1 }
    },
    seen' = seen,
  }

  action resumeOnT1: bool = all {
    s.suspended,
    s' = {
      ...s,
      suspended: false,
      q1: 0,
      q2: 0,
      handledByT1: s.handledByT1 + s.q1 + s.q2,
    },
    seen' = seen,
  }

  action idle: bool = all {
    s' = s,
    seen' = seen,
  }

  action sendWhileSuspendedT1: bool = sendWhileSuspended(1)

  action sendWhileSuspendedT2: bool = sendWhileSuspended(2)

  action step = any {
    t1StartSend,
    t2SendWhileT1Runs,
    t1Release,
    t2WakeAndProcess,
    suspendActor,
    sendWhileSuspendedT1,
    sendWhileSuspendedT2,
    resumeOnT1,
    idle,
  }

  invariant contractKept = contract::contractHolds(seen)
  val neverReturnsEarly = not(s.t2ReturnedEarly)
  val waiterUsesSignal = not(s.t1Running and s.t2Waiting) or s.waiterRegistered
  val noLostNotification = not(not(s.t1Running) and s.t2Waiting) or s.waiterNotified
  val invariant = all {
    contractKept,
    neverReturnsEarly,
    waiterUsesSignal,
    noLostNotification,
  }

  run twoThreadsKeepOwnQueuesTest =
    initWith(Fixed)
      .then(t1StartSend)
      .then(t2SendWhileT1Runs)
      .expect(s.t2Waiting and s.waiterRegistered and not(s.waiterNotified) and not(s.t2ReturnedEarly) and invariant)
      .then(t1Release)
      .expect(not(s.t1Running) and s.t2Waiting and not(s.waiterRegistered) and s.waiterNotified and s.handledByT1 == 1 and s.handledByT2 == 0 and invariant)
      .then(t2WakeAndProcess)
      .expect(not(s.t1Running) and not(s.t2Waiting) and not(s.waiterNotified) and s.handledByT1 == 1 and s.handledByT2 == 1 and invariant)

  run suspendedResumeGathersAllTest =
    initWith(Fixed)
      .then(suspendActor)
      .then(sendWhileSuspended(1))
      .then(sendWhileSuspended(2))
      .then(resumeOnT1)
      .expect(not(s.suspended) and s.handledByT1 == 2 and s.handledByT2 == 0 and invariant)

  run oneSharedQueueViolatesInvariantTest =
    initWith(OneSharedQueue)
      .then(t1StartSend)
      .then(t2SendWhileT1Runs)
      .expect(s.t2ReturnedEarly and not(invariant))

  run spinOnlyViolatesInvariantTest =
    initWith(SpinOnly)
      .then(t1StartSend)
      .then(t2SendWhileT1Runs)
      .expect(s.t2Waiting and not(s.waiterRegistered) and not(waiterUsesSignal) and not(invariant))

  run lostNotificationViolatesInvariantTest =
    initWith(LostNotification)
      .then(t1StartSend)
      .then(t2SendWhileT1Runs)
      .then(t1Release)
      .expect(not(s.t1Running) and s.t2Waiting and not(s.waiterNotified) and not(noLostNotification) and not(invariant))
}
