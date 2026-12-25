// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of calling-thread actor start with a concurrent send from
// the same sender (`crates/actor/kernel/src/kernel/dispatch/mailbox.rs`,
// `Mailbox::point_and_enqueue_create`, #2908, Apache Pekko v2.0.0
// `actor/.../RepointableActorRef.scala:224-250`,
// `testkit/.../CallingThreadDispatcher.scala:183-191,279-306`):
//   - Thread T sends M1 before start; M1 waits in T's per-thread queue.
//   - Thread P begins starting the actor: takes ownership (`startHeld`),
//     gathers M1 into P's per-thread queue, and sets `started`.
//   - While P holds `startHeld` between gather and run, T attempts to send M2.
//     In Fixed mode, T waits until P finishes running M1 and releases
//     `startHeld`, so handled order is always [1, 2].
//   - In Broken mode (`OvertakeDuringStart`, negative control), T does not wait
//     although P holds `startHeld`, wins `try_schedule`, and handles M2 before P handles
//     M1 (`handled == [2, 1]`), violating `fifoPreserved` and `contractKept`.
module calling_thread_start_order_impl {
  import calling_thread_start_order_rules as contract from "../boundary/calling_thread_start_order_boundary"

  type Mode = Fixed | OvertakeDuringStart

  type State = {
    mode: Mode,
    started: bool,
    startHeld: bool,
    m1Sent: bool,
    m2Sent: bool,
    m2Waiting: bool,
    pQueue: List[int],
    tQueue: List[int],
    handled: List[int],
  }

  var s: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    s' = {
      mode: mode,
      started: false,
      startHeld: false,
      m1Sent: false,
      m2Sent: false,
      m2Waiting: false,
      pQueue: [],
      tQueue: [],
      handled: [],
    },
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  action initOvertakeDuringStart = initWith(OvertakeDuringStart)

  action sendM1BeforeStart: bool = all {
    not(s.started),
    not(s.startHeld),
    not(s.m1Sent),
    s' = { ...s, m1Sent: true, tQueue: s.tQueue.append(1) },
    seen' = seen,
  }

  action startTakeOver: bool = all {
    not(s.started),
    not(s.startHeld),
    s.m1Sent,
    s' = {
      ...s,
      started: true,
      startHeld: true,
      pQueue: s.tQueue,
      tQueue: [],
    },
    seen' = seen,
  }

  action sendM2DuringStart: bool = all {
    s.started,
    not(s.m2Sent),
    s.pQueue.length() > 0,
    if (s.mode == OvertakeDuringStart) {
      val nextHandled = s.handled.append(2)
      all {
        s' = { ...s, m2Sent: true, handled: nextHandled },
        seen' = contract::observe(seen, true),
      }
    } else {
      all {
        s' = { ...s, m2Sent: true, m2Waiting: true, tQueue: s.tQueue.append(2) },
        seen' = contract::observe(seen, false),
      }
    },
  }

  action startRunAndRelease: bool = all {
    s.started,
    s.pQueue.length() > 0,
    s' = {
      ...s,
      startHeld: false,
      m2Waiting: false,
      pQueue: [],
      tQueue: [],
      handled: s.handled.concat(s.pQueue).concat(s.tQueue),
    },
    seen' = seen,
  }

  action idle: bool = all {
    s' = s,
    seen' = seen,
  }

  action step = any {
    sendM1BeforeStart,
    startTakeOver,
    sendM2DuringStart,
    startRunAndRelease,
    idle,
  }

  invariant contractKept = contract::contractHolds(seen)
  val fifoPreserved =
    (s.handled.length() == 0)
      or (s.handled == [1])
      or (s.handled == [1, 2])
  val invariant = all {
    contractKept,
    fifoPreserved,
  }

  run fixedStartPreservesFifoTest =
    initWith(Fixed)
      .then(sendM1BeforeStart)
      .then(startTakeOver)
      .then(sendM2DuringStart)
      .expect(s.m2Waiting and s.startHeld and s.handled == [] and invariant)
      .then(startRunAndRelease)
      .expect(not(s.startHeld) and not(s.m2Waiting) and s.handled == [1, 2] and invariant)

  run overtakeDuringStartBreaksInvariantTest =
    initWith(OvertakeDuringStart)
      .then(sendM1BeforeStart)
      .then(startTakeOver)
      .then(sendM2DuringStart)
      .then(startRunAndRelease)
      .expect(s.handled == [2, 1] and not(fifoPreserved) and not(invariant))
}
