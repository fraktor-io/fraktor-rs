// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of receive-timeout look booking for an actor on a
// calling-thread dispatcher (`crates/actor/kernel/src/kernel/executor/timing/receive_timeout_look.rs`,
// #2519).
//
// Apache Pekko v2.0.0:
// - `actor/dungeon/ReceiveTimeout.scala:74-78`: books `scheduleOnce(timeout, self, ReceiveTimeout(timeout))(this.dispatcher)`.
// - `actor/LightArrayRevolverScheduler.scala:403-414`: calls `executionContext.execute(other)` on the timer thread.
// - `testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248`: runs the task inline.
//
// Broken mode (negative control):
// - `SkipCallingThread`: omits calling-thread actors from `runs_without_driving`,
//   so no scheduler look is booked when `drivesItself` is true.
module receive_timeout_calling_thread_impl {
  type Mode = Fixed | SkipCallingThread

  type State = {
    mode: Mode,
    drivesItself: bool,
    timeoutSet: bool,
    lookBooked: bool,
    fired: bool,
  }

  var s: State

  action initWith(mode: Mode, drivesItself: bool): bool =
    s' = {
      mode: mode,
      drivesItself: drivesItself,
      timeoutSet: false,
      lookBooked: false,
      fired: false,
    }

  action init = initWith(Fixed, true)

  action initSkipCallingThread = initWith(SkipCallingThread, true)

  action setTimeout: bool = all {
    not(s.timeoutSet),
    s' = {
      ...s,
      timeoutSet: true,
      lookBooked: s.drivesItself and s.mode != SkipCallingThread,
    },
  }

  action tick: bool = all {
    s.timeoutSet,
    not(s.fired),
    if (s.lookBooked) {
      s' = { ...s, lookBooked: false, fired: true }
    } else {
      s' = s
    },
  }

  action idle: bool = s' = s

  action step = any {
    setTimeout,
    tick,
    idle,
  }

  val bookedWhenSelfDriving =
    (s.drivesItself and s.timeoutSet and not(s.fired)) implies s.lookBooked
  val neverBookedWithoutThreads =
    not(s.drivesItself) implies not(s.lookBooked)
  val invariant = all {
    bookedWhenSelfDriving,
    neverBookedWithoutThreads,
  }

  run callingThreadBooksLookTest =
    initWith(Fixed, true)
      .then(setTimeout)
      .expect(s.lookBooked and not(s.fired) and invariant)
      .then(tick)
      .expect(s.fired and not(s.lookBooked) and invariant)

  run noThreadsDoesNotBookLookTest =
    initWith(Fixed, false)
      .then(setTimeout)
      .expect(not(s.lookBooked) and invariant)

  run skipCallingThreadViolatesInvariantTest =
    initWith(SkipCallingThread, true)
      .then(setTimeout)
      .expect(not(s.lookBooked) and not(bookedWhenSelfDriving) and not(invariant))
}
