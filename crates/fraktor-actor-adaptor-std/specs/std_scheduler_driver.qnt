// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `RevolverSchedulerDriver`
// (`crates/fraktor-actor-adaptor-std/src/scheduler.rs`), the thread that
// drives a scheduler's wheel through the `SchedulerTick` port (#2176).
//
// Contract:
//   - The driver thread calls `next_tick` again after `Advanced`, sleeps for
//     the time `Sleep` names, and ends on `Stopped` or once closed.
//   - `close` closes the scheduler, wakes a sleeping driver at once and waits
//     for the thread to end. A second `close` is the same as one.
//   - Dropping the driver closes it, also when the last handle is dropped on
//     the driver thread itself, inside a tick.
//
// Rust-specific transitions:
//   (1) in-flight : `close` while a tick is running waits for that tick.
//   (2) shutdown while waiting : `close` while the driver sleeps.
//   (3) re-entry : the driver's `Drop` runs on its own thread, from inside
//       `next_tick`.
//
// Broken modes (negative controls):
//   CloseSkipsJoin   : (1) `close` returns while the tick still runs
//   MissedWakeOnClose: (2) `close` leaves a sleeping driver asleep
//   JoinSelfOnDrop   : (3) a `Drop` on the driver thread waits for itself
module std_scheduler_driver {
  type Mode =
    | Fixed
    | CloseSkipsJoin
    | MissedWakeOnClose
    | JoinSelfOnDrop

  type Phase =
    | Ticking
    | Sleeping
    | Exited
    | Deadlocked

  type Closer =
    | NoCloser
    | CloserWaiting
    | CloserReturned

  type State = {
    mode: Mode,
    phase: Phase,
    closed: bool,
    ticks: int,
    closes: int,
    closer: Closer,
    released: bool,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = { mode: mode, phase: Ticking, closed: false, ticks: 1, closes: 0, closer: NoCloser, released: false }

  action init = initWith(Fixed)
  action initCloseSkipsJoin = initWith(CloseSkipsJoin)
  action initMissedWakeOnClose = initWith(MissedWakeOnClose)
  action initJoinSelfOnDrop = initWith(JoinSelfOnDrop)

  // The tick in flight ends: a closed scheduler reports `Stopped`.
  def stopped(st: State): State =
    { ...st, phase: Exited, closer: if (st.closer == NoCloser) NoCloser else CloserReturned }

  action tickAdvanced = all {
    s.phase == Ticking,
    s.ticks < 4,
    if (s.closed) s' = stopped(s) else s' = { ...s, ticks: s.ticks + 1 },
  }

  action tickSleep = all {
    s.phase == Ticking,
    if (s.closed) s' = stopped(s) else s' = { ...s, phase: Sleeping },
  }

  action closeDriver = all {
    s.closer == NoCloser,
    not(s.released),
    val closing = { ...s, closed: true, closes: s.closes + 1 }
    if (s.phase == Sleeping and s.mode == MissedWakeOnClose)
      s' = { ...closing, closer: CloserWaiting }
    else if (s.phase == Sleeping or s.phase == Exited)
      s' = { ...closing, phase: Exited, closer: CloserReturned }
    else if (s.mode == CloseSkipsJoin)
      s' = { ...closing, closer: CloserReturned }
    else
      s' = { ...closing, closer: CloserWaiting },
  }

  action closeAgain = all {
    s.closer == CloserReturned,
    s.phase == Exited,
    s.closes < 3,
    s' = { ...s, closes: s.closes + 1 },
  }

  // The replay hands its handle to the tick, which drops the last one.
  action dropInTick = all {
    s.phase == Ticking,
    not(s.closed),
    s.closer == NoCloser,
    if (s.mode == JoinSelfOnDrop)
      s' = { ...s, closed: true, closes: s.closes + 1, released: true, phase: Deadlocked }
    else
      s' = { ...s, closed: true, closes: s.closes + 1, released: true, phase: Exited },
  }

  action idle = s' = s

  action step = any {
    tickAdvanced,
    tickSleep,
    closeDriver,
    closeAgain,
    dropInTick,
    idle,
  }

  // (1) `close` returns only once the driver thread has ended.
  val closeWaitsForThread =
    s.closer == CloserReturned implies s.phase == Exited
  // (2) a closed driver never stays asleep.
  val closedDriverDoesNotSleep =
    s.closed implies s.phase != Sleeping
  // (3) a drop on the driver thread never waits for itself.
  val dropOnDriverThreadEnds =
    s.phase != Deadlocked
  val closedOnlyByClose =
    s.closed iff s.closes > 0

  val invariant =
    closeWaitsForThread
      and closedDriverDoesNotSleep
      and dropOnDriverThreadEnds
      and closedOnlyByClose

  run advancedTicksAgainTest =
    initWith(Fixed)
      .then(tickAdvanced)
      .then(tickAdvanced)
      .then(tickSleep)
      .expect(s.phase == Sleeping and s.ticks == 3 and invariant)

  run closeWakesSleepingDriverTest =
    initWith(Fixed)
      .then(tickSleep)
      .then(closeDriver)
      .then(closeAgain)
      .expect(s.phase == Exited and s.closer == CloserReturned and s.closes == 2 and invariant)

  run closeWaitsForTickInFlightTest =
    initWith(Fixed)
      .then(tickAdvanced)
      .then(closeDriver)
      .then(tickAdvanced)
      .expect(s.phase == Exited and s.closer == CloserReturned and invariant)

  run dropOnDriverThreadEndsTest =
    initWith(Fixed)
      .then(tickAdvanced)
      .then(dropInTick)
      .expect(s.phase == Exited and s.closes == 1 and invariant)

  // Negative controls
  run closeSkipsJoinViolatesInvariantTest =
    initWith(CloseSkipsJoin)
      .then(closeDriver)
      .expect(s.phase == Ticking and not(closeWaitsForThread) and not(invariant))

  run missedWakeOnCloseViolatesInvariantTest =
    initWith(MissedWakeOnClose)
      .then(tickSleep)
      .then(closeDriver)
      .expect(s.phase == Sleeping and not(closedDriverDoesNotSleep) and not(invariant))

  run joinSelfOnDropViolatesInvariantTest =
    initWith(JoinSelfOnDrop)
      .then(dropInTick)
      .expect(s.phase == Deadlocked and not(dropOnDriverThreadEnds) and not(invariant))
}
