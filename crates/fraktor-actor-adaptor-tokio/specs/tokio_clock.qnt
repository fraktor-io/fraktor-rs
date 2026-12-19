// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for the clock of a Tokio runtime
// (`crates/fraktor-actor-adaptor-tokio/src/time.rs`: `TokioClock`) (#2176).
//
// Contract (from the port `Clock` of `fraktor-actor-port` and the crate's
// port rules):
//   - `monotonic()` reports the time elapsed since the clock's epoch. Pekko
//     reads `System.nanoTime` for the restart window of a supervisor
//     (`withinTimeRange`); only elapsed durations matter, so the epoch is the
//     clock's own (here: the instant it is created).
//   - The adaptor supplies the system clock: the clock of the runtime the
//     system runs on. A test pauses that runtime's clock and drives it by
//     hand, so the reading moves only as the runtime's time moves.
//   - The ports are synchronous and need no runtime to run: any thread reads
//     the clock, a thread outside every runtime included.
//
// Rust-specific transitions:
//   (1) in-flight : a task of the runtime sleeps; the paused runtime moves its
//       own time to the sleep's deadline while the sleep is in flight, and the
//       task reads the clock when it wakes.
//   (2) dropped before completion : the runtime is dropped while the clock is
//       still alive; a later read neither panics nor moves.
//   (3) re-entry : the clock is read from inside the context of another
//       runtime (its `block_on`), whose time differs; the reading is still the
//       own runtime's.
//
// Broken modes (negative controls):
//   StdClock         : (1) reads the process's monotonic clock, which does not
//                      follow the paused runtime
//   NeedsLiveRuntime : (2) reading needs the runtime alive and panics after it
//                      is dropped
//   AmbientClock     : (3) reads the clock of whatever runtime the caller is
//                      in, not its own
module tokio_clock {
  type Mode =
    | Fixed
    | StdClock
    | NeedsLiveRuntime
    | AmbientClock

  type Context =
    | NoRead
    | Outside
    | InOwnTask
    | InOtherRuntime

  type Reading =
    | Unread
    | Elapsed(int)
    | Panicked

  type State = {
    mode: Mode,
    created: bool,
    epoch: int,
    // The paused time of the clock's own runtime, in seconds since it started.
    ownTime: int,
    // The paused time of another runtime the caller may be in.
    otherTime: int,
    dropped: bool,
    context: Context,
    reading: Reading,
    // What the last read should have reported: the own runtime's elapsed time.
    truth: int,
    // The highest reading before the last read.
    highest: int,
  }

  pure val LIMIT = 4

  var s: State

  action initWith(mode: Mode): bool =
    s' = { mode: mode, created: false, epoch: 0, ownTime: 0, otherTime: 0, dropped: false,
           context: NoRead, reading: Unread, truth: 0, highest: 0 }

  action init = initWith(Fixed)
  action initStdClock = initWith(StdClock)
  action initNeedsLiveRuntime = initWith(NeedsLiveRuntime)
  action initAmbientClock = initWith(AmbientClock)

  pure def elapsedOf(r: Reading): int =
    match r {
      | Elapsed(v) => v
      | _ => 0
    }

  // What a read in `ctx` reports in the state `st`.
  pure def observe(st: State, ctx: Context): Reading =
    val own = st.ownTime - st.epoch
    if (st.mode == StdClock)
      Elapsed(0)
    else if (st.mode == NeedsLiveRuntime and st.dropped)
      Panicked
    else if (st.mode == AmbientClock and ctx == Outside)
      Panicked
    else if (st.mode == AmbientClock and ctx == InOtherRuntime)
      Elapsed(st.otherTime)
    else
      Elapsed(own)

  pure def read(st: State, ctx: Context): State =
    val r = observe(st, ctx)
    val before = if (elapsedOf(st.reading) > st.highest) elapsedOf(st.reading) else st.highest
    { ...st, context: ctx, reading: r, truth: st.ownTime - st.epoch, highest: before }

  action createClock = all {
    not(s.created),
    not(s.dropped),
    s' = { ...s, created: true, epoch: s.ownTime },
  }

  action advance(n: int): bool = all {
    not(s.dropped),
    s.ownTime + n <= LIMIT,
    s' = { ...s, ownTime: s.ownTime + n },
  }

  action advanceOther(n: int): bool = all {
    s.otherTime + n <= LIMIT,
    s' = { ...s, otherTime: s.otherTime + n },
  }

  // (1) A task of the own runtime sleeps `n`; the paused runtime moves its
  // time to the deadline, and the task reads the clock when it wakes.
  action sleepOnRuntime(n: int): bool = all {
    s.created,
    not(s.dropped),
    s.ownTime + n <= LIMIT,
    s' = read({ ...s, ownTime: s.ownTime + n }, InOwnTask),
  }

  action readOutside = all {
    s.created,
    s' = read(s, Outside),
  }

  // (3) Read from inside the `block_on` of the other runtime.
  action readInOther = all {
    s.created,
    s' = read(s, InOtherRuntime),
  }

  // (2) The own runtime is dropped while the clock lives on.
  action dropRuntime = all {
    not(s.dropped),
    s' = { ...s, dropped: true },
  }

  action step = any {
    createClock,
    nondet n = oneOf(Set(1, 2))
    any { advance(n), advanceOther(n), sleepOnRuntime(n) },
    readOutside,
    readInOther,
    dropRuntime,
  }

  // (1) a read on the own runtime or outside every runtime reports the own
  // runtime's time.
  val followsOwnRuntime =
    (s.context == Outside or s.context == InOwnTask)
      implies (s.reading == Elapsed(s.truth) or s.reading == Panicked)
  // (2) reading never needs a live runtime.
  val readableWithoutRuntime =
    s.reading != Panicked
  // (3) the runtime the caller is in does not change the reading.
  val ignoresAmbientRuntime =
    s.context == InOtherRuntime implies s.reading == Elapsed(s.truth)
  // The port's own promise: a reading never goes back.
  val monotonic =
    s.reading == Panicked or elapsedOf(s.reading) >= s.highest

  val invariant =
    followsOwnRuntime
      and readableWithoutRuntime
      and ignoresAmbientRuntime
      and monotonic

  run pausedClockMovesOnlyWithAdvanceTest =
    initWith(Fixed)
      .then(createClock)
      .then(readOutside)
      .then(advance(2))
      .then(readOutside)
      .expect(s.reading == Elapsed(2) and invariant)

  run epochIsTheCreationInstantTest =
    initWith(Fixed)
      .then(advance(1))
      .then(createClock)
      .then(readOutside)
      .then(advance(2))
      .then(readOutside)
      .expect(s.reading == Elapsed(2) and invariant)

  run inFlightSleepMovesTheClockTest =
    initWith(Fixed)
      .then(createClock)
      .then(sleepOnRuntime(2))
      .then(readOutside)
      .expect(s.reading == Elapsed(2) and invariant)

  run readableAfterRuntimeDropTest =
    initWith(Fixed)
      .then(createClock)
      .then(advance(1))
      .then(dropRuntime)
      .then(readOutside)
      .then(readOutside)
      .expect(s.reading == Elapsed(1) and invariant)

  run readInsideOtherRuntimeTest =
    initWith(Fixed)
      .then(createClock)
      .then(advance(1))
      .then(advanceOther(3))
      .then(readInOther)
      .expect(s.reading == Elapsed(1) and invariant)

  // Negative controls
  run stdClockViolatesInvariantTest =
    initWith(StdClock)
      .then(createClock)
      .then(sleepOnRuntime(2))
      .expect(s.reading == Elapsed(0) and not(followsOwnRuntime) and not(invariant))

  run needsLiveRuntimeViolatesInvariantTest =
    initWith(NeedsLiveRuntime)
      .then(createClock)
      .then(advance(1))
      .then(dropRuntime)
      .then(readOutside)
      .expect(s.reading == Panicked and not(readableWithoutRuntime) and not(invariant))

  run ambientClockViolatesInvariantTest =
    initWith(AmbientClock)
      .then(createClock)
      .then(advance(1))
      .then(advanceOther(3))
      .then(readInOther)
      .expect(s.reading == Elapsed(3) and not(ignoresAmbientRuntime) and not(invariant))
}
