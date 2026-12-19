// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Clean-room specification of the per-stage OS shutdown handler setup that
// every `StdShutdownHooks::add_hook` call drives (#553), implemented by
// `crates/fraktor-actor-adaptor-std/src/shutdown_hooks/setup_stage.rs`:
//   - The setup has two independent stages: the `atexit` registration and the
//     interrupt handler registration (`SetConsoleCtrlHandler` on Windows).
//   - `addHook` attempts every stage that is pending. A stage is in flight
//     while its registration runs; a registration that fails or unwinds
//     returns the stage to pending, so the next `addHook` attempts it again;
//     a stage that succeeded is never registered again.
//   - A caller that reaches a stage while another caller registers it does
//     not register it and is not told that it is registered
//     (`racingAddHook`, replayed as a nested call from inside the
//     registration).
//   - The environment chooses the outcome of each registration.
//
// Broken modes (negative controls):
//   CacheFailure        : a failed stage is recorded as done and never retried
//                         (the `std::sync::Once` defect of #553)
//   RepeatSuccess       : a stage that succeeded is registered again
//   RacerRegisters      : a caller that meets an in-flight stage registers it too
//   UnwindStaysInFlight : a registration that unwinds leaves its stage in flight
module shutdown_handler_setup {
  type Mode =
    | Fixed
    | CacheFailure
    | RepeatSuccess
    | RacerRegisters
    | UnwindStaysInFlight

  type Outcome =
    | Succeeds
    | Fails
    | Unwinds

  type Stage = {
    done: bool,
    inFlight: bool,
    attempts: int,
    successes: int,
    // Whether the last call on this stage reported it as registered.
    reported: bool,
  }

  type State = {
    mode: Mode,
    atexit: Stage,
    interrupt: Stage,
    // Whether the racing caller of the last `racingAddHook` was told that the
    // stage is registered.
    racerReported: bool,
  }

  var s: State

  pure val pending: Stage = { done: false, inFlight: false, attempts: 0, successes: 0, reported: false }

  // The stage after one registration with `outcome` that started from pending.
  pure def finish(mode: Mode, stage: Stage, outcome: Outcome, extraSuccesses: int): Stage =
    val ok = outcome == Succeeds
    {
      done: ok or mode == CacheFailure,
      inFlight: outcome == Unwinds and mode == UnwindStaysInFlight,
      attempts: stage.attempts + 1,
      successes: stage.successes + extraSuccesses + (if (ok) 1 else 0),
      reported: ok,
    }

  // One `addHook` call on a single stage whose registration ends with `outcome`.
  pure def attempt(mode: Mode, stage: Stage, outcome: Outcome): Stage =
    if (stage.inFlight) {
      { ...stage, reported: false }
    } else if (stage.done and mode != RepeatSuccess) {
      { ...stage, reported: true }
    } else {
      finish(mode, { ...stage, done: false }, outcome, 0)
    }

  action initWith(mode: Mode): bool =
    s' = { mode: mode, atexit: pending, interrupt: pending, racerReported: false }

  action init = initWith(Fixed)

  action addHook(atexitOutcome: Outcome, interruptOutcome: Outcome): bool =
    s' = {
      ...s,
      atexit: attempt(s.mode, s.atexit, atexitOutcome),
      interrupt: attempt(s.mode, s.interrupt, interruptOutcome),
    }

  // While the `atexit` registration with `outcome` is in flight, a second
  // caller reaches the stage. In `RacerRegisters` it registers the stage too,
  // with the same outcome.
  action racingAddHook(outcome: Outcome): bool = all {
    not(s.atexit.done),
    not(s.atexit.inFlight),
    val racerRegisters = s.mode == RacerRegisters
    val racerSucceeds = racerRegisters and outcome == Succeeds
    val finished = finish(s.mode, s.atexit, outcome, if (racerSucceeds) 1 else 0)
    s' = {
      ...s,
      atexit: { ...finished, attempts: finished.attempts + (if (racerRegisters) 1 else 0) },
      racerReported: racerSucceeds,
    },
  }

  action step = all {
    s.atexit.attempts + s.interrupt.attempts < 8,
    nondet atexitOutcome = Set(Succeeds, Fails, Unwinds).oneOf()
    nondet interruptOutcome = Set(Succeeds, Fails, Unwinds).oneOf()
    any {
      addHook(atexitOutcome, interruptOutcome),
      racingAddHook(atexitOutcome),
    },
  }

  // A stage is recorded as done exactly when one of its registrations succeeded.
  pure def doneIffRegistered(stage: Stage): bool = stage.done == (stage.successes > 0)
  // A stage that succeeded is never registered again.
  pure def registeredAtMostOnce(stage: Stage): bool = stage.successes <= 1
  // No registration is left in flight once the calls that ran it returned.
  pure def settled(stage: Stage): bool = not(stage.inFlight)

  val failedStageRetried = doneIffRegistered(s.atexit) and doneIffRegistered(s.interrupt)
  val successNeverRepeated = registeredAtMostOnce(s.atexit) and registeredAtMostOnce(s.interrupt)
  val noStageStuckInFlight = settled(s.atexit) and settled(s.interrupt)
  val invariant = failedStageRetried and successNeverRepeated and noStageStuckInFlight

  run retryFailedAtexitTest =
    initWith(Fixed)
      .then(addHook(Fails, Succeeds))
      .expect(not(s.atexit.done) and s.interrupt.done and invariant)
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.done and s.atexit.attempts == 2 and s.interrupt.attempts == 1 and invariant)
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 2 and s.interrupt.attempts == 1 and invariant)

  run retryFailedInterruptTest =
    initWith(Fixed)
      .then(addHook(Succeeds, Fails))
      .expect(s.atexit.done and not(s.interrupt.done) and invariant)
      .then(addHook(Succeeds, Fails))
      .expect(s.atexit.attempts == 1 and s.interrupt.attempts == 2 and not(s.interrupt.done) and invariant)
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 1 and s.interrupt.attempts == 3 and s.interrupt.done and invariant)

  run racingCallerDoesNotRegisterTest =
    initWith(Fixed)
      .then(racingAddHook(Fails))
      .expect(s.atexit.attempts == 1 and not(s.atexit.done) and not(s.racerReported) and invariant)
      .then(racingAddHook(Succeeds))
      .expect(s.atexit.attempts == 2 and s.atexit.done and not(s.racerReported) and invariant)
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 2 and s.atexit.reported and invariant)

  run retryUnwoundRegistrationTest =
    initWith(Fixed)
      .then(addHook(Unwinds, Unwinds))
      .expect(not(s.atexit.done) and not(s.interrupt.done) and invariant)
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 2 and s.interrupt.attempts == 2 and s.atexit.done and invariant)

  // Negative controls
  run cacheFailureViolatesInvariantTest =
    initWith(CacheFailure)
      .then(addHook(Fails, Succeeds))
      .expect(s.atexit.done and not(failedStageRetried) and not(invariant))
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 1 and s.atexit.successes == 0 and not(invariant))

  run repeatSuccessViolatesInvariantTest =
    initWith(RepeatSuccess)
      .then(addHook(Succeeds, Succeeds))
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 2 and not(successNeverRepeated) and not(invariant))

  run racerRegistersViolatesInvariantTest =
    initWith(RacerRegisters)
      .then(racingAddHook(Succeeds))
      .expect(s.atexit.attempts == 2 and s.racerReported and not(successNeverRepeated) and not(invariant))

  run unwindStaysInFlightViolatesInvariantTest =
    initWith(UnwindStaysInFlight)
      .then(addHook(Unwinds, Succeeds))
      .expect(s.atexit.inFlight and not(noStageStuckInFlight) and not(invariant))
      .then(addHook(Succeeds, Succeeds))
      .expect(s.atexit.attempts == 1 and not(s.atexit.reported) and not(invariant))
}
