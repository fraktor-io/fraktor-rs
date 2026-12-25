// spec-kind: interface
// One `after` or one `timeout` over a value that completes only when told
// to, with a wait whose time passes only when told to. Every action ends with
// one look at the combined future. Only ElapseAndSucceed lets the wait pass and
// the value complete before the same look: a future reports its completion
// only when it is looked at, so for that look the order is not known. Pekko's
// timeout leaves that race to whichever completes its promise first; the Rust
// timeout looks at the value first and returns it (timeout.rs), and the model
// states that choice.
//
// Pekko's after (FutureTimeoutSupport.scala L48-62) runs the value at once
// for a duration under one unit, and otherwise schedules it with scheduleOnce
// and completes with whatever the value completes with, success or failure.
// Pekko's timeout (FutureTimeoutSupport.scala L97-122) runs the value at
// once. A value that is already complete is returned as it is, and nothing is
// scheduled. Otherwise the first to complete decides, the value or a
// TimeoutException from a scheduleOnce of the duration. A value that
// completes cancels that scheduled timeout (L117). A timeout that fires
// cancels a value that is a CompletableFuture (L111-115); the Rust value is
// a future, which is cancelled by dropping it.
//
// The Rust future that stands for each is dropped by its caller in a state of
// the caller's choosing. Dropping it must not leave the wait or the value
// running (the futures are dropped, as a scheduled task is cancelled). A value
// that wakes itself from inside its own poll must not start a second wait.
module after_timeout {
  type Kind = AfterKind | TimeoutKind
  type Outcome = Pending | Succeeded | Failed | TimedOut
  type Action =
    Init | StartAfter | StartAfterZero | StartTimeout | StartTimeoutReady
    | Elapse | Succeed | Fail | ElapseAndSucceed | SelfWake | DropFuture
  type RaceState = {
    outcome: Outcome,
    valueStarts: int,
    valueDropped: bool,
    waitStarts: int,
    waitDropped: bool,
    dropped: bool,
  }

  var s: RaceState
  // How many times the combined future's result was decided.
  var completions: int
  var kind: Kind
  var started: bool
  var lastAction: Action

  pure val idle: RaceState = {
    outcome: Pending,
    valueStarts: 0,
    valueDropped: false,
    waitStarts: 0,
    waitDropped: false,
    dropped: false,
  }

  action init: bool = all {
    s' = idle,
    completions' = 0,
    kind' = AfterKind,
    started' = false,
    lastAction' = Init,
  }

  action transition(updated: RaceState, k: Kind, label: Action): bool = all {
    s' = updated,
    completions' = completions + (if (updated.outcome != Pending and updated.outcome != s.outcome) 1 else 0),
    kind' = k,
    started' = true,
    lastAction' = label,
  }

  pure def running(r: RaceState): bool = r.outcome == Pending and not(r.dropped)
  pure def valueRunning(r: RaceState): bool = r.valueStarts == 1 and not(r.valueDropped)
  pure def waitRunning(r: RaceState): bool = r.waitStarts == 1 and not(r.waitDropped)

  // The combined future completes with `outcome`. Its value and its wait are
  // dropped with it.
  pure def complete(r: RaceState, outcome: Outcome): RaceState = {
    ...r,
    outcome: outcome,
    valueDropped: r.valueStarts == 1,
    waitDropped: r.waitStarts == 1,
  }

  // `after` with a duration: only the wait starts.
  action startAfter: bool = all {
    not(started),
    transition({ ...s, waitStarts: 1 }, AfterKind, StartAfter),
  }

  // `after` with a zero duration: the value starts at once, with no wait.
  action startAfterZero: bool = all {
    not(started),
    transition({ ...s, valueStarts: 1 }, AfterKind, StartAfterZero),
  }

  // `timeout` on a value that is not complete: the value and the wait start.
  action startTimeout: bool = all {
    not(started),
    transition({ ...s, valueStarts: 1, waitStarts: 1 }, TimeoutKind, StartTimeout),
  }

  // `timeout` on a value that is complete at once: no wait starts.
  action startTimeoutReady: bool = all {
    not(started),
    transition(complete({ ...s, valueStarts: 1 }, Succeeded), TimeoutKind, StartTimeoutReady),
  }

  // The wait's duration passes. `after` ends its wait and starts the value;
  // `timeout` completes with a TimeoutException.
  action elapse: bool = all {
    started,
    transition(
      if (not(running(s)) or not(waitRunning(s))) s
      else if (kind == AfterKind) { ...s, waitDropped: true, valueStarts: 1 }
      else complete(s, TimedOut),
      kind,
      Elapse,
    ),
  }

  // The value completes with a success or a failure.
  action finish(outcome: Outcome, label: Action): bool = all {
    started,
    transition(if (running(s) and valueRunning(s)) complete(s, outcome) else s, kind, label),
  }
  action succeedValue: bool = finish(Succeeded, Succeed)
  action failValue: bool = finish(Failed, Fail)

  // The wait's duration passes and the value succeeds before the same look at
  // a pending `timeout`: the value is returned, and both are dropped.
  action elapseAndSucceed: bool = all {
    started,
    kind == TimeoutKind,
    running(s),
    valueRunning(s),
    waitRunning(s),
    transition(complete(s, Succeeded), kind, ElapseAndSucceed),
  }

  // The value wakes its own waker from inside its poll and stays pending.
  action selfWake: bool = all {
    started,
    running(s),
    valueRunning(s),
    transition(s, kind, SelfWake),
  }

  // The caller drops the combined future.
  action dropFuture: bool = all {
    started,
    not(s.dropped),
    transition({ ...s, dropped: true, valueDropped: s.valueStarts == 1, waitDropped: s.waitStarts == 1 }, kind, DropFuture),
  }

  action step: bool = any {
    startAfter,
    startAfterZero,
    startTimeout,
    startTimeoutReady,
    elapse,
    succeedValue,
    failValue,
    elapseAndSucceed,
    selfWake,
    dropFuture,
  }

  // Each of the value and the wait starts at most once.
  val startsOnce: bool = s.valueStarts <= 1 and s.waitStarts <= 1

  // `after` does not start the value while its wait runs.
  val afterValueWaits: bool = (kind == AfterKind and waitRunning(s)) implies s.valueStarts == 0

  // `after` never fails with a timeout of its own.
  val afterNeverTimesOut: bool = kind == AfterKind implies s.outcome != TimedOut

  // Once the combined future has completed or been dropped, neither the wait
  // nor the value is left running: the timeout is cancelled when the value
  // wins, and the value is cancelled when the timeout wins.
  val nothingLeftRunning: bool =
    (s.outcome != Pending or s.dropped) implies (not(waitRunning(s)) and not(valueRunning(s)))

  // While pending and held, `timeout` keeps both running, and `after` keeps
  // exactly one of them running.
  val pendingRuns: bool =
    (started and s.outcome == Pending and not(s.dropped)) implies
      (if (kind == TimeoutKind) waitRunning(s) and valueRunning(s)
       else waitRunning(s) != valueRunning(s))

  // The result is decided once, and a decided result never changes.
  val completesOnce: bool = completions == (if (s.outcome == Pending) 0 else 1)

  // When the wait and the value are both done by the same look, `timeout`
  // returns the value.
  val samePollPrefersValue: bool = lastAction == ElapseAndSucceed implies s.outcome == Succeeded

  val invariant: bool =
    startsOnce and afterValueWaits and afterNeverTimesOut and nothingLeftRunning and pendingRuns and completesOnce
      and samePollPrefersValue

  // Broken transitions (not connected to `step`) for negative controls.
  action bugValueWinKeepsWait: bool = all {
    started,
    running(s),
    valueRunning(s),
    transition({ ...complete(s, Succeeded), waitDropped: false }, kind, Succeed),
  }
  action bugTimeoutKeepsValue: bool = all {
    started,
    kind == TimeoutKind,
    running(s),
    transition({ ...complete(s, TimedOut), valueDropped: false }, kind, Elapse),
  }
  action bugAfterStartsEarly: bool = all {
    not(started),
    transition({ ...s, waitStarts: 1, valueStarts: 1 }, AfterKind, StartAfter),
  }
  action bugSelfWakeRestartsWait: bool = all {
    started,
    running(s),
    valueRunning(s),
    transition({ ...s, waitStarts: s.waitStarts + 1 }, kind, SelfWake),
  }
  action bugDropKeepsWait: bool = all {
    started,
    not(s.dropped),
    transition({ ...s, dropped: true, valueDropped: s.valueStarts == 1 }, kind, DropFuture),
  }

  action bugExpiryOverwritesValue: bool = all {
    started,
    kind == TimeoutKind,
    s.outcome == Succeeded,
    transition({ ...s, outcome: TimedOut }, kind, Elapse),
  }
  action bugValueOverwritesExpiry: bool = all {
    started,
    s.outcome == TimedOut,
    transition({ ...s, outcome: Succeeded }, kind, Succeed),
  }

  action bugStepValueWinKeepsWait: bool = any { startTimeout, bugValueWinKeepsWait }
  action bugStepTimeoutKeepsValue: bool = any { startTimeout, bugTimeoutKeepsValue }
  action bugStepAfterStartsEarly: bool = any { bugAfterStartsEarly }
  action bugStepSelfWakeRestartsWait: bool = any { startTimeout, bugSelfWakeRestartsWait }
  action bugStepDropKeepsWait: bool = any { startAfter, bugDropKeepsWait }
  action bugStepExpiryOverwritesValue: bool = any { startTimeout, succeedValue, bugExpiryOverwritesValue }
  action bugStepValueOverwritesExpiry: bool = any { startTimeout, elapse, bugValueOverwritesExpiry }
  action bugSamePollTimesOut: bool = all {
    started,
    kind == TimeoutKind,
    running(s),
    valueRunning(s),
    waitRunning(s),
    transition(complete(s, TimedOut), kind, ElapseAndSucceed),
  }
  action bugStepSamePollTimesOut: bool = any { startTimeout, bugSamePollTimesOut }

  run afterSucceedsTest = init
    .then(startAfter).expect(s.waitStarts == 1 and s.valueStarts == 0 and s.outcome == Pending and invariant)
    .then(succeedValue).expect(s.outcome == Pending and s.valueStarts == 0 and invariant)
    .then(elapse).expect(s.waitDropped and s.valueStarts == 1 and s.outcome == Pending and invariant)
    .then(selfWake).expect(s.waitStarts == 1 and s.outcome == Pending and invariant)
    .then(succeedValue).expect(s.outcome == Succeeded and s.valueDropped and invariant)
    .then(elapse).expect(s.outcome == Succeeded and invariant)

  run afterFailsTest = init
    .then(startAfter)
    .then(elapse)
    .then(failValue).expect(s.outcome == Failed and s.valueDropped and invariant)
    .then(succeedValue).expect(s.outcome == Failed and invariant)

  run afterZeroTest = init
    .then(startAfterZero).expect(s.valueStarts == 1 and s.waitStarts == 0 and s.outcome == Pending and invariant)
    .then(elapse).expect(s.outcome == Pending and invariant)
    .then(succeedValue).expect(s.outcome == Succeeded and s.waitStarts == 0 and invariant)

  run afterDroppedWaitingTest = init
    .then(startAfter)
    .then(dropFuture).expect(s.dropped and s.waitDropped and s.valueStarts == 0 and invariant)
    .then(elapse).expect(s.valueStarts == 0 and s.outcome == Pending and invariant)

  run afterDroppedRunningTest = init
    .then(startAfter)
    .then(elapse)
    .then(dropFuture).expect(s.dropped and s.valueDropped and invariant)
    .then(succeedValue).expect(s.outcome == Pending and invariant)

  run timeoutValueFirstTest = init
    .then(startTimeout).expect(s.valueStarts == 1 and s.waitStarts == 1 and s.outcome == Pending and invariant)
    .then(selfWake).expect(s.waitStarts == 1 and s.outcome == Pending and invariant)
    .then(succeedValue).expect(s.outcome == Succeeded and s.waitDropped and s.valueDropped and invariant)
    .then(elapse).expect(s.outcome == Succeeded and invariant)

  run timeoutValueFailsTest = init
    .then(startTimeout)
    .then(failValue).expect(s.outcome == Failed and s.waitDropped and invariant)
    .then(elapse).expect(s.outcome == Failed and invariant)

  run timeoutExpiresTest = init
    .then(startTimeout)
    .then(elapse).expect(s.outcome == TimedOut and s.valueDropped and s.waitDropped and invariant)
    .then(succeedValue).expect(s.outcome == TimedOut and invariant)

  run timeoutSamePollTest = init
    .then(startTimeout)
    .then(elapseAndSucceed).expect(s.outcome == Succeeded and s.valueDropped and s.waitDropped and invariant)
    .then(elapse).expect(s.outcome == Succeeded and invariant)

  run timeoutReadyTest = init
    .then(startTimeoutReady).expect(s.outcome == Succeeded and s.waitStarts == 0 and invariant)
    .then(elapse).expect(s.outcome == Succeeded and s.waitStarts == 0 and invariant)

  run timeoutDroppedTest = init
    .then(startTimeout)
    .then(dropFuture).expect(s.dropped and s.valueDropped and s.waitDropped and invariant)
    .then(elapse).expect(s.outcome == Pending and invariant)
    .then(succeedValue).expect(s.outcome == Pending and invariant)

  // Negative controls: each broken transition violates `invariant`.
  run valueWinKeepsWaitViolatesInvariantTest = init
    .then(startTimeout)
    .then(bugValueWinKeepsWait).expect(not(s.waitDropped) and not(invariant))

  run timeoutKeepsValueViolatesInvariantTest = init
    .then(startTimeout)
    .then(bugTimeoutKeepsValue).expect(not(s.valueDropped) and not(invariant))

  run afterStartsEarlyViolatesInvariantTest = init
    .then(bugAfterStartsEarly).expect(s.valueStarts == 1 and not(invariant))

  run selfWakeRestartsWaitViolatesInvariantTest = init
    .then(startTimeout)
    .then(bugSelfWakeRestartsWait).expect(s.waitStarts == 2 and not(invariant))

  run dropKeepsWaitViolatesInvariantTest = init
    .then(startAfter)
    .then(bugDropKeepsWait).expect(not(s.waitDropped) and not(invariant))

  run expiryOverwritesValueViolatesInvariantTest = init
    .then(startTimeout)
    .then(succeedValue).expect(s.outcome == Succeeded and invariant)
    .then(bugExpiryOverwritesValue).expect(s.outcome == TimedOut and completions == 2 and not(invariant))

  run valueOverwritesExpiryViolatesInvariantTest = init
    .then(startTimeout)
    .then(elapse).expect(s.outcome == TimedOut and invariant)
    .then(bugValueOverwritesExpiry).expect(s.outcome == Succeeded and completions == 2 and not(invariant))

  run samePollTimesOutViolatesInvariantTest = init
    .then(startTimeout)
    .then(bugSamePollTimesOut).expect(s.outcome == TimedOut and not(invariant))
}
