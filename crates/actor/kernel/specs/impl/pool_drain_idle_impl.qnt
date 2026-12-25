// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Models the race between `ActorSystem::terminate_and_run` (`EndWait`) and pool
// workers executing popped `InternalTaskExecutor` tasks
// (`CoordinatedShutdown::drive`) or deferred termination completion
// (`register_on_termination` callbacks + `FinishOnDrop`) outside the system
// permit (#2242).
//
// In fixed mode (`init`), `decidePoolDrain` matches
// `fraktor_actor_kernel_domain::executor::PoolDrainDecision::decide` for a
// caller outside the system's own work, while no run is live and no unwound
// call has left the end behind. `system_end_waits.qnt` has the whole decision
// and the sleep of the caller. Draining returns `Idle` only when the internal
// queue is empty, no other worker is executing a popped internal task or
// deferred completion, no other context moves the end on, AND no worker
// completed since the caller's last executor drive
// (`completedEpoch == observedEpoch`).
//
// Broken modes (`initIgnoreInFlight`, `initIgnoreDeferred`, `initIgnoreEpoch`)
// model the pre-fix bugs and the `callerRunEnd -> workerFinishInternal -> callerCheckDrain`
// race where `terminate_and_run` returned early with `terminationCompleted == false`.
//
// `otherMoving` models another context that moves the end on outside the
// internal task queue (#2486): it is ready to close, drives the end, or runs
// an actor (a pinned executor's ticket) whose return closes or settles the
// end. While it does, the caller's own drive cannot close the system, and only
// that context's return (`otherFinishesMove`) completes the termination, so
// the caller waits for it. The broken mode `initIgnoreMoving` models the drain
// that ignored it and let `terminate_and_run` return before the system had
// closed.

module pool_drain_idle {
  var mode: str
  var queueLen: int
  var inFlight: int
  var deferred: int
  var completedEpoch: int
  var observedEpoch: int
  var hasDriven: bool
  var terminateRequested: bool
  var terminateStarted: bool
  var terminationCompleted: bool
  var callerReturned: bool
  var otherMoving: bool
  var lastAction: str
  var lastDecision: str

  pure def decidePoolDrain(
    m: str,
    queueEmpty: bool,
    inFlightWorkers: int,
    deferredCompletions: int,
    workerCompletedSinceDrive: bool,
    endMovesElsewhere: bool
  ): str =
    if (not(queueEmpty)) "DrainQueued"
    else if (m != "ignoreInFlight" and inFlightWorkers > 0) "WaitForWorkers"
    else if (m != "ignoreDeferred" and deferredCompletions > 0) "WaitForWorkers"
    else if (m != "ignoreMoving" and endMovesElsewhere) "WaitForWorkers"
    else if (m != "ignoreEpoch" and workerCompletedSinceDrive) "Redrive"
    else "Idle"

  action initWith(m: str): bool = all {
    mode' = m,
    queueLen' = 0,
    inFlight' = 0,
    deferred' = 0,
    completedEpoch' = 0,
    observedEpoch' = 0,
    hasDriven' = false,
    terminateRequested' = false,
    terminateStarted' = false,
    terminationCompleted' = false,
    callerReturned' = false,
    otherMoving' = false,
    lastAction' = "init",
    lastDecision' = "none",
  }

  action init = initWith("fixed")

  action initIgnoreInFlight = initWith("ignoreInFlight")

  action initIgnoreDeferred = initWith("ignoreDeferred")

  action initIgnoreEpoch = initWith("ignoreEpoch")

  action initIgnoreMoving = initWith("ignoreMoving")

  action startTerminate = all {
    not(callerReturned),
    not(terminateRequested),
    mode' = mode,
    queueLen' = queueLen + 1,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = true,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "startTerminate",
    lastDecision' = lastDecision,
  }

  action workerPopInternal = all {
    queueLen > 0,
    mode' = mode,
    queueLen' = queueLen - 1,
    inFlight' = inFlight + 1,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "workerPopInternal",
    lastDecision' = lastDecision,
  }

  action workerFinishInternal = all {
    inFlight > 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight - 1,
    deferred' = deferred,
    completedEpoch' = completedEpoch + 1,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = true,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "workerFinishInternal",
    lastDecision' = lastDecision,
  }

  action callerDrainQueued = all {
    not(callerReturned),
    queueLen > 0,
    mode' = mode,
    queueLen' = queueLen - 1,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = false,
    terminateRequested' = terminateRequested,
    terminateStarted' = true,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "callerDrainQueued",
    lastDecision' = "DrainQueued",
  }

  action workerFinishTerminationDeferred = all {
    terminateStarted,
    not(terminationCompleted),
    deferred == 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = 1,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "workerFinishTerminationDeferred",
    lastDecision' = lastDecision,
  }

  action workerCompleteDeferred = all {
    deferred > 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred - 1,
    completedEpoch' = completedEpoch + 1,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = true,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "workerCompleteDeferred",
    lastDecision' = lastDecision,
  }

  // Mirrors `EndWait::drive`: snapshots `observedEpoch = completedEpoch` right
  // before `Executor::run_and_publish(run_end_until_idle)`.
  action callerRunEnd = all {
    not(callerReturned),
    terminateRequested,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = completedEpoch,
    hasDriven' = true,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = if (terminateStarted and deferred == 0 and not(otherMoving)) true else terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "callerRunEnd",
    lastDecision' = lastDecision,
  }

  // Runs strictly after `callerRunEnd` (`hasDriven`), with NO artificial guard
  // excluding `callerRunEnd -> workerFinishInternal -> callerCheckDrain`.
  action callerCheckDrain = all {
    not(callerReturned),
    terminateRequested,
    hasDriven,
    val stale = completedEpoch != observedEpoch
    val decision = decidePoolDrain(mode, queueLen == 0, inFlight, deferred, stale, otherMoving)
    all {
      mode' = mode,
      queueLen' = queueLen,
      inFlight' = inFlight,
      deferred' = deferred,
      completedEpoch' = completedEpoch,
      observedEpoch' = observedEpoch,
      hasDriven' = false,
      terminateRequested' = terminateRequested,
      terminateStarted' = terminateStarted,
      terminationCompleted' = terminationCompleted,
      callerReturned' = (decision == "Idle"),
      otherMoving' = otherMoving,
      lastAction' = "callerCheckDrain",
      lastDecision' = decision,
    }
  }

  // Another context starts moving the end on outside the internal task
  // queue: it reaches the last stage, drives the end, or runs an actor.
  action otherBeginsMove = all {
    terminateStarted,
    not(terminationCompleted),
    not(otherMoving),
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = true,
    lastAction' = "otherBeginsMove",
    lastDecision' = lastDecision,
  }

  // That context returns and closes the system, as a drive that returns with
  // no run active does.
  action otherFinishesMove = all {
    otherMoving,
    deferred == 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = true,
    callerReturned' = callerReturned,
    otherMoving' = false,
    lastAction' = "otherFinishesMove",
    lastDecision' = lastDecision,
  }

  action stutter = all {
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    otherMoving' = otherMoving,
    lastAction' = "stutter",
    lastDecision' = lastDecision,
  }

  action step = any {
    startTerminate,
    workerPopInternal,
    workerFinishInternal,
    callerDrainQueued,
    workerFinishTerminationDeferred,
    workerCompleteDeferred,
    callerRunEnd,
    callerCheckDrain,
    otherBeginsMove,
    otherFinishesMove,
    stutter,
  }

  val invariant = all {
    queueLen >= 0,
    inFlight >= 0,
    deferred >= 0,
    callerReturned implies terminationCompleted,
    callerReturned implies (queueLen == 0 and inFlight == 0 and deferred == 0),
    callerReturned implies not(otherMoving),
  }

  run fixedWaitsForInFlightWorkerTest =
    init
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "WaitForWorkers" and invariant)
      .then(workerFinishInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run fixedRedrivesWhenWorkerFinishesBetweenRunEndAndCheckTest =
    init
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(workerFinishInternal)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "Redrive" and invariant)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run fixedWaitsForDeferredCompletionTest =
    init
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(workerFinishTerminationDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "WaitForWorkers" and invariant)
      .then(workerCompleteDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run fixedWaitsWhileTheEndMovesElsewhereTest =
    init
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(otherBeginsMove)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and not(terminationCompleted) and lastDecision == "WaitForWorkers" and invariant)
      .then(otherFinishesMove)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run brokenIgnoreMovingViolatesInvariantTest =
    initIgnoreMoving
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(otherBeginsMove)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))

  run brokenIgnoreInFlightViolatesInvariantTest =
    initIgnoreInFlight
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))

  run brokenIgnoreDeferredViolatesInvariantTest =
    initIgnoreDeferred
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(workerFinishTerminationDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))

  run brokenIgnoreEpochViolatesInvariantTest =
    initIgnoreEpoch
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(workerFinishInternal)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))
}
