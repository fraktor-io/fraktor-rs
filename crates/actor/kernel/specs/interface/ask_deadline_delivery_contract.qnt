// spec-kind: interface
// Concurrent delivery of ask deadline notifications (watcher `Terminated` and
// piped `Status::failure`) when user `function_ref` handlers block on external
// signals (#1501).
//
// In Pekko v2.0.0 (`AskSupport.scala:727-745`, `PipeToSupport.scala:32-35`),
// an ask timeout completes the `Promise` on the scheduler and delivers
// `Status.Failure` / `Terminated` into actor mailboxes, so a slow or blocked
// user callback never starves another ask's deadline notification.
// In fraktor, `function_ref` runs synchronously on a worker of its system's
// execution context (`crates/actor/kernel/src/kernel/pattern/ask_protocol.rs`).
// When more handlers block than the core pool size (`minWorkers = 2`), the
// delivery pool must spawn workers on demand so other asks' deadline
// notifications still progress, while reusing idle workers and retiring excess
// idle workers.
module ask_deadline_delivery {
  pure val minWorkers: int = 2

  var totalWorkers: int
  var idleWorkers: int
  var blockedWorkers: int
  var submittedBlocked: int
  var startedBlocked: int
  var finishedBlocked: int
  var submittedFast: int
  var deliveredFast: int

  action init: bool = all {
    totalWorkers' = 0,
    idleWorkers' = 0,
    blockedWorkers' = 0,
    submittedBlocked' = 0,
    startedBlocked' = 0,
    finishedBlocked' = 0,
    submittedFast' = 0,
    deliveredFast' = 0,
  }

  // A blocking `function_ref` delivery (watcher or piped recipient) acquires an
  // idle worker when one is available, or spawns a new worker on demand so it
  // starts immediately even when `minWorkers` workers are already blocked.
  action submitBlocked(useFixedPoolBug: bool): bool = all {
    submittedBlocked < 4,
    if (useFixedPoolBug and idleWorkers == 0 and totalWorkers >= minWorkers) all {
      totalWorkers' = totalWorkers,
      idleWorkers' = idleWorkers,
      blockedWorkers' = blockedWorkers,
      submittedBlocked' = submittedBlocked + 1,
      startedBlocked' = startedBlocked,
      finishedBlocked' = finishedBlocked,
      submittedFast' = submittedFast,
      deliveredFast' = deliveredFast,
    } else all {
      totalWorkers' = if (idleWorkers > 0) totalWorkers else totalWorkers + 1,
      idleWorkers' = if (idleWorkers > 0) idleWorkers - 1 else 0,
      blockedWorkers' = blockedWorkers + 1,
      submittedBlocked' = submittedBlocked + 1,
      startedBlocked' = startedBlocked + 1,
      finishedBlocked' = finishedBlocked,
      submittedFast' = submittedFast,
      deliveredFast' = deliveredFast,
    },
  }

  action submitBlockedWatcher: bool = submitBlocked(false)

  action submitBlockedPipe: bool = submitBlocked(false)

  action submitBlockedFixedPoolBug: bool = submitBlocked(true)

  // A non-blocking ask deadline delivery (watcher `Terminated` and piped
  // `Status::failure`) reuses an idle worker or spawns one on demand, completes
  // without waiting for blocked handlers, and leaves its worker idle.
  action submitFast(useFixedPoolBug: bool): bool = all {
    submittedFast < 4,
    if (useFixedPoolBug and idleWorkers == 0 and totalWorkers >= minWorkers) all {
      totalWorkers' = totalWorkers,
      idleWorkers' = idleWorkers,
      blockedWorkers' = blockedWorkers,
      submittedBlocked' = submittedBlocked,
      startedBlocked' = startedBlocked,
      finishedBlocked' = finishedBlocked,
      submittedFast' = submittedFast + 1,
      deliveredFast' = deliveredFast,
    } else all {
      totalWorkers' = if (idleWorkers > 0) totalWorkers else totalWorkers + 1,
      idleWorkers' = if (idleWorkers > 0) idleWorkers else idleWorkers + 1,
      blockedWorkers' = blockedWorkers,
      submittedBlocked' = submittedBlocked,
      startedBlocked' = startedBlocked,
      finishedBlocked' = finishedBlocked,
      submittedFast' = submittedFast + 1,
      deliveredFast' = deliveredFast + 1,
    },
  }

  action submitFastAsk: bool = submitFast(false)

  action submitFastAskFixedPoolBug: bool = submitFast(true)

  // A previously blocked `function_ref` handler returns and frees its worker.
  action releaseBlocked: bool = all {
    blockedWorkers > 0,
    totalWorkers' = totalWorkers,
    idleWorkers' = idleWorkers + 1,
    blockedWorkers' = blockedWorkers - 1,
    submittedBlocked' = submittedBlocked,
    startedBlocked' = startedBlocked,
    finishedBlocked' = finishedBlocked + 1,
    submittedFast' = submittedFast,
    deliveredFast' = deliveredFast,
  }

  // An excess idle worker exits after its keep-alive timeout while keeping at
  // least `minWorkers` warm workers.
  action retireIdleWorker: bool = all {
    idleWorkers > 0,
    totalWorkers > minWorkers,
    totalWorkers' = totalWorkers - 1,
    idleWorkers' = idleWorkers - 1,
    blockedWorkers' = blockedWorkers,
    submittedBlocked' = submittedBlocked,
    startedBlocked' = startedBlocked,
    finishedBlocked' = finishedBlocked,
    submittedFast' = submittedFast,
    deliveredFast' = deliveredFast,
  }

  action step: bool = any {
    submitBlockedWatcher,
    submitBlockedPipe,
    submitFastAsk,
    releaseBlocked,
    retireIdleWorker,
  }

  val workerCountsValid: bool = all {
    totalWorkers >= 0,
    idleWorkers >= 0,
    blockedWorkers >= 0,
    idleWorkers + blockedWorkers == totalWorkers,
  }

  val fastDeliveryNeverStarved: bool = deliveredFast == submittedFast

  val blockedDeliveryNeverStarved: bool = startedBlocked == submittedBlocked

  val blockedConservation: bool = startedBlocked == blockedWorkers + finishedBlocked

  val invariant: bool = all {
    workerCountsValid,
    fastDeliveryNeverStarved,
    blockedDeliveryNeverStarved,
    blockedConservation,
  }

  run fastAskDeliveredWhileTwoWatchersBlockTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedWatcher)
    .then(submitFastAsk)
    .expect(deliveredFast == 1 and invariant)
    .then(releaseBlocked)
    .then(releaseBlocked)
    .expect(blockedWorkers == 0 and invariant)

  run fastAskDeliveredWhileWatcherAndPipeBlockTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedPipe)
    .then(submitFastAsk)
    .expect(deliveredFast == 1 and invariant)
    .then(releaseBlocked)
    .then(releaseBlocked)
    .expect(invariant)

  run threeBlockedAndTwoFastAsksAllProgressTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedPipe)
    .then(submitBlockedWatcher)
    .expect(startedBlocked == 3 and invariant)
    .then(submitFastAsk)
    .then(submitFastAsk)
    .expect(deliveredFast == 2 and invariant)
    .then(releaseBlocked)
    .then(releaseBlocked)
    .then(releaseBlocked)
    .expect(finishedBlocked == 3 and invariant)

  run idleWorkerReusedAndExcessRetiredTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedPipe)
    .then(submitFastAsk)
    .expect(totalWorkers == 3 and idleWorkers == 1 and invariant)
    .then(submitFastAsk)
    .expect(totalWorkers == 3 and deliveredFast == 2 and invariant)
    .then(retireIdleWorker)
    .expect(totalWorkers == 2 and idleWorkers == 0 and invariant)
    .then(releaseBlocked)
    .then(releaseBlocked)
    .expect(totalWorkers == 2 and idleWorkers == 2 and invariant)

  // Negative controls: a fixed 2-worker pool starves subsequent ask deadline
  // deliveries once both workers are occupied by blocked `function_ref`s.
  run bugFixedPoolStarvesFastAskTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedPipe)
    .then(submitFastAskFixedPoolBug)
    .expect(deliveredFast == 0 and not(fastDeliveryNeverStarved) and not(invariant))

  run bugFixedPoolStarvesThirdBlockedTest = init
    .then(submitBlockedWatcher)
    .then(submitBlockedPipe)
    .then(submitBlockedFixedPoolBug)
    .expect(startedBlocked == 2 and not(blockedDeliveryNeverStarved) and not(invariant))
}
