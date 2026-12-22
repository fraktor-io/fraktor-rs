// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// The life of the background driver of a system's scheduler (#1513): the
// ticks it runs, a failure of its own, and `close`, which waits for the
// tick in progress.
//
// Written from Pekko v2.0.0 alone (clean room):
// - `actor/LightArrayRevolverScheduler.scala:188-206`: `close` stops the
//   timer thread with `stop()` and waits for it with
//   `Await.result(stop(), getShutdownTimeout)`; the tasks the tick in
//   progress took out run before `close` returns, then the tasks left that
//   run on close (`TaskRunOnClose`) run. When the wait runs out, `Await`
//   throws a `TimeoutException` and nothing left runs
//   (`reference.conf:971-975`).
// - `actor/LightArrayRevolverScheduler.scala:315-336`: a failure that leaves
//   the timer thread's tick is logged once ("exception on LARS’ timer
//   thread"), and unless the scheduler stopped the thread goes on as a new
//   one, which it logs ("starting new LARS thread").
// - `actor/LightArrayRevolverScheduler.scala:350-375`: the tick takes the
//   due tasks of its bucket and runs them, then looks at the stop signal.
//
// fraktor's driver is the thread `LightArrayRevolverScheduler::start_background`
// starts. A task it runs reports its failure to the system's log, which can
// fail in turn (an event sink that panics): that is the driver's own
// failure. The driver goes on with the next task on its own thread, and logs
// as Pekko's timer thread does.
//
// The model runs at most two ticks, each with one due task. A task run on
// close waits in the wheel from the start.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: `close` comes while the tick runs its task (`close` in
//   `inTick`), and the tick ends while `close` waits.
// - unrun Drop: when the wait runs out, the tasks left are dropped unrun.
// - re-entry: a task of the tick that calls `close` itself (`closeFromTick`)
//   waits for its own tick, which ends only after the wait runs out
//   (`closeTimesOut`); that `close` never returns as one that waited.
//
// Broken modes, each the negative control of one invariant:
// - `closeDoesNotWait`: `close` returns while the tick still runs its task
//   (`closeReturnsAfterTick`).
// - `driverDies`: the driver ends when its log fails (`driverOutlivesFailures`).
module scheduler_worker {
  pure val MAX_TICKS = 2

  pure val SLEEPING = "sleeping"
  pure val IN_TICK = "inTick"
  pure val GONE = "gone"
  pure val DEAD = "dead"

  pure val IDLE = "idle"
  pure val WAITING = "waiting"
  pure val RETURNED = "returned"
  pure val TIMED_OUT = "timedOut"

  var mode: str
  var worker: str
  var stopped: bool
  var closer: str
  var ticks: int
  var tickRuns: int
  var onCloseRuns: int
  var taskFailedLogs: int
  var driverFailedLogs: int
  var goesOnLogs: int
  var timeoutLogs: int
  // `close` was called by the tick's own task.
  var closedFromTick: bool

  action initWith(m: str): bool = all {
    mode' = m,
    worker' = SLEEPING,
    stopped' = false,
    closer' = IDLE,
    ticks' = 0,
    tickRuns' = 0,
    onCloseRuns' = 0,
    taskFailedLogs' = 0,
    driverFailedLogs' = 0,
    goesOnLogs' = 0,
    timeoutLogs' = 0,
    closedFromTick' = false,
  }

  action init = initWith("fixed")
  action initCloseDoesNotWait = initWith("closeDoesNotWait")
  action initDriverDies = initWith("driverDies")

  // A task comes due: the driver takes it out of its bucket.
  action beginTick = all {
    worker == SLEEPING,
    not(stopped),
    ticks < MAX_TICKS,
    worker' = IN_TICK,
    ticks' = ticks + 1,
    mode' = mode,
    stopped' = stopped,
    closer' = closer,
    tickRuns' = tickRuns,
    onCloseRuns' = onCloseRuns,
    taskFailedLogs' = taskFailedLogs,
    driverFailedLogs' = driverFailedLogs,
    goesOnLogs' = goesOnLogs,
    timeoutLogs' = timeoutLogs,
    closedFromTick' = closedFromTick,
  }

  // The tick's task ends, the tick with it. A `close` that waits for it
  // runs the tasks left that run on close and returns; a stopped driver ends.
  // `failure` is "none", "task" (the task failed and the log took it) or
  // "log" (the log failed as it reported the task's failure).
  action endTick(failure: str): bool = all {
    worker == IN_TICK,
    // A task that called `close` is held in it until the wait runs out.
    not(closedFromTick and closer == WAITING),
    val dies = failure == "log" and mode == "driverDies"
    val wakes = closer == WAITING
    all {
      worker' = if (dies) DEAD else if (stopped) GONE else SLEEPING,
      tickRuns' = tickRuns + 1,
      taskFailedLogs' = if (failure == "task") taskFailedLogs + 1 else taskFailedLogs,
      driverFailedLogs' = if (failure == "log" and not(dies)) driverFailedLogs + 1 else driverFailedLogs,
      goesOnLogs' = if (failure == "log" and not(dies) and not(stopped)) goesOnLogs + 1 else goesOnLogs,
      closer' = if (wakes) RETURNED else closer,
      onCloseRuns' = if (wakes) onCloseRuns + 1 else onCloseRuns,
      mode' = mode,
      stopped' = stopped,
      ticks' = ticks,
      timeoutLogs' = timeoutLogs,
      closedFromTick' = closedFromTick,
    },
  }

  action endTickCleanly = endTick("none")
  action endTickWithTaskFailure = endTick("task")
  action endTickWithLogFailure = endTick("log")

  // The system closes the scheduler. It waits for a tick in progress;
  // otherwise it runs the tasks that run on close at once.
  action close = all {
    closer == IDLE,
    val waits = worker == IN_TICK and mode != "closeDoesNotWait"
    all {
      stopped' = true,
      closer' = if (waits) WAITING else RETURNED,
      onCloseRuns' = if (waits) onCloseRuns else onCloseRuns + 1,
      worker' = if (worker == SLEEPING) GONE else worker,
      mode' = mode,
      ticks' = ticks,
      tickRuns' = tickRuns,
      taskFailedLogs' = taskFailedLogs,
      driverFailedLogs' = driverFailedLogs,
      goesOnLogs' = goesOnLogs,
      timeoutLogs' = timeoutLogs,
      closedFromTick' = closedFromTick,
    },
  }

  // The tick's own task closes the scheduler: it waits for the tick it is
  // part of, which cannot end before the wait runs out.
  action closeFromTick = all {
    closer == IDLE,
    worker == IN_TICK,
    stopped' = true,
    closer' = if (mode == "closeDoesNotWait") RETURNED else WAITING,
    onCloseRuns' = if (mode == "closeDoesNotWait") onCloseRuns + 1 else onCloseRuns,
    closedFromTick' = true,
    mode' = mode,
    worker' = worker,
    ticks' = ticks,
    tickRuns' = tickRuns,
    taskFailedLogs' = taskFailedLogs,
    driverFailedLogs' = driverFailedLogs,
    goesOnLogs' = goesOnLogs,
    timeoutLogs' = timeoutLogs,
  }

  // The wait runs out before the tick ends: nothing left runs, and the
  // timeout is reported.
  action closeTimesOut = all {
    closer == WAITING,
    worker == IN_TICK,
    closer' = TIMED_OUT,
    timeoutLogs' = timeoutLogs + 1,
    mode' = mode,
    worker' = worker,
    stopped' = stopped,
    ticks' = ticks,
    tickRuns' = tickRuns,
    onCloseRuns' = onCloseRuns,
    taskFailedLogs' = taskFailedLogs,
    driverFailedLogs' = driverFailedLogs,
    goesOnLogs' = goesOnLogs,
    closedFromTick' = closedFromTick,
  }

  // `close` returned or gave up, and no tick is in progress: nothing is
  // left to happen.
  action settled = all {
    closer == RETURNED or closer == TIMED_OUT,
    worker != IN_TICK,
    mode' = mode,
    worker' = worker,
    stopped' = stopped,
    closer' = closer,
    ticks' = ticks,
    tickRuns' = tickRuns,
    onCloseRuns' = onCloseRuns,
    taskFailedLogs' = taskFailedLogs,
    driverFailedLogs' = driverFailedLogs,
    goesOnLogs' = goesOnLogs,
    timeoutLogs' = timeoutLogs,
    closedFromTick' = closedFromTick,
  }

  action step = any {
    beginTick, endTickCleanly, endTickWithTaskFailure, endTickWithLogFailure, close, closeFromTick, closeTimesOut,
    settled,
  }

  // `close` returns only once the tick in progress ended.
  val closeReturnsAfterTick: bool = closer == RETURNED implies worker != IN_TICK

  // A `close` that ran out of time runs nothing on close.
  val timedOutRunsNothing: bool = closer == TIMED_OUT implies onCloseRuns == 0

  // The tasks that run on close run at most once.
  val onCloseRunsOnce: bool = onCloseRuns <= 1

  // The driver outlives a failure of its own.
  val driverOutlivesFailures: bool = worker != DEAD

  // A `close` called by the tick's own task never returns as one that waited
  // for the tick.
  val closeFromTickTimesOut: bool = closedFromTick implies closer != RETURNED

  // The driver says it goes on only after a failure of its own.
  val goesOnAfterFailure: bool = goesOnLogs <= driverFailedLogs

  val invariant: bool = all {
    closeReturnsAfterTick,
    timedOutRunsNothing,
    onCloseRunsOnce,
    driverOutlivesFailures,
    goesOnAfterFailure,
    closeFromTickTimesOut,
  }

  // `close` waits for the tick in progress, then runs the task run on close.
  run closeWaitsForTheTickTest =
    init.then(beginTick).then(close)
      .expect(closer == WAITING and onCloseRuns == 0 and invariant)
      .then(endTickCleanly)
      .expect(closer == RETURNED and tickRuns == 1 and onCloseRuns == 1 and worker == GONE and invariant)

  // The tick outlasts `shutdown-timeout`: `close` gives up and runs nothing.
  run closeTimesOutTest =
    init.then(beginTick).then(close).then(closeTimesOut)
      .expect(closer == TIMED_OUT and timeoutLogs == 1 and onCloseRuns == 0 and invariant)
      .then(endTickCleanly)
      .expect(worker == GONE and tickRuns == 1 and onCloseRuns == 0 and invariant)

  // `close` between ticks runs the task run on close at once.
  run closeBetweenTicksTest =
    init.then(beginTick).then(endTickCleanly).then(close)
      .expect(closer == RETURNED and onCloseRuns == 1 and worker == GONE and invariant)

  // The tick's own task closes the scheduler: the wait runs out, nothing
  // runs on close, and the task goes on once `close` gives up.
  run closeFromItsOwnTickTimesOutTest =
    init.then(beginTick).then(closeFromTick)
      .expect(closer == WAITING and worker == IN_TICK and onCloseRuns == 0 and invariant)
      .then(closeTimesOut)
      .expect(closer == TIMED_OUT and timeoutLogs == 1 and onCloseRuns == 0 and invariant)
      .then(endTickCleanly)
      .expect(worker == GONE and tickRuns == 1 and onCloseRuns == 0 and invariant)

  // A task that fails is logged, and the driver runs the next tick.
  run failingTaskTest =
    init.then(beginTick).then(endTickWithTaskFailure).then(beginTick).then(endTickCleanly)
      .expect(taskFailedLogs == 1 and tickRuns == 2 and worker == SLEEPING and invariant)

  // The log fails as it reports a failed task: the driver logs its own
  // failure once, says it goes on, and runs the next tick.
  run failingLogTest =
    init.then(beginTick).then(endTickWithLogFailure)
      .expect(driverFailedLogs == 1 and goesOnLogs == 1 and worker == SLEEPING and invariant)
      .then(beginTick).then(endTickCleanly)
      .expect(tickRuns == 2 and invariant)

  // The log fails while `close` waits: the driver does not say it goes on.
  run failingLogWhileClosingTest =
    init.then(beginTick).then(close).then(endTickWithLogFailure)
      .expect(driverFailedLogs == 1 and goesOnLogs == 0 and closer == RETURNED and onCloseRuns == 1 and invariant)

  run closeDoesNotWaitTest =
    initCloseDoesNotWait.then(beginTick).then(close)
      .expect(not(invariant))

  run driverDiesTest =
    initDriverDies.then(beginTick).then(endTickWithLogFailure)
      .expect(not(invariant))
}
