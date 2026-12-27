// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Hand-over of scheduled tasks from the scheduler's timer thread to the
// execution context (#2396).
//
// Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:403-413`:
//   `TaskHolder.executeTask` hands every due task to `executionContext.execute`
//   so a slow or non-returning task does not block the timer thread or delay
//   other due timers.
//
// Broken mode (negative control):
// - `runsInline`: the executor runs scheduled tasks inline on the timer thread,
//   so a second due task cannot run while a slow task is still running, and
//   tasks do not run on a dispatcher thread.

module scheduler_task_hand_over {
  var mode: str
  var slowScheduled: bool
  var slowRunning: bool
  var slowReleased: bool
  var fastScheduled: bool
  var fastDue: bool
  var fastCompleted: bool
  var fastRanOnDispatcher: bool

  action initWith(m: str): bool = all {
    mode' = m,
    slowScheduled' = false,
    slowRunning' = false,
    slowReleased' = false,
    fastScheduled' = false,
    fastDue' = false,
    fastCompleted' = false,
    fastRanOnDispatcher' = false,
  }

  action init = initWith("fixed")
  action initRunsInline = initWith("runsInline")

  action scheduleSlow = all {
    not(slowScheduled),
    slowScheduled' = true,
    mode' = mode,
    slowRunning' = slowRunning,
    slowReleased' = slowReleased,
    fastScheduled' = fastScheduled,
    fastDue' = fastDue,
    fastCompleted' = fastCompleted,
    fastRanOnDispatcher' = fastRanOnDispatcher,
  }

  action startSlow = all {
    slowScheduled,
    not(slowRunning),
    not(slowReleased),
    slowRunning' = true,
    mode' = mode,
    slowScheduled' = slowScheduled,
    slowReleased' = slowReleased,
    fastScheduled' = fastScheduled,
    fastDue' = fastDue,
    fastCompleted' = fastCompleted,
    fastRanOnDispatcher' = fastRanOnDispatcher,
  }

  action scheduleFast = all {
    slowScheduled,
    not(fastScheduled),
    fastScheduled' = true,
    mode' = mode,
    slowScheduled' = slowScheduled,
    slowRunning' = slowRunning,
    slowReleased' = slowReleased,
    fastDue' = fastDue,
    fastCompleted' = fastCompleted,
    fastRanOnDispatcher' = fastRanOnDispatcher,
  }

  action dueFast = all {
    fastScheduled,
    not(fastDue),
    val blocked = mode == "runsInline" and slowRunning and not(slowReleased)
    all {
      fastDue' = true,
      fastCompleted' = not(blocked),
      fastRanOnDispatcher' = mode == "fixed",
      mode' = mode,
      slowScheduled' = slowScheduled,
      slowRunning' = slowRunning,
      slowReleased' = slowReleased,
      fastScheduled' = fastScheduled,
    }
  }

  action releaseSlow = all {
    slowRunning,
    not(slowReleased),
    slowRunning' = false,
    slowReleased' = true,
    mode' = mode,
    slowScheduled' = slowScheduled,
    fastScheduled' = fastScheduled,
    fastDue' = fastDue,
    fastCompleted' = fastCompleted,
    fastRanOnDispatcher' = fastRanOnDispatcher,
  }

  // Nothing is left to do once the slow task is released and the fast task was due. The terminal
  // stutter keeps Apalache from reporting that end as a deadlock.
  action idle = all {
    slowReleased,
    fastDue,
    mode' = mode,
    slowScheduled' = slowScheduled,
    slowRunning' = slowRunning,
    slowReleased' = slowReleased,
    fastScheduled' = fastScheduled,
    fastDue' = fastDue,
    fastCompleted' = fastCompleted,
    fastRanOnDispatcher' = fastRanOnDispatcher,
  }

  action step = any {
    scheduleSlow,
    startSlow,
    scheduleFast,
    dueFast,
    releaseSlow,
    idle,
  }

  val dueTaskHandedOver =
    fastDue implies (fastCompleted and fastRanOnDispatcher)

  val invariant = dueTaskHandedOver

  run dueTaskHandedOverTest =
    init
      .then(scheduleSlow)
      .then(startSlow)
      .then(scheduleFast)
      .then(dueFast)
      .then(releaseSlow)
      .expect(fastCompleted and fastRanOnDispatcher and invariant)
}
