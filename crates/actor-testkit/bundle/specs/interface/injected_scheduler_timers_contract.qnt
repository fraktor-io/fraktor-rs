// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Receive timeout scheduling through an injected ManualScheduler (#575).
// Models Pekko ReceiveTimeout.scala:76: only `timePasses` claims a due timer
// (`pendingCallback = true`, `liveTasks = 0`) before `deliverCallback` runs it.
module injected_scheduler_timers {
  pure val DELAYS = Set(0, 10, 20)
  pure val MANUAL_STEPS = Set(5, 10, 20)
  pure val SYSTEM_STEPS = Set(10, 50)

  var manualNow: int
  var sysNow: int
  var setting: int
  var scheduledAt: int
  var alive: bool
  var timeouts: int
  var pendingCallback: bool
  var liveTasks: int
  var sysClockFired: bool

  pure def firesOnSystemClock(at: int, sn: int): bool = false
  pure def deadlineAfter(now: int, delay: int): int = if (delay > 0) now + delay else -1
  pure def tasksFor(deadline: int): int = if (deadline >= 0) 1 else 0

  action init = all {
    manualNow' = 0, sysNow' = 0, setting' = 0, scheduledAt' = -1,
    alive' = true, timeouts' = 0, pendingCallback' = false, liveTasks' = 0, sysClockFired' = false,
  }
  action applySetTimeout(d: int): bool = {
    val delivered = if (pendingCallback) 1 else 0
    val nextDeadline = deadlineAfter(manualNow, d)
    all {
      alive, manualNow' = manualNow, sysNow' = sysNow, setting' = d, scheduledAt' = nextDeadline,
      alive' = alive, timeouts' = timeouts + delivered, pendingCallback' = false,
      liveTasks' = tasksFor(nextDeadline), sysClockFired' = sysClockFired,
    }
  }
  action applyAdvanceSystemClock(delta: int): bool = {
    val nextSys = sysNow + delta
    val fired = alive and not(pendingCallback) and firesOnSystemClock(scheduledAt, nextSys)
    val nextDeadline = if (fired) deadlineAfter(manualNow, setting) else scheduledAt
    all {
      manualNow' = manualNow, sysNow' = nextSys, setting' = setting, scheduledAt' = nextDeadline,
      alive' = alive, timeouts' = if (fired) timeouts + 1 else timeouts, pendingCallback' = pendingCallback,
      liveTasks' = tasksFor(nextDeadline), sysClockFired' = (sysClockFired or fired),
    }
  }
  action applyTimePasses(delta: int): bool = {
    val nextManual = manualNow + delta
    val claimed = alive and scheduledAt >= 0 and nextManual >= scheduledAt
    val nextDeadline = if (claimed) -1 else scheduledAt
    all {
      manualNow' = nextManual, sysNow' = sysNow, setting' = setting, scheduledAt' = nextDeadline,
      alive' = alive, timeouts' = timeouts, pendingCallback' = (pendingCallback or claimed),
      liveTasks' = tasksFor(nextDeadline), sysClockFired' = sysClockFired,
    }
  }
  action deliverCallback = {
    val nextDeadline = if (alive) deadlineAfter(manualNow, setting) else -1
    all {
      pendingCallback, manualNow' = manualNow, sysNow' = sysNow, setting' = setting,
      scheduledAt' = nextDeadline, alive' = alive, timeouts' = if (alive) timeouts + 1 else timeouts,
      pendingCallback' = false, liveTasks' = tasksFor(nextDeadline), sysClockFired' = sysClockFired,
    }
  }
  action setTimeout = { nondet d = DELAYS.oneOf(); applySetTimeout(d) }
  action sendInfluencing = applySetTimeout(setting)
  action sendNonInfluencing = {
    val delivered = if (pendingCallback) 1 else 0
    val nextDeadline = if (pendingCallback) deadlineAfter(manualNow, setting) else scheduledAt
    all {
      alive, manualNow' = manualNow, sysNow' = sysNow, setting' = setting, scheduledAt' = nextDeadline,
      alive' = alive, timeouts' = timeouts + delivered, pendingCallback' = false,
      liveTasks' = tasksFor(nextDeadline), sysClockFired' = sysClockFired,
    }
  }
  action advanceSystemClock = {
    nondet delta = SYSTEM_STEPS.oneOf()
    all { not(pendingCallback), applyAdvanceSystemClock(delta) }
  }
  action timePasses = { nondet delta = MANUAL_STEPS.oneOf(); applyTimePasses(delta) }
  action stopActor = {
    val delivered = if (pendingCallback) 1 else 0
    all {
      alive, manualNow' = manualNow, sysNow' = sysNow, setting' = setting, scheduledAt' = -1,
      alive' = false, timeouts' = timeouts + delivered, pendingCallback' = false, liveTasks' = 0,
      sysClockFired' = sysClockFired,
    }
  }
  action step = any {
    setTimeout, sendInfluencing, sendNonInfluencing, advanceSystemClock, timePasses, deliverCallback, stopActor,
  }
  val invariant = and {
    timeouts >= 0, not(sysClockFired), liveTasks >= 0 and liveTasks <= 1,
    (liveTasks == 1) iff (scheduledAt >= 0),
    not(alive) implies (scheduledAt == -1 and liveTasks == 0),
    setting == 0 implies (scheduledAt == -1 and liveTasks == 0),
    scheduledAt >= 0 implies scheduledAt > manualNow,
  }

  run systemClockDoesNotFireTest =
    init.then(applySetTimeout(10)).then(applyAdvanceSystemClock(50))
      .expect(timeouts == 0 and scheduledAt == 10 and liveTasks == 1 and not(sysClockFired))
  run manualTimeFiresAndReschedulesTest =
    init.then(applySetTimeout(10)).then(applyTimePasses(10))
      .expect(pendingCallback and liveTasks == 0 and timeouts == 0)
      .then(deliverCallback).expect(timeouts == 1 and scheduledAt == 20 and liveTasks == 1 and not(pendingCallback))
  run influencingCancelsAndNonInfluencingPreservesTest =
    init.then(applySetTimeout(10)).then(applyTimePasses(5)).then(sendInfluencing)
      .then(applyTimePasses(5)).expect(timeouts == 0 and scheduledAt == 15 and liveTasks == 1)
      .then(sendNonInfluencing).then(applyTimePasses(5)).then(deliverCallback)
      .expect(timeouts == 1 and scheduledAt == 25 and liveTasks == 1)
  run stopCancelsTimeoutTest =
    init.then(applySetTimeout(10)).then(stopActor).then(applyTimePasses(20))
      .expect(timeouts == 0 and not(alive) and liveTasks == 0)
}
