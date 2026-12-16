// SPDX-License-Identifier: Apache-2.0
//
// Receive timeout scheduling through an injected ManualScheduler (issue #575).
//
// Pekko v2.0.0 schedules receive timeouts on `system.scheduler.scheduleOnce`
// (`actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:76`),
// so when `SchedulerSetup` injects `ManualScheduler` (mirroring
// `ExplicitlyTriggeredScheduler`), advancing the system's monotonic clock never
// fires a receive timeout; only `ManualScheduler::time_passes` does.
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

  // Under an injected ManualScheduler, advancing the system clock alone never
  // fires a scheduled receive timeout.
  pure def firesOnSystemClock(at: int, sn: int): bool = false

  pure def deadlineAfter(now: int, delay: int): int =
    if (delay > 0) now + delay else -1

  action init = all {
    manualNow' = 0, sysNow' = 0, setting' = 0, scheduledAt' = -1, alive' = true, timeouts' = 0,
  }

  action applySetTimeout(d: int): bool = all {
    alive, manualNow' = manualNow, sysNow' = sysNow, setting' = d,
    scheduledAt' = deadlineAfter(manualNow, d), alive' = alive, timeouts' = timeouts,
  }

  action applyAdvanceSystemClock(delta: int): bool = {
    val nextSys = sysNow + delta
    val fired = alive and firesOnSystemClock(scheduledAt, nextSys)
    all {
      manualNow' = manualNow,
      sysNow' = nextSys,
      setting' = setting,
      scheduledAt' = if (fired) deadlineAfter(manualNow, setting) else scheduledAt,
      alive' = alive,
      timeouts' = if (fired) timeouts + 1 else timeouts,
    }
  }

  action applyTimePasses(delta: int): bool = {
    val nextManual = manualNow + delta
    val fired = alive and scheduledAt >= 0 and nextManual >= scheduledAt
    all {
      manualNow' = nextManual,
      sysNow' = sysNow,
      setting' = setting,
      scheduledAt' = if (fired) deadlineAfter(nextManual, setting) else scheduledAt,
      alive' = alive,
      timeouts' = if (fired) timeouts + 1 else timeouts,
    }
  }

  action setTimeout = {
    nondet d = DELAYS.oneOf()
    applySetTimeout(d)
  }

  action sendInfluencing = applySetTimeout(setting)

  action sendNonInfluencing = all {
    alive, manualNow' = manualNow, sysNow' = sysNow, setting' = setting,
    scheduledAt' = scheduledAt, alive' = alive, timeouts' = timeouts,
  }

  action advanceSystemClock = {
    nondet delta = SYSTEM_STEPS.oneOf()
    applyAdvanceSystemClock(delta)
  }

  action timePasses = {
    nondet delta = MANUAL_STEPS.oneOf()
    applyTimePasses(delta)
  }

  action stopActor = all {
    alive, manualNow' = manualNow, sysNow' = sysNow, setting' = setting,
    scheduledAt' = -1, alive' = false, timeouts' = timeouts,
  }

  action step = any { setTimeout, sendInfluencing, sendNonInfluencing, advanceSystemClock, timePasses, stopActor }

  val invariant = and {
    timeouts >= 0,
    not(alive) implies scheduledAt == -1,
    setting == 0 implies scheduledAt == -1,
    scheduledAt >= 0 implies scheduledAt > manualNow,
  }

  run systemClockDoesNotFireTest =
    init.then(applySetTimeout(10)).then(applyAdvanceSystemClock(50))
      .expect(timeouts == 0 and scheduledAt == 10)

  run manualTimeFiresAndReschedulesTest =
    init.then(applySetTimeout(10)).then(applyTimePasses(10))
      .expect(timeouts == 1 and scheduledAt == 20)

  run influencingCancelsAndNonInfluencingPreservesTest =
    init.then(applySetTimeout(10)).then(applyTimePasses(5)).then(sendInfluencing)
      .then(applyTimePasses(5)).expect(timeouts == 0 and scheduledAt == 15)
      .then(sendNonInfluencing).then(applyTimePasses(5))
      .expect(timeouts == 1 and scheduledAt == 25)

  run stopCancelsTimeoutTest =
    init.then(applySetTimeout(10)).then(stopActor).then(applyTimePasses(20))
      .expect(timeouts == 0 and not(alive))
}
