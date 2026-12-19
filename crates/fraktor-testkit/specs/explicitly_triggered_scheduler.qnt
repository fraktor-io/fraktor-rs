// spec-kind: interface
// ExplicitlyTriggeredScheduler / ManualScheduler
// (crates/fraktor-testkit/src/manual_scheduler.rs), clean-room model from
// Pekko v2.0.0 ExplicitlyTriggeredSchedulerSpec.scala:24-105 and the Rust
// scheduler's lifecycle/re-entrancy contract:
//
// - Repeating tasks with zero initial delay run immediately during `schedule`,
//   and again at every `interval` reached by `time_passes`.
// - Repeating tasks with positive initial delay first run when virtual time
//   reaches `initialDelay`, then every `interval`.
// - One-shot tasks (`schedule_once`) run at most once when virtual time reaches
//   their deadline.
// - Identical callbacks scheduled multiple times receive distinct registration
//   IDs (`1..=3`), so cancelling one cancels only that registration.
// - Cancelling a pending task returns true and prevents any future firing;
//   cancelling a completed, already-cancelled, or dropped-scheduler task
//   returns false.
// - Rust-specific abnormal transitions:
//   1. In-flight / deferred callback: cancelling a repeating task from inside
//      its own callback stops subsequent reschedules.
//   2. Unexecuted Drop / unwind: dropping `ManualScheduler` while task handles
//      remain makes `cancel()` return false; panicking inside a repeating
//      callback unwinds `RunningRegistration::drop` (removing the registration)
//      and `AdvanceGuard::drop` (releasing the advance lock so later
//      `time_passes` calls succeed).
//   3. Callback re-entrancy: calling `time_passes` from inside a callback
//      panics and releases `AdvanceGuard` without corrupting the clock.
//
// The kernel `Scheduler` trait on ManualScheduler (#573), from Pekko v2.0.0
// ExplicitlyTriggeredScheduler.scala:98-132:
// - A task scheduled through the trait (`stoppable`) may return
//   `RepeatControl::Stop`, fraktor's form of a body that throws: the job is
//   dropped and never runs again, and its handle is not marked cancelled.
//   A stop on the immediate run of a zero initial delay drops it before the
//   handle exists (in-flight transition before the caller holds the handle).
// - `cancel` marks the handle cancelled whatever it returns, so
//   `is_cancelled` is true after cancelling a completed or dropped task.
module explicitly_triggered_scheduler {
  type TaskSlot = {
    hasHandle: bool,
    active: bool,
    repeating: bool,
    nextDue: int,
    slotRuns: int,
    stoppable: bool,
    flagged: bool,
  }

  pure val EMPTY_SLOT: TaskSlot = {
    hasHandle: false,
    active: false,
    repeating: false,
    nextDue: 0,
    slotRuns: 0,
    stoppable: false,
    flagged: false,
  }

  pure def firesInWindow(slot: TaskSlot, target: int): int =
    if (not(slot.active) or slot.nextDue > target) 0
    else if (slot.repeating) 1 + ((target - slot.nextDue) / 5)
    else 1

  pure def advanceSlot(slot: TaskSlot, target: int): TaskSlot =
    if (not(slot.active) or slot.nextDue > target) slot
    else if (slot.repeating)
      {
        ...slot,
        nextDue: slot.nextDue + firesInWindow(slot, target) * 5,
        slotRuns: slot.slotRuns + firesInWindow(slot, target),
      }
    else
      { ...slot, active: false, slotRuns: slot.slotRuns + firesInWindow(slot, target) }

  pure def slotDueAfter(slot: TaskSlot, target: int): bool =
    not(slot.active) or slot.nextDue > target

  pure def slotFuture(slot: TaskSlot, clock: int): bool =
    slot.active implies slot.nextDue > clock

  pure def slotOneShotOk(slot: TaskSlot): bool =
    not(slot.repeating) implies slot.slotRuns <= 1

  var now: int
  var schedulerAlive: bool
  var s1: TaskSlot
  var s2: TaskSlot
  var s3: TaskSlot
  var fired: int
  var lastCancelResult: bool
  var expectedAfterCancellation: int
  var reentrantRejected: bool
  var inFlightCancelled: int
  var callbackPanics: int
  var lastIsCancelled: bool
  var ops: int

  def getSlot(id: int): TaskSlot =
    if (id == 1) s1 else if (id == 2) s2 else s3

  // One bit per active registration. Excluding slot 0 keeps all three bits.
  def activeRegistrationsExcept(id: int): int =
    (if (id != 1 and s1.active) 1 else 0)
      + (if (id != 2 and s2.active) 2 else 0)
      + (if (id != 3 and s3.active) 4 else 0)

  action setSlot(id: int, updated: TaskSlot): bool = all {
    s1' = if (id == 1) updated else s1,
    s2' = if (id == 2) updated else s2,
    s3' = if (id == 3) updated else s3,
  }

  // Nanoseconds. A delayed repeat only needs its first deadline at registration.
  pure def registrationFits(clock: int, delay: int, repeating: bool, period: int, limit: int): bool =
    (not(repeating) or period > 0) and clock + delay <= limit
      and (not(repeating) or delay > 0 or clock + period <= limit)

  pure val registrationBoundaries = and {
    not(registrationFits(0, 1, true, 0, 5)),
    not(registrationFits(1, 5, false, 0, 5)),
    not(registrationFits(1, 0, true, 5, 5)),
    registrationFits(1, 4, false, 0, 5),
    registrationFits(1, 0, true, 4, 5),
    registrationFits(1, 4, true, 5, 5),
  }

  action init = all {
    now' = 0,
    schedulerAlive' = true,
    s1' = EMPTY_SLOT,
    s2' = EMPTY_SLOT,
    s3' = EMPTY_SLOT,
    fired' = 0,
    lastCancelResult' = false,
    expectedAfterCancellation' = -1,
    reentrantRejected' = false,
    inFlightCancelled' = 0,
    callbackPanics' = 0,
    lastIsCancelled' = false,
    ops' = 0,
  }

  action scheduleRepeating(id: int, initialDelay: int, interval: int): bool =
    scheduleRepeatingVia(id, initialDelay, interval, false)

  // The same registration made through the kernel `Scheduler` trait
  // (`schedule_with_fixed_delay`), whose task may return `RepeatControl::Stop`.
  action scheduleTaskRepeating(id: int, initialDelay: int, interval: int): bool =
    scheduleRepeatingVia(id, initialDelay, interval, true)

  action scheduleRepeatingVia(id: int, initialDelay: int, interval: int, stoppable: bool): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    not(getSlot(id).active),
    initialDelay >= 0,
    interval == 5,
    ops < 8,
    val immediate = initialDelay == 0
    val nextDue = if (immediate) now + interval else now + initialDelay
    val delta = if (immediate) 1 else 0
    all {
      setSlot(id, {
        hasHandle: true,
        active: true,
        repeating: true,
        nextDue: nextDue,
        slotRuns: delta,
        stoppable: stoppable,
        flagged: false,
      }),
      fired' = fired + delta,
      now' = now,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  action scheduleOnce(id: int, delay: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    not(getSlot(id).active),
    delay >= 0,
    ops < 8,
    val immediate = delay == 0
    val delta = if (immediate) 1 else 0
    all {
      setSlot(id, {
        hasHandle: true,
        active: not(immediate),
        repeating: false,
        nextDue: now + delay,
        slotRuns: delta,
        stoppable: false,
        flagged: false,
      }),
      fired' = fired + delta,
      now' = now,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  action cancelTask(id: int): bool = all {
    id == 1 or id == 2 or id == 3,
    ops < 8,
    val slot = getSlot(id)
    val canCancel = schedulerAlive and slot.active
    all {
      setSlot(id, { ...slot, active: false, flagged: slot.hasHandle }),
      lastCancelResult' = canCancel,
      expectedAfterCancellation' = activeRegistrationsExcept(if (canCancel) id else 0),
      now' = now,
      schedulerAlive' = schedulerAlive,
      fired' = fired,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  action timePasses(amount: int): bool = all {
    schedulerAlive,
    amount >= 0,
    ops < 8,
    val target = now + amount
    val d1 = firesInWindow(s1, target)
    val d2 = firesInWindow(s2, target)
    val d3 = firesInWindow(s3, target)
    all {
      now' = target,
      s1' = advanceSlot(s1, target),
      s2' = advanceSlot(s2, target),
      s3' = advanceSlot(s3, target),
      fired' = fired + d1 + d2 + d3,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  // Rust abnormal transition 1 (in-flight / deferred): a repeating callback
  // cancels its own handle while executing, so it runs once at its deadline
  // and does not reschedule.
  action cancelInCallback(id: int, amount: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    getSlot(id).active,
    getSlot(id).repeating,
    ops < 8,
    val slot = getSlot(id)
    val target = now + amount
    all {
      target == slot.nextDue,
      id == 1 or slotDueAfter(s1, target),
      id == 2 or slotDueAfter(s2, target),
      id == 3 or slotDueAfter(s3, target),
      now' = target,
      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),
      fired' = fired + 1,
      lastCancelResult' = true,
      inFlightCancelled' = inFlightCancelled + 1,
      expectedAfterCancellation' = activeRegistrationsExcept(id),
      schedulerAlive' = schedulerAlive,
      reentrantRejected' = reentrantRejected,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  // An unwind removes the repeating registration and releases the advance.
  action panicInCallback(id: int, amount: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    getSlot(id).active,
    getSlot(id).repeating,
    ops < 8,
    val slot = getSlot(id)
    val target = now + amount
    all {
      target == slot.nextDue,
      id == 1 or slotDueAfter(s1, target),
      id == 2 or slotDueAfter(s2, target),
      id == 3 or slotDueAfter(s3, target),
      now' = target,
      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),
      fired' = fired + 1,
      callbackPanics' = callbackPanics + 1,
      lastIsCancelled' = lastIsCancelled,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      ops' = ops + 1,
    }
  }

  // Rust abnormal transition 3 (callback re-entrancy): a callback calls
  // time_passes re-entrantly; ManualScheduler panics and unwinds cleanly.
  action reentrantTimePasses(id: int, amount: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    getSlot(id).active,
    ops < 8,
    val slot = getSlot(id)
    val target = now + amount
    all {
      target == slot.nextDue,
      id == 1 or slotDueAfter(s1, target),
      id == 2 or slotDueAfter(s2, target),
      id == 3 or slotDueAfter(s3, target),
      now' = target,
      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),
      fired' = fired + 1,
      reentrantRejected' = true,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  // A task scheduled through the trait returns `RepeatControl::Stop` when it
  // runs at its deadline: the registration is dropped, as a throwing body is
  // in Pekko, and the handle is left unmarked.
  action stopInCallback(id: int, amount: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    getSlot(id).active,
    getSlot(id).repeating,
    getSlot(id).stoppable,
    ops < 8,
    val slot = getSlot(id)
    val target = now + amount
    all {
      target == slot.nextDue,
      id == 1 or slotDueAfter(s1, target),
      id == 2 or slotDueAfter(s2, target),
      id == 3 or slotDueAfter(s3, target),
      now' = target,
      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),
      fired' = fired + 1,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  // In-flight before the handle exists: a zero initial delay runs the task
  // during the trait call, and it returns `RepeatControl::Stop` there.
  action scheduleTaskStoppingAtOnce(id: int, interval: int): bool = all {
    schedulerAlive,
    id == 1 or id == 2 or id == 3,
    not(getSlot(id).active),
    interval == 5,
    ops < 8,
    all {
      setSlot(id, {
        hasHandle: true,
        active: false,
        repeating: true,
        nextDue: now,
        slotRuns: 1,
        stoppable: true,
        flagged: false,
      }),
      fired' = fired + 1,
      now' = now,
      schedulerAlive' = schedulerAlive,
      lastCancelResult' = lastCancelResult,
      expectedAfterCancellation' = -1,
      reentrantRejected' = reentrantRejected,
      inFlightCancelled' = inFlightCancelled,
      callbackPanics' = callbackPanics,
      lastIsCancelled' = lastIsCancelled,
      ops' = ops + 1,
    }
  }

  // `Cancellable::is_cancelled` of the handle of `id`.
  action queryCancelled(id: int): bool = all {
    id == 1 or id == 2 or id == 3,
    ops < 8,
    lastIsCancelled' = getSlot(id).flagged,
    now' = now,
    schedulerAlive' = schedulerAlive,
    s1' = s1,
    s2' = s2,
    s3' = s3,
    fired' = fired,
    lastCancelResult' = lastCancelResult,
    expectedAfterCancellation' = expectedAfterCancellation,
    reentrantRejected' = reentrantRejected,
    inFlightCancelled' = inFlightCancelled,
    callbackPanics' = callbackPanics,
    ops' = ops + 1,
  }

  // Rust abnormal transition 2 (Drop): dropping the scheduler invalidates all
  // live handles; subsequent cancelTask(id) calls return false.
  action dropScheduler = all {
    schedulerAlive,
    ops < 8,
    schedulerAlive' = false,
    s1' = { ...s1, active: false },
    s2' = { ...s2, active: false },
    s3' = { ...s3, active: false },
    now' = now,
    fired' = fired,
    lastCancelResult' = lastCancelResult,
    expectedAfterCancellation' = -1,
    reentrantRejected' = reentrantRejected,
    inFlightCancelled' = inFlightCancelled,
    callbackPanics' = callbackPanics,
    lastIsCancelled' = lastIsCancelled,
    ops' = ops + 1,
  }

  action idle = all {
    ops >= 8,
    now' = now,
    schedulerAlive' = schedulerAlive,
    s1' = s1,
    s2' = s2,
    s3' = s3,
    fired' = fired,
    lastCancelResult' = lastCancelResult,
    expectedAfterCancellation' = expectedAfterCancellation,
    reentrantRejected' = reentrantRejected,
    inFlightCancelled' = inFlightCancelled,
    callbackPanics' = callbackPanics,
    lastIsCancelled' = lastIsCancelled,
    ops' = ops,
  }

  action step = any {
    scheduleRepeating(1, 0, 5),
    scheduleRepeating(1, 5, 5),
    scheduleTaskRepeating(2, 5, 5),
    scheduleTaskStoppingAtOnce(3, 5),
    scheduleOnce(1, 5),
    scheduleOnce(2, 1),
    cancelTask(1),
    cancelTask(2),
    cancelInCallback(1, s1.nextDue - now),
    panicInCallback(1, s1.nextDue - now),
    reentrantTimePasses(1, s1.nextDue - now),
    stopInCallback(2, s2.nextDue - now),
    timePasses(2),
    timePasses(7),
    dropScheduler,
    idle,
  }

  val nonNegativeClock = now >= 0
  val activeDeadlinesInFuture = slotFuture(s1, now) and slotFuture(s2, now) and slotFuture(s3, now)
  val oneShotAtMostOnce = slotOneShotOk(s1) and slotOneShotOk(s2) and slotOneShotOk(s3)
  val firedNonNegative = fired >= 0
  val cancellationRemovesOnlyItsRegistration =
    expectedAfterCancellation >= 0 implies activeRegistrationsExcept(0) == expectedAfterCancellation
  val droppedSchedulerHasNoActiveTasks =
    not(schedulerAlive) implies (not(s1.active) and not(s2.active) and not(s3.active)
      and (expectedAfterCancellation >= 0 implies not(lastCancelResult)))

  // A handle that reports itself cancelled has no pending run behind it.
  val cancelledHandleHasNoPendingRun =
    (s1.flagged implies not(s1.active)) and (s2.flagged implies not(s2.active)) and (s3.flagged implies not(s3.active))

  val invariant =
    registrationBoundaries
      and nonNegativeClock
      and cancelledHandleHasNoPendingRun
      and activeDeadlinesInFuture
      and oneShotAtMostOnce
      and firedNonNegative
      and cancellationRemovesOnlyItsRegistration
      and droppedSchedulerHasNoActiveTasks

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:24
  run executeScheduledTaskTest =
    init
      .then(scheduleRepeating(1, 0, 5))
      .then(timePasses(12))
      .expect(now == 12 and fired == 3 and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:32
  run executeScheduledTaskWithInitialDelayTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(timePasses(12))
      .expect(now == 12 and fired == 2 and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:40
  run executeScheduledTaskOnlyOnceTest =
    init
      .then(scheduleOnce(1, 5))
      .then(timePasses(100))
      .then(timePasses(5))
      .expect(now == 105 and fired == 1 and not(s1.active) and invariant)

  // Pekko ExplicitlyTriggeredScheduler.scala:84-91: a task runs once its time is at most the new time
  run executeScheduledTaskAtItsDeadlineTest =
    init
      .then(scheduleOnce(1, 5))
      .then(timePasses(4))
      .expect(now == 4 and fired == 0 and s1.active and invariant)
      .then(timePasses(1))
      .expect(now == 5 and fired == 1 and not(s1.active) and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:48
  run scheduleMultipleIdenticalTasksTest =
    init
      .then(scheduleOnce(1, 1))
      .then(scheduleOnce(2, 1))
      .then(scheduleOnce(3, 1))
      .then(timePasses(2))
      .expect(now == 2 and fired == 3 and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:58
  run cancelScheduledTaskTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(timePasses(7))
      .then(cancelTask(1))
      .then(timePasses(4))
      .expect(now == 11 and fired == 1 and lastCancelResult and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:71
  run cancelOneOutOfManyScheduledTasksTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(scheduleRepeating(2, 5, 5))
      .then(scheduleRepeating(3, 5, 5))
      .then(timePasses(7))
      .then(cancelTask(2))
      .then(timePasses(4))
      .expect(now == 11 and fired == 5 and lastCancelResult and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:86
  run notExecuteTaskIfCancelledImmediatelyTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(cancelTask(1))
      .then(timePasses(7))
      .expect(now == 7 and fired == 0 and lastCancelResult and invariant)

  // Pekko ExplicitlyTriggeredSchedulerSpec.scala:95
  run allowToMoveInTimeManyTimesTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(timePasses(7))
      .then(timePasses(1))
      .then(timePasses(10))
      .expect(now == 18 and fired == 3 and invariant)

  // Rust abnormal transition 1: in-flight self-cancel stops future repeats
  run cancelInCallbackStopsRescheduleTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(cancelInCallback(1, 5))
      .then(timePasses(10))
      .expect(now == 15 and fired == 1 and inFlightCancelled == 1 and lastCancelResult and invariant)

  // Rust abnormal transition 2: panic unwinds RunningRegistration and AdvanceGuard
  run panicInCallbackUnwindsCleanlyTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(panicInCallback(1, 5))
      .then(cancelTask(1))
      .then(scheduleOnce(2, 3))
      .then(timePasses(5))
      .expect(now == 10 and fired == 2 and callbackPanics == 1 and not(lastCancelResult) and invariant)

  // Rust abnormal transition 3: re-entrant time_passes rejected
  run reentrantTimePassesRejectedTest =
    init
      .then(scheduleOnce(1, 5))
      .then(reentrantTimePasses(1, 5))
      .then(cancelTask(1))
      .then(timePasses(4))
      .expect(now == 9 and fired == 1 and reentrantRejected and not(lastCancelResult) and invariant)

  // Rust abnormal transition 2: Drop scheduler makes cancel return false
  run dropSchedulerCancelReturnsFalseTest =
    init
      .then(scheduleRepeating(1, 5, 5))
      .then(dropScheduler)
      .then(cancelTask(1))
      .expect(not(schedulerAlive) and not(lastCancelResult) and fired == 0 and invariant)

  // #573: a trait task that returns Stop at its deadline is not run again,
  // and its handle stays unmarked; cancelling it afterwards removes nothing.
  run stopInCallbackRetiresTaskTest =
    init
      .then(scheduleTaskRepeating(2, 5, 5))
      .then(stopInCallback(2, 5))
      .then(timePasses(10))
      .then(queryCancelled(2))
      .then(cancelTask(2))
      .expect(now == 15 and fired == 1 and not(lastIsCancelled) and not(lastCancelResult) and invariant)

  // #573: Stop on the immediate run of a zero initial delay, before the
  // caller holds the handle.
  run stopOnImmediateRunTest =
    init
      .then(scheduleTaskStoppingAtOnce(3, 5))
      .then(timePasses(10))
      .then(queryCancelled(3))
      .expect(now == 10 and fired == 1 and not(s3.active) and not(lastIsCancelled) and invariant)

  // #573, ExplicitlyTriggeredScheduler.scala:124-132: cancel marks the handle
  // whatever it returns, here after the one-shot already ran.
  run cancelMarksHandleWhateverItReturnsTest =
    init
      .then(scheduleOnce(1, 5))
      .then(queryCancelled(1))
      .then(timePasses(5))
      .then(cancelTask(1))
      .then(queryCancelled(1))
      .expect(fired == 1 and not(lastCancelResult) and lastIsCancelled and invariant)

  run cancelAbsentHandleTest =
    init
      .then(cancelTask(2))
      .then(queryCancelled(2))
      .expect(not(lastCancelResult) and not(lastIsCancelled) and invariant)
}
