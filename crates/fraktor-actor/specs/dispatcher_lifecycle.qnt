// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// The life of one thread pool dispatcher's executor (#1513): the count of its
// inhabitants, the shutdown it schedules once that count reaches zero, and
// the executor it makes again when work comes after a shutdown.
//
// Written from Pekko v2.0.0 alone (clean room):
// - `dispatch/AbstractDispatcher.scala:196-262`: `attach`, `detach`,
//   `unbatchedExecute` (a task is an inhabitant while it runs), `taskCleanup`,
//   `ifSensibleToDoSoThenScheduleShutdown` and `scheduleShutdownAction`
//   (a scheduler that refuses the timer, as after it closed, makes the
//   dispatcher shut down at once and return to UNSCHEDULED).
// - `dispatch/AbstractDispatcher.scala:287-305`: `shutdownAction`, a
//   `Scheduler.TaskRunOnClose`: SCHEDULED shuts down when no inhabitant is
//   left and returns to UNSCHEDULED, RESCHEDULED goes back to SCHEDULED and
//   schedules the timer again.
// - `dispatch/Dispatcher.scala:52-56, 146-150`: `LazyExecutorServiceDelegate`;
//   `shutdown` swaps in a fresh lazy delegate, so the next task makes a new
//   executor.
// - `reference.conf:617-618`: `shutdown-timeout = 1s`.
//
// The model keeps one dispatcher and at most `MAX_INHABITANTS` inhabitants
// (actors attached, or tasks running). `timers` is the number of shutdown
// actions waiting in the scheduler: the three schedule states hold exactly
// one of them while not UNSCHEDULED. `schedulerOpen` turns false when the
// system closes its scheduler or the scheduler is dropped.
// `terminate` is fraktor's system termination, which shuts every executor
// down after the scheduler closed (design doc §4.3 T7).
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: the timer fires between any two other steps, including an
//   attach that has not yet asked for its executor (`use`).
// - unrun Drop: `dropTimer` is loss of the scheduler with a queued shutdown
//   action. The action is dropped unrun and future schedules are refused.
// - re-entry: shutting an executor down may drop the tasks it queued, whose
//   inhabitants then leave; `leave` may follow any shutdown step, and the
//   executor is shut down outside the lock that the decision took.
//
// Broken modes, each the negative control of one invariant:
// - `noRecreate`: a shut down executor is not made again (no lazy delegate).
//   An inhabitant then finds no executor (`noStranded`).
// - `ignoreInhabitants`: the timer shuts down without looking at the
//   inhabitants (`noShutdownWithInhabitants`).
// - `forgetSchedule`: the last inhabitant leaves without scheduling a
//   shutdown, so an idle executor lives forever (`idleExecutorIsScheduled`).
module dispatcher_lifecycle {
  pure val UNSCHEDULED = 0
  pure val SCHEDULED = 1
  pure val RESCHEDULED = 2
  pure val MAX_INHABITANTS = 2

  // The state of `DispatcherLifecycle` in
  // crates/fraktor-actor-kernel-domain/src/dispatch/dispatcher_lifecycle.rs.
  type Lifecycle = { inhabitants: int, schedule: int, live: bool }

  // What the caller does after a step: the `LifecycleStep` of the domain.
  type Outcome = { next: Lifecycle, step: str }

  var mode: str
  var inhabitants: int
  var schedule: int
  var live: bool
  var timers: int
  var schedulerOpen: bool
  var shutdowns: int
  var badShutdown: bool
  var badCreate: bool
  var stranded: bool

  pure def stay(l: Lifecycle): Outcome = { next: l, step: "Nothing" }

  // `addInhabitants(+1)` of `register` and `unbatchedExecute`.
  pure def attach(l: Lifecycle): Outcome = stay({ ...l, inhabitants: l.inhabitants + 1 })

  // `ifSensibleToDoSoThenScheduleShutdown`, once no inhabitant is left.
  pure def onIdle(m: str, l: Lifecycle): Outcome =
    if (m == "forgetSchedule") stay(l)
    else if (l.schedule == UNSCHEDULED) { next: { ...l, schedule: SCHEDULED }, step: "ScheduleShutdown" }
    else if (l.schedule == SCHEDULED) stay({ ...l, schedule: RESCHEDULED })
    else stay(l)

  // `unregister` and `taskCleanup`: `addInhabitants(-1)`, then the schedule.
  pure def detach(m: str, l: Lifecycle): Outcome =
    if (l.inhabitants == 0) stay(l)
    else if (l.inhabitants == 1) onIdle(m, { ...l, inhabitants: 0 })
    else stay({ ...l, inhabitants: l.inhabitants - 1 })

  // `shutdown()` of an idle dispatcher whose executor exists.
  pure def shutIfIdle(l: Lifecycle): Outcome =
    if (l.inhabitants == 0 and l.live) { next: { ...l, live: false }, step: "ShutdownExecutor" }
    else stay(l)

  // `shutdownAction.run`.
  pure def timerFired(m: str, l: Lifecycle): Outcome =
    if (l.schedule == SCHEDULED)
      if (m == "ignoreInhabitants" and l.live) { next: { ...l, schedule: UNSCHEDULED, live: false }, step: "ShutdownExecutor" }
      else shutIfIdle({ ...l, schedule: UNSCHEDULED })
    else if (l.schedule == RESCHEDULED) { next: { ...l, schedule: SCHEDULED }, step: "ScheduleShutdown" }
    else stay(l)

  // The `IllegalStateException` branch of `scheduleShutdownAction`, and a
  // shutdown action dropped without running.
  pure def scheduleRefused(l: Lifecycle): Outcome = shutIfIdle({ ...l, schedule: UNSCHEDULED })

  // The lazy delegate: a caller that holds an inhabitant gets an executor,
  // made when none exists.
  pure def ensureExecutor(m: str, l: Lifecycle, made: int): Outcome =
    if (l.inhabitants == 0) stay(l)
    else if (l.live) stay(l)
    else if (m == "noRecreate" and made > 0) stay(l)
    else { next: { ...l, live: true }, step: "CreateExecutor" }

  // fraktor's system termination: every executor is shut down.
  pure def terminateLifecycle(l: Lifecycle): Outcome =
    if (l.live) { next: { ...l, live: false }, step: "ShutdownExecutor" } else stay(l)

  val current: Lifecycle = { inhabitants: inhabitants, schedule: schedule, live: live }

  // Applies `o`, and the timer a `ScheduleShutdown` asks for: the scheduler
  // takes it while open, and refuses it once closed.
  action settle(o: Outcome, timersLeft: int, open: bool, forced: bool): bool = {
    val refused = if (o.step == "ScheduleShutdown" and not(open)) scheduleRefused(o.next) else stay(o.next)
    val after = refused.next
    val shut = o.step == "ShutdownExecutor" or refused.step == "ShutdownExecutor"
    all {
      inhabitants' = after.inhabitants,
      schedule' = after.schedule,
      live' = after.live,
      timers' = if (o.step == "ScheduleShutdown" and open) timersLeft + 1 else timersLeft,
      schedulerOpen' = open,
      shutdowns' = if (shut) shutdowns + 1 else shutdowns,
      badShutdown' = (badShutdown or (shut and not(forced) and after.inhabitants > 0)),
      badCreate' = (badCreate or (o.step == "CreateExecutor" and o.next.inhabitants == 0)),
      stranded' = stranded,
      mode' = mode,
    }
  }

  action initWith(m: str): bool = all {
    mode' = m,
    inhabitants' = 0,
    schedule' = UNSCHEDULED,
    live' = false,
    timers' = 0,
    schedulerOpen' = true,
    shutdowns' = 0,
    badShutdown' = false,
    badCreate' = false,
    stranded' = false,
  }

  action init = initWith("fixed")
  action initNoRecreate = initWith("noRecreate")
  action initIgnoreInhabitants = initWith("ignoreInhabitants")
  action initForgetSchedule = initWith("forgetSchedule")

  // An actor attaches, or a task is handed to the dispatcher.
  action arrive = all { inhabitants < MAX_INHABITANTS, settle(attach(current), timers, schedulerOpen, false) }

  // An inhabitant asks for the executor, to hand it a mailbox run or a task.
  action use = all {
    inhabitants > 0,
    val o = ensureExecutor(mode, current, shutdowns)
    all {
      inhabitants' = o.next.inhabitants,
      schedule' = o.next.schedule,
      live' = o.next.live,
      timers' = timers,
      schedulerOpen' = schedulerOpen,
      shutdowns' = shutdowns,
      badShutdown' = badShutdown,
      badCreate' = (badCreate or (o.step == "CreateExecutor" and o.next.inhabitants == 0)),
      stranded' = (stranded or not(o.next.live)),
      mode' = mode,
    },
  }

  // An actor detaches, or a task ends.
  action leave = all { inhabitants > 0, settle(detach(mode, current), timers, schedulerOpen, false) }

  // The scheduler runs the shutdown action after `shutdown-timeout`.
  action fire = all { timers > 0, settle(timerFired(mode, current), timers - 1, schedulerOpen, false) }

  // The scheduler is dropped with the shutdown action still pending.
  action dropTimer = all { timers > 0, settle(scheduleRefused(current), timers - 1, false, false) }

  // The system closes its scheduler, which runs the waiting action at once
  // (`TaskRunOnClose`); a timer it asks for again is refused.
  action closeScheduler = all {
    schedulerOpen,
    if (timers > 0) settle(timerFired(mode, current), timers - 1, false, false)
    else settle(stay(current), timers, false, false),
  }

  // The system shuts every executor down after closing its scheduler.
  action terminate = all { not(schedulerOpen), settle(terminateLifecycle(current), timers, schedulerOpen, true) }

  action step = any { arrive, use, leave, fire, dropTimer, closeScheduler, terminate }

  // A shutdown action waits in the scheduler exactly while the dispatcher is
  // not UNSCHEDULED.
  val timersMatchSchedule: bool = (schedule == UNSCHEDULED) == (timers == 0) and timers <= 1

  // Only termination shuts an executor down while it has inhabitants.
  val noShutdownWithInhabitants: bool = not(badShutdown)

  // An executor is made only for a caller that holds an inhabitant.
  val noCreateWithoutInhabitant: bool = not(badCreate)

  // An inhabitant that asks for the executor always gets one.
  val noStranded: bool = not(stranded)

  // An idle executor is always on its way to shut down: its shutdown is
  // scheduled while the scheduler is open, and it is gone once closed.
  val idleExecutorIsScheduled: bool =
    (inhabitants == 0 and live) implies (schedulerOpen and schedule != UNSCHEDULED)

  // Once the scheduler closed, no shutdown is scheduled: it ran the waiting
  // action and refuses new ones.
  val closedIsUnscheduled: bool = schedulerOpen or schedule == UNSCHEDULED

  val invariant: bool = all {
    timersMatchSchedule,
    closedIsUnscheduled,
    noShutdownWithInhabitants,
    noCreateWithoutInhabitant,
    noStranded,
    idleExecutorIsScheduled,
    inhabitants >= 0,
    inhabitants <= MAX_INHABITANTS,
  }

  // An actor comes and goes: the shutdown is scheduled and the timer shuts
  // the executor down.
  run idleShutsDownAfterTimeoutTest =
    init.then(arrive).then(use).then(leave).then(fire)
      .expect(not(live) and shutdowns == 1 and schedule == UNSCHEDULED and timers == 0 and invariant)

  // A new actor arrives before the timer fires: the timer finds an
  // inhabitant and leaves the executor running.
  run arrivalBeforeTimeoutKeepsExecutorTest =
    init.then(arrive).then(use).then(leave).then(arrive).then(use).then(fire)
      .expect(live and inhabitants == 1 and shutdowns == 0 and schedule == UNSCHEDULED and invariant)

  // The actor leaves again while the first timer waits: RESCHEDULED, and the
  // timer schedules itself once more before it shuts the executor down.
  run leavingTwiceReschedulesTest =
    init.then(arrive).then(use).then(leave).then(arrive).then(use).then(leave).then(fire).then(fire)
      .expect(not(live) and shutdowns == 1 and schedule == UNSCHEDULED and timers == 0 and invariant)

  // Work after a shutdown makes the executor again (LazyExecutorServiceDelegate).
  run workAfterShutdownRecreatesTest =
    init.then(arrive).then(use).then(leave).then(fire).then(arrive).then(use)
      .expect(live and inhabitants == 1 and shutdowns == 1 and invariant)

  // DispatcherShutdownSpec: the system terminates, then a task runs on the
  // dispatcher. It makes the executor again, and once it ends the closed
  // scheduler refuses the timer, so the executor shuts down at once.
  run taskAfterTerminateShutsDownTest =
    init.then(arrive).then(use).then(closeScheduler).then(leave).then(terminate).then(arrive).then(use).then(leave)
      .expect(not(live) and inhabitants == 0 and shutdowns == 2 and schedule == UNSCHEDULED and invariant)

  // The scheduler closes while the shutdown waits: it runs the action at once.
  run closingRunsTheWaitingShutdownTest =
    init.then(arrive).then(use).then(leave).then(closeScheduler)
      .expect(not(live) and shutdowns == 1 and timers == 0 and schedule == UNSCHEDULED and invariant)

  // The scheduler closes while a RESCHEDULED action waits: run on close, it
  // asks for the timer again, the closed scheduler refuses it, and the idle
  // executor shuts down at once.
  run closingWhileRescheduledShutsDownTest =
    init.then(arrive).then(use).then(leave).then(arrive).then(use).then(leave).then(closeScheduler)
      .expect(not(live) and shutdowns == 1 and timers == 0 and schedule == UNSCHEDULED and invariant)

  // Losing the scheduler drops the action unrun. Later work may still
  // create an executor, whose shutdown is immediate when it goes idle.
  run droppedTimerShutsDownTest =
    init.then(arrive).then(use).then(leave).then(dropTimer)
      .expect(not(live) and shutdowns == 1 and timers == 0 and not(schedulerOpen) and invariant)
      .then(arrive).then(use).then(leave)
      .expect(not(live) and shutdowns == 2 and timers == 0 and schedule == UNSCHEDULED and invariant)

  run noRecreateStrandsTest =
    initNoRecreate.then(arrive).then(use).then(leave).then(fire).then(arrive).then(use)
      .expect(not(invariant))

  run ignoreInhabitantsShutsBusyTest =
    initIgnoreInhabitants.then(arrive).then(use).then(leave).then(arrive).then(fire)
      .expect(not(invariant))

  run forgetScheduleKeepsIdleTest =
    initForgetSchedule.then(arrive).then(use).then(leave)
      .expect(not(invariant))
}
