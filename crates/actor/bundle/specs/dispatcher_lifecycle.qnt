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
// Who holds the dispatcher (#2699): its system, whoever has it as an
// execution context (`contextHeld`), and each task until it has ended, as
// `taskCleanup` refers to its dispatcher (`AbstractDispatcher.scala:208-218,
// 262`). Pekko needs no step for this. A reference keeps a dispatcher there,
// and `ActorSystem.dispatcher` is the `MessageDispatcher` itself, so a task
// runs whatever became of the system (`Dispatcher.scala:52-55, 103-118,
// 135-139`). Two steps are therefore only fraktor's:
// - `dropSystem`: the `ActorSystem` value is dropped, which terminates it when
//   nobody has. A system ends once: an executor made after the end stays up for
//   its tasks when the value is dropped. The actors go with the system, so the
//   inhabitants left are tasks.
// - `dropContext`: the last execution context is dropped.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: the timer fires between any two other steps, including an
//   attach that has not yet asked for its executor (`use`).
// - unrun Drop: `dropTimer` is loss of the scheduler with a queued shutdown
//   action. The action is dropped unrun and future schedules are refused.
// - unrun task drop (#2630): dropping an accepted task without running it does
//   not decrement inhabitants (`AbstractDispatcher.scala:55-64, 208-218`);
//   only task execution completion (normal or unwind) or submission failure
//   detaches. The executor is still shut down outside the lock that decided it.
//
// Broken modes, each the negative control of one invariant:
// - `noRecreate`: a shut down executor is not made again (no lazy delegate).
//   An inhabitant then finds no executor (`noStranded`).
// - `ignoreInhabitants`: the timer shuts down without looking at the
//   inhabitants (`noShutdownWithInhabitants`).
// - `forgetSchedule`: the last inhabitant leaves without scheduling a
//   shutdown, so an idle executor lives forever (`idleExecutorIsScheduled`).
// - `goneWithSystem`: a context only names the dispatcher, which goes with its
//   system, and a later task is refused (`noStranded`, the bug of #2699).
// - `taskHoldsNothing`: a task does not keep its dispatcher, whose executor
//   shuts down under it with the last context (`noShutdownWithInhabitants`).
module dispatcher_lifecycle {
  pure val UNSCHEDULED = 0
  pure val SCHEDULED = 1
  pure val RESCHEDULED = 2
  pure val MAX_INHABITANTS = 2

  // The state of `DispatcherLifecycle` in
  // crates/actor/kernel-domain/src/dispatch/dispatcher_lifecycle.rs.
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
  var terminated: bool
  var systemAlive: bool
  var contextHeld: bool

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

  // The system and the holders of the dispatcher stay as they are.
  action sameHolders: bool = all {
    terminated' = terminated,
    systemAlive' = systemAlive,
    contextHeld' = contextHeld,
  }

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

  // An inhabitant of `l` asks for the executor.
  action take(l: Lifecycle): bool = {
    val gone = mode == "goneWithSystem" and not(systemAlive)
    val o = if (gone) stay(l) else ensureExecutor(mode, l, shutdowns)
    all {
      inhabitants' = o.next.inhabitants,
      schedule' = o.next.schedule,
      live' = o.next.live,
      timers' = timers,
      schedulerOpen' = schedulerOpen,
      shutdowns' = shutdowns,
      badShutdown' = badShutdown,
      badCreate' = (badCreate or (o.step == "CreateExecutor" and o.next.inhabitants == 0)),
      stranded' = (stranded or gone or not(o.next.live)),
      mode' = mode,
    }
  }

  // The end of the system: it closes its scheduler, which runs the waiting
  // action and refuses another, and then shuts the executor down.
  action endSystem: bool = {
    val fired = if (timers > 0) timerFired(mode, current) else stay(current)
    val closed = if (fired.step == "ScheduleShutdown") scheduleRefused(fired.next) else fired
    val ended = terminateLifecycle(closed.next)
    all {
      inhabitants' = ended.next.inhabitants,
      schedule' = ended.next.schedule,
      live' = ended.next.live,
      timers' = 0,
      schedulerOpen' = false,
      shutdowns' = if (live) shutdowns + 1 else shutdowns,
      badShutdown' = (badShutdown or (closed.step == "ShutdownExecutor" and closed.next.inhabitants > 0)),
      badCreate' = badCreate,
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
    terminated' = false,
    systemAlive' = true,
    contextHeld' = true,
  }

  action init = initWith("fixed")
  action initNoRecreate = initWith("noRecreate")
  action initIgnoreInhabitants = initWith("ignoreInhabitants")
  action initForgetSchedule = initWith("forgetSchedule")
  action initGoneWithSystem = initWith("goneWithSystem")
  action initTaskHoldsNothing = initWith("taskHoldsNothing")

  // An actor attaches, or a task is handed to the dispatcher.
  action arrive = all {
    systemAlive or contextHeld,
    inhabitants < MAX_INHABITANTS,
    settle(attach(current), timers, schedulerOpen, false),
    sameHolders,
  }

  // An inhabitant asks for the executor, to hand it a mailbox run or a task.
  action use = all { inhabitants > 0, take(current), sameHolders }

  // An actor detaches, or a task ends.
  action leave = all { inhabitants > 0, settle(detach(mode, current), timers, schedulerOpen, false), sameHolders }

  // The scheduler runs the shutdown action after `shutdown-timeout`.
  action fire = all { timers > 0, settle(timerFired(mode, current), timers - 1, schedulerOpen, false), sameHolders }

  // The scheduler is dropped with the shutdown action still pending.
  action dropTimer = all { timers > 0, settle(scheduleRefused(current), timers - 1, false, false), sameHolders }

  // The system closes its scheduler, which runs the waiting action at once
  // (`TaskRunOnClose`); a timer it asks for again is refused.
  action closeScheduler = all {
    schedulerOpen,
    if (timers > 0) settle(timerFired(mode, current), timers - 1, false, false)
    else settle(stay(current), timers, false, false),
    sameHolders,
  }

  // The system shuts every executor down after closing its scheduler.
  action terminate = all {
    systemAlive,
    not(schedulerOpen),
    settle(terminateLifecycle(current), timers, schedulerOpen, true),
    terminated' = true,
    systemAlive' = systemAlive,
    contextHeld' = contextHeld,
  }

  // The `ActorSystem` value is dropped, terminated or not.
  action dropSystem = all {
    systemAlive,
    if (terminated) settle(stay(current), timers, schedulerOpen, false) else endSystem,
    terminated' = true,
    systemAlive' = false,
    contextHeld' = contextHeld,
  }

  // The last execution context of the dispatcher is dropped. Without a holder
  // the dispatcher goes, and shuts down the executor it has.
  action dropContext = {
    val busy = inhabitants > 0 and mode != "taskHoldsNothing"
    val o = if (systemAlive or busy or not(live)) stay(current)
            else { next: { ...current, live: false }, step: "ShutdownExecutor" }
    all {
      contextHeld,
      settle(o, timers, schedulerOpen, false),
      terminated' = terminated,
      systemAlive' = systemAlive,
      contextHeld' = false,
    }
  }

  action step = any { arrive, use, leave, fire, dropTimer, closeScheduler, terminate, dropSystem, dropContext }

  // The walks that are replayed on a real system, whose dispatcher has no
  // actor and a `shutdown-timeout` that no walk reaches. A task that is handed
  // over arrives and asks for the executor in one call.
  action submit = all { contextHeld, inhabitants < MAX_INHABITANTS, take(attach(current).next), sameHolders }

  // The system terminates, and its value stays.
  action terminateSystem = all {
    systemAlive,
    not(terminated),
    endSystem,
    terminated' = true,
    systemAlive' = systemAlive,
    contextHeld' = contextHeld,
  }

  // Nothing happens. Without this step a walk would end once nobody is left.
  action rests = all { settle(stay(current), timers, schedulerOpen, false), sameHolders }

  action keptStep = any { submit, leave, terminateSystem, dropSystem, dropContext, rests }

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

  // #2699: the system is dropped, and then a task runs on the dispatcher that
  // a context holds. The executor is made again, and shuts down after it.
  run taskAfterDropShutsDownTest =
    init.then(submit).then(leave).then(dropSystem)
      .expect(not(live) and shutdowns == 1 and invariant)
      .then(submit)
      .expect(live and not(stranded) and invariant)
      .then(leave)
      .expect(not(live) and inhabitants == 0 and shutdowns == 2 and schedule == UNSCHEDULED and invariant)

  // The same after a system that was terminated before its value is dropped.
  run taskAfterTerminateAndDropShutsDownTest =
    init.then(terminateSystem).then(dropSystem).then(submit).then(leave)
      .expect(not(live) and not(stranded) and shutdowns == 1 and invariant)

  // The end shuts down the executor that it finds. The one made after it for a
  // task stays up when the value of the system is dropped.
  run taskAfterTerminateOutlivesTheDropTest =
    init.then(submit).then(terminateSystem).then(submit).then(dropSystem)
      .expect(live and inhabitants == 2 and shutdowns == 1 and invariant)
      .then(leave).then(leave)
      .expect(not(live) and shutdowns == 2 and invariant)

  // The task is the last holder: the executor stays up until it has ended.
  run taskHoldsItsDispatcherTest =
    init.then(dropSystem).then(submit).then(dropContext)
      .expect(live and inhabitants == 1 and shutdowns == 0 and invariant)
      .then(leave)
      .expect(not(live) and shutdowns == 1 and invariant)

  run goneWithSystemStrandsTest =
    initGoneWithSystem.then(dropSystem).then(submit)
      .expect(stranded and not(invariant))

  run taskHoldsNothingShutsBusyTest =
    initTaskHoldsNothing.then(dropSystem).then(submit).then(dropContext)
      .expect(not(live) and inhabitants == 1 and not(invariant))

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
