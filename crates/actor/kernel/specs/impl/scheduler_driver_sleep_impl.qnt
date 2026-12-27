// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The signal that the scheduler's thread sleeps on, and who raises it (#3245).
//
// `schedule` of Pekko only puts its task on the queue. The thread sleeps on, takes the
// queue in when the time of its sleep is over, and then sleeps again. So a scheduling
// call never raises the signal. `close` and the drop of the last handle raise it once
// each, and the thread ends.
//
// A step ends when the thread is at rest: it sleeps, or it has ended. What the
// steps of the thread do to the wheel is in scheduler_clock_read_impl.qnt, and a
// `close` that comes while tasks run is in scheduler_worker_impl.qnt. The delays of a
// replay are so long that no task comes due.
//
// | spec | Rust |
// |---|---|
// | `scheduleOnce`, `scheduleWithFixedDelay`, `scheduleAtFixedRate` | the methods of `Scheduler`, down to `SchedulerInner::enqueue` |
// | `refuse` | the same call on a closed scheduler |
// | `sleepEnds` | `WakeSignal::wait` returns because its time is over, and the thread makes one round of `make_driver_thread` |
// | `close` | `SchedulerInner::close` |
// | `dropScheduler` | `Drop for LightArrayRevolverScheduler` |
// | `raises` | the calls of `WakeSignal::notify` on `SchedulerInner::driver_wake` |
// | `sleeps` | the calls of `WakeSignal::wait` on it |
// | `queued` | `ScheduledTasks` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight state is a task that is queued while the thread sleeps. The drop of the
// scheduler, with and without a `close` before it, is `dropScheduler`: the thread holds
// no handle while it sleeps, so the drop is not delayed. No callback runs in these steps.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:255-264, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:806-850
// Differences: Pekko's `stop` lets the sleep go on up to the next tick, and fraktor's `close` and the drop of the last
// handle raise the signal to end it at once.
module scheduler_driver_sleep_impl {
  import scheduler_driver_sleep_rules as contract from "../boundary/scheduler_driver_sleep_boundary"

  // fraktor-added: bound of the tasks on the queue, one for each way to schedule.
  pure val MAX_QUEUED = 3

  // fraktor-added: bound of the sleeps in one run of the model.
  pure val MAX_SLEEPS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-368
  type Thread = Asleep | Ended

  // fraktor-added: `Dropped`: nobody holds the scheduler any more.
  type Life = Open | Closed | Dropped

  // fraktor-added: one record. `raises` counts how often the signal of the thread was raised, and `sleeps` the sleeps
  // that have begun.
  type State = {
    thread: Thread,
    life: Life,
    queued: int,
    raises: int,
    sleeps: int,
    told: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
  pure val initial: State =
    { thread: Asleep, life: Open, queued: 0, raises: 0, sleeps: 1, told: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  pure def scheduled(s: State): State = { ...s, queued: s.queued + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  pure def nextSleep(s: State): State =
    { ...s, queued: 0, sleeps: s.sleeps + 1, told: contract::sleeps(s.told) }

  // fraktor-added: the scheduler stops without its thread hearing of it. Its tasks are gone.
  pure def stopped(s: State, life: Life): State =
    { ...s, life: life, queued: 0, told: contract::stops(s.told) }

  // fraktor-added: `SchedulerInner::wake_driver`.
  pure def raised(s: State): State = { ...s, raises: s.raises + 1, told: contract::raised(s.told) }

  // fraktor-added: the thread sleeps when a replay starts.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  action enqueue: bool = all {
    state.life == Open,
    state.queued < MAX_QUEUED,
    state' = scheduled(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:181-186
  action scheduleOnce: bool = enqueue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:127-132
  action scheduleWithFixedDelay: bool = enqueue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-170
  action scheduleAtFixedRate: bool = enqueue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:228-229
  action refuse: bool = all { state.life == Closed, state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
  action sleepEnds: bool = all {
    state.life == Open,
    state.sleeps < MAX_SLEEPS,
    state' = nextSleep(state),
  }

  // fraktor-added: `close` ends the sleep at once. The first one alone does anything.
  action close: bool = all {
    state.life == Open,
    state' = { ...raised(stopped(state, Closed)), thread: Ended },
  }

  // fraktor-added: the last handle of the scheduler goes, also after a `close`.
  action dropScheduler: bool = all {
    state.life != Dropped,
    state' = { ...raised(stopped(state, Dropped)), thread: Ended },
  }

  // fraktor-added: nothing is left to happen.
  action rest: bool = all { state.life == Dropped, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    scheduleOnce, scheduleWithFixedDelay, scheduleAtFixedRate, refuse, sleepEnds, close, dropScheduler, rest,
  }

  // fraktor-added: negative control, the former wake of each scheduling call (#3245). The thread takes the task in and
  // sleeps again.
  action bugScheduleWakes: bool = all {
    state.life == Open,
    state.sleeps < MAX_SLEEPS,
    state' = nextSleep(raised(scheduled(state))),
  }

  // fraktor-added: negative control, `close` leaves the thread asleep.
  action bugCloseIsSilent: bool = all { state.life == Open, state' = stopped(state, Closed) }

  // fraktor-added: negative control, the drop of the last handle leaves the thread asleep.
  action bugDropIsSilent: bool = all { state.life == Open, state' = stopped(state, Dropped) }

  // fraktor-added: the walks of `bugScheduleWakes`.
  action mutantStepScheduleWakes: bool = any { step, bugScheduleWakes }

  // fraktor-added: the walks of `bugCloseIsSilent`.
  action mutantStepCloseIsSilent: bool = any { step, bugCloseIsSilent }

  // fraktor-added: the walks of `bugDropIsSilent`.
  action mutantStepDropIsSilent: bool = any { step, bugDropIsSilent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  val onlyAStopRaises: bool = state.life == Open implies state.raises == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
  val asleepWhileOpen: bool = state.thread == Asleep iff state.life == Open

  // fraktor-added: the contract sees the thread as it is.
  val toldAsItIs: bool = and {
    state.told.asleep iff state.thread == Asleep,
    state.told.stopped iff state.life != Open,
  }

  // fraktor-added: the promises of the contract, and what this model adds to them.
  val invariant: bool = and {
    contract::contractHolds(state.told),
    onlyAStopRaises,
    asleepWhileOpen,
    toldAsItIs,
    state.life != Open implies state.queued == 0,
    state.queued.in(0.to(MAX_QUEUED)),
    state.raises.in(0.to(2)),
    state.sleeps.in(1.to(MAX_SLEEPS)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240
  run aSchedulingCallLeavesTheThreadAsleepTest = init
    .then(scheduleOnce).then(scheduleWithFixedDelay).then(scheduleAtFixedRate)
    .expect(state.thread == Asleep and state.raises == 0 and state.sleeps == 1 and state.queued == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
  run theEndOfASleepTakesTheQueueInTest = init
    .then(scheduleOnce).then(sleepEnds)
    .expect(state.queued == 0 and state.sleeps == 2 and state.raises == 0 and invariant)

  // fraktor-added: `close` ends the sleep, and the drop after it finds no thread.
  run closeEndsTheSleepTest = init
    .then(scheduleOnce).then(close)
    .expect(state.thread == Ended and state.raises == 1 and state.sleeps == 1 and state.queued == 0 and invariant)
    .then(refuse).then(dropScheduler).then(rest)
    .expect(state.raises == 2 and invariant)

  // fraktor-added: a scheduler that nobody closed ends its thread too.
  run dropEndsTheSleepTest = init
    .then(dropScheduler)
    .expect(state.thread == Ended and state.raises == 1 and invariant)

  // fraktor-added: the negative control cuts the sleep short.
  run bugScheduleWakesTest = init
    .then(bugScheduleWakes)
    .expect(state.told.cutShort and not(onlyAStopRaises) and not(invariant))

  // fraktor-added: the negative control leaves the thread of a closed scheduler asleep.
  run bugCloseIsSilentTest = init
    .then(bugCloseIsSilent)
    .expect(contract::leftAsleep(state.told) and state.raises == 0 and not(invariant))

  // fraktor-added: the negative control leaves the thread of a dropped scheduler asleep.
  run bugDropIsSilentTest = init
    .then(bugDropIsSilent)
    .expect(contract::leftAsleep(state.told) and state.raises == 0 and not(invariant))
}
