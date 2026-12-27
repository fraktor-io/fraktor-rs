// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// When the scheduler stops holding the log of its system for its thread (#2829).
//
// The handles hold the event stream, its level and the logging filter of the system. A
// filter or a subscriber may hold the scheduler in turn, so handles that stay strong
// after `close` are a cycle that nobody breaks.
//
// `close` waits for the tick in progress. It makes the handles weak when the tick has
// ended and also when the wait runs out, while the thread is still in the tick. A thread
// that fails and cannot be replaced stops the scheduler without a `close`, and the
// `close` that comes later makes the handles weak. A second `close` during the wait
// leaves them to the first one.
//
// The system owns its log as long as it exists. So a thread that fails after `close`
// gave up on it gets the log back for that failure, and finds none once the system is
// gone. A system closes its scheduler before it goes, so `dropSystem` comes after `close`.
//
// | spec | Rust |
// |---|---|
// | `beginTick`, `endTick` | a task that holds `SchedulerInner::driver_tick` |
// | `failTick`, `failTickForGood` | `SchedulerInner::driver_failed`, with and without a new thread |
// | `close`, `closeAgain` | `SchedulerInner::close` |
// | `waitRunsOut` | `WakeSignal::wait` on `SchedulerInner::tick_done` returns `false` |
// | `dropScheduler` | `Drop for LightArrayRevolverScheduler` |
// | `dropSystem` | the strong handles of `SystemPlatform` and `EventStream` go |
// | `log` | `ManagedLog` of the thread factory, which `driver_log_release` changes |
// | `lines` | the events "Uncaught error from thread [...]" |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the in-flight
// state is a tick that outlasts `close`, and it ends afterwards, cleanly or with a
// failure, before or after the system is gone. The drop comes with and without a `close`
// before it. The strong handles are dropped outside the lock, so what goes with them may
// call the scheduler again.
//
// What `close` does to the tasks is in scheduler_worker_impl.qnt.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-206, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-329, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:364-369, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
// spec: no counterpart.
// Differences: no visible one. Pekko's thread refers to the log of its system without counting.
module scheduler_driver_log_impl {
  import scheduler_driver_log_rules as contract from "../boundary/scheduler_driver_log_boundary"

  // fraktor-added: bound of the ticks in one run of the model.
  pure val MAX_TICKS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-368
  type Thread = Idle | InTick | Gone

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  type Closer = NotCalled | Waiting | Returned

  // fraktor-added: whether the handles of the thread are strong or weak.
  type Log = Held | Released

  // fraktor-added: one record. `stopped` is the flag that refuses tasks, `closer` the first `close`, `system` whether
  // the system exists, and `lines` counts the uncaught failures that were logged.
  type State = {
    thread: Thread,
    closer: Closer,
    log: Log,
    stopped: bool,
    dropped: bool,
    system: bool,
    lines: int,
    ticks: int,
    told: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the thread has started and waits for a task.
  pure val initial: State = {
    thread: Idle,
    closer: NotCalled,
    log: Held,
    stopped: false,
    dropped: false,
    system: true,
    lines: 0,
    ticks: 0,
    told: contract::initial,
  }

  // fraktor-added: tells the contract what the scheduler shows.
  pure def tell(s: State): State =
    { ...s, told: contract::observe(s.told, s.closer == Returned, s.dropped, s.log == Held) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:364-369
  pure def leftTick(s: State): State =
    if (s.closer == Waiting) { ...s, thread: Gone, closer: Returned, log: Released }
    else { ...s, thread: if (s.stopped) Gone else Idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  pure def fails(s: State, logs: bool): State =
    { ...s, lines: if (logs) s.lines + 1 else s.lines, told: contract::fails(s.told, s.system, logs) }

  // fraktor-added: strong handles always reach the log, and weak ones while the system exists.
  pure def reachesLog(s: State): bool = s.log == Held or s.system

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-206
  pure def closed(s: State): State =
    if (s.thread == InTick) { ...s, stopped: true, closer: Waiting }
    else { ...s, stopped: true, thread: Gone, closer: Returned, log: Released }

  // fraktor-added: the thread waits when a replay starts.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:339-356
  action beginTick: bool = all {
    state.thread == Idle,
    not(state.dropped),
    state.ticks < MAX_TICKS,
    state' = tell({ ...state, thread: InTick, ticks: state.ticks + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:364-369
  action endTick: bool = all { state.thread == InTick, state' = tell(leftTick(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-329
  action failTick: bool = all {
    state.thread == InTick,
    state' = tell(leftTick(fails(state, reachesLog(state)))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:313-323
  action failTickForGood: bool = all {
    state.thread == InTick,
    not(state.stopped),
    state' = tell({ ...fails(state, reachesLog(state)), thread: Gone, stopped: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-206
  action close: bool = all {
    state.closer == NotCalled,
    not(state.dropped),
    state' = tell(closed(state)),
  }

  // fraktor-added: a later `close` finds the scheduler stopped, and leaves the handle to a first one that waits.
  action closeAgain: bool = all { state.closer != NotCalled, not(state.dropped), state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  action waitRunsOut: bool = all {
    state.closer == Waiting,
    state' = tell({ ...state, closer: Returned, log: Released }),
  }

  // fraktor-added: the last handle of the scheduler goes. The thread holds one during a tick.
  action dropScheduler: bool = all {
    state.thread != InTick,
    not(state.dropped),
    state' = tell({ ...state, thread: Gone, dropped: true, log: Released }),
  }

  // fraktor-added: the system goes, and with it its own handles to the log.
  action dropSystem: bool = all {
    state.closer == Returned,
    state.system,
    state' = tell({ ...state, system: false }),
  }

  // fraktor-added: nothing is left to happen.
  action rest: bool = all { state.dropped, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    beginTick, endTick, failTick, failTickForGood, close, closeAgain, waitRunsOut, dropScheduler, dropSystem, rest,
  }

  // fraktor-added: negative control, a `close` whose wait runs out keeps the handle (#2829).
  action bugTimeoutKeepsLog: bool = all {
    state.closer == Waiting,
    state' = tell({ ...state, closer: Returned }),
  }

  // fraktor-added: negative control, the `close` of a scheduler that stopped itself keeps the handle.
  action bugStoppedKeepsLog: bool = all {
    state.closer == NotCalled,
    state.stopped,
    not(state.dropped),
    state' = tell({ ...state, closer: Returned }),
  }

  // fraktor-added: negative control, a second `close` takes the handle from a tick that the first one waits for.
  action bugSecondCloseTakesLog: bool = all {
    state.closer == Waiting,
    state' = tell({ ...state, log: Released }),
  }

  // fraktor-added: negative control, the thread that fails after `close` gave up on it finds no log.
  action bugLateFailureIsSilent: bool = all {
    state.thread == InTick,
    state.closer == Returned,
    state.system,
    state' = tell(leftTick(fails(state, false))),
  }

  // fraktor-added: the walks of `bugTimeoutKeepsLog`.
  action mutantStepTimeoutKeepsLog: bool = any { step, bugTimeoutKeepsLog }

  // fraktor-added: the walks of `bugStoppedKeepsLog`.
  action mutantStepStoppedKeepsLog: bool = any { step, bugStoppedKeepsLog }

  // fraktor-added: the walks of `bugSecondCloseTakesLog`.
  action mutantStepSecondCloseTakesLog: bool = any { step, bugSecondCloseTakesLog }

  // fraktor-added: the walks of `bugLateFailureIsSilent`.
  action mutantStepLateFailureIsSilent: bool = any { step, bugLateFailureIsSilent }

  // fraktor-added: only a `close` that returns or the drop makes the handles weak.
  val heldUntilClosed: bool = (state.closer != Returned and not(state.dropped)) implies state.log == Held

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:364-369
  val threadFollowsStop: bool = and {
    state.thread == Idle implies not(state.stopped),
    state.thread == Gone implies (state.stopped or state.dropped),
    state.closer == Waiting implies state.thread == InTick,
    state.closer != NotCalled implies state.stopped,
  }

  // fraktor-added: the contract sees the scheduler as it is.
  val toldAsItIs: bool = and {
    state.told.closeReturned iff state.closer == Returned,
    state.told.dropped iff state.dropped,
    state.told.logHeld iff state.log == Held,
  }

  // fraktor-added: the promise of the contract, and what this model adds to it.
  val invariant: bool = and {
    contract::contractHolds(state.told),
    heldUntilClosed,
    threadFollowsStop,
    toldAsItIs,
    state.dropped implies state.thread == Gone,
    not(state.system) implies state.closer == Returned,
    state.lines.in(0.to(state.ticks)),
    state.ticks.in(0.to(MAX_TICKS)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-206
  run closeAfterTheTickReleasesTheLogTest = init
    .then(beginTick).then(close)
    .expect(state.closer == Waiting and state.log == Held and invariant)
    .then(closeAgain).expect(state.log == Held)
    .then(endTick)
    .expect(state.closer == Returned and state.log == Released and state.thread == Gone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  run closeThatTimesOutReleasesTheLogTest = init
    .then(beginTick).then(close).then(waitRunsOut)
    .expect(state.closer == Returned and state.log == Released and state.thread == InTick and invariant)
    .then(failTick)
    .expect(state.thread == Gone and state.log == Released and state.lines == 1 and invariant)
    .then(dropScheduler).then(rest).expect(invariant)

  // fraktor-added: the late failure of a thread whose system is gone has nowhere to go.
  run aFailureAfterTheSystemIsNotLoggedTest = init
    .then(beginTick).then(close).then(waitRunsOut).then(dropSystem).then(failTick)
    .expect(state.thread == Gone and state.lines == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:313-323
  run closeOfAStoppedSchedulerReleasesTheLogTest = init
    .then(beginTick).then(failTickForGood)
    .expect(state.stopped and state.log == Held and state.closer == NotCalled and invariant)
    .then(close).expect(state.closer == Returned and state.log == Released and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-329
  run aReplacedThreadKeepsTheLogTest = init
    .then(beginTick).then(failTick)
    .expect(state.thread == Idle and state.log == Held and state.lines == 1 and invariant)
    .then(dropScheduler).expect(state.log == Released and invariant)

  // fraktor-added: the negative control breaks the contract.
  run bugTimeoutKeepsLogTest = init
    .then(beginTick).then(close).then(bugTimeoutKeepsLog)
    .expect(not(contract::contractHolds(state.told)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run bugStoppedKeepsLogTest = init
    .then(beginTick).then(failTickForGood).then(bugStoppedKeepsLog)
    .expect(not(contract::contractHolds(state.told)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run bugLateFailureIsSilentTest = init
    .then(beginTick).then(close).then(waitRunsOut).then(bugLateFailureIsSilent)
    .expect(not(contract::contractHolds(state.told)) and not(invariant))

  // fraktor-added: the negative control lets the handle go too early.
  run bugSecondCloseTakesLogTest = init
    .then(beginTick).then(close).then(bugSecondCloseTakesLog)
    .expect(not(heldUntilClosed) and not(invariant))
}
