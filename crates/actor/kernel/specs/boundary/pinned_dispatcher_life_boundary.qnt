// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The life of the thread of a pinned dispatcher, for one actor and whoever holds its
// dispatcher (#3051). The first work makes the executor. A shutdown action of the scheduler
// takes it away once nobody uses it, and later work makes a new one. All work runs on the
// thread of the dispatcher itself, also after its actor has stopped.
//
// `made` and `shutdowns` count executors, each of which has one thread. The `n` of
// `OwnThread(n)` is the executor that ran the last work, in the order in which they came.
//
// | spec | Rust |
// |---|---|
// | `start`, `stop` | `PoolAttachment::pinned`, `PoolAttachment::release` |
// | `task`, `hold`, `release` | `LazyDispatcherExecutor::execute`, through `ActorContext::dispatcher` |
// | `schedule`, `timeout` | `DispatcherLifecycle`, `ShutdownTimer` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `hold` is a task in
// flight while the shutdown action runs. The scheduler holds the action of an unreferenced
// dispatcher, so its executor goes too. A task dropped before it ran is in
// `dispatcher_lifecycle_impl.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:28-60, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-139, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:196-305
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/PinnedActorSpec.scala:47-70
// Differences: none.
module pinned_dispatcher_life_rules {
  // fraktor-added: bound of the executors in one run of the model.
  pure val MAX_MADE = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:48-59
  type Owner = NotStarted | Running | Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:107-110
  type Schedule = Unscheduled | Scheduled | Rescheduled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  type Ran = NoWork | OwnThread(int) | OtherThread

  // fraktor-added: one record for what the holders of the dispatcher can see.
  type Contract = { owner: Owner, isHeld: bool, schedule: Schedule, made: int, shutdowns: int, ran: Ran }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure val initial: Contract =
    { owner: NotStarted, isHeld: false, schedule: Unscheduled, made: 0, shutdowns: 0, ran: NoWork }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure def isLive(c: Contract): bool = c.made > c.shutdowns

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:196-218
  pure def isUsed(c: Contract): bool = c.owner == Running or c.isHeld

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure def canRun(c: Contract): bool = isLive(c) or c.made < MAX_MADE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  pure def worked(c: Contract): Contract =
    if (isLive(c)) { ...c, ran: OwnThread(c.made) }
    else { ...c, made: c.made + 1, ran: OwnThread(c.made + 1) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-244
  pure def left(c: Contract): Contract =
    if (isUsed(c)) c
    else match c.schedule {
      | Unscheduled => { ...c, schedule: Scheduled }
      | _ => { ...c, schedule: Rescheduled }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  pure def fired(c: Contract): Contract =
    match c.schedule {
      | Rescheduled => { ...c, schedule: Scheduled }
      | _ => { ...c, schedule: Unscheduled, shutdowns: if (isUsed(c)) c.shutdowns else c.made }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:177
  pure def runsOnItsOwnThread(c: Contract): bool =
    match c.ran {
      | NoWork => c.made == 0
      | OwnThread(n) => n == c.made
      | OtherThread => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  pure def keepsTheThreadInUse(c: Contract): bool = isUsed(c) implies isLive(c)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-260
  pure def givesTheIdleThreadUp(c: Contract): bool = and {
    c.owner == Stopped and not(c.isHeld) and isLive(c) implies c.schedule != Unscheduled,
    c.schedule != Unscheduled implies isLive(c),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure def contractHolds(c: Contract): bool = and {
    runsOnItsOwnThread(c),
    keepsTheThreadInUse(c),
    givesTheIdleThreadUp(c),
  }
}

// fraktor-added: every order of the steps, for the simulator and the replay.
module pinned_dispatcher_life_boundary {
  import pinned_dispatcher_life_rules.*

  // fraktor-added: one record for the state variable.
  type State = { seen: Contract }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/PinnedActorSpec.scala:47-58
  action init: bool = state' = { seen: initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:51-54
  action start: bool = all {
    state.seen.owner == NotStarted,
    state' = { seen: worked({ ...state.seen, owner: Running }) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  action message: bool = all {
    state.seen.owner == Running,
    not(state.seen.isHeld),
    state' = { seen: worked(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/PinnedDispatcher.scala:56-59
  action stop: bool = all {
    state.seen.owner == Running,
    not(state.seen.isHeld),
    state' = { seen: left({ ...state.seen, owner: Stopped }) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  action task: bool = all {
    state.seen.owner != NotStarted,
    not(state.seen.isHeld),
    canRun(state.seen),
    state' = { seen: left(worked(state.seen)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  action hold: bool = all {
    state.seen.owner != NotStarted,
    not(state.seen.isHeld),
    canRun(state.seen),
    state' = { seen: worked({ ...state.seen, isHeld: true }) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:262
  action release: bool = all {
    state.seen.isHeld,
    state' = { seen: left({ ...state.seen, isHeld: false }) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  action timeout: bool = all {
    state.seen.schedule != Unscheduled,
    state' = { seen: fired(state.seen) },
  }

  // fraktor-added: the bound of the executors is used up, and the dispatcher stays idle.
  action rest: bool = all {
    not(isUsed(state.seen)),
    state.seen.schedule == Unscheduled,
    not(canRun(state.seen)),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, message, stop, task, hold, release, timeout, rest }

  // fraktor-added: negative control, a late task goes to the default dispatcher.
  action mutantTaskElsewhere: bool = all {
    state.seen.owner == Stopped,
    not(state.seen.isHeld),
    canRun(state.seen),
    state' = { seen: { ...state.seen, ran: OtherThread } },
  }

  // fraktor-added: negative control, the end of the actor takes the executor at once.
  action mutantStopShutsDown: bool = all {
    state.seen.owner == Running,
    not(state.seen.isHeld),
    state' = { seen: { ...left({ ...state.seen, owner: Stopped }), shutdowns: state.seen.made } },
  }

  // fraktor-added: negative control, the shutdown action does not see the task that runs.
  action mutantTimeoutForgetsTheTask: bool = all {
    state.seen.isHeld,
    state.seen.schedule == Scheduled,
    state' = { seen: { ...state.seen, schedule: Unscheduled, shutdowns: state.seen.made } },
  }

  // fraktor-added: the walks of `mutantTaskElsewhere`.
  action mutantStepTaskElsewhere: bool = any { step, mutantTaskElsewhere }

  // fraktor-added: the walks of `mutantStopShutsDown`.
  action mutantStepStopShutsDown: bool = any { step, mutantStopShutsDown }

  // fraktor-added: the walks of `mutantTimeoutForgetsTheTask`.
  action mutantStepTimeoutForgetsTheTask: bool = any { step, mutantTimeoutForgetsTheTask }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  val invariant: bool = and {
    contractHolds(state.seen),
    state.seen.shutdowns <= state.seen.made and state.seen.made <= state.seen.shutdowns + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/PinnedActorSpec.scala:47-58
  run anActorKeepsItsThreadTest = init
    .then(start).then(message).then(task).then(message)
    .expect(state.seen.ran == OwnThread(1) and state.seen.schedule == Unscheduled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-139
  run aLateTaskMakesTheThreadAgainTest = init
    .then(start).then(stop).expect(isLive(state.seen) and invariant)
    .then(timeout).expect(not(isLive(state.seen)) and invariant)
    .then(task).expect(state.seen.ran == OwnThread(2) and invariant)
    .then(timeout).expect(not(isLive(state.seen)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  run aLateTaskPutsTheShutdownOffTest = init
    .then(start).then(stop).then(task).expect(state.seen.ran == OwnThread(1) and state.seen.schedule == Rescheduled)
    .then(timeout).expect(isLive(state.seen) and invariant)
    .then(timeout).expect(not(isLive(state.seen)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  run aTaskInFlightKeepsItsThreadTest = init
    .then(start).then(stop).then(hold).then(timeout).expect(isLive(state.seen) and invariant)
    .then(release).expect(state.seen.schedule == Scheduled and invariant)

  // fraktor-added: the negative control leaves the thread of the dispatcher.
  run mutantTaskElsewhereTest = init
    .then(start).then(stop).then(mutantTaskElsewhere).expect(not(runsOnItsOwnThread(state.seen)))

  // fraktor-added: the negative control leaves a shutdown for an executor that is gone.
  run mutantStopShutsDownTest = init
    .then(start).then(mutantStopShutsDown).expect(not(givesTheIdleThreadUp(state.seen)))

  // fraktor-added: the negative control takes the thread of a running task.
  run mutantTimeoutForgetsTheTaskTest = init
    .then(start).then(stop).then(hold).then(mutantTimeoutForgetsTheTask).expect(not(keepsTheThreadInUse(state.seen)))
}
