// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// The tasks of CoordinatedShutdown and the run of its phases, from Pekko v2.0.0
// actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:
// register (604-613), the task states and cancel (422-486), and run (715-777).
// Three phases a(1) < b(2) < c(3); b's `enabled` and `recover` are chosen at
// init, a and c recover. Six registrations: 1 and 2 in a, 3 and 4 in b, 5 and 6
// in c. A phase starts its tasks when it opens and times out two ticks later.
// Notification (`start`, `complete`, `tick`) only queues work for the internal
// dispatcher; `drive` polls the queued futures and advances the phases (#1229).
module coordinated_shutdown_tasks {
  type Status = Unregistered | Pending | Cancelled | Running | RanTwice
  type Outcome = Incomplete | Succeeded | Failed
  type RunResult = Open | Done | TaskFailed | TimedOut
  type Task = { status: Status, outcome: Outcome }

  type Shutdown = {
    // The observable part, which the Rust replay compares.
    tasks: int -> Task,
    reason: int,
    active: int,
    result: RunResult,
    cancelled: bool,
    now: int,
    // The phase bookkeeping and queued dispatcher inputs.
    enabledB: bool,
    recoverB: bool,
    from: int,
    next: int,
    batch: Set[int],
    deadline: int,
    opened: Set[int],
    pendingOpen: bool,
    pendingDeadline: bool,
    pendingOutcomes: int -> Outcome,
  }

  var state: Shutdown
  var before: Shutdown
  var lastWasComplete: bool
  var lastCancelledTask: int

  pure val ids = Set(1, 2, 3, 4, 5, 6)
  pure val phases = List(1, 2, 3)
  pure val timeout = 2
  pure val noPendingOutcomes = ids.mapBy(_ => Incomplete)
  pure def phaseOf(id: int): int = (id + 1) / 2

  // Running is final and can only be entered when the phase opens.
  // RanTwice is only reachable in the negative control.
  pure def executionCount(task: Task): int =
    if (task.status == RanTwice) 2 else if (task.status == Running) 1 else 0

  pure def isEnabled(s: Shutdown, phase: int): bool = phase != 2 or s.enabledB
  pure def recovers(s: Shutdown, phase: int): bool = phase != 2 or s.recoverB
  pure def hasPending(s: Shutdown): bool =
    s.pendingOpen or s.pendingDeadline or ids.exists(id => s.pendingOutcomes.get(id) != Incomplete)

  action initWith(enabledB: bool, recoverB: bool): bool = {
    val initial = {
      tasks: ids.mapBy(_ => { status: Unregistered, outcome: Incomplete }),
      reason: 0, active: 0, result: Open, cancelled: false, now: 0,
      enabledB: enabledB, recoverB: recoverB, from: 0, next: 0, batch: Set(), deadline: 0, opened: Set(),
      pendingOpen: false, pendingDeadline: false, pendingOutcomes: noPendingOutcomes,
    }
    all { state' = initial, before' = initial, lastWasComplete' = false, lastCancelledTask' = 0 }
  }

  action init = {
    nondet enabledB = Bool.oneOf()
    nondet recoverB = Bool.oneOf()
    initWith(enabledB, recoverB)
  }

  action transitionWith(updated: Shutdown, notified: bool, cancelledTask: int): bool = all {
    state' = updated,
    before' = state,
    lastWasComplete' = notified,
    lastCancelledTask' = cancelledTask,
  }

  action transition(updated: Shutdown): bool = transitionWith(updated, false, 0)
  action transitionComplete(updated: Shutdown): bool = transitionWith(updated, true, 0)

  // Opens the phases from `next` in order until one has a task to wait for:
  // a disabled phase is skipped, and a phase without a pending task ends at
  // once. Its pending tasks are taken when it opens and all of them start.
  pure def openPhases(s: Shutdown): Shutdown = {
    val opened = phases.foldl(s, (acc, phase) =>
      if (acc.active != 0 or phase < acc.next) acc
      else if (not(isEnabled(acc, phase))) { ...acc, next: phase + 1 }
      else {
        val batch = ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status == Pending)
        val launched = acc.tasks.keys().mapBy(id =>
          if (batch.contains(id)) { ...acc.tasks.get(id), status: Running } else acc.tasks.get(id))
        val entered = { ...acc, next: phase + 1, tasks: launched, opened: acc.opened.union(Set(phase)) }
        if (batch == Set()) entered else { ...entered, active: phase, batch: batch, deadline: acc.now + timeout }
      })
    if (opened.active == 0 and opened.next > 3) { ...opened, result: Done } else opened
  }

  pure def closePhase(s: Shutdown): Shutdown = { ...s, active: 0, batch: Set(), deadline: 0 }

  // The first `run` keeps its reason and start and queues opening the phases;
  // a later one changes nothing. A start after the last phase stands for an
  // unknown phase name.
  action start(reason: int, from: int): bool =
    transition(if (state.reason != 0) state
      else { ...state, reason: reason, from: from, next: from, pendingOpen: true })

  action register(id: int): bool = all {
    state.tasks.get(id).status == Unregistered,
    transition({ ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),
  }

  action cancel(id: int): bool = {
    val task = state.tasks.get(id)
    val wins = task.status == Pending or task.status == Cancelled
    all {
      task.status != Unregistered,
      transitionWith({
        ...state,
        tasks: if (wins) state.tasks.set(id, { ...task, status: Cancelled }) else state.tasks,
        cancelled: wins,
      }, false, id),
    }
  }

  // The cancellation thread and the dispatcher contend for the pending task.
  // Each update is atomic. The order of this action and drive decides the winner.
  action cancelAcrossThreads(id: int): bool = cancel(id)

  // Notifies the task's waker that its future is ready. Only queues the poll;
  // the future is not polled and no phase advances until `drive` runs.
  action complete(id: int, succeeded: bool): bool = {
    val task = state.tasks.get(id)
    all {
      task.status == Running and task.outcome == Incomplete and state.pendingOutcomes.get(id) == Incomplete,
      transitionComplete({
        ...state,
        pendingOutcomes: state.pendingOutcomes.set(id, if (succeeded) Succeeded else Failed),
      }),
    }
  }

  action tick = {
    val later = { ...state, now: state.now + 1 }
    val expires = later.pendingDeadline or (later.result == Open and later.active != 0 and later.now >= later.deadline)
    all {
      // Time is bounded, but a phase that has opened can always reach its deadline.
      state.now < 6 or (state.active != 0 and state.now < state.deadline),
      transition({ ...later, pendingDeadline: expires }),
    }
  }

  // Runs the queued internal-dispatcher work: opens phases, polls woken
  // futures, and applies any phase deadline.
  action drive = {
    val opened = if (state.pendingOpen) openPhases({ ...state, pendingOpen: false }) else state
    val polledTasks = opened.tasks.keys().mapBy(id =>
      if (opened.pendingOutcomes.get(id) != Incomplete)
        { ...opened.tasks.get(id), outcome: opened.pendingOutcomes.get(id) }
      else opened.tasks.get(id))
    val polled = { ...opened, tasks: polledTasks, pendingOutcomes: noPendingOutcomes, pendingDeadline: false }
    val active = polled.active
    val activeFailed = polled.result == Open and active != 0 and not(recovers(polled, active))
      and polled.batch.exists(id => opened.pendingOutcomes.get(id) == Failed)
    val activeSettled = polled.result == Open and active != 0
      and polled.batch.forall(id => polled.tasks.get(id).outcome != Incomplete)
    val advanced =
      if (opened.pendingDeadline and polled.result == Open and active != 0)
        if (recovers(polled, active)) openPhases(closePhase(polled))
        else { ...closePhase(polled), result: TimedOut }
      else if (activeFailed) { ...closePhase(polled), result: TaskFailed }
      else if (activeSettled) openPhases(closePhase(polled))
      else polled
    all {
      hasPending(state),
      transition(advanced),
    }
  }

  action step = {
    nondet id = ids.oneOf()
    nondet succeeded = Bool.oneOf()
    nondet reason = Set(1, 2).oneOf()
    nondet from = Set(1, 2, 4).oneOf()
    any { start(reason, from), register(id), cancelAcrossThreads(id), complete(id, succeeded), tick, drive }
  }

  val reasonIsKept = before.reason != 0 implies (state.reason == before.reason and state.from == before.from)
  val resultIsFinal = before.result != Open implies state.result == before.result

  // Notification (`complete`) never polls the future or advances a phase inline.
  val wakeDoesNotPoll =
    lastWasComplete implies all {
      state.tasks == before.tasks,
      state.active == before.active,
      state.result == before.result,
      state.opened == before.opened,
    }

  val runsOnlyWhenItsPhaseOpens = ids.forall(id => {
    val phase = phaseOf(id)
    before.tasks.get(id).status != Running and state.tasks.get(id).status == Running implies all {
      before.result == Open,
      not(before.opened.contains(phase)),
      state.opened.contains(phase),
      phase >= state.from,
      isEnabled(state, phase),
    }
  })

  val cancelIsFinal = ids.forall(id => all {
    before.tasks.get(id).status == Cancelled implies state.tasks.get(id).status == Cancelled,
    before.tasks.get(id).status == Running implies state.tasks.get(id).status == Running,
  })

  val cancelReportsTheWinner = lastCancelledTask != 0 implies {
    val prior = before.tasks.get(lastCancelledTask)
    state.cancelled == (prior.status == Pending or prior.status == Cancelled)
  }

  val taskExecutesAtMostOnce = ids.forall(id => state.tasks.get(id).status != RanTwice)

  val phasesOpenInOrder = phases.foldl(true, (ok, phase) => ok and (
    state.opened.contains(phase) implies
      phases.select(earlier => state.from <= earlier and earlier < phase and isEnabled(state, earlier))
        .foldl(true, (all_, earlier) => all_ and state.opened.contains(earlier) and state.active != earlier)))

  // A phase ends when all its tasks have, at its deadline, or at a failure it
  // does not recover from. A phase that
  // does not recover and ends without every task succeeding ends the run.
  val phaseEndsWhenSettled = before.active != 0 and state.active != before.active implies all {
    before.batch.forall(id => state.tasks.get(id).outcome != Incomplete) or state.now >= before.deadline
      or state.result == TaskFailed,
    not(recovers(state, before.active)) and before.batch.exists(id => state.tasks.get(id).outcome != Succeeded)
      implies all {
        if (before.pendingDeadline) state.result == TimedOut
        else if (before.batch.exists(id => state.tasks.get(id).outcome == Failed)) state.result == TaskFailed
        else state.result == TimedOut,
        state.opened == before.opened,
      },
  }

  // A run fails on a task only in a phase that does not recover, when a task
  // of the phase failed in this step.
  val failsOnlyWithoutRecover = before.result == Open and state.result == TaskFailed implies all {
    before.active != 0,
    not(recovers(state, before.active)),
    before.batch.exists(id => before.tasks.get(id).outcome == Incomplete and state.tasks.get(id).outcome == Failed),
  }

  val invariant = all {
    failsOnlyWithoutRecover,
    reasonIsKept,
    resultIsFinal,
    wakeDoesNotPoll,
    runsOnlyWhenItsPhaseOpens,
    cancelIsFinal,
    cancelReportsTheWinner,
    taskExecutesAtMostOnce,
    phasesOpenInOrder,
    phaseEndsWhenSettled,
  }

  // CoordinatedShutdownSpec "run ordered phases": b waits for both its tasks,
  // and a task that has started cannot be cancelled.
  run runOrderedPhasesTest =
    initWith(true, true)
      .then(register(1)).then(register(3)).then(register(4)).then(register(5))
      .then(start(1, 1)).then(drive).expect(state.active == 1 and state.tasks.get(1).status == Running)
      .then(cancel(1)).expect(not(state.cancelled) and state.tasks.get(1).status == Running)
      .then(complete(1, true)).then(drive).expect(state.active == 2 and state.tasks.get(4).status == Running)
      .then(complete(3, true)).then(drive).expect(state.active == 2 and state.tasks.get(5).status == Pending)
      .then(complete(4, true)).then(drive).expect(state.active == 3)
      .then(complete(5, true)).then(drive).expect(state.result == Done and invariant)

  // "cancel shutdown tasks" and "re-register the same task if requested".
  run cancelShutdownTasksTest =
    initWith(true, true)
      .then(register(1)).then(register(2))
      .then(cancel(2)).expect(state.cancelled and state.tasks.get(2).status == Cancelled)
      .then(cancel(2)).expect(state.cancelled)
      .then(start(1, 1)).then(drive).expect(state.tasks.get(1).status == Running and state.tasks.get(2).status == Cancelled)
      .then(complete(1, true)).then(drive).expect(state.result == Done and invariant)

  // CoordinatedShutdownSpec.scala:309-364 joins the cancellation threads before
  // running shutdown. CoordinatedShutdown.scala:422-486 also specifies the
  // other order, when the task has already won the atomic transition to Running.
  run cancelAcrossThreadsBeforePhaseOpensTest =
    initWith(true, true)
      .then(register(1)).then(register(2))
      .then(start(1, 1)).expect(state.active == 0 and state.tasks.get(2).status == Pending and invariant)
      .then(cancelAcrossThreads(2)).expect(state.cancelled and state.tasks.get(2).status == Cancelled and invariant)
      .then(drive).expect(state.active == 1 and executionCount(state.tasks.get(1)) == 1 and executionCount(state.tasks.get(2)) == 0 and invariant)
      .then(complete(1, true)).then(drive).expect(state.result == Done and invariant)

  run cancelAcrossThreadsAfterPhaseOpensTest =
    initWith(true, true)
      .then(register(1)).then(register(2))
      .then(start(1, 1)).then(drive).expect(state.active == 1 and executionCount(state.tasks.get(2)) == 1 and invariant)
      .then(cancelAcrossThreads(2)).expect(not(state.cancelled) and state.tasks.get(2).status == Running and invariant)
      .then(complete(1, true)).then(drive).expect(state.active == 1 and invariant)
      .then(complete(2, true)).then(drive).expect(state.result == Done and invariant)

  // "honor registration and cancellation in later phases" and "be possible to
  // add tasks in later phase from task in earlier phase": while a runs, a
  // task added to b runs and one cancelled in b does not; a task added to a
  // phase that has opened never runs.
  run registerAndCancelWhileRunningTest =
    initWith(true, true)
      .then(register(1)).then(register(4))
      .then(start(1, 1)).then(drive)
      .then(register(3)).then(register(2))
      .then(cancel(4)).expect(state.cancelled and state.active == 1)
      .then(complete(1, true)).then(drive).expect(state.active == 2 and state.batch == Set(3))
      .then(register(5)).expect(state.tasks.get(5).status == Pending)
      .then(complete(3, true)).then(drive)
      .then(complete(5, true)).then(drive).expect(state.result == Done and state.tasks.get(2).status == Pending and invariant)

  // "run from a given phase" and "only run once".
  run runFromPhaseOnceTest =
    initWith(true, true)
      .then(register(1)).then(register(3)).then(register(5))
      .then(start(2, 2)).then(drive).expect(state.active == 2 and state.tasks.get(1).status == Pending)
      .then(start(1, 1)).expect(state.reason == 2 and state.active == 2)
      .then(complete(3, true)).then(drive)
      .then(complete(5, true)).then(drive).expect(state.result == Done and state.reason == 2 and invariant)
      .then(start(1, 1)).expect(state.result == Done and state.tasks.get(1).status == Pending)

  run startFromUnknownPhaseTest =
    initWith(true, true).then(register(1)).then(start(1, 4)).then(drive)
      .expect(state.result == Done and state.tasks.get(1).status == Pending and invariant)

  // "continue after timeout or failure".
  run continueAfterTimeoutOrFailureTest =
    initWith(true, true)
      .then(register(1)).then(register(2)).then(register(3)).then(register(5))
      .then(start(1, 1)).then(drive)
      .then(complete(1, false)).then(drive).expect(state.active == 1)
      .then(complete(2, true)).then(drive).expect(state.active == 2)
      .then(tick).expect(state.active == 2)
      .then(tick).then(drive).expect(state.active == 3 and state.tasks.get(3).outcome == Incomplete)
      .then(complete(5, true)).then(drive).expect(state.result == Done)
      .then(complete(3, true)).then(drive).expect(state.result == Done and invariant)

  // "abort if recover=off".
  run abortAtDeadlineTest =
    initWith(true, false)
      .then(register(3)).then(register(5))
      .then(start(1, 1)).then(drive).expect(state.active == 2)
      .then(tick).then(tick).then(drive).expect(state.result == TimedOut and state.tasks.get(5).status == Pending)
      .then(complete(3, true)).then(drive).expect(state.result == TimedOut and invariant)

  run abortOnFailureTest =
    initWith(true, false)
      .then(register(3)).then(register(4)).then(register(5))
      .then(start(1, 1)).then(drive)
      .then(complete(3, false)).then(drive).expect(state.result == TaskFailed and state.tasks.get(5).status == Pending)
      .then(complete(4, true)).then(drive).expect(state.result == TaskFailed and invariant)

  // A phase that opens late still reaches its deadline.
  run lateStartTimesOutTest =
    initWith(true, false)
      .then(register(3))
      .then(tick).then(tick).then(tick).then(tick).then(tick)
      .then(start(1, 2)).then(drive).expect(state.active == 2 and state.now == 5)
      .then(tick).expect(state.result == Open and state.now == 6)
      .then(tick).then(drive).expect(state.result == TimedOut and state.now == 7 and invariant)

  // "skip tasks in disabled phase".
  run skipDisabledPhaseTest =
    initWith(false, false)
      .then(register(3)).then(register(5))
      .then(start(1, 1)).then(drive).expect(state.active == 3 and state.tasks.get(3).status == Pending)
      .then(complete(5, true)).then(drive).expect(state.result == Done and invariant)

  // #1229: waking a task only queues the poll; the future is polled and the
  // next phase opens only when `drive` runs.
  run wakeQueuesWithoutPollingTest =
    initWith(true, true)
      .then(register(1)).then(register(3))
      .then(start(1, 1)).then(drive).expect(state.active == 1 and state.tasks.get(1).status == Running)
      .then(complete(1, true))
      .expect(state.tasks.get(1).outcome == Incomplete and state.active == 1 and state.tasks.get(3).status == Pending and invariant)
      .then(drive)
      .expect(state.tasks.get(1).outcome == Succeeded and state.active == 2 and state.tasks.get(3).status == Running and invariant)
      .then(complete(3, true))
      .expect(state.tasks.get(3).outcome == Incomplete and state.result == Open and invariant)
      .then(drive).expect(state.result == Done and invariant)

  // Negative-control bug actions.
  action completeBugFailsWithRecover(id: int): bool = {
    val task = state.tasks.get(id)
    val recorded = { ...state, tasks: state.tasks.set(id, { ...task, outcome: Failed }) }
    all { task.status == Running and task.outcome == Incomplete, transition({ ...closePhase(recorded), result: TaskFailed }) }
  }
  action startBugOverwritesReason(reason: int, from: int): bool =
    transition(openPhases({ ...state, reason: reason, from: from, next: from }))
  action startBugResetsResult(reason: int, from: int): bool =
    transition({ ...state, reason: reason, from: from, next: from, result: Open })
  action registerBugJoinsActivePhase(id: int): bool = all {
    state.tasks.get(id).status == Unregistered,
    transition({ ...state, batch: state.batch.union(Set(id)), tasks: state.tasks.set(id, { status: Running, outcome: Incomplete }) }),
  }
  action startBugRunsCancelledTask(id: int): bool = all {
    state.tasks.get(id).status == Cancelled,
    transition({ ...state, tasks: state.tasks.set(id, { ...state.tasks.get(id), status: Running }) }),
  }
  action openBugSkipsEarlierPhase: bool = all {
    state.active == 1,
    transition({ ...state, opened: state.opened.union(Set(2)) }),
  }
  action completeBugAdvancesBeforeSettled(id: int): bool = {
    val task = state.tasks.get(id)
    val recorded = { ...state, tasks: state.tasks.set(id, { ...task, outcome: Succeeded }) }
    all { task.status == Running and task.outcome == Incomplete, transition(openPhases(closePhase(recorded))) }
  }

  run bugFailsOnlyWithoutRecoverTest =
    initWith(true, true).then(register(3)).then(start(1, 1)).then(drive)
      .then(completeBugFailsWithRecover(3)).expect(not(failsOnlyWithoutRecover) and not(invariant))

  run bugReasonIsKeptTest =
    initWith(true, true).then(register(3)).then(start(2, 2)).then(drive)
      .then(startBugOverwritesReason(1, 1)).expect(not(reasonIsKept) and not(invariant))

  run bugResultIsFinalTest =
    initWith(true, true).then(register(1)).then(start(1, 1)).then(drive).then(complete(1, true)).then(drive)
      .then(startBugResetsResult(1, 1)).expect(not(resultIsFinal) and not(invariant))

  run bugRunsOnlyWhenItsPhaseOpensTest =
    initWith(true, true).then(register(1)).then(start(1, 1)).then(drive)
      .then(registerBugJoinsActivePhase(2)).expect(not(runsOnlyWhenItsPhaseOpens) and not(invariant))

  run bugCancelIsFinalTest =
    initWith(true, true).then(register(1)).then(cancel(1))
      .then(startBugRunsCancelledTask(1)).expect(not(cancelIsFinal) and not(invariant))

  run bugPhasesOpenInOrderTest =
    initWith(true, true).then(register(1)).then(register(3)).then(start(1, 1)).then(drive)
      .then(openBugSkipsEarlierPhase).expect(not(phasesOpenInOrder) and not(invariant))

  run bugPhaseEndsWhenSettledTest =
    initWith(true, true).then(register(3)).then(register(4)).then(register(5)).then(start(1, 1)).then(drive)
      .then(completeBugAdvancesBeforeSettled(3)).expect(not(phaseEndsWhenSettled) and not(invariant))
}
