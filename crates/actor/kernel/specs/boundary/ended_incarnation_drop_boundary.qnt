// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of an incarnation of an actor and the drops of what that
// incarnation leaves behind: its timers, its stash, the failures that it recorded for its
// children, and the message that failed it (#3871).
//
// Pekko cancels the timers in the same `try` as the last hook of the incarnation, and
// leaves the values to the garbage collector. Rust drops them on the thread that ends the
// incarnation, and a `Drop` of the user may panic. Every value of this model does.
//
// A panic is published as an `Error` of the actor, as Pekko publishes the failure of a last
// hook. The stop still tells the parent and the watchers, and a restart still installs the
// next instance. A value that panics takes the place of no hook. A task that fails as it is
// cancelled does, because `cancelAll` stands before the hook in the same `try`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala:190
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module ended_incarnation_drop_rules {
  // fraktor-added: two values each, because a second panic during an unwind ends the process.
  pure val VALUES: int = 2

  // fraktor-added: where an incarnation keeps values. Its last hook starts the `LateTimers`.
  type Holder = Timers | LateTimers | Stash | ChildFailures | FailedMessage

  // fraktor-added: an incarnation fails with one message.
  pure def valuesIn(holder: Holder): int = if (holder == FailedMessage) 1 else VALUES

  // fraktor-added: how the incarnation ends. The supervisor starts an actor again whose start failed.
  type Ending = Stop | Restart | FailedStart

  // fraktor-added: whether the scheduler of the system can cancel a task, or fails as it does.
  type Tasks = Cancellable | Stuck

  // fraktor-added: what the end of an incarnation shows outside.
  type Contract = {
    ending: Ending,
    tasks: Tasks,
    hasEnded: bool,
    held: Set[Holder],
    dropped: Holder -> int,
    errors: Holder -> int,
    lastHooks: int,
    parentTold: bool,
    watcherTold: bool,
    runsAgain: bool,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  pure def cancelReplacesHook(tasks: Tasks, held: Set[Holder]): bool =
    tasks == Stuck and held.contains(Timers)

  // fraktor-added: an ended incarnation keeps nothing. A hook that did not run started no timer.
  pure def nothingStaysBehind(c: Contract): bool =
    c.hasEnded implies c.held.forall(h =>
      c.dropped.get(h) == valuesIn(h) or (h == LateTimers and cancelReplacesHook(c.tasks, c.held)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  pure def everyPanicIsPublished(c: Contract): bool =
    c.dropped.keys().forall(h => c.errors.get(h) == c.dropped.get(h))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  pure def onlyCancelReplacesHook(c: Contract): bool =
    (c.hasEnded and c.ending != FailedStart) implies
      c.lastHooks == (if (cancelReplacesHook(c.tasks, c.held)) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def stopIsTold(c: Contract): bool =
    (c.hasEnded and c.ending == Stop) implies (c.parentTold and c.watcherTold)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-290
  pure def nextIncarnationRuns(c: Contract): bool =
    (c.hasEnded and c.ending != Stop) implies (c.runsAgain and not(c.parentTold) and not(c.watcherTold))

  // fraktor-added: the end of one incarnation never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    everyPanicIsPublished(c),
    onlyCancelReplacesHook(c),
    stopIsTold(c),
    nextIncarnationRuns(c),
    systemGoesOn(c),
  }
}

module ended_incarnation_drop_boundary {
  import ended_incarnation_drop_rules.*

  // fraktor-added: every place that keeps values.
  pure val HOLDERS: Set[Holder] = Set(Timers, LateTimers, Stash, ChildFailures, FailedMessage)

  // fraktor-added: how far the first incarnation is.
  type Progress = Unstarted | Running | Ended

  // fraktor-added: the first incarnation, and what the system has shown of its end.
  type State = {
    progress: Progress,
    ending: Ending,
    tasks: Tasks,
    held: Set[Holder],
    dropped: Holder -> int,
    errors: Holder -> int,
    cancelErrors: int,
    lastHooks: int,
    parentTold: bool,
    watcherTold: bool,
    runsAgain: bool,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    ending: Stop,
    tasks: Cancellable,
    held: Set(),
    dropped: HOLDERS.mapBy(_ => 0),
    errors: HOLDERS.mapBy(_ => 0),
    cancelErrors: 0,
    lastHooks: 0,
    parentTold: false,
    watcherTold: false,
    runsAgain: false,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    ending: s.ending,
    tasks: s.tasks,
    hasEnded: s.progress == Ended,
    held: s.held,
    dropped: s.dropped,
    errors: s.errors,
    lastHooks: s.lastHooks,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    runsAgain: s.runsAgain,
    othersRun: s.othersRun,
  }

  // fraktor-added: drops each value of `holder` under the catcher on its own.
  pure def released(s: State, holder: Holder): State =
    if (s.held.contains(holder)) {
      ...s,
      dropped: s.dropped.set(holder, valuesIn(holder)),
      errors: s.errors.set(holder, valuesIn(holder)),
    } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:126-131
  pure def cancelled(s: State, holder: Holder): State =
    if (s.held.contains(holder) and s.tasks == Stuck) { ...s, cancelErrors: s.cancelErrors + 1 } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  pure def hookDone(s: State): State = {
    val behindTimers = released(cancelled(s, Timers), Timers)
    if (cancelReplacesHook(s.tasks, s.held)) behindTimers
    else released(cancelled({ ...behindTimers, lastHooks: 1 }, LateTimers), LateTimers)
  }

  // fraktor-added: everybody who has to hear of the end does, or the next incarnation runs.
  pure def finished(s: State): State = match s.ending {
    | Stop => { ...s, progress: Ended, parentTold: true, watcherTold: true }
    | _ => { ...s, progress: Ended, runsAgain: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def ended(s: State): State = {
    val behindHook = released(released(hookDone(s), Stash), ChildFailures)
    finished(released(behindHook, FailedMessage))
  }

  // fraktor-added: a start that fails after it started timers. No last hook runs behind it.
  pure def startFailed(s: State): State = finished(released(cancelled(s, Timers), Timers))

  // fraktor-added: the panic of a value of `holder` leaves the actor, and ends the process.
  pure def escaped(s: State, holder: Holder): State = {
    ...s,
    progress: Ended,
    dropped: s.dropped.set(holder, valuesIn(holder)),
    othersRun: false,
  }

  // fraktor-added: the incarnation runs, and keeps values in `holder` alone.
  pure def runsWithOnly(s: State, holder: Holder): bool = s.progress == Running and s.held == Set(holder)

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts the actor. Its first incarnation is over at once when the start fails.
  action startWith(ending: Ending, tasks: Tasks): bool = all {
    state.progress == Unstarted,
    state' = {
      val started = { ...initial, progress: Running, ending: ending, tasks: tasks }
      if (ending == FailedStart) startFailed({ ...started, held: Set(Timers) }) else started
    },
  }

  // fraktor-added: starts the actor for any ending, on either scheduler.
  action start: bool = {
    nondet ending = Set(Stop, Restart, FailedStart).oneOf()
    nondet tasks = Set(Cancellable, Stuck).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: the actor keeps values in `holder`, or is about to fail with one.
  action holdIn(holder: Holder): bool = all {
    state.progress == Running,
    not(state.held.contains(holder)),
    state' = { ...state, held: state.held.union(Set(holder)) },
  }

  // fraktor-added: the actor keeps values in any place that is still empty.
  action hold: bool = {
    nondet holder = HOLDERS.oneOf()
    holdIn(holder)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118
  action end: bool = all {
    state.progress == Running,
    state' = ended(state),
  }

  // fraktor-added: stutters behind the end.
  action rest: bool = all {
    state.progress == Ended,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, hold, end, rest }

  // fraktor-added: negative control, a stop cancels its timers outside the catcher (#3871).
  action mutantStopTimersEscape: bool = all {
    runsWithOnly(state, Timers),
    state.ending == Stop,
    state.tasks == Cancellable,
    state' = escaped(state, Timers),
  }

  // fraktor-added: negative control, a restart clears its stash outside the catcher.
  action mutantRestartStashEscapes: bool = all {
    runsWithOnly(state, Stash),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }, Stash),
  }

  // fraktor-added: negative control, a restart forgets the failures of its children outside the catcher.
  action mutantRestartFailuresEscape: bool = all {
    runsWithOnly(state, ChildFailures),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }, ChildFailures),
  }

  // fraktor-added: negative control, a failed start drops its timers outside the catcher.
  action mutantFailedStartEscapes: bool = all {
    state.progress == Unstarted,
    state' = escaped({ ...initial, ending: FailedStart, held: Set(Timers) }, Timers),
  }

  // fraktor-added: negative control, a restart forgets the message that failed the actor outside the catcher.
  action mutantFailedMessageEscapes: bool = all {
    runsWithOnly(state, FailedMessage),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }, FailedMessage),
  }

  // fraktor-added: negative control, one run of the catcher drops all values and tells of one panic.
  action mutantOneCatcherForAll: bool = all {
    runsWithOnly(state, ChildFailures),
    state' = { ...ended(state), errors: state.errors.set(ChildFailures, 1) },
  }

  // fraktor-added: negative control, the timers of the last hook outlive the incarnation.
  action mutantLateTimersStay: bool = all {
    runsWithOnly(state, LateTimers),
    state' = { ...ended(state), dropped: state.dropped, errors: state.errors },
  }

  // fraktor-added: negative control, a value that panics takes the place of the last hook.
  action mutantDropReplacesHook: bool = all {
    runsWithOnly(state, Timers),
    state.tasks == Cancellable,
    state' = { ...ended(state), lastHooks: 0 },
  }

  // fraktor-added: negative control, the last hook runs behind a task that could not be cancelled.
  action mutantHookRunsBehindStuckTask: bool = all {
    runsWithOnly(state, Timers),
    state.tasks == Stuck,
    state' = { ...ended(state), lastHooks: 1 },
  }

  // fraktor-added: walks that may take `mutantStopTimersEscape`.
  action mutantStepStopTimersEscape: bool = any { step, mutantStopTimersEscape }

  // fraktor-added: walks that may take `mutantRestartStashEscapes`.
  action mutantStepRestartStashEscapes: bool = any { step, mutantRestartStashEscapes }

  // fraktor-added: walks that may take `mutantRestartFailuresEscape`.
  action mutantStepRestartFailuresEscape: bool = any { step, mutantRestartFailuresEscape }

  // fraktor-added: walks that may take `mutantFailedStartEscapes`.
  action mutantStepFailedStartEscapes: bool = any { step, mutantFailedStartEscapes }

  // fraktor-added: walks that may take `mutantFailedMessageEscapes`.
  action mutantStepFailedMessageEscapes: bool = any { step, mutantFailedMessageEscapes }

  // fraktor-added: walks that may take `mutantOneCatcherForAll`.
  action mutantStepOneCatcherForAll: bool = any { step, mutantOneCatcherForAll }

  // fraktor-added: walks that may take `mutantLateTimersStay`.
  action mutantStepLateTimersStay: bool = any { step, mutantLateTimersStay }

  // fraktor-added: walks that may take `mutantDropReplacesHook`.
  action mutantStepDropReplacesHook: bool = any { step, mutantDropReplacesHook }

  // fraktor-added: walks that may take `mutantHookRunsBehindStuckTask`.
  action mutantStepHookRunsBehindStuckTask: bool = any { step, mutantHookRunsBehindStuckTask }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.tasks == Cancellable implies state.cancelErrors == 0,
    state.progress != Ended implies state.dropped == initial.dropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run stopDropsTimersUnderCatcherTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(end)
    .expect(state.errors.get(Timers) == VALUES and state.lastHooks == 1 and invariant)
    .expect(state.parentTold and state.watcherTold and state.othersRun)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118
  run restartDropsEverythingUnderCatcherTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(holdIn(Stash))
    .then(holdIn(ChildFailures))
    .then(holdIn(FailedMessage))
    .then(end)
    .expect(HOLDERS.forall(h => state.errors.get(h) == valuesIn(h)))
    .expect(state.runsAgain and state.lastHooks == 1 and invariant)

  // fraktor-added: a failed start drops the timers that it started, and the next start succeeds.
  run failedStartDropsTimersUnderCatcherTest = init
    .then(startWith(FailedStart, Cancellable))
    .expect(state.errors.get(Timers) == VALUES and state.runsAgain and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  run stuckTaskReplacesLastHookTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(end)
    .expect(state.cancelErrors == 1 and state.lastHooks == 0 and state.dropped.get(LateTimers) == 0)
    .expect(state.dropped.get(Timers) == VALUES and state.parentTold and invariant)

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantStopTimersEscapeTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantStopTimersEscape)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the stash.
  run mutantRestartStashEscapesTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Stash))
    .then(mutantRestartStashEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the failures of the children.
  run mutantRestartFailuresEscapeTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(ChildFailures))
    .then(mutantRestartFailuresEscape)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through a failed start.
  run mutantFailedStartEscapesTest = init
    .then(mutantFailedStartEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the message that failed the actor.
  run mutantFailedMessageEscapesTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(FailedMessage))
    .then(mutantFailedMessageEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished`.
  run mutantOneCatcherForAllTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(ChildFailures))
    .then(mutantOneCatcherForAll)
    .expect(not(everyPanicIsPublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantLateTimersStayTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(LateTimers))
    .then(mutantLateTimersStay)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesHook` by a hook that is left out.
  run mutantDropReplacesHookTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDropReplacesHook)
    .expect(not(onlyCancelReplacesHook(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesHook` by a hook that runs.
  run mutantHookRunsBehindStuckTaskTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(mutantHookRunsBehindStuckTask)
    .expect(not(onlyCancelReplacesHook(view(state))) and not(invariant))
}
