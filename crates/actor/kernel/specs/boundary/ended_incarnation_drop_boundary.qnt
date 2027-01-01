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
// The failure of a child publishes nothing as it is dropped (#3992). The child, its supervisor and
// the log share that value, and nobody knows which of them drops it last. Pekko clears the fields
// of an actor behind the `catch` that publishes (`FaultHandling.scala:254-257,273-274`).
//
// Two ends publish nothing. Without a failure catcher every panic is fatal, as an `Error` that is
// not `NonFatal` is in Pekko. The caller gets the first one, and the system ends. A system that
// its owner drops ends by force when an actor blocks it, and nobody gets a panic. Both still drop
// every value, and no second panic ends the process.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:353-359, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:891-896
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala:190
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module ended_incarnation_drop_rules {
  // fraktor-added: two values each, because a second panic during an unwind ends the process.
  pure val VALUES: int = 2

  // fraktor-added: where an incarnation keeps values. Its last hook starts the `LateTimers`.
  type Holder = Timers | LateTimers | Stash | ChildFailures | FailedMessage

  // fraktor-added: how many values each place has. One integer each keeps the solver fast.
  type Values = { timers: int, lateTimers: int, stash: int, childFailures: int, failedMessage: int }

  // fraktor-added: no value anywhere.
  pure val NOTHING: Values = { timers: 0, lateTimers: 0, stash: 0, childFailures: 0, failedMessage: 0 }

  // fraktor-added: what an incarnation keeps in `holders`. It fails with one message.
  pure def valuesIn(holders: Set[Holder]): Values = {
    timers: if (holders.contains(Timers)) VALUES else 0,
    lateTimers: if (holders.contains(LateTimers)) VALUES else 0,
    stash: if (holders.contains(Stash)) VALUES else 0,
    childFailures: if (holders.contains(ChildFailures)) VALUES else 0,
    failedMessage: if (holders.contains(FailedMessage)) 1 else 0,
  }

  // fraktor-added: how the incarnation ends. The supervisor starts an actor again whose start failed.
  // In an unwound end nobody catches panics, and the last hook panics. A forced end runs no hook.
  type Ending = Stop | Restart | FailedStart | UnwoundStop | UnwoundRestart | ForcedEnd

  // fraktor-added: whether the scheduler of the system can cancel a task, or fails as it does.
  type Tasks = Cancellable | Stuck

  // fraktor-added: which panic the thread that ends the incarnation gets.
  type Raised = NoPanic | ByHook | ByCancel | ByValue

  // fraktor-added: what the end of an incarnation shows outside.
  type Contract = {
    ending: Ending,
    tasks: Tasks,
    hasEnded: bool,
    held: Values,
    dropped: Values,
    errors: Values,
    raised: Raised,
    lastHooks: int,
    parentTold: bool,
    watcherTold: bool,
    runsAgain: bool,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  pure def cancelReplacesHook(tasks: Tasks, held: Values): bool = tasks == Stuck and held.timers > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:353-359
  pure def isUnwound(ending: Ending): bool = ending == UnwoundStop or ending == UnwoundRestart

  // fraktor-added: whether the actor can report a panic, and the system goes on behind it.
  pure def isCaught(ending: Ending): bool = not(isUnwound(ending)) and ending != ForcedEnd

  // fraktor-added: the hook runs behind the timers, so an uncaught panic of theirs keeps it out.
  pure def hookIsSkipped(c: Contract): bool = or {
    c.ending == ForcedEnd,
    cancelReplacesHook(c.tasks, c.held),
    isUnwound(c.ending) and c.held.timers > 0,
  }

  // fraktor-added: an ended incarnation keeps nothing. A hook that did not run started no timer.
  pure def nothingStaysBehind(c: Contract): bool =
    c.hasEnded implies and {
      c.dropped.timers == c.held.timers,
      c.dropped.lateTimers == c.held.lateTimers or hookIsSkipped(c),
      c.dropped.stash == c.held.stash,
      c.dropped.childFailures == c.held.childFailures,
      c.dropped.failedMessage == c.held.failedMessage,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-274
  pure def published(gone: Values): Values = { ...gone, childFailures: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  pure def everyOwnPanicIsPublished(c: Contract): bool =
    c.errors == (if (isCaught(c.ending)) published(c.dropped) else NOTHING)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:353-359
  pure def firstPanicGoesOn(c: Contract): bool =
    if (not(c.hasEnded) or not(isUnwound(c.ending))) c.raised == NoPanic
    else if (cancelReplacesHook(c.tasks, c.held)) c.raised == ByCancel
    else c.raised == (if (c.held.timers > 0) ByValue else ByHook)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  pure def onlyCancelReplacesHook(c: Contract): bool =
    (c.hasEnded and c.ending != FailedStart) implies
      c.lastHooks == (if (hookIsSkipped(c)) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def stopIsTold(c: Contract): bool =
    (c.hasEnded and (c.ending == Stop or c.ending == UnwoundStop)) implies (c.parentTold and c.watcherTold)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-290
  pure def nextIncarnationRuns(c: Contract): bool =
    (c.hasEnded and (c.ending == Restart or c.ending == FailedStart)) implies
      (c.runsAgain and not(c.parentTold) and not(c.watcherTold))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:891-896
  pure def systemGoesOn(c: Contract): bool = c.othersRun == (not(c.hasEnded) or isCaught(c.ending))

  // fraktor-added: all seven rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    everyOwnPanicIsPublished(c),
    firstPanicGoesOn(c),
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
    held: Values,
    dropped: Values,
    errors: Values,
    cancelErrors: int,
    raised: Raised,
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
    held: NOTHING,
    dropped: NOTHING,
    errors: NOTHING,
    cancelErrors: 0,
    raised: NoPanic,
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
    raised: s.raised,
    lastHooks: s.lastHooks,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    runsAgain: s.runsAgain,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:126-131
  pure def cancelFailures(tasks: Tasks, gone: Values): int =
    if (tasks == Stuck and gone.timers + gone.lateTimers > 0) 1 else 0

  // fraktor-added: drops each value of `gone` under the catcher on its own.
  pure def released(s: State, gone: Values): State =
    { ...s, dropped: gone, errors: published(gone), cancelErrors: cancelFailures(s.tasks, gone) }

  // fraktor-added: everybody who has to hear of the end does, or the next incarnation runs.
  pure def finished(s: State): State = match s.ending {
    | Stop => { ...s, progress: Ended, parentTold: true, watcherTold: true }
    | _ => { ...s, progress: Ended, runsAgain: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-276
  pure def unwound(s: State): State = {
    val isEarly = s.held.timers > 0
    {
      ...s,
      progress: Ended,
      dropped: if (isEarly) { ...s.held, lateTimers: 0 } else s.held,
      raised: if (not(isEarly)) ByHook else if (s.tasks == Stuck) ByCancel else ByValue,
      lastHooks: if (isEarly) 0 else 1,
      parentTold: s.ending == UnwoundStop,
      watcherTold: s.ending == UnwoundStop,
      othersRun: false,
    }
  }

  // fraktor-added: the cell goes with all that it has. The last hook has started no timer yet.
  pure def forced(s: State): State =
    { ...s, progress: Ended, dropped: { ...s.held, lateTimers: 0 }, othersRun: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def ended(s: State): State =
    if (s.ending == ForcedEnd) forced(s)
    else if (isUnwound(s.ending)) unwound(s)
    // The timers go before the hook. When a task fails to cancel, no hook runs and starts more.
    else if (cancelReplacesHook(s.tasks, s.held)) finished(released(s, { ...s.held, lateTimers: 0 }))
    else finished({ ...released(s, s.held), lastHooks: 1 })

  // fraktor-added: a start that fails after it started timers. No last hook runs behind it.
  pure def startFailed(s: State): State = finished(released(s, s.held))

  // fraktor-added: the panic of a value leaves the actor, and ends the process.
  pure def escaped(s: State): State = { ...s, progress: Ended, dropped: s.held, othersRun: false }

  // fraktor-added: the incarnation runs, and keeps values in `holder` alone.
  pure def runsWithOnly(s: State, holder: Holder): bool =
    s.progress == Running and s.held == valuesIn(Set(holder))

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts the actor. Its first incarnation is over at once when the start fails.
  action startWith(ending: Ending, tasks: Tasks): bool = all {
    state.progress == Unstarted,
    state' = {
      val started = { ...initial, progress: Running, ending: ending, tasks: tasks }
      if (ending == FailedStart) startFailed({ ...started, held: valuesIn(Set(Timers)) }) else started
    },
  }

  // fraktor-added: starts the actor for any ending whose panics are caught, on either scheduler.
  action start: bool = {
    nondet ending = Set(Stop, Restart, FailedStart).oneOf()
    nondet tasks = Set(Cancellable, Stuck).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: starts the actor for an ending that publishes nothing, on either scheduler.
  action startAbnormal: bool = {
    nondet ending = Set(UnwoundStop, UnwoundRestart, ForcedEnd).oneOf()
    nondet tasks = Set(Cancellable, Stuck).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: the actor keeps values in all of `holders`, or is about to fail with one.
  // One transition for them all, because the order in which they fill up decides nothing.
  action holdIn(holders: Set[Holder]): bool = all {
    state.progress == Running,
    state.held == NOTHING,
    holders != Set(),
    state' = { ...state, held: valuesIn(holders) },
  }

  // fraktor-added: the actor keeps values in any of the places. Every state is three steps away.
  action hold: bool = {
    nondet holders = HOLDERS.powerset().oneOf()
    holdIn(holders)
  }

  // fraktor-added: the actor keeps values in one place, which `hold` rarely picks in a random walk.
  action holdOne: bool = {
    nondet holders = HOLDERS.map(h => Set(h)).oneOf()
    holdIn(holders)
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
  action step: bool = any { start, startAbnormal, hold, end, rest }

  // fraktor-added: the steps of `step` that keep values in one place at most, for the broken models.
  action stepWithOne: bool = any { start, holdOne, end, rest }

  // fraktor-added: the same steps for the endings that publish nothing.
  action abnormalStepWithOne: bool = any { startAbnormal, holdOne, end, rest }

  // fraktor-added: negative control, a stop cancels its timers outside the catcher (#3871).
  action mutantStopTimersEscape: bool = all {
    runsWithOnly(state, Timers),
    state.ending == Stop,
    state.tasks == Cancellable,
    state' = escaped(state),
  }

  // fraktor-added: negative control, a restart clears its stash outside the catcher.
  action mutantRestartStashEscapes: bool = all {
    runsWithOnly(state, Stash),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }),
  }

  // fraktor-added: negative control, a restart forgets the failures of its children outside the catcher.
  action mutantRestartFailuresEscape: bool = all {
    runsWithOnly(state, ChildFailures),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }),
  }

  // fraktor-added: negative control, a failed start drops its timers outside the catcher.
  action mutantFailedStartEscapes: bool = all {
    state.progress == Unstarted,
    state' = escaped({ ...initial, ending: FailedStart, held: valuesIn(Set(Timers)) }),
  }

  // fraktor-added: negative control, a restart forgets the message that failed the actor outside the catcher.
  action mutantFailedMessageEscapes: bool = all {
    runsWithOnly(state, FailedMessage),
    state.ending == Restart,
    state' = escaped({ ...state, lastHooks: 1 }),
  }

  // fraktor-added: negative control, one run of the catcher drops all values and tells of one panic.
  action mutantOneCatcherForAll: bool = all {
    runsWithOnly(state, Stash),
    state' = { ...ended(state), errors: { ...NOTHING, stash: 1 } },
  }

  // fraktor-added: negative control, an actor publishes the drop of a failure that it shares (#3992).
  action mutantChildFailuresArePublished: bool = all {
    runsWithOnly(state, ChildFailures),
    state' = { ...ended(state), errors: state.held },
  }

  // fraktor-added: negative control, the timers of the last hook outlive the incarnation.
  action mutantLateTimersStay: bool = all {
    runsWithOnly(state, LateTimers),
    state' = { ...ended(state), dropped: NOTHING, errors: NOTHING },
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

  // fraktor-added: negative control, the unwind of the last hook leaves the timers that it was lent.
  action mutantUnwindKeepsLateTimers: bool = all {
    runsWithOnly(state, LateTimers),
    isUnwound(state.ending),
    state' = { ...ended(state), dropped: NOTHING },
  }

  // fraktor-added: negative control, a value that panics in the unwind takes the place of the panic of the hook.
  action mutantDropReplacesHookPanic: bool = all {
    runsWithOnly(state, Stash),
    isUnwound(state.ending),
    state' = { ...ended(state), raised: ByValue },
  }

  // fraktor-added: negative control, a forced end leaves the stash of its actors.
  action mutantForcedEndKeepsStash: bool = all {
    runsWithOnly(state, Stash),
    state.ending == ForcedEnd,
    state' = { ...ended(state), dropped: NOTHING },
  }

  // fraktor-added: negative control, the message that failed an actor panics out of a forced end.
  action mutantForcedEndRaisesDrop: bool = all {
    runsWithOnly(state, FailedMessage),
    state.ending == ForcedEnd,
    state' = { ...ended(state), raised: ByValue },
  }

  // fraktor-added: walks that may take `mutantStopTimersEscape`.
  action mutantStepStopTimersEscape: bool = any { stepWithOne, mutantStopTimersEscape }

  // fraktor-added: walks that may take `mutantRestartStashEscapes`.
  action mutantStepRestartStashEscapes: bool = any { stepWithOne, mutantRestartStashEscapes }

  // fraktor-added: walks that may take `mutantRestartFailuresEscape`.
  action mutantStepRestartFailuresEscape: bool = any { stepWithOne, mutantRestartFailuresEscape }

  // fraktor-added: walks that may take `mutantFailedStartEscapes`.
  action mutantStepFailedStartEscapes: bool = any { stepWithOne, mutantFailedStartEscapes }

  // fraktor-added: walks that may take `mutantFailedMessageEscapes`.
  action mutantStepFailedMessageEscapes: bool = any { stepWithOne, mutantFailedMessageEscapes }

  // fraktor-added: walks that may take `mutantOneCatcherForAll`.
  action mutantStepOneCatcherForAll: bool = any { stepWithOne, mutantOneCatcherForAll }

  // fraktor-added: walks that may take `mutantChildFailuresArePublished`.
  action mutantStepChildFailuresArePublished: bool = any { stepWithOne, mutantChildFailuresArePublished }

  // fraktor-added: walks that may take `mutantLateTimersStay`.
  action mutantStepLateTimersStay: bool = any { stepWithOne, mutantLateTimersStay }

  // fraktor-added: walks that may take `mutantDropReplacesHook`.
  action mutantStepDropReplacesHook: bool = any { stepWithOne, mutantDropReplacesHook }

  // fraktor-added: walks that may take `mutantHookRunsBehindStuckTask`.
  action mutantStepHookRunsBehindStuckTask: bool = any { stepWithOne, mutantHookRunsBehindStuckTask }

  // fraktor-added: walks that may take `mutantUnwindKeepsLateTimers`.
  action mutantStepUnwindKeepsLateTimers: bool = any { abnormalStepWithOne, mutantUnwindKeepsLateTimers }

  // fraktor-added: walks that may take `mutantDropReplacesHookPanic`.
  action mutantStepDropReplacesHookPanic: bool = any { abnormalStepWithOne, mutantDropReplacesHookPanic }

  // fraktor-added: walks that may take `mutantForcedEndKeepsStash`.
  action mutantStepForcedEndKeepsStash: bool = any { abnormalStepWithOne, mutantForcedEndKeepsStash }

  // fraktor-added: walks that may take `mutantForcedEndRaisesDrop`.
  action mutantStepForcedEndRaisesDrop: bool = any { abnormalStepWithOne, mutantForcedEndRaisesDrop }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.tasks == Cancellable implies state.cancelErrors == 0,
    state.progress != Ended implies state.dropped == NOTHING,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run stopDropsTimersUnderCatcherTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Set(Timers)))
    .then(end)
    .expect(state.errors.timers == VALUES and state.lastHooks == 1 and invariant)
    .expect(state.parentTold and state.watcherTold and state.othersRun)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118
  run restartDropsEverythingUnderCatcherTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(HOLDERS))
    .then(end)
    .expect(state.dropped == valuesIn(HOLDERS) and state.errors == published(state.dropped))
    .expect(state.runsAgain and state.lastHooks == 1 and invariant)

  // fraktor-added: a failed start drops the timers that it started, and the next start succeeds.
  run failedStartDropsTimersUnderCatcherTest = init
    .then(startWith(FailedStart, Cancellable))
    .expect(state.errors.timers == VALUES and state.runsAgain and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Timers.scala:41-49
  run stuckTaskReplacesLastHookTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Set(Timers, LateTimers)))
    .then(end)
    .expect(state.cancelErrors == 1 and state.lastHooks == 0 and state.dropped.lateTimers == 0)
    .expect(state.dropped.timers == VALUES and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-276
  run unwoundStopRaisesHookPanicTest = init
    .then(startWith(UnwoundStop, Cancellable))
    .then(holdIn(Set(LateTimers, Stash, ChildFailures, FailedMessage)))
    .then(end)
    .expect(state.raised == ByHook and state.dropped == state.held and state.errors == NOTHING)
    .expect(state.parentTold and state.watcherTold and not(state.othersRun) and invariant)

  // fraktor-added: without a catcher the panic of a timer keeps the last hook from running.
  run unwoundRestartRaisesTimerPanicTest = init
    .then(startWith(UnwoundRestart, Cancellable))
    .then(holdIn(HOLDERS))
    .then(end)
    .expect(state.raised == ByValue and state.lastHooks == 0 and state.dropped.lateTimers == 0)
    .expect(state.dropped.stash == VALUES and not(state.runsAgain) and invariant)

  // fraktor-added: a forced end drops everything, and no panic leaves it.
  run forcedEndDropsEverythingTest = init
    .then(startWith(ForcedEnd, Stuck))
    .then(holdIn(HOLDERS))
    .then(end)
    .expect(state.dropped == { ...state.held, lateTimers: 0 } and state.raised == NoPanic)
    .expect(state.errors == NOTHING and state.lastHooks == 0 and not(state.parentTold) and invariant)

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantStopTimersEscapeTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Set(Timers)))
    .then(mutantStopTimersEscape)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the stash.
  run mutantRestartStashEscapesTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Set(Stash)))
    .then(mutantRestartStashEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the failures of the children.
  run mutantRestartFailuresEscapeTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Set(ChildFailures)))
    .then(mutantRestartFailuresEscape)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through a failed start.
  run mutantFailedStartEscapesTest = init
    .then(mutantFailedStartEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` through the message that failed the actor.
  run mutantFailedMessageEscapesTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Set(FailedMessage)))
    .then(mutantFailedMessageEscapes)
    .expect(not(nextIncarnationRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnPanicIsPublished`.
  run mutantOneCatcherForAllTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Set(Stash)))
    .then(mutantOneCatcherForAll)
    .expect(not(everyOwnPanicIsPublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnPanicIsPublished` by a failure that is shared.
  run mutantChildFailuresArePublishedTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Set(ChildFailures)))
    .then(mutantChildFailuresArePublished)
    .expect(not(everyOwnPanicIsPublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantLateTimersStayTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Set(LateTimers)))
    .then(mutantLateTimersStay)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesHook` by a hook that is left out.
  run mutantDropReplacesHookTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Set(Timers)))
    .then(mutantDropReplacesHook)
    .expect(not(onlyCancelReplacesHook(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesHook` by a hook that runs.
  run mutantHookRunsBehindStuckTaskTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Set(Timers)))
    .then(mutantHookRunsBehindStuckTask)
    .expect(not(onlyCancelReplacesHook(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind` in an unwind.
  run mutantUnwindKeepsLateTimersTest = init
    .then(startWith(UnwoundRestart, Cancellable))
    .then(holdIn(Set(LateTimers)))
    .then(mutantUnwindKeepsLateTimers)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `firstPanicGoesOn` by the panic of a value.
  run mutantDropReplacesHookPanicTest = init
    .then(startWith(UnwoundStop, Cancellable))
    .then(holdIn(Set(Stash)))
    .then(mutantDropReplacesHookPanic)
    .expect(not(firstPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind` in a forced end.
  run mutantForcedEndKeepsStashTest = init
    .then(startWith(ForcedEnd, Cancellable))
    .then(holdIn(Set(Stash)))
    .then(mutantForcedEndKeepsStash)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `firstPanicGoesOn` by a panic that leaves a forced end.
  run mutantForcedEndRaisesDropTest = init
    .then(startWith(ForcedEnd, Cancellable))
    .then(holdIn(Set(FailedMessage)))
    .then(mutantForcedEndRaisesDrop)
    .expect(not(firstPanicGoesOn(view(state))) and not(invariant))
}
