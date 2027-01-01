// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How `SharedTables::run_post_stop`, `abort_rejected_router_head`, and
// `abort_unstarted_child` drop all five user-holding fields of an actor
// (`behavior`, `stack`, `local.props`, `local.stash`, `failed_message`) before
// closing the mailbox or notifying the parent or freeing the child name
// (#2480, approved 2026-12-31).
//
// A router head whose start is refused leaves in one of three ways. The executor refuses its
// first run once the parent has noted it (`AbortRejectedHead`), a routee is refused before that,
// so that only the name is reserved (`AbortUnnotedHead`), or its queue panics while the abort
// closes the mailbox (`AbortUnwindingHead`). The parent takes `Supervise` behind the free name and
// reports a child that it does not know.
//
// `SharedTables::drop_behavior_stack` drops the frames of a behaviour stack one by one under the
// failure catcher, and the drop of `BehaviorStack` keeps the panics of the frames left in it (#3890).
// The frames that panic here are two below the current behaviour of the actor, and two more that its
// `post_stop` pushes. A restart (`fault_recreate`) and a failed start (`create_now`), which the
// supervisor answers with a restart, drop the old stack in the same way.
//
// `fault_recreate` drops the old stack before it looks at the children, and `finish_recreate` holds
// nothing of it (#3988). A walk stands where a child is still stopping (`RestartWaitsForChild`), and
// where the next instance has pushed two more frames that panic and is about to fail in its
// `post_restart` (`FailedRestartFramesPanic`). The supervisor restarts the actor once more then.
// `create_now` drops the stack of a failed start before `handle_invoke_failure` tells the supervisor,
// and a walk stands where the supervisor decides on that failure (`FailedStartFramesPanic`).
// `dropCount` is of the first instance.
//
// Without a failure catcher the panic of a frame goes to the caller, but `drop_behavior_stack_before`
// goes on with the rest of the step first. A walk stands in the `post_restart` of the next instance
// (`RestartFramesPanicCatcherless`) and where the supervisor decides on a failed start
// (`FailedStartFramesPanicCatcherless`), and no panic has left at either place. When that
// `post_restart` fails, the frames of the next instance panic as well. The supervisor hears of the
// failure, and the caller still gets the panic of the first frame
// (`FailedRestartFramesPanicCatcherless`).
//
// `RunningRestore` drops a frame that has left the stack while it ran. When the frame panics
// (`LeavingFrameUnwinds`), the panic of its drop stays inside the unwind of the delivery, and nothing
// reports it. When the frame returns (`LeavingFrameReturns`), the panic of its drop is the failure.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-114, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:629-634, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:641-666, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-745, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-352, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-104
// spec: no counterpart.
// Differences: Rust drops all five user-holding fields right after `post_stop` and before mailbox close or parent notification (`docs/pekko-differences/2480-actor-value-drop-before-parent-notification.yaml`, approved 2026-12-31, #2480).
module actor_value_drop_impl {
  import actor_value_drop_rules as contract from "../boundary/actor_value_drop_boundary"

  // fraktor-added: how many frames of the stack that a failure leaves behind panic.
  pure val OLD_FRAMES: int = 2

  // fraktor-added: the termination or unstarted-abort scenario executed by one walk.
  type Scenario =
    | StopClean
    | StopDropPanicsCatching
    | StopDropPanicsCatcherless
    | StopPostStopPanicsCatcherless
    | StopFramesPanicCatching
    | StopFramesPanicCatcherless
    | StopPostStopAndFramesPanicCatcherless
    | RestartFramesPanic
    | FailedStartFramesPanic
    | RestartWaitsForChild
    | FailedRestartFramesPanic
    | RestartFramesPanicCatcherless
    | FailedStartFramesPanicCatcherless
    | FailedRestartFramesPanicCatcherless
    | LeavingFrameUnwinds
    | LeavingFrameReturns
    | AbortRejectedHead
    | AbortUnnotedHead
    | AbortUnwindingHead
    | AbortUnstartedChild

  // fraktor-added: the single state record holding scenario choice and contract state.
  type State = { scenario: Scenario, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: initial state for a chosen scenario.
  pure def initial(scenario: Scenario): State =
    { scenario: scenario, seen: contract::initial }

  // fraktor-added: whether `scenario` stops a started actor rather than aborting an unstarted one.
  pure def isStartedStop(scenario: Scenario): bool =
    Set(
      StopClean,
      StopDropPanicsCatching,
      StopDropPanicsCatcherless,
      StopPostStopPanicsCatcherless,
      StopFramesPanicCatching,
      StopFramesPanicCatcherless,
      StopPostStopAndFramesPanicCatcherless,
    ).contains(scenario)

  // fraktor-added: whether a frame leaves the stack while it runs, and its delivery fails.
  pure def isLeaving(scenario: Scenario): bool = Set(LeavingFrameUnwinds, LeavingFrameReturns).contains(scenario)

  // fraktor-added: whether `scenario` replaces the instance of the actor, whose frames panic.
  pure def isRestart(scenario: Scenario): bool =
    isLeaving(scenario) or Set(
      RestartFramesPanic,
      FailedStartFramesPanic,
      RestartWaitsForChild,
      FailedRestartFramesPanic,
      RestartFramesPanicCatcherless,
      FailedStartFramesPanicCatcherless,
      FailedRestartFramesPanicCatcherless,
    ).contains(scenario)

  // fraktor-added: whether the supervisor decides on a failed start.
  pure def isFailedStart(scenario: Scenario): bool =
    Set(FailedStartFramesPanic, FailedStartFramesPanicCatcherless).contains(scenario)

  // fraktor-added: whether the next instance pushes two more frames that panic, and fails in its `post_restart`.
  pure def isFailedRestart(scenario: Scenario): bool =
    Set(FailedRestartFramesPanic, FailedRestartFramesPanicCatcherless).contains(scenario)

  // fraktor-added: whether the host has no failure catcher, so that a panic leaves the run.
  pure def isCatcherless(scenario: Scenario): bool =
    Set(
      StopDropPanicsCatcherless,
      StopPostStopPanicsCatcherless,
      StopFramesPanicCatcherless,
      StopPostStopAndFramesPanicCatcherless,
      RestartFramesPanicCatcherless,
      FailedStartFramesPanicCatcherless,
      FailedRestartFramesPanicCatcherless,
    ).contains(scenario)

  // fraktor-added: which panic the caller gets in the end. It is the first one, whatever panics behind it.
  pure def escaping(scenario: Scenario): contract::Escape =
    if (
      Set(StopDropPanicsCatcherless, StopPostStopPanicsCatcherless, StopPostStopAndFramesPanicCatcherless, AbortUnwindingHead)
        .contains(scenario)
    ) contract::OtherPanic
    else if (isCatcherless(scenario)) contract::FirstFrame
    else contract::NoPanic

  // fraktor-added: how many frames panic when they are dropped with their stack.
  pure def panickingFrames(scenario: Scenario): int =
    if (isFailedRestart(scenario)) 4
    else if (isRestart(scenario)) 2
    else if (
      Set(StopFramesPanicCatching, StopFramesPanicCatcherless, StopPostStopAndFramesPanicCatcherless).contains(scenario)
    ) 4
    else 0

  // fraktor-added: how many frames have panicked in their drop once `scenario` is over, a leaving one with them.
  pure def allPanickingFrames(scenario: Scenario): int =
    panickingFrames(scenario) + (if (isLeaving(scenario)) 1 else 0)

  // fraktor-added: how many of these panics are reported. The failure of the delivery reports the drop of a leaving frame that has returned.
  pure def reportedFrames(scenario: Scenario): int =
    if (isCatcherless(scenario)) 0
    else panickingFrames(scenario) + (if (scenario == LeavingFrameReturns) 1 else 0)

  // fraktor-added: whether `scenario` aborts an unstarted actor before `Create`.
  pure def isUnstartedAbort(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead, AbortUnstartedChild).contains(scenario)

  // fraktor-added: whether `scenario` refuses the start of a router head, whose parent goes on.
  pure def isRefusedHead(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead).contains(scenario)

  // fraktor-added: the abort frees the child name behind the cell, and unwinds then if the queue has panicked.
  pure def nameFreed(s: State): contract::Contract =
    contract::abortedNameFreed(s.seen, escaping(s.scenario))

  // fraktor-added: the five fields have gone, with every frame that panics.
  pure def cleared(s: State): contract::Contract =
    contract::panickingFramesDropped(
      contract::valuesDropped(s.seen, s.scenario == StopDropPanicsCatching),
      panickingFrames(s.scenario),
      not(isCatcherless(s.scenario)),
    )

  // fraktor-added: the frame that has left the stack goes with its delivery. The supervisor reports the failure later.
  pure def leavingFrameDropped(s: State): contract::Contract = contract::panickingFramesDropped(s.seen, 1, false)

  // fraktor-added: the supervisor has reported the failure, and the old stack has gone with every frame that panics.
  pure def replaced(s: State): contract::Contract = {
    ...contract::restarted(s.seen),
    framesDropped: s.seen.framesDropped + panickingFrames(s.scenario),
    frameErrors: s.seen.frameErrors + reportedFrames(s.scenario),
  }

  // fraktor-added: the first half of a restart is over, and its two old frames have gone.
  pure def firstHalfOver(s: State): contract::Contract =
    contract::oldStackCleared(s.seen, OLD_FRAMES, not(isCatcherless(s.scenario)))

  // fraktor-added: the broken first half, which keeps the old stack for the second one.
  pure def firstHalfKeepsStack(s: State): contract::Contract =
    { ...s.seen, phase: contract::WaitingForChildren, failedDropped: true }

  // fraktor-added: the start has failed, and its two frames have gone.
  pure def startOver(s: State): contract::Contract =
    contract::startFailed(s.seen, OLD_FRAMES, not(isCatcherless(s.scenario)))

  // fraktor-added: the supervisor has restarted the next instance, whose two frames have gone. `escaped` has left for the caller.
  pure def failedRestartOver(s: State, escaped: contract::Escape): contract::Contract =
    contract::startedAgain(contract::panickingFramesDropped(s.seen, 2, not(isCatcherless(s.scenario))), escaped)

  // fraktor-added: whether the end or the restart of the actor has finished.
  pure def isOver(s: State): bool =
    Set(contract::ParentNotified, contract::Unwound, contract::Restarted).contains(s.seen.phase)

  // fraktor-added: start of a named witness run.
  action begins(scenario: Scenario): bool = state' = initial(scenario)

  // fraktor-added: non-deterministic start across all twenty scenarios.
  action init: bool = {
    nondet scenario = oneOf(Set(
      StopClean,
      StopDropPanicsCatching,
      StopDropPanicsCatcherless,
      StopPostStopPanicsCatcherless,
      StopFramesPanicCatching,
      StopFramesPanicCatcherless,
      StopPostStopAndFramesPanicCatcherless,
      RestartFramesPanic,
      FailedStartFramesPanic,
      RestartWaitsForChild,
      FailedRestartFramesPanic,
      RestartFramesPanicCatcherless,
      FailedStartFramesPanicCatcherless,
      FailedRestartFramesPanicCatcherless,
      LeavingFrameUnwinds,
      LeavingFrameReturns,
      AbortRejectedHead,
      AbortUnnotedHead,
      AbortUnwindingHead,
      AbortUnstartedChild,
    ))
    begins(scenario)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  action runPostStop: bool = all {
    isStartedStop(state.scenario),
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::postStopCompletes(state.seen) },
  }

  // fraktor-added: `run_post_stop` drops all five fields before notifying the parent, whichever way `post_stop` ends.
  action clearForTermination: bool = all {
    isStartedStop(state.scenario),
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: cleared(state) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:263-267
  action notifyParent: bool = all {
    isStartedStop(state.scenario),
    state.seen.phase == contract::ValuesCleared,
    state' = { ...state, seen: contract::parentTold(state.seen, escaping(state.scenario)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245
  action failDelivery: bool = all {
    isLeaving(state.scenario),
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::deliveryFailed(leavingFrameDropped(state)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  action restartActor: bool = all {
    isLeaving(state.scenario) or state.scenario == RestartFramesPanic,
    state.seen.phase == (if (isLeaving(state.scenario)) contract::DeliveryFailed else contract::Ready),
    state' = { ...state, seen: replaced(state) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-666
  action failStart: bool = all {
    isFailedStart(state.scenario),
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: startOver(state) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:171-179
  action startAgain: bool = all {
    isFailedStart(state.scenario),
    state.seen.phase == contract::StartFailed,
    state' = { ...state, seen: contract::startedAgain(state.seen, escaping(state.scenario)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-114
  action waitForChildren: bool = all {
    state.scenario == RestartWaitsForChild,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: firstHalfOver(state) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:345-346
  action finishRestart: bool = all {
    state.scenario == RestartWaitsForChild,
    state.seen.phase == contract::WaitingForChildren,
    state' = { ...state, seen: contract::restarted(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-288
  action runPostRestart: bool = all {
    isFailedRestart(state.scenario) or state.scenario == RestartFramesPanicCatcherless,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::instanceReplaced(firstHalfOver(state)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:298-301
  action failPostRestart: bool = all {
    isFailedRestart(state.scenario),
    state.seen.phase == contract::PostRestartRuns,
    state' = { ...state, seen: failedRestartOver(state, escaping(state.scenario)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:288-297
  action endPostRestart: bool = all {
    state.scenario == RestartFramesPanicCatcherless,
    state.seen.phase == contract::PostRestartRuns,
    state' = { ...state, seen: contract::startedAgain(state.seen, escaping(state.scenario)) },
  }

  // fraktor-added: `abort_rejected_router_head` / `abort_unstarted_child` drops the cell (`Props`) first.
  action dropAbortedCell: bool = all {
    isUnstartedAbort(state.scenario),
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::abortedCellDropped(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-104
  action freeAbortedName: bool = all {
    isUnstartedAbort(state.scenario),
    state.seen.phase == contract::ValuesCleared,
    state' = {
      ...state,
      seen: if (isRefusedHead(state.scenario)) contract::unregisteredReported(nameFreed(state)) else nameFreed(state),
    },
  }

  // fraktor-added: stuttering terminal step once teardown has finished.
  action rest: bool = all {
    isOver(state),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    runPostStop,
    clearForTermination,
    notifyParent,
    failDelivery,
    restartActor,
    failStart,
    startAgain,
    waitForChildren,
    finishRestart,
    runPostRestart,
    failPostRestart,
    endPostRestart,
    dropAbortedCell,
    freeAbortedName,
    rest,
  }

  // fraktor-added: negative control — notifies parent before dropping actor values on a normal stop.
  action mutantValueGoesAfterTheParent: bool = all {
    state.scenario == StopClean,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::parentTold(state.seen, contract::NoPanic) },
  }

  // fraktor-added: negative control — unwind cleanup drops the actor value a second time.
  action mutantCleanupDropsTwice: bool = all {
    state.scenario == StopDropPanicsCatcherless,
    state.seen.phase == contract::ValuesCleared,
    state' = { ...state, seen: contract::parentTold(contract::doubleDropped(state.seen), escaping(state.scenario)) },
  }

  // fraktor-added: negative control — catcherless `post_stop` unwind notifies parent before clearing values.
  action mutantUnwindTellsTheParentFirst: bool = all {
    state.scenario == StopPostStopPanicsCatcherless,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::parentTold(state.seen, escaping(state.scenario)) },
  }

  // fraktor-added: negative control — panicking destructor on catching host aborts teardown before notifying parent.
  action mutantPanicOfTheValueStopsTheEnd: bool = all {
    state.scenario == StopDropPanicsCatching,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::stoppedWithoutNotifying(state.seen) },
  }

  // fraktor-added: the broken order of the next two negative controls. The creation frees the name, and the abort drops `Props` behind that.
  action mutantFreesNameBeforeDrop(scenario: Scenario): bool = all {
    state.scenario == scenario,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::unregisteredReported(nameFreed(state)) },
  }

  // fraktor-added: negative control — the parent lets the noted head go before the abort.
  action mutantAbortedHeadFreesNameBeforeDrop: bool = all { mutantFreesNameBeforeDrop(AbortRejectedHead) }

  // fraktor-added: negative control — the creation drops the reservation of the name before the abort.
  action mutantUnnotedHeadFreesNameBeforeDrop: bool = all { mutantFreesNameBeforeDrop(AbortUnnotedHead) }

  // fraktor-added: negative control — the parent takes `Supervise` while the name is reserved, and keeps the head for its child.
  action mutantParentIsToldBeforeTheNameIsFree: bool = all {
    state.scenario == AbortUnnotedHead,
    state.seen.phase == contract::ValuesCleared,
    state' = { ...state, seen: nameFreed(state) },
  }

  // fraktor-added: negative control — the panic of the queue leaves the abort, and nobody frees the name.
  action mutantUnwindingAbortKeepsTheName: bool = all {
    state.scenario == AbortUnwindingHead,
    state.seen.phase == contract::ValuesCleared,
    state' = { ...state, seen: contract::unwoundTooEarly(state.seen, escaping(state.scenario)) },
  }

  // fraktor-added: negative control — the stack goes as one value, and its second panic ends the process before the parent hears of the end.
  action mutantSecondFrameStopsTheEnd: bool = all {
    state.scenario == StopFramesPanicCatching,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::abortedByFrames(state.seen, 2) },
  }

  // fraktor-added: negative control — a stack that goes as one value is reported once, whatever its frames do.
  action mutantOneErrorForEachStack: bool = all {
    state.scenario == StopFramesPanicCatching,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: { ...cleared(state), frameErrors: 2 } },
  }

  // fraktor-added: negative control — the frames behind the first one that unwinds stay.
  action mutantUnwindKeepsFrames: bool = all {
    state.scenario == StopFramesPanicCatcherless,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: { ...cleared(state), framesDropped: 1 } },
  }

  // fraktor-added: negative control — a frame that `post_stop` has pushed panics while the panic of `post_stop` unwinds.
  action mutantUnwindingPostStopAborts: bool = all {
    state.scenario == StopPostStopAndFramesPanicCatcherless,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::abortedByFrames(state.seen, 2) },
  }

  // fraktor-added: negative control — the second panic of the old stack ends the process instead of the restart.
  action mutantOldFramesStopTheRestart: bool = all {
    state.scenario == RestartFramesPanic,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::abortedByFrames(state.seen, 2) },
  }

  // fraktor-added: negative control — the drop of the leaving frame panics into the unwind of its delivery, and ends the process.
  action mutantLeavingFrameAbortsTheUnwind: bool = all {
    state.scenario == LeavingFrameUnwinds,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::unwoundTooEarly(leavingFrameDropped(state), contract::NoPanic) },
  }

  // fraktor-added: negative control — the drop of a leaving frame that has returned panics, and nobody hears of it.
  action mutantReturnedFramePanicStaysInside: bool = all {
    state.scenario == LeavingFrameReturns,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: leavingFrameDropped(state) },
  }

  // fraktor-added: negative control — the old stack stays while the actor waits for its child.
  action mutantOldStackOutlivesTheWait: bool = all {
    state.scenario == RestartWaitsForChild,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: firstHalfKeepsStack(state) },
  }

  // fraktor-added: negative control — the old stack stays while the next instance runs its `post_restart`.
  action mutantOldStackOutlivesPostRestart: bool = all {
    state.scenario == FailedRestartFramesPanic,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::instanceReplaced(firstHalfKeepsStack(state)) },
  }

  // fraktor-added: negative control — the supervisor hears of the failed start while its stack is still there.
  action mutantFailedStartKeepsItsStack: bool = all {
    state.scenario == FailedStartFramesPanic,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: { ...contract::startFailed(state.seen, 0, true), stackDropped: false } },
  }

  // fraktor-added: negative control — the panic of an old frame leaves at once, and nobody finishes the restart.
  action mutantUnwindSkipsTheRestart: bool = all {
    state.scenario == RestartFramesPanicCatcherless,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::unwoundTooEarly(firstHalfOver(state), escaping(state.scenario)) },
  }

  // fraktor-added: negative control — the panic of a frame leaves the failed start at once, and the supervisor never hears of the failure.
  action mutantUnwindSkipsTheSupervisor: bool = all {
    state.scenario == FailedStartFramesPanicCatcherless,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::unwoundTooEarly(startOver(state), escaping(state.scenario)) },
  }

  // fraktor-added: negative control — the caller gets the panic of the next instance instead of the first one.
  action mutantSecondPanicEscapes: bool = all {
    state.scenario == FailedRestartFramesPanicCatcherless,
    state.seen.phase == contract::PostRestartRuns,
    state' = { ...state, seen: failedRestartOver(state, contract::LaterFrame) },
  }

  // fraktor-added: walks exercising `mutantValueGoesAfterTheParent`.
  action mutantStepValueGoesAfterTheParent: bool = any { step, mutantValueGoesAfterTheParent }

  // fraktor-added: walks exercising `mutantCleanupDropsTwice`.
  action mutantStepCleanupDropsTwice: bool = any { step, mutantCleanupDropsTwice }

  // fraktor-added: walks exercising `mutantUnwindTellsTheParentFirst`.
  action mutantStepUnwindTellsTheParentFirst: bool = any { step, mutantUnwindTellsTheParentFirst }

  // fraktor-added: walks exercising `mutantPanicOfTheValueStopsTheEnd`.
  action mutantStepPanicOfTheValueStopsTheEnd: bool = any { step, mutantPanicOfTheValueStopsTheEnd }

  // fraktor-added: walks exercising `mutantAbortedHeadFreesNameBeforeDrop`.
  action mutantStepAbortedHeadFreesNameBeforeDrop: bool = any { step, mutantAbortedHeadFreesNameBeforeDrop }

  // fraktor-added: walks exercising `mutantUnnotedHeadFreesNameBeforeDrop`.
  action mutantStepUnnotedHeadFreesNameBeforeDrop: bool = any { step, mutantUnnotedHeadFreesNameBeforeDrop }

  // fraktor-added: walks exercising `mutantParentIsToldBeforeTheNameIsFree`.
  action mutantStepParentIsToldBeforeTheNameIsFree: bool = any { step, mutantParentIsToldBeforeTheNameIsFree }

  // fraktor-added: walks exercising `mutantUnwindingAbortKeepsTheName`.
  action mutantStepUnwindingAbortKeepsTheName: bool = any { step, mutantUnwindingAbortKeepsTheName }

  // fraktor-added: walks exercising `mutantSecondFrameStopsTheEnd`.
  action mutantStepSecondFrameStopsTheEnd: bool = any { step, mutantSecondFrameStopsTheEnd }

  // fraktor-added: walks exercising `mutantOneErrorForEachStack`.
  action mutantStepOneErrorForEachStack: bool = any { step, mutantOneErrorForEachStack }

  // fraktor-added: walks exercising `mutantUnwindKeepsFrames`.
  action mutantStepUnwindKeepsFrames: bool = any { step, mutantUnwindKeepsFrames }

  // fraktor-added: walks exercising `mutantUnwindingPostStopAborts`.
  action mutantStepUnwindingPostStopAborts: bool = any { step, mutantUnwindingPostStopAborts }

  // fraktor-added: walks exercising `mutantOldFramesStopTheRestart`.
  action mutantStepOldFramesStopTheRestart: bool = any { step, mutantOldFramesStopTheRestart }

  // fraktor-added: walks exercising `mutantLeavingFrameAbortsTheUnwind`.
  action mutantStepLeavingFrameAbortsTheUnwind: bool = any { step, mutantLeavingFrameAbortsTheUnwind }

  // fraktor-added: walks exercising `mutantReturnedFramePanicStaysInside`.
  action mutantStepReturnedFramePanicStaysInside: bool = any { step, mutantReturnedFramePanicStaysInside }

  // fraktor-added: walks exercising `mutantOldStackOutlivesTheWait`.
  action mutantStepOldStackOutlivesTheWait: bool = any { step, mutantOldStackOutlivesTheWait }

  // fraktor-added: walks exercising `mutantOldStackOutlivesPostRestart`.
  action mutantStepOldStackOutlivesPostRestart: bool = any { step, mutantOldStackOutlivesPostRestart }

  // fraktor-added: walks exercising `mutantFailedStartKeepsItsStack`.
  action mutantStepFailedStartKeepsItsStack: bool = any { step, mutantFailedStartKeepsItsStack }

  // fraktor-added: walks exercising `mutantUnwindSkipsTheRestart`.
  action mutantStepUnwindSkipsTheRestart: bool = any { step, mutantUnwindSkipsTheRestart }

  // fraktor-added: walks exercising `mutantUnwindSkipsTheSupervisor`.
  action mutantStepUnwindSkipsTheSupervisor: bool = any { step, mutantUnwindSkipsTheSupervisor }

  // fraktor-added: walks exercising `mutantSecondPanicEscapes`.
  action mutantStepSecondPanicEscapes: bool = any { step, mutantSecondPanicEscapes }

  // fraktor-added: catching-host destructor panics publish an error event once cleared.
  val catchingPanicPublishesError: bool =
    (state.scenario == StopDropPanicsCatching and state.seen.phase == contract::ParentNotified)
      implies state.seen.errorPublished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-727
  val refusedHeadIsReported: bool =
    (isRefusedHead(state.scenario) and state.seen.nameFree) implies state.seen.reportedUnregistered

  // fraktor-added: every frame goes, however many of them panic.
  val everyFrameGoes: bool =
    isOver(state) implies state.seen.framesDropped == allPanickingFrames(state.scenario)

  // fraktor-added: a failure catcher reports every frame that panics, but for one that goes in the unwind of its own delivery.
  val everyCaughtFrameIsReported: bool =
    isOver(state) implies state.seen.frameErrors == reportedFrames(state.scenario)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245
  val leavingFrameFailsItsActor: bool =
    (isLeaving(state.scenario) and state.seen.framesDropped > 0) implies state.seen.phase != contract::Ready

  // fraktor-added: both frames of the old stack are gone wherever the contract wants that stack gone, and a failure catcher has reported them.
  val eachOldFrameGoesFirst: bool =
    Set(contract::StartFailed, contract::WaitingForChildren, contract::PostRestartRuns).contains(state.seen.phase)
      implies and {
        state.seen.framesDropped == OLD_FRAMES,
        state.seen.frameErrors == (if (isCatcherless(state.scenario)) 0 else OLD_FRAMES),
      }

  // fraktor-added: the caller gets the first panic on a host without a failure catcher, and none on another one.
  val firstPanicEscapes: bool = isOver(state) implies state.seen.escaped == escaping(state.scenario)

  // fraktor-added: contract invariants plus error-publication guarantee.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    catchingPanicPublishesError,
    refusedHeadIsReported,
    everyFrameGoes,
    everyCaughtFrameIsReported,
    leavingFrameFailsItsActor,
    eachOldFrameGoesFirst,
    firstPanicEscapes,
  }

  // fraktor-added: normal stop clears all five fields before notifying the parent.
  run stopCleanDropsBeforeParentTest = begins(StopClean)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.phase == contract::ParentNotified and state.seen.parentNotified and invariant)

  // fraktor-added: panicking destructor on catching host publishes error, drops rest, and notifies parent.
  run stopDropPanicsCatchingTest = begins(StopDropPanicsCatching)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.errorPublished and state.seen.parentNotified and invariant)

  // fraktor-added: panicking destructor on catcherless host unwinds without double-drop and notifies parent.
  run stopDropPanicsCatcherlessTest = begins(StopDropPanicsCatcherless)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.phase == contract::Unwound and state.seen.dropCount == 1 and invariant)

  // fraktor-added: `post_stop` unwind on catcherless host clears values before notifying parent.
  run stopPostStopPanicsCatcherlessTest = begins(StopPostStopPanicsCatcherless)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.phase == contract::Unwound and state.seen.parentNotified and invariant)

  // fraktor-added: four panicking frames of two stacks are reported, and the parent hears of the end (#3890).
  run consecutiveFramePanicsNotifyParentTest = begins(StopFramesPanicCatching)
    .then(runPostStop)
    .then(clearForTermination)
    .expect(state.seen.framesDropped == 4 and state.seen.frameErrors == 4 and invariant)
    .then(notifyParent)
    .expect(state.seen.phase == contract::ParentNotified and state.seen.parentNotified and invariant)

  // fraktor-added: without a catcher the first frame unwinds, and the others go before the parent hears of the end.
  run consecutiveFramePanicsUnwindOnceTest = begins(StopFramesPanicCatcherless)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.phase == contract::Unwound and state.seen.framesDropped == 4 and invariant)

  // fraktor-added: the frames that `post_stop` has pushed go while its panic unwinds.
  run framesOfUnwindingPostStopGoTest = begins(StopPostStopAndFramesPanicCatcherless)
    .then(runPostStop)
    .then(clearForTermination)
    .then(notifyParent)
    .expect(state.seen.phase == contract::Unwound and state.seen.framesDropped == 4 and invariant)

  // fraktor-added: an actor whose old frames panic restarts.
  run consecutiveFramePanicsRestartTest = begins(RestartFramesPanic)
    .then(restartActor)
    .expect(state.seen.phase == contract::Restarted and state.seen.frameErrors == 2 and invariant)

  // fraktor-added: the frames of a start that has failed panic, and the next start goes on.
  run failedStartFramePanicsRestartTest = begins(FailedStartFramesPanic)
    .then(failStart)
    .expect(state.seen.framesDropped == 2 and state.seen.stackDropped and invariant)
    .then(startAgain)
    .expect(state.seen.phase == contract::Restarted and not(state.seen.failedDropped) and invariant)

  // fraktor-added: no old frame is left while a child still stops (#3988).
  run oldFramesGoBeforeTheWaitTest = begins(RestartWaitsForChild)
    .then(waitForChildren)
    .expect(state.seen.framesDropped == 2 and state.seen.stackDropped and state.seen.dropCount == 0 and invariant)
    .then(finishRestart)
    .expect(state.seen.phase == contract::Restarted and state.seen.framesDropped == 2 and invariant)

  // fraktor-added: no old frame is left while the next instance runs, and the frames of that instance go behind them (#3988).
  run oldFramesGoBeforePostRestartTest = begins(FailedRestartFramesPanic)
    .then(runPostRestart)
    .expect(state.seen.framesDropped == 2 and state.seen.stackDropped and state.seen.dropCount == 1 and invariant)
    .then(failPostRestart)
    .expect(state.seen.phase == contract::Restarted and state.seen.framesDropped == 4 and state.seen.frameErrors == 4 and invariant)

  // fraktor-added: without a catcher the next instance runs before the panic of an old frame leaves (#3988).
  run unwindingFrameFinishesTheRestartTest = begins(RestartFramesPanicCatcherless)
    .then(runPostRestart)
    .expect(state.seen.framesDropped == 2 and state.seen.escaped == contract::NoPanic and invariant)
    .then(endPostRestart)
    .expect(state.seen.phase == contract::Restarted and state.seen.escaped == contract::FirstFrame and invariant)

  // fraktor-added: without a catcher the supervisor decides on a failed start before the panic of a frame leaves (#3988).
  run unwindingFrameTellsTheSupervisorTest = begins(FailedStartFramesPanicCatcherless)
    .then(failStart)
    .expect(state.seen.framesDropped == 2 and state.seen.escaped == contract::NoPanic and invariant)
    .then(startAgain)
    .expect(state.seen.phase == contract::Restarted and state.seen.escaped == contract::FirstFrame and invariant)

  // fraktor-added: without a catcher the panics of the next instance stay behind the first one (#3988).
  run laterFramePanicStaysInsideTest = begins(FailedRestartFramesPanicCatcherless)
    .then(runPostRestart)
    .expect(state.seen.framesDropped == 2 and state.seen.escaped == contract::NoPanic and invariant)
    .then(failPostRestart)
    .expect(state.seen.framesDropped == 4 and state.seen.escaped == contract::FirstFrame and invariant)

  // fraktor-added: a frame that leaves the stack and panics fails its actor, although its drop panics too.
  run leavingFrameUnwindsAndRestartsTest = begins(LeavingFrameUnwinds)
    .then(failDelivery)
    .expect(state.seen.phase == contract::DeliveryFailed and state.seen.framesDropped == 1 and invariant)
    .then(restartActor)
    .expect(state.seen.phase == contract::Restarted and state.seen.framesDropped == 3 and state.seen.frameErrors == 2 and invariant)

  // fraktor-added: a frame that leaves the stack and returns fails its actor with the panic of its drop.
  run leavingFrameReturnsAndRestartsTest = begins(LeavingFrameReturns)
    .then(failDelivery)
    .expect(state.seen.phase == contract::DeliveryFailed and state.seen.framesDropped == 1 and invariant)
    .then(restartActor)
    .expect(state.seen.phase == contract::Restarted and state.seen.framesDropped == 3 and state.seen.frameErrors == 3 and invariant)

  // fraktor-added: aborted router head drops `Props` before freeing the child name.
  run abortRejectedHeadDropsBeforeNameFreeTest = begins(AbortRejectedHead)
    .then(dropAbortedCell)
    .expect(state.seen.propsDropped and not(state.seen.nameFree) and invariant)
    .then(freeAbortedName)
    .expect(state.seen.nameFree and state.seen.reportedUnregistered and invariant)

  // fraktor-added: a head that its parent has not noted does the same.
  run abortUnnotedHeadDropsBeforeNameFreeTest = begins(AbortUnnotedHead)
    .then(dropAbortedCell)
    .expect(state.seen.propsDropped and not(state.seen.nameFree) and invariant)
    .then(freeAbortedName)
    .expect(state.seen.nameFree and state.seen.reportedUnregistered and invariant)

  // fraktor-added: a panic of the queue does not keep the name.
  run abortUnwindingHeadFreesTheNameTest = begins(AbortUnwindingHead)
    .then(dropAbortedCell)
    .then(freeAbortedName)
    .expect(state.seen.phase == contract::Unwound and state.seen.nameFree and invariant)

  // fraktor-added: aborted unstarted child drops `Props` before freeing the child name.
  run abortUnstartedChildDropsBeforeNameFreeTest = begins(AbortUnstartedChild)
    .then(dropAbortedCell)
    .then(freeAbortedName)
    .expect(state.seen.nameFree and state.seen.propsDropped and not(state.seen.reportedUnregistered) and invariant)

  // fraktor-added: negative control witness for `mutantValueGoesAfterTheParent`.
  run mutantValueGoesAfterTheParentTest = begins(StopClean)
    .then(runPostStop)
    .then(mutantValueGoesAfterTheParent)
    .expect(not(contract::valuesGoneBeforeParent(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantCleanupDropsTwice`.
  run mutantCleanupDropsTwiceTest = begins(StopDropPanicsCatcherless)
    .then(runPostStop)
    .then(clearForTermination)
    .then(mutantCleanupDropsTwice)
    .expect(not(contract::noDoubleDrop(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindTellsTheParentFirst`.
  run mutantUnwindTellsTheParentFirstTest = begins(StopPostStopPanicsCatcherless)
    .then(runPostStop)
    .then(mutantUnwindTellsTheParentFirst)
    .expect(not(contract::valuesGoneBeforeParent(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantPanicOfTheValueStopsTheEnd`.
  run mutantPanicOfTheValueStopsTheEndTest = begins(StopDropPanicsCatching)
    .then(runPostStop)
    .then(mutantPanicOfTheValueStopsTheEnd)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantAbortedHeadFreesNameBeforeDrop`.
  run mutantAbortedHeadFreesNameBeforeDropTest = begins(AbortRejectedHead)
    .then(mutantAbortedHeadFreesNameBeforeDrop)
    .expect(not(contract::propsGoneBeforeNameFree(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnnotedHeadFreesNameBeforeDrop`.
  run mutantUnnotedHeadFreesNameBeforeDropTest = begins(AbortUnnotedHead)
    .then(mutantUnnotedHeadFreesNameBeforeDrop)
    .expect(not(contract::propsGoneBeforeNameFree(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantParentIsToldBeforeTheNameIsFree`.
  run mutantParentIsToldBeforeTheNameIsFreeTest = begins(AbortUnnotedHead)
    .then(dropAbortedCell)
    .then(mutantParentIsToldBeforeTheNameIsFree)
    .expect(not(refusedHeadIsReported) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindingAbortKeepsTheName`.
  run mutantUnwindingAbortKeepsTheNameTest = begins(AbortUnwindingHead)
    .then(dropAbortedCell)
    .then(mutantUnwindingAbortKeepsTheName)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantSecondFrameStopsTheEnd`.
  run mutantSecondFrameStopsTheEndTest = begins(StopFramesPanicCatching)
    .then(runPostStop)
    .then(mutantSecondFrameStopsTheEnd)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(everyFrameGoes) and not(invariant))

  // fraktor-added: negative control witness for `mutantOneErrorForEachStack`.
  run mutantOneErrorForEachStackTest = begins(StopFramesPanicCatching)
    .then(runPostStop)
    .then(mutantOneErrorForEachStack)
    .then(notifyParent)
    .expect(not(everyCaughtFrameIsReported) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindKeepsFrames`.
  run mutantUnwindKeepsFramesTest = begins(StopFramesPanicCatcherless)
    .then(runPostStop)
    .then(mutantUnwindKeepsFrames)
    .then(notifyParent)
    .expect(not(everyFrameGoes) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindingPostStopAborts`.
  run mutantUnwindingPostStopAbortsTest = begins(StopPostStopAndFramesPanicCatcherless)
    .then(runPostStop)
    .then(mutantUnwindingPostStopAborts)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(everyFrameGoes) and not(invariant))

  // fraktor-added: negative control witness for `mutantOldFramesStopTheRestart`.
  run mutantOldFramesStopTheRestartTest = begins(RestartFramesPanic)
    .then(mutantOldFramesStopTheRestart)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(everyCaughtFrameIsReported) and not(invariant))

  // fraktor-added: negative control witness for `mutantLeavingFrameAbortsTheUnwind`.
  run mutantLeavingFrameAbortsTheUnwindTest = begins(LeavingFrameUnwinds)
    .then(mutantLeavingFrameAbortsTheUnwind)
    .expect(not(contract::completedReleasesParent(state.seen)) and not(everyFrameGoes) and not(invariant))

  // fraktor-added: negative control witness for `mutantReturnedFramePanicStaysInside`.
  run mutantReturnedFramePanicStaysInsideTest = begins(LeavingFrameReturns)
    .then(mutantReturnedFramePanicStaysInside)
    .expect(not(leavingFrameFailsItsActor) and not(invariant))

  // fraktor-added: negative control witness for `mutantOldStackOutlivesTheWait`.
  run mutantOldStackOutlivesTheWaitTest = begins(RestartWaitsForChild)
    .then(mutantOldStackOutlivesTheWait)
    .expect(not(contract::oldStackGoesFirst(state.seen)) and not(eachOldFrameGoesFirst) and not(invariant))

  // fraktor-added: negative control witness for `mutantOldStackOutlivesPostRestart`.
  run mutantOldStackOutlivesPostRestartTest = begins(FailedRestartFramesPanic)
    .then(mutantOldStackOutlivesPostRestart)
    .expect(not(contract::oldStackGoesFirst(state.seen)) and not(eachOldFrameGoesFirst) and not(invariant))

  // fraktor-added: negative control witness for `mutantFailedStartKeepsItsStack`.
  run mutantFailedStartKeepsItsStackTest = begins(FailedStartFramesPanic)
    .then(mutantFailedStartKeepsItsStack)
    .expect(not(contract::failedStartKeepsNoStack(state.seen)) and not(eachOldFrameGoesFirst) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindSkipsTheRestart`.
  run mutantUnwindSkipsTheRestartTest = begins(RestartFramesPanicCatcherless)
    .then(mutantUnwindSkipsTheRestart)
    .expect(not(contract::panicLeavesLast(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantUnwindSkipsTheSupervisor`.
  run mutantUnwindSkipsTheSupervisorTest = begins(FailedStartFramesPanicCatcherless)
    .then(mutantUnwindSkipsTheSupervisor)
    .expect(not(contract::panicLeavesLast(state.seen)) and not(invariant))

  // fraktor-added: negative control witness for `mutantSecondPanicEscapes`.
  run mutantSecondPanicEscapesTest = begins(FailedRestartFramesPanicCatcherless)
    .then(runPostRestart)
    .then(mutantSecondPanicEscapes)
    .expect(not(firstPanicEscapes) and not(invariant))
}
