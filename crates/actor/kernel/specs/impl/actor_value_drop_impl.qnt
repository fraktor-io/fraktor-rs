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
// `post_stop` pushes. A restart (`finish_recreate`) and a failed start (`create_now`), which the
// supervisor answers with a restart, drop the old stack in the same way.
//
// `RunningRestore` drops a frame that has left the stack while it ran. When the frame panics
// (`LeavingFrameUnwinds`), the panic of its drop stays inside the unwind of the delivery, and nothing
// reports it. When the frame returns (`LeavingFrameReturns`), the panic of its drop is the failure.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:110, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:629-634, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:662-666, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-745, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-352, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-104
// spec: no counterpart.
// Differences: Rust drops all five user-holding fields right after `post_stop` and before mailbox close or parent notification (`docs/pekko-differences/2480-actor-value-drop-before-parent-notification.yaml`, approved 2026-12-31, #2480).
module actor_value_drop_impl {
  import actor_value_drop_rules as contract from "../boundary/actor_value_drop_boundary"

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
    isLeaving(scenario) or Set(RestartFramesPanic, FailedStartFramesPanic).contains(scenario)

  // fraktor-added: whether a panic leaves the run, on a host without a failure catcher.
  pure def isUnwindingStop(scenario: Scenario): bool =
    Set(
      StopDropPanicsCatcherless,
      StopPostStopPanicsCatcherless,
      StopFramesPanicCatcherless,
      StopPostStopAndFramesPanicCatcherless,
    ).contains(scenario)

  // fraktor-added: how many frames panic when they are dropped with their stack.
  pure def panickingFrames(scenario: Scenario): int =
    if (isRestart(scenario)) 2
    else if (
      Set(StopFramesPanicCatching, StopFramesPanicCatcherless, StopPostStopAndFramesPanicCatcherless).contains(scenario)
    ) 4
    else 0

  // fraktor-added: how many frames have panicked in their drop once `scenario` is over, a leaving one with them.
  pure def allPanickingFrames(scenario: Scenario): int =
    panickingFrames(scenario) + (if (isLeaving(scenario)) 1 else 0)

  // fraktor-added: how many of these panics are reported. The failure of the delivery reports the drop of a leaving frame that has returned.
  pure def reportedFrames(scenario: Scenario): int =
    if (isUnwindingStop(scenario)) 0
    else panickingFrames(scenario) + (if (scenario == LeavingFrameReturns) 1 else 0)

  // fraktor-added: whether `scenario` aborts an unstarted actor before `Create`.
  pure def isUnstartedAbort(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead, AbortUnstartedChild).contains(scenario)

  // fraktor-added: whether `scenario` refuses the start of a router head, whose parent goes on.
  pure def isRefusedHead(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead).contains(scenario)

  // fraktor-added: the abort frees the child name behind the cell, and unwinds then if the queue has panicked.
  pure def nameFreed(s: State): contract::Contract =
    contract::abortedNameFreed(s.seen, s.scenario == AbortUnwindingHead)

  // fraktor-added: the five fields have gone, with every frame that panics.
  pure def cleared(s: State): contract::Contract =
    contract::panickingFramesDropped(
      contract::valuesDropped(s.seen, s.scenario == StopDropPanicsCatching),
      panickingFrames(s.scenario),
      not(isUnwindingStop(s.scenario)),
    )

  // fraktor-added: the frame that has left the stack goes with its delivery. The supervisor reports the failure later.
  pure def leavingFrameDropped(s: State): contract::Contract = contract::panickingFramesDropped(s.seen, 1, false)

  // fraktor-added: the supervisor has reported the failure, and the old stack has gone with every frame that panics.
  pure def replaced(s: State): contract::Contract = {
    ...contract::restarted(s.seen, s.scenario != FailedStartFramesPanic),
    framesDropped: s.seen.framesDropped + panickingFrames(s.scenario),
    frameErrors: s.seen.frameErrors + reportedFrames(s.scenario),
  }

  // fraktor-added: whether the end or the restart of the actor has finished.
  pure def isOver(s: State): bool =
    Set(contract::ParentNotified, contract::Unwound, contract::Restarted).contains(s.seen.phase)

  // fraktor-added: start of a named witness run.
  action begins(scenario: Scenario): bool = state' = initial(scenario)

  // fraktor-added: non-deterministic start across all fifteen scenarios.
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
    state' = { ...state, seen: contract::parentTold(state.seen, isUnwindingStop(state.scenario)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245
  action failDelivery: bool = all {
    isLeaving(state.scenario),
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: contract::deliveryFailed(leavingFrameDropped(state)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  action restartActor: bool = all {
    isRestart(state.scenario),
    state.seen.phase == (if (isLeaving(state.scenario)) contract::DeliveryFailed else contract::Ready),
    state' = { ...state, seen: replaced(state) },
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
    dropAbortedCell,
    freeAbortedName,
    rest,
  }

  // fraktor-added: negative control — notifies parent before dropping actor values on a normal stop.
  action mutantValueGoesAfterTheParent: bool = all {
    state.scenario == StopClean,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::parentTold(state.seen, false) },
  }

  // fraktor-added: negative control — unwind cleanup drops the actor value a second time.
  action mutantCleanupDropsTwice: bool = all {
    state.scenario == StopDropPanicsCatcherless,
    state.seen.phase == contract::ValuesCleared,
    state' = { ...state, seen: contract::parentTold(contract::doubleDropped(state.seen), true) },
  }

  // fraktor-added: negative control — catcherless `post_stop` unwind notifies parent before clearing values.
  action mutantUnwindTellsTheParentFirst: bool = all {
    state.scenario == StopPostStopPanicsCatcherless,
    state.seen.phase == contract::PostStopDone,
    state' = { ...state, seen: contract::parentTold(state.seen, true) },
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
    state' = { ...state, seen: contract::unwoundWithTheName(state.seen) },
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
    state' = { ...state, seen: contract::unwoundWithTheName(leavingFrameDropped(state)) },
  }

  // fraktor-added: negative control — the drop of a leaving frame that has returned panics, and nobody hears of it.
  action mutantReturnedFramePanicStaysInside: bool = all {
    state.scenario == LeavingFrameReturns,
    state.seen.phase == contract::Ready,
    state' = { ...state, seen: leavingFrameDropped(state) },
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

  // fraktor-added: contract invariants plus error-publication guarantee.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    catchingPanicPublishesError,
    refusedHeadIsReported,
    everyFrameGoes,
    everyCaughtFrameIsReported,
    leavingFrameFailsItsActor,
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
    .then(restartActor)
    .expect(state.seen.phase == contract::Restarted and not(state.seen.failedDropped) and invariant)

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
}
