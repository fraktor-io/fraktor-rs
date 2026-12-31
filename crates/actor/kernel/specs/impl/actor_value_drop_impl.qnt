// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How `SharedTables::run_post_stop`, `FinishTerminateCleanup::drop`,
// `abort_rejected_router_head`, and `abort_unstarted_child` drop all five
// user-holding fields of an actor (`behavior`, `stack`, `local.props`,
// `local.stash`, `failed_message`) before closing the mailbox or notifying
// the parent or freeing the child name (#2480, approved 2026-12-31).
//
// A router head whose start is refused leaves in one of three ways. The executor refuses its
// first run once the parent has noted it (`AbortRejectedHead`), a routee is refused before that,
// so that only the name is reserved (`AbortUnnotedHead`), or its queue panics while the abort
// closes the mailbox (`AbortUnwindingHead`). The parent takes `Supervise` behind the free name and
// reports a child that it does not know.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-745, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-352, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:95-104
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
    Set(StopClean, StopDropPanicsCatching, StopDropPanicsCatcherless, StopPostStopPanicsCatcherless).contains(scenario)

  // fraktor-added: whether `scenario` aborts an unstarted actor before `Create`.
  pure def isUnstartedAbort(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead, AbortUnstartedChild).contains(scenario)

  // fraktor-added: whether `scenario` refuses the start of a router head, whose parent goes on.
  pure def isRefusedHead(scenario: Scenario): bool =
    Set(AbortRejectedHead, AbortUnnotedHead, AbortUnwindingHead).contains(scenario)

  // fraktor-added: the abort frees the child name behind the cell, and unwinds then if the queue has panicked.
  pure def nameFreed(s: State): contract::Contract =
    contract::abortedNameFreed(s.seen, s.scenario == AbortUnwindingHead)

  // fraktor-added: start of a named witness run.
  action begins(scenario: Scenario): bool = state' = initial(scenario)

  // fraktor-added: non-deterministic start across all eight scenarios.
  action init: bool = {
    nondet scenario = oneOf(Set(
      StopClean,
      StopDropPanicsCatching,
      StopDropPanicsCatcherless,
      StopPostStopPanicsCatcherless,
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

  // fraktor-added: `clear_cell_for_termination` / `FinishTerminateCleanup` drops all five fields before notifying the parent.
  action clearForTermination: bool = all {
    isStartedStop(state.scenario),
    state.seen.phase == contract::PostStopDone,
    state' = {
      ...state,
      seen: contract::valuesDropped(state.seen, state.scenario == StopDropPanicsCatching),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:263-267
  action notifyParent: bool = all {
    isStartedStop(state.scenario),
    state.seen.phase == contract::ValuesCleared,
    state' = {
      ...state,
      seen: contract::parentTold(
        state.seen,
        Set(StopDropPanicsCatcherless, StopPostStopPanicsCatcherless).contains(state.scenario),
      ),
    },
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
    Set(contract::ParentNotified, contract::Unwound).contains(state.seen.phase),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    runPostStop,
    clearForTermination,
    notifyParent,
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

  // fraktor-added: catching-host destructor panics publish an error event once cleared.
  val catchingPanicPublishesError: bool =
    (state.scenario == StopDropPanicsCatching and state.seen.phase == contract::ParentNotified)
      implies state.seen.errorPublished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-727
  val refusedHeadIsReported: bool =
    (isRefusedHead(state.scenario) and state.seen.nameFree) implies state.seen.reportedUnregistered

  // fraktor-added: contract invariants plus error-publication guarantee.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    catchingPanicPublishesError,
    refusedHeadIsReported,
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
}
