// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What happens to the commands of an event sourced behavior around the backoff of `onPersistFailure`.
// They wait, and the next incarnation handles them in the order in which they were sent.
//
// Two stashes hold them. The one of the behavior has the commands that came during a recovery or a write,
// and outlives the restart. The one of the supervisor has those that came during the backoff, and hands
// them to the next incarnation, which is recovering and puts them behind the others.
//
// Each command stores one event. Both stashes have room for every command.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-297, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:357-423, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-253, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-335, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:859-867, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:43-90
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:207-243, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:888-915
// Differences: none.
module event_sourced_behavior_backoff_commands_contract {
  // fraktor-added: bound of the commands in one run.
  pure val MAX_COMMANDS = 4

  // fraktor-added: bound of the restarts in one run.
  pure val MAX_RESTARTS = 2

  // fraktor-added: what the actor does, as far as its journal and its signal handler can tell.
  type Phase = Recovering | Running | Writing | BackingOff

  // `waiting` is the internal stash of the behavior, and `deferred` the stash of its supervisor.
  // fraktor-added: one record. A command is the number of its `send`, and so is its event.
  type State = {
    phase: Phase,
    waiting: List[int],
    deferred: List[int],
    handled: List[int],
    stored: List[int],
    sent: int,
    restarted: int,
  }

  // fraktor-added: the input that a replay gives to the actor.
  type Action = Init | Send | Recover | FailRecovery | Confirm | FailWrite | Elapse

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-251
  pure val initial: State =
    { phase: Recovering, waiting: [], deferred: [], handled: [], stored: [], sent: 0, restarted: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-90
  pure def unstashedOne(s: State): State =
    if (s.waiting == []) { ...s, phase: Running }
    else { ...s, phase: Writing, waiting: s.waiting.tail(), handled: s.handled.append(s.waiting.head()) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:282-297
  pure def received(s: State, command: int): State =
    match s.phase {
      | BackingOff => { ...s, deferred: s.deferred.append(command) }
      | Running => { ...s, phase: Writing, handled: s.handled.append(command) }
      | Recovering => { ...s, waiting: s.waiting.append(command) }
      | Writing => { ...s, waiting: s.waiting.append(command) }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:381-387
  pure def backedOff(s: State): State = { ...s, phase: BackingOff, restarted: s.restarted + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-416
  pure def restartCompleted(s: State): State =
    { ...s, phase: Recovering, waiting: s.waiting.concat(s.deferred), deferred: [] }

  // fraktor-added: sets the label and the state of the next step.
  action take(a: Action, s: State): bool = all { lastAction' = a, state' = s }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-251
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:226-235
  action send: bool = all {
    state.sent < MAX_COMMANDS,
    take(Send, received({ ...state, sent: state.sent + 1 }, state.sent + 1)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-335
  action recover: bool = all { state.phase == Recovering, take(Recover, unstashedOne(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  action failRecovery: bool = all {
    state.phase == Recovering,
    state.restarted < MAX_RESTARTS,
    take(FailRecovery, backedOff(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-846
  action confirm: bool = all {
    state.phase == Writing,
    take(Confirm, unstashedOne({ ...state, stored: state.stored.append(state.handled[state.handled.length() - 1]) })),
  }

  // The event of the failed write is gone. Nobody handles its command again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:859-867
  action failWrite: bool = all {
    state.phase == Writing,
    state.restarted < MAX_RESTARTS,
    take(FailWrite, backedOff(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:228-239
  action elapse: bool = all { state.phase == BackingOff, take(Elapse, restartCompleted(state)) }

  // fraktor-added: every input that the phase allows.
  action step: bool = any { send, recover, failRecovery, confirm, failWrite, elapse }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:253
  val failureBacksOff: bool = (lastAction == FailRecovery or lastAction == FailWrite) implies state.phase == BackingOff

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  val nothingIsLost: bool =
    state.handled.length() + state.waiting.length() + state.deferred.length() == state.sent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  val handledInOrder: bool = state.handled.indices().forall(i => state.handled[i] == i + 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:407-416
  val onlyTheBackoffDefers: bool = state.deferred != [] implies state.phase == BackingOff

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-90
  val runningLeavesNothingWaiting: bool = state.phase == Running implies state.waiting == []

  // fraktor-added: the joint safety property.
  val invariant: bool = and {
    failureBacksOff,
    nothingIsLost,
    handledInOrder,
    onlyTheBackoffDefers,
    runningLeavesNothingWaiting,
  }

  // fraktor-added: one command waits before the recovery fails, and two come during the backoff.
  run failedRecoveryTest = init.then(send).then(failRecovery)
    .then(send).then(send).expect(invariant and state.phase == BackingOff and state.handled == [])
    .then(elapse).then(recover).then(confirm).then(confirm).then(confirm)
    .expect(invariant and state.phase == Running and state.stored == [1, 2, 3])

  // fraktor-added: one command waits before the write of another fails, and two come during the backoff.
  run failedWriteTest = init.then(recover).then(send).then(send).then(failWrite)
    .then(send).then(send).expect(invariant and state.phase == BackingOff and state.handled == [1])
    .then(elapse).then(recover).then(confirm).then(confirm).then(confirm)
    .expect(invariant and state.phase == Running and state.handled == [1, 2, 3, 4] and state.stored == [2, 3, 4])

  // fraktor-added: commands come during both backoffs and during the recovery between them.
  run secondBackoffTest = init.then(failRecovery).then(send).then(elapse).then(send).then(failRecovery)
    .then(send).expect(invariant and state.phase == BackingOff and state.restarted == 2)
    .then(elapse).then(send).then(recover).then(confirm).then(confirm).then(confirm).then(confirm)
    .expect(invariant and state.phase == Running and state.stored == [1, 2, 3, 4])

  // fraktor-added: nobody handles the command that comes during the backoff of a failed recovery.
  run backoffHandlesNothingTest = init.then(send).then(failRecovery).then(send)
    .expect(invariant and state.phase == BackingOff and state.handled == [])

  // fraktor-added: the only command comes during the backoff of a failed recovery.
  run onlyDuringTheBackoffTest = init.then(failRecovery).then(send).then(elapse).then(recover)
    .expect(invariant and state.phase == Writing and state.handled == [1])

  // fraktor-added: the only waiting command came before the write failed.
  run onlyBeforeTheBackoffTest = init.then(recover).then(send).then(send).then(failWrite).then(elapse).then(recover)
    .expect(invariant and state.phase == Writing and state.handled == [1, 2])
}
