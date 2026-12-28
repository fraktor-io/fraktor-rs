// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// An aggregate that keeps one durable state, as its commands, its signal handler, its store and
// the event stream see it.
//
// The model settles after each step: what one input starts has ended, except a store call, which waits
// for the next step. A digit in `waiting` or `handled` is the number of a command, oldest first.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103-179, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-89, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:56-211, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:99-387, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-105
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:99-192, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:109-133
// Differences: see docs/pekko-differences/948-durable-state-signal-initial-state.yaml.
// CAUTION (2026-12-27, #948): While the state is being loaded, Pekko gives a signal handler null
// (Recovering.scala:60). A Rust state is never null, so the handler gets the initial state, as it does
// in Pekko before the load starts and when the load fails. `visible` holds it as 0.
module state_sourced_effector_contract {
  // fraktor-added: bound of the commands that arrive in one run, one more than the stash holds.
  pure val MAX_COMMANDS = 3

  // fraktor-added: bound of the revisions in one run.
  pure val MAX_REVISION = 3

  // fraktor-added: bound of the recoveries that succeed in one run.
  pure val MAX_RECOVERIES = 2

  // fraktor-added: what another writer stores at revision r is r plus this.
  pure val FOREIGN = 10

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:124-179
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:49-57
  type Phase = WaitingPermit | Loading | Handling | Writing | Stopped

  // fraktor-added: one record. `visible` is the state that user code saw last, `stored` and `revision`
  // are what the store holds, and `proposed` is the revision that the open write names.
  type State = {
    phase: Phase,
    visible: int,
    stored: int,
    revision: int,
    proposed: int,
    written: int,
    sent: int,
    waiting: int,
    handled: int,
    dropped: Set[int],
    refused: Set[int],
    completed: int,
    failed: int,
    confirmed: int,
    foreign: int,
    stopping: bool,
  }

  // fraktor-added: the input that a replay gives to the actor or to its store.
  type Action = Init | Arrive | Grant | Load | FailLoad | TimeOut | Persist | Delete | Commit | Conflict | FailWrite | Poison | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-51
  pure val initial: State = {
    phase: WaitingPermit, visible: 0, stored: 0, revision: 0, proposed: 0, written: 0, sent: 0, waiting: 0,
    handled: 0, dropped: Set(), refused: Set(), completed: 0, failed: 0, confirmed: 0, foreign: 0, stopping: false,
  }

  // fraktor-added: joins two rows of command numbers, of which the second has at most two.
  pure def joined(row: int, later: int): int =
    if (later == 0) row else if (later < 10) row * 10 + later else row * 100 + later

  // fraktor-added: the commands that nobody dropped or refused, in the order of arrival.
  pure def kept(sent: int, lost: Set[int]): int = {
    val one = if (sent >= 1 and not(lost.contains(1))) 1 else 0
    val two = if (sent >= 2 and not(lost.contains(2))) one * 10 + 2 else one
    if (sent >= 3 and not(lost.contains(3))) two * 10 + 3 else two
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:310-317
  pure def admit(s: State): State = {
    val command = s.sent + 1
    val after = { ...s, sent: command }
    if (s.phase == Handling) { ...after, handled: joined(s.handled, command) }
    else if (s.stopping) { ...after, refused: s.refused.union(Set(command)) }
    else if (s.waiting < 10) { ...after, waiting: joined(s.waiting, command) }
    else { ...after, dropped: s.dropped.union(Set(command)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:372-387
  pure def drain(s: State): State = {
    ...s, phase: if (s.stopping) Stopped else Handling, handled: joined(s.handled, s.waiting), waiting: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:124-179
  pure def restart(s: State): State = { ...s, phase: Loading, proposed: 0, written: 0, stopping: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-149
  pure def recoveryFailed(s: State): State = { ...restart(s), failed: s.failed + 1 }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-51
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  action arrive: bool = all {
    state.phase != Stopped,
    state.sent < MAX_COMMANDS,
    take(Arrive, admit(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:56-57
  action grant: bool = all { state.phase == WaitingPermit, take(Grant, { ...state, phase: Loading }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:155-205
  action load: bool = all {
    state.phase == Loading,
    take(Load, drain({ ...state, visible: state.stored, completed: state.completed + 1 })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:207-209
  action failLoad: bool = all { state.phase == Loading, state.failed == 0, take(FailLoad, recoveryFailed(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:145-148
  action timeOut: bool = all { state.phase == Loading, state.failed == 0, take(TimeOut, recoveryFailed(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:204-216
  action persist: bool = all {
    state.phase == Handling,
    state.revision < MAX_REVISION,
    take(Persist, { ...state, phase: Writing, proposed: state.revision + 1, written: state.revision + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:218-226
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateStoreInteractions.scala:69-85
  action delete: bool = all {
    state.phase == Handling,
    0 < state.revision,
    state.revision < MAX_REVISION,
    take(Delete, { ...state, phase: Writing, proposed: 1 + state.revision, written: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:319-351
  action commit: bool = all {
    state.phase == Writing,
    take(Commit, drain({
      ...state, visible: state.written, stored: state.written, revision: state.proposed,
      confirmed: state.confirmed + 1, proposed: 0, written: 0,
    })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  // fraktor-added: another writer took the revision that the open write names.
  action conflict: bool = all {
    state.phase == Writing,
    state.foreign == 0,
    state.completed < MAX_RECOVERIES,
    take(Conflict, {
      ...restart(state), stored: FOREIGN + state.proposed, revision: state.proposed, foreign: 1,
      waiting: state.waiting,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  action failWrite: bool = all {
    state.phase == Writing,
    state.completed < MAX_RECOVERIES,
    take(FailWrite, restart(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:69-71
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:104-108
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:125-128
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-363
  action poison: bool = all {
    state.phase != Stopped,
    not(state.stopping),
    take(Poison, if (state.phase == Handling) { ...state, phase: Stopped } else { ...state, stopping: true }),
  }

  // fraktor-added: a stopped actor stays as it is.
  action rest: bool = all { state.phase == Stopped, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    arrive, grant, load, failLoad, timeOut, persist, delete, commit, conflict, failWrite, poison, rest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:204-226
  // fraktor-added: each revision in the store has one confirmed write, of this aggregate or another.
  val revisionMonotonicOnCommittedWrite: bool = and {
    state.revision == state.confirmed + state.foreign,
    state.proposed == (if (state.phase == Writing) state.revision + 1 else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:288-294
  val visibleStateUnchangedUntilCommit: bool =
    state.phase.in(Set(Handling, Writing, Stopped)) implies state.visible == state.stored

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  val stashPreservedAcrossBackoffRestart: bool =
    joined(state.handled, state.waiting) == kept(state.sent, state.dropped.union(state.refused))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:151-153
  val noCommandExecutedBeforeRecoveryCompleted: bool =
    state.completed == 0 implies (state.handled == 0 and state.confirmed == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:379-382
  val stoppedAfterWaitingCommands: bool = state.phase == Stopped implies state.waiting == 0

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    revisionMonotonicOnCommittedWrite,
    visibleStateUnchangedUntilCommit,
    stashPreservedAcrossBackoffRestart,
    noCommandExecutedBeforeRecoveryCompleted,
    stoppedAfterWaitingCommands,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:99-122
  run writeTest = init.then(grant).then(load).then(arrive).then(persist).then(arrive).then(commit)
    .then(delete).then(arrive).then(commit).then(persist).then(commit).then(poison)
    .expect(state.revision == 3 and state.handled == 123 and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:109-133
  run overflowTest = init.then(arrive).then(grant).then(arrive).then(arrive).then(load)
    .expect(state.handled == 12 and state.dropped == Set(3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  run conflictTest = init.then(grant).then(load).then(persist).then(arrive).then(arrive).then(conflict).then(load)
    .then(persist).then(commit).expect(state.revision == 2 and state.handled == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  run failedWriteTest = init.then(grant).then(load).then(persist).then(commit).then(delete).then(arrive)
    .then(failWrite).then(arrive).then(load).then(delete).then(commit)
    .expect(state.visible == 0 and state.revision == 2 and state.handled == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-149
  run failedLoadTest = init.then(arrive).then(grant).then(failLoad).then(arrive).then(load)
    .expect(state.failed == 1 and state.handled == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:145-148
  run timeOutTest = init.then(arrive).then(grant).then(timeOut).then(arrive).then(load)
    .expect(state.failed == 1 and state.handled == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:190-191
  run poisonRecoveryTest = init.then(arrive).then(poison).then(arrive).then(grant).then(arrive).then(load)
    .expect(state.phase == Stopped and state.handled == 1 and state.refused == Set(2, 3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-363
  run poisonWriteTest = init.then(grant).then(load).then(persist).then(arrive).then(poison).then(arrive).then(commit)
    .expect(state.phase == Stopped and state.handled == 1 and state.confirmed == 1 and invariant)

  // fraktor-added: the restarted behavior starts without the poison pill of the one that failed.
  run poisonRestartTest = init.then(grant).then(load).then(persist).then(poison).then(arrive).then(failWrite)
    .then(arrive).then(load).expect(state.phase == Handling and state.handled == 2 and invariant)
}
