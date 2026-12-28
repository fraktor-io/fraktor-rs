// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// An aggregate that keeps one durable state, as its commands, its signal handler, its store and
// the event stream see it.
//
// The model settles after each step: what one input starts has ended, except a store call, which waits
// for the next step. A digit in `waiting`, `handled`, `questions`, `dropped` or `refused` is the number of
// an input, oldest first, and 0 is an empty row. An input is a command or a question of the test kit,
// which the aggregate answers by itself.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103-179, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-89, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:56-211, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:99-387, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-105
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:99-192, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:109-133
// Differences: see docs/pekko-differences/948-durable-state-signal-initial-state.yaml.
// CAUTION (2026-12-27, #948): While the state is being loaded, Pekko gives a signal handler null
// (Recovering.scala:60). A Rust state is never null, so the handler gets the initial state, as it does
// in Pekko before the load starts and when the load fails. `visible` holds it as 0.
module state_sourced_effector_contract {
  // fraktor-added: bound of the inputs that arrive in one run, one more than the stash holds.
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
  // are what the store holds, and `proposed` is the revision that the open write names. `questions` has
  // the numbers of the inputs that are questions, and `before` is what waited before the last step.
  type State = {
    phase: Phase,
    visible: int,
    stored: int,
    revision: int,
    proposed: int,
    written: int,
    sent: int,
    questions: int,
    waiting: int,
    before: int,
    handled: int,
    dropped: int,
    refused: int,
    completed: int,
    failed: int,
    confirmed: int,
    foreign: int,
    stopping: bool,
  }

  // fraktor-added: the input that a replay gives to the actor or to its store.
  type Action =
    Init | Arrive | Ask | Grant | Load | FailLoad | TimeOut | Persist | Delete | Commit | Conflict | FailWrite | Poison | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-51
  pure val initial: State = {
    phase: WaitingPermit, visible: 0, stored: 0, revision: 0, proposed: 0, written: 0, sent: 0, questions: 0,
    waiting: 0, before: 0, handled: 0, dropped: 0, refused: 0, completed: 0, failed: 0, confirmed: 0, foreign: 0,
    stopping: false,
  }

  // fraktor-added: joins two rows of input numbers, of which the second has at most two.
  pure def joined(row: int, later: int): int =
    if (later == 0) row else if (later < 10) row * 10 + later else row * 100 + later

  // fraktor-added: whether a row of at most three input numbers contains `d`.
  pure def hasDigit(row: int, d: int): bool =
    row % 10 == d or (row / 10) % 10 == d or row / 100 == d

  // fraktor-added: whether input `d` is a question. 0 is no input.
  pure def isQuestion(questions: int, d: int): bool = d > 0 and hasDigit(questions, d)

  // fraktor-added: the inputs that nobody dropped or refused, in the order of arrival.
  pure def kept(sent: int, dropped: int, refused: int): int = {
    val one = if (sent >= 1 and not(hasDigit(dropped, 1)) and not(hasDigit(refused, 1))) 1 else 0
    val two = if (sent >= 2 and not(hasDigit(dropped, 2)) and not(hasDigit(refused, 2))) one * 10 + 2 else one
    if (sent >= 3 and not(hasDigit(dropped, 3)) and not(hasDigit(refused, 3))) two * 10 + 3 else two
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:379-382
  // fraktor-added: what waits here is handled to its end.
  pure def emptied(s: State): State = {
    ...s, phase: if (s.stopping) Stopped else Handling, handled: joined(s.handled, s.waiting), waiting: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-90
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:174-181
  // fraktor-added: a command takes the next input out of the stash after it. A question does not, and
  // it does not stop the actor.
  pure def drain(s: State): State = {
    val first = if (s.waiting < 10) s.waiting else s.waiting / 10
    val second = if (s.waiting < 10) 0 else s.waiting % 10
    if (isQuestion(s.questions, first)) { ...s, phase: Handling, handled: joined(s.handled, first), waiting: second }
    else if (isQuestion(s.questions, second)) { ...s, phase: Handling, handled: joined(s.handled, s.waiting), waiting: 0 }
    else emptied(s)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  pure def stash(s: State, input: int): State =
    if (s.waiting < 10) { ...s, waiting: joined(s.waiting, input) }
    else { ...s, dropped: joined(s.dropped, input) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:94-100
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:109-115
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:310-319
  pure def admit(s: State): State = {
    val command = s.sent + 1
    val after = { ...s, sent: command }
    if (s.phase == Handling) drain({ ...after, handled: joined(s.handled, command) })
    else if (s.stopping) { ...after, refused: joined(s.refused, command) }
    else stash(after, command)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  // fraktor-added: only an actor without a permit treats a question as a command.
  pure def admitQuestion(s: State): State = {
    val question = s.sent + 1
    val asked = { ...s, sent: question, questions: joined(s.questions, question) }
    if (s.phase == Handling) { ...asked, handled: joined(s.handled, question) }
    else if (s.stopping and s.phase == WaitingPermit) { ...asked, refused: joined(s.refused, question) }
    else stash(asked, question)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:124-179
  pure def restart(s: State): State = { ...s, phase: Loading, proposed: 0, written: 0, stopping: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-149
  pure def recoveryFailed(s: State): State = { ...restart(s), failed: s.failed + 1 }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = { ...s, before: state.waiting }, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:49-51
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  action arrive: bool = all {
    state.phase != Stopped,
    state.sent < MAX_COMMANDS,
    take(Arrive, admit(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:43-69
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  action ask: bool = all {
    state.phase != Stopped,
    state.sent < MAX_COMMANDS,
    take(Ask, admitQuestion(state)),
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
    take(Poison,
      if (state.phase == Handling and state.waiting == 0) { ...state, phase: Stopped }
      else { ...state, stopping: true }),
  }

  // fraktor-added: a stopped actor stays as it is.
  action rest: bool = all { state.phase == Stopped, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    arrive, ask, grant, load, failLoad, timeOut, persist, delete, commit, conflict, failWrite, poison, rest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:204-226
  // fraktor-added: each revision in the store has one confirmed write, of this aggregate or another.
  val revisionMonotonicOnCommittedWrite: bool = and {
    state.revision == state.confirmed + state.foreign,
    state.proposed == (if (state.phase == Writing) state.revision + 1 else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:288-294
  val visibleStateUnchangedUntilCommit: bool =
    (state.phase == Handling or state.phase == Writing or state.phase == Stopped) implies state.visible == state.stored

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // fraktor-added: a command overtakes what a question left in the stash, so only commands keep the order.
  val stashPreservedAcrossBackoffRestart: bool = {
    val expected1 = state.sent >= 1 and not(hasDigit(state.dropped, 1)) and not(hasDigit(state.refused, 1))
    val expected2 = state.sent >= 2 and not(hasDigit(state.dropped, 2)) and not(hasDigit(state.refused, 2))
    val expected3 = state.sent >= 3 and not(hasDigit(state.dropped, 3)) and not(hasDigit(state.refused, 3))
    and {
      state.questions == 0 implies joined(state.handled, state.waiting) == kept(state.sent, state.dropped, state.refused),
      expected1 == (hasDigit(state.handled, 1) or hasDigit(state.waiting, 1)),
      expected2 == (hasDigit(state.handled, 2) or hasDigit(state.waiting, 2)),
      expected3 == (hasDigit(state.handled, 3) or hasDigit(state.waiting, 3)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:151-153
  val noCommandExecutedBeforeRecoveryCompleted: bool =
    state.completed == 0 implies (state.handled == 0 and state.confirmed == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:379-382
  val stoppedAfterWaitingCommands: bool = state.phase == Stopped implies state.waiting == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  val aQuestionOutlivesAPoisonPill: bool =
    (lastAction == Ask and state.phase != WaitingPermit) implies not(hasDigit(state.refused, state.sent))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  val aQuestionWithoutAPermitGoesWithThePill: bool =
    (lastAction == Ask and state.phase == WaitingPermit and state.stopping) implies hasDigit(state.refused, state.sent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  val noAnswerBeforeTheStore: bool =
    (lastAction == Ask and state.phase != Handling) implies state.handled % 10 != state.sent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  val theStashHoldsTwo: bool = state.waiting < 100

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  val aQuestionEndsTheUnstashing: bool = {
    val first = if (state.before < 10) state.before else state.before / 10
    val second = if (state.before < 10) 0 else state.before % 10
    (lastAction == Load or lastAction == Commit) implies and {
      isQuestion(state.questions, first) implies (state.phase == Handling and state.waiting == second),
      isQuestion(state.questions, second) implies state.phase == Handling,
    }
  }

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    revisionMonotonicOnCommittedWrite,
    visibleStateUnchangedUntilCommit,
    stashPreservedAcrossBackoffRestart,
    noCommandExecutedBeforeRecoveryCompleted,
    stoppedAfterWaitingCommands,
    aQuestionOutlivesAPoisonPill,
    aQuestionWithoutAPermitGoesWithThePill,
    noAnswerBeforeTheStore,
    theStashHoldsTwo,
    aQuestionEndsTheUnstashing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateRevisionSpec.scala:99-122
  run writeTest = init.then(grant).then(load).then(arrive).then(persist).then(arrive).then(commit)
    .then(delete).then(arrive).then(commit).then(persist).then(commit).then(poison)
    .expect(state.revision == 3 and state.handled == 123 and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:109-133
  run overflowTest = init.then(arrive).then(grant).then(arrive).then(arrive).then(load)
    .expect(state.handled == 12 and state.dropped == 3 and invariant)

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
    .expect(state.phase == Stopped and state.handled == 1 and state.refused == 23 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-363
  run poisonWriteTest = init.then(grant).then(load).then(persist).then(arrive).then(poison).then(arrive).then(commit)
    .expect(state.phase == Stopped and state.handled == 1 and state.confirmed == 1 and invariant)

  // fraktor-added: the restarted behavior starts without the poison pill of the one that failed.
  run poisonRestartTest = init.then(grant).then(load).then(persist).then(poison).then(arrive).then(failWrite)
    .then(arrive).then(load).expect(state.phase == Handling and state.handled == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  run askRecoveryTest = init.then(ask).then(grant).then(arrive).then(ask).then(load).then(poison).then(persist)
    .then(commit).expect(state.handled == 12 and state.dropped == 3 and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  run askWriteTest = init.then(grant).then(load).then(ask).then(persist).then(arrive).then(ask).then(commit)
    .expect(state.handled == 123 and state.visible == 1 and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-361
  run askPoisonedWriteTest = init.then(grant).then(load).then(persist).then(poison).then(arrive).then(ask)
    .then(commit).then(arrive)
    .expect(state.refused == 1 and state.handled == 23 and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:113-115
  run askPoisonedRecoveryTest = init.then(grant).then(poison).then(arrive).then(ask).then(load).then(ask)
    .expect(state.refused == 1 and state.handled == 23 and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  run askPoisonedPermitTest = init.then(ask).then(poison).then(ask).then(grant).then(load)
    .expect(state.refused == 2 and state.handled == 1 and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  run askOverflowTest = init.then(grant).then(load).then(persist).then(poison).then(ask).then(ask).then(ask)
    .then(commit).expect(state.dropped == 3 and state.handled == 1 and state.waiting == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  run askRestartTest = init.then(grant).then(load).then(persist).then(ask).then(arrive).then(failWrite).then(load)
    .then(arrive).expect(state.handled == 132 and state.waiting == 0 and invariant)
}
