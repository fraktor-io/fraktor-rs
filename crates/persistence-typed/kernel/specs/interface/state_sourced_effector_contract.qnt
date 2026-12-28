// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// An aggregate that keeps one durable state, as its commands, its signal handler, its store and
// the event stream see it.
//
// The model settles after each step: what one input starts has ended, except a store call, which waits
// for the next step. The inputs have the numbers 1 to 3 in the order of arrival, and 0 is an empty slot. An
// input is a command or a question of the test kit, which the aggregate answers by itself.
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
  // are what the store holds, and `proposed` is the revision that the open write names. `q1` tells
  // whether input 1 is a question, `d1` whether it was dropped and `r1` whether it was refused. `w1` and
  // `w2` are the slots of the stash, oldest first, and `b1` and `b2` are what they held before the last
  // step. `h1` to `h3` are the handled inputs, oldest first.
  type State = {
    phase: Phase,
    visible: int,
    stored: int,
    revision: int,
    proposed: int,
    written: int,
    sent: int,
    q1: bool,
    q2: bool,
    q3: bool,
    w1: int,
    w2: int,
    b1: int,
    b2: int,
    h1: int,
    h2: int,
    h3: int,
    d1: bool,
    d2: bool,
    d3: bool,
    r1: bool,
    r2: bool,
    r3: bool,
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
    phase: WaitingPermit, visible: 0, stored: 0, revision: 0, proposed: 0, written: 0, sent: 0,
    q1: false, q2: false, q3: false, w1: 0, w2: 0, b1: 0, b2: 0, h1: 0, h2: 0, h3: 0,
    d1: false, d2: false, d3: false, r1: false, r2: false, r3: false,
    completed: 0, failed: 0, confirmed: 0, foreign: 0, stopping: false,
  }

  // fraktor-added: whether input `k` is a question. An empty slot is none.
  pure def isQuestion(s: State, k: int): bool = (k == 1 and s.q1) or (k == 2 and s.q2) or (k == 3 and s.q3)

  // fraktor-added: whether input `k` was refused.
  pure def isRefused(s: State, k: int): bool = (k == 1 and s.r1) or (k == 2 and s.r2) or (k == 3 and s.r3)

  // fraktor-added: notes that input `k` is a question.
  pure def markQuestion(s: State, k: int): State =
    if (k == 1) { ...s, q1: true } else if (k == 2) { ...s, q2: true } else { ...s, q3: true }

  // fraktor-added: notes that the full stash dropped input `k`.
  pure def markDropped(s: State, k: int): State =
    if (k == 1) { ...s, d1: true } else if (k == 2) { ...s, d2: true } else { ...s, d3: true }

  // fraktor-added: notes that input `k` was refused.
  pure def markRefused(s: State, k: int): State =
    if (k == 1) { ...s, r1: true } else if (k == 2) { ...s, r2: true } else { ...s, r3: true }

  // fraktor-added: handles input `k` after the others. An empty slot changes nothing.
  pure def appendHandled1(s: State, k: int): State =
    if (k == 0) s else if (s.h1 == 0) { ...s, h1: k } else if (s.h2 == 0) { ...s, h2: k } else { ...s, h3: k }

  // fraktor-added: handles the content of two slots.
  pure def appendHandled2(s: State, k: int, later: int): State = appendHandled1(appendHandled1(s, k), later)

  // fraktor-added: whether input `k` was handled or waits.
  pure def hasHandledOrWaiting(s: State, k: int): bool =
    s.h1 == k or s.h2 == k or s.h3 == k or s.w1 == k or s.w2 == k

  // fraktor-added: whether exactly these inputs were handled, in this order.
  pure def handledAre(s: State, one: int, two: int, three: int): bool = s.h1 == one and s.h2 == two and s.h3 == three

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-90
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:174-181
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:379-382
  // fraktor-added: a command takes the next input out of the stash after it. A question does not, and
  // it does not stop the actor.
  pure def drain(s: State): State =
    if (isQuestion(s, s.w1)) { ...appendHandled1(s, s.w1), phase: Handling, w1: s.w2, w2: 0 }
    else if (isQuestion(s, s.w2)) { ...appendHandled2(s, s.w1, s.w2), phase: Handling, w1: 0, w2: 0 }
    else { ...appendHandled2(s, s.w1, s.w2), phase: if (s.stopping) Stopped else Handling, w1: 0, w2: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  pure def stash(s: State, input: int): State =
    if (s.w1 == 0) { ...s, w1: input } else if (s.w2 == 0) { ...s, w2: input } else markDropped(s, input)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:94-100
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:109-115
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:310-319
  pure def admit(s: State): State = {
    val command = s.sent + 1
    val after = { ...s, sent: command }
    if (s.phase == Handling) drain(appendHandled1(after, command))
    else if (s.stopping) markRefused(after, command)
    else stash(after, command)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  // fraktor-added: only an actor without a permit treats a question as a command.
  pure def admitQuestion(s: State): State = {
    val question = s.sent + 1
    val asked = markQuestion({ ...s, sent: question }, question)
    if (s.phase == Handling) appendHandled1(asked, question)
    else if (s.stopping and s.phase == WaitingPermit) markRefused(asked, question)
    else stash(asked, question)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:124-179
  pure def restart(s: State): State = { ...s, phase: Loading, proposed: 0, written: 0, stopping: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-149
  pure def recoveryFailed(s: State): State = { ...restart(s), failed: s.failed + 1 }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = { ...s, b1: state.w1, b2: state.w2 }, lastAction' = a }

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
      w1: state.w1, w2: state.w2,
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
      if (state.phase == Handling and state.w1 == 0) { ...state, phase: Stopped }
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
  val stashPreservedAcrossBackoffRestart: bool = and {
    (state.sent >= 1 and not(state.d1) and not(state.r1)) == hasHandledOrWaiting(state, 1),
    (state.sent >= 2 and not(state.d2) and not(state.r2)) == hasHandledOrWaiting(state, 2),
    (state.sent >= 3 and not(state.d3) and not(state.r3)) == hasHandledOrWaiting(state, 3),
    state.h1 == 0 implies state.h2 == 0,
    state.h2 == 0 implies state.h3 == 0,
    not(state.q1 or state.q2 or state.q3) implies and {
      state.h2 != 0 implies state.h1 < state.h2,
      state.h3 != 0 implies state.h2 < state.h3,
      state.w1 != 0 implies (state.h1 < state.w1 and state.h2 < state.w1 and state.h3 < state.w1),
      state.w2 != 0 implies state.w1 < state.w2,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:151-153
  val noCommandExecutedBeforeRecoveryCompleted: bool =
    state.completed == 0 implies (state.h1 == 0 and state.confirmed == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:379-382
  val stoppedAfterWaitingCommands: bool = state.phase == Stopped implies state.w1 == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  val aQuestionOutlivesAPoisonPill: bool =
    (lastAction == Ask and state.phase != WaitingPermit) implies not(isRefused(state, state.sent))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  val aQuestionWithoutAPermitGoesWithThePill: bool =
    (lastAction == Ask and state.phase == WaitingPermit and state.stopping) implies isRefused(state, state.sent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  val noAnswerBeforeTheStore: bool =
    (lastAction == Ask and state.phase != Handling) implies
      (state.h1 != state.sent and state.h2 != state.sent and state.h3 != state.sent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  // fraktor-added: the second slot fills after the first.
  val theStashHoldsTwo: bool = and {
    state.w1 == 0 implies state.w2 == 0,
    0 <= state.w1, state.w1 <= MAX_COMMANDS,
    0 <= state.w2, state.w2 <= MAX_COMMANDS,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  val aQuestionEndsTheUnstashing: bool =
    (lastAction == Load or lastAction == Commit) implies and {
      isQuestion(state, state.b1) implies (state.phase == Handling and state.w1 == state.b2 and state.w2 == 0),
      isQuestion(state, state.b2) implies state.phase == Handling,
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
    .expect(state.revision == 3 and handledAre(state, 1, 2, 3) and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:109-133
  run overflowTest = init.then(arrive).then(grant).then(arrive).then(arrive).then(load)
    .expect(handledAre(state, 1, 2, 0) and state.d3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  run conflictTest = init.then(grant).then(load).then(persist).then(arrive).then(arrive).then(conflict).then(load)
    .then(persist).then(commit).expect(state.revision == 2 and handledAre(state, 1, 2, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:331-354
  run failedWriteTest = init.then(grant).then(load).then(persist).then(commit).then(delete).then(arrive)
    .then(failWrite).then(arrive).then(load).then(delete).then(commit)
    .expect(state.visible == 0 and state.revision == 2 and handledAre(state, 1, 2, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-149
  run failedLoadTest = init.then(arrive).then(grant).then(failLoad).then(arrive).then(load)
    .expect(state.failed == 1 and handledAre(state, 1, 2, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:145-148
  run timeOutTest = init.then(arrive).then(grant).then(timeOut).then(arrive).then(load)
    .expect(state.failed == 1 and handledAre(state, 1, 2, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:190-191
  run poisonRecoveryTest = init.then(arrive).then(poison).then(arrive).then(grant).then(arrive).then(load)
    .expect(state.phase == Stopped and handledAre(state, 1, 0, 0)
      and not(state.r1) and state.r2 and state.r3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-363
  run poisonWriteTest = init.then(grant).then(load).then(persist).then(arrive).then(poison).then(arrive).then(commit)
    .expect(state.phase == Stopped and handledAre(state, 1, 0, 0) and state.confirmed == 1 and invariant)

  // fraktor-added: the restarted behavior starts without the poison pill of the one that failed.
  run poisonRestartTest = init.then(grant).then(load).then(persist).then(poison).then(arrive).then(failWrite)
    .then(arrive).then(load).expect(state.phase == Handling and handledAre(state, 2, 0, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  run askRecoveryTest = init.then(ask).then(grant).then(arrive).then(ask).then(load).then(poison).then(persist)
    .then(commit).expect(handledAre(state, 1, 2, 0) and state.d3 and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  run askWriteTest = init.then(grant).then(load).then(ask).then(persist).then(arrive).then(ask).then(commit)
    .expect(handledAre(state, 1, 2, 3) and state.visible == 1 and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:357-361
  run askPoisonedWriteTest = init.then(grant).then(load).then(persist).then(poison).then(arrive).then(ask)
    .then(commit).then(arrive)
    .expect(state.r1 and not(state.r2) and not(state.r3)
      and handledAre(state, 2, 3, 0) and state.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:101-103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:113-115
  run askPoisonedRecoveryTest = init.then(grant).then(poison).then(arrive).then(ask).then(load).then(ask)
    .expect(state.r1 and not(state.r2) and not(state.r3)
      and handledAre(state, 2, 3, 0) and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/RequestingRecoveryPermit.scala:59-66
  run askPoisonedPermitTest = init.then(ask).then(poison).then(ask).then(grant).then(load)
    .expect(not(state.r1) and state.r2 and not(state.r3)
      and handledAre(state, 1, 0, 0) and state.phase == Handling and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:54-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  run askOverflowTest = init.then(grant).then(load).then(persist).then(poison).then(ask).then(ask).then(ask)
    .then(commit).expect(state.d3 and handledAre(state, 1, 0, 0) and state.w1 == 2 and state.w2 == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:103
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:184-198
  run askRestartTest = init.then(grant).then(load).then(persist).then(ask).then(arrive).then(failWrite).then(load)
    .then(arrive).expect(handledAre(state, 1, 3, 2) and state.w1 == 0 and state.w2 == 0 and invariant)
}
