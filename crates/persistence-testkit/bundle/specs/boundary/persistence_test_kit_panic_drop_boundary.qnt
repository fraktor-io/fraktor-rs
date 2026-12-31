// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a call of a persistence test kit and the drops of the user's values that it holds
// (#3976).
//
// A call takes events, snapshots or a command from the test, reads stored ones back, copies them to
// compare or to check them, and hands some of them to a policy of the user. If the call fails, Pekko
// leaves these values to the garbage collector. Rust drops them during the unwind, and the `Drop` of
// each may panic. Every one of this model does. A second panic during the unwind would abort the
// process of the test. If the call succeeds, the panic would come out in place of the result.
//
// So the panic of each such drop stays inside. The test sees the failure of the call or its result.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:343-351, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-404, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-518, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:108-203, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:38-56, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:78-90
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:64-124, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:396-409, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonSnapshotTests.scala:88-161, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonSnapshotTests.scala:343-356, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:128-223
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module persistence_test_kit_panic_drop_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:343-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-518
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:108-161
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:38-56
  // fraktor-added: one call of a test kit. `SaveSnapshot` and `LoadSnapshot` are those of the snapshot plugin.
  type Call =
    | PreloadEvents
    | ReadEvents
    | ExpectEvent
    | ExpectEventType
    | ReceiveEvents
    | PreloadSnapshots
    | ReadSnapshots
    | ExpectSnapshot
    | ExpectSnapshotType
    | ReceiveSnapshots
    | RunCommand
    | AskCommand
    | ClearState
    | SaveSnapshot
    | LoadSnapshot

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:119-203
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:78-90
  // fraktor-added: why a call fails, or `Nothing`. The value that the call is about cannot be written or read
  // back, is not there, or has another type or another value. `StartNotWritable` is about the empty state,
  // and `PolicyFails` about a policy that panics.
  type Trouble =
    | Nothing
    | NotWritable
    | NotReadable
    | NotThere
    | OtherType
    | OtherValue
    | StartNotWritable
    | StateNotReadable
    | StateNotThere
    | ReplyNotWritable
    | PolicyFails

  // fraktor-added: how the test sees the call end. `Hidden` is a call that ends with the panic of a drop.
  type Outcome = Open | Returned | Failed | Hidden | Aborted

  // fraktor-added: what the test sees of a call. `stored` and `unseen` are looked at after a preload. `stored`
  // counts the values in the storage, and `unseen` those for which the test kit still waits.
  type Contract = {
    call: Call,
    trouble: Trouble,
    hasEnded: bool,
    outcome: Outcome,
    stored: int,
    unseen: int,
  }

  // fraktor-added: the panic of a drop neither ends the process of the test nor stands in for the result of
  // a call.
  pure def dropStaysInside(c: Contract): bool = not(c.outcome.in(Set(Hidden, Aborted)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:126-134
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:196-203
  pure def troubleIsTold(c: Contract): bool =
    (c.hasEnded and c.outcome.in(Set(Returned, Failed))) implies (c.outcome == Failed iff c.trouble != Nothing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-515
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:78-90
  // fraktor-added: a preload has three values, of which the second one may be in trouble. The events are
  // stored together, the snapshots one after the other.
  pure def preloadIsKept(c: Contract): bool = and {
    (c.hasEnded and c.outcome == Returned and c.call.in(Set(PreloadEvents, PreloadSnapshots))) implies c.stored == 3,
    (c.hasEnded and c.outcome == Failed and c.call == PreloadEvents) implies c.stored == 0,
    (c.hasEnded and c.outcome == Failed and c.call == PreloadSnapshots) implies c.stored == 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-515
  pure def noPreloadIsAwaited(c: Contract): bool = c.unseen == 0

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    dropStaysInside(c),
    troubleIsTold(c),
    preloadIsKept(c),
    noPreloadIsAwaited(c),
  }
}

module persistence_test_kit_panic_drop_boundary {
  import persistence_test_kit_panic_drop_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-518
  pure val PRELOADS: Set[Call] = Set(PreloadEvents, PreloadSnapshots)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:400-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:517-518
  pure val STORAGE_READS: Set[Call] = Set(ReadEvents, ReadSnapshots)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-164
  pure val EXPECTATIONS: Set[Call] = Set(ExpectEvent, ExpectSnapshot)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:187-199
  pure val TYPE_EXPECTATIONS: Set[Call] = Set(ExpectEventType, ExpectSnapshotType)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-263
  pure val RECEIVES: Set[Call] = Set(ReceiveEvents, ReceiveSnapshots)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:38-56
  pure val PLUGIN_CALLS: Set[Call] = Set(SaveSnapshot, LoadSnapshot)

  // fraktor-added: the values of the user that a call holds: the one that the test gave, those that it gave
  // for later in the same preload, the ones that were read back, a copy of one of those to compare, the copies that were received so far, the empty state,
  // the state, the reply, and the two copies of a serialization check.
  type Held = Given | Waiting | Found | Copied | Received | Start | Current | Answer | Checked

  // fraktor-added: where the call is. `Emptied` has let go of every value.
  type Phase = Idle | Running | Unwinding | Emptied | Ended

  // fraktor-added: the input that a replay gives to a test process, or what that process does next.
  type Action = Init | Begin({ call: Call, trouble: Trouble }) | Raise | LetGo | Finish

  // fraktor-added: the call and what the test has seen of it. `hasLetGo` says that a drop panicked.
  type State = {
    call: Call,
    trouble: Trouble,
    phase: Phase,
    outcome: Outcome,
    hasFailed: bool,
    hasLetGo: bool,
    stored: int,
    unseen: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: no call yet.
  pure val initial: State = {
    call: PreloadEvents,
    trouble: Nothing,
    phase: Idle,
    outcome: Open,
    hasFailed: false,
    hasLetGo: false,
    stored: 0,
    unseen: 0,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    call: s.call,
    trouble: s.trouble,
    hasEnded: s.phase == Ended,
    outcome: s.outcome,
    stored: s.stored,
    unseen: s.unseen,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:108-203
  // fraktor-added: the failures in which the call holds a value. `ClearState` holds one only on success.
  pure def troublesOf(call: Call): Set[Trouble] =
    if (call.in(PRELOADS)) Set(NotWritable)
    else if (call.in(STORAGE_READS)) Set(NotReadable)
    else if (call.in(EXPECTATIONS)) Set(NotThere, NotReadable, OtherType, OtherValue)
    else if (call.in(TYPE_EXPECTATIONS)) Set(OtherType)
    else if (call.in(RECEIVES)) Set(NotReadable, OtherType)
    else if (call == RunCommand)
      Set(NotWritable, NotReadable, OtherValue, StartNotWritable, StateNotReadable, StateNotThere)
    else if (call == AskCommand) Set(NotWritable, NotThere, ReplyNotWritable, StateNotThere)
    else if (call.in(PLUGIN_CALLS)) Set(PolicyFails)
    else Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:343-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-518
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:38-56
  // fraktor-added: what a call of the event or snapshot test kit holds as it fails or before it returns. The
  // expected value of `OtherType` is a number, whose drop does nothing.
  pure def heldByStorageCall(call: Call, trouble: Trouble): Set[Held] =
    if (call.in(PRELOADS)) (if (trouble == Nothing) Set(Given) else Set(Given, Waiting))
    else if (call.in(STORAGE_READS)) (if (trouble == Nothing) Set() else Set(Found))
    else if (call.in(EXPECTATIONS)) {
      if (trouble.in(Set(NotThere, NotReadable))) Set(Given)
      else if (trouble == OtherType) Set(Found)
      else if (trouble == OtherValue) Set(Given, Found, Copied)
      else Set(Given, Found)
    }
    else if (call.in(RECEIVES) and trouble == NotReadable) Set(Received)
    else Set(Found)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:108-161
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:173-203
  // fraktor-added: what a call of the durable state test kit holds as it fails or before it returns.
  pure def heldByStateCall(call: Call, trouble: Trouble): Set[Held] =
    if (call == ClearState) Set(Current)
    else if (trouble == Nothing) Set(Checked)
    else if (trouble == StartNotWritable) Set(Given, Start, Checked)
    else if (trouble == StateNotReadable) Set(Given, Current, Checked)
    else if (trouble == NotThere) Set(Given)
    else if (trouble == StateNotThere) (if (call == AskCommand) Set(Given, Answer) else Set(Given))
    else if (trouble == ReplyNotWritable) Set(Given, Current, Answer, Checked)
    else Set(Given, Checked)

  // fraktor-added: the values that the call drops itself.
  pure def held(call: Call, trouble: Trouble): Set[Held] =
    if (call.in(Set(RunCommand, AskCommand, ClearState))) heldByStateCall(call, trouble)
    else heldByStorageCall(call, trouble)

  // fraktor-added: whether the panic of the drop of `value` stays inside. It does for each value of each call.
  pure def staysInside(call: Call, value: Held): bool = true

  // fraktor-added: a panic that gets out aborts the process during an unwind, and is the end of the call else.
  pure def emptied(s: State): State = {
    ...s,
    phase: Emptied,
    hasLetGo: held(s.call, s.trouble) != Set(),
    outcome:
      if (held(s.call, s.trouble).forall(value => staysInside(s.call, value))) Open
      else if (s.hasFailed) Aborted
      else Hidden,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-515
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:78-90
  // fraktor-added: how many values a preload has stored, of three.
  pure def kept(s: State): int =
    if (not(s.call.in(PRELOADS)) or s.outcome != Open) 0
    else if (s.trouble == Nothing) 3
    else if (s.call == PreloadSnapshots) 1
    else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-515
  // fraktor-added: how many of the stored values the position of the test kit has passed.
  pure def passed(s: State): int = kept(s)

  // fraktor-added: the test looks at the end of the call and at the storage.
  pure def finished(s: State): State = {
    ...s,
    phase: Ended,
    outcome: if (s.outcome != Open) s.outcome else if (s.hasFailed) Failed else Returned,
    stored: kept(s),
    unseen: kept(s) - passed(s),
  }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: no call yet.
  action init: bool = take(Init, initial)

  // fraktor-added: a new test process makes the call.
  action begin(call: Call, trouble: Trouble): bool = all {
    state.phase.in(Set(Idle, Ended)),
    take(Begin({ call: call, trouble: trouble }), { ...initial, call: call, trouble: trouble, phase: Running }),
  }

  // fraktor-added: any call, with one of its failures or with none.
  action beginAny: bool = {
    nondet call = Set(
      PreloadEvents, ReadEvents, ExpectEvent, ExpectEventType, ReceiveEvents,
      PreloadSnapshots, ReadSnapshots, ExpectSnapshot, ExpectSnapshotType, ReceiveSnapshots,
      RunCommand, AskCommand, ClearState, SaveSnapshot, LoadSnapshot,
    ).oneOf()
    nondet trouble = troublesOf(call).union(Set(Nothing)).oneOf()
    begin(call, trouble)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:126-134
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:196-203
  // fraktor-added: the call panics with its own message.
  action raise: bool = all {
    state.phase == Running,
    state.trouble != Nothing,
    take(Raise, { ...state, phase: Unwinding, hasFailed: true }),
  }

  // fraktor-added: the call drops the values that it holds, during the unwind or before it returns.
  action letGo: bool = all {
    state.phase == Unwinding or (state.phase == Running and state.trouble == Nothing),
    take(LetGo, emptied(state)),
  }

  // fraktor-added: the test gets the result or the panic of the call, or its process is gone.
  action finish: bool = all {
    state.phase == Emptied,
    take(Finish, finished(state)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { beginAny, raise, letGo, finish }

  // fraktor-added: `dropStaysInside` of the contract in the current state.
  val dropStaysInsideNow: bool = dropStaysInside(view(state))

  // fraktor-added: `troubleIsTold` of the contract in the current state.
  val troubleIsToldNow: bool = troubleIsTold(view(state))

  // fraktor-added: `preloadIsKept` of the contract in the current state.
  val preloadIsKeptNow: bool = preloadIsKept(view(state))

  // fraktor-added: `noPreloadIsAwaited` of the contract in the current state.
  val noPreloadIsAwaitedNow: bool = noPreloadIsAwaited(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractHolds(view(state)),
    state.hasFailed implies state.trouble != Nothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:384-389
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:512-515
  // fraktor-added: the second of three values cannot be written.
  run preloadTest = init
    .then(begin(PreloadEvents, NotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(PreloadEvents, Nothing)).then(letGo).then(finish)
    .then(begin(PreloadSnapshots, NotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(PreloadSnapshots, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.stored == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:400-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/PersistenceTestKit.scala:517-518
  // fraktor-added: the last of three stored values cannot be read.
  run readStorageTest = init
    .then(begin(ReadEvents, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ReadEvents, Nothing)).then(letGo).then(finish)
    .then(begin(ReadSnapshots, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ReadSnapshots, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-164
  // fraktor-added: each way in which the next event is not the expected one.
  run expectEventTest = init
    .then(begin(ExpectEvent, NotThere)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectEvent, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectEvent, OtherValue)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectEvent, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectEvent, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:187-199
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-263
  // fraktor-added: the type of the next event, and of several events.
  run receiveEventsTest = init
    .then(begin(ExpectEventType, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectEventType, Nothing)).then(letGo).then(finish)
    .then(begin(ReceiveEvents, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ReceiveEvents, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ReceiveEvents, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-164
  // fraktor-added: each way in which the next snapshot is not the expected one.
  run expectSnapshotTest = init
    .then(begin(ExpectSnapshot, NotThere)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectSnapshot, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectSnapshot, OtherValue)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectSnapshot, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectSnapshot, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:187-199
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-263
  // fraktor-added: the type of the next snapshot, and of several snapshots.
  run receiveSnapshotsTest = init
    .then(begin(ExpectSnapshotType, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ExpectSnapshotType, Nothing)).then(letGo).then(finish)
    .then(begin(ReceiveSnapshots, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(ReceiveSnapshots, OtherType)).then(raise).then(letGo).then(finish)
    .then(begin(ReceiveSnapshots, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:108-117
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:173-203
  // fraktor-added: each check of a command, of the empty state and of the new state.
  run runCommandTest = init
    .then(begin(RunCommand, StateNotThere)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, NotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, NotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, OtherValue)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, StartNotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, StateNotReadable)).then(raise).then(letGo).then(finish)
    .then(begin(RunCommand, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:119-140
  // fraktor-added: each check of a command that asks for a reply.
  run askCommandTest = init
    .then(begin(AskCommand, NotThere)).then(raise).then(letGo).then(finish)
    .then(begin(AskCommand, StateNotThere)).then(raise).then(letGo).then(finish)
    .then(begin(AskCommand, NotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(AskCommand, ReplyNotWritable)).then(raise).then(letGo).then(finish)
    .then(begin(AskCommand, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:147-161
  // fraktor-added: nobody gets the state that the restart returns.
  run clearTest = init
    .then(begin(ClearState, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:38-46
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/SnapshotStorage.scala:48-56
  // fraktor-added: the policy of the user fails as the plugin saves and loads a snapshot.
  run policyTest = init
    .then(begin(SaveSnapshot, PolicyFails)).then(raise).then(letGo).then(finish)
    .then(begin(SaveSnapshot, Nothing)).then(letGo).then(finish)
    .then(begin(LoadSnapshot, PolicyFails)).then(raise).then(letGo).then(finish)
    .then(begin(LoadSnapshot, Nothing)).then(letGo).then(finish)
    .expect(state.outcome == Returned and state.hasLetGo and invariant)
}
