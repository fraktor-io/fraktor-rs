// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The test kit of an aggregate that keeps one durable state.
//
// The aggregate counts. Each command that writes adds one to the state, so the state and the revision
// of the store are equal. A second aggregate has a state in the same store. `returned` is the state
// that the last call returned, and `reply` the reply, or 0 when the call has none.
//
// A command can also reach the actor without the test kit, from a timer or from another actor. Pekko's
// store has a write when the call that begins it returns, so a clear always comes after it. A store
// that answers later must give the same result: `write` is such a write, which a clear overtakes.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:98-208, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:91-161, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:56-62, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:82-90, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:116-118, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:195-198, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:98-182
// Differences: none.
module durable_state_behavior_test_kit_contract {
  // fraktor-added: bound of the writes in one run.
  pure val MAX_COUNT = 3

  // fraktor-added: a write that the actor has begun and the store has not answered, before and after a
  // clear.
  type Write = NoWrite | OpenWrite | ClearedWrite

  // fraktor-added: one record. `other` tells whether the store holds the state of the second aggregate.
  type State = { count: int, revision: int, other: bool, returned: int, reply: int, write: Write }

  // fraktor-added: the call that a replay makes. The first one creates the test kit.
  type Action =
    Create | WriteOther | RunCommand | RunCommandWithReply | RunRead | Restart | Clear | CreateAgain | BeginWrite | EndWrite

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:93-103
  pure def created(other: bool): State =
    { count: 0, revision: 0, other: other, returned: 0, reply: 0, write: NoWrite }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:56-62
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:82-90
  // fraktor-added: a clear comes after the write that has begun.
  pure def overtaken(write: Write): Write = if (write == OpenWrite) ClearedWrite else write

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:111-116
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:299-301
  pure def written(s: State): State =
    { ...s, count: s.count + 1, revision: s.revision + 1, returned: s.count + 1, reply: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:126-139
  pure def replied(s: State): State = { ...written(s), reply: s.count + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:147-151
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:73-79
  pure def restarted(s: State): State = { ...s, count: s.revision, returned: s.revision, reply: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:158-161
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:60-62
  pure def cleared(s: State): State = restarted({ ...s, revision: 0, write: overtaken(s.write) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:82-90
  // fraktor-added: the store answers. A write that a clear has overtaken leaves nothing.
  pure def ended(s: State): State =
    if (s.write == OpenWrite) { ...written(s), write: NoWrite } else { ...s, write: NoWrite, reply: 0 }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:98-116
  action init: bool = take(Create, created(false))

  // fraktor-added: the second aggregate writes its state without the test kit.
  action writeOther: bool = all { not(state.other), take(WriteOther, { ...state, other: true, reply: 0 }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:182-186
  action runCommand: bool = all { state.write != OpenWrite, state.count < MAX_COUNT, take(RunCommand, written(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:188-192
  action runCommandWithReply: bool = all { state.write != OpenWrite, state.count < MAX_COUNT, take(RunCommandWithReply, replied(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:182-186
  action runRead: bool =
    all { state.write != OpenWrite, take(RunRead, { ...state, returned: state.count, reply: 0 }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:199-203
  action restart: bool = all { state.write != OpenWrite, take(Restart, restarted(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:205-208
  action clear: bool = take(Clear, cleared(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:97
  action createAgain: bool = take(CreateAgain, { ...created(false), write: overtaken(state.write) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:204-216
  // fraktor-added: a command reaches the actor without the test kit. No call of the kit but a clear and
  // a new kit goes on before the store has answered.
  action beginWrite: bool = all {
    state.write == NoWrite,
    state.count < MAX_COUNT,
    take(BeginWrite, { ...state, write: OpenWrite, reply: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:82-90
  // fraktor-added: the store answers, and the test reads the state.
  action endWrite: bool = all { state.write != NoWrite, take(EndWrite, ended(state)) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    writeOther, runCommand, runCommandWithReply, runRead, restart, clear, createAgain, beginWrite, endWrite,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKit.scala:128-131
  val aResultShowsTheStateAfterTheCommand: bool = state.returned == state.count

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:136-139
  val aReplyComesFromItsCommand: bool =
    if (lastAction == RunCommandWithReply) state.reply == state.count else state.reply == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:147-151
  val theActorAndTheStoreAgree: bool = state.count == state.revision

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:56-62
  val aClearForgetsTheAggregate: bool =
    (lastAction == Clear or lastAction == CreateAgain) implies state.revision == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:56-58
  val aNewKitEmptiesTheStore: bool = lastAction == CreateAgain implies not(state.other)

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    aResultShowsTheStateAfterTheCommand,
    aReplyComesFromItsCommand,
    theActorAndTheStoreAgree,
    aClearForgetsTheAggregate,
    aNewKitEmptiesTheStore,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:98-126
  run commandTest = init.then(runRead).then(runCommand).then(runCommandWithReply).then(runRead)
    .expect(state.count == 2 and state.returned == 2 and state.reply == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:151-159
  run restartTest = init.then(restart).then(runCommand).then(runCommand).then(restart).then(runCommandWithReply)
    .expect(state.count == 3 and state.reply == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:161-168
  run clearTest = init.then(writeOther).then(runCommand).then(clear).then(runCommand)
    .expect(state.count == 1 and state.other and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/DurableStateBehaviorTestKitSpec.scala:170-182
  run createAgainTest = init.then(writeOther).then(runCommand).then(createAgain).then(runCommand)
    .expect(state.count == 1 and not(state.other) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:82-90
  run openWriteTest = init.then(beginWrite).then(endWrite).then(runCommand).then(restart)
    .expect(state.count == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:158-161
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:60-62
  run clearOpenWriteTest = init.then(writeOther).then(beginWrite).then(clear).then(endWrite).then(restart)
    .then(runCommand).expect(state.count == 1 and state.other and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:97
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:56-58
  run createAgainOpenWriteTest = init.then(beginWrite).then(createAgain).then(endWrite).then(restart)
    .expect(state.count == 0 and invariant)
}
