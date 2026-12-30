// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a testkit of the persistence answers when a test expects a write, or expects none.
//
// The kit looks at the storage, sleeps and looks again until its time is up. The actors run on
// threads of their own meanwhile. So how often a write is handed from one thread to another on its
// way to the storage, and how long another actor works, does not change the answer. Each action is
// one assertion from its call to its answer.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-264, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-396
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:64-122, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:265-294
// Differences: none.
module persisted_expectation_contract {
  // fraktor-added: the writes of one run.
  pure val MAX_WRITES = 6

  // fraktor-added: how often another thread hands a write on before it is made.
  pure val HAND_OFFS = 0.to(3)

  // `Received` has the number of the last write that the expectation returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-264
  type Answer = NotAsked | Received(int) | Failed | Quiet | Unexpected

  // The writes in the storage, the ones the test has received, and the last assertion.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:325-343
  type State = { stored: int, received: int, asked: int, answer: Answer }

  // fraktor-added: the state of the run.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:339-340
  pure val initial: State = { stored: 0, received: 0, asked: 0, answer: NotAsked }

  // fraktor-added: the writes that the test has not received yet.
  pure def waiting(s: State): int = s.stored - s.received

  // `writes` reach the storage before the time of the assertion is up.
  // fraktor-added: the storage that the last look finds.
  pure def withWrites(s: State, writes: int): State = { ...s, stored: s.stored + writes }

  // The position moves only when the assertion holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-264
  pure def expected(s: State, count: int): State =
    if (waiting(s) >= count)
      { ...s, received: s.received + count, asked: count, answer: Received(s.received + count) }
    else { ...s, asked: count, answer: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:210-217
  pure def expectedNothing(s: State): State =
    { ...s, asked: 0, answer: if (waiting(s) == 0) Quiet else Unexpected }

  // fraktor-added: tells whether every earlier write is received and `count` more fit into the run.
  pure def canWrite(s: State, count: int): bool =
    waiting(s) == 0 and s.stored + count <= MAX_WRITES

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:339-340
  action init: bool = state' = initial

  // The write is made while the assertion waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  action expectNextOfArriving: bool = {
    nondet handOffs = HAND_OFFS.oneOf()
    all { canWrite(state, 1), state' = expected(withWrites(state, 1), 1) }
  }

  // Another actor works for longer than the assertion waits before the write is made.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  action expectNextBesideBusyActor: bool = {
    nondet handOffs = HAND_OFFS.oneOf()
    all { canWrite(state, 1), state' = expected(withWrites(state, 1), 1) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-164
  action expectNextOfStored: bool = all {
    waiting(state) > 0,
    state' = expected(state, 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-164
  action expectNextOfNone: bool = all {
    waiting(state) == 0,
    state' = expected(state, 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-264
  action receiveArriving: bool = {
    nondet count = 1.to(2).oneOf()
    nondet handOffs = HAND_OFFS.oneOf()
    all { canWrite(state, count), state' = expected(withWrites(state, count), count) }
  }

  // One write is made, and the test asks for two.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:241-264
  action receiveTooMany: bool = all {
    canWrite(state, 1),
    state' = expected(withWrites(state, 1), 2),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:210-217
  action expectNothing: bool = state' = expectedNothing(state)

  // The write is made while the assertion waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:371-396
  action expectNothingWhileOneArrives: bool = {
    nondet handOffs = HAND_OFFS.oneOf()
    all { canWrite(state, 1), state' = expectedNothing(withWrites(state, 1)) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    expectNextOfArriving,
    expectNextBesideBusyActor,
    expectNextOfStored,
    expectNextOfNone,
    receiveArriving,
    receiveTooMany,
    expectNothing,
    expectNothingWhileOneArrives,
  }

  // fraktor-added: negative control, each hand-off costs an interval, and the time is up before the write.
  action mutantHandOffsUseTheTime: bool = all {
    canWrite(state, 1),
    state' = { ...withWrites(state, 1), asked: 1, answer: Failed },
  }

  // fraktor-added: negative control, the work of another actor uses the time up.
  action mutantBusyActorUsesTheTime: bool = all {
    canWrite(state, 1),
    state' = { ...withWrites(state, 1), asked: 1, answer: Failed },
  }

  // fraktor-added: negative control, an assertion that fails moves the position.
  action mutantFailureMovesThePosition: bool = all {
    canWrite(state, 1),
    state' = { stored: state.stored + 1, received: state.received + 1, asked: 2, answer: Failed },
  }

  // fraktor-added: negative control, a write during the wait is not looked for.
  action mutantMissesALateWrite: bool = all {
    canWrite(state, 1),
    state' = { ...withWrites(state, 1), asked: 0, answer: Quiet },
  }

  // fraktor-added: the walks of the first negative control.
  action mutantHandOffsUseTheTimeStep: bool = any { step, mutantHandOffsUseTheTime }

  // fraktor-added: the walks of the second negative control.
  action mutantBusyActorUsesTheTimeStep: bool = any { step, mutantBusyActorUsesTheTime }

  // fraktor-added: the walks of the third negative control.
  action mutantFailureMovesThePositionStep: bool = any { step, mutantFailureMovesThePosition }

  // fraktor-added: the walks of the fourth negative control.
  action mutantMissesALateWriteStep: bool = any { step, mutantMissesALateWrite }

  // fraktor-added: a test receives only what is in the storage.
  val receivedIsStored: bool = 0 <= state.received and state.received <= state.stored

  // The answer agrees with the storage at the last look.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-264
  val answerIsTrue: bool = match state.answer {
    | NotAsked => state == initial
    | Received(number) => number == state.received and state.asked > 0
    | Failed => waiting(state) < state.asked
    | Quiet => waiting(state) == 0
    | Unexpected => waiting(state) > 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:153-264
  val invariant: bool = and { receivedIsStored, answerIsTrue }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:66-84
  run expectNextInOrderTest = init
    .then(receiveTooMany).expect(state.answer == Failed and invariant)
    .then(expectNextOfStored).expect(state.answer == Received(1) and invariant)
    .then(expectNextOfNone).expect(state.answer == Failed and invariant)
    .then(expectNextOfArriving).expect(state.answer == Received(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:265-277
  run nothingPersistedFailsTest = init
    .then(expectNothing).expect(state.answer == Quiet and invariant)
    .then(expectNothingWhileOneArrives).expect(state.answer == Unexpected and invariant)
    .then(expectNextOfStored).expect(state.answer == Received(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:281-294
  run nothingAfterTheExpectedOneTest = init
    .then(expectNothing).expect(state.answer == Quiet and invariant)
    .then(expectNextBesideBusyActor).expect(state.answer == Received(1) and invariant)
    .then(expectNothing).expect(state.answer == Quiet and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantHandOffsUseTheTimeTest = init
    .then(mutantHandOffsUseTheTime).expect(not(answerIsTrue))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantBusyActorUsesTheTimeTest = init
    .then(mutantBusyActorUsesTheTime).expect(not(answerIsTrue))

  // fraktor-added: the third negative control loses the write for the next assertion.
  run mutantFailureMovesThePositionTest = init
    .then(mutantFailureMovesThePosition)
    .then(expectNothing).expect(state.answer == Quiet and state.stored == 1)

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantMissesALateWriteTest = init
    .then(mutantMissesALateWrite).expect(not(answerIsTrue))
}
