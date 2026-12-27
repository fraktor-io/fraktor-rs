// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a full user stash does to an aggregate that keeps one durable state.
//
// The aggregate has recovered and has no write open. It stashes a numbered command while its gate is
// shut, and otherwise notes its number. An open gate releases the stash. A row of digits holds the
// numbers of commands, oldest first.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:51-105, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:138-165, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:131-181, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:257-259, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:127-179
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorStashOverflowSpec.scala:111-133
// Differences: none.
module durable_state_user_stash_overflow_contract {
  // fraktor-added: the commands that the stash of the replayed aggregate holds.
  pure val CAPACITY = 2

  // fraktor-added: bound of the numbered commands in one run.
  pure val MAX_COMMANDS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:60-70
  type Strategy = Drop | Fail

  // fraktor-added: one record. `held`, `dropped` and `handled` are rows of command numbers.
  type State = { strategy: Strategy, alive: bool, gateOpen: bool, sent: int, held: int, dropped: int, handled: int }

  // fraktor-added: the input that a replay gives to the actor. The first one names the strategy.
  type Action = StartDrop | StartFail | Arrive | OpenGate | ShutGate | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  pure def started(strategy: Strategy): State =
    { strategy: strategy, alive: true, gateOpen: false, sent: 0, held: 0, dropped: 0, handled: 0 }

  // fraktor-added: how many commands a row of at most four has.
  pure def lengthOf(row: int): int =
    if (row == 0) 0 else if (row < 10) 1 else if (row < 100) 2 else if (row < 1000) 3 else 4

  // fraktor-added: joins two rows of command numbers, of which the second has at most two.
  pure def joined(row: int, later: int): int =
    if (later == 0) row else if (later < 10) row * 10 + later else row * 100 + later

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:60-70
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:164-168
  pure def overflowed(s: State): State = match s.strategy {
    | Drop => { ...s, dropped: joined(s.dropped, s.sent) }
    | Fail => { ...s, alive: false, held: 0 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:51-72
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:257-259
  pure def received(s: State): State =
    if (s.gateOpen) { ...s, handled: joined(s.handled, s.sent) }
    else if (lengthOf(s.held) < CAPACITY) { ...s, held: joined(s.held, s.sent) }
    else overflowed(s)

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:60-61
  action startDrop: bool = take(StartDrop, started(Drop))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:68-69
  action startFail: bool = take(StartFail, started(Fail))

  // fraktor-added: either strategy.
  action init: bool = any { startDrop, startFail }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:131-136
  action arrive: bool = all {
    state.alive,
    state.sent < MAX_COMMANDS,
    take(Arrive, received({ ...state, sent: state.sent + 1 })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-105
  action openGate: bool = all {
    state.alive,
    not(state.gateOpen),
    take(OpenGate, { ...state, gateOpen: true, held: 0, handled: joined(state.handled, state.held) }),
  }

  // fraktor-added: the handler stashes again.
  action shutGate: bool = all { state.alive, state.gateOpen, take(ShutGate, { ...state, gateOpen: false }) }

  // fraktor-added: a stopped actor stays as it is.
  action rest: bool = all { not(state.alive), take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { arrive, openGate, shutGate, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:140-141
  val theStashKeepsItsCapacity: bool = lengthOf(state.held) <= CAPACITY

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:61-67
  val aDropKeepsTheAggregate: bool = state.strategy == Drop implies state.alive

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:68-69
  val aFailureEndsTheAggregate: bool = (state.strategy == Fail and state.alive) implies
    lengthOf(state.held) + lengthOf(state.handled) == state.sent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:61-67
  val onlyADroppedCommandIsLost: bool = state.strategy == Drop implies
    lengthOf(state.held) + lengthOf(state.handled) + lengthOf(state.dropped) == state.sent

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    theStashKeepsItsCapacity,
    aDropKeepsTheAggregate,
    aFailureEndsTheAggregate,
    onlyADroppedCommandIsLost,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:61-67
  run fullTest = startDrop.then(arrive).then(arrive).then(arrive)
    .expect(state.alive and state.dropped == 3 and state.held == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:61-67
  run dropTest = startDrop.then(arrive).then(arrive).then(arrive).then(openGate).then(shutGate).then(arrive)
    .then(openGate)
    .expect(state.alive and state.dropped == 3 and state.handled == 124 and state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:68-69
  run failTest = startFail.then(arrive).then(arrive).then(arrive)
    .expect(not(state.alive) and state.dropped == 0 and state.handled == 0 and state.held == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/StashManagement.scala:77-105
  run failAfterReleaseTest = startFail.then(arrive).then(openGate).then(shutGate).then(arrive).then(arrive)
    .then(arrive).then(rest).expect(not(state.alive) and state.handled == 1 and state.sent == 4 and invariant)
}
