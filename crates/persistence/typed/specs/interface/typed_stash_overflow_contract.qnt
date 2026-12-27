// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Commands arrive while recovery holds a single-slot stash. Completing recovery
// makes the retained command observable separately from the rejected one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-86, persistence-typed/src/main/resources/reference.conf:31-39
// spec: persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/internal/StashStateSpec.scala:35-75
// Differences: none.
module typed_stash_overflow_contract {
  // fraktor-added: one slot suffices to reach both sides of the capacity check.
  pure val CAPACITY = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:31-39
  type Strategy = Drop | Fail

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:59-70
  type ActorStatus = Running | Failed

  // fraktor-added: observations from the supervisor, warning log, event stream and command handler.
  type Observed = { status: ActorStatus, warningsWithTypeName: int, droppedPublished: int, delivered: int }

  // fraktor-added: bound each execution to one overflow during recovery.
  type State = { strategy: Strategy, stashed: int, overflowCount: int, observed: Observed }

  // fraktor-added: failOnOverflow selects the non-default configuration.
  type Action = Init({ failOnOverflow: bool }) | StashCommand | DrainOne | Rest

  // fraktor-added: state of a single actor.
  var state: State

  // fraktor-added: replay action.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  pure def admit(s: State): State = {
    val o = s.observed
    if (s.stashed < CAPACITY) { ...s, stashed: s.stashed + 1 }
    else {
      ...s,
      overflowCount: s.overflowCount + 1,
      observed: match s.strategy {
        | Drop => { ...o, warningsWithTypeName: o.warningsWithTypeName + 1, droppedPublished: o.droppedPublished + 1 }
        | Fail => { ...o, status: Failed }
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:31-39
  action initWith(strategy: Strategy): bool = all {
    state' = { strategy: strategy, stashed: 0, overflowCount: 0,
      observed: { status: Running, warningsWithTypeName: 0, droppedPublished: 0, delivered: 0 } },
    lastAction' = Init({ failOnOverflow: strategy == Fail }),
  }

  // fraktor-added: exercise both configurations.
  action init: bool = any { initWith(Drop), initWith(Fail) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  action stashCommand: bool = all {
    state.overflowCount == 0,
    state' = admit(state),
    lastAction' = StashCommand,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:74-86
  action drainOne: bool = all {
    state.overflowCount == 1,
    state.observed.status == Running,
    state.stashed > 0,
    state' = { ...state, stashed: state.stashed - 1, observed: { ...state.observed, delivered: 1 } },
    lastAction' = DrainOne,
  }

  // fraktor-added: terminal observations are stable.
  action rest: bool = all {
    state.observed.status == Failed or state.observed.delivered == 1,
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: drive recovery up to the first rejection.
  action step: bool = any { stashCommand, drainOne, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:61-67
  val dropReportsEveryOverflow: bool = state.strategy == Drop implies and {
    state.overflowCount == state.observed.warningsWithTypeName,
    state.overflowCount == state.observed.droppedPublished,
    state.observed.status == Running,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:68-69
  val failStopsOnOverflow: bool = state.strategy == Fail implies and {
    (state.overflowCount > 0) == (state.observed.status == Failed),
    state.observed.droppedPublished == 0,
    state.observed.warningsWithTypeName == 0,
    state.observed.delivered == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:23-29
  val stashBounded: bool = 0 <= state.stashed and state.stashed <= CAPACITY

  // fraktor-added: combined verification conditions.
  val invariant: bool = and { dropReportsEveryOverflow, failStopsOnOverflow, stashBounded }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:61-67
  run dropTest = initWith(Drop).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.droppedPublished == 1)
    .then(drainOne).expect(invariant and state.observed.delivered == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:68-69
  run failTest = initWith(Fail).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.status == Failed)
}
