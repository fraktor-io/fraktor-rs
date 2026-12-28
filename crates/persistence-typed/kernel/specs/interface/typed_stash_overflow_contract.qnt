// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Commands arrive while recovery holds a single-slot stash. Completing recovery
// makes the retained command observable separately from the rejected one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-86, persistence-typed/src/main/resources/reference.conf:31-39, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-181, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-353
// spec: persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/internal/StashStateSpec.scala:35-75, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:151-200
// Differences: none.
module typed_stash_overflow_contract {
  // fraktor-added: one slot suffices to reach both sides of the capacity check.
  pure val CAPACITY = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:31-39
  type Strategy = Drop | Fail(Directive)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-181
  type Directive = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:59-70
  type ActorStatus = Running | Failed | Restarted

  // fraktor-added: observations from the supervisor, warning log, event stream and command handler.
  type Observed = { status: ActorStatus, failures: int, completed: bool, warningsWithTypeName: int, droppedPublished: int, delivered: int }

  // fraktor-added: bound each execution to one overflow during recovery.
  type State = { strategy: Strategy, stashed: int, overflowCount: int, observed: Observed }

  // fraktor-added: the replay selects the matching supervisor and overflow policy.
  type Action = Init({ policy: str }) | StashCommand | CompleteRecovery | Rest

  // fraktor-added: state of a single actor.
  var state: State

  // fraktor-added: replay action.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-181
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-353
  pure def supervise(s: State, directive: Directive): State = {
    val o = { ...s.observed, failures: s.observed.failures + 1 }
    match directive {
      | Stop => { ...s, stashed: 0, observed: { ...o, status: Failed } }
      | Resume => { ...s, observed: o }
      | Restart => { ...s, stashed: 0, observed: { ...o, status: Restarted } }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  pure def admit(s: State): State = {
    val o = s.observed
    val full = { ...s, overflowCount: s.overflowCount + 1 }
    if (s.stashed < CAPACITY) { ...s, stashed: s.stashed + 1 }
    else match s.strategy {
      | Drop => { ...full, observed: {
          ...o, warningsWithTypeName: o.warningsWithTypeName + 1, droppedPublished: o.droppedPublished + 1 } }
      | Fail(directive) => supervise(full, directive)
    }
  }

  // fraktor-added: the supervisor name is also the replay input.
  pure def policy(strategy: Strategy): str = match strategy {
    | Drop => "Drop"
    | Fail(d) => match d { | Resume => "Resume" | Stop => "Stop" | Restart => "Restart" }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:31-39
  action initWith(strategy: Strategy): bool = all {
    state' = { strategy: strategy, stashed: 0, overflowCount: 0,
      observed: { status: Running, failures: 0, completed: false, warningsWithTypeName: 0, droppedPublished: 0, delivered: 0 } },
    lastAction' = Init({ policy: policy(strategy) }),
  }

  // fraktor-added: one default and three ways of supervising overflow.
  action init: bool = any { initWith(Drop), initWith(Fail(Stop)), initWith(Fail(Resume)), initWith(Fail(Restart)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  action stashCommand: bool = all {
    state.overflowCount == 0,
    state' = admit(state),
    lastAction' = StashCommand,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:74-86
  action completeRecovery: bool = all {
    state.overflowCount == 1,
    state.observed.status != Failed,
    not(state.observed.completed),
    state' = { ...state, stashed: 0, observed: { ...state.observed, completed: true, delivered: state.stashed } },
    lastAction' = CompleteRecovery,
  }

  // fraktor-added: terminal observations are stable.
  action rest: bool = all {
    state.observed.status == Failed or state.observed.completed,
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: drive one overflow and finish any surviving recovery.
  action step: bool = any { stashCommand, completeRecovery, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:61-67
  val dropReportsEveryOverflow: bool = state.strategy == Drop implies and {
    state.overflowCount == state.observed.warningsWithTypeName,
    state.overflowCount == state.observed.droppedPublished,
    state.observed.status == Running,
    state.observed.failures == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:68-69
  val failIsSupervised: bool = state.strategy != Drop implies and {
    state.observed.failures == state.overflowCount,
    state.observed.droppedPublished == 0,
    state.observed.warningsWithTypeName == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-171
  val failStopsOnOverflow: bool = (state.strategy == Fail(Stop) and state.overflowCount > 0) implies and {
    state.observed.status == Failed, state.stashed == 0, state.observed.delivered == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  val resumeKeepsStash: bool = (state.strategy == Fail(Resume) and state.overflowCount > 0) implies and {
    state.observed.status == Running,
    state.stashed + state.observed.delivered == CAPACITY,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-353
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146
  val restartBeginsFresh: bool = (state.strategy == Fail(Restart) and state.overflowCount > 0) implies and {
    state.observed.status == Restarted, state.stashed == 0, state.observed.delivered == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/resources/reference.conf:23-29
  val stashBounded: bool = 0 <= state.stashed and state.stashed <= CAPACITY

  // fraktor-added: combined verification conditions.
  val invariant: bool = and {
    dropReportsEveryOverflow, failIsSupervised, failStopsOnOverflow, resumeKeepsStash, restartBeginsFresh, stashBounded,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:61-67
  run dropTest = initWith(Drop).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.droppedPublished == 1)
    .then(completeRecovery).expect(invariant and state.observed.delivered == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:68-69
  run failTest = initWith(Fail(Stop)).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.status == Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-181
  run resumeTest = initWith(Fail(Resume)).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.status == Running)
    .then(completeRecovery).expect(invariant and state.observed.delivered == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:326-353
  run restartTest = initWith(Fail(Restart)).then(stashCommand).then(stashCommand)
    .expect(invariant and state.observed.status == Restarted)
    .then(completeRecovery).expect(invariant and state.observed.delivered == 0)
}
