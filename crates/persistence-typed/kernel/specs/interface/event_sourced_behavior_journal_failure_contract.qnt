// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which supervisor handles a failure of the journal: the one inside an event sourced behavior, or the
// one that a user puts around it.
//
// The supervisor around the replayed behavior restarts it after every failure that reaches it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:120, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-253, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:850-868, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-171
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:133-266
// Differences: none.
module event_sourced_behavior_journal_failure_contract {
  // fraktor-added: bound of the restarts in one run.
  pure val MAX_RESTARTS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:120
  type Strategy = StopByDefault | RestartWithBackoff

  // fraktor-added: what the actor does, as far as its journal and its watchers can tell.
  type Phase = Recovering | Running | Writing | Stopped

  // fraktor-added: one record. The numbers count the signals RecoveryCompleted, PreRestart, and PostStop.
  type State = { strategy: Strategy, phase: Phase, recovered: int, restarted: int, stopped: int }

  // fraktor-added: the input that a replay gives to the actor. The first one names the strategy.
  type Action = StartDefault | StartBackoff | Recover | FailRecovery | Write | Confirm | FailWrite | RejectWrite | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-251
  pure def started(strategy: Strategy): State =
    { strategy: strategy, phase: Recovering, recovered: 0, restarted: 0, stopped: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:190-251
  pure def restart(s: State): State = { ...s, phase: Recovering, restarted: s.restarted + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:253
  pure def afterJournalFailure(s: State): State = match s.strategy {
    | StopByDefault => { ...s, phase: Stopped, stopped: s.stopped + 1 }
    | RestartWithBackoff => restart(s)
  }

  // fraktor-added: sets the label and the state of the next step.
  action take(a: Action, s: State): bool = all { lastAction' = a, state' = s }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:120
  action startDefault: bool = take(StartDefault, started(StopByDefault))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:299-301
  action startBackoff: bool = take(StartBackoff, started(RestartWithBackoff))

  // fraktor-added: both strategies start.
  action init: bool = any { startDefault, startBackoff }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-335
  action recover: bool = all {
    state.phase == Recovering,
    take(Recover, { ...state, phase: Running, recovered: state.recovered + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  action failRecovery: bool = all {
    state.phase == Recovering,
    state.restarted < MAX_RESTARTS,
    take(FailRecovery, afterJournalFailure(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:717-729
  action write: bool = all { state.phase == Running, take(Write, { ...state, phase: Writing }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-846
  action confirm: bool = all { state.phase == Writing, take(Confirm, { ...state, phase: Running }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:860-868
  action failWrite: bool = all {
    state.phase == Writing,
    state.restarted < MAX_RESTARTS,
    take(FailWrite, afterJournalFailure(state)),
  }

  // The supervisor inside the behavior does not handle a rejection, so that the one around it does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:850-858
  action rejectWrite: bool = all {
    state.phase == Writing,
    state.restarted < MAX_RESTARTS,
    take(RejectWrite, restart(state)),
  }

  // fraktor-added: nothing happens to a stopped actor any more.
  action rest: bool = all { state.phase == Stopped, take(Rest, state) }

  // fraktor-added: every input that the phase allows.
  action step: bool = any { recover, failRecovery, write, confirm, failWrite, rejectWrite, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:253
  val defaultStops: bool = and {
    lastAction == FailRecovery or lastAction == FailWrite,
    state.strategy == StopByDefault,
  } implies state.phase == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:253
  val backoffNeverStops: bool = state.strategy == RestartWithBackoff implies state.stopped == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:850-858
  val rejectionRestarts: bool = lastAction == RejectWrite implies state.phase == Recovering

  // fraktor-added: PostStop arrives once, and only at a stopped actor.
  val stopsOnce: bool = state.stopped == (if (state.phase == Stopped) 1 else 0)

  // fraktor-added: the joint safety property.
  val invariant: bool = and { defaultStops, backoffNeverStops, rejectionRestarts, stopsOnce }

  // fraktor-added: the default strategy stops the actor when its recovery fails.
  run defaultRecoveryTest = startDefault.then(failRecovery).expect(invariant)

  // fraktor-added: a rejection reaches the supervisor around the behavior.
  run rejectionTest = startDefault.then(recover).then(write).then(rejectWrite).expect(invariant)

  // fraktor-added: the next incarnation writes after a rejection, and its failed write stops the actor.
  run defaultWriteTest = startDefault.then(recover).then(write).then(confirm).then(write).then(rejectWrite)
    .then(recover).then(write).then(failWrite).then(rest).expect(invariant)

  // fraktor-added: the backoff strategy restarts the actor when its recovery fails.
  run backoffRecoveryTest = startBackoff.then(failRecovery).expect(invariant)

  // fraktor-added: the backoff strategy restarts the actor after both failures.
  run backoffTest = startBackoff.then(failRecovery).then(recover).then(write).then(failWrite).then(recover)
    .then(write).then(confirm).expect(invariant)
}
