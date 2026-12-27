// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What follows when a callback of a persistent actor throws during its recovery or after a failed
// write, under a supervisor that resumes the actor (#3196): whether the actor stops, whether the
// supervisor learns of the failure, and whether the next actor gets the recovery permit.
//
// Two actors share a recovery limit of one, so a permit that is lost leaves the second one waiting.
// Every callback throws only here. persistence_classic_eventsourced_contract.qnt has the handlers and
// the commands that throw, and recovery_permitter_contract.qnt the order of the permits.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:771-829, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
// spec: persistence/src/test/scala/org/apache/pekko/persistence/RecoveryPermitterSpec.scala:193-237
// Differences: none.
module persistence_panicking_hooks_contract {
  // fraktor-added: one actor that recovers and one that waits for its permit.
  pure val ACTORS = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:606-624
  // fraktor-added: a Stranded actor was resumed in the middle of its recovery, which nothing continues.
  type Phase = Waiting | Recovering | Running | Stranded | Stopped

  // fraktor-added: what a replay compares. `failures` counts the decisions of the supervisor.
  type Observed = { phases: int -> Phase, failures: int }

  // fraktor-added: one record. `broken` has the actors whose recovery or write has failed.
  type State = { observed: Observed, broken: Set[int] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | CompleteRecovery({ actor: int })
    | PanicInEvent({ actor: int, hookPanics: bool })
    | FailReplay({ actor: int, hookPanics: bool })
    | PanicInReplaySuccess({ actor: int })
    | PanicInRecoveryCompleted({ actor: int })
    | FailWrite({ actor: int, hookPanics: bool })
    | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala:56-65
  pure val initial: State = {
    observed: { phases: Map(1 -> Recovering, 2 -> Waiting), failures: 0 },
    broken: Set(),
  }

  // fraktor-added: the actors in a phase.
  pure def inPhase(s: State, phase: Phase): Set[int] = ACTORS.filter(a => s.observed.phases.get(a) == phase)

  // fraktor-added: moves an actor, and counts a failure that reaches its supervisor.
  pure def enter(s: State, actor: int, phase: Phase, escapes: bool): State = {
    ...s,
    observed: {
      phases: s.observed.phases.set(actor, phase),
      failures: if (escapes) s.observed.failures + 1 else s.observed.failures,
    },
  }

  // fraktor-added: notes that the recovery or a write of an actor has failed.
  pure def broke(s: State, actor: int): State = { ...s, broken: s.broken.union(Set(actor)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala:78-86
  pure def grantNext(s: State): State = {
    ...s,
    observed: {
      ...s.observed,
      phases: s.observed.phases.keys().mapBy(a =>
        if (s.observed.phases.get(a) == Waiting) Recovering else s.observed.phases.get(a)),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:831-832
  pure def endRecovery(s: State, actor: int, phase: Phase, escapes: bool): State =
    grantNext(enter(s, actor, phase, escapes))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:805-809
  // The stop is in the `finally` of the hook. An exception of the hook goes on to 825-829.
  pure def failedRecovery(s: State, actor: int, hookPanics: bool): State =
    endRecovery(broke(s, actor), actor, Stopped, hookPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-784
  // The exception of `receiveRecover` ends here, and the supervisor does not see it.
  pure def panickedEvent(s: State, actor: int, hookPanics: bool): State =
    failedRecovery(s, actor, hookPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:825-829
  // `onReplaySuccess` (790) throws before the state changes.
  pure def panickedReplaySuccess(s: State, actor: int): State =
    endRecovery(s, actor, Stranded, true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:795-803
  // The `finally` changes to the state that handles commands, and 825-829 returns the permit.
  pure def panickedRecoveryCompleted(s: State, actor: int): State =
    endRecovery(s, actor, Running, true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  pure def failedWrite(s: State, actor: int, hookPanics: bool): State =
    enter(broke(s, actor), actor, Stopped, hookPanics)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala:56-65
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-804
  action completeRecovery(actor: int): bool = all {
    state.observed.phases.get(actor) == Recovering,
    state' = endRecovery(state, actor, Running, false),
    lastAction' = CompleteRecovery({ actor: actor }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-784
  action panicInEvent(actor: int, hookPanics: bool): bool = all {
    state.observed.phases.get(actor) == Recovering,
    state' = panickedEvent(state, actor, hookPanics),
    lastAction' = PanicInEvent({ actor: actor, hookPanics: hookPanics }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:805-809
  action failReplay(actor: int, hookPanics: bool): bool = all {
    state.observed.phases.get(actor) == Recovering,
    state' = failedRecovery(state, actor, hookPanics),
    lastAction' = FailReplay({ actor: actor, hookPanics: hookPanics }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-790
  action panicInReplaySuccess(actor: int): bool = all {
    state.observed.phases.get(actor) == Recovering,
    state' = panickedReplaySuccess(state, actor),
    lastAction' = PanicInReplaySuccess({ actor: actor }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:795-803
  action panicInRecoveryCompleted(actor: int): bool = all {
    state.observed.phases.get(actor) == Recovering,
    state' = panickedRecoveryCompleted(state, actor),
    lastAction' = PanicInRecoveryCompleted({ actor: actor }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  action failWrite(actor: int, hookPanics: bool): bool = all {
    state.observed.phases.get(actor) == Running,
    state' = failedWrite(state, actor, hookPanics),
    lastAction' = FailWrite({ actor: actor, hookPanics: hookPanics }),
  }

  // fraktor-added: keeps the model from a dead end when no actor can take a step.
  action rest: bool = all {
    ACTORS.forall(a => Set(Stranded, Stopped).contains(state.observed.phases.get(a))),
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet actor = oneOf(ACTORS)
    nondet hookPanics = oneOf(Set(true, false))
    any {
      completeRecovery(actor),
      panicInEvent(actor, hookPanics),
      failReplay(actor, hookPanics),
      panicInReplaySuccess(actor),
      panicInRecoveryCompleted(actor),
      failWrite(actor, hookPanics),
      rest,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala:56-65
  val oneRecoversAtATime: bool = inPhase(state, Recovering).size() <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:825-829
  // An actor waits only while another one holds the permit.
  val noPermitIsLost: bool =
    inPhase(state, Waiting).size() > 0 implies inPhase(state, Recovering).size() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:150-160
  // An actor stops after a failed recovery and after a failed write, also when its hook throws.
  val brokenActorsStop: bool = state.broken.subseteq(inPhase(state, Stopped))

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and { oneRecoversAtATime, noPermitIsLost, brokenActorsStop }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-784
  run panicInEventStopsTheActorTest = init
    .then(panicInEvent(1, false))
    .expect(state.observed == { phases: Map(1 -> Stopped, 2 -> Recovering), failures: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-784
  run panicInEventAndRecoveryFailureStopsTheActorTest = init
    .then(panicInEvent(1, true))
    .expect(state.observed == { phases: Map(1 -> Stopped, 2 -> Recovering), failures: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:805-809
  run panicInRecoveryFailureStopsTheActorTest = init
    .then(failReplay(1, true))
    .expect(state.observed == { phases: Map(1 -> Stopped, 2 -> Recovering), failures: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:825-829
  run panicInReplaySuccessReturnsThePermitTest = init
    .then(panicInReplaySuccess(1))
    .expect(state.observed == { phases: Map(1 -> Stranded, 2 -> Recovering), failures: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:795-803
  // The write shows that the resumed actor handles commands.
  run panicInRecoveryCompletedReturnsThePermitTest = init
    .then(panicInRecoveryCompleted(1))
    .expect(state.observed == { phases: Map(1 -> Running, 2 -> Recovering), failures: 1 })
    .then(failWrite(1, false))
    .expect(state.observed == { phases: Map(1 -> Stopped, 2 -> Recovering), failures: 1 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  run panicInPersistFailureStopsTheActorTest = init
    .then(completeRecovery(1))
    .then(failWrite(1, true))
    .expect(state.observed == { phases: Map(1 -> Stopped, 2 -> Recovering), failures: 1 } and invariant)
}
