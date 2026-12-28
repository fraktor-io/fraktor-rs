// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Each step observes a mutable actor after its handler and any lifecycle signals have returned.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AbstractBehavior.scala:46-105, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:45-67, actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:52-91
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1534-1580, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala:244-278, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/BehaviorSpec.scala:468-504
// Differences: Rust lends the context on each call and supports explicit failure results.
// CAUTION (2026-12-27, #3169): Rust requires unique mutable references. Re-entering a borrowed
// instance fails with ReentrantBehaviorBorrowError. A deferred setup can unstash after release.
// See docs/pekko-differences/3169-stateful-mut-behavior.yaml.
module typed_stateful_behavior_contract {
  // fraktor-added: Bound mutations in a single generation.
  pure val MAX_COUNT: int = 3

  // fraktor-added: Bound replacements and restarts.
  pure val MAX_GEN: int = 3

  // fraktor-added: Distinguish construction, delivery and termination.
  type Phase = Unspawned | Running | Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:56-65
  type Strategy = Unsupervised | Resume | Restart | Stop

  // fraktor-added: Observe instance identity, handler state and lifecycle callbacks.
  type State = {
    phase: Phase, strategy: Strategy, gen: int, count: int, borrowed: bool, reentrantRejected: int,
    preRestarts: int, postStops: int, lastSignalCount: int, bareSuperviseRejected: bool, foreignRejected: bool,
  }

  // fraktor-added: Inputs to the replay, including six negative controls.
  type Action = Init | SpawnResume | SpawnRestart | SpawnStop | SpawnUnsupervised | RejectBareSupervise
    | MutateSame | MutateUnhandled | TransitionNew | ReentrantAttempt | FailAfterMutate | StopSelf
    | ShareAttempt | MutantAllowSharing | MutantPoisonBorrow | MutantRestartKeepsState | MutantResumeResetsState | MutantAllowBareSupervise | MutantSkipPostStop

  // fraktor-added: One actor per walk.
  var state: State

  // fraktor-added: Identify the command for the driver.
  var lastAction: Action

  // fraktor-added: No instance or signal yet.
  pure val initial: State = {
    phase: Unspawned, strategy: Unsupervised, gen: 0, count: 0, borrowed: false, reentrantRejected: 0,
    preRestarts: 0, postStops: 0, lastSignalCount: 0, bareSuperviseRejected: false, foreignRejected: false,
  }

  // fraktor-added: Record one command and its result.
  action record(cmd: Action, result: State): bool = all { lastAction' = cmd, state' = result }

  // fraktor-added: Start each walk without an actor.
  action init: bool = record(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:33-41
  action spawn(strategy: Strategy, cmd: Action): bool = all {
    state.phase == Unspawned,
    record(cmd, { ...state, phase: Running, strategy: strategy, gen: 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1534-1555
  action rejectBareSupervise: bool = all {
    state.phase == Unspawned, not(state.bareSuperviseRejected),
    record(RejectBareSupervise, { ...state, bareSuperviseRejected: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AbstractBehavior.scala:55-64
  action mutateSame: bool = all {
    state.phase == Running, state.count < MAX_COUNT,
    record(MutateSame, { ...state, count: state.count + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:60-66
  action mutateUnhandled: bool = all {
    state.phase == Running, state.count < MAX_COUNT,
    record(MutateUnhandled, { ...state, count: state.count + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AbstractBehavior.scala:30-39
  action transitionNew: bool = all {
    state.phase == Running, state.gen < MAX_GEN,
    record(TransitionNew, { ...state, gen: state.gen + 1, count: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala:244-278
  // A second actor runs the same instance after the owner has received a message.
  action shareAttempt: bool = all {
    state.phase == Running, state.strategy == Unsupervised, state.count > 0, not(state.foreignRejected),
    record(ShareAttempt, { ...state, foreignRejected: true }),
  }

  // fraktor-added: Nested dispatch fails while the outer handler owns the borrow.
  action reentrantAttempt: bool = all {
    state.phase == Running,
    record(ReentrantAttempt, { ...state, reentrantRejected: state.reentrantRejected + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:68-91
  action stopSelf: bool = all {
    state.phase == Running,
    record(StopSelf, { ...state, phase: Stopped, postStops: state.postStops + 1, lastSignalCount: state.count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:321-353
  action failAfterMutate: bool = all {
    state.phase == Running, state.count < MAX_COUNT,
    state.strategy != Restart or state.gen < MAX_GEN,
    val changed = state.count + 1
    record(FailAfterMutate,
      if (state.strategy == Resume) { ...state, count: changed }
      else if (state.strategy == Restart)
        { ...state, count: 0, gen: state.gen + 1, preRestarts: state.preRestarts + 1, lastSignalCount: changed }
      else { ...state, phase: Stopped, count: changed, postStops: state.postStops + 1, lastSignalCount: changed }),
  }

  // fraktor-added: All legal choices, ending at actor termination.
  action step: bool = any {
    spawn(Resume, SpawnResume), spawn(Restart, SpawnRestart), spawn(Stop, SpawnStop),
    spawn(Unsupervised, SpawnUnsupervised), rejectBareSupervise, mutateSame, mutateUnhandled,
    transitionNew, reentrantAttempt, shareAttempt, failAfterMutate, stopSelf,
  }

  // fraktor-added: A second actor can mutate the owner's count without a context check.
  action mutantAllowSharing: bool =
    record(MutantAllowSharing, { ...state, count: state.count + 1, foreignRejected: false })

  // fraktor-added: Negative control for PoisonBorrow.
  action mutantPoisonBorrow: bool = record(MutantPoisonBorrow, { ...state, count: state.count + 1, borrowed: true })

  // fraktor-added: Negative control for RestartKeepsState.
  action mutantRestartKeepsState: bool = record(MutantRestartKeepsState, { ...state, count: state.count + 1, preRestarts: 1, lastSignalCount: state.count + 1 })

  // fraktor-added: Negative control for ResumeResetsState.
  action mutantResumeResetsState: bool = record(MutantResumeResetsState, { ...state, count: 0 })

  // fraktor-added: Negative control for AllowBareSupervise.
  action mutantAllowBareSupervise: bool = record(MutantAllowBareSupervise, { ...state, bareSuperviseRejected: false })

  // fraktor-added: Negative control for SkipPostStop.
  action mutantSkipPostStop: bool = record(MutantSkipPostStop, { ...state, phase: Stopped })

  // fraktor-added: A failed or successful call must release its borrow.
  val borrowReleasedAtQuiescence: bool = not(state.borrowed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/Behaviors.scala:68-91
  val stoppedReceivedPostStop: bool = (state.phase == Stopped) implies (state.postStops == 1 and state.lastSignalCount == state.count)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:48-54
  val restartFreshCount: bool =
    (state.strategy == Restart and Set(FailAfterMutate, MutantRestartKeepsState).contains(lastAction))
      implies (state.count == 0 and state.preRestarts > 0 and state.lastSignalCount > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  val resumeRetainsMutation: bool =
    (state.strategy == Resume and Set(FailAfterMutate, MutantResumeResetsState).contains(lastAction))
      implies (state.count > 0 and state.preRestarts == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AbstractBehavior.scala:82-104
  val onlyOwnerCanRun: bool =
    Set(ShareAttempt, MutantAllowSharing).contains(lastAction) implies state.foreignRejected

  // fraktor-added: Conjunction of the observable guarantees.
  val invariant: bool = and {
    onlyOwnerCanRun, borrowReleasedAtQuiescence, stoppedReceivedPostStop, restartFreshCount, resumeRetainsMutation,
    state.count >= 0, state.gen >= 0,
    Set(RejectBareSupervise, MutantAllowBareSupervise).contains(lastAction) implies state.bareSuperviseRejected,
  }

  // fraktor-added: Replay witness for resumeRetainsStateAndClearsBorrow.
  run resumeRetainsStateAndClearsBorrowTest = init.then(spawn(Resume, SpawnResume)).then(mutateSame).then(failAfterMutate).then(mutateSame)
    .expect(state.gen == 1 and state.count == 3 and invariant)

  // fraktor-added: Replay witness for restartDeliversPreRestartAndResetsState.
  run restartDeliversPreRestartAndResetsStateTest = init.then(spawn(Restart, SpawnRestart))
    .then(mutateSame).then(reentrantAttempt).then(failAfterMutate)
    .expect(state.reentrantRejected == 1 and state.gen == 2 and state.count == 0 and state.lastSignalCount == 2 and invariant)

  // fraktor-added: Replay witness for stopDeliversPostStopWithMutatedState.
  run stopDeliversPostStopWithMutatedStateTest = init.then(spawn(Stop, SpawnStop))
    .then(mutateSame).then(reentrantAttempt).then(failAfterMutate)
    .expect(state.reentrantRejected == 1 and state.phase == Stopped and state.lastSignalCount == 2 and invariant)

  // fraktor-added: Replay witness for unsupervisedFailure.
  run unsupervisedFailureTest = init.then(spawn(Unsupervised, SpawnUnsupervised)).then(failAfterMutate)
    .expect(state.phase == Stopped and state.lastSignalCount == 1 and invariant)

  // fraktor-added: Replay witness for reentrantRejectsAndPreservesOuterBorrow.
  run reentrantRejectsAndPreservesOuterBorrowTest = init.then(spawn(Unsupervised, SpawnUnsupervised)).then(reentrantAttempt).then(mutateSame).then(stopSelf)
    .expect(state.reentrantRejected == 1 and state.lastSignalCount == 1 and invariant)

  // fraktor-added: Replay witness for transitionAndUnhandled.
  run transitionAndUnhandledTest = init.then(spawn(Restart, SpawnRestart)).then(mutateUnhandled).then(transitionNew).then(mutateSame)
    .expect(state.gen == 2 and state.count == 1 and invariant)

  // fraktor-added: Replay witness for bareSuperviseRejected.
  run bareSuperviseRejectedTest = init.then(rejectBareSupervise)
    .expect(state.bareSuperviseRejected and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorThreadSpec.scala:244-278
  run sharingPreservesOwnerTest = init.then(spawn(Unsupervised, SpawnUnsupervised))
    .then(mutateSame).then(shareAttempt).then(mutateSame)
    .expect(state.foreignRejected and state.count == 2 and state.gen == 1 and invariant)

  // fraktor-added: A supervisor for another failure type leaves the nested borrow error to the caller.
  run supervisedReentryTest = init.then(spawn(Resume, SpawnResume))
    .then(reentrantAttempt).then(mutateSame).then(failAfterMutate)
    .expect(state.reentrantRejected == 1 and state.count == 2 and state.gen == 1 and invariant)

  // fraktor-added: Dropping the owner check permits cross-actor mutation.
  run mutantAllowSharingTest = init.then(spawn(Unsupervised, SpawnUnsupervised))
    .then(mutateSame).then(mutantAllowSharing)
    .expect(not(invariant))

  // fraktor-added: Replay witness for mutantPoisonBorrow.
  run mutantPoisonBorrowTest = init.then(spawn(Resume, SpawnResume)).then(mutantPoisonBorrow)
    .expect(not(invariant))

  // fraktor-added: Replay witness for mutantRestartKeepsState.
  run mutantRestartKeepsStateTest = init.then(spawn(Restart, SpawnRestart)).then(mutantRestartKeepsState)
    .expect(not(invariant))

  // fraktor-added: Replay witness for mutantResumeResetsState.
  run mutantResumeResetsStateTest = init.then(spawn(Resume, SpawnResume)).then(mutantResumeResetsState)
    .expect(not(invariant))

  // fraktor-added: Replay witness for mutantAllowBareSupervise.
  run mutantAllowBareSuperviseTest = init.then(mutantAllowBareSupervise)
    .expect(not(invariant))

  // fraktor-added: Replay witness for mutantSkipPostStop.
  run mutantSkipPostStopTest = init.then(spawn(Unsupervised, SpawnUnsupervised)).then(mutantSkipPostStop)
    .expect(not(invariant))
}
