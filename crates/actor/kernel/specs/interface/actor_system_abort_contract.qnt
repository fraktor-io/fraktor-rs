// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The two ways to end an actor system, as a task of its coordinated shutdown sees them: `terminate`
// runs the task and waits for it, and `abort` ends the system without it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1165, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:264-269, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-778
// spec: no counterpart.
// Differences: none.
//
// The system has one task in the first phase, which holds the shutdown until the test lets it end. No
// phase times out. A step lets the system do all that it can do.
//
// Left out: children on other nodes, which an aborting system does not wait for
// (`dungeon/FaultHandling.scala:190-196`), and other reasons for a coordinated shutdown, which
// `coordinated_shutdown_system_contract.qnt` has.
module actor_system_abort_contract {
  // What the task and `whenTerminated` have shown so far.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  type Seen = { cleansUp: bool, ended: bool }

  // `runByTerminate` is `run-by-actor-system-terminate`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1154
  type State = { runByTerminate: bool, aborting: bool, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1154
  pure def running(runByTerminate: bool): State =
    { runByTerminate: runByTerminate, aborting: false, seen: { cleansUp: false, ended: false } }

  // Whether the end of the system goes over its coordinated shutdown.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1122
  pure def runsShutdown(runByTerminate: bool, aborting: bool): bool = runByTerminate and not(aborting)

  // A coordinated shutdown runs once, so a second call changes nothing.
  // Also CoordinatedShutdown.scala:715-716.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  pure def terminatedIn(s: State): State =
    if (runsShutdown(s.runByTerminate, s.aborting)) { ...s, seen: { ...s.seen, cleansUp: true } }
    else { ...s, seen: { ...s.seen, ended: true } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1162-1165
  pure def abortedIn(s: State): State = terminatedIn({ ...s, aborting: true })

  // fraktor-added: the start of a named run.
  action initWith(runByTerminate: bool): bool = state' = running(runByTerminate)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1118-1154
  action init: bool = {
    nondet runByTerminate = Set(true, false).oneOf()
    initWith(runByTerminate)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  action terminate: bool = state' = terminatedIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1162-1165
  action abort: bool = state' = abortedIn(state)

  // Both calls come before the system does anything.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1165
  action abortThenTerminate: bool = state' = terminatedIn(abortedIn(state))

  // The task ends, and the last phase ends the system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:264-269
  action finishTask: bool = all {
    state.seen.cleansUp,
    not(state.seen.ended),
    state' = { ...state, seen: { ...state.seen, ended: true } },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { terminate, abort, abortThenTerminate, finishTask }

  // fraktor-added: negative control, a system that aborts as it terminates.
  action mutantAbortRunsShutdown: bool = all {
    state.runByTerminate,
    not(state.seen.cleansUp),
    not(state.seen.ended),
    state' = { ...state, seen: { ...state.seen, cleansUp: true } },
  }

  // fraktor-added: next-state relation with `mutantAbortRunsShutdown`.
  action mutantAbortRunsShutdownStep: bool = any { terminate, finishTask, mutantAbortRunsShutdown }

  // fraktor-added: negative control, a system that aborts only after a shutdown that runs already.
  action mutantAbortWaitsForShutdown: bool = all {
    state.seen.cleansUp,
    not(state.seen.ended),
    state' = { ...state, aborting: true },
  }

  // fraktor-added: next-state relation with `mutantAbortWaitsForShutdown`.
  action mutantAbortWaitsForShutdownStep: bool = any { terminate, mutantAbortWaitsForShutdown }

  // fraktor-added: negative control, a system that forgets that it aborts when it is told to terminate.
  action mutantTerminateForgetsAbort: bool = all {
    state.runByTerminate,
    not(state.seen.cleansUp),
    not(state.seen.ended),
    state' = { ...state, aborting: true, seen: { cleansUp: true, ended: true } },
  }

  // fraktor-added: next-state relation with `mutantTerminateForgetsAbort`.
  action mutantTerminateForgetsAbortStep: bool = any { terminate, finishTask, mutantTerminateForgetsAbort }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1122
  val onlyTerminateCleansUp: bool = state.seen.cleansUp implies state.runByTerminate

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1162-1165
  val abortEnds: bool = state.aborting implies state.seen.ended

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { onlyTerminateCleansUp, abortEnds }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  run terminateWaitsForTheTaskTest = initWith(true)
    .then(terminate).expect(state.seen == { cleansUp: true, ended: false } and invariant)
    .then(finishTask).expect(state.seen == { cleansUp: true, ended: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1131-1133
  run terminateWithoutShutdownTest = initWith(false)
    .then(terminate).expect(state.seen == { cleansUp: false, ended: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1156-1165
  run abortDoesNotCleanUpTest = initWith(true)
    .then(abort).expect(state.seen == { cleansUp: false, ended: true } and invariant)
    .then(terminate).expect(state.seen == { cleansUp: false, ended: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1156-1165
  run abortDoesNotWaitForTheTaskTest = initWith(true)
    .then(terminate)
    .then(abort).expect(state.seen == { cleansUp: true, ended: true } and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest = initWith(true)
    .then(mutantAbortRunsShutdown).expect(state.seen != abortedIn(running(true)).seen)
    .then(initWith(true))
    .then(mutantTerminateForgetsAbort).expect(state.seen != terminatedIn(abortedIn(running(true))).seen)
    .then(initWith(true))
    .then(terminate)
    .then(mutantAbortWaitsForShutdown).expect(not(abortEnds))
}
