// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The system actor that holds the end of the actor system back until the remote daemon has
// stopped its children and the remote transport has shut down, in this order.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:57-108, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:338-381, actor/src/main/scala/org/apache/pekko/actor/FSM.scala:766-772
// spec: no counterpart.
// Differences: none.
//
// Pekko declares `Finished` (:65) and never enters it. Here it stands for the stopped actor.
//
// Left out: a termination hook that does not come from the system guardian, and a result of the
// shutdown that does not come from the transport.
module remoting_terminator_contract {
  // fraktor-added: bound of the unexpected messages in one run of the model.
  pure val MAX_WARNINGS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:60-65
  type Phase = Uninitialized | Idle | WaitDaemonShutdown | WaitTransportShutdown | Finished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:345-377
  type System = Up | Stopping | Ended

  // fraktor-added: what the guardian, the daemon, the transport and the log have seen.
  type State = {
    phase: Phase,
    system: System,
    // The provider has handed over the transport and the daemon.
    installed: bool,
    registrations: int,
    daemonHooks: int,
    // The daemon has answered its hook.
    daemonAnswered: bool,
    transportShutdowns: int,
    hookDones: int,
    warnings: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:73
  pure val initial: State = {
    phase: Uninitialized, system: Up, installed: false, registrations: 0, daemonHooks: 0,
    daemonAnswered: false, transportShutdowns: 0, hookDones: 0, warnings: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:766-772
  pure def unhandled(s: State): State = { ...s, warnings: s.warnings + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:75-79
  pure def installedIn(s: State): State =
    if (s.phase == Uninitialized) { ...s, phase: Idle, installed: true, registrations: s.registrations + 1 }
    else unhandled(s)

  // The guardian sends `TerminationHook` to a registered hook only. Without one it stops at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:81-86
  pure def toldToEnd(s: State): State =
    if (s.phase == Idle) { ...s, phase: WaitDaemonShutdown, system: Stopping, daemonHooks: s.daemonHooks + 1 }
    else { ...s, phase: Finished, system: Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:89-94
  pure def answered(s: State): State =
    if (s.phase == WaitDaemonShutdown)
      { ...s, phase: WaitTransportShutdown, daemonAnswered: true, transportShutdowns: s.transportShutdowns + 1 }
    else unhandled(s)

  // The guardian stops as soon as its only hook is done.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:96-106
  pure def transportEnded(s: State): State =
    { ...s, phase: Finished, system: Ended, hookDones: s.hookDones + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:73
  action init: bool = state' = initial

  // The provider sends `Internals`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:250-269
  action receiveInternals: bool = all {
    state.system != Ended,
    state.phase == Uninitialized or state.warnings < MAX_WARNINGS,
    state' = installedIn(state),
  }

  // `ActorSystem.terminate()` stops `/user`, and the guardian of `/system` calls its hooks.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:346-352
  action terminateSystem: bool = all {
    state.system == Up,
    state' = toldToEnd(state),
  }

  // `TerminationHookDone` arrives, whether the terminator waits for it or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:90-93
  action daemonAnswers: bool = all {
    state.system != Ended,
    state.phase == WaitDaemonShutdown or state.warnings < MAX_WARNINGS,
    state' = answered(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:97-100
  action transportCompletes: bool = all {
    state.phase == WaitTransportShutdown,
    state' = transportEnded(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:102-105
  action transportFails: bool = all {
    state.phase == WaitTransportShutdown,
    state' = transportEnded(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { receiveInternals, terminateSystem, daemonAnswers, transportCompletes, transportFails }

  // fraktor-added: negative control, a terminator that registers its hook when it starts.
  action mutantRegisterBeforeInternals: bool = state' = { ...initial, registrations: 1 }

  // fraktor-added: negative control, a transport that shuts down while the daemon still stops its children.
  action mutantFlushBeforeDaemonDone: bool = all {
    state.system == Up,
    state' = if (state.phase == Idle)
      { ...toldToEnd(state), phase: WaitTransportShutdown, transportShutdowns: 1 } else toldToEnd(state),
  }

  // fraktor-added: next-state relation with `mutantFlushBeforeDaemonDone`.
  action mutantFlushStep: bool =
    any { receiveInternals, mutantFlushBeforeDaemonDone, daemonAnswers, transportCompletes, transportFails }

  // fraktor-added: negative control, a failed shutdown of the transport that keeps the answer to the guardian back.
  action mutantDropHookDoneOnFailure: bool = all {
    state.phase == WaitTransportShutdown,
    state' = { ...transportEnded(state), hookDones: state.hookDones },
  }

  // fraktor-added: next-state relation with `mutantDropHookDoneOnFailure`.
  action mutantDropStep: bool =
    any { receiveInternals, terminateSystem, daemonAnswers, transportCompletes, mutantDropHookDoneOnFailure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:76-78
  val registersWithInternalsOnly: bool = state.registrations == (if (state.installed) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:81-94
  val transportWaitsForDaemon: bool = and {
    state.transportShutdowns <= state.daemonHooks,
    state.transportShutdowns == (if (state.daemonAnswered) 1 else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:96-106
  val systemWaitsForTransport: bool = and {
    state.system == Ended implies state.hookDones == state.registrations,
    state.hookDones <= state.transportShutdowns,
  }

  // fraktor-added: the phase tells how far the shutdown has come.
  val phaseMatchesProgress: bool = match state.phase {
    | Uninitialized => state.system == Up and not(state.installed)
    | Idle => state.system == Up and state.daemonHooks == 0
    | WaitDaemonShutdown => state.system == Stopping and state.daemonHooks == 1 and state.transportShutdowns == 0
    | WaitTransportShutdown => state.system == Stopping and state.transportShutdowns == 1 and state.hookDones == 0
    | Finished => state.system == Ended
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    registersWithInternalsOnly,
    transportWaitsForDaemon,
    systemWaitsForTransport,
    phaseMatchesProgress,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:75-100
  run shutsDownInOrderTest = init
    .then(receiveInternals).expect(state.phase == Idle and state.registrations == 1 and invariant)
    .then(terminateSystem).expect(state.daemonHooks == 1 and state.transportShutdowns == 0 and invariant)
    .then(daemonAnswers).expect(state.transportShutdowns == 1 and state.system == Stopping and invariant)
    .then(transportCompletes).expect(state.hookDones == 1 and state.system == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:102-105
  run failedTransportReleasesTheSystemTest = init
    .then(receiveInternals).then(terminateSystem).then(daemonAnswers).then(transportFails)
    .expect(state.hookDones == 1 and state.system == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:766-772
  run unexpectedMessagesChangeNothingTest = init
    .then(daemonAnswers).expect(state.phase == Uninitialized and state.warnings == 1 and invariant)
    .then(receiveInternals).then(receiveInternals)
    .expect(state.phase == Idle and state.registrations == 1 and state.warnings == 2 and invariant)

  // Without a registered hook the guardian does not wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:373-377
  run endsWithoutInternalsTest = init
    .then(terminateSystem).expect(state.system == Ended and state.daemonHooks == 0 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantRegisterTest = mutantRegisterBeforeInternals.expect(not(invariant))

  // fraktor-added: each negative control breaks the invariant.
  run mutantFlushTest = init.then(receiveInternals).then(mutantFlushBeforeDaemonDone).expect(not(invariant))

  // fraktor-added: each negative control breaks the invariant.
  run mutantDropTest = init
    .then(receiveInternals).then(terminateSystem).then(daemonAnswers).then(mutantDropHookDoneOnFailure)
    .expect(not(invariant))
}
