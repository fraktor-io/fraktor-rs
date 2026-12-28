// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The end of one client of a multi-node test, as the test sees it: what the test is told when the client
// goes away before it confirms a command, and whether the node of a client that is shut down cleans up.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:245-253, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:300-306, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:351-414, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:515-526, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:284-292, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:308-318
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1165
// spec: no counterpart.
// Differences: none.
//
// The node `a` has the controller. The model follows the node `b`, whose system has a task in its
// coordinated shutdown, and the server of the controller for the connection to `b`.
//
// Left out: a command that comes while another one waits, which the server drops, and the exit of a
// process. `remote_testconductor_client_startup_contract.qnt` has the start of a client, and
// `remote_testconductor_barrier_contract.qnt` the barriers that a client leaves behind.
module remote_testconductor_client_end_contract {
  // What the last command has returned.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:393-407
  type Answer = NotAsked | Awaited | Confirmed | Disconnected

  // `serverRuns` is the server for the connection to `b`, and `cleanedUp` whether the coordinated
  // shutdown of `b` has run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:351-414
  type State = { answer: Answer, serverRuns: bool, cleanedUp: bool }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:374-378
  pure val initial: State = { answer: NotAsked, serverRuns: true, cleanedUp: false }

  // The server tells whoever waits, and stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:361-372
  pure def lostIn(s: State): State =
    { ...s, answer: if (s.answer == Awaited) Disconnected else s.answer, serverRuns: false }

  // The client stops before it confirms its end, and for this command that is a confirmation.
  // Also Player.scala:286-291.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:245-253
  pure def shutDownIn(s: State, cleanedUp: bool): State =
    { ...lostIn(s), answer: Confirmed, cleanedUp: cleanedUp }

  // The server lets one command wait at a time.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:405-410
  pure def takesCommands(s: State): bool = s.serverRuns and s.answer != Awaited

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:374-378
  action init: bool = state' = initial

  // `a` tells `b` to blackhole a connection, which `b` confirms.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:393-407
  action command: bool = all {
    takesCommands(state),
    state' = { ...state, answer: Confirmed },
  }

  // `a` tells `b` to disconnect, which `b` ignores.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:284-286
  action ignoredCommand: bool = all {
    takesCommands(state),
    state' = { ...state, answer: Awaited },
  }

  // The node `b` crashes, which closes the connection.
  // Also lines 361-372 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:300-306
  action lose: bool = all {
    state.serverRuns,
    state' = lostIn(state),
  }

  // Also ActorSystem.scala:1120-1130.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:287-289
  action shutdown: bool = all {
    takesCommands(state),
    state' = shutDownIn(state, true),
  }

  // Also ActorSystem.scala:1156-1165.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:290-292
  action shutdownWithAbort: bool = all {
    takesCommands(state),
    state' = shutDownIn(state, false),
  }

  // fraktor-added: nothing changes once `b` has gone.
  action rest: bool = all { not(state.serverRuns), state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { command, ignoredCommand, lose, shutdown, shutdownWithAbort, rest }

  // fraktor-added: negative control, a server that does not tell who waits that the client has gone.
  action mutantForgetsRequester: bool = all {
    state.serverRuns,
    state.answer == Awaited,
    state' = { ...state, serverRuns: false },
  }

  // fraktor-added: next-state relation with `mutantForgetsRequester`.
  action mutantForgetsRequesterStep: bool = any { command, ignoredCommand, mutantForgetsRequester, rest }

  // fraktor-added: negative control, a server that outlives its connection.
  action mutantServerOutlivesClient: bool = all {
    state.serverRuns,
    state.answer == Awaited,
    state' = { ...lostIn(state), serverRuns: true },
  }

  // fraktor-added: next-state relation with `mutantServerOutlivesClient`.
  action mutantServerOutlivesClientStep: bool = any {
    all { state.answer != Disconnected, command },
    all { state.answer != Disconnected, ignoredCommand },
    mutantServerOutlivesClient,
    all { state.answer == Disconnected, state' = state },
  }

  // fraktor-added: negative control, a node that cleans up although it aborts.
  action mutantAbortCleansUp: bool = all {
    takesCommands(state),
    state' = shutDownIn(state, true),
  }

  // fraktor-added: next-state relation with `mutantAbortCleansUp`.
  action mutantAbortCleansUpStep: bool = any { command, mutantAbortCleansUp, rest }

  // fraktor-added: negative control, a node that shuts down as if it aborted.
  action mutantShutdownSkipsCleanUp: bool = all {
    takesCommands(state),
    state' = shutDownIn(state, false),
  }

  // fraktor-added: next-state relation with `mutantShutdownSkipsCleanUp`.
  action mutantShutdownSkipsCleanUpStep: bool = any { command, mutantShutdownSkipsCleanUp, rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:361-366
  val lossIsTold: bool = and {
    state.answer == Awaited implies state.serverRuns,
    state.answer == Disconnected implies not(state.serverRuns),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:287-292
  val onlyAShutdownCleansUp: bool =
    state.cleanedUp implies not(state.serverRuns) and state.answer == Confirmed

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { lossIsTold, onlyAShutdownCleansUp }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:361-372
  run lossFailsTheCommandTest = init
    .then(ignoredCommand).expect(state.answer == Awaited and state.serverRuns and invariant)
    .then(lose).expect(state.answer == Disconnected and not(state.serverRuns) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:365
  run lossWithoutACommandTest = init
    .then(command)
    .then(lose).expect(state.answer == Confirmed and not(state.serverRuns) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:245-253
  run shutdownIsConfirmedTest = init
    .then(shutdown)
    .expect(state == { answer: Confirmed, serverRuns: false, cleanedUp: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:290-292
  run abortDoesNotCleanUpTest = init
    .then(shutdownWithAbort)
    .expect(state == { answer: Confirmed, serverRuns: false, cleanedUp: false } and invariant)

  // fraktor-added: the negative controls of a loss break the rules of the contract.
  run mutantsOfALossBreakTheRulesTest = init
    .then(ignoredCommand)
    .then(mutantForgetsRequester).expect(not(lossIsTold))
    .then(init)
    .then(ignoredCommand)
    .then(mutantServerOutlivesClient).expect(not(lossIsTold))
}
