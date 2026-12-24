// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/actor/Stash.scala:88-91
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:102-111

module restart_stash_overflow_contract {
  var systemAlive: bool
  var restarts: int
  var stashedCount: int
  var preRestartErrors: int
  var uncaughtErrors: int
  var deliveredAfterRestart: int
  var lastAction: str

  action init = all {
    systemAlive' = true,
    restarts' = 0,
    stashedCount' = 0,
    preRestartErrors' = 0,
    uncaughtErrors' = 0,
    deliveredAfterRestart' = 0,
    lastAction' = "init",
  }

  // Send a panicking envelope to the actor, which stashes it.
  action stashPanickingEnvelope = all {
    systemAlive,
    stashedCount == 0,
    systemAlive' = true,
    restarts' = restarts,
    stashedCount' = 1,
    preRestartErrors' = preRestartErrors,
    uncaughtErrors' = uncaughtErrors,
    deliveredAfterRestart' = deliveredAfterRestart,
    lastAction' = "stash_panicking",
  }

  // Fill the 1-slot bounded mailbox and fail receive; fault_recreate catches
  // the unstash overflow panic, logs PreRestartException, and finishes restart.
  action failWithFullMailbox = all {
    systemAlive,
    stashedCount == 1,
    restarts < 3,
    systemAlive' = true,
    restarts' = restarts + 1,
    stashedCount' = 0,
    preRestartErrors' = preRestartErrors + 1,
    uncaughtErrors' = 0,
    deliveredAfterRestart' = deliveredAfterRestart,
    lastAction' = "fail_with_full_mailbox",
  }

  // After a restart, the actor stays alive and handles subsequent normal messages.
  action sendAfterRestart = all {
    systemAlive,
    restarts > 0,
    stashedCount == 0,
    deliveredAfterRestart < 3,
    systemAlive' = true,
    restarts' = restarts,
    stashedCount' = 0,
    preRestartErrors' = preRestartErrors,
    uncaughtErrors' = uncaughtErrors,
    deliveredAfterRestart' = deliveredAfterRestart + 1,
    lastAction' = "send_after_restart",
  }

  action stayIdle = all {
    stashedCount == 0,
    restarts >= 3,
    deliveredAfterRestart >= 3,
    systemAlive' = systemAlive,
    restarts' = restarts,
    stashedCount' = stashedCount,
    preRestartErrors' = preRestartErrors,
    uncaughtErrors' = uncaughtErrors,
    deliveredAfterRestart' = deliveredAfterRestart,
    lastAction' = lastAction,
  }

  action step = any {
    stashPanickingEnvelope,
    failWithFullMailbox,
    sendAfterRestart,
    stayIdle,
  }

  // Negative-control mutant step actions.
  action mutantTerminatesSystemOnUnstashPanic = all {
    systemAlive,
    stashedCount == 1,
    systemAlive' = false,
    restarts' = restarts,
    stashedCount' = 0,
    preRestartErrors' = preRestartErrors,
    uncaughtErrors' = uncaughtErrors + 1,
    deliveredAfterRestart' = deliveredAfterRestart,
    lastAction' = "fail_with_full_mailbox",
  }

  action mutantSkipsPreRestartError = all {
    systemAlive,
    stashedCount == 1,
    systemAlive' = true,
    restarts' = restarts + 1,
    stashedCount' = 0,
    preRestartErrors' = preRestartErrors,
    uncaughtErrors' = 0,
    deliveredAfterRestart' = deliveredAfterRestart,
    lastAction' = "fail_with_full_mailbox",
  }

  action stepMutantTerminatesSystem = any {
    stashPanickingEnvelope,
    mutantTerminatesSystemOnUnstashPanic,
  }

  action stepMutantSkipsPreRestartError = any {
    stashPanickingEnvelope,
    mutantSkipsPreRestartError,
  }

  val inv_system_stays_alive = systemAlive
  val inv_no_uncaught_errors = uncaughtErrors == 0
  val inv_pre_restart_error_logged = restarts == preRestartErrors

  val invariant = all {
    inv_system_stays_alive,
    inv_no_uncaught_errors,
    inv_pre_restart_error_logged,
  }

  run restartStashOverflowRecoveryTest =
    init
      .then(stashPanickingEnvelope).expect(invariant)
      .then(failWithFullMailbox).expect(invariant)
      .then(sendAfterRestart).expect(invariant)

  run mutantTerminatesSystemBreaksInvariantTest =
    init
      .then(stashPanickingEnvelope)
      .then(mutantTerminatesSystemOnUnstashPanic)
      .expect(not(inv_system_stays_alive) and not(inv_no_uncaught_errors))

  run mutantSkipsPreRestartErrorBreaksInvariantTest =
    init
      .then(stashPanickingEnvelope)
      .then(mutantSkipsPreRestartError)
      .expect(not(inv_pre_restart_error_logged))
}
