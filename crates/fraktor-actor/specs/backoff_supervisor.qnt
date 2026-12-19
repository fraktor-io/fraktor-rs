// spec-kind: interface
// backoff_supervisor (crates/fraktor-actor-kernel/src/kernel/pattern/backoff/on_stop_supervisor.rs,
// crates/fraktor-actor-kernel/src/kernel/pattern/backoff/on_restart_supervisor.rs).
//
// Models the state machine and message ordering of Pekko v2.0.0's
// BackoffOnStopSupervisor and BackoffOnRestartSupervisor with 1:1 observable
// transitions replayed against the real kernel implementation:
// - child lifecycle (start, stop, failure-induced stop and delayed restart)
// - restartCount updates, maxNrOfRetries enforcement, and AutoReset / ManualReset
// - custom supervisor strategies (default, stopping, resume) in on_stop and on_failure
// - finalStopMessage handling while child is running vs stopped
// - message routing while child is alive vs stopped (reply vs handler forwarding)
// - child-to-parent message forwarding via ActorContext::parent
module backoff_supervisor {
  var mode: str
  var resetMode: str
  var maxRetries: int
  var stoppedHandling: str
  var strategy: str
  var supervisorAlive: bool
  var childAlive: bool
  var childGen: int
  var restartCount: int
  var strategyRestartCount: int
  var pendingStartChild: bool
  var pendingResetCount: int
  var finalStopReceived: bool
  var lastReply: str
  var lastAction: str

  action initConfig(m: str, rm: str, maxR: int, sh: str, strat: str): bool = all {
    mode' = m,
    resetMode' = rm,
    maxRetries' = maxR,
    stoppedHandling' = sh,
    strategy' = strat,
    supervisorAlive' = true,
    childAlive' = true,
    childGen' = 1,
    restartCount' = 0,
    strategyRestartCount' = 0,
    pendingStartChild' = false,
    pendingResetCount' = -1,
    finalStopReceived' = false,
    lastReply' = "none",
    lastAction' = "init",
  }

  action init = {
    nondet m = Set("on_stop", "on_failure").oneOf()
    nondet rm = Set("auto", "manual").oneOf()
    nondet maxR = Set(-1, 2).oneOf()
    nondet sh = Set("reply", "handler").oneOf()
    nondet strat = Set("default", "stopping", "resume").oneOf()
    initConfig(m, rm, maxR, sh, strat)
  }

  action childStops: bool = all {
    supervisorAlive,
    childAlive,
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    childGen' = childGen,
    strategyRestartCount' = 0,
    pendingResetCount' = pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = lastReply,
    lastAction' = "childStops",
    if (mode == "on_stop") {
      if (finalStopReceived) all {
        supervisorAlive' = false,
        childAlive' = false,
        restartCount' = restartCount,
        pendingStartChild' = false,
      } else if (maxRetries == -1 or restartCount + 1 <= maxRetries) all {
        supervisorAlive' = true,
        childAlive' = false,
        restartCount' = restartCount + 1,
        pendingStartChild' = true,
      } else all {
        supervisorAlive' = false,
        childAlive' = false,
        restartCount' = restartCount,
        pendingStartChild' = false,
      }
    } else all {
      supervisorAlive' = false,
      childAlive' = false,
      restartCount' = restartCount,
      pendingStartChild' = false,
    }
  }

  action childFailsRestart: bool = all {
    supervisorAlive,
    childAlive,
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    pendingResetCount' = pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = lastReply,
    lastAction' = "childFailsRestart",
    if (strategy == "resume") all {
      supervisorAlive' = true,
      childAlive' = true,
      childGen' = childGen,
      restartCount' = restartCount,
      strategyRestartCount' = strategyRestartCount,
      pendingStartChild' = false,
    } else if (mode == "on_failure") {
      if (strategy == "stopping") all {
        supervisorAlive' = false,
        childAlive' = false,
        childGen' = childGen,
        restartCount' = restartCount,
        strategyRestartCount' = 0,
        pendingStartChild' = false,
      } else if (maxRetries >= 0 and restartCount + 1 > maxRetries) all {
        supervisorAlive' = false,
        childAlive' = false,
        childGen' = childGen,
        restartCount' = restartCount,
        strategyRestartCount' = 0,
        pendingStartChild' = false,
      } else all {
        supervisorAlive' = true,
        childAlive' = false,
        childGen' = childGen,
        restartCount' = restartCount + 1,
        strategyRestartCount' = 0,
        pendingStartChild' = true,
      }
    } else {
      if (strategy == "stopping" or (maxRetries >= 0 and strategyRestartCount + 1 > maxRetries)) {
        if (finalStopReceived) all {
          supervisorAlive' = false,
          childAlive' = false,
          childGen' = childGen,
          restartCount' = restartCount,
          strategyRestartCount' = 0,
          pendingStartChild' = false,
        } else if (maxRetries == -1 or restartCount + 1 <= maxRetries) all {
          supervisorAlive' = true,
          childAlive' = false,
          childGen' = childGen,
          restartCount' = restartCount + 1,
          strategyRestartCount' = 0,
          pendingStartChild' = true,
        } else all {
          supervisorAlive' = false,
          childAlive' = false,
          childGen' = childGen,
          restartCount' = restartCount,
          strategyRestartCount' = 0,
          pendingStartChild' = false,
        }
      } else all {
        supervisorAlive' = true,
        childAlive' = true,
        childGen' = childGen + 1,
        restartCount' = restartCount,
        strategyRestartCount' = if (maxRetries == -1) 0 else strategyRestartCount + 1,
        pendingStartChild' = false,
      }
    }
  }

  action fireStartChild: bool = all {
    supervisorAlive,
    pendingStartChild,
    not(childAlive),
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    supervisorAlive' = supervisorAlive,
    childAlive' = true,
    childGen' = childGen + 1,
    restartCount' = restartCount,
    strategyRestartCount' = 0,
    pendingStartChild' = false,
    pendingResetCount' = if (resetMode == "auto" and restartCount > 0) restartCount else pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = lastReply,
    lastAction' = "fireStartChild",
  }

  action fireResetRestartCount: bool = all {
    supervisorAlive,
    childAlive,
    pendingResetCount > 0,
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    supervisorAlive' = supervisorAlive,
    childAlive' = childAlive,
    childGen' = childGen,
    restartCount' = if (pendingResetCount == restartCount and restartCount > 0) 0 else restartCount,
    strategyRestartCount' = strategyRestartCount,
    pendingStartChild' = pendingStartChild,
    pendingResetCount' = -1,
    finalStopReceived' = finalStopReceived,
    lastReply' = lastReply,
    lastAction' = "fireResetRestartCount",
  }

  action manualReset: bool = all {
    supervisorAlive,
    resetMode == "manual",
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    supervisorAlive' = supervisorAlive,
    childAlive' = childAlive,
    childGen' = childGen,
    restartCount' = 0,
    strategyRestartCount' = strategyRestartCount,
    pendingStartChild' = pendingStartChild,
    pendingResetCount' = pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = lastReply,
    lastAction' = "manualReset",
  }

  action sendFinalStop: bool = all {
    supervisorAlive,
    mode == "on_stop",
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    childAlive' = childAlive,
    childGen' = childGen,
    restartCount' = restartCount,
    strategyRestartCount' = strategyRestartCount,
    pendingStartChild' = pendingStartChild,
    pendingResetCount' = pendingResetCount,
    lastReply' = lastReply,
    lastAction' = "sendFinalStop",
    if (childAlive) all {
      supervisorAlive' = true,
      finalStopReceived' = true,
    } else all {
      supervisorAlive' = false,
      finalStopReceived' = finalStopReceived,
    }
  }

  action sendUserMessage: bool = all {
    supervisorAlive,
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    supervisorAlive' = supervisorAlive,
    childAlive' = childAlive,
    childGen' = childGen,
    restartCount' = restartCount,
    strategyRestartCount' = strategyRestartCount,
    pendingStartChild' = pendingStartChild,
    pendingResetCount' = pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = if (childAlive) "child" else if (stoppedHandling == "handler") "handler_reply" else "stopped_reply",
    lastAction' = "sendUserMessage",
  }

  action childSendsToParent: bool = all {
    supervisorAlive,
    childAlive,
    mode' = mode,
    resetMode' = resetMode,
    maxRetries' = maxRetries,
    stoppedHandling' = stoppedHandling,
    strategy' = strategy,
    supervisorAlive' = supervisorAlive,
    childAlive' = childAlive,
    childGen' = childGen,
    restartCount' = restartCount,
    strategyRestartCount' = strategyRestartCount,
    pendingStartChild' = pendingStartChild,
    pendingResetCount' = pendingResetCount,
    finalStopReceived' = finalStopReceived,
    lastReply' = "parent_from_supervisor",
    lastAction' = "childSendsToParent",
  }

  action step = any {
    childStops,
    childFailsRestart,
    fireStartChild,
    fireResetRestartCount,
    manualReset,
    sendFinalStop,
    sendUserMessage,
    childSendsToParent,
  }

  val invNoChildWhenSupervisorDead: bool =
    not(supervisorAlive) implies not(childAlive)

  val invRestartCountBounded: bool =
    restartCount >= 0 and (maxRetries == -1 or restartCount <= maxRetries)

  val invStrategyRestartCountBounded: bool =
    strategyRestartCount >= 0 and
      (maxRetries == -1 or strategyRestartCount <= maxRetries) and
      (not(childAlive) implies strategyRestartCount == 0)

  val invFinalStopWhenStoppedTerminates: bool =
    (mode == "on_stop" and finalStopReceived and not(childAlive)) implies not(supervisorAlive)

  val invChildGenMonotonic: bool =
    childGen >= 1

  val invManualResetNeverSchedulesAuto: bool =
    (resetMode == "manual") implies (pendingResetCount == -1)

  val invStoppedHandlingReplyConsistent: bool =
    (lastAction == "sendUserMessage" and not(childAlive)) implies
      (lastReply == (if (stoppedHandling == "handler") "handler_reply" else "stopped_reply"))

  val invChildToParentRequiresAlive: bool =
    (lastAction == "childSendsToParent") implies (lastReply == "parent_from_supervisor")

  val invariant: bool = all {
    invNoChildWhenSupervisorDead,
    invRestartCountBounded,
    invStrategyRestartCountBounded,
    invFinalStopWhenStoppedTerminates,
    invChildGenMonotonic,
    invManualResetNeverSchedulesAuto,
    invStoppedHandlingReplyConsistent,
    invChildToParentRequiresAlive,
  }

  // The runs that the replay drives against the real supervisor
  // (crates/fraktor-actor/tests/backoff_supervisor_mbt_test.rs). The fixtures
  // are written by scripts/quint_run_fixtures.py backoff_supervisor.

  // On stop with an automatic reset: the stopped child is started again after
  // the back-off, the count goes back to zero after the reset window, and the
  // final stop message ends the supervisor with its child.
  run onStopAutoResetTest =
    initConfig("on_stop", "auto", -1, "reply", "default")
      .then(childStops)
      .then(sendUserMessage)
      .then(fireStartChild)
      .then(sendUserMessage)
      .then(fireResetRestartCount)
      .then(sendFinalStop)
      .then(childStops)

  // On stop with a manual reset and two retries: a third stop in a row ends the
  // supervisor.
  run onStopRetryLimitTest =
    initConfig("on_stop", "manual", 2, "reply", "default")
      .then(childStops)
      .then(fireStartChild)
      .then(childStops)
      .then(fireStartChild)
      .then(childStops)

  // On stop with a manual reset: Reset sets the count back to zero, so the
  // limit counts from there.
  run onStopManualResetTest =
    initConfig("on_stop", "manual", 2, "reply", "default")
      .then(childStops)
      .then(fireStartChild)
      .then(manualReset)
      .then(childStops)
      .then(fireStartChild)
      .then(childStops)

  // The final stop message while the child is stopped ends the supervisor.
  run onStopFinalStopWhileStoppedTest =
    initConfig("on_stop", "auto", -1, "reply", "default")
      .then(childStops)
      .then(sendFinalStop)

  // On failure with an automatic reset: a failed child is stopped and started
  // again after the back-off, and the count goes back to zero.
  run onFailureAutoResetTest =
    initConfig("on_failure", "auto", 2, "reply", "default")
      .then(childFailsRestart)
      .then(sendUserMessage)
      .then(fireStartChild)
      .then(fireResetRestartCount)
      .then(childFailsRestart)
      .then(fireStartChild)
      .then(childFailsRestart)
      .then(fireStartChild)
      .then(sendUserMessage)

  // On failure with a manual reset and two retries: a third failure in a row
  // ends the supervisor.
  run onFailureRetryLimitTest =
    initConfig("on_failure", "manual", 2, "reply", "default")
      .then(childFailsRestart)
      .then(fireStartChild)
      .then(childFailsRestart)
      .then(fireStartChild)
      .then(childFailsRestart)

  // On failure, a child that stops on its own ends the supervisor.
  run onFailureChildStopsTest =
    initConfig("on_failure", "auto", -1, "reply", "default")
      .then(childStops)

  // On stop with default stopping strategy, handler while stopped, and parent
  // forwarding: a child failure stops the child and schedules backoff, messages
  // while stopped forward to the handler, and child messages reach the parent.
  run onStopHandlerWhileStoppedAndParentTest =
    initConfig("on_stop", "auto", -1, "handler", "stopping")
      .then(childSendsToParent)
      .then(childFailsRestart)
      .then(sendUserMessage)
      .then(fireStartChild)
      .then(sendUserMessage)
      .then(fireResetRestartCount)

  // On stop with a custom resume supervisor strategy: child failure resumes
  // in place without incrementing childGen or restartCount.
  run onStopCustomResumeStrategyTest =
    initConfig("on_stop", "auto", -1, "reply", "resume")
      .then(childFailsRestart)
      .then(sendUserMessage)

  // On failure with handler while stopped and parent forwarding: child messages
  // reach the parent and messages while stopped forward to the handler.
  run onFailureHandlerWhileStoppedAndParentTest =
    initConfig("on_failure", "auto", 2, "handler", "default")
      .then(childSendsToParent)
      .then(childFailsRestart)
      .then(sendUserMessage)
      .then(fireStartChild)
      .then(sendUserMessage)

  // On failure with a custom stopping supervisor strategy: Stop directive is
  // not translated to backoff restart, so the supervisor terminates.
  run onFailureCustomStoppingStrategyTest =
    initConfig("on_failure", "manual", 2, "reply", "stopping")
      .then(childFailsRestart)

  // On failure with a custom resume supervisor strategy: child failure resumes
  // in place without stopping or restarting.
  run onFailureCustomResumeStrategyTest =
    initConfig("on_failure", "manual", 2, "reply", "resume")
      .then(childFailsRestart)
      .then(sendUserMessage)

  // On stop with default strategy and two retries: the first two failures
  // restart the child in place, the third exhausts the default strategy's
  // restart history so the child stops and schedules a backoff restart, and
  // the restarted child starts with a fresh strategy restart history.
  run onStopDefaultStrategyRetryLimitTest =
    initConfig("on_stop", "manual", 2, "reply", "default")
      .then(childFailsRestart)
      .then(childFailsRestart)
      .then(childFailsRestart)
      .then(fireStartChild)
      .then(childFailsRestart)
}
