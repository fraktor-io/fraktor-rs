// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:49-53
// - actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:875-883
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:263-274
// - actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171

// Lifecycle contract for a TestActorRef attached to a supervisor that has no
// actor cell (FunctionRef, panicking FunctionRef, or deadLetters):
// - Logs Pekko's unknown-supervisor error and starts anyway.
// - Ignores Failed escalation from the child, leaving it suspended until stopped.
// - Descendants of the live unparented TestActorRef resolve it via ctx.parent().
// - Stopping notifies a FunctionRef supervisor with Terminated exactly once,
//   even if the supervisor also explicitly watches the child or panics on the
//   first Terminated notification.
// - Rejected dispatcher startup closes the mailbox and releases the cell
//   immediately without leaving an active actor behind.
// - System termination completes without stalling or leaking child/grandchild
//   references even when the unparented actor was not stopped first.

module test_actor_ref_non_actor_supervisor_contract {
  var systemAlive: bool
  var childState: str
  var supervisorKind: str
  var supervisorWatchesChild: bool
  var grandchildAlive: bool
  var grandchildParentLive: bool
  var errorLogged: bool
  var messagesProcessed: int
  var terminatedNotifications: int
  var rejectedCleanedUp: bool
  var leakedAfterShutdown: bool

  action init = all {
    systemAlive' = true,
    childState' = "none",
    supervisorKind' = "none",
    supervisorWatchesChild' = false,
    grandchildAlive' = false,
    grandchildParentLive' = false,
    errorLogged' = false,
    messagesProcessed' = 0,
    terminatedNotifications' = 0,
    rejectedCleanedUp' = false,
    leakedAfterShutdown' = false,
  }

  action attachUnderFunctionRef = all {
    systemAlive,
    childState == "none",
    systemAlive' = systemAlive,
    childState' = "running",
    supervisorKind' = "functionRef",
    supervisorWatchesChild' = false,
    grandchildAlive' = false,
    grandchildParentLive' = false,
    errorLogged' = true,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action attachUnderPanickingFunctionRef = all {
    systemAlive,
    childState == "none",
    systemAlive' = systemAlive,
    childState' = "running",
    supervisorKind' = "panickingFunctionRef",
    supervisorWatchesChild' = false,
    grandchildAlive' = false,
    grandchildParentLive' = false,
    errorLogged' = true,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action attachUnderDeadLetters = all {
    systemAlive,
    childState == "none",
    systemAlive' = systemAlive,
    childState' = "running",
    supervisorKind' = "deadLetters",
    supervisorWatchesChild' = false,
    grandchildAlive' = false,
    grandchildParentLive' = false,
    errorLogged' = true,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action attachRejectedStart = all {
    systemAlive,
    childState == "none",
    not(rejectedCleanedUp),
    systemAlive' = systemAlive,
    childState' = "none",
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = false,
    grandchildParentLive' = false,
    errorLogged' = true,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = true,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action watchBySupervisor = all {
    systemAlive,
    childState == "running",
    supervisorKind == "functionRef",
    not(supervisorWatchesChild),
    systemAlive' = systemAlive,
    childState' = childState,
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = true,
    grandchildAlive' = grandchildAlive,
    grandchildParentLive' = grandchildParentLive,
    errorLogged' = errorLogged,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action spawnGrandchild = all {
    systemAlive,
    childState == "running",
    not(grandchildAlive),
    systemAlive' = systemAlive,
    childState' = childState,
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = true,
    grandchildParentLive' = true,
    errorLogged' = errorLogged,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action deliverMessage = all {
    systemAlive,
    childState == "running" or childState == "suspended",
    messagesProcessed < 3,
    systemAlive' = systemAlive,
    childState' = childState,
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = grandchildAlive,
    grandchildParentLive' = grandchildParentLive,
    errorLogged' = errorLogged,
    messagesProcessed' = if (childState == "running") messagesProcessed + 1 else messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action triggerFailure = all {
    systemAlive,
    childState == "running",
    systemAlive' = systemAlive,
    childState' = "suspended",
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = grandchildAlive,
    grandchildParentLive' = grandchildParentLive,
    errorLogged' = errorLogged,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action stopChild = all {
    systemAlive,
    childState == "running" or childState == "suspended",
    val notifies = supervisorKind == "functionRef" or supervisorKind == "panickingFunctionRef"
    all {
      systemAlive' = systemAlive,
      childState' = "stopped",
      supervisorKind' = supervisorKind,
      supervisorWatchesChild' = supervisorWatchesChild,
      grandchildAlive' = false,
      grandchildParentLive' = grandchildParentLive,
      errorLogged' = errorLogged,
      messagesProcessed' = messagesProcessed,
      terminatedNotifications' = if (notifies) terminatedNotifications + 1 else terminatedNotifications,
      rejectedCleanedUp' = rejectedCleanedUp,
      leakedAfterShutdown' = leakedAfterShutdown,
    }
  }

  action terminateSystem = all {
    systemAlive,
    systemAlive' = false,
    childState' = if (childState == "none") "none" else "stopped",
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = false,
    grandchildParentLive' = grandchildParentLive,
    errorLogged' = errorLogged,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = false,
  }

  action stayTerminated = all {
    not(systemAlive),
    systemAlive' = systemAlive,
    childState' = childState,
    supervisorKind' = supervisorKind,
    supervisorWatchesChild' = supervisorWatchesChild,
    grandchildAlive' = grandchildAlive,
    grandchildParentLive' = grandchildParentLive,
    errorLogged' = errorLogged,
    messagesProcessed' = messagesProcessed,
    terminatedNotifications' = terminatedNotifications,
    rejectedCleanedUp' = rejectedCleanedUp,
    leakedAfterShutdown' = leakedAfterShutdown,
  }

  action step = any {
    attachUnderFunctionRef,
    attachUnderPanickingFunctionRef,
    attachUnderDeadLetters,
    attachRejectedStart,
    watchBySupervisor,
    spawnGrandchild,
    deliverMessage,
    triggerFailure,
    stopChild,
    terminateSystem,
    stayTerminated,
  }

  val invariant = all {
    childState.in(Set("none", "running", "suspended", "stopped")),
    (childState == "running" or childState == "suspended") implies errorLogged,
    grandchildAlive implies grandchildParentLive,
    terminatedNotifications <= 1,
    not(leakedAfterShutdown),
    not(systemAlive) implies ((childState == "none" or childState == "stopped") and not(grandchildAlive)),
  }

  run lifecycleUnderFunctionRefTest =
    init
      .then(attachUnderFunctionRef)
      .then(watchBySupervisor)
      .then(deliverMessage)
      .then(triggerFailure)
      .then(deliverMessage)
      .then(stopChild)
      .then(terminateSystem)
      .expect(all {
        not(systemAlive),
        childState == "stopped",
        messagesProcessed == 1,
        terminatedNotifications == 1,
        not(leakedAfterShutdown),
        invariant,
      })

  run panickingSupervisorReceivesSingleTerminatedTest =
    init
      .then(attachUnderPanickingFunctionRef)
      .then(stopChild)
      .then(terminateSystem)
      .expect(all {
        childState == "stopped",
        terminatedNotifications == 1,
        invariant,
      })

  run grandchildParentAndUnstoppedShutdownTest =
    init
      .then(attachUnderFunctionRef)
      .then(spawnGrandchild)
      .then(terminateSystem)
      .expect(all {
        not(systemAlive),
        grandchildParentLive,
        not(grandchildAlive),
        not(leakedAfterShutdown),
        invariant,
      })

  run rejectedStartupCleansUpImmediatelyTest =
    init
      .then(attachRejectedStart)
      .then(attachUnderDeadLetters)
      .then(terminateSystem)
      .expect(all {
        rejectedCleanedUp,
        childState == "stopped",
        not(leakedAfterShutdown),
        invariant,
      })
}
