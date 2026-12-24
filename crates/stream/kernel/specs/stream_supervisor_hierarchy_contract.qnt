// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// `StreamSupervisor` parent-child hierarchy, `stoppingStrategy`, control protocol
// (`GetChildren` / `StopChildren`), `PoisonPill` shutdown propagation, and pre-`Supervise`
// `UnstartedInterpreterSlot` abort contract
// (`ActorMaterializerImpl.scala:73-81,205-251`, `PhasedFusingActorMaterializer.scala:447-450`).

module stream_supervisor_hierarchy_contract {
  type Action =
    | Init
    | SpawnChild
    | QueryChildren
    | ChildFails
    | StopChildren
    | ShutdownMaterializer
    | PreSuperviseStop
    | SpawnAfterShutdown

  var lastAction: Action
  var supervisorAlive: bool
  var haveShutDown: bool
  var liveChildren: int
  var childFailureCount: int
  var childRestartCount: int
  var abruptNotified: int
  var lastSpawnAccepted: bool

  action init = all {
    lastAction' = Init,
    supervisorAlive' = true,
    haveShutDown' = false,
    liveChildren' = 0,
    childFailureCount' = 0,
    childRestartCount' = 0,
    abruptNotified' = 0,
    lastSpawnAccepted' = true,
  }

  action spawnChild = all {
    supervisorAlive,
    not(haveShutDown),
    liveChildren < 4,
    lastAction' = SpawnChild,
    supervisorAlive' = supervisorAlive,
    haveShutDown' = haveShutDown,
    liveChildren' = liveChildren + 1,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified,
    lastSpawnAccepted' = true,
  }

  action queryChildren = all {
    supervisorAlive,
    lastAction' = QueryChildren,
    supervisorAlive' = supervisorAlive,
    haveShutDown' = haveShutDown,
    liveChildren' = liveChildren,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified,
    lastSpawnAccepted' = lastSpawnAccepted,
  }

  action childFails = all {
    supervisorAlive,
    liveChildren > 0,
    lastAction' = ChildFails,
    supervisorAlive' = supervisorAlive,
    haveShutDown' = haveShutDown,
    liveChildren' = liveChildren - 1,
    childFailureCount' = childFailureCount + 1,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified + 1,
    lastSpawnAccepted' = lastSpawnAccepted,
  }

  action stopChildren = all {
    supervisorAlive,
    lastAction' = StopChildren,
    supervisorAlive' = true,
    haveShutDown' = haveShutDown,
    liveChildren' = 0,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified + liveChildren,
    lastSpawnAccepted' = lastSpawnAccepted,
  }

  action shutdownMaterializer = all {
    supervisorAlive,
    not(haveShutDown),
    lastAction' = ShutdownMaterializer,
    supervisorAlive' = false,
    haveShutDown' = true,
    liveChildren' = 0,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified + liveChildren,
    lastSpawnAccepted' = lastSpawnAccepted,
  }

  action preSuperviseStop = all {
    supervisorAlive,
    not(haveShutDown),
    lastAction' = PreSuperviseStop,
    supervisorAlive' = false,
    haveShutDown' = true,
    liveChildren' = 0,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified + liveChildren + 1,
    lastSpawnAccepted' = true,
  }

  action spawnAfterShutdown = all {
    not(supervisorAlive) or haveShutDown,
    lastAction' = SpawnAfterShutdown,
    supervisorAlive' = supervisorAlive,
    haveShutDown' = haveShutDown,
    liveChildren' = liveChildren,
    childFailureCount' = childFailureCount,
    childRestartCount' = childRestartCount,
    abruptNotified' = abruptNotified,
    lastSpawnAccepted' = false,
  }

  action step = any {
    spawnChild,
    queryChildren,
    childFails,
    stopChildren,
    shutdownMaterializer,
    preSuperviseStop,
    spawnAfterShutdown,
  }

  val inv_children_die_with_supervisor =
    not(supervisorAlive) implies liveChildren == 0

  val inv_no_spawn_after_shutdown =
    (lastAction == SpawnAfterShutdown) implies not(lastSpawnAccepted)

  val inv_child_failure_stops_not_restarts =
    childRestartCount == 0

  val inv_stop_children_keeps_supervisor_alive =
    (lastAction == StopChildren) implies (supervisorAlive and liveChildren == 0)

  val inv_shutdown_monotonic =
    haveShutDown implies not(supervisorAlive)

  val inv_pre_supervise_notifies_abrupt =
    (lastAction == PreSuperviseStop) implies abruptNotified >= 1

  val inv_spawn_increases_children =
    (lastAction == SpawnChild) implies liveChildren >= 1

  val invariant = all {
    inv_children_die_with_supervisor,
    inv_no_spawn_after_shutdown,
    inv_child_failure_stops_not_restarts,
    inv_stop_children_keeps_supervisor_alive,
    inv_shutdown_monotonic,
    inv_pre_supervise_notifies_abrupt,
    inv_spawn_increases_children,
  }

  run spawnAndQueryChildrenTest =
    init
      .then(spawnChild)
      .then(queryChildren)
      .then(spawnChild)
      .then(queryChildren)
      .expect(liveChildren == 2 and supervisorAlive and not(haveShutDown))

  run childFailureStopsNotRestartsTest =
    init
      .then(spawnChild)
      .then(childFails)
      .then(queryChildren)
      .expect(liveChildren == 0 and childFailureCount == 1 and childRestartCount == 0 and supervisorAlive)

  run stopChildrenAloneTest =
    init
      .then(spawnChild)
      .then(stopChildren)
      .expect(supervisorAlive and liveChildren == 0 and abruptNotified == 1)

  run stopChildrenKeepsSupervisorAliveTest =
    init
      .then(spawnChild)
      .then(spawnChild)
      .then(stopChildren)
      .then(spawnChild)
      .then(queryChildren)
      .expect(supervisorAlive and liveChildren == 1 and abruptNotified == 2)

  run shutdownPropagatesToChildrenTest =
    init
      .then(spawnChild)
      .then(spawnChild)
      .then(shutdownMaterializer)
      .then(spawnAfterShutdown)
      .expect(not(supervisorAlive) and haveShutDown and liveChildren == 0 and abruptNotified == 2 and not(lastSpawnAccepted))

  run preSuperviseStopNotifiesUnstartedSlotTest =
    init
      .then(spawnChild)
      .then(preSuperviseStop)
      .then(spawnAfterShutdown)
      .expect(not(supervisorAlive) and haveShutDown and liveChildren == 0 and abruptNotified == 2 and not(lastSpawnAccepted))
}
