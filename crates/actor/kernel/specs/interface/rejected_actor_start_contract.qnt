// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:130-134
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:60-66,322-350
// - actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:97-137
// - actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:525-529,752-762
// - actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544,730-733
// - actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:294-299,312-319

module rejected_actor_start_contract {
  var systemAlive: bool
  var childRegistered: bool
  var routerNameFree: bool
  var parentRestarts: int
  var lastOutcome: str
  var lastErrorCount: int

  action init = all {
    systemAlive' = true,
    childRegistered' = false,
    routerNameFree' = true,
    parentRestarts' = 0,
    lastOutcome' = "init",
    lastErrorCount' = 0,
  }

  // context.actor_of on a rejecting dispatcher: returns RejectedExecution,
  // keeps the child registered in the parent, and reports 1 dispatcher error.
  action spawnPlainRejected = all {
    systemAlive,
    not(childRegistered),
    systemAlive' = true,
    childRegistered' = true,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "plain_rejected_retained",
    lastErrorCount' = 1,
  }

  // Unhandled rejection from context.actor_of fails the parent to its supervisor;
  // restarting the parent with the surviving child on the rejecting dispatcher
  // emits 1 attach rejection + 2 supervision system-message rejections (3 total).
  action spawnPlainUnhandled = all {
    systemAlive,
    parentRestarts < 2,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts + 1,
    lastOutcome' = "unhandled_parent_restarted",
    lastErrorCount' = 3,
  }

  // Pool router whose router dispatcher rejects returns ConfigurationException
  // carrying RejectedExecutionException and frees the router name.
  action spawnPoolRouterHeadRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "pool_head_rejected_config_err",
    lastErrorCount' = 1,
  }

  // Group router whose router dispatcher rejects returns ConfigurationException
  // carrying RejectedExecutionException and frees the router name.
  action spawnGroupRouterHeadRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "group_head_rejected_config_err",
    lastErrorCount' = 1,
  }

  // Fixed pool router with accepting head dispatcher and rejecting routee
  // dispatcher rolls back, returns ConfigurationException, and frees the name
  // (1 routee attach rejection + 1 rollback stop rejection = 2).
  action spawnFixedPoolRouteeRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "fixed_pool_routee_rejected_config_err",
    lastErrorCount' = 2,
  }

  // Resizable pool router whose initial_resize routee dispatcher rejects rolls
  // back, returns ConfigurationException, and frees the router name
  // (1 routee attach rejection + 1 rollback stop rejection = 2).
  action spawnResizablePoolRouteeRejected = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = true,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_routee_rejected_config_err",
    lastErrorCount' = 2,
  }

  // Parent suspended N = 1 time spawning a child on a rejecting dispatcher
  // reports 2N + 1 = 3 errors.
  action spawnWhileSuspended = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_parent_2n_plus_1",
    lastErrorCount' = 3,
  }

  // system.actor_of on a rejecting dispatcher fails the guardian and terminates
  // the actor system.
  action systemActorOfRejected = all {
    systemAlive,
    systemAlive' = false,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_terminated",
    lastErrorCount' = 1,
  }

  action stayTerminated = all {
    not(systemAlive),
    systemAlive' = systemAlive,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = lastOutcome,
    lastErrorCount' = lastErrorCount,
  }

  action step = any {
    spawnPlainRejected,
    spawnPlainUnhandled,
    spawnPoolRouterHeadRejected,
    spawnGroupRouterHeadRejected,
    spawnFixedPoolRouteeRejected,
    spawnResizablePoolRouteeRejected,
    spawnWhileSuspended,
    systemActorOfRejected,
    stayTerminated,
  }

  // Negative-control mutant step actions.
  action mutantPlainFreesChild = all {
    systemAlive,
    not(childRegistered),
    systemAlive' = true,
    childRegistered' = false,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "plain_rejected_retained",
    lastErrorCount' = 1,
  }

  action mutantResizableLeaksRouterName = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = false,
    parentRestarts' = parentRestarts,
    lastOutcome' = "resizable_pool_routee_rejected_config_err",
    lastErrorCount' = 2,
  }

  action mutantSuspendedWrongErrorCount = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "suspended_parent_2n_plus_1",
    lastErrorCount' = 1,
  }

  action mutantSystemActorOfStaysAlive = all {
    systemAlive,
    systemAlive' = true,
    childRegistered' = childRegistered,
    routerNameFree' = routerNameFree,
    parentRestarts' = parentRestarts,
    lastOutcome' = "system_actor_of_terminated",
    lastErrorCount' = 1,
  }

  pure val routerOutcomes = Set(
    "pool_head_rejected_config_err",
    "group_head_rejected_config_err",
    "fixed_pool_routee_rejected_config_err",
    "resizable_pool_routee_rejected_config_err",
  )

  val inv_plain_keeps_child =
    (lastOutcome == "plain_rejected_retained") implies childRegistered

  val inv_router_frees_name =
    routerOutcomes.contains(lastOutcome) implies routerNameFree

  val inv_suspended_2n_plus_1 =
    (lastOutcome == "suspended_parent_2n_plus_1") implies (lastErrorCount == 3)

  val inv_system_actor_of_terminates =
    (lastOutcome == "system_actor_of_terminated") implies not(systemAlive)

  val inv_unhandled_restarts =
    (lastOutcome == "unhandled_parent_restarted") implies (parentRestarts >= 1)

  val invariant = all {
    inv_plain_keeps_child,
    inv_router_frees_name,
    inv_suspended_2n_plus_1,
    inv_system_actor_of_terminates,
    inv_unhandled_restarts,
  }

  run rejectedStartLifecycleTest =
    init
      .then(spawnPlainRejected).expect(invariant)
      .then(spawnPlainUnhandled).expect(invariant)
      .then(spawnPoolRouterHeadRejected).expect(invariant)
      .then(spawnGroupRouterHeadRejected).expect(invariant)
      .then(spawnFixedPoolRouteeRejected).expect(invariant)
      .then(spawnResizablePoolRouteeRejected).expect(invariant)
      .then(spawnWhileSuspended).expect(invariant)
      .then(systemActorOfRejected).expect(invariant)

  run mutantPlainFreesChildBreaksInvariantTest =
    init.then(mutantPlainFreesChild).expect(not(inv_plain_keeps_child))

  run mutantResizableLeaksRouterNameBreaksInvariantTest =
    init.then(mutantResizableLeaksRouterName).expect(not(inv_router_frees_name))

  run mutantSuspendedWrongErrorCountBreaksInvariantTest =
    init.then(mutantSuspendedWrongErrorCount).expect(not(inv_suspended_2n_plus_1))

  run mutantSystemActorOfStaysAliveBreaksInvariantTest =
    init.then(mutantSystemActorOfStaysAlive).expect(not(inv_system_actor_of_terminates))
}
