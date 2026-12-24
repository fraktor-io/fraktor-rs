// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:868-883
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-164
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-276,321-323
// - actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:542-544

module panicking_watcher_termination_contract {
  var systemAlive: bool
  var firstTerminated: bool
  var siblingAlive: bool
  var whenTerminatedCompleted: bool
  var terminationCallbacks: int
  var systemDaemonPostStopped: bool
  var unwoundToCaller: bool
  var lastAction: str

  action init = all {
    systemAlive' = true,
    firstTerminated' = false,
    siblingAlive' = true,
    whenTerminatedCompleted' = false,
    terminationCallbacks' = 0,
    systemDaemonPostStopped' = false,
    unwoundToCaller' = false,
    lastAction' = "init",
  }

  // With a failure catcher, stopping an actor watched by a panicking function
  // reference removes the actor from the table and keeps the system running.
  action stopWatchedWithCatcher = all {
    systemAlive,
    not(firstTerminated),
    systemAlive' = true,
    firstTerminated' = true,
    siblingAlive' = true,
    whenTerminatedCompleted' = false,
    terminationCallbacks' = 0,
    systemDaemonPostStopped' = false,
    unwoundToCaller' = false,
    lastAction' = "stop_watched_with_catcher",
  }

  // A sibling actor continues processing messages after the watched actor stops.
  action deliverToSibling = all {
    systemAlive,
    firstTerminated,
    siblingAlive,
    systemAlive' = true,
    firstTerminated' = true,
    siblingAlive' = true,
    whenTerminatedCompleted' = false,
    terminationCallbacks' = 0,
    systemDaemonPostStopped' = false,
    unwoundToCaller' = false,
    lastAction' = "deliver_to_sibling",
  }

  // A panicking function reference watching /user does not stall
  // when_terminated, termination callbacks, or /system actors' post_stop.
  action terminateWithPanickingUserWatcher = all {
    systemAlive,
    systemAlive' = false,
    firstTerminated' = true,
    siblingAlive' = false,
    whenTerminatedCompleted' = true,
    terminationCallbacks' = 1,
    systemDaemonPostStopped' = true,
    unwoundToCaller' = false,
    lastAction' = "terminate_with_panicking_user_watcher",
  }

  // Without a failure catcher, a panicking watcher unwinds to the caller and
  // fatal teardown still completes system termination.
  action stopWatchedWithoutCatcher = all {
    systemAlive,
    not(firstTerminated),
    systemAlive' = false,
    firstTerminated' = true,
    siblingAlive' = false,
    whenTerminatedCompleted' = true,
    terminationCallbacks' = 1,
    systemDaemonPostStopped' = true,
    unwoundToCaller' = true,
    lastAction' = "stop_watched_without_catcher",
  }

  action stayTerminated = all {
    not(systemAlive),
    systemAlive' = systemAlive,
    firstTerminated' = firstTerminated,
    siblingAlive' = siblingAlive,
    whenTerminatedCompleted' = whenTerminatedCompleted,
    terminationCallbacks' = terminationCallbacks,
    systemDaemonPostStopped' = systemDaemonPostStopped,
    unwoundToCaller' = unwoundToCaller,
    lastAction' = lastAction,
  }

  action step = any {
    stopWatchedWithCatcher,
    deliverToSibling,
    terminateWithPanickingUserWatcher,
    stopWatchedWithoutCatcher,
    stayTerminated,
  }

  // Negative-control mutant step actions.
  action mutantCatcherLeavesActorInTable = all {
    systemAlive,
    not(firstTerminated),
    systemAlive' = true,
    firstTerminated' = false,
    siblingAlive' = true,
    whenTerminatedCompleted' = false,
    terminationCallbacks' = 0,
    systemDaemonPostStopped' = false,
    unwoundToCaller' = false,
    lastAction' = "stop_watched_with_catcher",
  }

  action mutantUserWatcherStallsTermination = all {
    systemAlive,
    systemAlive' = false,
    firstTerminated' = true,
    siblingAlive' = false,
    whenTerminatedCompleted' = false,
    terminationCallbacks' = 0,
    systemDaemonPostStopped' = false,
    unwoundToCaller' = false,
    lastAction' = "terminate_with_panicking_user_watcher",
  }

  action mutantCatcherlessSwallowsPanic = all {
    systemAlive,
    not(firstTerminated),
    systemAlive' = false,
    firstTerminated' = true,
    siblingAlive' = false,
    whenTerminatedCompleted' = true,
    terminationCallbacks' = 1,
    systemDaemonPostStopped' = true,
    unwoundToCaller' = false,
    lastAction' = "stop_watched_without_catcher",
  }

  val inv_catcher_keeps_system_alive =
    (lastAction == "stop_watched_with_catcher") implies
      (systemAlive and firstTerminated and not(unwoundToCaller))

  val inv_user_watcher_completes_termination =
    (lastAction == "terminate_with_panicking_user_watcher") implies
      (not(systemAlive) and whenTerminatedCompleted and terminationCallbacks == 1
        and systemDaemonPostStopped and not(unwoundToCaller))

  val inv_catcherless_unwinds_and_terminates =
    (lastAction == "stop_watched_without_catcher") implies
      (unwoundToCaller and not(systemAlive) and firstTerminated and whenTerminatedCompleted)

  val invariant = all {
    inv_catcher_keeps_system_alive,
    inv_user_watcher_completes_termination,
    inv_catcherless_unwinds_and_terminates,
  }

  run watcherWithCatcherAndUserWatcherTest =
    init
      .then(stopWatchedWithCatcher).expect(invariant)
      .then(deliverToSibling).expect(invariant)
      .then(terminateWithPanickingUserWatcher).expect(invariant)

  run watcherWithoutCatcherTest =
    init
      .then(stopWatchedWithoutCatcher).expect(invariant)

  run mutantCatcherLeavesActorInTableBreaksInvariantTest =
    init.then(mutantCatcherLeavesActorInTable).expect(not(inv_catcher_keeps_system_alive))

  run mutantUserWatcherStallsTerminationBreaksInvariantTest =
    init.then(mutantUserWatcherStallsTermination).expect(not(inv_user_watcher_completes_termination))

  run mutantCatcherlessSwallowsPanicBreaksInvariantTest =
    init.then(mutantCatcherlessSwallowsPanic).expect(not(inv_catcherless_unwinds_and_terminates))
}
