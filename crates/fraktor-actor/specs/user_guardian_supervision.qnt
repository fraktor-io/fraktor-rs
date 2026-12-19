// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// A top-level actor suspends itself and sends Failed to /user
// (Pekko v2.0.0 ActorRefProvider.scala:565-590, dungeon/FaultHandling.scala:215-233).
// /user handles Failed on its own turn, checks the child, and asks its configured
// guardian supervisor strategy (ActorCell.scala:523-535,
// dungeon/FaultHandling.scala:305-324, ActorSystemSpec.scala:353-392).
// - Under a restart strategy, a granted restart sends Recreate back to the child
//   (actor/FaultHandling.scala:447-451), and Recreate invokes preRestart.
//   In the Kill trace, /user processes its system message before the normal
//   envelope (dispatch/Mailbox.scala:262-292), and the trace ends at receipt of
//   that envelope. This schedule does not impose a total order across mailboxes.
// - Under a configured stopping strategy (ActorSystemSpec.scala:353-374), /user
//   stops only the failing top-level actor while watchers observe
//   Terminated(existenceConfirmed=true, addressTerminated=false) and the
//   ActorSystem stays alive.
// - Under a configured escalating strategy (ActorSystemSpec.scala:376-392),
//   /user propagates the failure to the root guardian, stops the failing
//   top-level actor, and terminates the entire ActorSystem.
module user_guardian_supervision {
  pure val STRATEGIES = Set("restart", "stop", "escalate")

  type State = {
    input: str,
    strategy: str,
    failedPending: bool,
    decided: bool,
    preRestart: bool,
    childStopped: bool,
    watchedTerminated: bool,
    existenceConfirmed: bool,
    addressTerminated: bool,
    killPending: bool,
    userStopping: bool,
    systemTerminated: bool,
  }

  var state: State

  action initWith(strategy: str): bool = all {
    STRATEGIES.contains(strategy),
    state' = {
      input: "ready",
      strategy: strategy,
      failedPending: false,
      decided: false,
      preRestart: false,
      childStopped: false,
      watchedTerminated: false,
      existenceConfirmed: false,
      addressTerminated: false,
      killPending: false,
      userStopping: false,
      systemTerminated: false,
    },
  }

  action init = {
    nondet strategy = STRATEGIES.oneOf()
    initWith(strategy)
  }

  action failChild = all {
    state.input == "ready",
    state' = { ...state, input: "fail_child", failedPending: true },
  }

  action queueKill = all {
    state.strategy == "restart",
    state.failedPending and not(state.killPending),
    state' = { ...state, input: "queue_kill", killPending: true },
  }

  pure def receiveFailed(s: State): State = { ...s, failedPending: false, decided: true }

  action drainRestart = all {
    state.strategy == "restart",
    state.failedPending and not(state.killPending),
    state' = { ...receiveFailed(state), input: "drain_restart", preRestart: true },
  }

  action drainStop = all {
    state.strategy == "stop",
    state.failedPending and not(state.killPending),
    state' = {
      ...receiveFailed(state),
      input: "drain_stop",
      childStopped: true,
      watchedTerminated: true,
      existenceConfirmed: true,
      addressTerminated: false,
    },
  }

  action drainEscalate = all {
    state.strategy == "escalate",
    state.failedPending and not(state.killPending),
    state' = {
      ...receiveFailed(state),
      input: "drain_escalate",
      childStopped: true,
      userStopping: true,
      systemTerminated: true,
    },
  }

  action receiveKill = all {
    state.failedPending and state.killPending,
    state' = { ...receiveFailed(state), input: "receive_kill", killPending: false, userStopping: true },
  }

  action step = any { failChild, queueKill, drainRestart, drainStop, drainEscalate, receiveKill }

  val invariant = all {
    STRATEGIES.contains(state.strategy),
    state.failedPending implies not(state.decided),
    state.preRestart implies (
      state.decided and state.strategy == "restart" and not(state.childStopped) and not(state.systemTerminated)
    ),
    state.userStopping implies (state.decided and not(state.preRestart)),
    (state.strategy == "stop" and state.decided) implies (
      state.childStopped
        and state.watchedTerminated
        and state.existenceConfirmed
        and not(state.addressTerminated)
        and not(state.userStopping)
        and not(state.systemTerminated)
        and not(state.preRestart)
    ),
    state.watchedTerminated implies (
      state.childStopped and state.existenceConfirmed and not(state.addressTerminated)
    ),
    (state.strategy == "escalate" and state.decided) implies (
      state.userStopping and state.childStopped and state.systemTerminated and not(state.preRestart)
    ),
    state.systemTerminated implies (
      state.strategy == "escalate" and state.decided and state.userStopping and state.childStopped and not(state.preRestart)
    ),
  }

  run deferredDecisionTest = initWith("restart").then(failChild)
    .expect(state.failedPending and not(state.decided))
    .then(drainRestart).expect(state.decided and state.preRestart and not(state.systemTerminated) and invariant)

  run queuedKillTest = initWith("restart").then(failChild).then(queueKill).then(receiveKill)
    .expect(state.userStopping and state.decided and not(state.preRestart) and invariant)

  run configuredStopStrategyTest = initWith("stop").then(failChild)
    .expect(state.failedPending and not(state.decided) and not(state.childStopped))
    .then(drainStop)
    .expect(
      state.decided
        and state.childStopped
        and state.watchedTerminated
        and state.existenceConfirmed
        and not(state.addressTerminated)
        and not(state.userStopping)
        and not(state.systemTerminated)
        and not(state.preRestart)
        and invariant
    )

  run configuredEscalateStrategyTest = initWith("escalate").then(failChild)
    .expect(state.failedPending and not(state.decided) and not(state.systemTerminated))
    .then(drainEscalate)
    .expect(
      state.decided
        and state.childStopped
        and state.userStopping
        and state.systemTerminated
        and not(state.preRestart)
        and invariant
    )

  // --- Negative controls (broken actions outside `step` must violate `invariant`) ---

  action failChildBugDecidesInChildTurn = all {
    state.input == "ready",
    state' = { ...state, input: "fail_child", decided: true, failedPending: true },
  }

  action drainStopBugTerminatesSystem = all {
    state.strategy == "stop",
    state.failedPending and not(state.killPending),
    state' = {
      ...receiveFailed(state),
      input: "drain_stop",
      childStopped: true,
      watchedTerminated: true,
      addressTerminated: false,
      existenceConfirmed: true,
      userStopping: true,
      systemTerminated: true,
    },
  }

  action drainStopBugWrongTerminatedFlags = all {
    state.strategy == "stop",
    state.failedPending and not(state.killPending),
    state' = {
      ...receiveFailed(state),
      input: "drain_stop",
      childStopped: true,
      watchedTerminated: true,
      addressTerminated: true,
      existenceConfirmed: false,
    },
  }

  action drainEscalateBugLeavesSystemAlive = all {
    state.strategy == "escalate",
    state.failedPending and not(state.killPending),
    state' = {
      ...receiveFailed(state),
      input: "drain_escalate",
      childStopped: true,
      userStopping: true,
      systemTerminated: false,
    },
  }

  run bugDecidedInChildTurnTest = initWith("restart")
    .then(failChildBugDecidesInChildTurn)
    .expect(state.failedPending and state.decided and not(invariant))

  run bugStopTerminatesSystemTest = initWith("stop")
    .then(failChild)
    .then(drainStopBugTerminatesSystem)
    .expect(state.decided and state.systemTerminated and not(invariant))

  run bugStopWrongTerminatedFlagsTest = initWith("stop")
    .then(failChild)
    .then(drainStopBugWrongTerminatedFlags)
    .expect(state.decided and state.addressTerminated and not(state.existenceConfirmed) and not(invariant))

  run bugEscalateLeavesSystemAliveTest = initWith("escalate")
    .then(failChild)
    .then(drainEscalateBugLeavesSystemAlive)
    .expect(state.decided and not(state.systemTerminated) and not(invariant))
}
