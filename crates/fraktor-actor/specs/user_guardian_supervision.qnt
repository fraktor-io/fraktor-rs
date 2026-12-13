// SPDX-License-Identifier: Apache-2.0
// A top-level actor suspends itself and sends Failed to /user
// (Pekko v2.0.0 ActorRefProvider.scala:565-590, dungeon/FaultHandling.scala:215-233).
// /user handles Failed on its own turn, checks the child, and asks its strategy
// (ActorCell.scala:523-535, dungeon/FaultHandling.scala:305-324). The child is
// still registered here. A granted restart sends Recreate back to it
// (actor/FaultHandling.scala:447-451), and Recreate invokes preRestart.
// The two traces choose where the driver lets the child consume Recreate.
// In the Kill trace, /user processes its system message before the normal
// envelope (dispatch/Mailbox.scala:262-292), and the trace ends at receipt of
// that envelope. This schedule does not impose a total order across mailboxes.
module user_guardian_supervision {
  type State = {
    input: str,
    failedPending: bool,
    decided: bool,
    preRestart: bool,
    killPending: bool,
    userStopping: bool,
  }

  var state: State

  action init = state' = {
    input: "ready", failedPending: false, decided: false,
    preRestart: false, killPending: false, userStopping: false,
  }

  action failChild = all {
    state.input == "ready",
    state' = { ...state, input: "fail_child", failedPending: true },
  }

  action queueKill = all {
    state.failedPending and not(state.killPending),
    state' = { ...state, input: "queue_kill", killPending: true },
  }

  pure def receiveFailed(s: State): State = { ...s, failedPending: false, decided: true }

  action drainRestart = all {
    state.failedPending and not(state.killPending),
    state' = { ...receiveFailed(state), input: "drain_restart", preRestart: true },
  }

  action receiveKill = all {
    state.failedPending and state.killPending,
    state' = { ...receiveFailed(state), input: "receive_kill", killPending: false, userStopping: true },
  }

  action step = any { failChild, queueKill, drainRestart, receiveKill }

  val invariant = all {
    state.failedPending implies not(state.decided),
    state.preRestart implies state.decided,
    state.userStopping implies (state.decided and not(state.preRestart)),
  }

  run deferredDecisionTest = init.then(failChild)
    .expect(state.failedPending and not(state.decided))
    .then(drainRestart).expect(state.decided and state.preRestart and invariant)

  run queuedKillTest = init.then(failChild).then(queueKill).then(receiveKill)
    .expect(state.userStopping and state.decided and not(state.preRestart) and invariant)
}
