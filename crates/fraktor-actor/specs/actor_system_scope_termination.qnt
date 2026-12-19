// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Scope-exit automatic ActorSystem termination contract (GAP-LC-004, #132),
// from Pekko v2.0.0:
// - ActorSystemSpec.scala:345-351:
//   "Scala's Using automatically terminates ActorSystem"
//
// Leaving the lexical scope that owns an `ActorSystem` (`Drop` in Rust,
// `Using` in Scala) drives termination to completion: `whenTerminated`
// completes, spawned actors are released, pending boundary envelopes are
// drained, and subsequent sends through retained references are rejected by
// the closed boundary.
//
// `Normal` models Pekko v2.0.0 semantics. Broken modes (`DropSkipsTermination`,
// `DropLeavesBoundaryPending`) model scope-exit defects that violate
// `invariant` and serve as negative controls.
module actor_system_scope_termination {
  type Mode =
    | Normal
    | DropSkipsTermination
    | DropLeavesBoundaryPending

  type ScopeState = {
    mode: Mode,
    inScope: bool,
    scopeExited: bool,
    actorSpawned: bool,
    actorReleased: bool,
    boundaryHasPending: bool,
    terminated: bool,
    whenTerminatedCompleted: bool,
    postExitSent: bool,
  }

  var state: ScopeState

  pure def initialState(m: Mode): ScopeState = {
    mode: m,
    inScope: false,
    scopeExited: false,
    actorSpawned: false,
    actorReleased: false,
    boundaryHasPending: false,
    terminated: false,
    whenTerminatedCompleted: false,
    postExitSent: false,
  }

  action initWith(m: Mode): bool = {
    state' = initialState(m)
  }

  action init = initWith(Normal)
  action initDropSkipsTermination = initWith(DropSkipsTermination)
  action initDropLeavesBoundaryPending = initWith(DropLeavesBoundaryPending)

  action enterScope = all {
    not(state.inScope),
    not(state.scopeExited),
    state' = {
      ...state,
      inScope: true,
    },
  }

  action spawnActor = all {
    state.inScope,
    not(state.actorSpawned),
    state' = {
      ...state,
      actorSpawned: true,
    },
  }

  action sendInScope = all {
    state.inScope,
    state.actorSpawned,
    not(state.boundaryHasPending),
    state' = {
      ...state,
      boundaryHasPending: true,
    },
  }

  action leaveScope = all {
    state.inScope,
    not(state.scopeExited),
    state' = match state.mode {
      | Normal => {
          ...state,
          inScope: false,
          scopeExited: true,
          actorReleased: state.actorSpawned,
          boundaryHasPending: false,
          terminated: true,
          whenTerminatedCompleted: true,
        }
      | DropSkipsTermination => {
          ...state,
          inScope: false,
          scopeExited: true,
        }
      | DropLeavesBoundaryPending => {
          ...state,
          inScope: false,
          scopeExited: true,
          actorReleased: state.actorSpawned,
          terminated: true,
          whenTerminatedCompleted: true,
        }
    },
  }

  action sendAfterScope = all {
    state.scopeExited,
    not(state.postExitSent),
    state' = {
      ...state,
      postExitSent: true,
      boundaryHasPending: if (state.terminated) state.boundaryHasPending else true,
    },
  }

  action idle = all {
    state.scopeExited,
    state.postExitSent,
    state' = state,
  }

  action step = any {
    enterScope,
    spawnActor,
    sendInScope,
    leaveScope,
    sendAfterScope,
    idle,
  }

  val exitedScopeTerminatesSystem: bool =
    state.scopeExited implies (state.terminated and state.whenTerminatedCompleted)

  val exitedScopeReleasesActor: bool =
    (state.scopeExited and state.actorSpawned) implies state.actorReleased

  val exitedScopeDrainsAndRejectsBoundary: bool =
    state.scopeExited implies not(state.boundaryHasPending)

  val actorAliveWhileInScope: bool =
    (state.inScope and state.actorSpawned) implies not(state.actorReleased)

  val notTerminatedWhileInScope: bool =
    state.inScope implies (not(state.terminated) and not(state.whenTerminatedCompleted))

  val invariant: bool = all {
    exitedScopeTerminatesSystem,
    exitedScopeReleasesActor,
    exitedScopeDrainsAndRejectsBoundary,
    actorAliveWhileInScope,
    notTerminatedWhileInScope,
  }

  // Positive runs (Normal mode)

  run scopeExitTerminatesSystemTest =
    init
      .then(enterScope)
      .then(spawnActor)
      .then(sendInScope)
      .expect(state.inScope and state.boundaryHasPending and not(state.actorReleased) and invariant)
      .then(leaveScope)
      .expect(state.scopeExited and state.terminated and state.whenTerminatedCompleted
        and state.actorReleased and not(state.boundaryHasPending) and invariant)
      .then(sendAfterScope)
      .expect(state.postExitSent and not(state.boundaryHasPending) and invariant)

  run scopeExitWithIdleSystemTest =
    init
      .then(enterScope)
      .then(leaveScope)
      .expect(state.scopeExited and state.terminated and state.whenTerminatedCompleted and invariant)
      .then(sendAfterScope)
      .expect(state.postExitSent and not(state.boundaryHasPending) and invariant)

  // Negative-control runs (broken modes violate `invariant`)

  run dropSkipsTerminationBreaksInvariantTest =
    initDropSkipsTermination
      .then(enterScope)
      .then(spawnActor)
      .then(sendInScope)
      .then(leaveScope)
      .expect(state.scopeExited and not(state.terminated) and not(exitedScopeTerminatesSystem) and not(invariant))

  run dropLeavesBoundaryPendingBreaksInvariantTest =
    initDropLeavesBoundaryPending
      .then(enterScope)
      .then(spawnActor)
      .then(sendInScope)
      .then(leaveScope)
      .expect(state.scopeExited and state.boundaryHasPending
        and not(exitedScopeDrainsAndRejectsBoundary) and not(invariant))
}
