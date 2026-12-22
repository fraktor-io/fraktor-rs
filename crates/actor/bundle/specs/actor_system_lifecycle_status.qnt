// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Actor and ActorSystem lifecycle status contracts (#2097), from Pekko v2.0.0:
// - GAP-LC-002: ActorLifeCycleSpec.scala:193
//   ("have a non null context after termination")
// - GAP-LC-005: ActorSystemSpec.scala:253
//   ("return isTerminated status correctly")
// - GAP-LC-006: ActorSystemSpec.scala:412
//   ("not include username in toString")
//   and Helpers.scala:190 (`renderWithRedactions`).
//
// `Normal` models Pekko v2.0.0 semantics. Broken modes (`NullContextOnStop`,
// `EarlyTerminated`, `WrongTerminatedPayload`, `UnredactedSettings`) represent
// defects that violate each leaf invariant and serve as negative controls.
module actor_system_lifecycle_status {
  type Mode =
    | Normal
    | NullContextOnStop
    | EarlyTerminated
    | StatusMismatch
    | WrongTerminatedPayload
    | UnredactedSettings

  type ActorState = ActorAlive | ActorTerminated
  type ContinuationState = ContPending | ContSucceeded | ContFailedNpe
  type TerminatedTarget = NoTarget | RootGuardian | OtherTarget

  type StatusState = {
    mode: Mode,
    actorState: ActorState,
    contextAvailable: bool,
    continuation: ContinuationState,
    terminateRequested: bool,
    sysTerminated: bool,
    whenTerminatedCompleted: bool,
    terminateFutureCompleted: bool,
    terminatedTarget: TerminatedTarget,
    addressTerminated: bool,
    existenceConfirmed: bool,
    sameTerminatedInstance: bool,
    settingsRendered: bool,
    containsUsername: bool,
    containsUserHome: bool,
    containsRedactedPlaceholder: bool,
  }

  var state: StatusState

  pure def initialState(m: Mode): StatusState = {
    mode: m,
    actorState: ActorAlive,
    contextAvailable: true,
    continuation: ContPending,
    terminateRequested: false,
    sysTerminated: m == EarlyTerminated or m == StatusMismatch,
    whenTerminatedCompleted: m == EarlyTerminated,
    terminateFutureCompleted: false,
    terminatedTarget: NoTarget,
    addressTerminated: false,
    existenceConfirmed: false,
    sameTerminatedInstance: false,
    settingsRendered: false,
    containsUsername: false,
    containsUserHome: false,
    containsRedactedPlaceholder: false,
  }

  action initWith(m: Mode): bool = {
    state' = initialState(m)
  }

  action init = initWith(Normal)

  action initNullContextOnStop = initWith(NullContextOnStop)
  action initEarlyTerminated = initWith(EarlyTerminated)
  action initStatusMismatch = initWith(StatusMismatch)
  action initWrongTerminatedPayload = initWith(WrongTerminatedPayload)
  action initUnredactedSettings = initWith(UnredactedSettings)

  // GAP-LC-002: Actor stops itself; context remains non-null after termination.
  action stopSelfActor = all {
    state.actorState == ActorAlive,
    state' = {
      ...state,
      actorState: ActorTerminated,
      contextAvailable: state.mode != NullContextOnStop,
    },
  }

  // GAP-LC-002: Deferred continuation accesses captured context after actor stops.
  action runPostTerminationContinuation = all {
    state.actorState == ActorTerminated,
    state.continuation == ContPending,
    state' = {
      ...state,
      continuation: if (state.contextAvailable) ContSucceeded else ContFailedNpe,
    },
  }

  // GAP-LC-005: ActorSystem.terminate() completes, fulfilling whenTerminated
  // and terminate() with the same Terminated(rootGuardian, true, true).
  action terminateSystem = all {
    not(state.terminateRequested),
    not(state.sysTerminated),
    state' = if (state.mode == WrongTerminatedPayload) {
      ...state,
      terminateRequested: true,
      sysTerminated: true,
      whenTerminatedCompleted: true,
      terminateFutureCompleted: true,
      terminatedTarget: OtherTarget,
      addressTerminated: false,
      existenceConfirmed: false,
      sameTerminatedInstance: false,
    } else {
      ...state,
      terminateRequested: true,
      sysTerminated: true,
      whenTerminatedCompleted: true,
      terminateFutureCompleted: true,
      terminatedTarget: RootGuardian,
      addressTerminated: true,
      existenceConfirmed: true,
      sameTerminatedInstance: true,
    },
  }

  // GAP-LC-006: ActorSystem.settings.toString renders with username redactions.
  action renderSettingsToString = all {
    not(state.settingsRendered),
    state' = if (state.mode == UnredactedSettings) {
      ...state,
      settingsRendered: true,
      containsUsername: true,
      containsUserHome: true,
      containsRedactedPlaceholder: false,
    } else {
      ...state,
      settingsRendered: true,
      containsUsername: false,
      containsUserHome: false,
      containsRedactedPlaceholder: true,
    },
  }

  action idle = all {
    state.continuation != ContPending,
    state.sysTerminated,
    state.settingsRendered,
    state' = state,
  }

  action step = any {
    stopSelfActor,
    runPostTerminationContinuation,
    terminateSystem,
    renderSettingsToString,
    idle,
  }

  val contextNonNullAfterTermination =
    state.actorState == ActorTerminated implies state.contextAvailable

  val continuationSucceedsAfterTermination =
    state.continuation != ContFailedNpe

  val isTerminatedMatchesWhenTerminated =
    state.sysTerminated == state.whenTerminatedCompleted

  val notTerminatedBeforeRequest =
    not(state.terminateRequested) implies not(state.sysTerminated)

  val terminatedPayloadMatchesRootGuardian =
    state.whenTerminatedCompleted implies all {
      state.terminatedTarget == RootGuardian,
      state.addressTerminated,
      state.existenceConfirmed,
      state.terminateFutureCompleted,
      state.sameTerminatedInstance,
    }

  val settingsToStringRedactsUsername =
    state.settingsRendered implies all {
      not(state.containsUsername),
      not(state.containsUserHome),
      state.containsRedactedPlaceholder,
    }

  val invariant = all {
    contextNonNullAfterTermination,
    continuationSucceedsAfterTermination,
    isTerminatedMatchesWhenTerminated,
    notTerminatedBeforeRequest,
    terminatedPayloadMatchesRootGuardian,
    settingsToStringRedactsUsername,
  }

  // Positive witness runs.
  run nonNullContextAfterTerminationTest =
    init
      .then(stopSelfActor).expect(state.actorState == ActorTerminated and state.contextAvailable and invariant)
      .then(runPostTerminationContinuation).expect(state.continuation == ContSucceeded and invariant)

  run isTerminatedStatusTransitionTest =
    init
      .expect(not(state.sysTerminated) and not(state.whenTerminatedCompleted) and invariant)
      .then(terminateSystem).expect(
        state.sysTerminated
          and state.whenTerminatedCompleted
          and state.terminatedTarget == RootGuardian
          and state.addressTerminated
          and state.existenceConfirmed
          and state.sameTerminatedInstance
          and invariant
      )

  run settingsToStringRedactsUsernameTest =
    init
      .then(renderSettingsToString).expect(
        state.settingsRendered
          and not(state.containsUsername)
          and not(state.containsUserHome)
          and state.containsRedactedPlaceholder
          and invariant
      )

  // Negative control runs (each breaks its target leaf invariant and `invariant`).
  run nullContextOnStopBreaksInvariantTest =
    initNullContextOnStop
      .then(stopSelfActor).expect(not(contextNonNullAfterTermination) and not(invariant))
      .then(runPostTerminationContinuation).expect(not(continuationSucceedsAfterTermination) and not(invariant))

  run earlyTerminatedBreaksInvariantTest =
    initEarlyTerminated
      .expect(not(notTerminatedBeforeRequest) and not(terminatedPayloadMatchesRootGuardian) and not(invariant))

  run statusMismatchBreaksInvariantTest =
    initStatusMismatch
      .expect(not(isTerminatedMatchesWhenTerminated) and not(invariant))

  run wrongTerminatedPayloadBreaksInvariantTest =
    initWrongTerminatedPayload
      .then(terminateSystem).expect(not(terminatedPayloadMatchesRootGuardian) and not(invariant))

  run unredactedSettingsBreaksInvariantTest =
    initUnredactedSettings
      .then(renderSettingsToString).expect(not(settingsToStringRedactsUsername) and not(invariant))
}
