// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of CoordinatedShutdown running its phases and phase
// timeouts on the internal dispatcher rather than the default dispatcher
// (#2608; Pekko v2.0.0 `actor/CoordinatedShutdown.scala:715-717,741-766`,
// `actor/src/main/resources/reference.conf:638-651`).
//
// The default dispatcher may be blocked by user actors. Because
// CoordinatedShutdown submits its phase work and timeouts to the internal
// dispatcher, a phase starts and times out even while the default dispatcher
// is blocked. The negative-control mutant `runsOnDefault` submits shutdown
// work to the default dispatcher instead, so work cannot run while the
// default dispatcher is blocked.
module coordinated_shutdown_dispatcher {
  type Dispatcher = Default | Internal
  type PhaseState = Idle | Running | TimedOut | Done

  var defaultBlocked: bool
  var shutdownTarget: Dispatcher
  var phaseState: PhaseState
  var pendingWork: bool
  var pendingTimeout: bool
  var ranOn: Option[Dispatcher]

  type Option[a] = None | Some(a)

  action initWith(target: Dispatcher): bool = all {
    defaultBlocked' = false,
    shutdownTarget' = target,
    phaseState' = Idle,
    pendingWork' = false,
    pendingTimeout' = false,
    ranOn' = None,
  }

  action init = initWith(Internal)

  pure def canRun(target: Dispatcher, blocked: bool): bool =
    target == Internal or not(blocked)

  action blockDefault: bool = all {
    not(defaultBlocked),
    defaultBlocked' = true,
    shutdownTarget' = shutdownTarget,
    phaseState' = phaseState,
    pendingWork' = pendingWork,
    pendingTimeout' = pendingTimeout,
    ranOn' = ranOn,
  }

  action unblockDefault: bool = all {
    defaultBlocked,
    defaultBlocked' = false,
    shutdownTarget' = shutdownTarget,
    phaseState' = phaseState,
    pendingWork' = pendingWork,
    pendingTimeout' = pendingTimeout,
    ranOn' = ranOn,
  }

  action startShutdown: bool = all {
    phaseState == Idle,
    not(pendingWork),
    defaultBlocked' = defaultBlocked,
    shutdownTarget' = shutdownTarget,
    phaseState' = phaseState,
    pendingWork' = true,
    pendingTimeout' = pendingTimeout,
    ranOn' = ranOn,
  }

  action fireTimeout: bool = all {
    phaseState == Running,
    not(pendingTimeout),
    defaultBlocked' = defaultBlocked,
    shutdownTarget' = shutdownTarget,
    phaseState' = phaseState,
    pendingWork' = pendingWork,
    pendingTimeout' = true,
    ranOn' = ranOn,
  }

  action driveShutdown: bool = all {
    pendingWork or pendingTimeout,
    canRun(shutdownTarget, defaultBlocked),
    defaultBlocked' = defaultBlocked,
    shutdownTarget' = shutdownTarget,
    phaseState' =
      if (pendingWork and phaseState == Idle) Running
      else if (pendingTimeout and phaseState == Running) TimedOut
      else phaseState,
    pendingWork' = false,
    pendingTimeout' = false,
    ranOn' = Some(shutdownTarget),
  }

  action completePhase: bool = all {
    phaseState == Running or phaseState == TimedOut,
    not(pendingWork),
    not(pendingTimeout),
    defaultBlocked' = defaultBlocked,
    shutdownTarget' = shutdownTarget,
    phaseState' = Done,
    pendingWork' = false,
    pendingTimeout' = false,
    ranOn' = ranOn,
  }

  action step = any {
    blockDefault,
    unblockDefault,
    startShutdown,
    fireTimeout,
    driveShutdown,
    completePhase,
  }

  // Shutdown work never runs on the default dispatcher and always makes
  // progress even when the default dispatcher is blocked.
  val runsOnInternalDispatcher =
    ranOn != Some(Default)

  val blockedDefaultDoesNotStallShutdown =
    (pendingWork or pendingTimeout) implies canRun(shutdownTarget, defaultBlocked)

  val invariant = all {
    runsOnInternalDispatcher,
    blockedDefaultDoesNotStallShutdown,
  }

  run blockedDefaultStillRunsAndTimesOutTest =
    init
      .then(blockDefault)
      .then(startShutdown)
      .then(driveShutdown).expect(phaseState == Running and ranOn == Some(Internal) and invariant)
      .then(fireTimeout)
      .then(driveShutdown).expect(phaseState == TimedOut and ranOn == Some(Internal) and invariant)
      .then(completePhase).expect(phaseState == Done and invariant)

  run runsOnDefaultMutantBlockedTest =
    initWith(Default)
      .then(blockDefault)
      .then(startShutdown)
      .expect(not(blockedDefaultDoesNotStallShutdown) and not(invariant))
}
