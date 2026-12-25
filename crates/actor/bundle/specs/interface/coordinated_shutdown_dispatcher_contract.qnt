// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Contract of where `CoordinatedShutdown` and the end of the system run
// (#2608). Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-717,741-766
//   (the phases and their timeouts run on `internalDispatcher`)
// - actor/src/main/resources/reference.conf:638-651
//   (a blocked default dispatcher must not hold them up)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1031,1335-1363
//   (the termination callbacks run on `dispatcher`, the default one)
module coordinated_shutdown_dispatcher {
  type Place = Nowhere | OnDefault | OnInternal
  type Phase = Idle | Running | Over

  // Whether an actor blocks the only thread of the default dispatcher.
  var defaultBlocked: bool
  var phase: Phase
  // Where the task of the first phase, the task of the next phase and the
  // termination callback ran.
  var workOn: Place
  var nextPhaseOn: Place
  var callbacksOn: Place

  action init: bool = all {
    defaultBlocked' = false,
    phase' = Idle,
    workOn' = Nowhere,
    nextPhaseOn' = Nowhere,
    callbacksOn' = Nowhere,
  }

  action blockDefault: bool = all {
    not(defaultBlocked),
    phase != Over,
    defaultBlocked' = true,
    phase' = phase,
    workOn' = workOn,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  // The end of the system waits for the actor that blocks the thread.
  action unblockDefault: bool = all {
    defaultBlocked,
    defaultBlocked' = false,
    phase' = phase,
    workOn' = workOn,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = if (phase == Over) OnDefault else callbacksOn,
  }

  action startShutdown: bool = all {
    phase == Idle,
    defaultBlocked' = defaultBlocked,
    phase' = Running,
    workOn' = OnInternal,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  action phaseCompletes: bool = all {
    phase == Running,
    defaultBlocked' = defaultBlocked,
    phase' = Over,
    workOn' = workOn,
    nextPhaseOn' = OnInternal,
    callbacksOn' = if (defaultBlocked) Nowhere else OnDefault,
  }

  action phaseTimesOut: bool = all {
    phase == Running,
    defaultBlocked' = defaultBlocked,
    phase' = Over,
    workOn' = workOn,
    nextPhaseOn' = OnInternal,
    callbacksOn' = if (defaultBlocked) Nowhere else OnDefault,
  }

  action stayOver: bool = all {
    phase == Over,
    not(defaultBlocked),
    defaultBlocked' = defaultBlocked,
    phase' = phase,
    workOn' = workOn,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  action step = any {
    blockDefault,
    unblockDefault,
    startShutdown,
    phaseCompletes,
    phaseTimesOut,
    stayOver,
  }

  // The broken versions of the negative controls.
  action mutantWorkWaitsForDefault: bool = all {
    phase == Idle,
    defaultBlocked,
    defaultBlocked' = defaultBlocked,
    phase' = Running,
    workOn' = workOn,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  action mutantWorkOnDefault: bool = all {
    phase == Idle,
    defaultBlocked' = defaultBlocked,
    phase' = Running,
    workOn' = OnDefault,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  action mutantTimeoutWaitsForDefault: bool = all {
    phase == Running,
    defaultBlocked,
    defaultBlocked' = defaultBlocked,
    phase' = Over,
    workOn' = workOn,
    nextPhaseOn' = nextPhaseOn,
    callbacksOn' = callbacksOn,
  }

  action mutantCallbacksOnInternal: bool = all {
    phase == Running,
    not(defaultBlocked),
    defaultBlocked' = defaultBlocked,
    phase' = Over,
    workOn' = workOn,
    nextPhaseOn' = OnInternal,
    callbacksOn' = OnInternal,
  }

  // The steps of the negative controls.
  action stepMutantWorkWaitsForDefault = any { step, mutantWorkWaitsForDefault }
  action stepMutantWorkOnDefault = any { step, mutantWorkOnDefault }
  action stepMutantTimeoutWaitsForDefault = any { step, mutantTimeoutWaitsForDefault }
  action stepMutantCallbacksOnInternal = any { step, mutantCallbacksOnInternal }

  val shutdownNeverWaits = all {
    phase != Idle implies workOn == OnInternal,
    phase == Over implies nextPhaseOn == OnInternal,
  }
  val callbacksRunOnDefault = callbacksOn != OnInternal

  val invariant = all {
    shutdownNeverWaits,
    callbacksRunOnDefault,
  }

  run blockedDefaultStillRunsAndTimesOutTest =
    init
      .then(blockDefault)
      .then(startShutdown).expect(workOn == OnInternal and invariant)
      .then(phaseTimesOut).expect(nextPhaseOn == OnInternal and callbacksOn == Nowhere and invariant)
      .then(unblockDefault).expect(callbacksOn == OnDefault and invariant)

  run mutantWorkWaitsForDefaultTest =
    init.then(blockDefault).then(mutantWorkWaitsForDefault).expect(not(invariant))
  run mutantWorkOnDefaultTest = init.then(mutantWorkOnDefault).expect(not(invariant))
  run mutantTimeoutWaitsForDefaultTest =
    init.then(blockDefault).then(startShutdown).then(mutantTimeoutWaitsForDefault).expect(not(invariant))
  run mutantCallbacksOnInternalTest =
    init.then(startShutdown).then(mutantCallbacksOnInternal).expect(not(invariant))
}
