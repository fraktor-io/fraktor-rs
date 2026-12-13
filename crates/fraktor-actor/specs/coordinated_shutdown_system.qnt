// SPDX-License-Identifier: Apache-2.0
//
// The coordinated shutdown wired to its actor system (#1261, #1866), from Pekko
// v2.0.0: `ActorSystem.Settings` configuration validation
// (actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:473-480),
// `ActorSystemImpl.terminate` and `finalTerminate`
// (actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148),
// `initPhaseActorSystemTerminate` and `addActorTerminationTask`
// (actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:238-276
// and 648-656), and `CoordinatedShutdownSpec.scala:573-620`.
//
// One system with the default phases. `before-actor-system-terminate` may
// hold an actor termination task that waits for one live actor; the last
// phase, `actor-system-terminate`, terminates the system when
// `terminate-actor-system` is on and leaves it running when off. `terminate`
// runs the shutdown with ActorSystemTerminateReason when
// `run-by-actor-system-terminate` is on and terminates the system directly
// when it is off. Combining `run-by-actor-system-terminate = on` with
// `terminate-actor-system = off` is rejected as a configuration contradiction.
// A run started with another reason ends the system only when
// `terminate-actor-system` is on. Ending the system directly stops its actors,
// so a run that waits for one of them then ends.
//
// `Unwired` stands for the code before #1261: `terminate` ended the system
// directly and a run never ended it. Broken transitions not wired into `step`
// (`runCustomBugTerminatesWhenOff`, `stopActorBugTerminatesWhenOff`,
// `initBugAcceptsConflictingConfig`) serve as negative controls that violate
// `invariant`.
module coordinated_shutdown_system {
  type Reason = NoReason | TerminateReason | CustomReason
  type Mode = Wired | Unwired

  type System = {
    mode: Mode,
    runByTerminate: bool,
    terminateActorSystem: bool,
    configRejected: bool,
    waitsForActor: bool,
    actorAlive: bool,
    reason: Reason,
    terminated: bool,
    directTerminated: bool,
    runDone: bool,
  }

  var system: System

  pure def configValid(runByTerminate: bool, terminateActorSystem: bool): bool =
    runByTerminate implies terminateActorSystem

  pure def started(s: System): bool = s.reason != NoReason

  // The run has opened its phases: it ends once no task waits, and ends the
  // system when terminate-actor-system is on.
  pure def settle(s: System): System =
    if (s.configRejected)
      s
    else if (s.mode == Wired and started(s) and not(s.waitsForActor and s.actorAlive))
      { ...s, terminated: s.terminated or s.terminateActorSystem, runDone: true }
    else if (s.mode == Unwired and started(s))
      { ...s, runDone: not(s.waitsForActor and s.actorAlive) }
    else s

  pure def startRun(s: System, reason: Reason): System =
    settle(if (started(s)) s else { ...s, reason: reason })

  action initWith(
    runByTerminate: bool,
    terminateActorSystem: bool,
    waitsForActor: bool,
    mode: Mode,
  ): bool = {
    val rejected = not(configValid(runByTerminate, terminateActorSystem))
    system' = {
      mode: mode,
      runByTerminate: runByTerminate,
      terminateActorSystem: terminateActorSystem,
      configRejected: rejected,
      waitsForActor: waitsForActor,
      actorAlive: not(rejected),
      reason: NoReason,
      terminated: false,
      directTerminated: false,
      runDone: false,
    }
  }

  action initWaiting = initWith(true, true, true, Wired)
  action initNoTask = initWith(true, true, false, Wired)
  action initNotRunByTerminate = initWith(false, true, true, Wired)
  action initNoTerminateWaiting = initWith(false, false, true, Wired)
  action initNoTerminateNoTask = initWith(false, false, false, Wired)
  action initConflictingConfig = initWith(true, false, false, Wired)
  action initUnwired = initWith(true, true, false, Unwired)

  action terminate = all {
    not(system.configRejected),
    not(system.terminated),
    system' = if (system.mode == Wired and system.runByTerminate) startRun(system, TerminateReason)
      // Ending the system directly stops its actors, the waited one too.
      else settle({ ...system, terminated: true, directTerminated: true, actorAlive: false }),
  }

  action runCustom = all {
    not(system.configRejected),
    not(system.terminated),
    system' = startRun(system, CustomReason),
  }

  action stopActor = all {
    not(system.configRejected),
    system.actorAlive,
    not(system.terminated),
    system' = settle({ ...system, actorAlive: false }),
  }

  // An ended or rejected system stays as it is.
  action idle = all {
    system.terminated or system.configRejected,
    system' = system,
  }

  action step = any { terminate, runCustom, stopActor, idle }

  action init = any {
    initWaiting,
    initNoTask,
    initNotRunByTerminate,
    initNoTerminateWaiting,
    initNoTerminateNoTask,
    initConflictingConfig,
  }

  // Negative-control broken transitions (never wired into init or step).
  action runCustomBugTerminatesWhenOff = all {
    not(system.configRejected),
    not(system.terminated),
    system' = { ...startRun(system, CustomReason), terminated: true },
  }

  action stopActorBugTerminatesWhenOff = all {
    not(system.configRejected),
    system.actorAlive,
    not(system.terminated),
    system' = { ...settle({ ...system, actorAlive: false }), terminated: true },
  }

  action initBugAcceptsConflictingConfig =
    system' = {
      mode: Wired,
      runByTerminate: true,
      terminateActorSystem: false,
      configRejected: false,
      waitsForActor: false,
      actorAlive: true,
      reason: NoReason,
      terminated: false,
      directTerminated: false,
      runDone: false,
    }

  val invariant = all {
    // Contradictory config (run-by-actor-system-terminate=on && terminate-actor-system=off) is rejected.
    system.configRejected == not(configValid(system.runByTerminate, system.terminateActorSystem)),
    // A rejected configuration never starts a system, actor, or shutdown run.
    system.configRejected implies (
      not(system.actorAlive)
        and not(started(system))
        and not(system.terminated)
        and not(system.directTerminated)
        and not(system.runDone)
    ),
    // A run that has ended has ended its system when terminate-actor-system=on.
    (system.runDone and system.terminateActorSystem) implies system.terminated,
    // When terminate-actor-system=off, a shutdown run alone never ends the system.
    not(system.terminateActorSystem) implies (system.terminated implies system.directTerminated),
    // Direct termination ends the system and stops its actors.
    system.directTerminated implies (system.terminated and not(system.actorAlive)),
    // A run waits for the actor its task names.
    (system.runDone and system.waitsForActor) implies not(system.actorAlive),
    // Wired to terminate, the system ends only through a run.
    (system.terminated and system.runByTerminate) implies started(system),
    // Not wired to terminate, terminating alone runs no shutdown.
    not(system.runByTerminate) implies system.reason != TerminateReason,
  }

  run terminateWaitsForTheActorTest =
    initWaiting
      .then(terminate).expect(system.reason == TerminateReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.terminated and system.runDone and invariant)

  run terminateWithoutTasksTest =
    initNoTask
      .then(terminate).expect(system.reason == TerminateReason and system.runDone and invariant)

  run runEndsTheSystemTest =
    initWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(terminate).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.reason == CustomReason and system.terminated and invariant)

  run notRunByTerminateTest =
    initNotRunByTerminate
      .then(terminate).expect(system.reason == NoReason and system.terminated and invariant)

  run terminateDirectlyWhileARunWaitsTest =
    initNotRunByTerminate
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and invariant)
      .then(terminate).expect(system.terminated and system.runDone and invariant)

  run terminateOffRunLeavesSystemAliveTest =
    initNoTerminateNoTask
      .then(runCustom).expect(system.reason == CustomReason and system.runDone and not(system.terminated) and invariant)
      .then(terminate).expect(system.reason == CustomReason and system.runDone and system.terminated and invariant)

  run terminateOffWaitsForActorAndLeavesSystemAliveTest =
    initNoTerminateWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and not(system.terminated) and invariant)
      .then(stopActor).expect(system.reason == CustomReason and system.runDone and not(system.terminated) and not(system.actorAlive) and invariant)
      .then(terminate).expect(system.reason == CustomReason and system.runDone and system.terminated and invariant)

  run conflictingConfigIsRejectedTest =
    initConflictingConfig
      .expect(system.configRejected and not(system.actorAlive) and not(system.terminated) and invariant)
      .then(idle).expect(system.configRejected and not(system.terminated) and invariant)

  // Negative controls: each broken behavior violates invariant.
  run unwiredTest =
    initUnwired
      .then(runCustom).expect(system.runDone and not(system.terminated) and not(invariant))

  run terminateOffBugTerminatesOnRunTest =
    initNoTerminateNoTask
      .then(runCustomBugTerminatesWhenOff).expect(system.runDone and system.terminated and not(invariant))

  run terminateOffBugTerminatesAfterActorStopsTest =
    initNoTerminateWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and not(system.terminated) and invariant)
      .then(stopActorBugTerminatesWhenOff).expect(system.runDone and system.terminated and not(invariant))

  run conflictingConfigBugAcceptedTest =
    initBugAcceptsConflictingConfig
      .expect(not(system.configRejected) and not(invariant))
      .then(terminate).expect(system.reason == TerminateReason and system.runDone and not(system.terminated) and not(invariant))
}
