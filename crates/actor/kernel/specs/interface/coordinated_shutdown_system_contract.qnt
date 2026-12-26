// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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
//
// Extended in #47 (`CoordinatedShutdown.scala:216-296,829-874`,
// `CoordinatedShutdownSpec.scala:585-663,761-807`) with `ShutdownHooks` system
// hook registration/cleanup, user hook registration/cancellation, and
// post-termination extension access.
//
// Extended in #144 (`CoordinatedShutdown.scala:188,224-231,238-276`) with
// `exit-jvm`: the `actor-system-terminate` task exits the process with the
// configured exit code. A running process shutdown hook (`runningJvmHook`)
// holds back only the exit that follows termination; with termination off the
// process exits at once (`:271-273`). While that hook runs, the system hook is
// not cleaned up either. When termination outlasts the phase timeout, a
// waiter exits before termination completes (`:250-262`), but only on a host
// whose wait clock can measure that timeout (`waitClock`).
module coordinated_shutdown_system {
  type Reason = NoReason | TerminateReason | CustomReason
  type Mode = Wired | Unwired
  type TerminateDecision = DoNothing | ExitImmediately | TerminateOnly | TerminateAndExit

  type System = {
    mode: Mode,
    runByTerminate: bool,
    terminateActorSystem: bool,
    runByShutdownHook: bool,
    jvmShutdownHooks: bool,
    exitProcess: bool,
    runningShutdownHook: bool,
    exitCode: int,
    waitClock: bool,
    timeoutFirst: bool,
    configRejected: bool,
    waitsForActor: bool,
    actorAlive: bool,
    reason: Reason,
    terminated: bool,
    directTerminated: bool,
    processExited: bool,
    exitedCode: int,
    exitedBeforeTermination: bool,
    runDone: bool,
    systemHookRegistered: bool,
    userHookRegistered: bool,
    extensionAccessedAfterTermination: bool,
    shutdownInProgress: bool,
    reentryObserved: bool,
    userHookCancelledWhileInProgress: bool,
    userHookAdmittedWhileInProgress: bool,
    discardedUserHookLeaked: bool,
  }

  var system: System

  pure def configValid(runByTerminate: bool, terminateActorSystem: bool): bool =
    runByTerminate implies terminateActorSystem

  pure def shouldExitNow(exitProcess: bool, runningShutdownHook: bool): bool =
    exitProcess and not(runningShutdownHook)

  pure def decideSystemTerminate(
    terminateActorSystem: bool,
    exitProcess: bool,
    runningShutdownHook: bool,
  ): TerminateDecision = {
    if (terminateActorSystem)
      if (shouldExitNow(exitProcess, runningShutdownHook)) TerminateAndExit else TerminateOnly
    else if (exitProcess) ExitImmediately
    else DoNothing
  }

  // Pure shutdown-hook admission and gating predicates (#390, proved in Lean 4
  // under `tools/lean/product/ShutdownHookPolicy/`).
  pure def shouldRegisterSystemHook(jvmShutdownHooks: bool, runByShutdownHook: bool): bool =
    jvmShutdownHooks and runByShutdownHook

  pure def shouldAdmitUserHook(shutdownStarted: bool, hasShutdownHooks: bool): bool =
    not(shutdownStarted) and hasShutdownHooks

  pure def shouldCleanupSystemHook(runningJvmHook: bool, hasSystemHook: bool): bool =
    not(runningJvmHook) and hasSystemHook

  pure def started(s: System): bool = s.reason != NoReason

  // Termination removes the system hook unless a process shutdown hook is
  // running (`cleanupActorSystemJvmHook`, `CoordinatedShutdown.scala:224-231`).
  pure def hookAfterTermination(s: System): bool =
    s.runningShutdownHook and s.systemHookRegistered

  pure def hooksCount(s: System): int =
    (if (s.systemHookRegistered) 1 else 0) + (if (s.userHookRegistered) 1 else 0)

  // The run has opened its phases: it ends once no task waits, applies
  // decideSystemTerminate for actor-system termination and process exit, and
  // cleans up the system hook once terminated.
  pure def settle(s: System): System =
    if (s.configRejected)
      s
    else if (s.mode == Wired and started(s) and not(s.waitsForActor and s.actorAlive)) {
      val decision = decideSystemTerminate(s.terminateActorSystem, s.exitProcess, s.runningShutdownHook)
      val willTerminate = (decision == TerminateOnly) or (decision == TerminateAndExit)
      val willExit = (decision == ExitImmediately) or (decision == TerminateAndExit)
      val nowTerminated = s.terminated or willTerminate
      val waiterExits = decision == TerminateAndExit and s.waitClock and s.timeoutFirst
      {
        ...s,
        terminated: nowTerminated,
        // Termination stops every actor of the system.
        actorAlive: s.actorAlive and not(nowTerminated),
        systemHookRegistered: if (nowTerminated) hookAfterTermination(s) else s.systemHookRegistered,
        processExited: s.processExited or willExit,
        exitedCode: if (not(s.processExited) and willExit) s.exitCode else s.exitedCode,
        exitedBeforeTermination: s.exitedBeforeTermination or (not(s.processExited) and waiterExits),
        runDone: true,
      }
    } else if (s.mode == Unwired and started(s))
      { ...s, runDone: not(s.waitsForActor and s.actorAlive) }
    else s

  pure def startRun(s: System, reason: Reason): System =
    settle(if (started(s)) s else { ...s, reason: reason })

  action initFull(
    runByTerminate: bool,
    terminateActorSystem: bool,
    runByShutdownHook: bool,
    jvmShutdownHooks: bool,
    exitProcess: bool,
    runningShutdownHook: bool,
    exitCode: int,
    waitClock: bool,
    timeoutFirst: bool,
    waitsForActor: bool,
    mode: Mode,
  ): bool = {
    val rejected = not(configValid(runByTerminate, terminateActorSystem))
    system' = {
      mode: mode,
      runByTerminate: runByTerminate,
      terminateActorSystem: terminateActorSystem,
      runByShutdownHook: runByShutdownHook,
      jvmShutdownHooks: jvmShutdownHooks,
      exitProcess: exitProcess,
      runningShutdownHook: runningShutdownHook,
      exitCode: exitCode,
      waitClock: waitClock,
      timeoutFirst: timeoutFirst,
      configRejected: rejected,
      waitsForActor: waitsForActor,
      actorAlive: not(rejected),
      reason: NoReason,
      terminated: false,
      directTerminated: false,
      processExited: false,
      exitedCode: 0,
      exitedBeforeTermination: false,
      runDone: false,
      systemHookRegistered: not(rejected) and shouldRegisterSystemHook(jvmShutdownHooks, runByShutdownHook),
      userHookRegistered: false,
      extensionAccessedAfterTermination: false,
      shutdownInProgress: false,
      reentryObserved: false,
      userHookCancelledWhileInProgress: false,
      userHookAdmittedWhileInProgress: false,
      discardedUserHookLeaked: false,
    }
  }

  action initWith(
    runByTerminate: bool,
    terminateActorSystem: bool,
    runByShutdownHook: bool,
    jvmShutdownHooks: bool,
    waitsForActor: bool,
    mode: Mode,
  ): bool =
    initFull(runByTerminate, terminateActorSystem, runByShutdownHook, jvmShutdownHooks, false, false, 0, true, false, waitsForActor, mode)

  // exit-jvm inits keep the default hook settings (both on).
  action initWithExit(
    runByTerminate: bool,
    terminateActorSystem: bool,
    exitProcess: bool,
    runningShutdownHook: bool,
    exitCode: int,
    waitsForActor: bool,
    mode: Mode,
  ): bool =
    initFull(runByTerminate, terminateActorSystem, true, true, exitProcess, runningShutdownHook, exitCode, true, false, waitsForActor, mode)

  action initWaiting = initWith(true, true, true, true, true, Wired)
  action initNoTask = initWith(true, true, true, true, false, Wired)
  action initNotRunByTerminate = initWith(false, true, true, true, true, Wired)
  action initNoTerminateWaiting = initWith(false, false, true, true, true, Wired)
  action initNoTerminateNoTask = initWith(false, false, true, true, false, Wired)
  action initConflictingConfig = initWith(true, false, true, true, false, Wired)
  action initHookOffTerminateOff = initWith(false, false, false, true, false, Wired)
  action initHookOnTerminateOff = initWith(false, false, true, true, false, Wired)
  action initHookOnTerminateOn = initWith(true, true, true, true, false, Wired)
  action initHookOnJvmHooksOff = initWith(true, true, true, false, false, Wired)
  action initUnwired = initWith(true, true, true, true, false, Unwired)
  action initExitAfterTerminate = initWithExit(true, true, true, false, 17, false, Wired)
  action initExitImmediate = initWithExit(false, false, true, false, 23, false, Wired)
  action initExitHookRunning = initWithExit(true, true, true, true, 42, false, Wired)
  action initExitImmediateHookRunning = initWithExit(false, false, true, true, 31, false, Wired)
  // Termination outlasts the actor-system-terminate phase timeout.
  action initExitOnPhaseTimeout = initFull(true, true, true, true, true, false, 19, true, true, false, Wired)
  action initExitWithoutWaitClock = initFull(true, true, true, true, true, false, 29, false, true, false, Wired)

  action terminate = all {
    not(system.configRejected),
    not(system.terminated),
    system' = if (system.mode == Wired and system.runByTerminate) startRun(system, TerminateReason)
      // Ending the system directly stops its actors and cleans up the system hook.
      else settle({
        ...system,
        terminated: true,
        directTerminated: true,
        actorAlive: false,
        systemHookRegistered: hookAfterTermination(system),
      }),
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

  action beginShutdownInProgress = all {
    not(system.configRejected),
    not(system.shutdownInProgress),
    system' = { ...system, shutdownInProgress: true },
  }

  action endShutdownInProgress = all {
    not(system.configRejected),
    system.shutdownInProgress,
    system' = { ...system, shutdownInProgress: false },
  }

  action addUserHook = all {
    not(system.configRejected),
    not(system.userHookRegistered),
    system' =
      if (shouldAdmitUserHook(started(system), true) and not(system.shutdownInProgress))
        { ...system, userHookRegistered: true }
      else
        system,
  }

  action reenterAddUserHook = all {
    not(system.configRejected),
    not(system.userHookRegistered),
    shouldAdmitUserHook(started(system), true),
    not(system.shutdownInProgress),
    system' = { ...system, userHookRegistered: true, reentryObserved: true },
  }

  action cancelUserHook = all {
    not(system.configRejected),
    system.userHookRegistered,
    system' =
      if (system.shutdownInProgress)
        system
      else
        { ...system, userHookRegistered: false },
  }

  action discardUserHook = all {
    not(system.configRejected),
    system.userHookRegistered,
    system' = { ...system, userHookRegistered: false },
  }

  action accessExtensionAfterTermination = all {
    not(system.configRejected),
    system.terminated,
    not(system.extensionAccessedAfterTermination),
    system' = { ...system, extensionAccessedAfterTermination: true, systemHookRegistered: false },
  }

  // An ended or rejected system stays as it is.
  action idle = all {
    system.terminated or system.configRejected,
    system' = system,
  }

  action step = any {
    terminate,
    runCustom,
    stopActor,
    beginShutdownInProgress,
    endShutdownInProgress,
    addUserHook,
    reenterAddUserHook,
    cancelUserHook,
    discardUserHook,
    accessExtensionAfterTermination,
    idle,
  }

  action init = any {
    initWaiting,
    initNoTask,
    initNotRunByTerminate,
    initNoTerminateWaiting,
    initNoTerminateNoTask,
    initConflictingConfig,
    initHookOffTerminateOff,
    initHookOnJvmHooksOff,
    initExitAfterTerminate,
    initExitImmediate,
    initExitHookRunning,
    initExitImmediateHookRunning,
    initExitOnPhaseTimeout,
    initExitWithoutWaitClock,
  }

  // Negative-control broken transitions (never wired into init or step).
  action runCustomBugTerminatesWhenOff = all {
    not(system.configRejected),
    not(system.terminated),
    system' = { ...startRun(system, CustomReason), terminated: true, systemHookRegistered: false },
  }

  action runCustomBugExitsWhenOff = all {
    not(system.configRejected),
    not(system.terminated),
    system' = { ...startRun(system, CustomReason), processExited: true, exitedCode: system.exitCode },
  }

  action runCustomBugExitsDuringHook = all {
    not(system.configRejected),
    not(system.terminated),
    system' = { ...startRun(system, CustomReason), processExited: true, exitedCode: system.exitCode },
  }

  action stopActorBugTerminatesWhenOff = all {
    not(system.configRejected),
    system.actorAlive,
    not(system.terminated),
    system' = { ...settle({ ...system, actorAlive: false }), terminated: true, systemHookRegistered: false },
  }

  action initBugAcceptsConflictingConfig =
    system' = {
      mode: Wired,
      runByTerminate: true,
      terminateActorSystem: false,
      runByShutdownHook: true,
      jvmShutdownHooks: true,
      exitProcess: false,
      runningShutdownHook: false,
      exitCode: 0,
      waitClock: true,
      timeoutFirst: false,
      configRejected: false,
      waitsForActor: false,
      actorAlive: true,
      reason: NoReason,
      terminated: false,
      directTerminated: false,
      processExited: false,
      exitedCode: 0,
      exitedBeforeTermination: false,
      runDone: false,
      systemHookRegistered: true,
      userHookRegistered: false,
      extensionAccessedAfterTermination: false,
      shutdownInProgress: false,
      reentryObserved: false,
      userHookCancelledWhileInProgress: false,
      userHookAdmittedWhileInProgress: false,
      discardedUserHookLeaked: false,
    }

  action initBugRegistersSystemHookWhenJvmHooksOff =
    system' = {
      mode: Wired, runByTerminate: true, terminateActorSystem: true,
      runByShutdownHook: true, jvmShutdownHooks: false, exitProcess: false,
      runningShutdownHook: false, exitCode: 0, waitClock: true, timeoutFirst: false, configRejected: false,
      waitsForActor: false, actorAlive: true, reason: NoReason,
      terminated: false, directTerminated: false, processExited: false,
      exitedCode: 0, exitedBeforeTermination: false, runDone: false,
      systemHookRegistered: true, userHookRegistered: false,
      extensionAccessedAfterTermination: false,
      shutdownInProgress: false, reentryObserved: false,
      userHookCancelledWhileInProgress: false,
      userHookAdmittedWhileInProgress: false,
      discardedUserHookLeaked: false,
    }

  action terminateBugLeaksSystemHook = all {
    not(system.configRejected),
    not(system.terminated),
    system' = { ...startRun(system, TerminateReason), terminated: true, systemHookRegistered: true },
  }

  action accessExtensionBugReRegistersSystemHook = all {
    not(system.configRejected),
    system.terminated,
    system' = { ...system, extensionAccessedAfterTermination: true, systemHookRegistered: true },
  }

  action cancelUserHookBugClearsDuringShutdownInProgress = all {
    not(system.configRejected),
    system.userHookRegistered,
    system.shutdownInProgress,
    system' = { ...system, userHookRegistered: false, userHookCancelledWhileInProgress: true },
  }

  action addUserHookBugAdmitsDuringShutdownInProgress = all {
    not(system.configRejected),
    not(system.userHookRegistered),
    system.shutdownInProgress,
    system' = { ...system, userHookRegistered: true, userHookAdmittedWhileInProgress: true },
  }

  action discardUserHookBugLeavesRegistered = all {
    not(system.configRejected),
    system.userHookRegistered,
    system' = { ...system, userHookRegistered: true, discardedUserHookLeaked: true },
  }

  val invariant = all {
    // Contradictory config (run-by-actor-system-terminate=on && terminate-actor-system=off) is rejected.
    system.configRejected == not(configValid(system.runByTerminate, system.terminateActorSystem)),
    // A rejected configuration never starts a system, actor, shutdown run, or hooks.
    system.configRejected implies (
      not(system.actorAlive)
        and not(started(system))
        and not(system.terminated)
        and not(system.directTerminated)
        and not(system.processExited)
        and not(system.runDone)
        and not(system.systemHookRegistered)
        and not(system.userHookRegistered)
        and not(system.shutdownInProgress)
        and not(system.reentryObserved)
    ),
    // A run that has ended has ended its system when terminate-actor-system=on.
    (system.runDone and system.terminateActorSystem) implies system.terminated,
    // When terminate-actor-system=off, a shutdown run alone never ends the system.
    not(system.terminateActorSystem) implies (system.terminated implies system.directTerminated),
    // A terminated system has stopped its actors.
    system.terminated implies not(system.actorAlive),
    // Direct termination ends the system and stops its actors.
    system.directTerminated implies (system.terminated and not(system.actorAlive)),
    // A run waits for the actor its task names.
    (system.runDone and system.waitsForActor) implies not(system.actorAlive),
    // Wired to terminate, the system ends only through a run.
    (system.terminated and system.runByTerminate) implies started(system),
    // Not wired to terminate, terminating alone runs no shutdown.
    not(system.runByTerminate) implies system.reason != TerminateReason,
    // Before termination, the system hook is registered iff both flags are enabled.
    (not(system.configRejected) and not(system.terminated))
      implies (system.systemHookRegistered == shouldRegisterSystemHook(system.jvmShutdownHooks, system.runByShutdownHook)),
    // After termination, the system hook is removed unless a shutdown hook is running.
    (system.terminated and not(system.runningShutdownHook)) implies not(system.systemHookRegistered),
    // Process exit never follows termination while a shutdown hook is running.
    (system.runningShutdownHook and system.terminateActorSystem) implies not(system.processExited),
    // Process exit never happens when exit-process is off.
    not(system.exitProcess) implies not(system.processExited),
    // A completed run exits with the configured exit code iff exit-process is on
    // and no shutdown hook holds back the exit after termination.
    (system.runDone and system.exitProcess and not(system.terminateActorSystem and system.runningShutdownHook)) implies (
      system.processExited and system.exitedCode == system.exitCode
    ),
    // The process exits before termination only after a measured phase timeout.
    system.exitedBeforeTermination implies (system.waitClock and system.timeoutFirst),
    // A measured phase timeout exits before termination completes.
    (system.runDone and system.processExited and system.terminateActorSystem and system.waitClock and system.timeoutFirst)
      implies system.exitedBeforeTermination,
    // Abnormal hook transitions: in-flight ShutdownInProgress never cancels or admits,
    // and discarding an unexecuted hook closure never leaves it registered.
    not(system.userHookCancelledWhileInProgress),
    not(system.userHookAdmittedWhileInProgress),
    not(system.discardedUserHookLeaked),
  }

  run terminateWaitsForTheActorTest =
    initWaiting
      .then(terminate).expect(system.reason == TerminateReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.terminated and system.runDone and not(system.systemHookRegistered) and invariant)

  run terminateWithoutTasksTest =
    initNoTask
      .then(terminate).expect(system.reason == TerminateReason and system.runDone and not(system.systemHookRegistered) and invariant)

  run runEndsTheSystemTest =
    initWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(terminate).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.reason == CustomReason and system.terminated and not(system.systemHookRegistered) and invariant)

  run notRunByTerminateTest =
    initNotRunByTerminate
      .then(terminate).expect(system.reason == NoReason and system.terminated and not(system.systemHookRegistered) and invariant)

  run terminateDirectlyWhileARunWaitsTest =
    initNotRunByTerminate
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and invariant)
      .then(terminate).expect(system.terminated and system.runDone and not(system.systemHookRegistered) and invariant)

  run terminateOffRunLeavesSystemAliveTest =
    initNoTerminateNoTask
      .then(runCustom).expect(system.reason == CustomReason and system.runDone and not(system.terminated) and invariant)
      .then(terminate).expect(system.reason == CustomReason and system.runDone and system.terminated and not(system.systemHookRegistered) and invariant)

  run terminateOffWaitsForActorAndLeavesSystemAliveTest =
    initNoTerminateWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and not(system.terminated) and invariant)
      .then(stopActor).expect(system.reason == CustomReason and system.runDone and not(system.terminated) and not(system.actorAlive) and invariant)
      .then(terminate).expect(system.reason == CustomReason and system.runDone and system.terminated and not(system.systemHookRegistered) and invariant)

  run conflictingConfigIsRejectedTest =
    initConflictingConfig
      .expect(system.configRejected and not(system.actorAlive) and not(system.terminated) and invariant)
      .then(idle).expect(system.configRejected and not(system.terminated) and invariant)

  // Shutdown hook registration, cancellation, and post-termination extension access (#47).
  run userHookWithRunByHookOffTerminateOffTest =
    initHookOffTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(hooksCount(system) == 0 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run userHookWithRunByHookOnTerminateOffTest =
    initHookOnTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 2 and invariant)
      .then(cancelUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run userHookWithRunByHookOnTerminateOnTest =
    initHookOnTerminateOn
      .then(addUserHook).expect(hooksCount(system) == 2 and invariant)
      .then(cancelUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run userHookWithRunByHookOnJvmHooksOffTest =
    initHookOnJvmHooksOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(hooksCount(system) == 0 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run accessExtensionAfterTerminationTest =
    initHookOnTerminateOn
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)
      .then(accessExtensionAfterTermination).expect(system.extensionAccessedAfterTermination and hooksCount(system) == 0 and invariant)

  // exit-jvm process termination (#144).
  run exitProcessAfterTerminateTest =
    initExitAfterTerminate
      .then(runCustom).expect(system.terminated and system.processExited and system.exitedCode == 17 and system.runDone and invariant)

  run exitProcessImmediateWhenTerminateOffTest =
    initExitImmediate
      .then(runCustom).expect(not(system.terminated) and system.processExited and system.exitedCode == 23 and system.runDone and invariant)

  run exitProcessSkippedWhenHookRunningTest =
    initExitHookRunning
      .then(runCustom).expect(system.terminated and not(system.processExited) and system.systemHookRegistered and system.runDone and invariant)

  run exitProcessImmediateWhileHookRunningTest =
    initExitImmediateHookRunning
      .then(runCustom).expect(not(system.terminated) and system.processExited and system.exitedCode == 31 and system.runDone and invariant)

  run exitProcessOnPhaseTimeoutTest =
    initExitOnPhaseTimeout
      .then(runCustom).expect(system.terminated and system.exitedCode == 19 and system.exitedBeforeTermination and invariant)

  run exitProcessWaitsWithoutWaitClockTest =
    initExitWithoutWaitClock
      .then(runCustom).expect(system.terminated and system.exitedCode == 29 and not(system.exitedBeforeTermination) and invariant)

  // Abnormal hook transitions (#390): in-flight ShutdownInProgress refusal and retry,
  // discarded unexecuted hook closure, and callback reentrancy.
  run cancelRefusedDuringShutdownInProgressThenSucceedsTest =
    initHookOffTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(beginShutdownInProgress).expect(system.shutdownInProgress and hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(system.userHookRegistered and hooksCount(system) == 1 and invariant)
      .then(endShutdownInProgress).expect(not(system.shutdownInProgress) and hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(not(system.userHookRegistered) and hooksCount(system) == 0 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run addUserHookRefusedDuringShutdownInProgressTest =
    initHookOffTerminateOff
      .then(beginShutdownInProgress).expect(system.shutdownInProgress and hooksCount(system) == 0 and invariant)
      .then(addUserHook).expect(not(system.userHookRegistered) and hooksCount(system) == 0 and invariant)
      .then(endShutdownInProgress).expect(not(system.shutdownInProgress) and hooksCount(system) == 0 and invariant)
      .then(addUserHook).expect(system.userHookRegistered and hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(not(system.userHookRegistered) and hooksCount(system) == 0 and invariant)

  run discardedUserHookClearsRegistrationTest =
    initHookOffTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(discardUserHook).expect(not(system.userHookRegistered) and hooksCount(system) == 0 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)

  run reentrantHookCallbackSucceedsTest =
    initHookOffTerminateOff
      .then(reenterAddUserHook).expect(system.reentryObserved and hooksCount(system) == 1 and invariant)
      .then(cancelUserHook).expect(hooksCount(system) == 0 and invariant)
      .then(terminate).expect(system.terminated and hooksCount(system) == 0 and invariant)
  // Negative controls: each broken behavior violates invariant.
  run unwiredTest =
    initUnwired
      .then(runCustom).expect(system.runDone and not(system.terminated) and not(invariant))

  run exitProcessBugExitsWhenOffTest =
    initNoTask
      .then(runCustomBugExitsWhenOff).expect(system.runDone and system.processExited and not(invariant))

  run exitProcessBugExitsDuringHookTest =
    initExitHookRunning
      .then(runCustomBugExitsDuringHook).expect(system.runDone and system.processExited and not(invariant))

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

  run bugRegistersSystemHookWhenJvmHooksOffTest =
    initBugRegistersSystemHookWhenJvmHooksOff
      .expect(system.systemHookRegistered and not(system.jvmShutdownHooks) and not(invariant))

  run bugLeaksSystemHookOnTerminationTest =
    initHookOnTerminateOn
      .then(terminateBugLeaksSystemHook).expect(system.terminated and system.systemHookRegistered and not(invariant))

  run bugPostTerminationExtensionLeaksHookTest =
    initHookOnTerminateOn
      .then(terminate).expect(system.terminated and not(system.systemHookRegistered) and invariant)
      .then(accessExtensionBugReRegistersSystemHook).expect(system.terminated and system.systemHookRegistered and not(invariant))

  run bugCancelUserHookClearsDuringShutdownInProgressTest =
    initHookOffTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(beginShutdownInProgress).expect(system.shutdownInProgress and hooksCount(system) == 1 and invariant)
      .then(cancelUserHookBugClearsDuringShutdownInProgress).expect(not(system.userHookRegistered) and not(invariant))

  run bugAddUserHookAdmitsDuringShutdownInProgressTest =
    initHookOffTerminateOff
      .then(beginShutdownInProgress).expect(system.shutdownInProgress and hooksCount(system) == 0 and invariant)
      .then(addUserHookBugAdmitsDuringShutdownInProgress).expect(system.userHookRegistered and not(invariant))

  run bugDiscardUserHookLeavesRegisteredTest =
    initHookOffTerminateOff
      .then(addUserHook).expect(hooksCount(system) == 1 and invariant)
      .then(discardUserHookBugLeavesRegistered).expect(system.userHookRegistered and not(invariant))
}
