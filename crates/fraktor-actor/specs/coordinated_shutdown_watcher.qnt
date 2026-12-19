// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// CoordinatedShutdown duplicate task re-registration, post-termination
// extension access, and actor termination watcher tasks (#2097), from
// Pekko v2.0.0:
// - GAP-LC-008: CoordinatedShutdownSpec.scala:206
//   ("re-register the same task if requested")
// - GAP-LC-010: CoordinatedShutdownSpec.scala:651,708,720,732,744
//   ("access extension after system termination",
//    "support actor termination tasks without a stop message",
//    "support actor termination tasks for actors that are already shutdown",
//    "allow watching the same actor twice in the same phase",
//    "allow watching the same actor twice in different phases")
//   and CoordinatedShutdown.scala:224-235, 410-503, 648-657, 913-958.
//
// `Normal` models Pekko v2.0.0 semantics. Broken modes violate each leaf
// invariant and serve as negative controls.
module coordinated_shutdown_watcher {
  type Mode =
    | Normal
    | DeduplicateByName
    | FailExtensionAfterTermination
    | AlwaysSendStopMsg
    | PrematureWatchComplete
    | IgnoreSecondWatch
    | SkipEarlyPhaseWait
    | WaitAfterKnownTermination
    | WaitForAlreadyStoppedActor

  type TaskSlot = SlotEmpty | SlotPending | SlotCancelled | SlotExecuted
  type WatchPhase = PhaseEarly | PhaseLate

  type WatchTask = {
    registered: bool,
    phase: WatchPhase,
    hasStopMsg: bool,
    started: bool,
    done: bool,
  }

  type WatcherState = {
    mode: Mode,
    // GAP-LC-008: 3 distinct cancellable registrations under the same task name.
    t1: TaskSlot,
    t2: TaskSlot,
    t3: TaskSlot,
    duplicatePhaseRan: bool,
    duplicateExecutions: int,
    // GAP-LC-010 L651: extension access after system termination.
    systemTerminated: bool,
    extensionAccessed: bool,
    extensionAccessFailed: bool,
    // GAP-LC-010 L708, L720, L732, L744: actor termination watcher.
    actorAlive: bool,
    alreadySeenTerminated: bool,
    w1: WatchTask,
    w2: WatchTask,
    earlyPhaseRan: bool,
    latePhaseRan: bool,
    stopMessagesSent: int,
  }

  var ws: WatcherState

  pure def emptyWatch: WatchTask = {
    registered: false,
    phase: PhaseEarly,
    hasStopMsg: false,
    started: false,
    done: false,
  }

  pure def initialState(m: Mode): WatcherState = {
    mode: m,
    t1: SlotEmpty,
    t2: SlotEmpty,
    t3: SlotEmpty,
    duplicatePhaseRan: false,
    duplicateExecutions: 0,
    systemTerminated: false,
    extensionAccessed: false,
    extensionAccessFailed: false,
    actorAlive: true,
    alreadySeenTerminated: false,
    w1: emptyWatch,
    w2: emptyWatch,
    earlyPhaseRan: false,
    latePhaseRan: false,
    stopMessagesSent: 0,
  }

  pure def pendingCount(a: TaskSlot, b: TaskSlot, c: TaskSlot): int =
    (if (a == SlotPending) 1 else 0)
      + (if (b == SlotPending) 1 else 0)
      + (if (c == SlotPending) 1 else 0)

  pure def executedCount(a: TaskSlot, b: TaskSlot, c: TaskSlot): int =
    (if (a == SlotExecuted) 1 else 0)
      + (if (b == SlotExecuted) 1 else 0)
      + (if (c == SlotExecuted) 1 else 0)

  pure def runSlot(s: TaskSlot): TaskSlot =
    if (s == SlotPending) SlotExecuted else s

  pure def expectedStops(w1: WatchTask, w2: WatchTask): int =
    (if (w1.started and w1.hasStopMsg) 1 else 0)
      + (if (w2.started and w2.hasStopMsg) 1 else 0)

  pure def earlyPhaseDone(w1: WatchTask, w2: WatchTask): bool = all {
    not(w1.registered and w1.phase == PhaseEarly) or w1.done,
    not(w2.registered and w2.phase == PhaseEarly) or w2.done,
  }

  action initWith(m: Mode): bool = {
    ws' = initialState(m)
  }

  action init = initWith(Normal)

  action initDeduplicateByName = initWith(DeduplicateByName)
  action initFailExtensionAfterTermination = initWith(FailExtensionAfterTermination)
  action initAlwaysSendStopMsg = initWith(AlwaysSendStopMsg)
  action initPrematureWatchComplete = initWith(PrematureWatchComplete)
  action initIgnoreSecondWatch = initWith(IgnoreSecondWatch)
  action initSkipEarlyPhaseWait = initWith(SkipEarlyPhaseWait)
  action initWaitAfterKnownTermination = initWith(WaitAfterKnownTermination)
  action initWaitForAlreadyStoppedActor = initWith(WaitForAlreadyStoppedActor)

  // GAP-LC-008: Register same-name cancellable task (up to 3 distinct instances).
  action registerSameNameTask = all {
    not(ws.duplicatePhaseRan),
    ws.t3 == SlotEmpty,
    ws' = if (ws.t1 == SlotEmpty) { ...ws, t1: SlotPending }
      else if (ws.t2 == SlotEmpty) { ...ws, t2: SlotPending }
      else { ...ws, t3: SlotPending },
  }

  // GAP-LC-008: Cancel the first registered instance; others stay pending.
  action cancelFirstTask = all {
    not(ws.duplicatePhaseRan),
    ws.t1 == SlotPending,
    ws' = { ...ws, t1: SlotCancelled },
  }

  // GAP-LC-008: Run the phase containing the same-name task instances.
  action runDuplicateTaskPhase = all {
    not(ws.duplicatePhaseRan),
    ws.t1 != SlotEmpty,
    val count = pendingCount(ws.t1, ws.t2, ws.t3)
    ws' = if (ws.mode == DeduplicateByName) {
      ...ws,
      t1: runSlot(ws.t1),
      t2: runSlot(ws.t2),
      t3: runSlot(ws.t3),
      duplicatePhaseRan: true,
      duplicateExecutions: if (count > 0) 1 else 0,
    } else {
      ...ws,
      t1: runSlot(ws.t1),
      t2: runSlot(ws.t2),
      t3: runSlot(ws.t3),
      duplicatePhaseRan: true,
      duplicateExecutions: count,
    },
  }

  // GAP-LC-010 L651: Terminate system and access CoordinatedShutdown extension.
  action terminateSystem = all {
    not(ws.systemTerminated),
    ws' = { ...ws, systemTerminated: true },
  }

  action accessExtension = all {
    not(ws.extensionAccessed),
    ws' = {
      ...ws,
      extensionAccessed: true,
      extensionAccessFailed: ws.systemTerminated and ws.mode == FailExtensionAfterTermination,
    },
  }

  // GAP-LC-010 L708, L720, L732, L744: Register actor termination tasks.
  action registerWatch1(p: WatchPhase, sendStop: bool): bool = all {
    not(ws.w1.registered),
    not(ws.earlyPhaseRan),
    not(ws.latePhaseRan),
    ws' = {
      ...ws,
      w1: { registered: true, phase: p, hasStopMsg: sendStop, started: false, done: false },
    },
  }

  action registerWatch2(p: WatchPhase, sendStop: bool): bool = all {
    not(ws.w2.registered),
    not(ws.earlyPhaseRan),
    not(ws.latePhaseRan),
    ws' = {
      ...ws,
      w2: { registered: true, phase: p, hasStopMsg: sendStop, started: false, done: false },
    },
  }

  // Run early phase: starts registered early-phase tasks.
  action runEarlyPhase = all {
    not(ws.earlyPhaseRan),
    val start1 = ws.w1.registered and ws.w1.phase == PhaseEarly
    val start2 = ws.w2.registered and ws.w2.phase == PhaseEarly
    val dead = not(ws.actorAlive) or ws.alreadySeenTerminated or ws.mode == PrematureWatchComplete
    val nextW1 = if (start1) { ...ws.w1, started: true, done: dead } else ws.w1
    val nextW2 = if (start2) { ...ws.w2, started: true, done: dead and ws.mode != IgnoreSecondWatch } else ws.w2
    val extraStops =
      (if (start1 and (ws.w1.hasStopMsg or ws.mode == AlwaysSendStopMsg)) 1 else 0)
        + (if (start2 and (ws.w2.hasStopMsg or ws.mode == AlwaysSendStopMsg)) 1 else 0)
    ws' = {
      ...ws,
      w1: nextW1,
      w2: nextW2,
      earlyPhaseRan: true,
      alreadySeenTerminated: ws.alreadySeenTerminated or ((start1 or start2) and dead),
      stopMessagesSent: ws.stopMessagesSent + extraStops,
    },
  }

  // Run late phase: waits for early phase tasks unless broken mode skips waiting.
  action runLatePhase = all {
    not(ws.latePhaseRan),
    ws.earlyPhaseRan,
    ws.mode == SkipEarlyPhaseWait or earlyPhaseDone(ws.w1, ws.w2),
    val start1 = ws.w1.registered and ws.w1.phase == PhaseLate
    val start2 = ws.w2.registered and ws.w2.phase == PhaseLate
    val dead = ws.mode == PrematureWatchComplete
      or (if (ws.alreadySeenTerminated) ws.mode != WaitAfterKnownTermination
          else not(ws.actorAlive) and ws.mode != WaitForAlreadyStoppedActor)
    val nextW1 = if (start1) { ...ws.w1, started: true, done: dead } else ws.w1
    val nextW2 = if (start2) { ...ws.w2, started: true, done: dead and ws.mode != IgnoreSecondWatch } else ws.w2
    val extraStops =
      (if (start1 and (ws.w1.hasStopMsg or ws.mode == AlwaysSendStopMsg)) 1 else 0)
        + (if (start2 and (ws.w2.hasStopMsg or ws.mode == AlwaysSendStopMsg)) 1 else 0)
    ws' = {
      ...ws,
      w1: nextW1,
      w2: nextW2,
      latePhaseRan: true,
      alreadySeenTerminated: ws.alreadySeenTerminated or ((start1 or start2) and dead),
      stopMessagesSent: ws.stopMessagesSent + extraStops,
    },
  }

  // Watched actor terminates; completes all currently started watch tasks.
  action stopWatchedActor = all {
    ws.actorAlive,
    val nextW1 = if (ws.w1.started) { ...ws.w1, done: true } else ws.w1
    val nextW2 = if (ws.w2.started and ws.mode != IgnoreSecondWatch) { ...ws.w2, done: true } else ws.w2
    ws' = {
      ...ws,
      actorAlive: false,
      alreadySeenTerminated: ws.alreadySeenTerminated or ws.w1.started or ws.w2.started,
      w1: nextW1,
      w2: nextW2,
    },
  }

  action idle = all {
    ws.duplicatePhaseRan,
    ws.extensionAccessed,
    ws.latePhaseRan,
    not(ws.actorAlive),
    ws' = ws,
  }

  action step = any {
    registerSameNameTask,
    cancelFirstTask,
    runDuplicateTaskPhase,
    terminateSystem,
    accessExtension,
    nondet p = oneOf(Set(PhaseEarly, PhaseLate))
    nondet s = oneOf(Set(true, false))
    registerWatch1(p, s),
    nondet p = oneOf(Set(PhaseEarly, PhaseLate))
    nondet s = oneOf(Set(true, false))
    registerWatch2(p, s),
    runEarlyPhase,
    runLatePhase,
    stopWatchedActor,
    idle,
  }

  val duplicateTasksRunUncancelledCount =
    ws.duplicatePhaseRan implies (ws.duplicateExecutions == executedCount(ws.t1, ws.t2, ws.t3))

  val extensionAccessibleAfterTermination =
    not(ws.extensionAccessFailed)

  val stopMessagesMatchConfig =
    ws.stopMessagesSent == expectedStops(ws.w1, ws.w2)

  val watchDoneOnlyAfterActorTerminates = all {
    ws.w1.done implies not(ws.actorAlive),
    ws.w2.done implies not(ws.actorAlive),
  }

  val startedWatchesCompleteWhenActorTerminates =
    not(ws.actorAlive) implies all {
      ws.w1.started implies ws.w1.done,
      ws.w2.started implies ws.w2.done,
    }

  val latePhaseWaitsForEarlyPhase =
    ws.latePhaseRan implies earlyPhaseDone(ws.w1, ws.w2)

  val invariant = all {
    duplicateTasksRunUncancelledCount,
    extensionAccessibleAfterTermination,
    stopMessagesMatchConfig,
    watchDoneOnlyAfterActorTerminates,
    startedWatchesCompleteWhenActorTerminates,
    latePhaseWaitsForEarlyPhase,
  }

  // Positive witness runs.
  run reRegisterSameTaskAndCancelOneTest =
    init
      .then(registerSameNameTask)
      .then(registerSameNameTask)
      .then(registerSameNameTask)
      .then(cancelFirstTask)
      .then(runDuplicateTaskPhase).expect(
        ws.t1 == SlotCancelled
          and ws.t2 == SlotExecuted
          and ws.t3 == SlotExecuted
          and ws.duplicateExecutions == 2
          and invariant
      )

  run accessExtensionAfterTerminationTest =
    init
      .then(terminateSystem)
      .then(accessExtension).expect(ws.systemTerminated and ws.extensionAccessed and not(ws.extensionAccessFailed) and invariant)

  run actorTerminationWithoutStopMsgTest =
    init
      .then(registerWatch1(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(ws.stopMessagesSent == 0 and not(ws.w1.done) and invariant)
      .then(stopWatchedActor).expect(ws.w1.done and ws.stopMessagesSent == 0 and invariant)

  run actorTerminationAlreadyStoppedTest =
    init
      .then(stopWatchedActor)
      .then(registerWatch1(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(ws.w1.done and ws.stopMessagesSent == 0 and invariant)

  run watchSameActorTwiceInSamePhaseTest =
    init
      .then(registerWatch1(PhaseLate, true))
      .then(registerWatch2(PhaseLate, true))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(ws.stopMessagesSent == 2 and not(ws.w1.done) and not(ws.w2.done) and invariant)
      .then(stopWatchedActor).expect(ws.w1.done and ws.w2.done and invariant)

  run watchSameActorTwiceInDifferentPhasesTest =
    init
      .then(registerWatch1(PhaseEarly, true))
      .then(registerWatch2(PhaseLate, false))
      .then(runEarlyPhase).expect(ws.stopMessagesSent == 1 and not(ws.w1.done) and invariant)
      .then(stopWatchedActor).expect(ws.w1.done and ws.alreadySeenTerminated and invariant)
      .then(runLatePhase).expect(ws.w2.done and ws.stopMessagesSent == 1 and invariant)

  // Negative control runs (each breaks its target leaf invariant and `invariant`).
  run deduplicateByNameBreaksInvariantTest =
    initDeduplicateByName
      .then(registerSameNameTask)
      .then(registerSameNameTask)
      .then(registerSameNameTask)
      .then(cancelFirstTask)
      .then(runDuplicateTaskPhase).expect(not(duplicateTasksRunUncancelledCount) and not(invariant))

  run failExtensionAfterTerminationBreaksInvariantTest =
    initFailExtensionAfterTermination
      .then(terminateSystem)
      .then(accessExtension).expect(not(extensionAccessibleAfterTermination) and not(invariant))

  run alwaysSendStopMsgBreaksInvariantTest =
    initAlwaysSendStopMsg
      .then(registerWatch1(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(not(stopMessagesMatchConfig) and not(invariant))

  run prematureWatchCompleteBreaksInvariantTest =
    initPrematureWatchComplete
      .then(registerWatch1(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(not(watchDoneOnlyAfterActorTerminates) and not(invariant))

  run ignoreSecondWatchBreaksInvariantTest =
    initIgnoreSecondWatch
      .then(registerWatch1(PhaseLate, true))
      .then(registerWatch2(PhaseLate, true))
      .then(runEarlyPhase)
      .then(runLatePhase)
      .then(stopWatchedActor).expect(not(startedWatchesCompleteWhenActorTerminates) and not(invariant))

  run skipEarlyPhaseWaitBreaksInvariantTest =
    initSkipEarlyPhaseWait
      .then(registerWatch1(PhaseEarly, true))
      .then(registerWatch2(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(not(latePhaseWaitsForEarlyPhase) and not(invariant))

  run waitAfterKnownTerminationBreaksInvariantTest =
    initWaitAfterKnownTermination
      .then(registerWatch1(PhaseEarly, true))
      .then(registerWatch2(PhaseLate, false))
      .then(runEarlyPhase)
      .then(stopWatchedActor).expect(ws.w1.done and ws.alreadySeenTerminated and invariant)
      .then(runLatePhase).expect(ws.w2.started and not(ws.w2.done)
        and not(startedWatchesCompleteWhenActorTerminates) and not(invariant))

  run waitForAlreadyStoppedActorBreaksInvariantTest =
    initWaitForAlreadyStoppedActor
      .then(stopWatchedActor).expect(not(ws.alreadySeenTerminated))
      .then(registerWatch1(PhaseLate, false))
      .then(runEarlyPhase)
      .then(runLatePhase).expect(ws.w1.started and not(ws.w1.done)
        and not(startedWatchesCompleteWhenActorTerminates) and not(invariant))
}
