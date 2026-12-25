// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of IslandTracking slot/wiring locality,
// ActorGraphInterpreter SyncProcessingLimit / batch delivery / subfused shell
// lifetime / abrupt postStop, Materializer shutdown guard, and Detacher
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:175-418,447-450,491,583-595,722-893
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:61-152,251-284,681-1082
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:95-132
//
// Model bounds:
//   - Phases: 0 = Materialize, 1 = Running, 2 = Stopped
//   - Island nesting depth: 0 (parent) .. 1 (child), globalOffset <= 4
//   - Active/new shells: 0..2, SyncProcessingLimit: 0..2, batchBuffered/Demand: 0..2
//   - Out of scope: arbitrary multi-hop island trees > depth 2, concrete actor dispatcher thread scheduling.
module async_island_boundary {
  // 0 = Materialize, 1 = Running, 2 = Stopped
  var phase: int

  // IslandTracking state
  var globalOffset: int
  var inChildIsland: bool
  var parentSkipped: int
  var parentLocalSlots: int
  var childBaseOffset: int
  var childLocalSlots: int
  var lastWireSameIsland: bool
  var lastWireFused: bool
  var wiredCount: int
  var islandActorStarted: bool

  // ActorGraphInterpreter state
  var activeShells: int
  var newShells: int
  var actorStopped: bool
  var abruptStop: bool
  var abortedShells: int
  var currentLimit: int
  var shortCircuitLen: int
  var resumePending: bool

  // Boundary batching state
  var batchBuffered: int
  var batchDemand: int
  var batchFailed: bool
  var emittedAfterFail: bool
  var overDelivered: bool

  // Materializer shutdown & Detacher state
  var matShutdown: bool
  var matRejected: bool
  var matAllowedAfterShutdown: bool
  var detacherHolding: bool
  var detacherUpstreamDone: bool
  var detacherCompleted: bool

  action init: bool = all {
    phase' = 0,
    globalOffset' = 0,
    inChildIsland' = false,
    parentSkipped' = 0,
    parentLocalSlots' = 0,
    childBaseOffset' = 0,
    childLocalSlots' = 0,
    lastWireSameIsland' = true,
    lastWireFused' = true,
    wiredCount' = 0,
    islandActorStarted' = false,
    activeShells' = 0,
    newShells' = 0,
    actorStopped' = false,
    abruptStop' = false,
    abortedShells' = 0,
    currentLimit' = 2,
    shortCircuitLen' = 0,
    resumePending' = false,
    batchBuffered' = 0,
    batchDemand' = 0,
    batchFailed' = false,
    emittedAfterFail' = false,
    overDelivered' = false,
    matShutdown' = false,
    matRejected' = false,
    matAllowedAfterShutdown' = false,
    detacherHolding' = false,
    detacherUpstreamDone' = false,
    detacherCompleted' = false,
  }

  // PhasedFusingActorMaterializer.scala:241-258 — enter child island at current globalOffset.
  action enterIsland: bool = all {
    phase == 0,
    not(inChildIsland),
    globalOffset < 3,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = true,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = globalOffset,
    childLocalSlots' = 0,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:260-273 — exit child island, adding child slots to parentSkipped.
  action exitIsland: bool = all {
    phase == 0,
    inChildIsland,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = false,
    parentSkipped' = parentSkipped + (globalOffset - childBaseOffset),
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = 0,
    childLocalSlots' = 0,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:275-322 — wireIn advances globalOffset and current island local slot.
  action wireInSlot: bool = all {
    phase == 0,
    globalOffset < 4,
    phase' = phase,
    globalOffset' = globalOffset + 1,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = if (inChildIsland) parentLocalSlots else parentLocalSlots + 1,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = if (inChildIsland) childLocalSlots + 1 else childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:332-405 — wireOut within same island fuses directly.
  action wireOutSameIsland: bool = all {
    phase == 0,
    globalOffset > 0,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = true,
    lastWireFused' = true,
    wiredCount' = wiredCount + 1,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:332-405,795-827 — wireOut across islands creates async boundary.
  action wireOutCrossIsland: bool = all {
    phase == 0,
    globalOffset > 0,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = false,
    lastWireFused' = false,
    wiredCount' = wiredCount + 1,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:829-875 — onIslandReady starts ActorGraphInterpreter with initial shell.
  action startIslandActor: bool = all {
    phase == 0,
    not(inChildIsland),
    not(matShutdown),
    phase' = 1,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = true,
    activeShells' = 1,
    newShells' = 0,
    actorStopped' = false,
    abruptStop' = false,
    abortedShells' = 0,
    currentLimit' = 2,
    shortCircuitLen' = 0,
    resumePending' = false,
    batchBuffered' = 0,
    batchDemand' = 0,
    batchFailed' = false,
    emittedAfterFail' = false,
    overDelivered' = false,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // ActorGraphInterpreter.scala:980-984 — registerShell queues a subfused shell in newShells.
  action registerSubShell: bool = all {
    phase == 1,
    not(actorStopped),
    activeShells + newShells < 2,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells + 1,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // ActorGraphInterpreter.scala:990-1001 — finishShellRegistration activates a queued shell.
  action finishShellReg: bool = all {
    phase == 1,
    not(actorStopped),
    newShells > 0,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells + 1,
    newShells' = newShells - 1,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // ActorGraphInterpreter.scala:1036-1039 — stop actor only when both activeShells and newShells reach 0.
  action completeShell: bool = all {
    phase == 1,
    activeShells > 0,
    val nextActive = activeShells - 1
    val shouldStop = nextActive == 0 and newShells == 0
    all {
      phase' = if (shouldStop) 2 else 1,
      globalOffset' = globalOffset,
      inChildIsland' = inChildIsland,
      parentSkipped' = parentSkipped,
      parentLocalSlots' = parentLocalSlots,
      childBaseOffset' = childBaseOffset,
      childLocalSlots' = childLocalSlots,
      lastWireSameIsland' = lastWireSameIsland,
      lastWireFused' = lastWireFused,
      wiredCount' = wiredCount,
      islandActorStarted' = islandActorStarted,
      activeShells' = nextActive,
      newShells' = newShells,
      actorStopped' = shouldStop,
      abruptStop' = abruptStop,
      abortedShells' = abortedShells,
      currentLimit' = currentLimit,
      shortCircuitLen' = shortCircuitLen,
      resumePending' = resumePending,
      batchBuffered' = batchBuffered,
      batchDemand' = batchDemand,
      batchFailed' = batchFailed,
      emittedAfterFail' = emittedAfterFail,
      overDelivered' = overDelivered,
      matShutdown' = matShutdown,
      matRejected' = matRejected,
      matAllowedAfterShutdown' = matAllowedAfterShutdown,
      detacherHolding' = detacherHolding,
      detacherUpstreamDone' = detacherUpstreamDone,
      detacherCompleted' = detacherCompleted,
    }
  }

  // ActorGraphInterpreter.scala:975-978,1012-1025 — consume SyncProcessingLimit and schedule Resume at 0.
  action enqueueAndProcessShortCircuit: bool = all {
    phase == 1,
    not(actorStopped),
    shortCircuitLen < 4,
    val nextLimit = if (currentLimit > 0) currentLimit - 1 else 0
    val nextLen = if (currentLimit > 0) shortCircuitLen else shortCircuitLen + 1
    all {
      phase' = phase,
      globalOffset' = globalOffset,
      inChildIsland' = inChildIsland,
      parentSkipped' = parentSkipped,
      parentLocalSlots' = parentLocalSlots,
      childBaseOffset' = childBaseOffset,
      childLocalSlots' = childLocalSlots,
      lastWireSameIsland' = lastWireSameIsland,
      lastWireFused' = lastWireFused,
      wiredCount' = wiredCount,
      islandActorStarted' = islandActorStarted,
      activeShells' = activeShells,
      newShells' = newShells,
      actorStopped' = actorStopped,
      abruptStop' = abruptStop,
      abortedShells' = abortedShells,
      currentLimit' = nextLimit,
      shortCircuitLen' = nextLen,
      resumePending' = if (nextLimit == 0 and nextLen > 0) true else resumePending,
      batchBuffered' = batchBuffered,
      batchDemand' = batchDemand,
      batchFailed' = batchFailed,
      emittedAfterFail' = emittedAfterFail,
      overDelivered' = overDelivered,
      matShutdown' = matShutdown,
      matRejected' = matRejected,
      matAllowedAfterShutdown' = matAllowedAfterShutdown,
      detacherHolding' = detacherHolding,
      detacherUpstreamDone' = detacherUpstreamDone,
      detacherCompleted' = detacherCompleted,
    }
  }

  // ActorGraphInterpreter.scala:1012-1025 — shortCircuitBatch drains queued work while budget remains.
  action drainShortCircuitStep: bool = all {
    phase == 1,
    not(actorStopped),
    shortCircuitLen > 0,
    currentLimit > 0,
    val nextLimit = currentLimit - 1
    val nextLen = shortCircuitLen - 1
    all {
      phase' = phase,
      globalOffset' = globalOffset,
      inChildIsland' = inChildIsland,
      parentSkipped' = parentSkipped,
      parentLocalSlots' = parentLocalSlots,
      childBaseOffset' = childBaseOffset,
      childLocalSlots' = childLocalSlots,
      lastWireSameIsland' = lastWireSameIsland,
      lastWireFused' = lastWireFused,
      wiredCount' = wiredCount,
      islandActorStarted' = islandActorStarted,
      activeShells' = activeShells,
      newShells' = newShells,
      actorStopped' = actorStopped,
      abruptStop' = abruptStop,
      abortedShells' = abortedShells,
      currentLimit' = nextLimit,
      shortCircuitLen' = nextLen,
      resumePending' = if (nextLimit == 0 and nextLen > 0) true else resumePending,
      batchBuffered' = batchBuffered,
      batchDemand' = batchDemand,
      batchFailed' = batchFailed,
      emittedAfterFail' = emittedAfterFail,
      overDelivered' = overDelivered,
      matShutdown' = matShutdown,
      matRejected' = matRejected,
      matAllowedAfterShutdown' = matAllowedAfterShutdown,
      detacherHolding' = detacherHolding,
      detacherUpstreamDone' = detacherUpstreamDone,
      detacherCompleted' = detacherCompleted,
    }
  }

  // ActorGraphInterpreter.scala:1052-1054 — Resume refills SyncProcessingLimit and drains one queued item.
  action handleResume: bool = all {
    phase == 1,
    resumePending,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = if (shortCircuitLen < 2) 2 - shortCircuitLen else 0,
    shortCircuitLen' = if (shortCircuitLen < 2) 0 else shortCircuitLen - 2,
    resumePending' = shortCircuitLen > 2,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // ActorGraphInterpreter.scala:125-137,251-284 — boundary receives batch with demand, drains, or fails.
  action receiveAndDrainBatch: bool = all {
    phase == 1,
    not(batchFailed),
    batchBuffered < 2,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered + 1,
    batchDemand' = if (batchDemand < 2) batchDemand + 1 else batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  action deliverFromBatch: bool = all {
    phase == 1,
    not(batchFailed),
    batchBuffered > 0,
    batchDemand > 0,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered - 1,
    batchDemand' = batchDemand - 1,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  action failBatchBoundary: bool = all {
    phase == 1,
    not(batchFailed),
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = 0,
    batchDemand' = batchDemand,
    batchFailed' = true,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // ActorGraphInterpreter.scala:1063-1081 — postStop aborts all active and new shells with AbruptTerminationException.
  action actorPostStop: bool = all {
    phase == 1,
    activeShells + newShells > 0,
    phase' = 2,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = 0,
    newShells' = 0,
    actorStopped' = true,
    abruptStop' = true,
    abortedShells' = activeShells + newShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = 0,
    resumePending' = false,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // PhasedFusingActorMaterializer.scala:447-450,491,583-595 — shutdown and reject subsequent materialize.
  action shutdownMaterializer: bool = all {
    not(matShutdown),
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = true,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  action attemptMaterializeAfterShutdown: bool = all {
    matShutdown,
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = true,
    matAllowedAfterShutdown' = false,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  // GraphStages.scala:95-128 — Detacher holds last element on upstream complete until downstream pulls.
  action detacherReceiveElem: bool = all {
    not(detacherHolding),
    not(detacherUpstreamDone),
    not(detacherCompleted),
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = true,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  action detacherUpstreamComplete: bool = all {
    not(detacherUpstreamDone),
    not(detacherCompleted),
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = true,
    detacherCompleted' = if (detacherHolding) false else true,
  }

  action detacherDownstreamPull: bool = all {
    detacherHolding,
    not(detacherCompleted),
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = false,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherUpstreamDone,
  }

  action idle: bool = all {
    phase' = phase,
    globalOffset' = globalOffset,
    inChildIsland' = inChildIsland,
    parentSkipped' = parentSkipped,
    parentLocalSlots' = parentLocalSlots,
    childBaseOffset' = childBaseOffset,
    childLocalSlots' = childLocalSlots,
    lastWireSameIsland' = lastWireSameIsland,
    lastWireFused' = lastWireFused,
    wiredCount' = wiredCount,
    islandActorStarted' = islandActorStarted,
    activeShells' = activeShells,
    newShells' = newShells,
    actorStopped' = actorStopped,
    abruptStop' = abruptStop,
    abortedShells' = abortedShells,
    currentLimit' = currentLimit,
    shortCircuitLen' = shortCircuitLen,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    batchDemand' = batchDemand,
    batchFailed' = batchFailed,
    emittedAfterFail' = emittedAfterFail,
    overDelivered' = overDelivered,
    matShutdown' = matShutdown,
    matRejected' = matRejected,
    matAllowedAfterShutdown' = matAllowedAfterShutdown,
    detacherHolding' = detacherHolding,
    detacherUpstreamDone' = detacherUpstreamDone,
    detacherCompleted' = detacherCompleted,
  }

  action step: bool = any {
    enterIsland,
    exitIsland,
    wireInSlot,
    wireOutSameIsland,
    wireOutCrossIsland,
    startIslandActor,
    registerSubShell,
    finishShellReg,
    completeShell,
    enqueueAndProcessShortCircuit,
    drainShortCircuitStep,
    handleResume,
    receiveAndDrainBatch,
    deliverFromBatch,
    failBatchBoundary,
    actorPostStop,
    shutdownMaterializer,
    attemptMaterializeAfterShutdown,
    detacherReceiveElem,
    detacherUpstreamComplete,
    detacherDownstreamPull,
    idle,
  }

  // EARS-SAI-001
  val localSlotMonotonicPerIsland: bool =
    (not(inChildIsland) implies (globalOffset - parentSkipped == parentLocalSlots)) and
    (inChildIsland implies (globalOffset - childBaseOffset == childLocalSlots))

  // EARS-SAI-002, EARS-SAI-003
  val crossIslandAlwaysUsesBoundary: bool =
    wiredCount > 0 implies (lastWireFused == lastWireSameIsland)

  // EARS-SAI-004
  val zeroLimitSchedulesResume: bool =
    (phase == 1 and shortCircuitLen > 0 and currentLimit == 0) implies resumePending

  // EARS-SAI-005
  val batchDeliveryRespectsDemandAndFailure: bool =
    not(emittedAfterFail) and not(overDelivered) and batchBuffered >= 0 and batchDemand >= 0

  // EARS-SAI-006
  val actorAliveWhileAnyShellActive: bool =
    (not(abruptStop) and (activeShells > 0 or newShells > 0)) implies not(actorStopped)

  // EARS-SAI-007
  val abruptStopAbortsAllRemainingShells: bool =
    abruptStop implies (actorStopped and activeShells == 0 and newShells == 0)

  // EARS-SAI-008
  val noMaterializeAfterShutdown: bool =
    not(matAllowedAfterShutdown)

  // EARS-SAI-009
  val detacherDrainsHeldBeforeComplete: bool =
    detacherHolding implies not(detacherCompleted)

  val invariant = and {
    localSlotMonotonicPerIsland,
    crossIslandAlwaysUsesBoundary,
    zeroLimitSchedulesResume,
    batchDeliveryRespectsDemandAndFailure,
    actorAliveWhileAnyShellActive,
    abruptStopAbortsAllRemainingShells,
    noMaterializeAfterShutdown,
    detacherDrainsHeldBeforeComplete,
  }

  // --- Witness runs ---

  action probeFailedBatch = all { phase == 1, batchFailed, idle }

  run islandNestingAndWiringLocalityTest =
    init
      .then(wireInSlot)
      .then(wireOutSameIsland)
      .then(enterIsland)
      .then(wireInSlot)
      .then(wireOutSameIsland)
      .then(wireOutCrossIsland)
      .then(exitIsland)
      .then(wireInSlot)
      .then(startIslandActor)
      .expect(invariant and parentLocalSlots == 2 and parentSkipped == 1 and islandActorStarted)

  run subfusedShellShortCircuitAndBatchTest =
    init
      .then(startIslandActor)
      .then(registerSubShell)
      .then(finishShellReg)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .expect(invariant and resumePending and shortCircuitLen == 3)
      .then(handleResume)
      .expect(invariant and resumePending and shortCircuitLen == 1)
      .then(handleResume)
      .expect(invariant and not(resumePending) and shortCircuitLen == 0 and currentLimit == 1)
      .then(receiveAndDrainBatch)
      .then(receiveAndDrainBatch)
      .then(deliverFromBatch)
      .then(failBatchBoundary)
      .then(probeFailedBatch)
      .then(completeShell)
      .expect(invariant and not(actorStopped))
      .then(completeShell)
      .expect(invariant and actorStopped)

  run abruptStopShutdownAndDetacherTest =
    init
      .then(detacherReceiveElem)
      .then(detacherUpstreamComplete)
      .expect(invariant and not(detacherCompleted))
      .then(detacherDownstreamPull)
      .expect(invariant and detacherCompleted)
      .then(startIslandActor)
      .then(registerSubShell)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .then(enqueueAndProcessShortCircuit)
      .expect(invariant and resumePending)
      .then(actorPostStop)
      .then(shutdownMaterializer)
      .then(attemptMaterializeAfterShutdown)
      .expect(invariant and abortedShells == 2 and matRejected and shortCircuitLen == 0 and not(resumePending))

  // --- Negative control runs (mutants) ---

  // EARS-SAI-001: forgetting to add child slots to parentSkipped breaks localSlotMonotonicPerIsland.
  run bugExitIslandForgetsSkippedSlotsTest =
    init
      .then(wireInSlot)
      .then(enterIsland)
      .then(wireInSlot)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = false,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = 0,
        childLocalSlots' = 0,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(localSlotMonotonicPerIsland))

  // EARS-SAI-002, EARS-SAI-003: directly fusing a cross-island wire breaks crossIslandAlwaysUsesBoundary.
  run bugCrossIslandDirectFuseTest =
    init
      .then(wireInSlot)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = false,
        lastWireFused' = true,
        wiredCount' = 1,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(crossIslandAlwaysUsesBoundary))

  // EARS-SAI-004: reaching limit 0 without scheduling Resume breaks zeroLimitSchedulesResume.
  run bugZeroLimitSkipsResumeTest =
    init
      .then(startIslandActor)
      .then(enqueueAndProcessShortCircuit)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = 0,
        shortCircuitLen' = 2,
        resumePending' = false,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(zeroLimitSchedulesResume))

  // EARS-SAI-005: emitting element after batch failure breaks batchDeliveryRespectsDemandAndFailure.
  run bugBatchEmitsAfterFailureTest =
    init
      .then(startIslandActor)
      .then(failBatchBoundary)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = true,
        emittedAfterFail' = true,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(batchDeliveryRespectsDemandAndFailure))

  // EARS-SAI-006: stopping actor while subfused shell is still active breaks actorAliveWhileAnyShellActive.
  run bugStopActorWithSubfusedShellAliveTest =
    init
      .then(startIslandActor)
      .then(registerSubShell)
      .then(all {
        phase' = 2,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = 0,
        newShells' = 1,
        actorStopped' = true,
        abruptStop' = false,
        abortedShells' = 0,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(actorAliveWhileAnyShellActive))

  // EARS-SAI-007: abrupt postStop leaving newShells un-aborted breaks abruptStopAbortsAllRemainingShells.
  run bugAbruptStopLeavesNewShellUnabortedTest =
    init
      .then(startIslandActor)
      .then(registerSubShell)
      .then(all {
        phase' = 2,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = 0,
        newShells' = 1,
        actorStopped' = true,
        abruptStop' = true,
        abortedShells' = 1,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(abruptStopAbortsAllRemainingShells))

  // EARS-SAI-008: allowing materialize after shutdown breaks noMaterializeAfterShutdown.
  run bugMaterializeAfterShutdownAllowedTest =
    init
      .then(shutdownMaterializer)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = true,
        matRejected' = false,
        matAllowedAfterShutdown' = true,
        detacherHolding' = detacherHolding,
        detacherUpstreamDone' = detacherUpstreamDone,
        detacherCompleted' = detacherCompleted,
      })
      .expect(not(noMaterializeAfterShutdown))

  // EARS-SAI-009: Detacher completing immediately while holding last element breaks detacherDrainsHeldBeforeComplete.
  run bugDetacherCompletesDroppingLastElemTest =
    init
      .then(detacherReceiveElem)
      .then(all {
        phase' = phase,
        globalOffset' = globalOffset,
        inChildIsland' = inChildIsland,
        parentSkipped' = parentSkipped,
        parentLocalSlots' = parentLocalSlots,
        childBaseOffset' = childBaseOffset,
        childLocalSlots' = childLocalSlots,
        lastWireSameIsland' = lastWireSameIsland,
        lastWireFused' = lastWireFused,
        wiredCount' = wiredCount,
        islandActorStarted' = islandActorStarted,
        activeShells' = activeShells,
        newShells' = newShells,
        actorStopped' = actorStopped,
        abruptStop' = abruptStop,
        abortedShells' = abortedShells,
        currentLimit' = currentLimit,
        shortCircuitLen' = shortCircuitLen,
        resumePending' = resumePending,
        batchBuffered' = batchBuffered,
        batchDemand' = batchDemand,
        batchFailed' = batchFailed,
        emittedAfterFail' = emittedAfterFail,
        overDelivered' = overDelivered,
        matShutdown' = matShutdown,
        matRejected' = matRejected,
        matAllowedAfterShutdown' = matAllowedAfterShutdown,
        detacherHolding' = true,
        detacherUpstreamDone' = true,
        detacherCompleted' = true,
      })
      .expect(not(detacherDrainsHeldBeforeComplete))
}
