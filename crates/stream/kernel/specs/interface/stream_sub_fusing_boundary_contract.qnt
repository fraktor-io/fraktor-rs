// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Stream Wave 2:
// SubFusingActorMaterializer, RegisterShell, shortCircuitBuffer, sender-side
// OnNextBatch / BoundaryEvent mailbox protocol (flushOutputs), two-tier
// shellEventLimit (InputBuffer.max * 16) vs SyncProcessingLimit, and same-actor
// AsyncCallback short-circuiting.
//
// Apache Pekko v2.0.0 sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:102-171
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:855-859
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:59-148,153-325,426-607,695-701,718-722,839-849,878-885,950-1055
//   - stream/src/main/resources/reference.conf:63,86
//
// Model bounds:
//   - ACTOR_LIMIT = 4 (SyncProcessingLimit), SHELL_LIMIT = 2 (scaled shellEventLimit)
//   - MAX_BATCH = 2 (scaled MaxBatchSize = 1024)
//   - activeShells, newShells in 0..2; batchBuffered in 0..2
module stream_sub_fusing_boundary_contract {
  pure val ACTOR_LIMIT = 4
  pure val SHELL_LIMIT = 2
  pure val MAX_BATCH = 2

  var actorStopped: bool
  var activeShells: int
  var newShells: int
  var shortCircuitLen: int
  var actorQuota: int
  var resumePending: bool
  var batchBuffered: int
  var singleFlushes: int
  var batchFlushes: int
  var boundaryCancelled: bool
  var upstreamCompleted: bool
  var sameActorShortCircuits: int
  var crossActorSends: int

  pure def minInt(a: int, b: int): int = if (a < b) a else b

  action init: bool = all {
    actorStopped' = false,
    activeShells' = 1,
    newShells' = 0,
    shortCircuitLen' = 0,
    actorQuota' = ACTOR_LIMIT,
    resumePending' = false,
    batchBuffered' = 0,
    singleFlushes' = 0,
    batchFlushes' = 0,
    boundaryCancelled' = false,
    upstreamCompleted' = false,
    sameActorShortCircuits' = 0,
    crossActorSends' = 0,
  }

  // ActorGraphInterpreter.scala:980-984 — registerShell pushes to newShells and enqueues Resume.
  action registerSubShell: bool = all {
    not(actorStopped),
    activeShells + newShells < 2,
    newShells' = newShells + 1,
    shortCircuitLen' = shortCircuitLen + 1,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:990-1001 — finishShellRegistration moves one shell to activeShells.
  action finishShellReg: bool = all {
    not(actorStopped),
    newShells > 0,
    shortCircuitLen > 0,
    actorQuota > 0,
    newShells' = newShells - 1,
    activeShells' = activeShells + 1,
    shortCircuitLen' = shortCircuitLen - 1,
    actorStopped' = actorStopped,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:839-861 — runBatch enforces min(actorQuota, SHELL_LIMIT).
  // If remaining quota > 0 and work remains, short-circuits ResumeShell; if 0, arms Resume.
  action runTwoTierBatch: bool = all {
    not(actorStopped),
    activeShells > 0,
    actorQuota > 0,
    val step = minInt(actorQuota, SHELL_LIMIT)
    val nextQuota = actorQuota - step
    all {
      actorQuota' = nextQuota,
      shortCircuitLen' = if (nextQuota > 0) shortCircuitLen + 1 else shortCircuitLen,
      resumePending' = if (nextQuota == 0) true else resumePending,
      actorStopped' = actorStopped,
      activeShells' = activeShells,
      newShells' = newShells,
      batchBuffered' = batchBuffered,
      singleFlushes' = singleFlushes,
      batchFlushes' = batchFlushes,
      boundaryCancelled' = boundaryCancelled,
      upstreamCompleted' = upstreamCompleted,
      sameActorShortCircuits' = sameActorShortCircuits,
      crossActorSends' = crossActorSends,
    }
  }

  // ActorGraphInterpreter.scala:1052-1054 — Resume restores actorQuota to ACTOR_LIMIT.
  action handleResume: bool = all {
    not(actorStopped),
    resumePending,
    actorQuota' = ACTOR_LIMIT,
    resumePending' = false,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    shortCircuitLen' = shortCircuitLen,
    batchBuffered' = batchBuffered,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:467-489 — enqueueBatchElement flushes full batch before enqueue.
  action enqueueOutputElement: bool = all {
    not(actorStopped),
    not(boundaryCancelled),
    not(upstreamCompleted),
    if (batchBuffered >= MAX_BATCH) all {
      batchFlushes' = batchFlushes + 1,
      batchBuffered' = 1,
    } else all {
      batchFlushes' = batchFlushes,
      batchBuffered' = batchBuffered + 1,
    },
    singleFlushes' = singleFlushes,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    shortCircuitLen' = shortCircuitLen,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:491-508,878-885 — flushOutputs emits OnNext (1) or OnNextBatch (>=2).
  action flushOutputs: bool = all {
    not(actorStopped),
    batchBuffered > 0,
    singleFlushes' = if (batchBuffered == 1) singleFlushes + 1 else singleFlushes,
    batchFlushes' = if (batchBuffered >= 2) batchFlushes + 1 else batchFlushes,
    batchBuffered' = 0,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    shortCircuitLen' = shortCircuitLen,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:570-577 — Cancel clears unsent batch without flushing.
  action cancelOutputBoundary: bool = all {
    not(actorStopped),
    not(boundaryCancelled),
    boundaryCancelled' = true,
    batchBuffered' = 0,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    shortCircuitLen' = shortCircuitLen,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    upstreamCompleted' = upstreamCompleted,
    sameActorShortCircuits' = sameActorShortCircuits,
    crossActorSends' = crossActorSends,
  }

  // ActorGraphInterpreter.scala:695-701 — same-actor AsyncCallback short-circuits without mailbox send.
  action sameActorAsyncCallback: bool = all {
    not(actorStopped),
    sameActorShortCircuits < 2,
    sameActorShortCircuits' = sameActorShortCircuits + 1,
    shortCircuitLen' = shortCircuitLen + 1,
    crossActorSends' = crossActorSends,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
  }

  // ActorGraphInterpreter.scala:695-701 — cross-actor AsyncCallback sends via actor mailbox.
  action crossActorAsyncCallback: bool = all {
    not(actorStopped),
    crossActorSends < 2,
    crossActorSends' = crossActorSends + 1,
    sameActorShortCircuits' = sameActorShortCircuits,
    shortCircuitLen' = shortCircuitLen,
    actorStopped' = actorStopped,
    activeShells' = activeShells,
    newShells' = newShells,
    actorQuota' = actorQuota,
    resumePending' = resumePending,
    batchBuffered' = batchBuffered,
    singleFlushes' = singleFlushes,
    batchFlushes' = batchFlushes,
    boundaryCancelled' = boundaryCancelled,
    upstreamCompleted' = upstreamCompleted,
  }

  // ActorGraphInterpreter.scala:1036-1039 — complete one active shell; actor stops iff both empty.
  action completeShell: bool = all {
    not(actorStopped),
    activeShells > 0,
    val nextActive = activeShells - 1
    val stopped = nextActive == 0 and newShells == 0
    all {
      activeShells' = nextActive,
      actorStopped' = stopped,
      resumePending' = if (stopped) false else resumePending,
      shortCircuitLen' = if (stopped) 0 else shortCircuitLen,
      newShells' = newShells,
      actorQuota' = actorQuota,
      batchBuffered' = batchBuffered,
      singleFlushes' = singleFlushes,
      batchFlushes' = batchFlushes,
      boundaryCancelled' = boundaryCancelled,
      upstreamCompleted' = upstreamCompleted,
      sameActorShortCircuits' = sameActorShortCircuits,
      crossActorSends' = crossActorSends,
    }
  }

  action step: bool = any {
    registerSubShell,
    finishShellReg,
    runTwoTierBatch,
    handleResume,
    enqueueOutputElement,
    flushOutputs,
    cancelOutputBoundary,
    sameActorAsyncCallback,
    crossActorAsyncCallback,
    completeShell,
  }

  val quotaBounded = actorQuota >= 0 and actorQuota <= ACTOR_LIMIT
  val batchBounded = batchBuffered >= 0 and batchBuffered <= MAX_BATCH
  val cancelledHasEmptyBatch = not(boundaryCancelled) or batchBuffered == 0
  val stoppedImpliesNoShells = not(actorStopped) or (activeShells == 0 and newShells == 0 and not(resumePending))
  val liveActorHasShell = actorStopped or (activeShells + newShells > 0)

  val invariant = all {
    quotaBounded,
    batchBounded,
    cancelledHasEmptyBatch,
    stoppedImpliesNoShells,
    liveActorHasShell,
  }

  run subFusingAndTwoTierBudgetTest =
    init
      .then(registerSubShell)
      .then(finishShellReg)
      .then(runTwoTierBatch)
      .then(runTwoTierBatch)
      .then(handleResume)
      .then(completeShell)
      .then(completeShell)
      .expect(actorStopped and activeShells == 0 and newShells == 0)

  run outputBatchAndCancelTest =
    init
      .then(enqueueOutputElement)
      .then(flushOutputs)
      .then(enqueueOutputElement)
      .then(enqueueOutputElement)
      .then(flushOutputs)
      .then(enqueueOutputElement)
      .then(cancelOutputBoundary)
      .expect(singleFlushes == 1 and batchFlushes == 1 and batchBuffered == 0 and boundaryCancelled)

  run asyncCallbackShortCircuitTest =
    init
      .then(sameActorAsyncCallback)
      .then(crossActorAsyncCallback)
      .expect(sameActorShortCircuits == 1 and crossActorSends == 1 and shortCircuitLen == 1)
}
