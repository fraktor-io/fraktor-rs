// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// In-flight cancellation and timeout contract for supervised persistence bundle calls
// (Apache Pekko v2.0.0 `CircuitBreaker.scala:804-857`, `AsyncWriteJournal.scala:86-99`,
// `Eventsourced.scala:362-372, 636-640, 716-728`): invalidating interrupted sessions,
// keeping the store's own write running to completion after caller cancellation or timeout,
// preserving uncertain-commit semantics, and preventing stranded Recovering or Persisting
// states (#946, #2511).
module tokio_persistence_bundle_cancel {
  var mode: str
  var phase: str
  var sessionId: int
  var lastSeqNr: int
  var journalHigh: int
  var storePendingWrites: int
  var droppedStoreWrites: int
  var writeRetries: int
  var awaitingBackoff: bool
  var lateRepliesRejected: int
  var rejectedPersists: int
  var interruptedUnresolved: bool

  action initWith(m: str): bool = all {
    mode' = m,
    phase' = "recovering",
    sessionId' = 1,
    lastSeqNr' = 0,
    journalHigh' = 0,
    storePendingWrites' = 0,
    droppedStoreWrites' = 0,
    writeRetries' = 0,
    awaitingBackoff' = false,
    lateRepliesRejected' = 0,
    rejectedPersists' = 0,
    interruptedUnresolved' = false,
  }

  action init = initWith("fixed")
  action initStrandedPersistCancel = initWith("strandedPersistCancel")
  action initStrandedRecoveryCancel = initWith("strandedRecoveryCancel")
  action initEagerCommitOnCancel = initWith("eagerCommitOnCancel")
  action initDropsStoreOnCancel = initWith("dropsStoreOnCancel")

  action recoverComplete = all {
    storePendingWrites == 0,
    phase == "recovering" or (phase == "stopping" and awaitingBackoff),
    mode' = mode,
    phase' = "ready",
    sessionId' = sessionId,
    lastSeqNr' = journalHigh,
    journalHigh' = journalHigh,
    storePendingWrites' = storePendingWrites,
    droppedStoreWrites' = droppedStoreWrites,
    writeRetries' = writeRetries,
    awaitingBackoff' = false,
    lateRepliesRejected' = lateRepliesRejected,
    rejectedPersists' = rejectedPersists,
    interruptedUnresolved' = interruptedUnresolved,
  }

  action recoverCancelInStage(requireJournalRows: bool): bool = {
    val strand = mode == "strandedRecoveryCancel"
    all {
      phase == "recovering" or (phase == "stopping" and awaitingBackoff),
      not(requireJournalRows) or journalHigh > 0,
      mode' = mode,
      phase' = if (strand) "recovering" else "stopped",
      sessionId' = if (strand) sessionId else sessionId + 1,
      lastSeqNr' = 0,
      journalHigh' = journalHigh,
      storePendingWrites' = storePendingWrites,
      droppedStoreWrites' = droppedStoreWrites,
      writeRetries' = writeRetries,
      awaitingBackoff' = false,
      lateRepliesRejected' = if (strand) lateRepliesRejected else lateRepliesRejected + 1,
      rejectedPersists' = rejectedPersists,
      interruptedUnresolved' = if (strand) true else interruptedUnresolved,
    }
  }

  action recoverCancelSnapshot = recoverCancelInStage(false)
  action recoverCancelHighest = recoverCancelInStage(false)
  action recoverCancelReplay = recoverCancelInStage(true)

  action persistOk = all {
    phase == "ready" and storePendingWrites == 0 and journalHigh < 16,
    mode' = mode,
    phase' = "ready",
    sessionId' = sessionId,
    lastSeqNr' = lastSeqNr + 1,
    journalHigh' = journalHigh + 1,
    storePendingWrites' = storePendingWrites,
    droppedStoreWrites' = droppedStoreWrites,
    writeRetries' = 0,
    awaitingBackoff' = false,
    lateRepliesRejected' = lateRepliesRejected,
    rejectedPersists' = rejectedPersists,
    interruptedUnresolved' = interruptedUnresolved,
  }

  action persistCancel(committed: bool): bool = {
    val strand = mode == "strandedPersistCancel"
    val eager = mode == "eagerCommitOnCancel"
    val dropsStore = mode == "dropsStoreOnCancel"
    val nextJournal = if (committed) journalHigh + 1 else journalHigh
    val nextPending =
      if (committed or dropsStore) storePendingWrites
      else storePendingWrites + 1
    val nextDropped =
      if (not(committed) and dropsStore) droppedStoreWrites + 1
      else droppedStoreWrites
    val canRetry = writeRetries < 2
    val nextPhase =
      if (strand) "persisting"
      else if (eager) "ready"
      else if (canRetry) "stopping"
      else "stopped"
    val nextSession = if (strand or eager) sessionId else sessionId + 1
    val nextSeq = if (eager) lastSeqNr + 1 else lastSeqNr
    val nextRetries = if (strand or eager or not(canRetry)) writeRetries else writeRetries + 1
    val nextBackoff = not(strand) and not(eager) and canRetry
    val nextLate = if (strand or eager) lateRepliesRejected else lateRepliesRejected + 1
    all {
      phase == "ready" and journalHigh + storePendingWrites < 16,
      mode' = mode,
      phase' = nextPhase,
      sessionId' = nextSession,
      lastSeqNr' = nextSeq,
      journalHigh' = nextJournal,
      storePendingWrites' = nextPending,
      droppedStoreWrites' = nextDropped,
      writeRetries' = nextRetries,
      awaitingBackoff' = nextBackoff,
      lateRepliesRejected' = nextLate,
      rejectedPersists' = rejectedPersists,
      interruptedUnresolved' = if (strand) true else interruptedUnresolved,
    }
  }

  action persistCancelUncommitted = persistCancel(false)
  action persistCancelCommitted = persistCancel(true)

  // The store keeps running a write whose caller timed out or cancelled, and commits it
  // independently of the actor's interrupted wait (`CircuitBreaker.scala:804-857`).
  action storeFinishesWrite = all {
    storePendingWrites > 0 and phase != "ready" and journalHigh < 16,
    mode' = mode,
    phase' = phase,
    sessionId' = sessionId,
    lastSeqNr' = lastSeqNr,
    journalHigh' = journalHigh + 1,
    storePendingWrites' = storePendingWrites - 1,
    droppedStoreWrites' = droppedStoreWrites,
    writeRetries' = writeRetries,
    awaitingBackoff' = awaitingBackoff,
    lateRepliesRejected' = lateRepliesRejected,
    rejectedPersists' = rejectedPersists,
    interruptedUnresolved' = interruptedUnresolved,
  }

  action persistWhileNotReadyRejected = all {
    phase == "stopping" or phase == "stopped" or phase == "persisting",
    mode' = mode,
    phase' = phase,
    sessionId' = sessionId,
    lastSeqNr' = lastSeqNr,
    journalHigh' = journalHigh,
    storePendingWrites' = storePendingWrites,
    droppedStoreWrites' = droppedStoreWrites,
    writeRetries' = writeRetries,
    awaitingBackoff' = awaitingBackoff,
    lateRepliesRejected' = lateRepliesRejected,
    rejectedPersists' = rejectedPersists + 1,
    interruptedUnresolved' = interruptedUnresolved,
  }

  action markTerminated = all {
    phase == "stopping",
    mode' = mode,
    phase' = "stopped",
    sessionId' = sessionId,
    lastSeqNr' = lastSeqNr,
    journalHigh' = journalHigh,
    storePendingWrites' = storePendingWrites,
    droppedStoreWrites' = droppedStoreWrites,
    writeRetries' = writeRetries,
    awaitingBackoff' = false,
    lateRepliesRejected' = lateRepliesRejected,
    rejectedPersists' = rejectedPersists,
    interruptedUnresolved' = interruptedUnresolved,
  }

  action step = any {
    recoverComplete,
    recoverCancelSnapshot,
    recoverCancelHighest,
    recoverCancelReplay,
    persistOk,
    persistCancelUncommitted,
    persistCancelCommitted,
    storeFinishesWrite,
    persistWhileNotReadyRejected,
    markTerminated,
  }

  val neverStrandedPersisting = phase != "persisting"
  val noUnresolvedInterrupt = not(interruptedUnresolved)
  val noDroppedStoreWork = droppedStoreWrites == 0
  val nonNegativePending = storePendingWrites >= 0
  val seqNeverExceedsJournal = lastSeqNr <= journalHigh
  val readyMatchesJournal = (phase == "ready") implies (lastSeqNr == journalHigh)
  val stoppingImpliesBackoff = (phase == "stopping") implies awaitingBackoff

  val invariant =
    neverStrandedPersisting
      and noUnresolvedInterrupt
      and noDroppedStoreWork
      and nonNegativePending
      and seqNeverExceedsJournal
      and readyMatchesJournal
      and stoppingImpliesBackoff

  run cancelWriteAndRecoveryLifecycleTest =
    init
      .then(recoverComplete)
      .then(persistOk)
      .then(persistCancelCommitted)
      .then(persistWhileNotReadyRejected)
      .then(recoverComplete)
      .then(persistCancelUncommitted)
      .then(storeFinishesWrite)
      .then(recoverCancelReplay)
      .expect(
        invariant
          and phase == "stopped"
          and sessionId == 4
          and journalHigh == 3
          and storePendingWrites == 0
          and lastSeqNr == 0
          and lateRepliesRejected == 3
          and rejectedPersists == 1
      )

  run cancelWriteStoreContinuesAndRecoveryObservesItTest =
    init
      .then(recoverComplete)
      .then(persistCancelUncommitted)
      .expect(
        invariant
          and phase == "stopping"
          and journalHigh == 0
          and storePendingWrites == 1
      )
      .then(storeFinishesWrite)
      .then(recoverComplete)
      .expect(
        invariant
          and phase == "ready"
          and journalHigh == 1
          and lastSeqNr == 1
          and storePendingWrites == 0
      )

  run strandedPersistCancelMutantViolatesTest =
    initWith("strandedPersistCancel")
      .then(recoverComplete)
      .then(persistCancelUncommitted)
      .expect(not(invariant))

  run strandedRecoveryCancelMutantViolatesTest =
    initWith("strandedRecoveryCancel")
      .then(recoverCancelSnapshot)
      .expect(not(invariant))

  run eagerCommitOnCancelMutantViolatesTest =
    initWith("eagerCommitOnCancel")
      .then(recoverComplete)
      .then(persistCancelUncommitted)
      .expect(not(invariant))

  run dropsStoreOnCancelMutantViolatesTest =
    initWith("dropsStoreOnCancel")
      .then(recoverComplete)
      .then(persistCancelUncommitted)
      .expect(not(invariant))
}
