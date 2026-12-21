// SPDX-License-Identifier: Apache-2.0
// spec-kind: behavioral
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

// Models PersistentActor recovery (snapshot offer, empty-journal skip, paged
// replay with writer filter, same-page failure), stale/late replies, timeouts,
// pending stop deferral, and write rejection vs uncertain storage failure (#942).
module persistence_recovery_and_journal {
  var phase: str
  var sessionId: int
  var batchId: int
  var snapshotAccepted: bool
  var journalHighest: int
  var lastSeq: int
  var replayFrom: int
  var pagesRead: int
  var awaitingAck: bool
  var stopPending: bool
  var staleAccepted: bool
  var lastOutcome: str

  action init = all {
    phase' = "recovering",
    sessionId' = 1,
    batchId' = 1,
    snapshotAccepted' = false,
    journalHighest' = 0,
    lastSeq' = 0,
    replayFrom' = 1,
    pagesRead' = 0,
    awaitingAck' = false,
    stopPending' = false,
    staleAccepted' = false,
    lastOutcome' = "init",
  }

  // Handled snapshot at seq 4 starts replay at 5; at 4711 with empty journal reads no page.
  action acceptSnapshot(seq: int): bool = all {
    phase == "recovering",
    pagesRead == 0,
    not(snapshotAccepted),
    phase' = phase,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = true,
    journalHighest' = journalHighest,
    lastSeq' = seq,
    replayFrom' = seq + 1,
    pagesRead' = pagesRead,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "snapshotAccepted",
  }

  // Ignored snapshot offer leaves a fresh actor starting replay at 1.
  action ignoreSnapshot = all {
    phase == "recovering",
    pagesRead == 0,
    phase' = phase,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = false,
    journalHighest' = journalHighest,
    lastSeq' = 0,
    replayFrom' = 1,
    pagesRead' = pagesRead,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "snapshotIgnored",
  }

  // Journal reports high-water mark H; if replayFrom > H, finish without reading a page.
  action receiveHighest(h: int): bool = all {
    phase == "recovering",
    pagesRead == 0,
    not(awaitingAck),
    val skipReplay = replayFrom > h
    val nextPos = if (h > lastSeq) h else lastSeq
    all {
      phase' = if (skipReplay) (if (stopPending) "stopping" else "ready") else "recovering",
      sessionId' = sessionId,
      batchId' = if (skipReplay) batchId else batchId + 1,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = h,
      lastSeq' = if (skipReplay) nextPos else lastSeq,
      replayFrom' = replayFrom,
      pagesRead' = pagesRead,
      awaitingAck' = false,
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      lastOutcome' = if (skipReplay) "recoveryCompleted" else "replayStarted",
    }
  }

  // Receive a replay page with surviving highest sequence number `pageSeq`.
  action receiveReplayPage(pageSeq: int, done: bool): bool = all {
    phase == "recovering",
    batchId > 0,
    not(awaitingAck),
    replayFrom <= journalHighest,
    val nextPos = if (done) (if (journalHighest > pageSeq) journalHighest else pageSeq) else lastSeq
    all {
      phase' = if (done) (if (stopPending) "stopping" else "ready") else "recovering",
      sessionId' = sessionId,
      batchId' = batchId,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = journalHighest,
      lastSeq' = if (nextPos > lastSeq) nextPos else lastSeq,
      replayFrom' = replayFrom,
      pagesRead' = pagesRead + 1,
      awaitingAck' = not(done),
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      lastOutcome' = if (done) "recoveryCompleted" else "pageReceived",
    }
  }

  action ackReplayBatch = all {
    phase == "recovering",
    awaitingAck,
    phase' = phase,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "batchAcked",
  }

  // Same-page failure flushes surviving prefix (advancing lastSeq) then stops.
  action samePageFailure(prefixSeq: int): bool = all {
    phase == "recovering",
    batchId > 0,
    not(awaitingAck),
    replayFrom <= journalHighest,
    phase' = "stopped",
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = if (prefixSeq > lastSeq) prefixSeq else lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead + 1,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "recoveryFailed",
  }

  // Request stop: deferred while recovering or persisting; immediate when ready.
  action requestStop = all {
    phase == "recovering" or phase == "ready" or phase == "persisting",
    phase' = if (phase == "ready") "stopping" else phase,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = awaitingAck,
    stopPending' = true,
    staleAccepted' = staleAccepted,
    lastOutcome' = "stopRequested",
  }

  action startPersist = all {
    phase == "ready",
    not(stopPending),
    phase' = "persisting",
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "persistStarted",
  }

  action commitWrite = all {
    phase == "persisting",
    phase' = if (stopPending) "stopping" else "ready",
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq + 1,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "persisted",
  }

  // Per-batch rejection keeps the actor alive (ready or stopping) without advancing lastSeq.
  action rejectWrite = all {
    phase == "persisting",
    phase' = if (stopPending) "stopping" else "ready",
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "rejected",
  }

  // Uncertain storage failure or timeout invalidates sessionId and enters backoff/stopping.
  action timeoutWrite = all {
    phase == "persisting",
    phase' = "backoff",
    sessionId' = sessionId + 1,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    lastOutcome' = "writeTimeout",
  }

  // Backoff timer fires: restart recovery on the same instance preserving sessionId monotonicity.
  action backoffElapsed = all {
    phase == "backoff",
    phase' = "recovering",
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = false,
    journalHighest' = 0,
    lastSeq' = 0,
    replayFrom' = 1,
    pagesRead' = 0,
    awaitingAck' = false,
    stopPending' = false,
    staleAccepted' = false,
    lastOutcome' = "backoffRestart",
  }

  // Stale reply or late commit from an older sessionId is rejected without changing actor state.
  action staleOrLateReply = all {
    sessionId > 1 or phase != "recovering",
    phase' = phase,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    replayFrom' = replayFrom,
    pagesRead' = pagesRead,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = false,
    lastOutcome' = "staleIgnored",
  }

  action step = any {
    acceptSnapshot(4),
    acceptSnapshot(4711),
    ignoreSnapshot,
    receiveHighest(0),
    receiveHighest(15),
    receiveReplayPage(14, false),
    receiveReplayPage(15, true),
    ackReplayBatch,
    samePageFailure(14),
    requestStop,
    startPersist,
    commitWrite,
    rejectWrite,
    timeoutWrite,
    backoffElapsed,
    staleOrLateReply,
  }

  val positionAtLeastHighest =
    (phase == "ready" or phase == "persisting") implies lastSeq >= journalHighest
  val noPageOnEmptySnapshot =
    (snapshotAccepted and journalHighest == 0) implies pagesRead == 0
  val staleNeverMutates = not(staleAccepted)
  val pendingStopStopsOnDone = not(phase == "ready" and stopPending)
  val rejectionKeepsAlive =
    (lastOutcome == "rejected") implies (phase == "ready" or phase == "stopping")
  val invariant =
    positionAtLeastHighest
      and noPageOnEmptySnapshot
      and staleNeverMutates
      and pendingStopStopsOnDone
      and rejectionKeepsAlive

  run snapshotFourReplayTest =
    init.then(acceptSnapshot(4)).then(receiveHighest(15))
      .then(receiveReplayPage(14, false)).then(ackReplayBatch)
      .then(receiveReplayPage(15, true))
      .then(startPersist).then(commitWrite)
      .expect(invariant and lastSeq == 16 and pagesRead == 2)

  run snapshotEmptyJournalTest =
    init.then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(commitWrite)
      .expect(invariant and pagesRead == 0 and lastSeq == 4712)

  run ignoredSnapshotRejectionTest =
    init.then(ignoreSnapshot).then(receiveHighest(15))
      .then(receiveReplayPage(15, true))
      .then(startPersist).then(rejectWrite)
      .expect(invariant and phase == "ready" and lastSeq == 15)

  run samePageFailureTest =
    init.then(ignoreSnapshot).then(receiveHighest(15))
      .then(samePageFailure(14))
      .expect(invariant and phase == "stopped" and lastSeq == 14)

  run timeoutLateCommitTest =
    init.then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(timeoutWrite).then(staleOrLateReply)
      .expect(invariant and phase == "backoff" and sessionId == 2 and lastSeq == 4711)

  run pendingStopDeferredTest =
    init.then(acceptSnapshot(4711)).then(requestStop).then(receiveHighest(0))
      .expect(invariant and phase == "stopping" and lastSeq == 4711)

  run backoffRestartRetryTest =
    init.then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(timeoutWrite).then(backoffElapsed)
      .then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(commitWrite)
      .expect(invariant and phase == "ready" and sessionId == 2 and lastSeq == 4712)
}
