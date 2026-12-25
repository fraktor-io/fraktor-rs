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

// Models PersistentActor recovery (default snapshot + replay in batches with
// writer filter flush, empty-journal skip, Recovery::None high-water mark read,
// failure within a batch), command stashing across write-failure backoff, stale/late
// replies, timeouts, pending stop deferral, and write rejection vs uncertain
// storage failure (#942).
//
// Pekko v2.0.0, persistence/src/main/scala/org/apache/pekko/persistence/:
// - `Eventsourced.scala:636-739` (`recoveryStarted`): the snapshot moves the position, and the
//   replay starts after it.
// - `Eventsourced.scala:756-843` (`recovering`): commands wait, each batch of a replay is
//   acknowledged, and the actor continues from the larger of its own and the journal's highest number.
// - `Eventsourced.scala:256-258`: the reply of an older replay changes nothing.
// - `journal/AsyncWriteJournal.scala:155-224, 378-418`: a batch covers a range of sequence numbers,
//   and the one that reaches the highest number ends the replay.
// - `journal/ReplayFilter.scala:167-179`: the end of the replay flushes the filter.
// - `journal/AsyncWriteJournal.scala:264-277`: an empty answer stores every batch, and any other
//   wrong number of decisions fails the write.
// - `journal/AsyncWriteJournal.scala:279-296`, `Eventsourced.scala:357-360, 893-900`: an error of one
//   batch rejects it whatever the cause, the actor continues, and the number stays used.
// - `journal/AsyncWriteJournal.scala:303-316, 462-482`: a failure of the whole call says that the
//   events may be stored, and it is never a rejection.
// - persistence-typed `internal/Running.scala:757-762, 883-886`: a stop requested during a write
//   waits for its result. The classic actor has no such rule.
// - persistence-typed `internal/ReplayingEvents.scala:145-146, 324-330`: a recovery that replayed
//   at least one retention period recommends a snapshot without running retention deletions
//   (`SnapshotWithoutRetention`, #2495).
//
// Differences from Pekko:
// - `timeoutWrite`, `miscountWrite`, and `backoffElapsed`: the actor waits and recovers again, because
//   the replay selects `JournalFailurePolicy::RestartWithBackoff`. The default stops the actor as in
//   Pekko (`Eventsourced.scala:901-908`); `persistence_write_failure.qnt` models it.
// - The time limit of a write is an event of the actor here. In Pekko the circuit breaker of the
//   journal ends the call (`journal/AsyncWriteJournal.scala:46-51, 84-100`). #2420 covers the limits.
// - The session number stands for the instance id of Pekko (`Eventsourced.scala:91`), because an
//   actor here can recover again without a new instance.
// - The model recommends a snapshot after every second event, only to keep the state space small.
module persistence_recovery_and_journal {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Start({ noneMode: bool })
    | AcceptSnapshot({ seq: int })
    | IgnoreSnapshot
    | ReceiveHighest({ h: int })
    | ReceiveReplayBatch
    | AckReplayBatch
    | FailReplayBatch
    | StashCommand({ cmd: str })
    | PopStashed
    | RequestStop
    | PersistEmpty
    | StartPersist
    | StartPersistTwo
    | CommitWrite({ decisions: int })
    | RejectWrite({ cause: str })
    | TimeoutWrite
    | MiscountWrite({ decisions: int })
    | BackoffElapsed
    | SnapshotSavedOk({ seq: int })
    | SnapshotSavedFailed({ seq: int })
    | StaleOrLateReply

  var lastAction: Action
  var phase: str
  var recoveryNone: bool
  var awaitingSnapshot: bool
  var highestRead: bool
  var sessionId: int
  var batchId: int
  var snapshotAccepted: bool
  var journalHighest: int
  var lastSeq: int
  // The number of the latest write since the actor last read the journal.
  var usedSeq: int
  var pendingWriteCount: int
  var lastRejectedSeqs: List[int]
  var replayFrom: int
  var batchesRead: int
  // The first number of the next batch of the replay.
  var nextFrom: int
  var awaitingAck: bool
  var stopPending: bool
  var staleAccepted: bool
  var bufferedEvents: List[str]
  var recoveredEvents: List[str]
  var survivingCount: int
  var stashedCommands: List[str]
  var stashedCount: int
  var totalStashed: int
  var deliveredCommands: List[str]
  var lastRecommendedSeq: int
  var lastSavedSnapshotSeq: int
  var snapshotRecommended: bool
  var retentionInProgress: bool
  var lastOutcome: str

  action init = all {
    lastAction' = Init,
    phase' = "idle",
    recoveryNone' = false,
    awaitingSnapshot' = false,
    highestRead' = false,
    sessionId' = 1,
    batchId' = 0,
    snapshotAccepted' = false,
    journalHighest' = 0,
    lastSeq' = 0,
    usedSeq' = 0,
    pendingWriteCount' = 0,
    lastRejectedSeqs' = [],
    replayFrom' = 1,
    batchesRead' = 0,
    nextFrom' = 1,
    awaitingAck' = false,
    stopPending' = false,
    staleAccepted' = false,
    bufferedEvents' = [],
    recoveredEvents' = [],
    survivingCount' = 0,
    stashedCommands' = [],
    stashedCount' = 0,
    totalStashed' = 0,
    deliveredCommands' = [],
    lastRecommendedSeq' = 0,
    lastSavedSnapshotSeq' = 0,
    snapshotRecommended' = false,
    retentionInProgress' = false,
    lastOutcome' = "init",
  }

  // Start recovery: Recovery::Default loads snapshot; Recovery::None skips snapshot
  // and event replay but still queries the journal high-water mark before Ready.
  action start(noneMode: bool): bool = all {
    lastAction' = Start({ noneMode: noneMode }),
    phase == "idle",
    phase' = "recovering",
    recoveryNone' = noneMode,
    awaitingSnapshot' = not(noneMode),
    highestRead' = false,
    sessionId' = sessionId,
    batchId' = 1,
    snapshotAccepted' = false,
    journalHighest' = 0,
    lastSeq' = 0,
    usedSeq' = 0,
    pendingWriteCount' = 0,
    lastRejectedSeqs' = [],
    replayFrom' = 1,
    batchesRead' = 0,
    nextFrom' = 1,
    awaitingAck' = false,
    stopPending' = false,
    staleAccepted' = false,
    bufferedEvents' = [],
    recoveredEvents' = [],
    survivingCount' = 0,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = 0,
    lastSavedSnapshotSeq' = 0,
    snapshotRecommended' = false,
    retentionInProgress' = false,
    lastOutcome' = if (noneMode) "readHighest" else "loadSnapshot",
  }

  // Handled snapshot at seq 4 starts replay at 5; at 4711 with empty journal reads no batch.
  action acceptSnapshot(seq: int): bool = all {
    lastAction' = AcceptSnapshot({ seq: seq }),
    phase == "recovering",
    awaitingSnapshot,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = false,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = true,
    journalHighest' = journalHighest,
    lastSeq' = seq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = seq + 1,
    batchesRead' = batchesRead,
    nextFrom' = seq + 1,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "snapshotAccepted",
  }

  // Ignored snapshot offer leaves a fresh actor starting replay at 1.
  action ignoreSnapshot = all {
    lastAction' = IgnoreSnapshot,
    phase == "recovering",
    awaitingSnapshot,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = false,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = false,
    journalHighest' = journalHighest,
    lastSeq' = 0,
    usedSeq' = 0,
    pendingWriteCount' = 0,
    lastRejectedSeqs' = [],
    replayFrom' = 1,
    batchesRead' = batchesRead,
    nextFrom' = 1,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "snapshotIgnored",
  }

  // Journal reports high-water mark H; skip replay for Recovery::None or when replayFrom > H.
  action receiveHighest(h: int): bool = all {
    lastAction' = ReceiveHighest({ h: h }),
    phase == "recovering",
    not(awaitingSnapshot),
    not(highestRead),
    batchesRead == 0,
    not(awaitingAck),
    val skipReplay = recoveryNone or replayFrom > h
    val nextPos = if (h > lastSeq) h else lastSeq
    all {
      phase' = if (skipReplay) (if (stopPending) "stopping" else "ready") else "recovering",
      recoveryNone' = recoveryNone,
      awaitingSnapshot' = false,
      highestRead' = true,
      sessionId' = sessionId,
      batchId' = if (skipReplay) batchId else batchId + 1,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = h,
      lastSeq' = if (skipReplay) nextPos else lastSeq,
      usedSeq' = usedSeq,
      pendingWriteCount' = pendingWriteCount,
      lastRejectedSeqs' = lastRejectedSeqs,
      replayFrom' = replayFrom,
      batchesRead' = batchesRead,
      nextFrom' = nextFrom,
      awaitingAck' = false,
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      bufferedEvents' = bufferedEvents,
      recoveredEvents' = recoveredEvents,
      survivingCount' = survivingCount,
      stashedCommands' = stashedCommands,
      stashedCount' = stashedCount,
      totalStashed' = totalStashed,
      deliveredCommands' = deliveredCommands,
      lastRecommendedSeq' = lastRecommendedSeq,
      lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
      snapshotRecommended' = snapshotRecommended,
      retentionInProgress' = retentionInProgress,
      lastOutcome' = if (skipReplay) "recoveryCompleted" else "replayStarted",
    }
  }

  // A batch covers ten numbers at most.
  def batchEnd: int = if (nextFrom + 9 < journalHighest) nextFrom + 9 else journalHighest
  // The journal has 13/writer-a, 14/writer-a, 15/writer-a and 15/writer-b, and nothing below 13.
  // RepairByDiscardOld discards 15/writer-a. A batch here starts at 1, 5, 11 or 15. Naming the starts
  // keeps the check fast, because a slice with moving ends is slow.
  def batchEvents: List[str] =
    if (nextFrom == 5) ["13/writer-a", "14/writer-a"]
    else if (nextFrom == 11) ["13/writer-a", "14/writer-a", "15/writer-b"]
    else if (nextFrom == 15) ["15/writer-b"]
    else []

  // The events of a batch wait in the window of the ReplayFilter. The last batch hands them over and
  // ends the recovery.
  action receiveReplayBatch = all {
    lastAction' = ReceiveReplayBatch,
    phase == "recovering",
    highestRead,
    not(awaitingAck),
    not(recoveryNone),
    replayFrom <= journalHighest,
    val added = batchEvents
    val last = batchEnd == journalHighest
    val nextLastSeq = if (last and journalHighest > lastSeq) journalHighest else lastSeq
    val nextSurviving = survivingCount + added.length()
    val recoveryRecommends = last and not(stopPending) and nextSurviving >= 2
    all {
      phase' = if (not(last)) "recovering" else if (stopPending) "stopping" else "ready",
      recoveryNone' = recoveryNone,
      awaitingSnapshot' = false,
      highestRead' = highestRead,
      sessionId' = sessionId,
      batchId' = batchId,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = journalHighest,
      lastSeq' = nextLastSeq,
      usedSeq' = usedSeq,
      pendingWriteCount' = pendingWriteCount,
      lastRejectedSeqs' = lastRejectedSeqs,
      replayFrom' = replayFrom,
      batchesRead' = batchesRead + 1,
      nextFrom' = batchEnd + 1,
      awaitingAck' = not(last),
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      bufferedEvents' = if (last) [] else if (added.length() == 0) bufferedEvents else added,
      recoveredEvents' = if (last) recoveredEvents.concat(bufferedEvents).concat(added) else recoveredEvents,
      survivingCount' = nextSurviving,
      stashedCommands' = stashedCommands,
      stashedCount' = stashedCount,
      totalStashed' = totalStashed,
      deliveredCommands' = deliveredCommands,
      lastRecommendedSeq' = if (recoveryRecommends) nextLastSeq else lastRecommendedSeq,
      lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
      snapshotRecommended' = if (recoveryRecommends) true else snapshotRecommended,
      retentionInProgress' = retentionInProgress,
      lastOutcome' = if (last) "recoveryCompleted" else "batchReceived",
    }
  }

  action ackReplayBatch = all {
    lastAction' = AckReplayBatch,
    phase == "recovering",
    awaitingAck,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "batchAcked",
  }

  // The journal fails after the events of a batch. The filter hands them over, and the actor stops.
  action failReplayBatch = all {
    lastAction' = FailReplayBatch,
    phase == "recovering",
    highestRead,
    not(awaitingAck),
    not(recoveryNone),
    replayFrom <= journalHighest,
    val added = batchEvents
    all {
      phase' = "stopped",
      recoveryNone' = recoveryNone,
      awaitingSnapshot' = false,
      highestRead' = highestRead,
      sessionId' = sessionId,
      batchId' = batchId,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = journalHighest,
      lastSeq' = if (added.length() > 0) batchEnd else lastSeq,
      usedSeq' = usedSeq,
      pendingWriteCount' = pendingWriteCount,
      lastRejectedSeqs' = lastRejectedSeqs,
      replayFrom' = replayFrom,
      batchesRead' = batchesRead + 1,
      nextFrom' = nextFrom,
      awaitingAck' = false,
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      bufferedEvents' = [],
      recoveredEvents' = if (bufferedEvents.length() == 0) added else bufferedEvents.concat(added),
      survivingCount' = survivingCount + added.length(),
      stashedCommands' = stashedCommands,
      stashedCount' = stashedCount,
      totalStashed' = totalStashed,
      deliveredCommands' = deliveredCommands,
      lastRecommendedSeq' = lastRecommendedSeq,
      lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
      snapshotRecommended' = snapshotRecommended,
      retentionInProgress' = retentionInProgress,
      lastOutcome' = "recoveryFailed",
    }
  }

  // Stash an incoming command while recovering, persisting, or ready with waiting commands
  // (within capacity 2, preserving FIFO order behind the stash: `Eventsourced.scala:280-313`).
  action stashCommand(cmd: str): bool = all {
    lastAction' = StashCommand({ cmd: cmd }),
    (phase == "recovering" or phase == "persisting" or (phase == "ready" and stashedCount > 0)),
    not(stopPending),
    stashedCount < 2,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands.append(cmd),
    stashedCount' = stashedCount + 1,
    totalStashed' = totalStashed + 1,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "commandStashed",
  }

  // Deliver the oldest stashed command in FIFO order once Ready.
  action popStashed = all {
    lastAction' = PopStashed,
    phase == "ready",
    stashedCount > 0,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands.tail(),
    stashedCount' = stashedCount - 1,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands.append(stashedCommands.head()),
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "commandPopped",
  }

  // Request stop: deferred while recovering or persisting; immediate when ready.
  action requestStop = all {
    lastAction' = RequestStop,
    phase == "recovering" or phase == "ready" or phase == "persisting",
    phase' = if (phase == "ready") "stopping" else phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = true,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "stopRequested",
  }

  // Empty persist when ready writes nothing and keeps the actor ready (`Eventsourced.scala:427, 475`).
  action persistEmpty = all {
    lastAction' = PersistEmpty,
    phase == "ready",
    not(stopPending),
    phase' = "ready",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "emptyPersistNoop",
  }

  action startPersistCount(count: int): bool = all {
    lastAction' = if (count == 2) StartPersistTwo else StartPersist,
    phase == "ready",
    not(stopPending),
    phase' = "persisting",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = lastSeq + count,
    pendingWriteCount' = count,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "persistStarted",
  }

  action startPersist = startPersistCount(1)

  action startPersistTwo = startPersistCount(2)

  // Zero decisions stand for an empty answer: the journal stored everything
  // (`AsyncWriteJournal.scala:264-277`, #2432).
  action commitWrite(decisions: int): bool = all {
    lastAction' = CommitWrite({ decisions: decisions }),
    phase == "persisting",
    val nextSeq = lastSeq + pendingWriteCount
    // `retentionInProgress` is false while no periodic retention is in progress. A saved periodic
    // snapshot starts deletions, which this model leaves unanswered (persistence_retention.qnt has them).
    val recommends = (nextSeq % 2 == 0 or (pendingWriteCount == 2 and (lastSeq + 1) % 2 == 0)) and not(retentionInProgress)
    all {
      phase' = if (stopPending) "stopping" else "ready",
      recoveryNone' = recoveryNone,
      awaitingSnapshot' = awaitingSnapshot,
      highestRead' = highestRead,
      sessionId' = sessionId,
      batchId' = batchId,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = journalHighest,
      lastSeq' = nextSeq,
      usedSeq' = usedSeq,
      pendingWriteCount' = 0,
      lastRejectedSeqs' = lastRejectedSeqs,
      replayFrom' = replayFrom,
      batchesRead' = batchesRead,
      nextFrom' = nextFrom,
      awaitingAck' = false,
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      bufferedEvents' = bufferedEvents,
      recoveredEvents' = recoveredEvents,
      survivingCount' = survivingCount,
      stashedCommands' = stashedCommands,
      stashedCount' = stashedCount,
      totalStashed' = totalStashed,
      deliveredCommands' = deliveredCommands,
      lastRecommendedSeq' = if (recommends) nextSeq else lastRecommendedSeq,
      lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
      snapshotRecommended' = if (recommends) true else snapshotRecommended,
      retentionInProgress' = if (recommends) true else retentionInProgress,
      lastOutcome' = "persisted",
    }
  }

  // Per-batch rejection keeps the actor alive (ready or stopping), reports each event of the batch
  // in sequence order (`AsyncWriteJournal.scala:279-296`), and the rejected numbers stay used
  // (`Eventsourced.scala:357-360, 893-900`, #2432, #2602).
  action rejectWrite(cause: str): bool = all {
    lastAction' = RejectWrite({ cause: cause }),
    phase == "persisting",
    phase' = if (stopPending) "stopping" else "ready",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq + pendingWriteCount,
    usedSeq' = usedSeq,
    pendingWriteCount' = 0,
    lastRejectedSeqs' = if (pendingWriteCount == 2) [lastSeq + 1, lastSeq + 2] else [lastSeq + 1],
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "rejected",
  }

  // Uncertain storage failure or timeout invalidates sessionId and enters backoff/stopping.
  action timeoutWrite = all {
    lastAction' = TimeoutWrite,
    phase == "persisting",
    phase' = "backoff",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId + 1,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "writeTimeout",
  }

  // An answer with a wrong number of decisions fails the write (`AsyncWriteJournal.scala:264-267`).
  action miscountWrite(decisions: int): bool = all {
    lastAction' = MiscountWrite({ decisions: decisions }),
    phase == "persisting",
    phase' = "backoff",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId + 1,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = false,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "writeMiscount",
  }

  // Backoff timer fires: restart recovery preserving sessionId monotonicity and stashed commands.
  action backoffElapsed = all {
    lastAction' = BackoffElapsed,
    phase == "backoff",
    phase' = "recovering",
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = not(recoveryNone),
    highestRead' = false,
    sessionId' = sessionId,
    batchId' = batchId + 1,
    snapshotAccepted' = false,
    journalHighest' = 0,
    lastSeq' = 0,
    usedSeq' = 0,
    pendingWriteCount' = 0,
    lastRejectedSeqs' = [],
    replayFrom' = 1,
    batchesRead' = 0,
    nextFrom' = 1,
    awaitingAck' = false,
    stopPending' = false,
    staleAccepted' = false,
    bufferedEvents' = [],
    recoveredEvents' = [],
    survivingCount' = 0,
    retentionInProgress' = false,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = 0,
    lastSavedSnapshotSeq' = 0,
    snapshotRecommended' = false,
    lastOutcome' = if (recoveryNone) "backoffReadHighest" else "backoffLoadSnapshot",
  }

  // Successful snapshot save clears snapshotRecommended only when seq covers lastRecommendedSeq.
  action snapshotSavedOk(seq: int): bool = all {
    lastAction' = SnapshotSavedOk({ seq: seq }),
    phase != "idle",
    seq > 0,
    seq <= lastSeq,
    val nextSaved = if (seq > lastSavedSnapshotSeq) seq else lastSavedSnapshotSeq
    val cleared = snapshotRecommended and seq >= lastRecommendedSeq
    all {
      phase' = phase,
      recoveryNone' = recoveryNone,
      awaitingSnapshot' = awaitingSnapshot,
      highestRead' = highestRead,
      sessionId' = sessionId,
      batchId' = batchId,
      snapshotAccepted' = snapshotAccepted,
      journalHighest' = journalHighest,
      lastSeq' = lastSeq,
      usedSeq' = usedSeq,
      pendingWriteCount' = pendingWriteCount,
      lastRejectedSeqs' = lastRejectedSeqs,
      replayFrom' = replayFrom,
      batchesRead' = batchesRead,
      nextFrom' = nextFrom,
      awaitingAck' = awaitingAck,
      stopPending' = stopPending,
      staleAccepted' = staleAccepted,
      bufferedEvents' = bufferedEvents,
      recoveredEvents' = recoveredEvents,
      survivingCount' = survivingCount,
      stashedCommands' = stashedCommands,
      stashedCount' = stashedCount,
      totalStashed' = totalStashed,
      deliveredCommands' = deliveredCommands,
      lastRecommendedSeq' = if (cleared) 0 else lastRecommendedSeq,
      lastSavedSnapshotSeq' = nextSaved,
      snapshotRecommended' = if (cleared) false else snapshotRecommended,
      retentionInProgress' = retentionInProgress,
      lastOutcome' = "snapshotSaved",
    }
  }

  // A failed save that answers the recommendation ends retention until the next period.
  action snapshotSavedFailed(seq: int): bool = all {
    lastAction' = SnapshotSavedFailed({ seq: seq }),
    phase != "idle",
    seq > 0,
    seq <= lastSeq,
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = staleAccepted,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    val ended = snapshotRecommended and seq >= lastRecommendedSeq
    all {
      lastRecommendedSeq' = if (ended) 0 else lastRecommendedSeq,
      snapshotRecommended' = if (ended) false else snapshotRecommended,
      retentionInProgress' = if (ended) false else retentionInProgress,
    },
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    lastOutcome' = "snapshotSaveFailed",
  }

  // Stale reply or late commit from an older sessionId is rejected without changing actor state.
  action staleOrLateReply = all {
    lastAction' = StaleOrLateReply,
    phase != "idle",
    sessionId > 1 or phase != "recovering",
    phase' = phase,
    recoveryNone' = recoveryNone,
    awaitingSnapshot' = awaitingSnapshot,
    highestRead' = highestRead,
    sessionId' = sessionId,
    batchId' = batchId,
    snapshotAccepted' = snapshotAccepted,
    journalHighest' = journalHighest,
    lastSeq' = lastSeq,
    usedSeq' = usedSeq,
    pendingWriteCount' = pendingWriteCount,
    lastRejectedSeqs' = lastRejectedSeqs,
    replayFrom' = replayFrom,
    batchesRead' = batchesRead,
    nextFrom' = nextFrom,
    awaitingAck' = awaitingAck,
    stopPending' = stopPending,
    staleAccepted' = false,
    bufferedEvents' = bufferedEvents,
    recoveredEvents' = recoveredEvents,
    survivingCount' = survivingCount,
    stashedCommands' = stashedCommands,
    stashedCount' = stashedCount,
    totalStashed' = totalStashed,
    deliveredCommands' = deliveredCommands,
    lastRecommendedSeq' = lastRecommendedSeq,
    lastSavedSnapshotSeq' = lastSavedSnapshotSeq,
    snapshotRecommended' = snapshotRecommended,
    retentionInProgress' = retentionInProgress,
    lastOutcome' = "staleIgnored",
  }

  action step = any {
    all {
      phase == "idle",
      nondet noneMode = Set(false, true).oneOf()
      start(noneMode),
    },
    all {
      phase == "recovering",
      awaitingSnapshot,
      nondet seq = Set(4, 4711).oneOf()
      acceptSnapshot(seq),
    },
    ignoreSnapshot,
    all {
      phase == "recovering",
      not(awaitingSnapshot),
      not(highestRead),
      batchesRead == 0,
      not(awaitingAck),
      nondet h = Set(0, 15).oneOf()
      receiveHighest(h),
    },
    receiveReplayBatch,
    ackReplayBatch,
    failReplayBatch,
    all {
      phase == "recovering" or phase == "persisting" or (phase == "ready" and stashedCount > 0),
      not(stopPending),
      stashedCount < 2,
      nondet cmd = Set("c1", "c2").oneOf()
      stashCommand(cmd),
    },
    popStashed,
    requestStop,
    persistEmpty,
    startPersist,
    startPersistTwo,
    all {
      phase == "persisting",
      nondet decisions = Set(0, 1).oneOf()
      commitWrite(decisions),
    },
    all {
      phase == "persisting",
      nondet cause = Set("rejected", "ioFailure", "invalidSequence", "serialization", "unavailable").oneOf()
      rejectWrite(cause),
    },
    timeoutWrite,
    miscountWrite(2),
    backoffElapsed,
    all {
      phase != "idle",
      lastSeq >= 2,
      nondet saved = Set(2, 4, 16).oneOf()
      snapshotSavedOk(saved),
    },
    snapshotSavedFailed(16),
    staleOrLateReply,
  }

  val positionAtLeastHighest =
    (phase == "ready" or phase == "persisting") implies lastSeq >= journalHighest
  val noBatchOnEmptySnapshot =
    (snapshotAccepted and journalHighest == 0) implies batchesRead == 0
  val recoveryNoneReadsHighest =
    (recoveryNone and (phase == "ready" or phase == "persisting")) implies highestRead
  val flushedOnRecoveryComplete =
    (lastOutcome == "recoveryCompleted") implies (bufferedEvents.length() == 0 and recoveredEvents.length() == survivingCount)
  val stashConserved =
    stashedCount + deliveredCommands.length() == totalStashed
  val staleNeverMutates = not(staleAccepted)
  val pendingStopStopsOnDone = not(phase == "ready" and stopPending)
  val rejectionKeepsAlive =
    (lastOutcome == "rejected") implies (phase == "ready" or phase == "stopping")
  val commitKeepsAlive = (lastOutcome == "persisted") implies (phase == "ready" or phase == "stopping")
  val wrongAnswerFailsWrite = (lastOutcome == "writeMiscount") implies phase == "backoff"
  val numberIsNotReused = (phase == "ready") implies lastSeq >= usedSeq
  val snapshotRecommendationMatchesCoverage =
    snapshotRecommended == (lastRecommendedSeq > lastSavedSnapshotSeq)
  val readyNeverJumpsStash = not(lastOutcome == "commandReady" and stashedCount > 0)
  val emptyPersistStaysReady = (lastOutcome == "emptyPersistNoop") implies (phase == "ready")
  val rejectionReportsEveryEvent =
    (lastOutcome == "rejected") implies (lastRejectedSeqs.length() > 0 and lastRejectedSeqs[lastRejectedSeqs.length() - 1] == lastSeq)
  val invariant =
    positionAtLeastHighest
      and noBatchOnEmptySnapshot
      and recoveryNoneReadsHighest
      and flushedOnRecoveryComplete
      and stashConserved
      and staleNeverMutates
      and pendingStopStopsOnDone
      and rejectionKeepsAlive
      and commitKeepsAlive
      and wrongAnswerFailsWrite
      and numberIsNotReused
      and snapshotRecommendationMatchesCoverage
      and readyNeverJumpsStash
      and emptyPersistStaysReady
      and rejectionReportsEveryEvent

  run snapshotFourReplayTest =
    init.then(start(false)).then(acceptSnapshot(4)).then(receiveHighest(15))
      .then(receiveReplayBatch).then(ackReplayBatch)
      .then(receiveReplayBatch)
      .then(startPersist).then(commitWrite(1))
      .expect(
        invariant
          and lastSeq == 16
          and batchesRead == 2
          and recoveredEvents == ["13/writer-a", "14/writer-a", "15/writer-b"]
      )

  run snapshotEmptyJournalTest =
    init.then(start(false)).then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(commitWrite(1))
      .expect(invariant and batchesRead == 0 and lastSeq == 4712 and recoveredEvents == [])

  run ignoredSnapshotRejectionTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(15))
      .then(receiveReplayBatch).then(ackReplayBatch).then(receiveReplayBatch)
      .then(startPersist).then(rejectWrite("rejected"))
      .expect(invariant and phase == "ready" and lastSeq == 16
        and recoveredEvents == ["13/writer-a", "14/writer-a", "15/writer-b"])

  run rejectionOfAnyCauseTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(0))
      .then(startPersist).then(rejectWrite("ioFailure"))
      .then(startPersist).then(rejectWrite("invalidSequence"))
      .then(startPersist).then(rejectWrite("serialization"))
      .then(startPersist).then(requestStop).then(rejectWrite("unavailable"))
      .expect(invariant and phase == "stopping" and lastSeq == 4)

  run rejectionOfIoFailureTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(0))
      .then(startPersist).then(rejectWrite("ioFailure"))
      .expect(invariant and phase == "ready" and lastSeq == 1)

  run emptyAnswerTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(0))
      .then(startPersist).then(commitWrite(0))
      .expect(invariant and phase == "ready" and lastSeq == 1)

  run journalAnswerSizeTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(0))
      .then(startPersist).then(commitWrite(0))
      .then(startPersist).then(miscountWrite(2))
      .expect(invariant and phase == "backoff" and lastSeq == 1)

  run batchFailureTest =
    init.then(start(false)).then(acceptSnapshot(4)).then(receiveHighest(15))
      .then(failReplayBatch)
      .expect(invariant and phase == "stopped" and lastSeq == 14 and recoveredEvents == ["13/writer-a", "14/writer-a"])

  run lastBatchFailureTest =
    init.then(start(false)).then(ignoreSnapshot).then(receiveHighest(15))
      .then(receiveReplayBatch).then(ackReplayBatch).then(failReplayBatch)
      .expect(invariant and phase == "stopped" and lastSeq == 15
        and recoveredEvents == ["13/writer-a", "14/writer-a", "15/writer-b"])

  run timeoutLateCommitTest =
    init.then(start(false)).then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(timeoutWrite).then(staleOrLateReply)
      .expect(invariant and phase == "backoff" and sessionId == 2 and lastSeq == 4711)

  run pendingStopDeferredTest =
    init.then(start(false)).then(acceptSnapshot(4711)).then(requestStop).then(receiveHighest(0))
      .expect(invariant and phase == "stopping" and lastSeq == 4711)

  run backoffRestartRetryTest =
    init.then(start(false)).then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(timeoutWrite).then(backoffElapsed)
      .then(acceptSnapshot(4711)).then(receiveHighest(0))
      .then(startPersist).then(commitWrite(1))
      .expect(invariant and phase == "ready" and sessionId == 2 and lastSeq == 4712)

  run recoveryNoneStartTest =
    init.then(start(true))
      .expect(invariant and recoveryNone and phase == "recovering" and lastOutcome == "readHighest")

  run backoffStashRetainedTest =
    init.then(start(true)).then(receiveHighest(15))
      .then(startPersist).then(stashCommand("c1")).then(stashCommand("c2"))
      .then(timeoutWrite).then(backoffElapsed)
      .expect(invariant and phase == "recovering" and stashedCount == 2)

  run recoveryNoneBackoffTest =
    init.then(start(true)).then(receiveHighest(15))
      .then(startPersist).then(timeoutWrite).then(backoffElapsed)
      .then(receiveHighest(16))
      .then(startPersist).then(commitWrite(1))
      .expect(invariant and recoveryNone and phase == "ready" and sessionId == 2 and batchesRead == 0 and lastSeq == 17)

  run backoffPreservesStashTest =
    init.then(start(true)).then(receiveHighest(15))
      .then(startPersist).then(stashCommand("c1")).then(stashCommand("c2"))
      .then(timeoutWrite).then(backoffElapsed)
      .then(receiveHighest(15))
      .then(popStashed).then(popStashed)
      .expect(invariant and phase == "ready" and stashedCount == 0 and deliveredCommands == ["c1", "c2"])

  run readyCommandStashesBehindWaitingTest =
    init.then(start(true)).then(stashCommand("c1")).then(receiveHighest(0))
      .then(stashCommand("c2"))
      .expect(invariant and phase == "ready" and stashedCount == 2 and lastOutcome == "commandStashed")

  run readyCommandWaitsBehindStashTest =
    init.then(start(true)).then(stashCommand("c1")).then(receiveHighest(0))
      .then(stashCommand("c2"))
      .then(popStashed).then(popStashed)
      .expect(invariant and phase == "ready" and stashedCount == 0 and deliveredCommands == ["c1", "c2"])

  run emptyPersistNoopTest =
    init.then(start(true)).then(receiveHighest(0))
      .then(persistEmpty)
      .expect(invariant and phase == "ready" and lastSeq == 0 and lastOutcome == "emptyPersistNoop")

  run emptyPersistTest =
    init.then(start(true)).then(receiveHighest(0))
      .then(persistEmpty)
      .then(startPersist).then(commitWrite(1))
      .expect(invariant and phase == "ready" and lastSeq == 1)

  run rejectTwoEventsTest =
    init.then(start(true)).then(receiveHighest(0))
      .then(startPersistTwo).then(rejectWrite("rejected"))
      .expect(invariant and phase == "ready" and lastSeq == 2 and lastRejectedSeqs == [1, 2])

  run overlappingSnapshotRecommendationTest =
    init.then(start(true)).then(receiveHighest(0))
      .then(startPersist).then(commitWrite(1))
      .then(startPersist).then(commitWrite(1))
      .then(snapshotSavedFailed(2))
      .expect(invariant and not(snapshotRecommended))
      .then(startPersist).then(commitWrite(1))
      .then(startPersist).then(commitWrite(1))
      .then(snapshotSavedOk(2))
      .expect(invariant and snapshotRecommended)
      .then(snapshotSavedOk(4))
      .expect(invariant and lastSeq == 4 and not(snapshotRecommended))
}
