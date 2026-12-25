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

// Public-API overlapping-call concurrency contract for bundled file stores (`FileJournal`
// and `LocalSnapshotStore`), grounded in Apache Pekko v2.0.0:
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-151`
//   (journal writes and deletes run one at a time inside the journal actor)
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:36-45`
//   (journal replays and reads of highest sequence number run in parallel on a separate replay dispatcher)
// - `persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:53-100`
//   (snapshot loads, saves, and deletes run in parallel on the stream dispatcher) (#2479).
module persistence_file_store_parallel {
  var mode: str
  var journalReadBlocked: bool
  var journalReadsCompleted: int
  var journalConcurrentOpsCompleted: int
  var journalBlockedOps: int
  var snapshotCallBlocked: bool
  var snapshotCallsCompleted: int
  var snapshotConcurrentCallsCompleted: int
  var snapshotBlockedCalls: int

  action initWith(m: str): bool = all {
    mode' = m,
    journalReadBlocked' = false,
    journalReadsCompleted' = 0,
    journalConcurrentOpsCompleted' = 0,
    journalBlockedOps' = 0,
    snapshotCallBlocked' = false,
    snapshotCallsCompleted' = 0,
    snapshotConcurrentCallsCompleted' = 0,
    snapshotBlockedCalls' = 0,
  }

  action init = initWith("fixed")
  action initSingleWorkerJournal = initWith("singleWorkerJournal")
  action initSingleWorkerSnapshot = initWith("singleWorkerSnapshot")

  action blockJournalRead = all {
    not(journalReadBlocked) and journalReadsCompleted < 6,
    mode' = mode,
    journalReadBlocked' = true,
    journalReadsCompleted' = journalReadsCompleted,
    journalConcurrentOpsCompleted' = journalConcurrentOpsCompleted,
    journalBlockedOps' = journalBlockedOps,
    snapshotCallBlocked' = snapshotCallBlocked,
    snapshotCallsCompleted' = snapshotCallsCompleted,
    snapshotConcurrentCallsCompleted' = snapshotConcurrentCallsCompleted,
    snapshotBlockedCalls' = snapshotBlockedCalls,
  }

  action journalOpWhileReadBlocked = {
    val singleWorker = mode == "singleWorkerJournal"
    all {
      journalReadBlocked,
      journalConcurrentOpsCompleted + journalBlockedOps < 8,
      mode' = mode,
      journalReadBlocked' = journalReadBlocked,
      journalReadsCompleted' = journalReadsCompleted,
      journalConcurrentOpsCompleted' =
        if (singleWorker) journalConcurrentOpsCompleted else journalConcurrentOpsCompleted + 1,
      journalBlockedOps' =
        if (singleWorker) journalBlockedOps + 1 else journalBlockedOps,
      snapshotCallBlocked' = snapshotCallBlocked,
      snapshotCallsCompleted' = snapshotCallsCompleted,
      snapshotConcurrentCallsCompleted' = snapshotConcurrentCallsCompleted,
      snapshotBlockedCalls' = snapshotBlockedCalls,
    }
  }

  action unblockJournalRead = all {
    journalReadBlocked,
    mode' = mode,
    journalReadBlocked' = false,
    journalReadsCompleted' = journalReadsCompleted + 1,
    journalConcurrentOpsCompleted' = journalConcurrentOpsCompleted,
    journalBlockedOps' = journalBlockedOps,
    snapshotCallBlocked' = snapshotCallBlocked,
    snapshotCallsCompleted' = snapshotCallsCompleted,
    snapshotConcurrentCallsCompleted' = snapshotConcurrentCallsCompleted,
    snapshotBlockedCalls' = snapshotBlockedCalls,
  }

  action blockSnapshotCall = all {
    not(snapshotCallBlocked) and snapshotCallsCompleted < 6,
    mode' = mode,
    journalReadBlocked' = journalReadBlocked,
    journalReadsCompleted' = journalReadsCompleted,
    journalConcurrentOpsCompleted' = journalConcurrentOpsCompleted,
    journalBlockedOps' = journalBlockedOps,
    snapshotCallBlocked' = true,
    snapshotCallsCompleted' = snapshotCallsCompleted,
    snapshotConcurrentCallsCompleted' = snapshotConcurrentCallsCompleted,
    snapshotBlockedCalls' = snapshotBlockedCalls,
  }

  action snapshotOpWhileCallBlocked = {
    val singleWorker = mode == "singleWorkerSnapshot"
    all {
      snapshotCallBlocked,
      snapshotConcurrentCallsCompleted + snapshotBlockedCalls < 8,
      mode' = mode,
      journalReadBlocked' = journalReadBlocked,
      journalReadsCompleted' = journalReadsCompleted,
      journalConcurrentOpsCompleted' = journalConcurrentOpsCompleted,
      journalBlockedOps' = journalBlockedOps,
      snapshotCallBlocked' = snapshotCallBlocked,
      snapshotCallsCompleted' = snapshotCallsCompleted,
      snapshotConcurrentCallsCompleted' =
        if (singleWorker) snapshotConcurrentCallsCompleted else snapshotConcurrentCallsCompleted + 1,
      snapshotBlockedCalls' =
        if (singleWorker) snapshotBlockedCalls + 1 else snapshotBlockedCalls,
    }
  }

  action unblockSnapshotCall = all {
    snapshotCallBlocked,
    mode' = mode,
    journalReadBlocked' = journalReadBlocked,
    journalReadsCompleted' = journalReadsCompleted,
    journalConcurrentOpsCompleted' = journalConcurrentOpsCompleted,
    journalBlockedOps' = journalBlockedOps,
    snapshotCallBlocked' = false,
    snapshotCallsCompleted' = snapshotCallsCompleted + 1,
    snapshotConcurrentCallsCompleted' = snapshotConcurrentCallsCompleted,
    snapshotBlockedCalls' = snapshotBlockedCalls,
  }

  action step = any {
    blockJournalRead,
    journalOpWhileReadBlocked,
    unblockJournalRead,
    blockSnapshotCall,
    snapshotOpWhileCallBlocked,
    unblockSnapshotCall,
  }

  val journalOpsNeverBlockedByReplay = journalBlockedOps == 0
  val snapshotCallsNeverBlockedByOtherCall = snapshotBlockedCalls == 0
  val invariant = journalOpsNeverBlockedByReplay and snapshotCallsNeverBlockedByOtherCall

  run parallelFileStoreCallsCompleteWhileOtherCallBlockedTest =
    init
      .then(blockJournalRead)
      .then(journalOpWhileReadBlocked)
      .then(unblockJournalRead)
      .then(blockSnapshotCall)
      .then(snapshotOpWhileCallBlocked)
      .then(unblockSnapshotCall)
      .expect(
        invariant
          and journalReadsCompleted == 1
          and journalConcurrentOpsCompleted == 1
          and snapshotCallsCompleted == 1
          and snapshotConcurrentCallsCompleted == 1
          and not(journalReadBlocked)
          and not(snapshotCallBlocked)
      )

  run singleWorkerJournalMutantViolatesTest =
    initSingleWorkerJournal
      .then(blockJournalRead)
      .then(journalOpWhileReadBlocked)
      .expect(not(invariant))

  run singleWorkerSnapshotMutantViolatesTest =
    initSingleWorkerSnapshot
      .then(blockSnapshotCall)
      .then(snapshotOpWhileCallBlocked)
      .expect(not(invariant))
}
