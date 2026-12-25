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

// Synchronous persistence future driver wake/wait latch, single-delivery completion,
// and journal replay in batches of sequence numbers with overlapping writers at the edge of a batch.
//
// Pekko v2.0.0 source, under persistence/src/main/scala/org/apache/pekko/persistence/journal:
// - AsyncRecovery.scala:57-58 replays the events of a sequence number range, at most `max`.
// - AsyncWriteJournal.scala:176-199 calls it once for each replay batch.
// - ReplayFilter.scala:81-156 reads overlapping writers by `writerUuid`, so replay must keep both.
//
// Deliberate differences:
// - `phase`, `polls`, `waits`, `notified`, `wakeIssued` and `deliveries` have no Pekko origin. They
//   model a thread that polls a Rust future and sleeps on a latch; Pekko completes a Scala Future.
// - The timeout and shutdown interrupts of a sleeping thread have no Pekko origin, because no Pekko
//   thread sleeps for a future. Pekko limits the time elsewhere: the plugin has to complete a replay
//   in time (AsyncRecovery.scala:42-46), and the actor stops when it sees no event for one interval
//   (../Eventsourced.scala:810-817).
// - `lastBatch` holds the events that Pekko pushes one by one through a callback. The replay collects
//   them, because it can observe a batch only after it has completed.
module persistence_std_driver {
  pure val BUG: str = "Fixed"

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | PollPending
    | Wake
    | EnterWait
    | ResumeWait
    | PollReady
    | Interrupt({ reason: str })
    | ReadBatch

  var lastAction: Action
  var phase: str
  var polls: int
  var waits: int
  var notified: bool
  var wakeIssued: bool
  var deliveries: int
  var nextNumber: int
  var deliveredRows: int
  var lastBatch: str
  var sawBoundaryWriter: bool

  action init = all {
    lastAction' = Init,
    phase' = "pollable", polls' = 0, waits' = 0,
    notified' = false, wakeIssued' = false, deliveries' = 0,
    nextNumber' = 1, deliveredRows' = 0, lastBatch' = "", sawBoundaryWriter' = false,
  }

  action pollPending = all {
    lastAction' = PollPending,
    phase == "pollable",
    phase' = "pending", polls' = polls + 1, waits' = waits,
    notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
    nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action wake = {
    val nextNotified = notified or not(BUG == "BugMissedWake" and phase == "pending")
    all {
      lastAction' = Wake,
      phase == "pending" or phase == "waiting",
      phase' = phase, polls' = polls, waits' = waits,
      notified' = nextNotified, wakeIssued' = true, deliveries' = deliveries,
      nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action enterWait = all {
    lastAction' = EnterWait,
    phase == "pending",
    phase' = "waiting", polls' = polls, waits' = waits + 1,
    notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
    nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action resumeWait = all {
    lastAction' = ResumeWait,
    phase == "waiting" and notified,
    phase' = "pollable", polls' = polls, waits' = waits,
    notified' = false, wakeIssued' = false, deliveries' = deliveries,
    nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action pollReady = {
    val delta = if (BUG == "BugDuplicateDelivery") 2 else 1
    all {
      lastAction' = PollReady,
      phase == "pollable",
      phase' = "ready", polls' = polls + 1, waits' = waits,
      notified' = false, wakeIssued' = false, deliveries' = deliveries + delta,
      nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action interrupt(reason: str): bool = all {
    lastAction' = Interrupt({ reason: reason }),
    phase == "waiting",
    phase' = reason, polls' = polls, waits' = waits,
    notified' = false, wakeIssued' = false, deliveries' = deliveries,
    nextNumber' = nextNumber, deliveredRows' = deliveredRows, lastBatch' = lastBatch, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action interruptTimeout = interrupt("timeout")
  action interruptShutdown = interrupt("shutdown")

  action readBatch = {
    val skip = BUG == "BugSkippedBoundaryWriter" and nextNumber == 1
    val following = if (nextNumber == 1) 3 else 4
    val nextRows = if (nextNumber == 3) deliveredRows + 1 else if (skip) 2 else 3
    val batchText = if (nextNumber == 3) "3/B" else if (skip) "1/A,2/A" else "1/A,2/A,2/B"
    val boundarySeen = sawBoundaryWriter or (nextNumber == 1 and not(skip))
    all {
      lastAction' = ReadBatch,
      phase == "ready" and nextNumber < 4,
      phase' = phase, polls' = polls, waits' = waits,
      notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
      nextNumber' = following, deliveredRows' = nextRows, lastBatch' = batchText, sawBoundaryWriter' = boundarySeen,
    }
  }

  action step = any { pollPending, wake, enterWait, resumeWait, pollReady, interruptTimeout, interruptShutdown, readBatch }

  val singleDelivery = deliveries == (if (phase == "ready") 1 else 0)
  val wakeNeverMissed = wakeIssued implies notified
  val oneWaitPerPending = polls == waits + (if (phase == "pending" or phase == "ready") 1 else 0)
  val noSkippedBoundaryWriter = (nextNumber >= 3) implies (sawBoundaryWriter and deliveredRows == nextNumber)
  val invariant = singleDelivery and wakeNeverMissed and oneWaitPerPending and noSkippedBoundaryWriter

  run immediateDeliveryTest = init.then(pollReady).expect(invariant and polls == 1 and deliveries == 1)
  run wakeBeforeWaitLatchTest = init.then(pollPending).then(wake).then(enterWait).expect(invariant and notified and wakeIssued and waits == 1)
  run coalescedWakeAndBatchBoundaryTest = init.then(pollPending).then(wake).then(wake).then(enterWait).then(resumeWait)
    .then(pollReady).then(readBatch).then(readBatch)
    .expect(invariant and polls == 2 and waits == 1 and deliveries == 1 and deliveredRows == 4 and sawBoundaryWriter)
  run timeoutInterruptTest = init.then(pollPending).then(enterWait).then(interruptTimeout).expect(invariant and phase == "timeout" and deliveries == 0)
  run shutdownInterruptTest = init.then(pollPending).then(enterWait).then(interruptShutdown).expect(invariant and phase == "shutdown" and deliveries == 0)
}
