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
// and paged raw-offset journal replay across overlapping writers at a page boundary.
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
// - `rawOffset` and `lastPage` have no Pekko origin. Pekko pushes each event through a callback;
//   the port returns pages, and a sequence number alone cannot continue a page that ends between
//   two writers with the same number.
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
    | ReadPage

  var lastAction: Action
  var phase: str
  var polls: int
  var waits: int
  var notified: bool
  var wakeIssued: bool
  var deliveries: int
  var rawOffset: int
  var deliveredRows: int
  var lastPage: str
  var sawBoundaryWriter: bool

  action init = all {
    lastAction' = Init,
    phase' = "pollable", polls' = 0, waits' = 0,
    notified' = false, wakeIssued' = false, deliveries' = 0,
    rawOffset' = 0, deliveredRows' = 0, lastPage' = "", sawBoundaryWriter' = false,
  }

  action pollPending = all {
    lastAction' = PollPending,
    phase == "pollable",
    phase' = "pending", polls' = polls + 1, waits' = waits,
    notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
    rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action wake = {
    val nextNotified = notified or not(BUG == "BugMissedWake" and phase == "pending")
    all {
      lastAction' = Wake,
      phase == "pending" or phase == "waiting",
      phase' = phase, polls' = polls, waits' = waits,
      notified' = nextNotified, wakeIssued' = true, deliveries' = deliveries,
      rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action enterWait = all {
    lastAction' = EnterWait,
    phase == "pending",
    phase' = "waiting", polls' = polls, waits' = waits + 1,
    notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
    rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action resumeWait = all {
    lastAction' = ResumeWait,
    phase == "waiting" and notified,
    phase' = "pollable", polls' = polls, waits' = waits,
    notified' = false, wakeIssued' = false, deliveries' = deliveries,
    rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action pollReady = {
    val delta = if (BUG == "BugDuplicateDelivery") 2 else 1
    all {
      lastAction' = PollReady,
      phase == "pollable",
      phase' = "ready", polls' = polls + 1, waits' = waits,
      notified' = false, wakeIssued' = false, deliveries' = deliveries + delta,
      rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action interrupt(reason: str): bool = all {
    lastAction' = Interrupt({ reason: reason }),
    phase == "waiting",
    phase' = reason, polls' = polls, waits' = waits,
    notified' = false, wakeIssued' = false, deliveries' = deliveries,
    rawOffset' = rawOffset, deliveredRows' = deliveredRows, lastPage' = lastPage, sawBoundaryWriter' = sawBoundaryWriter,
  }

  action interruptTimeout = interrupt("timeout")
  action interruptShutdown = interrupt("shutdown")

  action readPage = {
    val skip = BUG == "BugSkippedBoundaryWriter" and rawOffset == 2
    val nextOffset = if (rawOffset == 0) 2 else 4
    val nextRows = if (rawOffset == 0) 2 else if (skip) 3 else 4
    val pageText = if (rawOffset == 0) "1/A,2/A" else if (skip) "3/B" else "2/B,3/B"
    val boundarySeen = sawBoundaryWriter or (rawOffset == 2 and not(skip))
    all {
      lastAction' = ReadPage,
      phase == "ready" and rawOffset < 4,
      phase' = phase, polls' = polls, waits' = waits,
      notified' = notified, wakeIssued' = wakeIssued, deliveries' = deliveries,
      rawOffset' = nextOffset, deliveredRows' = nextRows, lastPage' = pageText, sawBoundaryWriter' = boundarySeen,
    }
  }

  action step = any { pollPending, wake, enterWait, resumeWait, pollReady, interruptTimeout, interruptShutdown, readPage }

  val singleDelivery = deliveries == (if (phase == "ready") 1 else 0)
  val wakeNeverMissed = wakeIssued implies notified
  val oneWaitPerPending = polls == waits + (if (phase == "pending" or phase == "ready") 1 else 0)
  val noSkippedBoundaryWriter = (rawOffset >= 3) implies (sawBoundaryWriter and deliveredRows == rawOffset)
  val invariant = singleDelivery and wakeNeverMissed and oneWaitPerPending and noSkippedBoundaryWriter

  run immediateDeliveryTest = init.then(pollReady).expect(invariant and polls == 1 and deliveries == 1)
  run wakeBeforeWaitLatchTest = init.then(pollPending).then(wake).then(enterWait).expect(invariant and notified and wakeIssued and waits == 1)
  run coalescedWakeAndPagedBoundaryTest = init.then(pollPending).then(wake).then(wake).then(enterWait).then(resumeWait)
    .then(pollReady).then(readPage).then(readPage)
    .expect(invariant and polls == 2 and waits == 1 and deliveries == 1 and deliveredRows == 4 and sawBoundaryWriter)
  run timeoutInterruptTest = init.then(pollPending).then(enterWait).then(interruptTimeout).expect(invariant and phase == "timeout" and deliveries == 0)
  run shutdownInterruptTest = init.then(pollPending).then(enterWait).then(interruptShutdown).expect(invariant and phase == "shutdown" and deliveries == 0)
}
