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

// Tokio asynchronous persistence driver supervision (completion, cancellation, panic,
// timeout, shutdown), single terminal reply guarantee, restart stale-write fencing, and
// journal replay in batches of sequence numbers with overlapping writers at the edge of a batch (#946).
module persistence_tokio_driver {
  var mode: str
  var sessionId: int
  var taskPhase: str
  var activeSession: int
  var deliveries: int
  var hasStaleWrite: bool
  var acceptedLateWrites: int
  var rejectedLateWrites: int
  var nextNumber: int
  var deliveredRows: int
  var lastBatch: str
  var sawBoundaryWriter: bool

  action initWith(m: str): bool = all {
    mode' = m,
    sessionId' = 1,
    taskPhase' = "idle",
    activeSession' = 0,
    deliveries' = 0,
    hasStaleWrite' = false,
    acceptedLateWrites' = 0,
    rejectedLateWrites' = 0,
    nextNumber' = 1,
    deliveredRows' = 0,
    lastBatch' = "",
    sawBoundaryWriter' = false,
  }

  action init = initWith("fixed")
  action initLateWriteAccepted = initWith("lateWriteAccepted")
  action initDuplicateCompletion = initWith("duplicateCompletion")
  action initSkippedBoundaryWriter = initWith("skippedBoundaryWriter")

  action startTask = all {
    taskPhase != "running" and taskPhase != "shutdown",
    mode' = mode,
    sessionId' = sessionId,
    taskPhase' = "running",
    activeSession' = sessionId,
    deliveries' = 0,
    hasStaleWrite' = hasStaleWrite,
    acceptedLateWrites' = acceptedLateWrites,
    rejectedLateWrites' = rejectedLateWrites,
    nextNumber' = nextNumber,
    deliveredRows' = deliveredRows,
    lastBatch' = lastBatch,
    sawBoundaryWriter' = sawBoundaryWriter,
  }

  action completeTask = {
    val delta = if (mode == "duplicateCompletion") 2 else 1
    all {
      taskPhase == "running",
      mode' = mode,
      sessionId' = sessionId,
      taskPhase' = "completed",
      activeSession' = activeSession,
      deliveries' = deliveries + delta,
      hasStaleWrite' = hasStaleWrite,
      acceptedLateWrites' = acceptedLateWrites,
      rejectedLateWrites' = rejectedLateWrites,
      nextNumber' = nextNumber,
      deliveredRows' = deliveredRows,
      lastBatch' = lastBatch,
      sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action terminateTask(reason: str): bool = all {
    taskPhase == "running",
    mode' = mode,
    sessionId' = sessionId,
    taskPhase' = reason,
    activeSession' = activeSession,
    deliveries' = deliveries + 1,
    hasStaleWrite' = hasStaleWrite,
    acceptedLateWrites' = acceptedLateWrites,
    rejectedLateWrites' = rejectedLateWrites,
    nextNumber' = nextNumber,
    deliveredRows' = deliveredRows,
    lastBatch' = lastBatch,
    sawBoundaryWriter' = sawBoundaryWriter,
  }

  action cancelTask = terminateTask("cancelled")
  action panicTask = terminateTask("panicked")
  action timeoutTask = terminateTask("timedOut")
  action shutdownDriver = terminateTask("shutdown")

  action postShutdownRejected = all {
    taskPhase == "shutdown",
    mode' = mode,
    sessionId' = sessionId,
    taskPhase' = "shutdown",
    activeSession' = sessionId,
    deliveries' = 1,
    hasStaleWrite' = hasStaleWrite,
    acceptedLateWrites' = acceptedLateWrites,
    rejectedLateWrites' = rejectedLateWrites,
    nextNumber' = nextNumber,
    deliveredRows' = deliveredRows,
    lastBatch' = lastBatch,
    sawBoundaryWriter' = sawBoundaryWriter,
  }

  action restartSession = all {
    taskPhase == "running" and not(hasStaleWrite),
    mode' = mode,
    sessionId' = sessionId + 1,
    taskPhase' = "idle",
    activeSession' = activeSession,
    deliveries' = 0,
    hasStaleWrite' = true,
    acceptedLateWrites' = acceptedLateWrites,
    rejectedLateWrites' = rejectedLateWrites,
    nextNumber' = nextNumber,
    deliveredRows' = deliveredRows,
    lastBatch' = lastBatch,
    sawBoundaryWriter' = sawBoundaryWriter,
  }

  action lateWriteReply = {
    val accept = mode == "lateWriteAccepted"
    all {
      hasStaleWrite,
      mode' = mode,
      sessionId' = sessionId,
      taskPhase' = taskPhase,
      activeSession' = activeSession,
      deliveries' = deliveries,
      hasStaleWrite' = false,
      acceptedLateWrites' = if (accept) acceptedLateWrites + 1 else acceptedLateWrites,
      rejectedLateWrites' = if (accept) rejectedLateWrites else rejectedLateWrites + 1,
      nextNumber' = nextNumber,
      deliveredRows' = deliveredRows,
      lastBatch' = lastBatch,
      sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action readBatch = {
    val skip = mode == "skippedBoundaryWriter" and nextNumber == 1
    val following = if (nextNumber == 1) 3 else 4
    val nextRows = if (nextNumber == 3) deliveredRows + 1 else if (skip) 2 else 3
    val batchText = if (nextNumber == 3) "3/B" else if (skip) "1/A,2/A" else "1/A,2/A,2/B"
    val boundarySeen = sawBoundaryWriter or (nextNumber == 1 and not(skip))
    all {
      taskPhase != "shutdown" and nextNumber < 4,
      mode' = mode,
      sessionId' = sessionId,
      taskPhase' = taskPhase,
      activeSession' = activeSession,
      deliveries' = deliveries,
      hasStaleWrite' = hasStaleWrite,
      acceptedLateWrites' = acceptedLateWrites,
      rejectedLateWrites' = rejectedLateWrites,
      nextNumber' = following,
      deliveredRows' = nextRows,
      lastBatch' = batchText,
      sawBoundaryWriter' = boundarySeen,
    }
  }

  action step = any {
    startTask,
    completeTask,
    cancelTask,
    panicTask,
    timeoutTask,
    shutdownDriver,
    postShutdownRejected,
    restartSession,
    lateWriteReply,
    readBatch,
  }

  val singleTerminalResult =
    if (taskPhase == "idle" or taskPhase == "running") deliveries == 0
    else deliveries == 1

  val noLateWriteAccepted = acceptedLateWrites == 0

  val noSkippedBoundaryWriter =
    (nextNumber >= 3) implies (sawBoundaryWriter and deliveredRows == nextNumber)

  val invariant = singleTerminalResult and noLateWriteAccepted and noSkippedBoundaryWriter

  run completionCancelPanicTimeoutShutdownTest =
    init
      .then(startTask).then(completeTask)
      .then(startTask).then(cancelTask)
      .then(startTask).then(panicTask)
      .then(startTask).then(timeoutTask)
      .then(startTask).then(restartSession).then(lateWriteReply)
      .then(readBatch).then(readBatch)
      .then(startTask).then(shutdownDriver)
      .expect(
        invariant
          and sessionId == 2
          and rejectedLateWrites == 1
          and deliveredRows == 4
          and sawBoundaryWriter
          and taskPhase == "shutdown"
          and deliveries == 1
      )

  run lateWriteMutantViolatesTest =
    initWith("lateWriteAccepted")
      .then(startTask)
      .then(restartSession)
      .then(lateWriteReply)
      .expect(not(invariant))

  run duplicateCompletionMutantViolatesTest =
    initWith("duplicateCompletion")
      .then(startTask)
      .then(completeTask)
      .expect(not(invariant))

  run skippedBoundaryWriterMutantViolatesTest =
    initWith("skippedBoundaryWriter")
      .then(readBatch)
      .then(readBatch)
      .expect(not(invariant))
}
