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
// paged raw-offset journal replay across overlapping writers at a page boundary (#946).
module persistence_tokio_driver {
  var mode: str
  var sessionId: int
  var taskPhase: str
  var activeSession: int
  var deliveries: int
  var hasStaleWrite: bool
  var acceptedLateWrites: int
  var rejectedLateWrites: int
  var rawOffset: int
  var deliveredRows: int
  var lastPage: str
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
    rawOffset' = 0,
    deliveredRows' = 0,
    lastPage' = "",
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
    rawOffset' = rawOffset,
    deliveredRows' = deliveredRows,
    lastPage' = lastPage,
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
      rawOffset' = rawOffset,
      deliveredRows' = deliveredRows,
      lastPage' = lastPage,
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
    rawOffset' = rawOffset,
    deliveredRows' = deliveredRows,
    lastPage' = lastPage,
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
    rawOffset' = rawOffset,
    deliveredRows' = deliveredRows,
    lastPage' = lastPage,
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
    rawOffset' = rawOffset,
    deliveredRows' = deliveredRows,
    lastPage' = lastPage,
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
      rawOffset' = rawOffset,
      deliveredRows' = deliveredRows,
      lastPage' = lastPage,
      sawBoundaryWriter' = sawBoundaryWriter,
    }
  }

  action readPage = {
    val skip = mode == "skippedBoundaryWriter" and rawOffset == 2
    val nextOffset = if (rawOffset == 0) 2 else 4
    val nextRows = if (rawOffset == 0) 2 else if (skip) 3 else 4
    val pageText = if (rawOffset == 0) "1/A,2/A" else if (skip) "3/B" else "2/B,3/B"
    val boundarySeen = sawBoundaryWriter or (rawOffset == 2 and not(skip))
    all {
      taskPhase != "shutdown" and rawOffset < 4,
      mode' = mode,
      sessionId' = sessionId,
      taskPhase' = taskPhase,
      activeSession' = activeSession,
      deliveries' = deliveries,
      hasStaleWrite' = hasStaleWrite,
      acceptedLateWrites' = acceptedLateWrites,
      rejectedLateWrites' = rejectedLateWrites,
      rawOffset' = nextOffset,
      deliveredRows' = nextRows,
      lastPage' = pageText,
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
    readPage,
  }

  val singleTerminalResult =
    if (taskPhase == "idle" or taskPhase == "running") deliveries == 0
    else deliveries == 1

  val noLateWriteAccepted = acceptedLateWrites == 0

  val noSkippedBoundaryWriter =
    (rawOffset >= 3) implies (sawBoundaryWriter and deliveredRows == rawOffset)

  val invariant = singleTerminalResult and noLateWriteAccepted and noSkippedBoundaryWriter

  run completionCancelPanicTimeoutShutdownTest =
    init
      .then(startTask).then(completeTask)
      .then(startTask).then(cancelTask)
      .then(startTask).then(panicTask)
      .then(startTask).then(timeoutTask)
      .then(startTask).then(restartSession).then(lateWriteReply)
      .then(readPage).then(readPage)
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
      .then(readPage)
      .then(readPage)
      .expect(not(invariant))
}
