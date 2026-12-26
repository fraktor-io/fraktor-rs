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

// DefaultOptimalSizeExploringResizer and ResizablePoolCell.tryReportMessageCount (#1693).
//
// Pekko v2.0.0:
// - OptimalSizeExploringResizer.isTimeForResize (routing/OptimalSizeExploringResizer.scala:204-206):
//   true when history is empty (checkTime == 0) or now > checkTime + actionInterval.
// - OptimalSizeExploringResizer.updatedStats / reportMessageCount (scala:208-264):
//   tracks underutilizationStreak (starts when utilized < currentSize, preserves start time,
//   keeps max highestUtilization, clears when utilized == currentSize);
//   records performanceLog only when fullyUtilized in two consecutive checks, checkTime was set,
//   and totalProcessed = (prevQueue - curQueue) + (messageCounter - prevMessageCount) > 0.
// - OptimalSizeExploringResizer.resize (scala:266-315):
//   (1) downsize if underutilizationStreak.start + downsizeAfterUnderutilizedFor < now,
//       never growing: min(downsizeTo - currentSize, 0);
//   (2) else 0 if performanceLog is empty or underutilizationStreak is present;
//   (3) else explore (step in [1, maxStep]) or optimize (half-step ceil/floor toward fastest
//       adjacent size within optimizationRange / 2 on each side);
//   (4) clamp final pool size to [lowerBound, upperBound].
// - ResizablePoolCell.resize / tryReportMessageCount (routing/Resizer.scala:311-335):
//   calls reportMessageCount before resize when a resize runs (in-flight or initial),
//   and clears resizeInProgress when done.
//
// Rust-specific anomaly transitions checked:
// - in-flight Resize window: tryReportMessageCount runs before resize; resizeInProgress stays
//   true until resize completes; a second send during in-flight does not enqueue a duplicate Resize.
// - dropped/stopped pool with pending Resize: stopping the pool discards pending Resize without
//   mutating routees.
// - re-entrant/immediate check after reportMessageCount: checkTime is updated so isTimeForResize
//   is false until actionInterval elapses.
module optimal_size_exploring_resizer {
  type Mode =
    Fixed
    | BugSkipReportBeforeResize
    | BugRecordOnSingleFullCheck
    | BugResetStreakStart
    | BugDownsizeCanGrow
    | BugNoClamp
    | BugWrongOptimizeStep
    | BugNoRestoreOnInitialResizeFailure

  pure val lowerBound = 2
  pure val upperBound = 6
  pure val actionInterval = 5
  pure val downsizeAfter = 10
  pure val maxClock = 40

  // Pure domain judgments mirrored in fraktor-actor-kernel-domain and Lean 4.
  pure def isTimeForResize(hasCheckTime: bool, checkTime: int, now: int): bool =
    if (not(hasCheckTime)) true
    else (now > checkTime and now - checkTime > actionInterval)

  pure def shouldDownsize(inStreak: bool, streakStart: int, now: int): bool =
    inStreak and now > streakStart and now - streakStart > downsizeAfter

  pure def downsizeDelta(currentSize: int, downsizeTo: int): int =
    if (downsizeTo < currentSize) downsizeTo - currentSize else 0

  pure def optimizeMovement(currentSize: int, optimalSize: int): int = {
    val diff = optimalSize - currentSize
    if (diff == 0) 0
    else if (diff > 0) (diff + 1) / 2
    else (diff - 1) / 2
  }

  pure def clampSize(proposed: int): int =
    if (proposed < lowerBound) lowerBound
    else if (proposed > upperBound) upperBound
    else proposed

  pure def clampDelta(currentSize: int, proposedDelta: int): int =
    clampSize(currentSize + proposedDelta) - currentSize

  pure def processedMessages(prevMsg: int, curMsg: int, prevQueue: int, curQueue: int): int =
    (curMsg + prevQueue) - (prevMsg + curQueue)

  type State = {
    now: int,
    poolSize: int,
    initialized: bool,
    headAlive: bool,
    resizeInProgress: bool,
    pendingResize: bool,
    messageCounter: int,
    hasCheckTime: bool,
    checkTime: int,
    lastMessageCount: int,
    lastTotalQueue: int,
    inStreak: bool,
    streakStart: int,
    highestUtilization: int,
    perfLogCount: int,
    // Recorded optimal size in the adjacent window (0 when perfLogCount == 0).
    optimalSize: int,
    // Observation flags for invariants.
    lastResizeReported: bool,
    lastRecordWasConsecutiveFull: bool,
    streakStartMonotonicOk: bool,
    lastDownsizeDelta: int,
    lastOptimizeDiff: int,
    lastOptimizeStep: int,
    mode: Mode,
  }

  var state: State
  var lastAction: str

  pure def initialState(mode: Mode): State = {
    now: 1,
    poolSize: 0,
    initialized: false,
    headAlive: true,
    resizeInProgress: false,
    pendingResize: false,
    messageCounter: 1,
    hasCheckTime: false,
    checkTime: 0,
    lastMessageCount: 0,
    lastTotalQueue: 0,
    inStreak: false,
    streakStart: 0,
    highestUtilization: 0,
    perfLogCount: 0,
    optimalSize: 0,
    lastResizeReported: true,
    lastRecordWasConsecutiveFull: true,
    streakStartMonotonicOk: true,
    lastDownsizeDelta: 0,
    lastOptimizeDiff: 0,
    lastOptimizeStep: 0,
    mode: mode,
  }

  action initWith(mode: Mode): bool = all {
    state' = initialState(mode),
    lastAction' = "init",
  }

  action init = initWith(Fixed)
  action initBugSkipReportBeforeResize = initWith(BugSkipReportBeforeResize)
  action initBugRecordOnSingleFullCheck = initWith(BugRecordOnSingleFullCheck)
  action initBugResetStreakStart = initWith(BugResetStreakStart)
  action initBugDownsizeCanGrow = initWith(BugDownsizeCanGrow)
  action initBugNoClamp = initWith(BugNoClamp)
  action initBugWrongOptimizeStep = initWith(BugWrongOptimizeStep)
  action initBugNoRestoreOnInitialResizeFailure = initWith(BugNoRestoreOnInitialResizeFailure)

  // Initial routee creation fails (e.g. transient panic in routee factory).
  // Executor restores the exploring ResizeRecord so a same-timestamp Restart retry
  // still sees isTimeForResize(0) == true.
  action initialResizeFail = all {
    state.headAlive,
    not(state.initialized),
    val keepStaleRecord = state.mode == BugNoRestoreOnInitialResizeFailure
    state' = {
      ...state,
      hasCheckTime: if (keepStaleRecord) true else state.hasCheckTime,
      checkTime: if (keepStaleRecord) state.now else state.checkTime,
    },
    lastAction' = "initialResizeFail",
  }

  // Initial routee creation completes (first attempt or Restart retry).
  // Mirrors executor/routing.rs:initial_resize: skips if isTimeForResize(0) is false;
  // otherwise reports empty routee count (setting checkTime = now) and clamps 0 to lowerBound.
  action initialResizeSucceed = all {
    state.headAlive,
    not(state.initialized),
    val due = isTimeForResize(state.hasCheckTime, state.checkTime, state.now)
    state' = {
      ...state,
      poolSize: if (due) clampSize(0) else 0,
      initialized: true,
      hasCheckTime: if (due) true else state.hasCheckTime,
      checkTime: if (due) state.now else state.checkTime,
      lastMessageCount: if (due) state.messageCounter else state.lastMessageCount,
      lastTotalQueue: if (due) 0 else state.lastTotalQueue,
      inStreak: if (due) false else state.inStreak,
    },
    lastAction' = "initialResizeSucceed",
  }

  // Advance monotonic clock by 6 ticks (> actionInterval).
  action tick = all {
    state.now + 6 <= maxClock,
    state' = { ...state, now: state.now + 6 },
    lastAction' = "tick",
  }

  // Send a normal message: increments counter, triggers Resize if due and not in-flight.
  // A message to a stopped pool goes to dead letters and changes nothing.
  action sendMessage = all {
    state.initialized,
    val due = isTimeForResize(state.hasCheckTime, state.checkTime, state.now)
    val triggers = due and not(state.resizeInProgress)
    state' = if (not(state.headAlive)) state else {
      ...state,
      messageCounter: state.messageCounter + 1,
      resizeInProgress: state.resizeInProgress or triggers,
      pendingResize: state.pendingResize or triggers,
    },
    lastAction' = "sendMessage",
  }

  // Report stats when routees are NOT fully utilized (utilized < poolSize).
  action reportUnderutilized = all {
    state.headAlive,
    state.initialized,
    val utilized = if (state.poolSize > 1) state.poolSize - 1 else 0
    val nextStart =
      if (state.inStreak and state.mode != BugResetStreakStart) state.streakStart
      else state.now
    val nextHighest =
      if (state.inStreak) (if (utilized > state.highestUtilization) utilized else state.highestUtilization)
      else utilized
    val startPreserved = (not(state.inStreak)) or (nextStart == state.streakStart)
    state' = {
      ...state,
      hasCheckTime: true,
      checkTime: state.now,
      lastMessageCount: state.messageCounter,
      lastTotalQueue: utilized,
      inStreak: true,
      streakStart: nextStart,
      highestUtilization: nextHighest,
      streakStartMonotonicOk: state.streakStartMonotonicOk and startPreserved,
    },
    lastAction' = "reportUnderutilized",
  }

  // Report stats when all routees are busy and at least 1 message was processed.
  action reportFullyUtilized = all {
    state.headAlive,
    state.initialized,
    val curQueue = state.poolSize
    val nextCounter = state.messageCounter + 3
    val processed = processedMessages(state.lastMessageCount, nextCounter, state.lastTotalQueue, curQueue)
    val canRecord =
      if (state.mode == BugRecordOnSingleFullCheck) state.hasCheckTime and processed > 0
      else not(state.inStreak) and state.hasCheckTime and processed > 0
    val nextPerfCount = if (canRecord) state.perfLogCount + 1 else state.perfLogCount
    val nextOptimal = if (canRecord) (if (state.poolSize < upperBound) upperBound + 2 else lowerBound) else state.optimalSize
    val validRecord = (not(canRecord)) or (not(state.inStreak) and state.hasCheckTime and processed > 0)
    state' = {
      ...state,
      messageCounter: nextCounter,
      hasCheckTime: true,
      checkTime: state.now,
      lastMessageCount: nextCounter,
      lastTotalQueue: curQueue,
      inStreak: false,
      perfLogCount: nextPerfCount,
      optimalSize: nextOptimal,
      lastRecordWasConsecutiveFull: state.lastRecordWasConsecutiveFull and validRecord,
    },
    lastAction' = "reportFullyUtilized",
  }

  // Execute pending Resize in head actor: calls tryReportMessageCount first, then
  // computes the resize delta from the post-report utilization and performance state.
  action handleResizeWith(currentFullyUtilized: bool, name: str): bool = all {
    state.headAlive,
    state.initialized,
    state.pendingResize,
    state.resizeInProgress,
    val reported = state.mode != BugSkipReportBeforeResize
    val utilized = if (currentFullyUtilized) state.poolSize else (if (state.poolSize > 1) state.poolSize - 1 else 0)
    val postInStreak =
      if (not(reported)) state.inStreak
      else not(currentFullyUtilized)
    val postStreakStart =
      if (not(reported)) state.streakStart
      else if (currentFullyUtilized) state.streakStart
      else if (state.inStreak and state.mode != BugResetStreakStart) state.streakStart
      else state.now
    val postHighest =
      if (not(reported)) state.highestUtilization
      else if (currentFullyUtilized) state.highestUtilization
      else if (state.inStreak) (if (utilized > state.highestUtilization) utilized else state.highestUtilization)
      else utilized
    val processed = processedMessages(state.lastMessageCount, state.messageCounter, state.lastTotalQueue, utilized)
    val canRecord =
      reported and currentFullyUtilized and (
        if (state.mode == BugRecordOnSingleFullCheck) state.hasCheckTime and processed > 0
        else not(state.inStreak) and state.hasCheckTime and processed > 0
      )
    val postPerfLogCount = if (canRecord) state.perfLogCount + 1 else state.perfLogCount
    val postOptimalSize =
      if (canRecord) (if (state.poolSize < upperBound) upperBound + 2 else lowerBound)
      else state.optimalSize
    val startPreserved =
      (not(reported)) or currentFullyUtilized or (not(state.inStreak)) or (postStreakStart == state.streakStart)
    val validRecord =
      (not(canRecord)) or (not(state.inStreak) and state.hasCheckTime and processed > 0)
    val downsizeDue = shouldDownsize(postInStreak, postStreakStart, state.now)
    val rawDelta =
      if (downsizeDue) {
        val target = postHighest + 2
        if (state.mode == BugDownsizeCanGrow) target - state.poolSize
        else downsizeDelta(state.poolSize, target)
      } else if (postPerfLogCount == 0 or postInStreak) {
        0
      } else {
        val diff = postOptimalSize - state.poolSize
        if (state.mode == BugWrongOptimizeStep) diff
        else optimizeMovement(state.poolSize, postOptimalSize)
      }
    val appliedDelta =
      if (state.mode == BugNoClamp) rawDelta
      else clampDelta(state.poolSize, rawDelta)
    val nextSize = state.poolSize + appliedDelta
    val optDiff = if (not(downsizeDue) and postPerfLogCount > 0 and not(postInStreak)) postOptimalSize - state.poolSize else 0
    val optStep = if (not(downsizeDue) and postPerfLogCount > 0 and not(postInStreak)) rawDelta else 0
    state' = {
      ...state,
      poolSize: nextSize,
      pendingResize: false,
      resizeInProgress: false,
      hasCheckTime: if (reported) true else state.hasCheckTime,
      checkTime: if (reported) state.now else state.checkTime,
      lastMessageCount: if (reported) state.messageCounter else state.lastMessageCount,
      lastTotalQueue: if (reported) utilized else state.lastTotalQueue,
      inStreak: postInStreak,
      streakStart: postStreakStart,
      highestUtilization: postHighest,
      perfLogCount: postPerfLogCount,
      optimalSize: postOptimalSize,
      lastResizeReported: state.lastResizeReported and reported,
      lastRecordWasConsecutiveFull: state.lastRecordWasConsecutiveFull and validRecord,
      streakStartMonotonicOk: state.streakStartMonotonicOk and startPreserved,
      lastDownsizeDelta: if (downsizeDue) rawDelta else 0,
      lastOptimizeDiff: optDiff,
      lastOptimizeStep: optStep,
    },
    lastAction' = name,
  }

  action handleResizeOptimize = handleResizeWith(not(state.inStreak), "handleResizeOptimize")
  action handleResizeUnderutilized = handleResizeWith(false, "handleResizeUnderutilized")

  // Stop pool while Resize may be pending (Rust anomaly: dropped/stopped pool).
  action stopPool = all {
    state.headAlive,
    state' = {
      ...state,
      headAlive: false,
      pendingResize: false,
      resizeInProgress: false,
    },
    lastAction' = "stopPool",
  }

  action step = any {
    initialResizeFail,
    initialResizeSucceed,
    tick,
    sendMessage,
    reportUnderutilized,
    reportFullyUtilized,
    handleResizeOptimize,
    handleResizeUnderutilized,
    stopPool,
  }

  val withinBounds =
    if (state.initialized) (state.poolSize >= lowerBound and state.poolSize <= upperBound)
    else state.poolSize == 0
  val reportedBeforeResize = state.lastResizeReported
  val perfLogOnlyAfterConsecutiveFull = state.lastRecordWasConsecutiveFull
  val streakStartPreserved = state.streakStartMonotonicOk
  val downsizeNeverGrows = state.lastDownsizeDelta <= 0
  val optimizeMovesHalfStep =
    (state.lastOptimizeDiff == 0 and state.lastOptimizeStep == 0)
    or (state.lastOptimizeDiff > 0 and state.lastOptimizeStep == (state.lastOptimizeDiff + 1) / 2)
    or (state.lastOptimizeDiff < 0 and state.lastOptimizeStep == (state.lastOptimizeDiff - 1) / 2)
  val flagMatchesPending = state.resizeInProgress == state.pendingResize
  val stoppedHasNoPending = (not(state.headAlive)) implies (not(state.pendingResize) and not(state.resizeInProgress))

  val invariant = all {
    withinBounds,
    reportedBeforeResize,
    perfLogOnlyAfterConsecutiveFull,
    streakStartPreserved,
    downsizeNeverGrows,
    optimizeMovesHalfStep,
    flagMatchesPending,
    stoppedHasNoPending,
  }

  run normalOptimizeCycleTest =
    init.expect(invariant and state.poolSize == 0 and not(state.initialized))
      .then(initialResizeSucceed).expect(invariant and state.poolSize == lowerBound and state.initialized)
      .then(tick)
      .then(reportFullyUtilized).expect(invariant and state.perfLogCount == 1)
      .then(tick)
      .then(sendMessage).expect(invariant and state.pendingResize)
      .then(handleResizeOptimize).expect(invariant and not(state.pendingResize) and state.poolSize >= lowerBound)

  run underutilizationDownsizeTest =
    init
      .then(initialResizeSucceed)
      .then(reportUnderutilized).expect(invariant and state.inStreak)
      .then(tick)
      .then(reportUnderutilized).expect(invariant and state.inStreak and state.streakStart == 1)
      .then(tick)
      .then(sendMessage).expect(invariant and state.pendingResize)
      .then(handleResizeOptimize).expect(invariant and state.lastDownsizeDelta <= 0)

  run stopWithPendingResizeTest =
    init
      .then(initialResizeSucceed)
      .then(stopPool).expect(invariant and not(state.headAlive) and not(state.pendingResize))
      .then(sendMessage).expect(invariant and not(state.headAlive) and not(state.pendingResize) and state.checkTime == 1)

  run underutilizedThenFullNoLogTest =
    init
      .then(initialResizeSucceed)
      .then(reportUnderutilized).expect(invariant and state.inStreak)
      .then(tick)
      .then(reportFullyUtilized).expect(invariant and not(state.inStreak) and state.perfLogCount == 0)

  run optimizeClampsToUpperBoundTest =
    init
      .then(initialResizeSucceed)
      .then(tick)
      .then(reportFullyUtilized)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize).expect(invariant and state.poolSize == upperBound)

  run fullThenUnderutilizedAtResizeTest =
    init
      .then(initialResizeSucceed)
      .then(tick)
      .then(reportFullyUtilized)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeUnderutilized).expect(invariant and state.inStreak and state.poolSize == lowerBound)

  run initialResizeFailThenRetryTest =
    init.expect(invariant and state.poolSize == 0 and not(state.initialized))
      .then(initialResizeFail).expect(invariant and state.poolSize == 0 and not(state.initialized) and not(state.hasCheckTime))
      .then(initialResizeSucceed).expect(invariant and state.poolSize == lowerBound and state.initialized and state.hasCheckTime)

  run bugSkipReportBeforeResizeTest =
    initBugSkipReportBeforeResize
      .then(initialResizeSucceed)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize).expect(not(invariant) and not(reportedBeforeResize))

  run bugRecordOnSingleFullCheckTest =
    initBugRecordOnSingleFullCheck
      .then(initialResizeSucceed)
      .then(reportUnderutilized)
      .then(tick)
      .then(reportFullyUtilized).expect(not(invariant) and not(perfLogOnlyAfterConsecutiveFull))

  run bugResetStreakStartTest =
    initBugResetStreakStart
      .then(initialResizeSucceed)
      .then(reportUnderutilized)
      .then(tick)
      .then(reportUnderutilized).expect(not(invariant) and not(streakStartPreserved))

  run bugDownsizeCanGrowTest =
    initBugDownsizeCanGrow
      .then(initialResizeSucceed)
      .then(reportUnderutilized)
      .then(tick)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize).expect(not(invariant) and not(downsizeNeverGrows))

  run bugNoClampTest =
    initBugNoClamp
      .then(initialResizeSucceed)
      .then(tick)
      .then(reportFullyUtilized)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize).expect(not(invariant) and not(withinBounds))

  run bugWrongOptimizeStepTest =
    initBugWrongOptimizeStep
      .then(initialResizeSucceed)
      .then(tick)
      .then(reportFullyUtilized)
      .then(tick)
      .then(sendMessage)
      .then(handleResizeOptimize).expect(not(invariant) and not(optimizeMovesHalfStep))

  run bugNoRestoreOnInitialResizeFailureTest =
    initBugNoRestoreOnInitialResizeFailure
      .then(initialResizeFail).expect(state.hasCheckTime and not(state.initialized))
      .then(initialResizeSucceed).expect(not(invariant) and not(withinBounds) and state.poolSize == 0)
}
