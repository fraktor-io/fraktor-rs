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

// DefaultOptimalSizeExploringResizer constructor defaults and the stopExploring flag (#1472).
//
// Pekko v2.0.0:
// - DefaultOptimalSizeExploringResizer (routing/OptimalSizeExploringResizer.scala:130-140):
//   lowerBound 1, upperBound 30, chanceOfScalingDownWhenFull 0.2, actionInterval 5s,
//   numOfAdjacentSizesToConsiderDuringOptimization 16, exploreStepSize 0.1, downsizeRatio 0.8,
//   downsizeAfterUnderutilizedFor 72h, explorationProbability 0.4, weightOfLatestMetric 0.5.
// - isTimeForResize (scala:196-198): now > checkTime + actionInterval.
// - resize (scala:268-284): downsize after the streak outlives downsizeAfterUnderutilizedFor,
//   no change with an empty log or a streak, otherwise explore only when
//   `!stopExploring && random.nextDouble() < explorationProbability`, else optimize; the
//   result is clamped to [lowerBound, upperBound].
//
// Probabilities and ratios are in permille and durations in seconds, as Quint has no floats.
// A resize is modelled only where its outcome does not depend on a random draw: the log is
// empty, exploring is stopped, or the probabilities are 0 or 1 and the explore step is 1.
module optimal_resizer_stop_exploring {
  type Settings = {
    lowerBound: int,
    upperBound: int,
    chanceOfScalingDownWhenFullPermille: int,
    actionIntervalSecs: int,
    numOfAdjacentSizesToConsiderDuringOptimization: int,
    exploreStepSizePermille: int,
    downsizeRatioPermille: int,
    downsizeAfterUnderutilizedForSecs: int,
    explorationProbabilityPermille: int,
    weightOfLatestMetricPermille: int,
  }

  pure val defaultSettings: Settings = {
    lowerBound: 1,
    upperBound: 30,
    chanceOfScalingDownWhenFullPermille: 200,
    actionIntervalSecs: 5,
    numOfAdjacentSizesToConsiderDuringOptimization: 16,
    exploreStepSizePermille: 100,
    downsizeRatioPermille: 800,
    downsizeAfterUnderutilizedForSecs: 259200,
    explorationProbabilityPermille: 400,
    weightOfLatestMetricPermille: 500,
  }

  // Always explores, always downward, by exactly one routee while the pool stays at or below 10.
  pure val exploringSettings: Settings = {
    ...defaultSettings,
    upperBound: 8,
    chanceOfScalingDownWhenFullPermille: 1000,
    explorationProbabilityPermille: 1000,
  }

  // The seeded fastest size lies above the upper bound, so the pool never measures it.
  pure def seededFastest(s: Settings): int = s.upperBound + 10

  pure def clampSize(s: Settings, proposed: int): int =
    if (proposed < s.lowerBound) s.lowerBound
    else if (proposed > s.upperBound) s.upperBound
    else proposed

  pure def isDue(s: Settings, checkTime: int, now: int): bool =
    checkTime < 0 or now - checkTime > s.actionIntervalSecs

  pure def explores(s: Settings, stop: bool): bool =
    not(stop) and s.explorationProbabilityPermille == 1000

  pure def exploreDelta(s: Settings): int =
    if (s.chanceOfScalingDownWhenFullPermille == 1000) -1 else 1

  pure def optimizeMovement(current: int, optimal: int): int = {
    val diff = optimal - current
    if (diff >= 0) (diff + 1) / 2 else -((1 - diff) / 2)
  }

  pure def decidable(s: Settings, stop: bool, fastest: int, poolSize: int): bool = all {
    stop or fastest == 0 or s.explorationProbabilityPermille == 0 or s.explorationProbabilityPermille == 1000,
    (not(explores(s, stop)) or fastest == 0) or all {
      poolSize * s.exploreStepSizePermille <= 1000,
      s.chanceOfScalingDownWhenFullPermille == 0 or s.chanceOfScalingDownWhenFullPermille == 1000,
    },
  }

  var settings: Settings
  var poolSize: int
  var started: bool
  var stopExploring: bool
  var now: int
  // -1 until the first report.
  var checkTime: int
  // 0 while the performance log is empty.
  var fastestSize: int
  var inStreak: bool
  var streakStart: int
  var highestUtilization: int
  var explorationsWhileStopped: int

  action createWith(s: Settings): bool = all {
    settings' = s,
    poolSize' = 0,
    started' = false,
    stopExploring' = false,
    now' = 1,
    checkTime' = -1,
    fastestSize' = 0,
    inStreak' = false,
    streakStart' = 0,
    highestUtilization' = 0,
    explorationsWhileStopped' = 0,
  }

  action createDefaults = createWith(defaultSettings)
  action createExploring = createWith(exploringSettings)
  action init = any { createDefaults, createExploring }

  action afterReport(nextPool: int, nextCheck: int, nextInStreak: bool, nextStart: int, nextHighest: int, nextExplorations: int): bool = all {
    settings' = settings,
    poolSize' = nextPool,
    started' = true,
    stopExploring' = stopExploring,
    now' = now,
    checkTime' = nextCheck,
    fastestSize' = fastestSize,
    inStreak' = nextInStreak,
    streakStart' = nextStart,
    highestUtilization' = nextHighest,
    explorationsWhileStopped' = nextExplorations,
  }

  // The pool's initial resize reports no routees and clamps the empty pool to lowerBound.
  action startPool = all {
    not(started),
    afterReport(clampSize(settings, 0), now, false, streakStart, highestUtilization, explorationsWhileStopped),
  }

  action seedMeasurements = all {
    started,
    fastestSize == 0,
    settings' = settings,
    poolSize' = poolSize,
    started' = started,
    stopExploring' = stopExploring,
    now' = now,
    checkTime' = checkTime,
    fastestSize' = seededFastest(settings),
    inStreak' = inStreak,
    streakStart' = streakStart,
    highestUtilization' = highestUtilization,
    explorationsWhileStopped' = explorationsWhileStopped,
  }

  action setStop(stop: bool): bool = all {
    settings' = settings,
    poolSize' = poolSize,
    started' = started,
    stopExploring' = stop,
    now' = now,
    checkTime' = checkTime,
    fastestSize' = fastestSize,
    inStreak' = inStreak,
    streakStart' = streakStart,
    highestUtilization' = highestUtilization,
    explorationsWhileStopped' = explorationsWhileStopped,
  }

  action stopExploringNow = setStop(true)
  action resumeExploring = setStop(false)

  action advance(secs: int): bool = all {
    settings' = settings,
    poolSize' = poolSize,
    started' = started,
    stopExploring' = stopExploring,
    now' = now + secs,
    checkTime' = checkTime,
    fastestSize' = fastestSize,
    inStreak' = inStreak,
    streakStart' = streakStart,
    highestUtilization' = highestUtilization,
    explorationsWhileStopped' = explorationsWhileStopped,
  }

  action waitInterval = advance(settings.actionIntervalSecs)
  action waitSecond = advance(1)
  action tick = advance(settings.actionIntervalSecs + 1)
  action waitDownsizeWindow = advance(settings.downsizeAfterUnderutilizedForSecs + 1)

  // A message reaches the pool while every routee has a queued message. When a resize is due
  // the pool reports full utilization, which ends any streak, and then resizes.
  action resizeBusy = all {
    started,
    decidable(settings, stopExploring, fastestSize, poolSize),
    if (not(isDue(settings, checkTime, now))) {
      afterReport(poolSize, checkTime, inStreak, streakStart, highestUtilization, explorationsWhileStopped)
    } else {
      val exploring = explores(settings, stopExploring)
      val change =
        if (fastestSize == 0) 0
        else if (exploring) exploreDelta(settings)
        else optimizeMovement(poolSize, fastestSize)
      val extra = if (exploring and fastestSize != 0 and stopExploring) 1 else 0
      afterReport(
        clampSize(settings, poolSize + change), now, false, streakStart, highestUtilization,
        explorationsWhileStopped + extra,
      )
    }
  }

  // The caller reports every routee but one as busy, which starts or extends a streak.
  action reportIdle = all {
    started,
    poolSize >= 2,
    val utilized = poolSize - 1
    afterReport(
      poolSize, now, true,
      if (inStreak) streakStart else now,
      if (inStreak and highestUtilization > utilized) highestUtilization else utilized,
      explorationsWhileStopped,
    ),
  }

  // A message reaches the pool while at most one routee is busy. A due resize reports the
  // pool as underutilized, keeping the streak, and downsizes once the streak is old enough.
  action resizeIdle = all {
    started,
    inStreak,
    highestUtilization >= 1,
    poolSize >= 2,
    if (not(isDue(settings, checkTime, now))) {
      afterReport(poolSize, checkTime, inStreak, streakStart, highestUtilization, explorationsWhileStopped)
    } else {
      val downsizeDue = now - streakStart > settings.downsizeAfterUnderutilizedForSecs
      val downsizeTo = highestUtilization * settings.downsizeRatioPermille / 1000
      val change = if (downsizeDue and downsizeTo < poolSize) downsizeTo - poolSize else 0
      afterReport(
        clampSize(settings, poolSize + change), now, true, streakStart, highestUtilization,
        explorationsWhileStopped,
      )
    }
  }

  action step = any {
    startPool,
    seedMeasurements,
    stopExploringNow,
    resumeExploring,
    waitInterval,
    waitSecond,
    tick,
    waitDownsizeWindow,
    resizeBusy,
    reportIdle,
    resizeIdle,
  }

  val withinBounds =
    if (started) poolSize >= settings.lowerBound and poolSize <= settings.upperBound
    else poolSize == 0
  val noExplorationWhileStopped = explorationsWhileStopped == 0

  val invariant = all {
    withinBounds,
    noExplorationWhileStopped,
  }

  run defaultResizerTest =
    createDefaults.expect(invariant and settings == defaultSettings and poolSize == 0)
      .then(startPool).expect(invariant and poolSize == 1)
      .then(seedMeasurements)
      .then(stopExploringNow).expect(stopExploring)
      .then(waitInterval)
      .then(resizeBusy).expect(invariant and poolSize == 1)
      .then(waitSecond)
      .then(resizeBusy).expect(invariant and poolSize == 21)
      .then(tick)
      .then(resizeBusy).expect(invariant and poolSize == 30)
      .then(reportIdle).expect(inStreak and highestUtilization == 29)
      .then(waitDownsizeWindow)
      .then(resizeIdle).expect(invariant and poolSize == 23)

  run stopAndResumeExploringTest =
    createExploring.expect(invariant and settings == exploringSettings)
      .then(startPool).expect(invariant and poolSize == 1)
      .then(seedMeasurements)
      .then(stopExploringNow)
      .then(tick)
      .then(resizeBusy).expect(invariant and poolSize == 8)
      .then(tick)
      .then(resizeBusy).expect(invariant and poolSize == 8)
      .then(resumeExploring)
      .then(tick)
      .then(resizeBusy).expect(invariant and poolSize == 7)
      .then(stopExploringNow)
      .then(tick)
      .then(resizeBusy).expect(invariant and poolSize == 8)
}
