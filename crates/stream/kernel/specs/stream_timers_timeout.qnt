// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of TimerGraphStageLogic, Timers (Initial/Completion/Idle/
// BackpressureTimeout/DelayInitial/IdleInject), Delay (DelayOverflowStrategy::Fail),
// GroupedWeightedWithin, TakeWithin, DropWithin, and TickSource
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-2102
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:54-307
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1881-2287
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:244-284
module stream_timers_timeout {
  pure val MAX_WEIGHT = 3
  pure val MAX_NUMBER = 2
  pure val MAX_GEN = 3
  pure val DELAY_CAP = 2

  // TimerGraphStageLogic generation tracking with in-flight notification generation
  var timerGen: int
  var activeGen: int
  var timerActive: bool
  var pendingMsgGen: int
  var staleTimerFired: bool
  var onTimerCalls: int

  // Timeout / TakeWithin / DropWithin / IdleInject / TickSource
  var deadlinePassed: bool
  var stageFailedTimeout: bool
  var stageCompletedWindow: bool
  var takeWithinEmitted: int
  var emittedAfterTakeWithin: bool
  var injectedKeepAliveCount: int

  // GroupedWeightedWithin bounded state
  var bufWeight: int
  var bufCount: int
  var emittedEmptyGroup: bool
  var flushedGroups: int

  // Delay (DelayOverflowStrategy::Fail) bounded state
  var delayBufLen: int
  var delayOverflowFailed: bool

  action init: bool = all {
    timerGen' = 0,
    activeGen' = 0,
    timerActive' = false,
    pendingMsgGen' = 0,
    staleTimerFired' = false,
    onTimerCalls' = 0,
    deadlinePassed' = false,
    stageFailedTimeout' = false,
    stageCompletedWindow' = false,
    takeWithinEmitted' = 0,
    emittedAfterTakeWithin' = false,
    injectedKeepAliveCount' = 0,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = false,
    flushedGroups' = 0,
    delayBufLen' = 0,
    delayOverflowFailed' = false,
  }

  // GraphStage.scala:1956-1985 — schedule timer increments generation and enqueues notification with that gen
  action scheduleTimer: bool = all {
    timerGen < MAX_GEN,
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen + 1,
    activeGen' = timerGen + 1,
    timerActive' = true,
    pendingMsgGen' = if (pendingMsgGen == 0) (timerGen + 1) else pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Cancels active timer; in-flight pendingMsgGen may still arrive later as stale
  action cancelTimer: bool = all {
    timerActive,
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Deliver in-flight timer notification: fires onTimer ONLY if timerActive and pendingMsgGen == activeGen;
  // otherwise discards stale/cancelled notification without calling onTimer.
  action deliverTimerMsg: bool = all {
    pendingMsgGen > 0,
    onTimerCalls < 3,
    val isCurrent = timerActive and (pendingMsgGen == activeGen)
    all {
      timerGen' = timerGen,
      activeGen' = if (isCurrent) 0 else activeGen,
      timerActive' = if (isCurrent) false else timerActive,
      pendingMsgGen' = if (timerActive and not(isCurrent)) activeGen else 0,
      staleTimerFired' = staleTimerFired,
      onTimerCalls' = if (isCurrent) onTimerCalls + 1 else onTimerCalls,
      deadlinePassed' = deadlinePassed,
      stageFailedTimeout' = stageFailedTimeout,
      stageCompletedWindow' = stageCompletedWindow,
      takeWithinEmitted' = takeWithinEmitted,
      emittedAfterTakeWithin' = emittedAfterTakeWithin,
      injectedKeepAliveCount' = injectedKeepAliveCount,
      bufWeight' = bufWeight,
      bufCount' = bufCount,
      emittedEmptyGroup' = emittedEmptyGroup,
      flushedGroups' = flushedGroups,
      delayBufLen' = delayBufLen,
      delayOverflowFailed' = delayOverflowFailed,
    }
  }

  // Timers.scala:54-209 — timeout expiry fails stage
  action timeoutExpire: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    pendingMsgGen' = 0,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = true,
    stageFailedTimeout' = true,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Timers.scala:238-305 — IdleInject emits keepAlive element
  action keepAliveInject: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    injectedKeepAliveCount < 2,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount + 1,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Ops.scala:1956-1988,2023-2030 — GroupedWeightedWithin:
  // If adding elem (weight 2) exceeds MAX_WEIGHT (3) when bufCount > 0, flush existing group
  // and KEEP the overflowing elem in the next group (bufWeight' = 2, bufCount' = 1).
  // If exact match (nextW == MAX_WEIGHT or nextC == MAX_NUMBER), flush all (bufWeight' = 0, bufCount' = 0).
  action groupPushElem: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    flushedGroups < 3,
    val elemW = 2
    val nextW = bufWeight + elemW
    val nextC = bufCount + 1
    val overflowFlushKeepNew = (bufCount > 0) and (nextW > MAX_WEIGHT)
    val exactFlushAll = not(overflowFlushKeepNew) and ((nextW == MAX_WEIGHT) or (nextC >= MAX_NUMBER))
    all {
      timerGen' = timerGen,
      activeGen' = activeGen,
      timerActive' = timerActive,
      pendingMsgGen' = pendingMsgGen,
      staleTimerFired' = staleTimerFired,
      onTimerCalls' = onTimerCalls,
      deadlinePassed' = deadlinePassed,
      stageFailedTimeout' = stageFailedTimeout,
      stageCompletedWindow' = stageCompletedWindow,
      takeWithinEmitted' = takeWithinEmitted,
      emittedAfterTakeWithin' = emittedAfterTakeWithin,
      injectedKeepAliveCount' = injectedKeepAliveCount,
      bufWeight' = if (overflowFlushKeepNew) elemW else if (exactFlushAll) 0 else nextW,
      bufCount' = if (overflowFlushKeepNew) 1 else if (exactFlushAll) 0 else nextC,
      emittedEmptyGroup' = emittedEmptyGroup,
      flushedGroups' = if (overflowFlushKeepNew or exactFlushAll) flushedGroups + 1 else flushedGroups,
      delayBufLen' = delayBufLen,
      delayOverflowFailed' = delayOverflowFailed,
    }
  }

  action groupTimerFlush: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    bufCount > 0,
    flushedGroups < 3,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups + 1,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Ops.scala:2228-2255 — TakeWithin element delivery: emits before deadline, drops after stageCompletedWindow
  action takeWithinPushElem: bool = all {
    not(stageFailedTimeout),
    takeWithinEmitted < 3,
    val shouldEmit = not(stageCompletedWindow)
    all {
      timerGen' = timerGen,
      activeGen' = activeGen,
      timerActive' = timerActive,
      pendingMsgGen' = pendingMsgGen,
      staleTimerFired' = staleTimerFired,
      onTimerCalls' = onTimerCalls,
      deadlinePassed' = deadlinePassed,
      stageFailedTimeout' = stageFailedTimeout,
      stageCompletedWindow' = stageCompletedWindow,
      takeWithinEmitted' = if (shouldEmit) takeWithinEmitted + 1 else takeWithinEmitted,
      emittedAfterTakeWithin' = (emittedAfterTakeWithin or (shouldEmit and stageCompletedWindow)),
      injectedKeepAliveCount' = injectedKeepAliveCount,
      bufWeight' = bufWeight,
      bufCount' = bufCount,
      emittedEmptyGroup' = emittedEmptyGroup,
      flushedGroups' = flushedGroups,
      delayBufLen' = delayBufLen,
      delayOverflowFailed' = delayOverflowFailed,
    }
  }

  action takeWithinComplete: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    pendingMsgGen' = 0,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = true,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = true,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  // Ops.scala:2076-2227 — Delay with DelayOverflowStrategy::Fail: enqueues up to DELAY_CAP, fails on overflow
  action delayPushFailStrategy: bool = all {
    not(stageFailedTimeout),
    not(delayOverflowFailed),
    val full = delayBufLen >= DELAY_CAP
    all {
      timerGen' = timerGen,
      activeGen' = activeGen,
      timerActive' = timerActive,
      pendingMsgGen' = pendingMsgGen,
      staleTimerFired' = staleTimerFired,
      onTimerCalls' = onTimerCalls,
      deadlinePassed' = deadlinePassed,
      stageFailedTimeout' = stageFailedTimeout,
      stageCompletedWindow' = stageCompletedWindow,
      takeWithinEmitted' = takeWithinEmitted,
      emittedAfterTakeWithin' = emittedAfterTakeWithin,
      injectedKeepAliveCount' = injectedKeepAliveCount,
      bufWeight' = bufWeight,
      bufCount' = bufCount,
      emittedEmptyGroup' = emittedEmptyGroup,
      flushedGroups' = flushedGroups,
      delayBufLen' = if (full) delayBufLen else delayBufLen + 1,
      delayOverflowFailed' = full,
    }
  }

  action idle: bool = all {
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  action step: bool = any {
    scheduleTimer,
    cancelTimer,
    deliverTimerMsg,
    timeoutExpire,
    keepAliveInject,
    groupPushElem,
    groupTimerFlush,
    takeWithinPushElem,
    takeWithinComplete,
    delayPushFailStrategy,
    idle,
  }

  // --- Invariants ---
  val staleOrCancelledGenNeverFires = not(staleTimerFired)
  val activeTimerHasValidGen = timerActive implies (activeGen == timerGen and activeGen > 0)
  val groupNeverEmitsEmpty = not(emittedEmptyGroup)
  val groupStaysBelowThresholdWhenBuffered = bufCount < MAX_NUMBER and bufWeight < MAX_WEIGHT
  val takeWithinStopsAfterDeadline = not(emittedAfterTakeWithin)
  val delayFailRespectsCap = delayBufLen <= DELAY_CAP

  val invariant = and {
    staleOrCancelledGenNeverFires,
    activeTimerHasValidGen,
    groupNeverEmitsEmpty,
    groupStaysBelowThresholdWhenBuffered,
    takeWithinStopsAfterDeadline,
    delayFailRespectsCap,
  }

  // --- Negative-control bug actions ---
  // Bug: delivers pendingMsgGen without checking timerActive and pendingMsgGen == activeGen
  action bugAcceptStaleTimerGen: bool = all {
    pendingMsgGen > 0,
    not(timerActive and (pendingMsgGen == activeGen)),
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = 0,
    staleTimerFired' = (not(timerActive and (pendingMsgGen == activeGen))),
    onTimerCalls' = onTimerCalls + 1,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  action bugEmitEmptyGroupOnTimer: bool = all {
    bufCount == 0,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = (bufCount == 0),
    flushedGroups' = flushedGroups + 1,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  action bugBufferOverflowWithoutFlush: bool = all {
    bufCount == 1,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight + 2,
    bufCount' = bufCount + 1,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  action bugEmitAfterTakeWithin: bool = all {
    stageCompletedWindow,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted + 1,
    emittedAfterTakeWithin' = stageCompletedWindow,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen,
    delayOverflowFailed' = delayOverflowFailed,
  }

  action bugDelayExceedsCapWithoutFail: bool = all {
    delayBufLen == DELAY_CAP,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    pendingMsgGen' = pendingMsgGen,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    takeWithinEmitted' = takeWithinEmitted,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
    delayBufLen' = delayBufLen + 1,
    delayOverflowFailed' = false,
  }

  action mutantStep: bool = any { step, bugAcceptStaleTimerGen }

  // --- Positive witness runs ---
  run timerScheduleCancelDeliverTest =
    init
      .then(scheduleTimer)
      .then(cancelTimer)
      .then(scheduleTimer)
      .then(deliverTimerMsg)
      .then(deliverTimerMsg)
      .then(keepAliveInject)
      .expect(and {
        invariant,
        timerGen == 2,
        onTimerCalls == 1,
        injectedKeepAliveCount == 1,
      })

  run groupFlushAndTakeWithinTest =
    init
      .then(takeWithinPushElem)
      .then(groupPushElem)
      .then(groupPushElem)
      .then(groupTimerFlush)
      .then(takeWithinComplete)
      .then(takeWithinPushElem)
      .expect(and {
        invariant,
        flushedGroups == 2,
        takeWithinEmitted == 1,
        stageCompletedWindow,
      })

  run timeoutAndDelayFailTest =
    init
      .then(delayPushFailStrategy)
      .then(delayPushFailStrategy)
      .then(delayPushFailStrategy)
      .then(scheduleTimer)
      .then(timeoutExpire)
      .expect(and {
        invariant,
        delayOverflowFailed,
        delayBufLen == DELAY_CAP,
        stageFailedTimeout,
        not(timerActive),
      })

  // --- Negative-control runs ---
  run bugAcceptStaleTimerGenTest =
    init
      .then(scheduleTimer)
      .then(cancelTimer)
      .then(bugAcceptStaleTimerGen)
      .expect(not(staleOrCancelledGenNeverFires) and not(invariant))

  run bugEmitEmptyGroupOnTimerTest =
    init
      .then(bugEmitEmptyGroupOnTimer)
      .expect(not(groupNeverEmitsEmpty) and not(invariant))

  run bugBufferOverflowWithoutFlushTest =
    init
      .then(groupPushElem)
      .then(bugBufferOverflowWithoutFlush)
      .expect(not(groupStaysBelowThresholdWhenBuffered) and not(invariant))

  run bugEmitAfterTakeWithinTest =
    init
      .then(takeWithinComplete)
      .then(bugEmitAfterTakeWithin)
      .expect(not(takeWithinStopsAfterDeadline) and not(invariant))

  pure val ONE_SECOND_NS = 1000000000
  pure val MIN_CHECK_INTERVAL_NS = 100000000

  // Pekko v2.0.0 Timers.timeoutCheckInterval:
  //   if (timeout > 1.second) 1.second else (timeout / 8).max(100.millis).min(timeout / 2)
  pure def timeoutCheckInterval(timeoutNs: int): int =
    if (timeoutNs > ONE_SECOND_NS) ONE_SECOND_NS
    else {
      val eighth = timeoutNs / 8
      val lower = if (eighth > MIN_CHECK_INTERVAL_NS) eighth else MIN_CHECK_INTERVAL_NS
      val half = timeoutNs / 2
      if (lower < half) lower else half
    }

  // Promised boundary regimes across Pekko Timers.timeoutCheckInterval:
  //   - < 200ms: timeout / 2
  //   - [200ms, 800ms]: 100ms floor
  //   - (800ms, 1s]: timeout / 8
  //   - > 1s: 1s cap
  pure val timeoutCheckIntervalInvariant: bool = and {
    timeoutCheckInterval(1) == 0,
    timeoutCheckInterval(2) == 1,
    timeoutCheckInterval(199999999) == 99999999,
    timeoutCheckInterval(200000000) == 100000000,
    timeoutCheckInterval(200000001) == 100000000,
    timeoutCheckInterval(799999999) == 100000000,
    timeoutCheckInterval(800000000) == 100000000,
    timeoutCheckInterval(800000008) == 100000001,
    timeoutCheckInterval(999999999) == 124999999,
    timeoutCheckInterval(1000000000) == 125000000,
    timeoutCheckInterval(1000000001) == 1000000000,
    timeoutCheckInterval(60000000000) == 1000000000,
  }

  run timeoutCheckIntervalBoundariesTest =
    init.expect(timeoutCheckIntervalInvariant)

  run bugDelayExceedsCapWithoutFailTest =
    init
      .then(delayPushFailStrategy)
      .then(delayPushFailStrategy)
      .then(bugDelayExceedsCapWithoutFail)
      .expect(not(delayFailRespectsCap) and not(invariant))
}
