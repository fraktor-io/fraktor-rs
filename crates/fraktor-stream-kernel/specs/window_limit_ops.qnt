// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of windowing, grouping, slicing, limiting,
// and intersperse operators (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:148-218,353-406,757-946
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GroupedAdjacentByWeighted.scala:35-191
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:34-78
//   - stream/src/main/scala/org/apache/pekko/stream/StreamLimitReachedException.scala:16
module window_limit_ops {
  // Mode: 0=GroupedWeighted, 1=GroupedAdjacent, 2=Sliding, 3=LimitWeighted, 4=Take, 5=Drop, 6=Intersperse
  var opMode: int
  // Stage phase: 0=Running, 1=Completed, 2=Failed
  var phase: int
  var paramN: int
  var paramStep: int
  var curWeight: int
  var bufLen: int
  var limitLeft: int
  var emittedCount: int
  var droppedCount: int
  // Sliding completion audit (state-based invariant without shadow defect flag)
  var preCompleteBufLen: int
  var flushedOnComplete: bool
  // Intersperse state: 0=BeforeStart, 1=AfterFirst, 2=Ended
  var intersperseState: int
  var intersperseInputCount: int

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2, 3, 4, 5, 6))
    nondet stepVal = oneOf(Set(1, 3))
    all {
      opMode' = mode, phase' = 0, paramN' = 2, paramStep' = stepVal,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2,
      emittedCount' = 0, droppedCount' = 0,
      preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }

  // Ops.scala:798-854 — GroupedWeighted accumulates weight and flushes at >= minWeight.
  action gwPush: bool = all {
    opMode == 0, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = if (curWeight + 1 >= paramN) 0 else curWeight + 1,
    bufLen' = if (curWeight + 1 >= paramN) 0 else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' = if (curWeight + 1 >= paramN) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // Ops.scala:835-845 — GroupedWeighted flushes non-empty tail on upstream completion.
  action gwComplete: bool = all {
    opMode == 0, phase == 0,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = if (bufLen > 0) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
    flushedOnComplete' = (bufLen > 0), intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // GroupedAdjacentByWeighted.scala:70-185 — same key within maxWeight accumulates, else flushes prior group.
  action gaPushSameOrOverflow: bool = all {
    opMode == 1, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = if (curWeight + 1 > paramN) 1 else curWeight + 1,
    bufLen' = if (curWeight + 1 > paramN) 1 else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' = if (curWeight + 1 > paramN) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // GroupedAdjacentByWeighted.scala:120-165 — key change flushes current group and starts new group.
  action gaPushNewKey: bool = all {
    opMode == 1, phase == 0, bufLen > 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 1, bufLen' = 1, limitLeft' = limitLeft,
    emittedCount' = emittedCount + 1, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
  }

  // GroupedAdjacentByWeighted.scala:168-187 — flushes remaining group on upstream completion.
  action gaComplete: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = if (bufLen > 0) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
    flushedOnComplete' = (bufLen > 0), intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // Ops.scala:906-923 — Sliding push with step <= n or step > n.
  action slidingPush: bool = all {
    opMode == 2, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight,
    bufLen' =
      if (bufLen + 1 < paramN) bufLen + 1
      else if (bufLen + 1 == paramN) paramN
      else if (paramStep <= paramN) (bufLen + 1) - paramStep
      else if (bufLen + 1 == paramStep) 0
      else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' =
      if (bufLen + 1 == paramN) emittedCount + 1
      else if (bufLen + 1 > paramN and paramStep <= paramN and (bufLen + 1) - paramStep == paramN) emittedCount + 1
      else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // Ops.scala:929-941 — Sliding flushes on upstream finish iff 0 < bufLen < n.
  action slidingComplete: bool = all {
    opMode == 2, phase == 0,
    val shouldFlush = (bufLen > 0 and bufLen < paramN)
    all {
      opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
      curWeight' = curWeight, bufLen' = 0, limitLeft' = limitLeft,
      emittedCount' = if (shouldFlush) emittedCount + 1 else emittedCount,
      droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
      flushedOnComplete' = shouldFlush, intersperseState' = intersperseState,
      intersperseInputCount' = intersperseInputCount,
    },
  }

  // Ops.scala:855-890 — LimitWeighted supports cost in {0, 1}; fails if left - cost < 0.
  action limitPush: bool = all {
    opMode == 3, phase == 0, emittedCount < 5,
    nondet cost = oneOf(Set(0, 1))
    all {
      opMode' = opMode,
      phase' = if (limitLeft - cost < 0) 2 else 0,
      paramN' = paramN, paramStep' = paramStep, curWeight' = curWeight, bufLen' = bufLen,
      limitLeft' = limitLeft - cost,
      emittedCount' = if (limitLeft - cost < 0) emittedCount else emittedCount + 1,
      droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
      flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
      intersperseInputCount' = intersperseInputCount,
    },
  }

  // Ops.scala:353-381 — Take emits up to paramN elements and completes immediately on the N-th.
  action takePush: bool = all {
    opMode == 4, phase == 0, limitLeft > 0,
    opMode' = opMode,
    phase' = if (limitLeft == 1) 1 else 0,
    paramN' = paramN, paramStep' = paramStep, curWeight' = curWeight, bufLen' = bufLen,
    limitLeft' = limitLeft - 1, emittedCount' = emittedCount + 1,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
  }

  // Ops.scala:382-406 — Drop skips first N elements, then passes through.
  action dropPush: bool = all {
    opMode == 5, phase == 0, emittedCount < 4, droppedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen,
    limitLeft' = if (limitLeft > 0) limitLeft - 1 else 0,
    emittedCount' = if (limitLeft > 0) emittedCount else emittedCount + 1,
    droppedCount' = if (limitLeft > 0) droppedCount + 1 else droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
  }

  // Ops.scala:767-785 — Intersperse emits start+elem on first element, inject+elem on subsequent.
  action interspersePush: bool = all {
    opMode == 6, phase == 0, intersperseInputCount < 3,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount + 2,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete,
    intersperseState' = 1,
    intersperseInputCount' = intersperseInputCount + 1,
  }

  // Ops.scala:767-795 — Intersperse emits start+end on empty stream, or end after elements.
  action intersperseComplete: bool = all {
    opMode == 6, phase == 0, intersperseState < 2,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = if (intersperseState == 0) emittedCount + 2 else emittedCount + 1,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = 2,
    intersperseInputCount' = intersperseInputCount,
  }

  action idle: bool = all {
    (phase != 0 or emittedCount >= 4 or droppedCount >= 4 or intersperseInputCount >= 3),
    opMode' = opMode, phase' = phase, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
  }

  action step = any {
    gwPush,
    gwComplete,
    gaPushSameOrOverflow,
    gaPushNewKey,
    gaComplete,
    slidingPush,
    slidingComplete,
    limitPush,
    takePush,
    dropPush,
    interspersePush,
    intersperseComplete,
    idle,
  }

  // --- Leaf invariants ---

  val configBoundsValid: bool = paramN > 0 and paramStep > 0

  val groupedWeightedEmitsOnThreshold: bool =
    (opMode == 0 and phase == 0) implies (curWeight < paramN)

  val groupedAdjacentRespectsMaxWeight: bool =
    (opMode == 1) implies (curWeight <= paramN)

  val slidingFlushOnlyWhenPartial: bool =
    (opMode == 2 and phase == 1) implies (flushedOnComplete == (preCompleteBufLen > 0 and preCompleteBufLen < paramN))

  val limitNegativeAlwaysFails: bool =
    (opMode == 3 and limitLeft < 0) implies (phase == 2)

  val takeNeverEmitsMoreThanN: bool =
    (opMode == 4) implies (emittedCount <= paramN)

  val intersperseExactCount: bool =
    (opMode == 6 and intersperseState == 2) implies (
      if (intersperseInputCount == 0) emittedCount == 2
      else emittedCount == 2 * intersperseInputCount + 1
    )

  val invariant = and {
    configBoundsValid,
    groupedWeightedEmitsOnThreshold,
    groupedAdjacentRespectsMaxWeight,
    slidingFlushOnlyWhenPartial,
    limitNegativeAlwaysFails,
    takeNeverEmitsMoreThanN,
    intersperseExactCount,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugAcceptZeroConfig: bool = all {
    opMode' = opMode, phase' = 0, paramN' = 0, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
  }

  action bugGroupedFailsToFlushAtThreshold: bool = all {
    opMode == 0,
    opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 2, bufLen' = 2, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0,
  }

  action bugGroupedAdjacentExceedsMax: bool = all {
    opMode == 1,
    opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 3, bufLen' = 3, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0,
  }

  action bugSlidingFlushesWhenStepGtN: bool = all {
    opMode == 2,
    opMode' = 2, phase' = 1, paramN' = 2, paramStep' = 3,
    curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = emittedCount + 1,
    droppedCount' = 0, preCompleteBufLen' = 2, flushedOnComplete' = true,
    intersperseState' = 0, intersperseInputCount' = 0,
  }

  action bugLimitAllowsExceedingMax: bool = all {
    opMode == 3,
    opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = -1, emittedCount' = 3,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0,
  }

  action bugTakeEmitsExtra: bool = all {
    opMode == 4,
    opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 3,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0,
  }

  action bugIntersperseDropsDelimiters: bool = all {
    opMode == 6,
    opMode' = 6, phase' = 1, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 2, intersperseInputCount' = 0,
  }

  // --- Witness runs ---

  run groupedWeightedAndAdjacentTest =
    all {
      opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(gwPush)
      .then(gwPush)
      .then(gwPush)
      .then(gwComplete)
      .expect(emittedCount == 2 and phase == 1 and invariant)

  run groupedAdjacentSplitTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushNewKey)
      .then(gaComplete)
      .expect(emittedCount == 2 and phase == 1 and invariant)

  run slidingStepGtNTest =
    all {
      opMode' = 2, phase' = 0, paramN' = 2, paramStep' = 3,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(slidingPush)
      .then(slidingPush)
      .then(slidingComplete)
      .expect(emittedCount == 1 and phase == 1 and not(flushedOnComplete) and invariant)

  run limitAndTakeTest =
    all {
      opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(limitPush)
      .then(limitPush)
      .then(limitPush)
      .expect(invariant)

  run takeCompletesOnNthTest =
    all {
      opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(takePush)
      .then(takePush)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run dropTest =
    all {
      opMode' = 5, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 1, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(dropPush)
      .then(dropPush)
      .expect(droppedCount == 1 and emittedCount == 1 and invariant)

  run intersperseStartInjectEndTest =
    all {
      opMode' = 6, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(interspersePush)
      .then(interspersePush)
      .then(intersperseComplete)
      .expect(phase == 1 and emittedCount == 5 and invariant)

  // --- Negative-control runs ---

  run bugAcceptZeroConfigTest =
    init.then(bugAcceptZeroConfig).expect(not(configBoundsValid))

  run bugGroupedFailsToFlushAtThresholdTest =
    all {
      opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugGroupedFailsToFlushAtThreshold)
      .expect(not(groupedWeightedEmitsOnThreshold))

  run bugGroupedAdjacentExceedsMaxTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugGroupedAdjacentExceedsMax)
      .expect(not(groupedAdjacentRespectsMaxWeight))

  run bugSlidingFlushesWhenStepGtNTest =
    all {
      opMode' = 2, phase' = 0, paramN' = 2, paramStep' = 3,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugSlidingFlushesWhenStepGtN)
      .expect(not(slidingFlushOnlyWhenPartial))

  run bugLimitAllowsExceedingMaxTest =
    all {
      opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 2,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugLimitAllowsExceedingMax)
      .expect(not(limitNegativeAlwaysFails))

  run bugTakeEmitsExtraTest =
    all {
      opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 2,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugTakeEmitsExtra)
      .expect(not(takeNeverEmitsMoreThanN))

  run bugIntersperseDropsDelimitersTest =
    all {
      opMode' = 6, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0,
    }
      .then(bugIntersperseDropsDelimiters)
      .expect(not(intersperseExactCount))
}
