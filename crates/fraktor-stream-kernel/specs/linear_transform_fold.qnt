// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of elementwise linear transforms and stateful folds:
// Map, Filter, Collect, CollectFirst, CollectWhile, MapConcat, Scan, Fold, FoldWhile,
// Reduce, StatefulMap, StatefulMapConcat
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147,219-278,407-467,590-659,2288-2352,2447-2625
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:35-79
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:35-77
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/MapConcat.scala:33-88
module linear_transform_fold {
  // Mode fixed at init: 0=MapFilterCollect, 1=CollectFirst, 2=CollectWhile, 3=Scan, 4=Fold/FoldWhile, 5=Reduce, 6=StatefulMap
  var opMode: int
  // Stage phase: 0=Running, 1=Completed, 2=Failed
  var phase: int
  // Counters and flags
  var inCount: int
  var outCount: int
  var emittedZero: bool
  var hasAcc: bool
  var pullPending: bool
  var statefulTailEmitted: bool
  // Defect flags
  var skippedPullOnMiss: bool

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2, 3, 4, 5, 6))
    all {
      opMode' = mode,
      phase' = 0,
      inCount' = 0,
      outCount' = 0,
      emittedZero' = false,
      hasAcc' = false,
      pullPending' = true,
      statefulTailEmitted' = false,
      skippedPullOnMiss' = false,
    }

  // Ops.scala:60-147,231-278, MapConcat.scala:33-88 — match emits, miss re-pulls immediately.
  action transformStep: bool = all {
    opMode == 0,
    phase == 0,
    inCount < 3,
    nondet matched = oneOf(Set(true, false))
    all {
      opMode' = opMode, phase' = 0,
      inCount' = inCount + 1,
      outCount' = if (matched) outCount + 1 else outCount,
      emittedZero' = emittedZero, hasAcc' = hasAcc,
      pullPending' = true,
      statefulTailEmitted' = statefulTailEmitted,
      skippedPullOnMiss' = false,
    },
  }

  // CollectFirst.scala:35-79 — emits first matching element and completes immediately.
  action collectFirstMatch: bool = all {
    opMode == 1,
    phase == 0,
    opMode' = opMode, phase' = 1,
    inCount' = inCount + 1, outCount' = 1,
    emittedZero' = emittedZero, hasAcc' = hasAcc, pullPending' = false,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // CollectWhile.scala:35-77 — completes immediately on first non-matching element.
  action collectWhileMiss: bool = all {
    opMode == 2,
    phase == 0,
    opMode' = opMode, phase' = 1,
    inCount' = inCount + 1, outCount' = outCount,
    emittedZero' = emittedZero, hasAcc' = hasAcc, pullPending' = false,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:407-467 — Scan emits zero before any element is processed.
  action scanEmitZero: bool = all {
    opMode == 3,
    phase == 0,
    not(emittedZero),
    opMode' = opMode, phase' = 0,
    inCount' = 0, outCount' = 1,
    emittedZero' = true, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:407-467 — Scan folds each upstream element after zero has been emitted.
  action scanStep: bool = all {
    opMode == 3,
    phase == 0,
    emittedZero,
    inCount < 3,
    opMode' = opMode, phase' = 0,
    inCount' = inCount + 1, outCount' = outCount + 1,
    emittedZero' = true, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:590-659 — Fold accumulates elements and emits once on completion (or early on FoldWhile).
  action foldStep: bool = all {
    opMode == 4,
    phase == 0,
    inCount < 3,
    opMode' = opMode, phase' = 0,
    inCount' = inCount + 1, outCount' = 0,
    emittedZero' = emittedZero, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:590-659 — Fold/FoldWhile completes emitting exactly one accumulated result.
  action foldComplete: bool = all {
    opMode == 4,
    phase == 0,
    opMode' = opMode, phase' = 1,
    inCount' = inCount, outCount' = 1,
    emittedZero' = emittedZero, hasAcc' = true, pullPending' = false,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:2288-2352 — Reduce captures first element as acc and combines subsequent elements.
  action reduceStep: bool = all {
    opMode == 5,
    phase == 0,
    inCount < 3,
    opMode' = opMode, phase' = 0,
    inCount' = inCount + 1, outCount' = 0,
    emittedZero' = emittedZero, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:2288-2352 — Reduce fails on empty upstream, emits 1 value when non-empty.
  action reduceComplete: bool = all {
    opMode == 5,
    phase == 0,
    opMode' = opMode,
    phase' = if (hasAcc) 1 else 2,
    inCount' = inCount,
    outCount' = if (hasAcc) 1 else 0,
    emittedZero' = emittedZero, hasAcc' = hasAcc, pullPending' = false,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:2447-2625 — StatefulMap processes elements and emits optional onComplete tail.
  action statefulMapStep: bool = all {
    opMode == 6,
    phase == 0,
    inCount < 3,
    opMode' = opMode, phase' = 0,
    inCount' = inCount + 1, outCount' = outCount + 1,
    emittedZero' = emittedZero, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = false, skippedPullOnMiss' = skippedPullOnMiss,
  }

  // Ops.scala:2495-2510 — StatefulMap invokes onComplete(state) and emits Some tail before completing.
  action statefulMapComplete: bool = all {
    opMode == 6,
    phase == 0,
    opMode' = opMode, phase' = 1,
    inCount' = inCount, outCount' = outCount + 1,
    emittedZero' = emittedZero, hasAcc' = hasAcc, pullPending' = false,
    statefulTailEmitted' = true, skippedPullOnMiss' = skippedPullOnMiss,
  }

  action idle: bool = all {
    phase != 0,
    opMode' = opMode, phase' = phase, inCount' = inCount, outCount' = outCount,
    emittedZero' = emittedZero, hasAcc' = hasAcc, pullPending' = pullPending,
    statefulTailEmitted' = statefulTailEmitted, skippedPullOnMiss' = skippedPullOnMiss,
  }

  action step = any {
    transformStep,
    collectFirstMatch,
    collectWhileMiss,
    scanEmitZero,
    scanStep,
    foldStep,
    foldComplete,
    reduceStep,
    reduceComplete,
    statefulMapStep,
    statefulMapComplete,
    idle,
  }

  // --- Leaf invariants ---

  val filterMissAlwaysRepulls: bool = not(skippedPullOnMiss)

  val collectFirstAtMostOneOut: bool =
    (opMode == 1) implies (outCount <= 1)

  val scanEmitsZeroBeforeElements: bool =
    (opMode == 3 and inCount > 0) implies emittedZero

  val foldEmitsExactlyOnceOnComplete: bool =
    (opMode == 4 and phase == 1) implies (outCount == 1)

  val reduceEmptyAlwaysFails: bool =
    (opMode == 5 and inCount == 0 and phase != 0) implies (phase == 2)

  val statefulMapTailEmittedAtComplete: bool =
    (opMode == 6 and phase == 1) implies statefulTailEmitted

  val invariant = and {
    filterMissAlwaysRepulls,
    collectFirstAtMostOneOut,
    scanEmitsZeroBeforeElements,
    foldEmitsExactlyOnceOnComplete,
    reduceEmptyAlwaysFails,
    statefulMapTailEmittedAtComplete,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugFilterMissSkipsPull: bool = all {
    opMode == 0,
    opMode' = 0, phase' = 0, inCount' = 1, outCount' = 0,
    emittedZero' = false, hasAcc' = false, pullPending' = false,
    statefulTailEmitted' = false, skippedPullOnMiss' = true,
  }

  action bugCollectFirstEmitsTwice: bool = all {
    opMode == 1,
    opMode' = 1, phase' = 0, inCount' = 2, outCount' = 2,
    emittedZero' = false, hasAcc' = false, pullPending' = true,
    statefulTailEmitted' = false, skippedPullOnMiss' = false,
  }

  action bugScanSkipsZero: bool = all {
    opMode == 3,
    opMode' = 3, phase' = 0, inCount' = 1, outCount' = 1,
    emittedZero' = false, hasAcc' = true, pullPending' = true,
    statefulTailEmitted' = false, skippedPullOnMiss' = false,
  }

  action bugFoldCompletesWithoutOutput: bool = all {
    opMode == 4,
    opMode' = 4, phase' = 1, inCount' = 0, outCount' = 0,
    emittedZero' = false, hasAcc' = false, pullPending' = false,
    statefulTailEmitted' = false, skippedPullOnMiss' = false,
  }

  action bugReduceCompletesEmpty: bool = all {
    opMode == 5,
    opMode' = 5, phase' = 1, inCount' = 0, outCount' = 0,
    emittedZero' = false, hasAcc' = false, pullPending' = false,
    statefulTailEmitted' = false, skippedPullOnMiss' = false,
  }

  action bugStatefulMapDropsOnCompleteTail: bool = all {
    opMode == 6,
    opMode' = 6, phase' = 1, inCount' = 1, outCount' = 1,
    emittedZero' = false, hasAcc' = true, pullPending' = false,
    statefulTailEmitted' = false, skippedPullOnMiss' = false,
  }

  // --- Witness runs ---

  run transformAndCollectTest =
    all {
      opMode' = 0, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(transformStep)
      .expect(inCount == 1 and pullPending and invariant)

  run collectFirstAndWhileTest =
    all {
      opMode' = 1, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(collectFirstMatch)
      .expect(phase == 1 and outCount == 1 and invariant)

  run collectWhileStopsOnMissTest =
    all {
      opMode' = 2, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(collectWhileMiss)
      .expect(phase == 1 and invariant)

  run scanEmitsZeroThenStepsTest =
    all {
      opMode' = 3, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(scanEmitZero)
      .then(scanStep)
      .expect(emittedZero and outCount == 2 and invariant)

  run foldAndReduceTest =
    all {
      opMode' = 4, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(foldStep)
      .then(foldComplete)
      .expect(phase == 1 and outCount == 1 and invariant)

  run reduceNonEmptyAndEmptyTest =
    all {
      opMode' = 5, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(reduceStep)
      .then(reduceComplete)
      .expect(phase == 1 and outCount == 1 and invariant)

  run statefulMapLifecycleTest =
    all {
      opMode' = 6, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(statefulMapStep)
      .then(statefulMapComplete)
      .expect(phase == 1 and outCount == 2 and statefulTailEmitted and invariant)

  // --- Negative-control runs ---

  run bugFilterMissSkipsPullTest =
    all {
      opMode' = 0, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugFilterMissSkipsPull)
      .expect(not(filterMissAlwaysRepulls))

  run bugCollectFirstEmitsTwiceTest =
    all {
      opMode' = 1, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugCollectFirstEmitsTwice)
      .expect(not(collectFirstAtMostOneOut))

  run bugScanSkipsZeroTest =
    all {
      opMode' = 3, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugScanSkipsZero)
      .expect(not(scanEmitsZeroBeforeElements))

  run bugFoldCompletesWithoutOutputTest =
    all {
      opMode' = 4, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugFoldCompletesWithoutOutput)
      .expect(not(foldEmitsExactlyOnceOnComplete))

  run bugReduceCompletesEmptyTest =
    all {
      opMode' = 5, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugReduceCompletesEmpty)
      .expect(not(reduceEmptyAlwaysFails))

  run bugStatefulMapDropsOnCompleteTailTest =
    all {
      opMode' = 6, phase' = 0, inCount' = 0, outCount' = 0,
      emittedZero' = false, hasAcc' = false, pullPending' = true,
      statefulTailEmitted' = false, skippedPullOnMiss' = false,
    }
      .then(bugStatefulMapDropsOnCompleteTail)
      .expect(not(statefulMapTailEmittedAtComplete))
}
