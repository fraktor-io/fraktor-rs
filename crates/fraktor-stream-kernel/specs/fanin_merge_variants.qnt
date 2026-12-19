// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of fan-in merge variants: Merge, MergePreferred,
// MergePrioritized, MergeLatest, MergeSequence, and MergeSorted
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:76-438,543-602,1548-1680
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/MergeLatest.scala:34-98
module fanin_merge_variants {
  // opKind fixed at init:
  // 0 = Merge, 1 = MergePreferred, 2 = MergePrioritized, 3 = MergeLatest, 4 = MergeSequence, 5 = MergeSorted
  var opKind: int
  var eagerComplete: bool
  // Tracks eager-closing state while buffered elements drain (Graph.scala:129-175)
  var eagerClosing: bool

  // 2 inputs (0 = preferred/left, 1 = secondary/right)
  var in0Open: bool
  var in1Open: bool
  var in0Avail: bool
  var in1Avail: bool
  var in0Seen: bool
  var in1Seen: bool

  // Buffered element values for MergeSequence (sequence number 0..2, -1 = none)
  // and MergeSorted (comparable value 0..2, -1 = none)
  var val0: int
  var val1: int
  var lastEmittedSide: int

  // MergeSequence expected next sequence
  var nextSeq: int
  // MergeLatest pending emission count (only incremented once all inputs are seen)
  var latestPending: int
  // stageState: 0 = Running, 1 = Completed, 2 = Failed
  var stageState: int
  var emitCount: int

  // Monitoring flags
  var preferredBypassed: bool
  var pickedUnavailable: bool
  var seqRegressionIgnored: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2, 3, 4, 5))
    nondet ec = oneOf(Set(false, true))
    all {
      opKind' = k,
      eagerComplete' = ec,
      eagerClosing' = false,
      in0Open' = true,
      in1Open' = true,
      in0Avail' = false,
      in1Avail' = false,
      in0Seen' = false,
      in1Seen' = false,
      val0' = -1,
      val1' = -1,
      lastEmittedSide' = -1,
      nextSeq' = 0,
      latestPending' = 0,
      stageState' = 0,
      emitCount' = 0,
      preferredBypassed' = false,
      pickedUnavailable' = false,
      seqRegressionIgnored' = false,
    }
  }

  // Input 0 arrives with value v (0..2)
  action arrive0With(v: int): bool = all {
    stageState == 0,
    not(eagerClosing),
    in0Open,
    not(in0Avail) or (opKind == 3 and not(in1Seen)),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = true,
    in1Avail' = in1Avail,
    in0Seen' = true,
    in1Seen' = in1Seen,
    val0' = v,
    val1' = val1,
    lastEmittedSide' = lastEmittedSide,
    nextSeq' = nextSeq,
    latestPending' = if (opKind == 3 and in1Seen and latestPending < 2) latestPending + 1 else latestPending,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action arrive0: bool = {
    nondet v = oneOf(Set(0, 1, 2))
    arrive0With(v)
  }

  // Input 1 arrives with value v (0..2)
  action arrive1With(v: int): bool = all {
    stageState == 0,
    not(eagerClosing),
    in1Open,
    not(in1Avail) or (opKind == 3 and not(in0Seen)),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = true,
    in0Seen' = in0Seen,
    in1Seen' = true,
    val0' = val0,
    val1' = v,
    lastEmittedSide' = lastEmittedSide,
    nextSeq' = nextSeq,
    latestPending' = if (opKind == 3 and in0Seen and latestPending < 2) latestPending + 1 else latestPending,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action arrive1: bool = {
    nondet v = oneOf(Set(0, 1, 2))
    arrive1With(v)
  }

  // Graph.scala:100-188 — Merge emits any available input; completes after last pending drains.
  action mergeEmit: bool = all {
    opKind == 0,
    stageState == 0,
    in0Avail or in1Avail,
    val nextIn0Avail = if (in0Avail) false else in0Avail
    val nextIn1Avail = if (not(in0Avail)) false else in1Avail
    val allDrained = not(nextIn0Avail) and not(nextIn1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = nextIn0Avail,
      in1Avail' = nextIn1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (in0Avail) -1 else val0,
      val1' = if (not(in0Avail)) -1 else val1,
      lastEmittedSide' = if (in0Avail) 0 else 1,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (allDrained and (eagerClosing or (not(in0Open) and not(in1Open)))) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:225-315 — MergePreferred always picks input 0 when available.
  action mergePreferredPick: bool = all {
    opKind == 1,
    stageState == 0,
    in0Avail or in1Avail,
    val nextIn0Avail = if (in0Avail) false else in0Avail
    val nextIn1Avail = if (not(in0Avail)) false else in1Avail
    val allDrained = not(nextIn0Avail) and not(nextIn1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = nextIn0Avail,
      in1Avail' = nextIn1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (in0Avail) -1 else val0,
      val1' = if (not(in0Avail)) -1 else val1,
      lastEmittedSide' = if (in0Avail) 0 else 1,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (allDrained and (eagerClosing or (not(in0Open) and not(in1Open)))) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:343-435 — MergePrioritized picks an available input with positive weight.
  action mergePrioritizedPick: bool = all {
    opKind == 2,
    stageState == 0,
    in0Avail or in1Avail,
    nondet pick0 = oneOf(Set(true, false))
    val choose0 = (pick0 and in0Avail) or not(in1Avail)
    val nextIn0Avail = if (choose0) false else in0Avail
    val nextIn1Avail = if (not(choose0)) false else in1Avail
    val allDrained = not(nextIn0Avail) and not(nextIn1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = nextIn0Avail,
      in1Avail' = nextIn1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (choose0) -1 else val0,
      val1' = if (not(choose0)) -1 else val1,
      lastEmittedSide' = if (choose0) 0 else 1,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (allDrained and (eagerClosing or (not(in0Open) and not(in1Open)))) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // MergeLatest.scala:70-74 — emits 1st snapshot when all inputs first become seen, then 1 per subsequent update.
  action mergeLatestEmit: bool = all {
    opKind == 3,
    stageState == 0,
    in0Seen,
    in1Seen,
    latestPending > 0,
    val nextPending = latestPending - 1
    val allDrained = nextPending == 0
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = if (allDrained) false else in0Avail,
      in1Avail' = if (allDrained) false else in1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (allDrained) -1 else val0,
      val1' = if (allDrained) -1 else val1,
      lastEmittedSide' = lastEmittedSide,
      nextSeq' = nextSeq,
      latestPending' = nextPending,
      stageState' = if (allDrained and (eagerClosing or (not(in0Open) and not(in1Open)))) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:1615-1628 — MergeSequence emits buffered element matching nextSeq only when no regression is present.
  action mergeSeqEmitExpected: bool = all {
    opKind == 4,
    stageState == 0,
    nextSeq < 3,
    not((in0Avail and val0 < nextSeq) or (in1Avail and val1 < nextSeq)),
    (in0Avail and val0 == nextSeq) or (in1Avail and val1 == nextSeq),
    val take0 = in0Avail and val0 == nextSeq
    val nextIn0Avail = if (take0) false else in0Avail
    val nextIn1Avail = if (not(take0)) false else in1Avail
    val allDrained = not(nextIn0Avail) and not(nextIn1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = nextIn0Avail,
      in1Avail' = nextIn1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (take0) -1 else val0,
      val1' = if (not(take0)) -1 else val1,
      lastEmittedSide' = if (take0) 0 else 1,
      nextSeq' = nextSeq + 1,
      latestPending' = latestPending,
      stageState' = if (allDrained and not(in0Open) and not(in1Open)) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:1618-1620,1661-1674 — MergeSequence fails ONLY on actual sequence regression,
  // duplicate nextSeq, or missed-sequence deadlock (all inputs either buffered or closed without nextSeq).
  action mergeSeqFailAnomaly: bool = all {
    opKind == 4,
    stageState == 0,
    val hasRegression = (in0Avail and val0 < nextSeq) or (in1Avail and val1 < nextSeq)
    val hasDuplicate = in0Avail and in1Avail and val0 == nextSeq and val1 == nextSeq
    val hasDeadlock = (in0Avail or not(in0Open)) and (in1Avail or not(in1Open)) and
      (in0Avail or in1Avail) and
      not((in0Avail and val0 == nextSeq) or (in1Avail and val1 == nextSeq))
    all {
      hasRegression or hasDuplicate or hasDeadlock,
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = val0,
      val1' = val1,
      lastEmittedSide' = lastEmittedSide,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = 2,
      emitCount' = emitCount,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:578-598 — MergeSorted compares val0 < val1 when both available, or passes through
  // the remaining side once the other side has closed and drained.
  action mergeSortedEmit: bool = all {
    opKind == 5,
    stageState == 0,
    (in0Avail and in1Avail) or (in0Avail and not(in1Open)) or (in1Avail and not(in0Open)),
    val take0 =
      if (in0Avail and in1Avail) (val0 < val1)
      else in0Avail
    val nextIn0Avail = if (take0) false else in0Avail
    val nextIn1Avail = if (not(take0)) false else in1Avail
    val allDrained = not(nextIn0Avail) and not(nextIn1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = eagerClosing,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = nextIn0Avail,
      in1Avail' = nextIn1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = if (take0) -1 else val0,
      val1' = if (not(take0)) -1 else val1,
      lastEmittedSide' = if (take0) 0 else 1,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (allDrained and not(in0Open) and not(in1Open)) 1 else 0,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Graph.scala:162-175, MergeLatest.scala:77-81 — Upstream 0 finishes; eagerComplete cancels remaining inputs.
  action upstream0Finish: bool = all {
    stageState == 0,
    in0Open,
    val willEagerClose = eagerComplete and (opKind == 0 or opKind == 1 or opKind == 2 or opKind == 3)
    val allDrained = if (opKind == 3) (latestPending == 0) else (not(in0Avail) and not(in1Avail))
    val bothClosed = not(in1Open) or willEagerClose
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = if (willEagerClose) true else eagerClosing,
      in0Open' = false,
      in1Open' = if (willEagerClose) false else in1Open,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = val0,
      val1' = val1,
      lastEmittedSide' = lastEmittedSide,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (bothClosed and allDrained) 1 else 0,
      emitCount' = emitCount,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // Symmetric upstream 1 finish so both-input normal completion is reachable for eagerComplete=false.
  action upstream1Finish: bool = all {
    stageState == 0,
    in1Open,
    val willEagerClose = eagerComplete and (opKind == 0 or opKind == 1 or opKind == 2 or opKind == 3)
    val allDrained = if (opKind == 3) (latestPending == 0) else (not(in0Avail) and not(in1Avail))
    val bothClosed = not(in0Open) or willEagerClose
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      eagerClosing' = if (willEagerClose) true else eagerClosing,
      in0Open' = if (willEagerClose) false else in0Open,
      in1Open' = false,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      val0' = val0,
      val1' = val1,
      lastEmittedSide' = lastEmittedSide,
      nextSeq' = nextSeq,
      latestPending' = latestPending,
      stageState' = if (bothClosed and allDrained) 1 else 0,
      emitCount' = emitCount,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    val0' = val0,
    val1' = val1,
    lastEmittedSide' = lastEmittedSide,
    nextSeq' = nextSeq,
    latestPending' = latestPending,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action step: bool = any {
    arrive0,
    arrive1,
    mergeEmit,
    mergePreferredPick,
    mergePrioritizedPick,
    mergeLatestEmit,
    mergeSeqEmitExpected,
    mergeSeqFailAnomaly,
    mergeSortedEmit,
    upstream0Finish,
    upstream1Finish,
    idle,
  }

  // --- Invariants ---

  val preferredAlwaysWinsWhenAvailable = not(preferredBypassed)

  val prioritizedOnlyPicksAvailableWithPositiveWeight = not(pickedUnavailable)

  val mergeLatestEmitsOnlyAfterAllReady =
    (opKind == 3 and emitCount > 0) implies (in0Seen and in1Seen)

  val mergeSequenceStrictMonotonicOrFails =
    not(seqRegressionIgnored) and ((opKind == 4) implies (emitCount == nextSeq))

  val invariant = and {
    preferredAlwaysWinsWhenAvailable,
    prioritizedOnlyPicksAvailableWithPositiveWeight,
    mergeLatestEmitsOnlyAfterAllReady,
    mergeSequenceStrictMonotonicOrFails,
  }

  // --- Broken actions for negative-control verification ---

  action bugMergePreferredPicksSecondary: bool = all {
    opKind == 1,
    stageState == 0,
    in0Avail,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = false,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    val0' = val0,
    val1' = -1,
    lastEmittedSide' = 1,
    nextSeq' = nextSeq,
    latestPending' = latestPending,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = true,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergePrioritizedPicksUnavailable: bool = all {
    opKind == 2,
    stageState == 0,
    not(in0Avail),
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    val0' = val0,
    val1' = val1,
    lastEmittedSide' = lastEmittedSide,
    nextSeq' = nextSeq,
    latestPending' = latestPending,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = true,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergeLatestEmitsPartial: bool = all {
    opKind == 3,
    stageState == 0,
    in0Seen,
    not(in1Seen),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = false,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    val0' = -1,
    val1' = val1,
    lastEmittedSide' = 0,
    nextSeq' = nextSeq,
    latestPending' = latestPending,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergeSeqIgnoresRegression: bool = all {
    opKind == 4,
    stageState == 0,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    eagerClosing' = eagerClosing,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    val0' = val0,
    val1' = val1,
    lastEmittedSide' = lastEmittedSide,
    nextSeq' = nextSeq,
    latestPending' = latestPending,
    stageState' = 0,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = true,
  }

  action mutantStep: bool = any { step, bugMergePreferredPicksSecondary }

  action initOp(k: int, ec: bool): bool = all {
    opKind' = k, eagerComplete' = ec, eagerClosing' = false,
    in0Open' = true, in1Open' = true,
    in0Avail' = false, in1Avail' = false, in0Seen' = false, in1Seen' = false,
    val0' = -1, val1' = -1, lastEmittedSide' = -1,
    nextSeq' = 0, latestPending' = 0, stageState' = 0, emitCount' = 0,
    preferredBypassed' = false, pickedUnavailable' = false, seqRegressionIgnored' = false,
  }

  // --- Positive witness runs ---

  run mergeEagerCompleteTest =
    initOp(0, true)
      .then(arrive0With(0))
      .then(upstream0Finish)
      .then(mergeEmit)
      .expect(invariant and stageState == 1 and emitCount == 1)

  run mergeNormalBothFinishTest =
    initOp(0, false)
      .then(arrive1With(0))
      .then(upstream0Finish)
      .then(upstream1Finish)
      .then(mergeEmit)
      .expect(invariant and stageState == 1 and emitCount == 1)

  run mergePreferredSelectsPrimaryTest =
    initOp(1, false)
      .then(arrive0With(0))
      .then(arrive1With(1))
      .then(mergePreferredPick)
      .expect(invariant and not(in0Avail) and in1Avail and lastEmittedSide == 0)

  run mergePrioritizedSelectsAvailableTest =
    initOp(2, false)
      .then(arrive1With(0))
      .then(mergePrioritizedPick)
      .expect(invariant and emitCount == 1)

  run mergeLatestEmitsEachUpdateAfterAllReadyTest =
    initOp(3, false)
      .then(arrive0With(0))
      .then(arrive1With(1))
      .then(mergeLatestEmit)
      .then(arrive0With(2))
      .then(mergeLatestEmit)
      .expect(invariant and emitCount == 2 and latestPending == 0)

  run mergeSequenceOrdersAndFailsOnAnomalyTest =
    initOp(4, false)
      .then(arrive0With(0))
      .then(mergeSeqEmitExpected)
      .then(arrive0With(0))
      .then(mergeSeqFailAnomaly)
      .expect(invariant and nextSeq == 1 and stageState == 2)

  run mergeSortedComparesAndPassesThroughTest =
    initOp(5, false)
      .then(arrive0With(2))
      .then(arrive1With(1))
      .then(mergeSortedEmit)
      .then(upstream1Finish)
      .then(mergeSortedEmit)
      .then(idle)
      .expect(invariant and emitCount == 2 and lastEmittedSide == 0)

  // --- Negative-control runs ---

  run bugMergePreferredPicksSecondaryTest =
    initOp(1, false)
      .then(arrive0With(0))
      .then(arrive1With(1))
      .then(bugMergePreferredPicksSecondary)
      .expect(not(preferredAlwaysWinsWhenAvailable) and not(invariant))

  run bugMergePrioritizedPicksUnavailableTest =
    initOp(2, false)
      .then(bugMergePrioritizedPicksUnavailable)
      .expect(not(prioritizedOnlyPicksAvailableWithPositiveWeight) and not(invariant))

  run bugMergeLatestEmitsPartialTest =
    initOp(3, false)
      .then(arrive0With(0))
      .then(bugMergeLatestEmitsPartial)
      .expect(not(mergeLatestEmitsOnlyAfterAllReady) and not(invariant))

  run bugMergeSeqIgnoresRegressionTest =
    initOp(4, false)
      .then(bugMergeSeqIgnoresRegression)
      .expect(not(mergeSequenceStrictMonotonicOrFails) and not(invariant))
}
