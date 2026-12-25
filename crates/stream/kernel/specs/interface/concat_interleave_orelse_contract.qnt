// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of sequential & switching fan-in stages:
// Concat (including v2.0.0 *Concat optimizations), Interleave, and OrElse
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:440-542,1364-1546
//   - stream/src/main/scala/org/apache/pekko/stream/impl/{Single,Repeat,Failed,Iterable}Concat.scala
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3414-3915
module concat_interleave_orelse {
  // opKind fixed at init: 0 = Concat, 1 = Interleave, 2 = OrElse
  var opKind: int
  var eagerClose: bool
  // Segment size for Interleave (1 or 2)
  var segSize: int
  var segCount: int

  // Active input index (0 or 1)
  var activeIdx: int
  var in0Closed: bool
  var in1Closed: bool

  // OrElse state
  var primaryPushed: bool
  var secondaryCancelled: bool

  // stageState: 0 = Running, 1 = Completed, 2 = Failed
  var stageState: int

  // Monitoring flags
  var concatPulledFuture: bool
  var orElseSwitchedOnError: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2))
    nondet ec = oneOf(Set(false, true))
    nondet ss = oneOf(Set(1, 2))
    all {
      opKind' = k,
      eagerClose' = ec,
      segSize' = ss,
      segCount' = 0,
      activeIdx' = 0,
      in0Closed' = false,
      in1Closed' = false,
      primaryPushed' = false,
      secondaryCancelled' = false,
      stageState' = 0,
      concatPulledFuture' = false,
      orElseSwitchedOnError' = false,
    }
  }

  // Graph.scala:1435-1437 — Concat pushes from active stream only.
  action concatPush: bool = all {
    opKind == 0,
    stageState == 0,
    (activeIdx == 0 and not(in0Closed)) or (activeIdx == 1 and not(in1Closed)),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = activeIdx,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = stageState,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:1439-1447 — Concat active input finishes; advances to next open input or completes.
  action concatActiveFinish: bool = all {
    opKind == 0,
    stageState == 0,
    (activeIdx == 0 and not(in0Closed)) or (activeIdx == 1 and not(in1Closed)),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = if (activeIdx == 0 and not(in1Closed)) 1 else activeIdx,
    in0Closed' = if (activeIdx == 0) true else in0Closed,
    in1Closed' = if (activeIdx == 1) true else in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = if ((activeIdx == 0 and in1Closed) or activeIdx == 1) 1 else 0,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:1432-1448 — Concat fails immediately when any upstream (including non-active) fails.
  action concatUpstreamFail: bool = all {
    opKind == 0,
    stageState == 0,
    not(in0Closed) or not(in1Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = activeIdx,
    in0Closed' = true,
    in1Closed' = true,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = 2,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:514-518 — Interleave pushes and switches when counter == segmentSize.
  action interleavePush: bool = all {
    opKind == 1,
    stageState == 0,
    (activeIdx == 0 and not(in0Closed)) or (activeIdx == 1 and not(in1Closed)),
    val nextCount = segCount + 1
    val switching = nextCount == segSize
    val nextIdx =
      if (not(switching)) activeIdx
      else if (activeIdx == 0 and not(in1Closed)) 1
      else if (activeIdx == 1 and not(in0Closed)) 0
      else activeIdx
    all {
      opKind' = opKind,
      eagerClose' = eagerClose,
      segSize' = segSize,
      segCount' = if (switching) 0 else nextCount,
      activeIdx' = nextIdx,
      in0Closed' = in0Closed,
      in1Closed' = in1Closed,
      primaryPushed' = primaryPushed,
      secondaryCancelled' = secondaryCancelled,
      stageState' = stageState,
      concatPulledFuture' = concatPulledFuture,
      orElseSwitchedOnError' = orElseSwitchedOnError,
    }
  }

  // Graph.scala:520-530 — Interleave active input finishes; switches or completes.
  action interleaveActiveFinish: bool = all {
    opKind == 1,
    stageState == 0,
    (activeIdx == 0 and not(in0Closed)) or (activeIdx == 1 and not(in1Closed)),
    val otherOpen = (activeIdx == 0 and not(in1Closed)) or (activeIdx == 1 and not(in0Closed))
    all {
      opKind' = opKind,
      eagerClose' = eagerClose,
      segSize' = segSize,
      segCount' = 0,
      activeIdx' = if (not(eagerClose) and otherOpen) (1 - activeIdx) else activeIdx,
      in0Closed' = if (activeIdx == 0) true else in0Closed,
      in1Closed' = if (activeIdx == 1) true else in1Closed,
      primaryPushed' = primaryPushed,
      secondaryCancelled' = secondaryCancelled,
      stageState' = if (eagerClose or not(otherOpen)) 1 else 0,
      concatPulledFuture' = concatPulledFuture,
      orElseSwitchedOnError' = orElseSwitchedOnError,
    }
  }

  // Graph.scala:511-531 — Interleave fails immediately when any upstream fails.
  action interleaveUpstreamFail: bool = all {
    opKind == 1,
    stageState == 0,
    not(in0Closed) or not(in1Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = activeIdx,
    in0Closed' = true,
    in1Closed' = true,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = 2,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:1511-1518 — OrElse primary pushes first element and cancels secondary.
  action orElsePrimaryPush: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 0,
    in0Closed' = in0Closed,
    in1Closed' = true,
    primaryPushed' = true,
    secondaryCancelled' = true,
    stageState' = stageState,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:1521-1528 — OrElse primary finishes; switches to secondary iff !primaryPushed && !in1Closed.
  action orElsePrimaryFinish: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 0,
    not(in0Closed),
    val canSwitch = not(primaryPushed) and not(in1Closed)
    all {
      opKind' = opKind,
      eagerClose' = eagerClose,
      segSize' = segSize,
      segCount' = segCount,
      activeIdx' = if (canSwitch) 1 else 0,
      in0Closed' = true,
      in1Closed' = in1Closed,
      primaryPushed' = primaryPushed,
      secondaryCancelled' = secondaryCancelled,
      stageState' = if (canSwitch) 0 else 1,
      concatPulledFuture' = concatPulledFuture,
      orElseSwitchedOnError' = orElseSwitchedOnError,
    }
  }

  // Graph.scala:1521-1528 — OrElse primary fails; fails stage without switching to secondary.
  action orElsePrimaryFail: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 0,
    in0Closed' = true,
    in1Closed' = true,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = true,
    stageState' = 2,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  // Graph.scala:1532-1538 — OrElse secondary pushes after primary finished empty.
  action orElseSecondaryPush: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 1,
    not(in1Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 1,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = stageState,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = activeIdx,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = stageState,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  action step: bool = any {
    concatPush,
    concatActiveFinish,
    concatUpstreamFail,
    interleavePush,
    interleaveActiveFinish,
    interleaveUpstreamFail,
    orElsePrimaryPush,
    orElsePrimaryFinish,
    orElsePrimaryFail,
    orElseSecondaryPush,
    idle,
  }

  // --- Invariants ---

  val concatNeverPullsFutureStream =
    not(concatPulledFuture) and ((opKind == 0 and activeIdx == 1 and stageState != 2) implies in0Closed)

  val interleaveCounterBoundedAndWraps =
    (opKind == 1) implies (segCount >= 0 and segCount < segSize)

  val orElseCancelsSecondaryOnFirstPrimaryPush =
    (opKind == 2 and primaryPushed) implies secondaryCancelled

  val orElsePrimaryFailNeverSwitches =
    not(orElseSwitchedOnError) and ((opKind == 2 and stageState == 2) implies activeIdx == 0)

  val invariant = and {
    concatNeverPullsFutureStream,
    interleaveCounterBoundedAndWraps,
    orElseCancelsSecondaryOnFirstPrimaryPush,
    orElsePrimaryFailNeverSwitches,
  }

  // --- Broken actions for negative-control verification ---

  action bugConcatPullsSecondEarly: bool = all {
    opKind == 0,
    stageState == 0,
    activeIdx == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 1,
    in0Closed' = false,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = 0,
    concatPulledFuture' = true,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  action bugInterleaveForgetsCounterReset: bool = all {
    opKind == 1,
    stageState == 0,
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segSize,
    activeIdx' = activeIdx,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = secondaryCancelled,
    stageState' = stageState,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  action bugOrElseKeepsSecondaryOpen: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 0,
    not(primaryPushed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 0,
    in0Closed' = in0Closed,
    in1Closed' = false,
    primaryPushed' = true,
    secondaryCancelled' = false,
    stageState' = 0,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = orElseSwitchedOnError,
  }

  action bugOrElseFallsBackOnError: bool = all {
    opKind == 2,
    stageState == 0,
    activeIdx == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerClose' = eagerClose,
    segSize' = segSize,
    segCount' = segCount,
    activeIdx' = 1,
    in0Closed' = true,
    in1Closed' = in1Closed,
    primaryPushed' = primaryPushed,
    secondaryCancelled' = false,
    stageState' = 0,
    concatPulledFuture' = concatPulledFuture,
    orElseSwitchedOnError' = true,
  }

  action mutantStep: bool = any { step, bugConcatPullsSecondEarly }

  action initOp(k: int, ec: bool, ss: int): bool = all {
    opKind' = k, eagerClose' = ec, segSize' = ss, segCount' = 0,
    activeIdx' = 0, in0Closed' = false, in1Closed' = false,
    primaryPushed' = false, secondaryCancelled' = false, stageState' = 0,
    concatPulledFuture' = false, orElseSwitchedOnError' = false,
  }

  // --- Positive witness runs ---

  run concatSequentialSwitchTest =
    initOp(0, false, 1)
      .then(concatPush)
      .then(concatActiveFinish)
      .then(concatPush)
      .then(concatActiveFinish)
      .expect(invariant and stageState == 1)

  run concatAndInterleaveUpstreamFailTest =
    initOp(0, false, 1)
      .then(concatUpstreamFail)
      .expect(invariant and stageState == 2)

  run interleaveSegmentSwitchAndFinishTest =
    initOp(1, false, 2)
      .then(interleavePush)
      .then(interleavePush)
      .then(interleaveActiveFinish)
      .expect(invariant and activeIdx == 0 and segCount == 0)

  run interleaveUpstreamFailTest =
    initOp(1, false, 2)
      .then(interleaveUpstreamFail)
      .expect(invariant and stageState == 2)

  run orElsePrimaryCancelsSecondaryTest =
    initOp(2, false, 1)
      .then(orElsePrimaryPush)
      .then(orElsePrimaryFinish)
      .expect(invariant and secondaryCancelled and stageState == 1)

  run orElseEmptyPrimarySwitchesToSecondaryTest =
    initOp(2, false, 1)
      .then(orElsePrimaryFinish)
      .then(orElseSecondaryPush)
      .then(idle)
      .expect(invariant and activeIdx == 1 and stageState == 0)

  run orElsePrimaryFailFailsStageTest =
    initOp(2, false, 1)
      .then(orElsePrimaryFail)
      .expect(invariant and stageState == 2)

  // --- Negative-control runs ---

  run bugConcatPullsSecondEarlyTest =
    initOp(0, false, 1)
      .then(bugConcatPullsSecondEarly)
      .expect(not(concatNeverPullsFutureStream) and not(invariant))

  run bugInterleaveForgetsCounterResetTest =
    initOp(1, false, 2)
      .then(bugInterleaveForgetsCounterReset)
      .expect(not(interleaveCounterBoundedAndWraps) and not(invariant))

  run bugOrElseKeepsSecondaryOpenTest =
    initOp(2, false, 1)
      .then(bugOrElseKeepsSecondaryOpen)
      .expect(not(orElseCancelsSecondaryOnFirstPrimaryPush) and not(invariant))

  run bugOrElseFallsBackOnErrorTest =
    initOp(2, false, 1)
      .then(bugOrElseFallsBackOnError)
      .expect(not(orElsePrimaryFailNeverSwitches) and not(invariant))
}
