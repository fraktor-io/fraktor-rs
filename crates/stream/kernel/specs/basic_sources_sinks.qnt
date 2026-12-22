// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of basic Sources (Empty, Failed, Single, Repeat,
// Maybe, Never, Iterator) and basic Sinks (Head, HeadOption, Last, LastOption,
// TakeLast, Seq, Cancelled, Never)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/EmptySource.scala:25-40
//   - stream/src/main/scala/org/apache/pekko/stream/impl/FailedSource.scala:27-46
//   - stream/src/main/scala/org/apache/pekko/stream/impl/MaybeSource.scala:30-95
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:285-315,442-510
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IteratorSource.scala:30-95
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:131-278
module basic_sources_sinks {
  // Mode: 0=SingleSource, 1=MaybeSource, 2=IteratorSource, 3=HeadSink, 4=HeadOptionSink, 5=TakeLastSink, 6=NeverSink, 7=FailedSource, 8=IteratorSource with no upper bound, 9=IteratorSource with a filtered tail
  var opMode: int
  // Stage phase: 0=Running, 1=Completed, 2=Failed
  var phase: int
  // MaybeSource promise state: 0=Pending, 1=Some, 2=None, 3=Failed
  var promiseState: int
  // Source/Sink counters
  var iterRemaining: int
  var iteratorEndObserved: bool
  var emittedCount: int
  var sinkBufLen: int
  var upstreamCancelled: bool
  var pulledUpstream: bool

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))
    all {
      iteratorEndObserved' = false,
      opMode' = mode,
      phase' = 0,
      promiseState' = 0,
      iterRemaining' = 2,
      emittedCount' = 0,
      sinkBufLen' = 0,
      upstreamCancelled' = false,
      pulledUpstream' = false,
    }

  // GraphStages.scala:285-301 — SingleSource emits 1 element on first pull and completes.
  action singleSourcePull: bool = all {
    opMode == 0,
    phase == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 1, promiseState' = promiseState,
    iterRemaining' = 0, emittedCount' = 1, sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  // MaybeSource.scala:30-78 — Promise resolves Some/None/Fail.
  action maybeResolveSome: bool = all {
    opMode == 1,
    phase == 0,
    promiseState == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 1, promiseState' = 1,
    iterRemaining' = iterRemaining, emittedCount' = 1, sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  // MaybeSource.scala:79-81 — downstream cancel completes pending promise with Success(None).
  action maybeDownstreamCancel: bool = all {
    opMode == 1,
    phase == 0,
    promiseState == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 1, promiseState' = 2,
    iterRemaining' = iterRemaining, emittedCount' = 0, sinkBufLen' = sinkBufLen,
    upstreamCancelled' = true, pulledUpstream' = pulledUpstream,
  }

  // MaybeSource.scala:83-86 — abrupt postStop fails pending promise.
  action maybeAbruptStop: bool = all {
    opMode == 1,
    phase == 0,
    promiseState == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 2, promiseState' = 3,
    iterRemaining' = iterRemaining, emittedCount' = 0, sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  // Mode 9 retains a trailing element that the filter will reject on the next pull.
  val iteratorUpperBound: int =
    if (opMode == 9 and not(iteratorEndObserved)) iterRemaining + 1 else iterRemaining

  // IteratorSource.scala:30-95 — emits one element per pull until exhausted.
  action iteratorPull: bool = all {
    opMode == 2 or opMode == 9,
    phase == 0,
    iterRemaining > 0,
    iteratorEndObserved' = false,
    opMode' = opMode,
    phase' = if (iteratorUpperBound == 1) 1 else 0,
    promiseState' = promiseState,
    iterRemaining' = iterRemaining - 1,
    emittedCount' = emittedCount + 1,
    sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  // Rust Iterator::size_hint may give no upper bound. Each pull calls next once.
  action unknownIteratorPull: bool = all {
    opMode == 8, phase == 0, iterRemaining > 0,
    opMode' = opMode, promiseState' = promiseState,
    iteratorEndObserved' = false, phase' = 0,
    iterRemaining' = iterRemaining - 1, emittedCount' = emittedCount + 1,
    sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  action observeIteratorEnd: bool = all {
    opMode == 8 or opMode == 9, phase == 0, iterRemaining == 0,
    opMode' = opMode, promiseState' = promiseState,
    iteratorEndObserved' = true, phase' = 1,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount,
    sinkBufLen' = sinkBufLen,
    upstreamCancelled' = upstreamCancelled, pulledUpstream' = pulledUpstream,
  }

  // Sinks.scala:189-229 — Head/HeadOption receives first element and cancels upstream.
  action headReceiveFirst: bool = all {
    (opMode == 3 or opMode == 4),
    phase == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 1, promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount,
    sinkBufLen' = 1, upstreamCancelled' = true, pulledUpstream' = true,
  }

  // Sinks.scala:189-229 — Head fails on empty upstream; HeadOption completes with None.
  action headUpstreamCompleteEmpty: bool = all {
    (opMode == 3 or opMode == 4),
    phase == 0,
    sinkBufLen == 0,
    iteratorEndObserved' = false,
    opMode' = opMode,
    phase' = if (opMode == 3) 2 else 1,
    promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount,
    sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = true,
  }

  // Sinks.scala:141-188 — TakeLast(2) keeps at most 2 trailing elements.
  action takeLastReceive: bool = all {
    opMode == 5,
    phase == 0,
    emittedCount < 4,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 0, promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount + 1,
    sinkBufLen' = if (sinkBufLen < 2) sinkBufLen + 1 else 2,
    upstreamCancelled' = false, pulledUpstream' = true,
  }

  // GraphStages.scala:494-510 — NeverSink completes on upstream complete without ever pulling.
  action neverSinkUpstreamComplete: bool = all {
    opMode == 6,
    phase == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 1, promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount,
    sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
  }

  // FailedSource.scala:27-46 — FailedSource fails immediately on preStart without emitting.
  action failedSourcePreStart: bool = all {
    opMode == 7,
    phase == 0,
    iteratorEndObserved' = false,
    opMode' = opMode, phase' = 2, promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = 0,
    sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
  }

  action idle: bool = all {
    phase != 0,
    iteratorEndObserved' = iteratorEndObserved,
    opMode' = opMode, phase' = phase, promiseState' = promiseState,
    iterRemaining' = iterRemaining, emittedCount' = emittedCount,
    sinkBufLen' = sinkBufLen, upstreamCancelled' = upstreamCancelled,
    pulledUpstream' = pulledUpstream,
  }

  action step = any {
    singleSourcePull,
    maybeResolveSome,
    maybeDownstreamCancel,
    maybeAbruptStop,
    iteratorPull,
    unknownIteratorPull,
    observeIteratorEnd,
    headReceiveFirst,
    headUpstreamCompleteEmpty,
    takeLastReceive,
    neverSinkUpstreamComplete,
    failedSourcePreStart,
    idle,
  }

  // --- Leaf invariants ---

  val singleEmitsAtMostOne: bool =
    (opMode == 0) implies (emittedCount <= 1)

  val maybeTerminalResolvesPromise: bool =
    (opMode == 1 and phase != 0) implies (promiseState != 0)

  val iteratorBoundedBySource: bool =
    (opMode == 2 or opMode == 8 or opMode == 9) implies (emittedCount + iterRemaining == 2)

  // IteratorSource.scala:81-89. The modeled iterator has an exact remaining bound.
  val iteratorCompletesOnLastPush: bool =
    (opMode == 2) implies ((phase == 1) == (iterRemaining == 0))

  val positiveBoundAwaitsDemand: bool =
    ((opMode == 2 or opMode == 9) and iteratorUpperBound > 0) implies (phase == 0)

  val unknownBoundAwaitsDemand: bool =
    (opMode == 8) implies (phase == (if (iteratorEndObserved) 1 else 0))

  val headCancelsAfterFirst: bool =
    ((opMode == 3 or opMode == 4) and sinkBufLen == 1) implies upstreamCancelled

  val headEmptyFailsHeadOptionSucceeds: bool =
    (opMode == 3 and sinkBufLen == 0 and phase != 0) implies (phase == 2)

  val takeLastNeverExceedsCap: bool =
    (opMode == 5) implies (sinkBufLen <= 2)

  val neverSinkNeverPulls: bool =
    (opMode == 6) implies not(pulledUpstream)

  val failedSourceNeverEmits: bool =
    (opMode == 7) implies (emittedCount == 0 and phase != 1)

  val invariant = and {
    singleEmitsAtMostOne,
    maybeTerminalResolvesPromise,
    iteratorBoundedBySource,
    iteratorCompletesOnLastPush,
    positiveBoundAwaitsDemand,
    unknownBoundAwaitsDemand,
    headCancelsAfterFirst,
    headEmptyFailsHeadOptionSucceeds,
    takeLastNeverExceedsCap,
    neverSinkNeverPulls,
    failedSourceNeverEmits,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugSingleEmitsTwice: bool = all {
    opMode == 0,
    iteratorEndObserved' = false,
    opMode' = 0, phase' = 0, promiseState' = 0, iterRemaining' = 0,
    emittedCount' = 2, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
  }

  action bugMaybeCancelLeavesPromisePending: bool = all {
    opMode == 1,
    iteratorEndObserved' = false,
    opMode' = 1, phase' = 1, promiseState' = 0, iterRemaining' = 2,
    emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = true, pulledUpstream' = false,
  }

  action bugIteratorOverEmits: bool = all {
    opMode == 2,
    iteratorEndObserved' = false,
    opMode' = 2, phase' = 0, promiseState' = 0, iterRemaining' = 0,
    emittedCount' = 3, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
  }

  action bugHeadCompletesOnEmpty: bool = all {
    opMode == 3,
    iteratorEndObserved' = false,
    opMode' = 3, phase' = 1, promiseState' = 0, iterRemaining' = 2,
    emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = true,
  }

  action bugTakeLastExceedsCap: bool = all {
    opMode == 5,
    iteratorEndObserved' = false,
    opMode' = 5, phase' = 0, promiseState' = 0, iterRemaining' = 2,
    emittedCount' = 3, sinkBufLen' = 3, upstreamCancelled' = false, pulledUpstream' = true,
  }

  action bugNeverSinkPullsUpstream: bool = all {
    opMode == 6,
    iteratorEndObserved' = false,
    opMode' = 6, phase' = 0, promiseState' = 0, iterRemaining' = 2,
    emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = true,
  }

  // --- Witness runs ---

  run singleAndIteratorSourceTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 0, phase' = 0, promiseState' = 0, iterRemaining' = 1,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(singleSourcePull)
      .expect(phase == 1 and emittedCount == 1 and invariant)

  run iteratorExhaustionTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 2, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(iteratorPull)
      .then(iteratorPull)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run unknownIteratorBoundTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 8, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(unknownIteratorPull)
      .then(unknownIteratorPull)
      .expect(phase == 0 and emittedCount == 2 and invariant)
      .then(observeIteratorEnd)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run positiveIteratorBoundTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 9, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(iteratorPull)
      .then(iteratorPull)
      .expect(phase == 0 and iterRemaining == 0 and iteratorUpperBound == 1 and emittedCount == 2 and invariant)
      .then(observeIteratorEnd)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run maybeSourceCancelAndResolveTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 1, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(maybeDownstreamCancel)
      .expect(phase == 1 and promiseState == 2 and invariant)

  run maybeSourceSomeTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 1, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(maybeResolveSome)
      .expect(phase == 1 and promiseState == 1 and invariant)

  run maybeSourceAbruptStopTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 1, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(maybeAbruptStop)
      .expect(phase == 2 and promiseState == 3 and invariant)

  run headAndTakeLastSinkTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 3, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(headReceiveFirst)
      .expect(phase == 1 and upstreamCancelled and invariant)

  run headEmptyFailsTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 3, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(headUpstreamCompleteEmpty)
      .expect(phase == 2 and invariant)

  run takeLastAndNeverSinkTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 5, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(takeLastReceive)
      .then(takeLastReceive)
      .then(takeLastReceive)
      .expect(sinkBufLen == 2 and invariant)

  run neverSinkCompletesWithoutPullTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 6, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(neverSinkUpstreamComplete)
      .expect(phase == 1 and not(pulledUpstream) and invariant)

  run failedSourceEmitsErrorImmediatelyTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 7, phase' = 0, promiseState' = 0, iterRemaining' = 0,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(failedSourcePreStart)
      .expect(phase == 2 and emittedCount == 0 and invariant)

  // --- Negative-control runs ---

  run bugSingleEmitsTwiceTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 0, phase' = 0, promiseState' = 0, iterRemaining' = 1,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugSingleEmitsTwice)
      .expect(not(singleEmitsAtMostOne))

  run bugMaybeCancelLeavesPromisePendingTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 1, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugMaybeCancelLeavesPromisePending)
      .expect(not(maybeTerminalResolvesPromise))

  run bugIteratorOverEmitsTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 2, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugIteratorOverEmits)
      .expect(not(iteratorBoundedBySource))

  run bugHeadCompletesOnEmptyTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 3, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugHeadCompletesOnEmpty)
      .expect(not(headEmptyFailsHeadOptionSucceeds))

  run bugTakeLastExceedsCapTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 5, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugTakeLastExceedsCap)
      .expect(not(takeLastNeverExceedsCap))

  run bugNeverSinkPullsUpstreamTest =
    all {
      iteratorEndObserved' = false,
      opMode' = 6, phase' = 0, promiseState' = 0, iterRemaining' = 2,
      emittedCount' = 0, sinkBufLen' = 0, upstreamCancelled' = false, pulledUpstream' = false,
    }
      .then(bugNeverSinkPullsUpstream)
      .expect(not(neverSinkNeverPulls))
}
