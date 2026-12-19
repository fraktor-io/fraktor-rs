// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of PrefixAndTail and FlatMapPrefix:
// prefix countdown (n < 0 clamp vs require n >= 0), tail substream handoff & keepGoing,
// NestedMaterializationCancellationPolicy (defer early downstream cancel applied only to
// nested output while nested input can still consume), empty-input FlatMapPrefix keeping
// nested output alive, distinct onUpstreamFailure (NeverMaterialized) vs postStop
// (AbruptStageTermination), real matCount re-entry guard, and Rust 3-perspective abnormal transitions
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:269-380
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:28-203
module substream_prefix_tail {
  pure val PREFIX_N = 2

  // Pure domain decisions:
  // StreamOfStreams.scala:282 — PrefixAndTail clamps negative n to 0
  pure def clampPrefixAndTailCount(n: int): int =
    if (n < 0) 0 else n

  // FlatMapPrefix.scala:31 — FlatMapPrefix requires n >= 0
  pure def isValidFlatMapPrefixCount(n: int): bool = n >= 0

  // FlatMapPrefix.scala:117-128 — early downstream cancel policy:
  // returns 1 = DeferUntilMaterialized, 2 = FailNeverMaterializedAndCancel
  pure def earlyCancelDecision(propagateToNested: bool): int =
    if (propagateToNested) 1 else 2

  // Mode: 0 = PrefixAndTail, 1 = FlatMapPrefix (propagate=true), 2 = FlatMapPrefix (propagate=false)
  var opMode: int
  var prefixLeft: int
  var prefixComplete: bool
  // Real materialization count (replaces dummy re-entry flag)
  var matCount: int
  var tailOpen: bool
  var tailSubscribed: bool
  var keepGoing: bool
  var timerActive: bool

  // FlatMapPrefix independent nested input/output lifecycle (FlatMapPrefix.scala:158-185)
  var nestedInputOpen: bool
  var nestedOutputOpen: bool
  // Perspective 1: deferred early downstream cancellation held until materializeFlow()
  var deferredDownstreamCancel: bool
  // FlatMapPrefix materialized value promise:
  // 0 = Pending, 1 = Completed, 2 = NeverMaterializedException, 3 = AbruptStageTerminationException
  var matPromiseState: int

  var upstreamClosed: bool
  var stageCompleted: bool
  var stageFailed: bool

  action init: bool = all {
    opMode' = 0,
    prefixLeft' = PREFIX_N,
    prefixComplete' = false,
    matCount' = 0,
    tailOpen' = false,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    nestedInputOpen' = false,
    nestedOutputOpen' = false,
    deferredDownstreamCancel' = false,
    matPromiseState' = 0,
    upstreamClosed' = false,
    stageCompleted' = false,
    stageFailed' = false,
  }

  // Select FlatMapPrefix with propagateToNestedMaterialization = true
  action selectFlatMapPrefixPropagate: bool = all {
    opMode == 0,
    prefixLeft == PREFIX_N,
    not(prefixComplete),
    not(stageCompleted),
    not(stageFailed),
    opMode' = 1,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  // Select FlatMapPrefix with propagateToNestedMaterialization = false
  action selectFlatMapPrefixNoPropagate: bool = all {
    opMode == 0,
    prefixLeft == PREFIX_N,
    not(prefixComplete),
    not(stageCompleted),
    not(stageFailed),
    opMode' = 2,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  // StreamOfStreams.scala:330-341 & FlatMapPrefix.scala:65-78, 182-185 — accumulate prefix element;
  // when prefixLeft reaches 0:
  // - PrefixAndTail opens tailSource (keepGoing + SubscriptionTimer)
  // - FlatMapPrefix materializes nested flow (matCount += 1), applies deferredDownstreamCancel ONLY to
  //   nested output (nestedOutputOpen = not(deferredDownstreamCancel)), while nestedInputOpen stays true!
  action pushPrefixElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(prefixComplete),
    prefixLeft > 0,
    val nextLeft = prefixLeft - 1
    val reachedZero = (nextLeft == 0)
    val isFlatMap = (opMode == 1 or opMode == 2)
    val applyDeferred = reachedZero and isFlatMap and deferredDownstreamCancel
    all {
      opMode' = opMode,
      prefixLeft' = nextLeft,
      prefixComplete' = reachedZero,
      matCount' = if (reachedZero) (matCount + 1) else matCount,
      tailOpen' = (reachedZero and opMode == 0),
      tailSubscribed' = tailSubscribed,
      keepGoing' = (reachedZero and opMode == 0),
      timerActive' = (reachedZero and opMode == 0),
      nestedInputOpen' = (reachedZero and isFlatMap),
      nestedOutputOpen' = (reachedZero and isFlatMap and not(applyDeferred)),
      deferredDownstreamCancel' = if (applyDeferred) false else deferredDownstreamCancel,
      matPromiseState' = if (reachedZero and isFlatMap) 1 else matPromiseState,
      upstreamClosed' = upstreamClosed,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
    }
  }

  // Perspective 3: re-entrant callback after prefixComplete delegates to open subSource/subSink
  // without re-invoking materializeFlow() (matCount stays 1)
  action reentrantCallbackAfterMaterialize: bool = all {
    not(stageCompleted),
    not(stageFailed),
    prefixComplete,
    (tailOpen or nestedInputOpen or nestedOutputOpen),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  // FlatMapPrefix.scala:140-185 — nested flow finishes output or cancels input independently;
  // stage completes only once both nestedInputOpen and nestedOutputOpen are closed
  action nestedFlowFinishPort: bool = all {
    (opMode == 1 or opMode == 2),
    not(stageCompleted),
    not(stageFailed),
    prefixComplete,
    (nestedInputOpen or nestedOutputOpen),
    val closeOut = nestedOutputOpen
    val nextOut = if (closeOut) false else nestedOutputOpen
    val nextIn = if (closeOut) nestedInputOpen else false
    val done = not(nextIn) and not(nextOut)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      matCount' = matCount,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      nestedInputOpen' = nextIn,
      nestedOutputOpen' = nextOut,
      deferredDownstreamCancel' = deferredDownstreamCancel,
      matPromiseState' = matPromiseState,
      upstreamClosed' = if (not(nextIn)) true else upstreamClosed,
      stageCompleted' = done,
      stageFailed' = stageFailed,
    }
  }

  // StreamOfStreams.scala:311-318 — tail subscriber pulls: clears keepGoing & cancels SubscriptionTimer
  action tailSubscribeAndPull: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    prefixComplete,
    tailOpen,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = true,
    keepGoing' = false,
    timerActive' = false,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  // StreamOfStreams.scala:290-307 — PrefixAndTail subscription timeout (CancelTermination closes tail & stage)
  action tailSubscriptionTimeoutCancel: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    timerActive,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = false,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    nestedInputOpen' = false,
    nestedOutputOpen' = false,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = true,
    stageCompleted' = true,
    stageFailed' = stageFailed,
  }

  // Perspective 1: FlatMapPrefix.scala:113-129 & StreamOfStreams.scala:368-371 — early downstream cancel
  action earlyDownstreamCancel: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(prefixComplete),
    not(deferredDownstreamCancel),
    val deferCancel = (opMode == 1 and earlyCancelDecision(true) == 1)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      matCount' = matCount,
      tailOpen' = tailOpen,
      tailSubscribed' = tailSubscribed,
      keepGoing' = keepGoing,
      timerActive' = timerActive,
      nestedInputOpen' = nestedInputOpen,
      nestedOutputOpen' = nestedOutputOpen,
      deferredDownstreamCancel' = deferCancel,
      matPromiseState' = if (opMode == 2) 2 else matPromiseState,
      upstreamClosed' = not(deferCancel),
      stageCompleted' = not(deferCancel),
      stageFailed' = stageFailed,
    }
  }

  // StreamOfStreams.scala:349-359 & FlatMapPrefix.scala:80-85 — upstream finishes:
  // - PrefixAndTail completes stage immediately (emitting (prefix, Source.empty) or completing tailSource)
  // - FlatMapPrefix materializes nested flow if not yet materialized and keeps nestedOutputOpen alive
  //   (unless deferredDownstreamCancel closed nested output already) so e.g. prepend(Source(100,101)) can emit!
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val isFlatMap = (opMode == 1 or opMode == 2)
    val matNow = isFlatMap and not(prefixComplete)
    val nextOut =
      if (not(isFlatMap)) false
      else if (matNow) not(deferredDownstreamCancel)
      else nestedOutputOpen
    val done = not(nextOut)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = true,
      matCount' = if (matNow) (matCount + 1) else matCount,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      nestedInputOpen' = false,
      nestedOutputOpen' = nextOut,
      deferredDownstreamCancel' = false,
      matPromiseState' = if (matNow) 1 else matPromiseState,
      upstreamClosed' = true,
      stageCompleted' = done,
      stageFailed' = stageFailed,
    }
  }

  // FlatMapPrefix.scala:87-95 & StreamOfStreams.scala:361-366 —
  // - Before materialization: fails matPromise with NeverMaterializedException (state 2) and fails stage
  // - After FlatMapPrefix materialization: delegates failure to subSource (closes nestedInputOpen only)
  //   so independent nestedOutputOpen can still continue until nestedFlowFinishPort
  action onUpstreamFailure: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val isFlatMap = (opMode == 1 or opMode == 2)
    val postMatFlatMap = isFlatMap and prefixComplete
    val keepNestedOut = postMatFlatMap and nestedOutputOpen
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      matCount' = matCount,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      nestedInputOpen' = false,
      nestedOutputOpen' = keepNestedOut,
      deferredDownstreamCancel' = false,
      matPromiseState' = if (isFlatMap and matPromiseState == 0) 2 else matPromiseState,
      upstreamClosed' = true,
      stageCompleted' = (postMatFlatMap and not(keepNestedOut)),
      stageFailed' = not(postMatFlatMap),
    }
  }

  // Perspective 2: FlatMapPrefix.scala:57-63 —
  // abrupt termination (postStop) before materialization fails matPromise with AbruptStageTerminationException (state 3)
  action abruptTerminatePostStop: bool = all {
    not(stageCompleted),
    not(stageFailed),
    val isFlatMap = (opMode == 1 or opMode == 2)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      matCount' = matCount,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      nestedInputOpen' = false,
      nestedOutputOpen' = false,
      deferredDownstreamCancel' = false,
      matPromiseState' = if (isFlatMap and matPromiseState == 0) 3 else matPromiseState,
      upstreamClosed' = true,
      stageCompleted' = false,
      stageFailed' = true,
    }
  }

  action idle: bool = all {
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  action step: bool = any {
    selectFlatMapPrefixPropagate,
    selectFlatMapPrefixNoPropagate,
    pushPrefixElement,
    reentrantCallbackAfterMaterialize,
    nestedFlowFinishPort,
    tailSubscribeAndPull,
    tailSubscriptionTimeoutCancel,
    earlyDownstreamCancel,
    onUpstreamFinish,
    onUpstreamFailure,
    abruptTerminatePostStop,
    idle,
  }

  // --- Invariants (all derived from real state/counters) ---
  val prefixLeftNonNegative = prefixLeft >= 0 and prefixLeft <= PREFIX_N

  val deferredCancelAppliedOnMaterialize =
    prefixComplete implies not(deferredDownstreamCancel)

  val matPromiseResolvedOnFlatMapStop =
    ((opMode == 1 or opMode == 2) and (stageCompleted or stageFailed)) implies (matPromiseState != 0)

  val subscriptionTimeoutClosesTail =
    (stageCompleted or stageFailed) implies (not(timerActive) and not(tailOpen) and not(nestedInputOpen) and not(nestedOutputOpen))

  val noReentrantDoubleMaterialize =
    matCount <= 1

  val invariant = and {
    prefixLeftNonNegative,
    deferredCancelAppliedOnMaterialize,
    matPromiseResolvedOnFlatMapStop,
    subscriptionTimeoutClosesTail,
    noReentrantDoubleMaterialize,
  }

  // --- Negative-control bug actions ---
  // Bug 1 (Perspective 1): materializeFlow() forgets to apply deferredDownstreamCancel
  action bugDropDeferredCancelOnMaterialize: bool = all {
    opMode == 1,
    deferredDownstreamCancel,
    prefixLeft == 1,
    opMode' = opMode,
    prefixLeft' = 0,
    prefixComplete' = true,
    matCount' = matCount + 1,
    tailOpen' = false,
    tailSubscribed' = false,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = true,
    nestedOutputOpen' = true,
    deferredDownstreamCancel' = true,
    matPromiseState' = 1,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = false,
    stageFailed' = stageFailed,
  }

  // Bug 2 (Perspective 2 - Drop leak): abrupt stop leaves FlatMapPrefix matPromise pending (state 0)
  action bugStopLeavesMatPromisePending: bool = all {
    (opMode == 1 or opMode == 2),
    matPromiseState == 0,
    not(stageFailed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = false,
    tailSubscribed' = tailSubscribed,
    keepGoing' = false,
    timerActive' = false,
    nestedInputOpen' = false,
    nestedOutputOpen' = false,
    deferredDownstreamCancel' = false,
    matPromiseState' = 0,
    upstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
  }

  // Bug 3 (Perspective 3 - Re-entry): omits prefixComplete guard and materializes nested flow a second time (matCount becomes 2)
  action bugReentrantDoubleMaterialize: bool = all {
    prefixComplete,
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount + 1,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  // Bug 4: subscription timeout fails to close tail in CancelTermination mode
  action bugTimeoutLeavesTailOpen: bool = all {
    opMode == 0,
    timerActive,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = true,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = true,
    stageCompleted' = true,
    stageFailed' = stageFailed,
  }

  // Bug 5: prefixLeft decrements below 0 (underflow)
  action bugPrefixLeftUnderflow: bool = all {
    prefixLeft == 0,
    opMode' = opMode,
    prefixLeft' = -1,
    prefixComplete' = prefixComplete,
    matCount' = matCount,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    nestedInputOpen' = nestedInputOpen,
    nestedOutputOpen' = nestedOutputOpen,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
  }

  action mutantStep: bool = any { step, bugStopLeavesMatPromisePending }

  // --- Positive witness runs ---
  run prefixAndTailSubscribeAndCompleteTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(tailSubscribeAndPull)
      .then(reentrantCallbackAfterMaterialize)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        clampPrefixAndTailCount(-5) == 0,
        clampPrefixAndTailCount(2) == 2,
        isValidFlatMapPrefixCount(0),
        not(isValidFlatMapPrefixCount(-1)),
        matCount == 1,
        stageCompleted,
        tailSubscribed,
        not(timerActive),
      })

  run prefixAndTailSubscriptionTimeoutTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(tailSubscriptionTimeoutCancel)
      .expect(and {
        invariant,
        stageCompleted,
        not(tailOpen),
        not(timerActive),
      })

  // Deferred cancel closes nested output on materializeFlow() while nested input stays open until cancelled/finished
  run flatMapPrefixDeferredCancelTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(pushPrefixElement)
      .then(earlyDownstreamCancel)
      .then(pushPrefixElement)
      .expect(and {
        invariant,
        earlyCancelDecision(true) == 1,
        earlyCancelDecision(false) == 2,
        matPromiseState == 1,
        matCount == 1,
        not(nestedOutputOpen),
        nestedInputOpen,
        not(stageCompleted),
        not(deferredDownstreamCancel),
      })
      .then(nestedFlowFinishPort)
      .expect(and {
        invariant,
        not(nestedInputOpen),
        stageCompleted,
      })

  // Empty-input FlatMapPrefix materializes nested flow and stays active until nested output finishes
  run flatMapPrefixEmptyUpstreamEmitsTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        matCount == 1,
        matPromiseState == 1,
        upstreamClosed,
        nestedOutputOpen,
        not(stageCompleted),
      })
      .then(nestedFlowFinishPort)
      .expect(and {
        invariant,
        not(nestedOutputOpen),
        stageCompleted,
      })

  run flatMapPrefixNoPropagateAndUpstreamFailTest =
    init
      .then(selectFlatMapPrefixNoPropagate)
      .then(earlyDownstreamCancel)
      .expect(and {
        invariant,
        matPromiseState == 2,
        stageCompleted,
      })

  run flatMapPrefixUpstreamFailureBeforeMatTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(onUpstreamFailure)
      .expect(and {
        invariant,
        matPromiseState == 2,
        stageFailed,
      })

  run flatMapPrefixAbruptTerminationTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(abruptTerminatePostStop)
      .expect(and {
        invariant,
        matPromiseState == 3,
        stageFailed,
      })

  // --- Negative-control runs ---
  run bugDropDeferredCancelOnMaterializeTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(pushPrefixElement)
      .then(earlyDownstreamCancel)
      .then(bugDropDeferredCancelOnMaterialize)
      .expect(not(deferredCancelAppliedOnMaterialize) and not(invariant))

  run bugStopLeavesMatPromisePendingTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(bugStopLeavesMatPromisePending)
      .expect(not(matPromiseResolvedOnFlatMapStop) and not(invariant))

  run bugReentrantDoubleMaterializeTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugReentrantDoubleMaterialize)
      .expect(not(noReentrantDoubleMaterialize) and not(invariant))

  run bugTimeoutLeavesTailOpenTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugTimeoutLeavesTailOpen)
      .expect(not(subscriptionTimeoutClosesTail) and not(invariant))

  run bugPrefixLeftUnderflowTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugPrefixLeftUnderflow)
      .expect(not(prefixLeftNonNegative) and not(invariant))
}
