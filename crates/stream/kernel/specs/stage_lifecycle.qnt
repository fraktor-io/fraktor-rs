// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of GraphStageLogic lifecycle in Stage 1 + Stage 2
// complete scope including deferred EmittingCompletion
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:904-979,1241-1270,1684-1690
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:60-61,752-781,825-868,900-916
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/KeepGoingStageSpec.scala:106-216
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:193-241
module stage_lifecycle {
  var started: bool
  var preStartCount: int
  var postStopCount: int
  var inPortClosed: bool
  var outPortClosed: bool
  var outPortFailed: bool
  var keepGoing: bool
  var pendingEmit: bool
  var deferredComplete: bool
  var pendingFinalization: bool
  var finalized: bool
  var eventBeforeStart: bool
  var handlerAfterStop: bool

  action init: bool = all {
    started' = false,
    preStartCount' = 0,
    postStopCount' = 0,
    inPortClosed' = false,
    outPortClosed' = false,
    outPortFailed' = false,
    keepGoing' = false,
    pendingEmit' = false,
    deferredComplete' = false,
    pendingFinalization' = false,
    finalized' = false,
    eventBeforeStart' = false,
    handlerAfterStop' = false,
  }

  // GraphStage.scala:1684 — preStart runs once before external events.
  action preStartStage: bool = all {
    not(started),
    not(finalized),
    started' = true,
    preStartCount' = preStartCount + 1,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphStage.scala:1241-1247 — install suspended Emitting handler on open output port.
  action startEmitting: bool = all {
    started,
    not(finalized),
    not(outPortClosed),
    not(pendingEmit),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = true,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphStage.scala:910-914,971-974 — flush suspended Emitting; if EmittingCompletion was
  // deferred, close output and schedule finalization when input is closed and !keepGoing.
  action flushPendingEmit: bool = all {
    started,
    not(finalized),
    pendingEmit,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = if (deferredComplete) true else outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = false,
    deferredComplete' = false,
    pendingFinalization' = if (deferredComplete and inPortClosed and not(keepGoing)) true else pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphInterpreter.scala:835-843 — input port closes; triggers finalization if all ports closed and !keepGoing.
  action closeInPort: bool = all {
    started,
    not(finalized),
    not(inPortClosed),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = true,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = if (outPortClosed and not(keepGoing)) true else pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphInterpreter.scala:835-843 — output port closes when no Emitting is pending.
  action closeOutPort: bool = all {
    started,
    not(finalized),
    not(outPortClosed),
    not(pendingEmit),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = true,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = if (inPortClosed and not(keepGoing)) true else pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphStage.scala:904-905, GraphInterpreter.scala:845-846 — setKeepGoing(true).
  action enableKeepGoing: bool = all {
    started,
    not(finalized),
    not(keepGoing),
    not(pendingFinalization),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = true,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphInterpreter.scala:847-857 — setKeepGoing(false) schedules finalization if all ports are already closed.
  action disableKeepGoing: bool = all {
    started,
    not(finalized),
    keepGoing,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = false,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = if (inPortClosed and outPortClosed) true else pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphStage.scala:925-926,963-978 — completeStage cancels inputs, clears keepGoing,
  // and either defers output completion via EmittingCompletion or completes output immediately.
  action completeStageAction: bool = all {
    started,
    not(finalized),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = true,
    outPortClosed' = if (pendingEmit) false else true,
    outPortFailed' = outPortFailed,
    keepGoing' = false,
    pendingEmit' = pendingEmit,
    deferredComplete' = if (pendingEmit) true else false,
    pendingFinalization' = if (pendingEmit) false else true,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphStage.scala:957,963-978, GraphInterpreter.scala:900-916 — failStage cancels inputs,
  // aborts any pending Emitting, marks not-yet-closed outputs as failed, clears keepGoing.
  action failStageAction: bool = all {
    started,
    not(finalized),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = true,
    outPortClosed' = true,
    outPortFailed' = if (not(outPortClosed)) true else outPortFailed,
    keepGoing' = false,
    pendingEmit' = false,
    deferredComplete' = false,
    pendingFinalization' = true,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // GraphInterpreter.scala:752-762,860-868 — postStop runs once when finalized.
  action finalizeStageAction: bool = all {
    started,
    pendingFinalization,
    not(finalized),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount + 1,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = false,
    finalized' = true,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action idle: bool = all {
    finalized,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action step = any {
    preStartStage,
    startEmitting,
    flushPendingEmit,
    closeInPort,
    closeOutPort,
    enableKeepGoing,
    disableKeepGoing,
    completeStageAction,
    failStageAction,
    finalizeStageAction,
    idle,
  }

  // --- Leaf invariants ---

  val preStartAtMostOnce: bool = preStartCount <= 1 and (started == (preStartCount == 1))

  val postStopAtMostOnce: bool = postStopCount <= 1 and (finalized == (postStopCount == 1))

  val postStopRequiresPreStart: bool = finalized implies started

  val noFinalizationWhilePortsOpenOrKeepGoing: bool =
    (pendingFinalization or finalized) implies (inPortClosed and outPortClosed and not(keepGoing))

  val noHandlerBeforeStartOrAfterStop: bool = not(eventBeforeStart) and not(handlerAfterStop)

  val failStageMarksOutClosed: bool = outPortFailed implies outPortClosed

  val noOutCloseWhilePendingEmit: bool = pendingEmit implies not(outPortClosed)

  val deferredCompleteRequiresPendingEmit: bool = deferredComplete implies pendingEmit

  val invariant = and {
    preStartAtMostOnce,
    postStopAtMostOnce,
    postStopRequiresPreStart,
    noFinalizationWhilePortsOpenOrKeepGoing,
    noHandlerBeforeStartOrAfterStop,
    failStageMarksOutClosed,
    noOutCloseWhilePendingEmit,
    deferredCompleteRequiresPendingEmit,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugDoublePreStart: bool = all {
    started,
    started' = true,
    preStartCount' = preStartCount + 1,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugDoublePostStop: bool = all {
    finalized,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount + 1,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = true,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugFinalizeBeforePreStart: bool = all {
    not(started),
    started' = false,
    preStartCount' = preStartCount,
    postStopCount' = 1,
    inPortClosed' = true,
    outPortClosed' = true,
    outPortFailed' = outPortFailed,
    keepGoing' = false,
    pendingEmit' = false,
    deferredComplete' = false,
    pendingFinalization' = false,
    finalized' = true,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugFinalizeWhileKeepGoing: bool = all {
    started,
    keepGoing,
    inPortClosed,
    outPortClosed,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount + 1,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = true,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = false,
    finalized' = true,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugHandlerAfterStop: bool = all {
    finalized,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = outPortClosed,
    outPortFailed' = outPortFailed,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = true,
  }

  action bugFailWithoutClosingOut: bool = all {
    started,
    not(outPortClosed),
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = inPortClosed,
    outPortClosed' = false,
    outPortFailed' = true,
    keepGoing' = keepGoing,
    pendingEmit' = pendingEmit,
    deferredComplete' = deferredComplete,
    pendingFinalization' = pendingFinalization,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugCloseOutWhilePendingEmit: bool = all {
    started,
    pendingEmit,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = true,
    outPortClosed' = true,
    outPortFailed' = outPortFailed,
    keepGoing' = false,
    pendingEmit' = true,
    deferredComplete' = deferredComplete,
    pendingFinalization' = true,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  action bugFailLeavesPendingEmit: bool = all {
    started,
    pendingEmit,
    started' = started,
    preStartCount' = preStartCount,
    postStopCount' = postStopCount,
    inPortClosed' = true,
    outPortClosed' = true,
    outPortFailed' = true,
    keepGoing' = false,
    pendingEmit' = true,
    deferredComplete' = false,
    pendingFinalization' = true,
    finalized' = finalized,
    eventBeforeStart' = eventBeforeStart,
    handlerAfterStop' = handlerAfterStop,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugFinalizeWhileKeepGoing }

  // --- Positive witness runs ---

  run normalPortCloseFinalizesStageTest =
    init
      .then(preStartStage)
      .then(closeInPort)
      .then(closeOutPort)
      .then(finalizeStageAction)
      .then(idle)
      .expect(and {
        invariant,
        preStartCount == 1,
        postStopCount == 1,
        finalized,
      })

  run keepGoingDelaysFinalizationUntilClearedTest =
    init
      .then(preStartStage)
      .then(enableKeepGoing)
      .then(closeInPort)
      .then(closeOutPort)
      .expect(invariant and not(pendingFinalization) and not(finalized))
      .then(disableKeepGoing)
      .then(finalizeStageAction)
      .expect(invariant and finalized and postStopCount == 1)

  run completeStageClosesBothPortsAndFinalizesTest =
    init
      .then(preStartStage)
      .then(enableKeepGoing)
      .then(completeStageAction)
      .then(finalizeStageAction)
      .expect(invariant and inPortClosed and outPortClosed and not(outPortFailed) and finalized)

  run failStageClosesBothPortsAndMarksFailedTest =
    init
      .then(preStartStage)
      .then(failStageAction)
      .then(finalizeStageAction)
      .expect(invariant and inPortClosed and outPortClosed and outPortFailed and finalized)

  run deferredEmitCompletesAfterFlushTest =
    init
      .then(preStartStage)
      .then(startEmitting)
      .then(completeStageAction)
      .expect(invariant and inPortClosed and not(outPortClosed) and pendingEmit and deferredComplete and not(pendingFinalization))
      .then(flushPendingEmit)
      .expect(invariant and outPortClosed and not(pendingEmit) and pendingFinalization)
      .then(finalizeStageAction)
      .expect(invariant and finalized and postStopCount == 1)

  run failStageAbortsPendingEmitTest =
    init
      .then(preStartStage)
      .then(startEmitting)
      .then(failStageAction)
      .expect(invariant and inPortClosed and outPortClosed and outPortFailed and not(pendingEmit) and pendingFinalization)
      .then(finalizeStageAction)
      .expect(invariant and finalized and postStopCount == 1)

  // --- Negative-control runs ---

  run bugDoublePreStartTest =
    init
      .then(preStartStage)
      .then(bugDoublePreStart)
      .expect(not(preStartAtMostOnce) and not(invariant))

  run bugDoublePostStopTest =
    init
      .then(preStartStage)
      .then(completeStageAction)
      .then(finalizeStageAction)
      .then(bugDoublePostStop)
      .expect(not(postStopAtMostOnce) and not(invariant))

  run bugFinalizeBeforePreStartTest =
    init
      .then(bugFinalizeBeforePreStart)
      .expect(not(postStopRequiresPreStart) and not(invariant))

  run bugFinalizeWhileKeepGoingTest =
    init
      .then(preStartStage)
      .then(enableKeepGoing)
      .then(closeInPort)
      .then(closeOutPort)
      .then(bugFinalizeWhileKeepGoing)
      .expect(not(noFinalizationWhilePortsOpenOrKeepGoing) and not(invariant))

  run bugHandlerAfterStopTest =
    init
      .then(preStartStage)
      .then(completeStageAction)
      .then(finalizeStageAction)
      .then(bugHandlerAfterStop)
      .expect(not(noHandlerBeforeStartOrAfterStop) and not(invariant))

  // GraphStage.scala:1632-1648 — CancellationStrategy resolution (3 strategies x 3 causes).
  pure def resolveCancellationStrategy(strategy: str, cause: str): str =
    if (strategy == "CompleteStage") "Complete"
    else if (strategy == "FailStage") "Fail"
    else if (cause == "Failure") "Fail"
    else "Complete"

  pure val cancellationStrategyMatchesPekko: bool = and {
    resolveCancellationStrategy("CompleteStage", "NoMoreElementsNeeded") == "Complete",
    resolveCancellationStrategy("CompleteStage", "StageWasCompleted") == "Complete",
    resolveCancellationStrategy("CompleteStage", "Failure") == "Complete",
    resolveCancellationStrategy("FailStage", "NoMoreElementsNeeded") == "Fail",
    resolveCancellationStrategy("FailStage", "StageWasCompleted") == "Fail",
    resolveCancellationStrategy("FailStage", "Failure") == "Fail",
    resolveCancellationStrategy("PropagateFailure", "NoMoreElementsNeeded") == "Complete",
    resolveCancellationStrategy("PropagateFailure", "StageWasCompleted") == "Complete",
    resolveCancellationStrategy("PropagateFailure", "Failure") == "Fail",
  }

  run bugFailWithoutClosingOutTest =
    init
      .then(preStartStage)
      .then(bugFailWithoutClosingOut)
      .expect(not(failStageMarksOutClosed) and not(invariant) and cancellationStrategyMatchesPekko)

  run bugCloseOutWhilePendingEmitTest =
    init
      .then(preStartStage)
      .then(startEmitting)
      .then(bugCloseOutWhilePendingEmit)
      .expect(not(noOutCloseWhilePendingEmit) and not(invariant))

  run bugFailLeavesPendingEmitTest =
    init
      .then(preStartStage)
      .then(startEmitting)
      .then(bugFailLeavesPendingEmit)
      .expect(not(noOutCloseWhilePendingEmit) and not(invariant))
}
