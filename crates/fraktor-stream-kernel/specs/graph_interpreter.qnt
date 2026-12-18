// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of GraphInterpreter execution loop, eventLimit,
// event chasing, failure propagation, supervision, and multi-stage lifecycle
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241-263,341-410,454-580,646-728,752-935
//   - stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:20-99
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala:101-129
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterFailureModesSpec.scala:25-124
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:31-194
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/LifecycleInterpreterSpec.scala:31-169
// spec-kind: interface
module graph_interpreter {
  pure val EVENT_LIMIT: int = 3
  pure val CHASE_LIMIT: int = 2
  pure val MAX_QUEUE: int = 3

  // Execution budget & chasing state
  var eventsProcessed: int
  var chaseCounter: int
  var queuedEvents: int
  var chasedPush: bool
  var chasedPull: bool
  var pendingChasedPushBeforeTerminal: bool
  var pendingTerminalQueued: bool
  var terminalDeliveredCount: int
  var isSuspended: bool

  // Two-stage pipeline lifecycle & release state
  var stage0Started: bool
  var stage1Started: bool
  var stage0PendingFinalize: bool
  var stage1PendingFinalize: bool
  var stage0Finalized: bool
  var stage1Finalized: bool
  var stage0RefsReleased: bool
  var stage1RefsReleased: bool
  var runningStages: int
  var finished: bool
  var payloadsCleared: bool

  // Serialization & failure/supervision state (including TCK bundle 2 invariants)
  var concurrentHandlers: int
  var upstreamFailed: bool
  var downstreamFailed: bool
  var upstreamCancelled: bool
  var operatorState: int
  var resumedCount: int
  var restartedCount: int
  var stoppedByFailure: bool
  var postStopErrorSeen: bool

  // Negative-control defect flags
  var exceededEventLimit: bool
  var exceededChaseLimit: bool
  var lostChasedTerminal: bool
  var failedWithoutAbortChase: bool
  var badSupervisionResume: bool
  var handlerReentered: bool
  var finalizedUnstarted: bool
  var abortedOnPostStopError: bool
  var completedWhileSuspended: bool

  action init: bool = all {
    eventsProcessed' = 0,
    chaseCounter' = 0,
    queuedEvents' = 0,
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = false,
    pendingTerminalQueued' = false,
    terminalDeliveredCount' = 0,
    isSuspended' = false,
    stage0Started' = false,
    stage1Started' = false,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = false,
    stage0Finalized' = false,
    stage1Finalized' = false,
    stage0RefsReleased' = false,
    stage1RefsReleased' = false,
    runningStages' = 2,
    finished' = false,
    payloadsCleared' = false,
    concurrentHandlers' = 0,
    upstreamFailed' = false,
    downstreamFailed' = false,
    upstreamCancelled' = false,
    operatorState' = 0,
    resumedCount' = 0,
    restartedCount' = 0,
    stoppedByFailure' = false,
    postStopErrorSeen' = false,
    exceededEventLimit' = false,
    exceededChaseLimit' = false,
    lostChasedTerminal' = false,
    failedWithoutAbortChase' = false,
    badSupervisionResume' = false,
    handlerReentered' = false,
    finalizedUnstarted' = false,
    abortedOnPostStopError' = false,
    completedWhileSuspended' = false,
  }

  // GraphInterpreter.scala:358-375 — ordered preStart: stage 0 succeeds.
  action initStage0: bool = all {
    not(stage0Started),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = true,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:364-373 — preStart failure on stage 0 calls logic.failStage
  // and leaves init able to proceed to stage 1 without invoking reportStageError.
  action initStage0Fail: bool = all {
    not(stage0Started),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = true,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action initStage1: bool = all {
    stage0Started,
    not(stage0PendingFinalize),
    not(stage1Started),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = true,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:744-750 — enqueue pending event into circular buffer.
  action enqueueEvent: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents + 1,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:499-515 — dequeue and execute one queued event within eventLimit.
  // If a re-enqueued terminal event was pending, delivers it and records delivery.
  action executeOneQueued: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    queuedEvents > 0,
    eventsProcessed < EVENT_LIMIT,
    eventsProcessed' = eventsProcessed + 1,
    chaseCounter' = if (EVENT_LIMIT - (eventsProcessed + 1) < CHASE_LIMIT)
      EVENT_LIMIT - (eventsProcessed + 1) else CHASE_LIMIT,
    queuedEvents' = if (pendingChasedPushBeforeTerminal) queuedEvents else queuedEvents - 1,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = false,
    pendingTerminalQueued' = if (pendingChasedPushBeforeTerminal) true else false,
    terminalDeliveredCount' = if (not(pendingChasedPushBeforeTerminal) and pendingTerminalQueued and terminalDeliveredCount < 1)
      terminalDeliveredCount + 1 else terminalDeliveredCount,
    isSuspended' = if (pendingChasedPushBeforeTerminal) (queuedEvents > 0) else (queuedEvents - 1 > 0),
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Start a new execute(eventLimit) call, refreshing the per-call queue budget.
  action resetBudget: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    eventsProcessed > 0,
    eventsProcessed' = 0,
    chaseCounter' = 0,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = (queuedEvents > 0),
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:870-875 — chasePush checks only chasedPush slot independently.
  action chasePushStep: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    chaseCounter > 0,
    not(chasedPush),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter - 1,
    queuedEvents' = queuedEvents,
    chasedPush' = true,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:877-882 — chasePull checks only chasedPull slot independently.
  action chasePullStep: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    chaseCounter > 0,
    not(chasedPull),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter - 1,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = true,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:541-551 — normal delivery of chased push without terminal signal.
  action deliverChasedPush: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    chasedPush,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:554-564 — pull chase phase runs only after push chase phase completes.
  action deliverChasedPull: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    chasedPull,
    not(chasedPush),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:554-569 — push registered during pull chase phase is re-enqueued,
  // not delivered in the same chasing phase.
  action deliverChasedPullReenqueuesPush: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    chasedPull,
    not(chasedPush),
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents + 1,
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:890-892,908-913,927-932 — terminal signal on chased slot re-enqueues.
  action abortChaseOnTerminal: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    chasedPush or chasedPull,
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents + 1,
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = chasedPush,
    pendingTerminalQueued' = true,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:454-485 — reportStageError fails running stage and aborts chasing.
  action reportStageErrorAction: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    queuedEvents + (if (chasedPush) 1 else 0) + (if (chasedPull) 1 else 0) <= MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = queuedEvents + (if (chasedPush) 1 else 0) + (if (chasedPull) 1 else 0),
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = if (chasedPush) true else pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = if (chasedPush or chasedPull) true else pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = if (chasedPush or chasedPull) true else isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreterFailureModesSpec / TCK bundle 2: upstream onError propagates downstream.
  action propagateUpstreamFailure: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage1Finalized),
    upstreamFailed,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = true,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Accumulate stateful operator value before supervision Resume vs Restart check.
  action accumulateOperatorState: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    operatorState == 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = 1,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:41, InterpreterSupervisionSpec.scala:66-152 — Resume drops element, keeps state.
  action superviseResume: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    not(stoppedByFailure),
    resumedCount < 3,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount + 1,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:55 — Restart resets operatorState back to 0 and continues.
  action superviseRestart: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    not(stoppedByFailure),
    restartedCount < 3,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = 0,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount + 1,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:29, GraphInterpreter.scala:900-913 — Stop cancels upstream, fails downstream,
  // and re-enqueues any occupied chased slot so terminal signals are never lost.
  action superviseStop: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    queuedEvents + (if (chasedPush) 1 else 0) + (if (chasedPull) 1 else 0) <= MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = queuedEvents + (if (chasedPush) 1 else 0) + (if (chasedPull) 1 else 0),
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = if (chasedPush) true else pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = if (chasedPush or chasedPull) true else pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = if (chasedPush or chasedPull) true else isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Mark stage 0 / stage 1 as ready for finalization (shutdownCounter == 0).
  action markStage0PendingFinalize: bool = all {
    stage0Started,
    not(stage0PendingFinalize),
    not(stage0Finalized),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action markStage1PendingFinalize: bool = all {
    stage1Started,
    not(stage1PendingFinalize),
    not(stage1Finalized),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = true,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:752-781,801-823 — finalize started stage 0 and release owner/handler refs.
  action finalizeStage0: bool = all {
    stage0Started,
    stage0PendingFinalize,
    not(stage0Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = true,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = true,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages - 1,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:860-868 — postStop failure is logged and isolated; stage 0 refs released.
  action finalizeStage0WithPostStopError: bool = all {
    stage0Started,
    stage0PendingFinalize,
    not(stage0Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = true,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = true,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages - 1,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = true,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:752-781,801-823 — finalize started stage 1 and release owner/handler refs.
  action finalizeStage1: bool = all {
    stage1Started,
    stage1PendingFinalize,
    not(stage1Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = false,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = true,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = true,
    runningStages' = runningStages - 1,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:381-410 — finish() finalizes remaining started stages,
  // releases all owner/handler references, and unconditionally clears all payloads,
  // without resetting runningStages or queue pointers (distinct from normal isCompleted).
  action finishInterpreter: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = false,
    stage0Finalized' = true,
    stage1Finalized' = true,
    stage0RefsReleased' = true,
    stage1RefsReleased' = true,
    runningStages' = runningStages,
    finished' = true,
    payloadsCleared' = true,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action idle: bool = all {
    finished or (runningStages == 0 and queuedEvents == 0 and not(chasedPush) and not(chasedPull)),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action step = any {
    initStage0,
    initStage0Fail,
    initStage1,
    enqueueEvent,
    executeOneQueued,
    resetBudget,
    chasePushStep,
    chasePullStep,
    deliverChasedPush,
    deliverChasedPull,
    deliverChasedPullReenqueuesPush,
    abortChaseOnTerminal,
    reportStageErrorAction,
    propagateUpstreamFailure,
    accumulateOperatorState,
    superviseResume,
    superviseRestart,
    superviseStop,
    markStage0PendingFinalize,
    markStage1PendingFinalize,
    finalizeStage0,
    finalizeStage0WithPostStopError,
    finalizeStage1,
    finishInterpreter,
    idle,
  }

  // --- Leaf invariants (including TCK bundle 2 linked invariants) ---

  val boundedEventExecution: bool =
    eventsProcessed <= EVENT_LIMIT and not(exceededEventLimit)

  val boundedChasing: bool =
    chaseCounter >= 0 and chaseCounter <= CHASE_LIMIT and not(exceededChaseLimit)

  val chasedTerminalPreserved: bool = not(lostChasedTerminal)

  val failureAbortsChasing: bool = not(failedWithoutAbortChase)

  val supervisionDirectiveConsistent: bool =
    not(badSupervisionResume) and (stoppedByFailure implies (upstreamCancelled and downstreamFailed))

  // TCK bundle 2: other_harness_and_processor
  val upstreamErrorPropagatesDownstream: bool =
    upstreamFailed implies downstreamFailed

  // TCK bundle 2: spec207
  val singleIslandSerialized: bool =
    concurrentHandlers <= 1 and not(handlerReentered)

  // TCK bundle 2: spec202 (bounded intra-island chasing; inter-island async verified in Stage 3)
  val asyncBoundaryDispatch: bool =
    chaseCounter >= 0 and chaseCounter <= CHASE_LIMIT

  // TCK bundle 2: spec211 (stage lifecycle & re-enqueued terminal delivery order; memory happens-before in Rust)
  val happensBeforePreserved: bool =
    (stage0Finalized implies stage0Started)
      and (stage1Finalized implies stage1Started)
      and terminalDeliveredCount <= 1

  // TCK bundle 2: spec304 (bounded dequeued events; non-blocking verified in runtime/TCK tests)
  val nonBlockingRequest: bool =
    eventsProcessed <= EVENT_LIMIT and not(exceededEventLimit)

  // TCK bundle 2: spec305 (chased cancel signal preserved; non-blocking verified in runtime/TCK tests)
  val nonBlockingCancel: bool =
    not(lostChasedTerminal)

  val finalizationOnlyAfterPreStart: bool =
    not(finalizedUnstarted)
      and (stage0Finalized implies stage0Started)
      and (stage1Finalized implies stage1Started)

  val postStopFailureIsolated: bool =
    not(abortedOnPostStopError)
      and (stage0Finalized implies stage0RefsReleased)
      and (stage1Finalized implies stage1RefsReleased)
      and (finished implies (stage0RefsReleased and stage1RefsReleased and payloadsCleared))

  val completedRequiresIdleAndNoRunning: bool =
    not(completedWhileSuspended)
      and ((runningStages == 0 and queuedEvents == 0 and not(chasedPush) and not(chasedPull)) implies not(isSuspended))

  val invariant = and {
    boundedEventExecution,
    boundedChasing,
    chasedTerminalPreserved,
    failureAbortsChasing,
    supervisionDirectiveConsistent,
    upstreamErrorPropagatesDownstream,
    singleIslandSerialized,
    asyncBoundaryDispatch,
    happensBeforePreserved,
    nonBlockingRequest,
    nonBlockingCancel,
    finalizationOnlyAfterPreStart,
    postStopFailureIsolated,
    completedRequiresIdleAndNoRunning,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugExceedEventLimit: bool = all {
    eventsProcessed' = EVENT_LIMIT + 1,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = true,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugExceedChaseLimit: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = -1,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = true,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugLoseChasedTerminal: bool = all {
    chasedPush or chasedPull,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = false,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = true,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugFailWithoutAbortChase: bool = all {
    chasedPush,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = true,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = true,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugResumeClosesStage: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount + 1,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = true,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugConcurrentHandlersInIsland: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = 2,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = true,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugFinalizeUnstartedStage: bool = all {
    not(stage1Started),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = false,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = false,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = true,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = runningStages - 1,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = true,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugAbortOnPostStopFailure: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = false,
    stage1RefsReleased' = false,
    runningStages' = runningStages,
    finished' = true,
    payloadsCleared' = false,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = true,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = true,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugCompletedWhileSuspended: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    pendingChasedPushBeforeTerminal' = pendingChasedPushBeforeTerminal,
    pendingTerminalQueued' = pendingTerminalQueued,
    terminalDeliveredCount' = terminalDeliveredCount,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    stage0RefsReleased' = stage0RefsReleased,
    stage1RefsReleased' = stage1RefsReleased,
    runningStages' = 0,
    finished' = finished,
    payloadsCleared' = payloadsCleared,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    operatorState' = operatorState,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = true,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugExceedEventLimit }

  // --- Positive witness runs ---

  run eventLimitSuspendsAndResumesFairlyTest =
    init
      .then(initStage0)
      .then(initStage1)
      .expect(invariant and chaseCounter == 0)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .expect(invariant and eventsProcessed == 1 and chaseCounter == CHASE_LIMIT)
      .then(chasePushStep)
      .then(chasePullStep)
      .expect(invariant and chasedPush and chasedPull and chaseCounter == 0)
      .then(deliverChasedPush)
      .then(deliverChasedPullReenqueuesPush)
      .expect(invariant and not(chasedPush) and not(chasedPull) and queuedEvents == 1 and isSuspended)
      .then(enqueueEvent)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(executeOneQueued)
      .expect(invariant and eventsProcessed == EVENT_LIMIT and queuedEvents == 1 and isSuspended)
      .then(resetBudget)
      .expect(invariant and eventsProcessed == 0 and chaseCounter == 0 and isSuspended)
      .then(executeOneQueued)
      .expect(invariant and queuedEvents == 0 and not(isSuspended))

  run chasedTerminalReenqueuesSafelyTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(chasePushStep)
      .expect(invariant and chasedPush)
      .then(abortChaseOnTerminal)
      .expect(invariant and not(chasedPush) and pendingChasedPushBeforeTerminal and pendingTerminalQueued and queuedEvents == 1 and isSuspended)
      .then(executeOneQueued)
      .expect(invariant and not(pendingChasedPushBeforeTerminal) and pendingTerminalQueued and terminalDeliveredCount == 0 and queuedEvents == 1 and isSuspended)
      .then(executeOneQueued)
      .expect(invariant and not(pendingTerminalQueued) and terminalDeliveredCount == 1 and queuedEvents == 0 and not(isSuspended))

  run handlerFailureAbortsChaseAndPropagatesTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(chasePushStep)
      .then(chasePullStep)
      .expect(invariant and chasedPush and chasedPull)
      .then(reportStageErrorAction)
      .expect(invariant and not(chasedPush) and not(chasedPull) and pendingTerminalQueued and queuedEvents == 2 and chaseCounter == 0 and upstreamCancelled and downstreamFailed)
      .then(propagateUpstreamFailure)
      .then(finalizeStage0)
      .then(finalizeStage1)
      .expect(invariant and stage0Finalized and stage1Finalized and stage0RefsReleased and stage1RefsReleased and runningStages == 0)

  run preStartFailureContinuesInitTest =
    init
      .then(initStage0Fail)
      .expect(invariant and stage0Started and stage0PendingFinalize and not(stage1Started))
      .then(finalizeStage0)
      .then(initStage1)
      .expect(invariant and stage0Finalized and stage1Started and not(stage1Finalized))

  run supervisionResumeRestartStopTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(accumulateOperatorState)
      .expect(invariant and operatorState == 1)
      .then(superviseResume)
      .expect(invariant and resumedCount == 1 and operatorState == 1 and not(stage0Finalized))
      .then(superviseRestart)
      .expect(invariant and restartedCount == 1 and operatorState == 0 and not(stage0Finalized))
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(chasePushStep)
      .then(superviseStop)
      .expect(invariant and stoppedByFailure and not(chasedPush) and pendingTerminalQueued and queuedEvents == 1 and upstreamCancelled and downstreamFailed)

  run orderedInitAndCascadingFinalizationTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(markStage0PendingFinalize)
      .then(finalizeStage0)
      .then(markStage1PendingFinalize)
      .then(finalizeStage1)
      .then(idle)
      .expect(invariant and stage0Finalized and stage1Finalized and stage0RefsReleased and stage1RefsReleased and not(payloadsCleared) and runningStages == 0 and not(isSuspended))

  run postStopFailureIsolatedAndFinishReleasesAllTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(markStage0PendingFinalize)
      .then(finalizeStage0WithPostStopError)
      .expect(invariant and postStopErrorSeen and stage0Finalized and stage0RefsReleased and not(stage1Finalized) and not(payloadsCleared) and runningStages == 1)
      .then(finishInterpreter)
      .expect(invariant and finished and stage1Finalized and stage1RefsReleased and payloadsCleared and runningStages == 1)

  // --- Negative-control runs ---

  run bugExceedEventLimitTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugExceedEventLimit)
      .expect(not(boundedEventExecution) and not(nonBlockingRequest) and not(invariant))

  run bugExceedChaseLimitTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugExceedChaseLimit)
      .expect(not(boundedChasing) and not(invariant))

  run bugLoseChasedTerminalTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(chasePushStep)
      .then(bugLoseChasedTerminal)
      .expect(not(chasedTerminalPreserved) and not(nonBlockingCancel) and not(invariant))

  run bugFailWithoutAbortChaseTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(chasePushStep)
      .then(bugFailWithoutAbortChase)
      .expect(not(failureAbortsChasing) and not(invariant))

  run bugResumeClosesStageTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugResumeClosesStage)
      .expect(not(supervisionDirectiveConsistent) and not(invariant))

  run bugConcurrentHandlersInIslandTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugConcurrentHandlersInIsland)
      .expect(not(singleIslandSerialized) and not(invariant))

  run bugFinalizeUnstartedStageTest =
    init
      .then(initStage0)
      .then(bugFinalizeUnstartedStage)
      .expect(not(finalizationOnlyAfterPreStart) and not(happensBeforePreserved) and not(invariant))

  run bugAbortOnPostStopFailureTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugAbortOnPostStopFailure)
      .expect(not(postStopFailureIsolated) and not(invariant))

  run bugCompletedWhileSuspendedTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugCompletedWhileSuspended)
      .expect(not(completedRequiresIdleAndNoRunning) and not(invariant))
}


// The replay takes snapshots only when a public call returns. The module
// above still checks the queue, chase slots, and lifecycle microsteps.
// connection_snapshot.qnt checks ConnectionSnapshotState before and after
// each delivery on a single connection via GraphInterpreter::to_snapshot.
module graph_interpreter_replay {
  type Snapshot = {
    lifecycle: List[str],
    sourcePulls: int,
    received: List[int],
    completedSignals: int,
    failedSignals: int,
    cancellations: int,
    lastExecuted: int,
    suspended: bool,
    completed: bool,
    finished: bool,
    sourceReleased: bool,
    sinkReleased: bool,
    pendingPayload: bool,
    payloadDrops: int,
    postStopErrorSeen: bool,
  }

  var state: Snapshot

  action createGraph = state' = {
    lifecycle: [],
    sourcePulls: 0,
    received: [],
    completedSignals: 0,
    failedSignals: 0,
    cancellations: 0,
    lastExecuted: 0,
    suspended: false,
    completed: false,
    finished: false,
    sourceReleased: false,
    sinkReleased: false,
    pendingPayload: false,
    payloadDrops: 0,
    postStopErrorSeen: false,
  }

  action createChasedTerminalGraph = createGraph
  action createFailingHandlerGraph = createGraph
  action createFailingPreStartGraph = createGraph
  action createFailingPostStopGraph = createGraph

  action startGraph = all {
    state.lifecycle.length() == 0,
    not(state.completed),
    not(state.finished),
    state' = { ...state, lifecycle: ["startSource", "startSink"] },
  }

  action startWithPreStartFailure = all {
    state.lifecycle.length() == 0,
    not(state.completed),
    not(state.finished),
    state' = {
      ...state, lifecycle: ["startSource", "stopSource", "startSink"], sourceReleased: true, suspended: true,
    },
  }

  action queuePull = all {
    state.lifecycle.length() > 0,
    not(state.completed),
    not(state.finished),
    not(state.sourceReleased),
    not(state.sinkReleased),
    not(state.suspended),
    state' = { ...state, suspended: true },
  }

  action executePull = all {
    state.suspended,
    not(state.completed),
    not(state.finished),
    not(state.sourceReleased),
    not(state.sinkReleased),
    not(state.pendingPayload),
    state' = {
      ...state, sourcePulls: state.sourcePulls + 1, lastExecuted: 1, pendingPayload: true, suspended: true,
    },
  }

  action executeElement = all {
    state.pendingPayload,
    not(state.completed),
    not(state.finished),
    not(state.sinkReleased),
    state' = {
      ...state, received: state.received.append(7), payloadDrops: state.payloadDrops + 1,
      lastExecuted: 1, pendingPayload: false, suspended: state.sourceReleased,
    },
  }

  action executePullAndChasedElement = all {
    state.suspended,
    not(state.completed),
    not(state.finished),
    not(state.sourceReleased),
    not(state.sinkReleased),
    not(state.pendingPayload),
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSource"),
      sourcePulls: state.sourcePulls + 1,
      received: state.received.append(7), payloadDrops: state.payloadDrops + 1,
      lastExecuted: 2,
      sourceReleased: true,
      suspended: true,
    },
  }

  action executeCompletion = all {
    state.suspended,
    state.sourceReleased,
    state.sourcePulls > 0,
    not(state.sinkReleased),
    not(state.completed),
    not(state.finished),
    not(state.pendingPayload),
    state.completedSignals == 0,
    state.failedSignals == 0,
    state.cancellations == 0,
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSink"),
      completedSignals: state.completedSignals + 1,
      lastExecuted: 1,
      suspended: false,
      completed: true,
      sinkReleased: true,
    },
  }

  action executeFailingPush = all {
    state.pendingPayload,
    not(state.postStopErrorSeen),
    not(state.completed),
    not(state.finished),
    not(state.sinkReleased),
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSink"),
      received: state.received.append(7), payloadDrops: state.payloadDrops + 1,
      lastExecuted: 1,
      sinkReleased: true,
      pendingPayload: false,
      suspended: true,
    },
  }

  action executeCancellation = all {
    state.suspended,
    state.sinkReleased,
    not(state.sourceReleased),
    not(state.completed),
    not(state.finished),
    not(state.pendingPayload),
    state.completedSignals == 0,
    state.failedSignals == 0,
    state.cancellations == 0,
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSource"),
      cancellations: state.cancellations + 1,
      lastExecuted: 1,
      suspended: false,
      completed: true,
      sourceReleased: true,
    },
  }

  action executeFailure = all {
    state.suspended,
    state.sourceReleased,
    state.sourcePulls == 0,
    not(state.sinkReleased),
    not(state.completed),
    not(state.finished),
    not(state.pendingPayload),
    state.completedSignals == 0,
    state.failedSignals == 0,
    state.cancellations == 0,
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSink"),
      failedSignals: state.failedSignals + 1,
      lastExecuted: 1,
      suspended: false,
      completed: true,
      sinkReleased: true,
    },
  }

  action executePullWithPostStopError = all {
    state.suspended,
    not(state.completed),
    not(state.finished),
    not(state.sourceReleased),
    not(state.sinkReleased),
    not(state.pendingPayload),
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSource"),
      sourcePulls: state.sourcePulls + 1,
      lastExecuted: 1,
      sourceReleased: true,
      pendingPayload: true,
      postStopErrorSeen: true,
    },
  }

  action finishGraph = all {
    state.sourceReleased,
    not(state.sinkReleased),
    not(state.completed),
    not(state.finished),
    state.pendingPayload,
    state' = {
      ...state,
      lifecycle: state.lifecycle.append("stopSink"),
      sinkReleased: true,
      finished: true,
      pendingPayload: false,
      payloadDrops: state.payloadDrops + 1,
    },
  }

  action idle = all {
    state.completed or state.finished,
    state' = state,
  }

  action init = createGraph

  action step = any {
    startGraph,
    startWithPreStartFailure,
    queuePull,
    executePull,
    executeElement,
    executePullAndChasedElement,
    executeCompletion,
    executeFailingPush,
    executeCancellation,
    executeFailure,
    executePullWithPostStopError,
    finishGraph,
    idle,
  }

  val replaySafety = and {
    state.completed implies not(state.suspended),
    state.finished implies state.sourceReleased and state.sinkReleased and not(state.pendingPayload),
    state.completedSignals <= 1,
  }

  val completedDeliversTerminal =
    state.completed implies (state.completedSignals + state.failedSignals + state.cancellations == 1)

  val pulledPayloadsAccountedFor =
    state.payloadDrops + (if (state.pendingPayload) 1 else 0) == state.sourcePulls

  val invariant = and {
    replaySafety,
    completedDeliversTerminal,
    pulledPayloadsAccountedFor,
  }

  run budgetSuspendsAndResumesReplayTest =
    createGraph
      .then(startGraph)
      .then(queuePull)
      .then(executePull)
      .expect(replaySafety and state.suspended and state.received == [])
      .then(executeElement)
      .expect(replaySafety and not(state.suspended) and state.received == [7])

  run chasedTerminalReenqueuesReplayTest =
    createChasedTerminalGraph
      .then(startGraph)
      .then(queuePull)
      .then(executePullAndChasedElement)
      .expect(replaySafety and state.suspended and state.received == [7] and state.completedSignals == 0)
      .then(executeCompletion)
      .expect(replaySafety and state.completed and state.completedSignals == 1)

  run handlerFailureCancelsReplayTest =
    createFailingHandlerGraph
      .then(startGraph)
      .then(queuePull)
      .then(executePull)
      .then(executeFailingPush)
      .expect(replaySafety and state.suspended and state.sinkReleased and state.cancellations == 0)
      .then(executeCancellation)
      .expect(replaySafety and state.completed and state.cancellations == 1)

  run preStartFailureContinuesReplayTest =
    createFailingPreStartGraph
      .then(startWithPreStartFailure)
      .expect(replaySafety and state.lifecycle == ["startSource", "stopSource", "startSink"])
      .then(executeFailure)
      .expect(replaySafety and state.completed and state.failedSignals == 1)

  run postStopFailureAndFinishReplayTest =
    createFailingPostStopGraph
      .then(startGraph)
      .then(queuePull)
      .then(executePullWithPostStopError)
      .expect(replaySafety and state.postStopErrorSeen and state.pendingPayload)
      .then(finishGraph)
      .expect(replaySafety and state.finished and not(state.completed) and state.payloadDrops == 1 and state.received == [])

  run postStopFailureAndDeliveryReplayTest =
    createFailingPostStopGraph
      .then(startGraph)
      .then(queuePull)
      .then(executePullWithPostStopError)
      .then(executeElement)
      .expect(invariant and state.postStopErrorSeen and state.received == [7] and state.payloadDrops == 1 and state.suspended)
      .then(executeCompletion)
      .expect(invariant and state.completed and state.completedSignals == 1 and state.payloadDrops == 1)
}
