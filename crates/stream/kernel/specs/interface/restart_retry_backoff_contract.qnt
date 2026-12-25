// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of RestartSource / RestartFlow / RestartSink
// (RestartWithBackoffLogic) and RetryFlow (RetryFlowCoordinator)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/RestartSettings.scala:25-114
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/RestartFlow.scala:148-385
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/RestartSource.scala:28-96
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/RestartSink.scala:28-74
//   - stream/src/main/scala/org/apache/pekko/stream/impl/RetryFlowCoordinator.scala:45-161
module restart_retry_backoff {
  pure val MAX_RESTARTS = 2
  pure val MAX_RETRIES = 2

  // RestartFlow.scala:305-312 — unlimited (maxR < 0) never reaches max restarts
  pure def isMaxRestartsReached(count: int, maxR: int): bool =
    (maxR >= 0) and (count >= maxR)

  // RestartWithBackoffLogic state
  var restartCount: int
  var resetDeadlineOverdue: bool
  var inBackoff: bool
  var finishing: bool
  var restartTerminated: bool
  var restartedAfterLimitOrFinish: bool

  // RetryFlowCoordinator state
  var elemInProgress: bool
  var retryNo: int
  var extUpstreamClosed: bool
  var retryStageFailed: bool
  var retryStageCompleted: bool
  var completedWhileRetryInProgress: bool

  action init: bool = all {
    restartCount' = 0,
    resetDeadlineOverdue' = false,
    inBackoff' = false,
    finishing' = false,
    restartTerminated' = false,
    restartedAfterLimitOrFinish' = false,
    elemInProgress' = false,
    retryNo' = 0,
    extUpstreamClosed' = false,
    retryStageFailed' = false,
    retryStageCompleted' = false,
    completedWhileRetryInProgress' = false,
  }

  // Shared restart scheduling transition that derives violation from pre-transition finishing/limit state
  action doScheduleRestart: bool = {
    val effectiveCount = if (resetDeadlineOverdue) 0 else restartCount
    val forbidden = finishing or (effectiveCount >= MAX_RESTARTS)
    all {
      restartCount' = effectiveCount + 1,
      resetDeadlineOverdue' = false,
      inBackoff' = true,
      finishing' = finishing,
      restartTerminated' = restartTerminated,
      restartedAfterLimitOrFinish' = (restartedAfterLimitOrFinish or forbidden),
      elemInProgress' = elemInProgress,
      retryNo' = retryNo,
      extUpstreamClosed' = extUpstreamClosed,
      retryStageFailed' = retryStageFailed,
      retryStageCompleted' = retryStageCompleted,
      completedWhileRetryInProgress' = completedWhileRetryInProgress,
    }
  }

  // RestartFlow.scala:292-299 — external upstream closes while running -> enters finishing (not yet terminated)
  action beginFinishing: bool = all {
    not(inBackoff),
    not(finishing),
    not(restartTerminated),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = true,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RestartFlow.scala:123-125 — EagerTerminateInput during backoff terminates stage immediately
  action upstreamFinishInBackoff: bool = all {
    inBackoff,
    not(restartTerminated),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = false,
    finishing' = true,
    restartTerminated' = true,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RestartFlow.scala:305-322 — inner failure triggers restart if not finishing and below maxRestarts
  action innerFailScheduleRestart: bool = all {
    not(inBackoff),
    not(finishing),
    not(restartTerminated),
    (if (resetDeadlineOverdue) 0 else restartCount) < MAX_RESTARTS,
    doScheduleRestart,
  }

  // RestartFlow.scala:325-328 — backoff timer fires, restarts graph, sets new resetDeadline
  action restartTimerFire: bool = all {
    inBackoff,
    not(restartTerminated),
    restartCount' = restartCount,
    resetDeadlineOverdue' = false,
    inBackoff' = false,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // Time advances past maxRestartsWithin resetDeadline
  action markResetDeadlineOverdue: bool = all {
    not(inBackoff),
    not(resetDeadlineOverdue),
    not(restartTerminated),
    restartCount' = restartCount,
    resetDeadlineOverdue' = true,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RestartFlow.scala:277-283 — limit reached or finishing propagates termination
  action innerFailTerminate: bool = all {
    not(inBackoff),
    not(restartTerminated),
    (finishing or (not(resetDeadlineOverdue) and restartCount == MAX_RESTARTS)),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = false,
    finishing' = true,
    restartTerminated' = true,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RetryFlowCoordinator.scala:70-75 — external element enters inner flow
  action retryPushExternal: bool = all {
    not(elemInProgress),
    not(extUpstreamClosed),
    not(retryStageFailed),
    not(retryStageCompleted),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = true,
    retryNo' = 0,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RetryFlowCoordinator.scala:112-116,146-152 — decideRetry returns Some(next) while retryNo < maxRetries
  action retryPlanAnother: bool = all {
    elemInProgress,
    retryNo < MAX_RETRIES,
    not(retryStageFailed),
    not(retryStageCompleted),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = true,
    retryNo' = retryNo + 1,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RetryFlowCoordinator.scala:111,114,136-144 — emit result externally and complete if externalIn closed
  action retryEmitResult: bool = all {
    elemInProgress,
    not(retryStageFailed),
    not(retryStageCompleted),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = false,
    retryNo' = 0,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = extUpstreamClosed,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RetryFlowCoordinator.scala:77-80 — externalIn closes; complete only if elemInProgress is empty
  action retryExternalUpstreamFinish: bool = all {
    not(extUpstreamClosed),
    not(retryStageFailed),
    not(retryStageCompleted),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = true,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = not(elemInProgress),
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  // RetryFlowCoordinator.scala:117-121 — spurious element when elemInProgress is empty fails stage
  action retrySpuriousInnerPush: bool = all {
    not(elemInProgress),
    not(retryStageFailed),
    not(retryStageCompleted),
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = false,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = true,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  action idle: bool = all {
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  action step: bool = any {
    beginFinishing,
    upstreamFinishInBackoff,
    innerFailScheduleRestart,
    restartTimerFire,
    markResetDeadlineOverdue,
    innerFailTerminate,
    retryPushExternal,
    retryPlanAnother,
    retryEmitResult,
    retryExternalUpstreamFinish,
    retrySpuriousInnerPush,
    idle,
  }

  // --- Invariants ---
  val restartCountNeverExceedsMax = restartCount >= 0 and restartCount <= MAX_RESTARTS
  val noRestartWhenFinishingOrLimit = not(restartedAfterLimitOrFinish)
  val retryNoNeverExceedsMaxRetries = retryNo >= 0 and retryNo <= MAX_RETRIES
  val extFinishWaitsForInProgressRetry = not(completedWhileRetryInProgress) and (retryStageCompleted implies not(elemInProgress))

  val invariant = and {
    restartCountNeverExceedsMax,
    noRestartWhenFinishingOrLimit,
    retryNoNeverExceedsMaxRetries,
    extFinishWaitsForInProgressRetry,
  }

  // --- Negative-control bug actions (share doScheduleRestart to derive violation from pre-state) ---
  action bugRestartAfterMaxReached: bool = all {
    restartCount == MAX_RESTARTS,
    not(resetDeadlineOverdue),
    doScheduleRestart,
  }

  action bugRestartWhileFinishing: bool = all {
    finishing,
    not(restartTerminated),
    doScheduleRestart,
  }

  action bugRetryBeyondMaxRetries: bool = all {
    elemInProgress,
    retryNo == MAX_RETRIES,
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = true,
    retryNo' = retryNo + 1,
    extUpstreamClosed' = extUpstreamClosed,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = retryStageCompleted,
    completedWhileRetryInProgress' = completedWhileRetryInProgress,
  }

  action bugCompleteWhileRetryInProgress: bool = all {
    elemInProgress,
    restartCount' = restartCount,
    resetDeadlineOverdue' = resetDeadlineOverdue,
    inBackoff' = inBackoff,
    finishing' = finishing,
    restartTerminated' = restartTerminated,
    restartedAfterLimitOrFinish' = restartedAfterLimitOrFinish,
    elemInProgress' = elemInProgress,
    retryNo' = retryNo,
    extUpstreamClosed' = true,
    retryStageFailed' = retryStageFailed,
    retryStageCompleted' = true,
    completedWhileRetryInProgress' = elemInProgress,
  }

  action mutantStep: bool = any { step, bugRestartAfterMaxReached }

  // --- Positive witness runs ---
  run restartWindowResetAndLimitTest =
    init
      .then(innerFailScheduleRestart)
      .then(restartTimerFire)
      .then(markResetDeadlineOverdue)
      .then(innerFailScheduleRestart)
      .then(restartTimerFire)
      .then(beginFinishing)
      .then(innerFailTerminate)
      .expect(and {
        invariant,
        not(isMaxRestartsReached(100, -1)),
        isMaxRestartsReached(MAX_RESTARTS, MAX_RESTARTS),
        restartCount == 1,
        finishing,
        restartTerminated,
      })

  run restartUpstreamFinishInBackoffTest =
    init
      .then(innerFailScheduleRestart)
      .then(upstreamFinishInBackoff)
      .expect(and {
        invariant,
        not(inBackoff),
        finishing,
        restartTerminated,
      })

  run retryFlowBackoffAndFinishTest =
    init
      .then(retryPushExternal)
      .then(retryPlanAnother)
      .then(retryExternalUpstreamFinish)
      .then(retryEmitResult)
      .expect(and {
        invariant,
        retryStageCompleted,
        not(elemInProgress),
      })

  run retrySpuriousInnerPushFailsTest =
    init
      .then(retrySpuriousInnerPush)
      .expect(and {
        invariant,
        retryStageFailed,
      })

  // --- Negative-control runs ---
  run bugRestartAfterMaxReachedTest =
    init
      .then(innerFailScheduleRestart)
      .then(restartTimerFire)
      .then(innerFailScheduleRestart)
      .then(restartTimerFire)
      .then(bugRestartAfterMaxReached)
      .expect(not(restartCountNeverExceedsMax) and not(noRestartWhenFinishingOrLimit) and not(invariant))

  run bugRestartWhileFinishingTest =
    init
      .then(beginFinishing)
      .then(bugRestartWhileFinishing)
      .expect(not(noRestartWhenFinishingOrLimit) and not(invariant))

  run bugRetryBeyondMaxRetriesTest =
    init
      .then(retryPushExternal)
      .then(retryPlanAnother)
      .then(retryPlanAnother)
      .then(bugRetryBeyondMaxRetries)
      .expect(not(retryNoNeverExceedsMaxRetries) and not(invariant))

  run bugCompleteWhileRetryInProgressTest =
    init
      .then(retryPushExternal)
      .then(bugCompleteWhileRetryInProgress)
      .expect(not(extFinishWaitsForInProgressRetry) and not(invariant))
}
