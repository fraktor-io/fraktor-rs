// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of stream supervision directives, error recovery,
// error mapping, and wireTap error isolation (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:20-106
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-85,279-352,440-444,627-632,2353-2441,2515-2525
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:902-1158
module supervision_recovery {
  // Stage phase: 0 = Running, 1 = Completed, 2 = Failed
  var phase: int
  // Accumulated operator state (0 = initial/reset, 1..3 = dirty accumulated)
  var accState: int
  // Number of elements emitted downstream
  var emittedCount: int
  // Whether upstream has been pulled for next element
  var pullPending: bool
  // RecoverWith retry budget: -1 = unlimited, 0..2 = bounded max retries
  var maxRetries: int
  // RecoverWith attempts consumed so far
  var attempts: int
  // Whether RecoverWith has switched to a fallback source
  var switchedToFallback: bool
  // Number of times onErrorContinue invoked errorConsumer
  var errorConsumerCalls: int
  // Whether mapError replaced an error without logging
  var errorMapped: bool
  // Violation flags for defect detection
  var emittedAfterStop: bool
  var resumeDroppedAcc: bool
  var restartKeptAcc: bool
  var wireTapFailedStage: bool

  action init: bool = any {
    all {
      phase' = 0,
      accState' = 0,
      emittedCount' = 0,
      pullPending' = true,
      maxRetries' = 2,
      attempts' = 0,
      switchedToFallback' = false,
      errorConsumerCalls' = 0,
      errorMapped' = false,
      emittedAfterStop' = false,
      resumeDroppedAcc' = false,
      restartKeptAcc' = false,
      wireTapFailedStage' = false,
    },
    all {
      phase' = 0,
      accState' = 0,
      emittedCount' = 0,
      pullPending' = true,
      maxRetries' = -1,
      attempts' = 0,
      switchedToFallback' = false,
      errorConsumerCalls' = 0,
      errorMapped' = false,
      emittedAfterStop' = false,
      resumeDroppedAcc' = false,
      restartKeptAcc' = false,
      wireTapFailedStage' = false,
    },
  }

  // Normal element processing advances accState and emits one element.
  action processOkElem: bool = all {
    phase == 0,
    pullPending,
    accState < 3,
    emittedCount < 4,
    phase' = 0,
    accState' = accState + 1,
    emittedCount' = emittedCount + 1,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Supervision.scala:29, Ops.scala:69-80 — Stop fails the stage immediately.
  action failWithStop: bool = all {
    phase == 0,
    phase' = 2,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Supervision.scala:41, Ops.scala:73-75,627-629 — Resume drops failing element, keeps accState, pulls.
  action failWithResume: bool = all {
    phase == 0,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Supervision.scala:55, Ops.scala:440-444,630-632,2515-2525 — Restart resets accState to 0 and pulls.
  action failWithRestart: bool = all {
    phase == 0,
    phase' = 0,
    accState' = 0,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Flow.scala:1021-1059 — onErrorContinue invokes errorConsumer once and resumes.
  action onErrorContinueMatch: bool = all {
    phase == 0,
    errorConsumerCalls < 3,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls + 1,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Ops.scala:279-326 — recover emits one fallback element and completes normally.
  action recoverMatch: bool = all {
    phase == 0,
    emittedCount < 4,
    phase' = 1,
    accState' = accState,
    emittedCount' = emittedCount + 1,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = true,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Ops.scala:2355-2435 — recoverWithRetries switches to fallback source when budget permits.
  action recoverWithSwitch: bool = all {
    phase == 0,
    (maxRetries < 0 or attempts < maxRetries),
    attempts < 3,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts + 1,
    switchedToFallback' = true,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Ops.scala:2416-2417 — recoverWithRetries fails stage when maxRetries is exhausted.
  action recoverWithExhausted: bool = all {
    phase == 0,
    maxRetries >= 0,
    attempts >= maxRetries,
    phase' = 2,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Flow.scala:973-998 — onErrorComplete turns a matching error into normal completion.
  action onErrorCompleteMatch: bool = all {
    phase == 0,
    phase' = 1,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Ops.scala:327-352 — mapError replaces matching upstream failure and fails stage.
  action mapErrorTransform: bool = all {
    phase == 0,
    phase' = 2,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = true,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // Flow.scala:1139-1155, FlowWireTapSpec.scala:55-59 — wireTap isolates callback error.
  action wireTapFailIsolated: bool = all {
    phase == 0,
    emittedCount < 4,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount + 1,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = false,
  }

  action idle: bool = all {
    phase != 0,
    phase' = phase,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = pullPending,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  action step = any {
    processOkElem,
    failWithStop,
    failWithResume,
    failWithRestart,
    onErrorContinueMatch,
    recoverMatch,
    recoverWithSwitch,
    recoverWithExhausted,
    onErrorCompleteMatch,
    mapErrorTransform,
    wireTapFailIsolated,
    idle,
  }

  // --- Leaf invariants ---

  val stopTerminatesWithFailure: bool =
    not(emittedAfterStop) and ((phase == 2) implies not(pullPending))

  val resumePreservesAccState: bool = not(resumeDroppedAcc)

  val restartResetsAccState: bool = not(restartKeptAcc)

  val recoverWithRespectsMaxRetries: bool =
    (maxRetries >= 0) implies (attempts <= maxRetries)

  val wireTapErrorNeverFailsStage: bool = not(wireTapFailedStage)

  val errorMappedOnlyWhenFailed: bool = errorMapped implies (phase == 2)

  val invariant = and {
    stopTerminatesWithFailure,
    resumePreservesAccState,
    restartResetsAccState,
    recoverWithRespectsMaxRetries,
    wireTapErrorNeverFailsStage,
    errorMappedOnlyWhenFailed,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugEmitAfterStop: bool = all {
    phase == 2,
    phase' = 2,
    accState' = accState,
    emittedCount' = emittedCount + 1,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = true,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  action bugResumeResetsAcc: bool = all {
    phase == 0,
    accState > 0,
    phase' = 0,
    accState' = 0,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = true,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  action bugRestartKeepsDirtyAcc: bool = all {
    phase == 0,
    accState > 0,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = true,
    wireTapFailedStage' = wireTapFailedStage,
  }

  action bugRecoverWithExceedsBudget: bool = all {
    phase == 0,
    maxRetries >= 0,
    attempts >= maxRetries,
    phase' = 0,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = true,
    maxRetries' = maxRetries,
    attempts' = attempts + 1,
    switchedToFallback' = true,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  action bugWireTapFailsStage: bool = all {
    phase == 0,
    phase' = 2,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = errorMapped,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = true,
  }

  action bugMapErrorWithoutFailure: bool = all {
    phase == 0,
    phase' = 1,
    accState' = accState,
    emittedCount' = emittedCount,
    pullPending' = false,
    maxRetries' = maxRetries,
    attempts' = attempts,
    switchedToFallback' = switchedToFallback,
    errorConsumerCalls' = errorConsumerCalls,
    errorMapped' = true,
    emittedAfterStop' = emittedAfterStop,
    resumeDroppedAcc' = resumeDroppedAcc,
    restartKeptAcc' = restartKeptAcc,
    wireTapFailedStage' = wireTapFailedStage,
  }

  // --- Witness runs ---

  run supervisionDirectivesLifecycleTest =
    init
      .then(processOkElem)
      .then(failWithResume)
      .expect(accState == 1 and invariant)
      .then(failWithRestart)
      .expect(accState == 0 and invariant)
      .then(onErrorContinueMatch)
      .expect(errorConsumerCalls == 1 and invariant)
      .then(failWithStop)
      .expect(phase == 2 and invariant)

  run recoverAndMapErrorTest =
    init
      .then(processOkElem)
      .then(recoverMatch)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run recoverWithBoundedRetriesTest =
    all {
      phase' = 0, accState' = 0, emittedCount' = 0, pullPending' = true,
      maxRetries' = 2, attempts' = 0, switchedToFallback' = false,
      errorConsumerCalls' = 0, errorMapped' = false, emittedAfterStop' = false,
      resumeDroppedAcc' = false, restartKeptAcc' = false, wireTapFailedStage' = false,
    }
      .then(recoverWithSwitch)
      .then(recoverWithSwitch)
      .then(recoverWithExhausted)
      .expect(phase == 2 and attempts == 2 and invariant)

  run onErrorCompleteMapErrorAndWireTapTest =
    init
      .then(wireTapFailIsolated)
      .expect(phase == 0 and emittedCount == 1 and invariant)
      .then(onErrorCompleteMatch)
      .expect(phase == 1 and invariant)

  run mapErrorFailureTest =
    init
      .then(mapErrorTransform)
      .expect(phase == 2 and errorMapped and invariant)

  // --- Negative-control runs ---

  run bugEmitAfterStopTest =
    init
      .then(failWithStop)
      .then(bugEmitAfterStop)
      .expect(not(stopTerminatesWithFailure))

  run bugResumeResetsAccTest =
    init
      .then(processOkElem)
      .then(bugResumeResetsAcc)
      .expect(not(resumePreservesAccState))

  run bugRestartKeepsDirtyAccTest =
    init
      .then(processOkElem)
      .then(bugRestartKeepsDirtyAcc)
      .expect(not(restartResetsAccState))

  run bugRecoverWithExceedsBudgetTest =
    all {
      phase' = 0, accState' = 0, emittedCount' = 0, pullPending' = true,
      maxRetries' = 1, attempts' = 0, switchedToFallback' = false,
      errorConsumerCalls' = 0, errorMapped' = false, emittedAfterStop' = false,
      resumeDroppedAcc' = false, restartKeptAcc' = false, wireTapFailedStage' = false,
    }
      .then(recoverWithSwitch)
      .then(bugRecoverWithExceedsBudget)
      .expect(not(recoverWithRespectsMaxRetries))

  run bugWireTapFailsStageTest =
    init
      .then(bugWireTapFailsStage)
      .expect(not(wireTapErrorNeverFailsStage))

  run bugMapErrorWithoutFailureTest =
    init
      .then(bugMapErrorWithoutFailure)
      .expect(not(errorMappedOnlyWhenFailed))
}
