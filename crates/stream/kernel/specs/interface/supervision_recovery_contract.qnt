// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of stream supervision directives, error recovery,
// error mapping, and wireTap error isolation (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:20-106
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-85,279-352,440-444,627-632,2353-2441,2515-2525
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:902-1158
module supervision_recovery {
  // A materialization fixes one route. Stop, Resume, Restart and Continue
  // exercise different deciders within the supervision family.
  type State = {
    route: str, phase: int, emittedCount: int, calls: int, maxRetries: int,
    attempts: int, errorMapped: bool, stoppedAt: int, gateArmed: bool,
  }
  var st: State

  action start(route: str, limit: int): bool =
    st' = { route: route, phase: 0, emittedCount: 0, calls: 0,
      maxRetries: limit, attempts: 0, errorMapped: false, stoppedAt: -1, gateArmed: true }

  action init = any {
    start("stop", 0), start("resume", 0), start("restart", 0), start("continue", 0),
    start("recover", 0), start("retry", 2), start("retry", 1), start("retry", -1),
    start("complete", 0), start("map", 0), start("tap", 0),
  }

  action processOkElem = all {
    st.phase == 0, st.emittedCount < 4,
    Set("stop", "continue", "recover", "complete", "map").contains(st.route) or (st.route == "tap" and st.calls == 1),
    st' = { ...st, emittedCount: st.emittedCount + 1 },
  }

  action failWithStop = all {
    st.route == "stop", st.phase == 0,
    st' = { ...st, phase: 2, stoppedAt: st.emittedCount },
  }

  // After the first callback throws, a successful element exposes whether
  // the one-shot handler was consumed or re-armed (FlowDoOnFirstSpec).
  action failWithResume = all {
    st.route == "resume", st.calls == 0,
    st' = { ...st, calls: 1, gateArmed: false },
  }

  action failWithRestart = all {
    st.route == "restart", st.calls == 0,
    st' = { ...st, calls: 1, gateArmed: true },
  }

  action probeFirst = all {
    Set("resume", "restart").contains(st.route), st.calls > 0, st.emittedCount < 3,
    st' = { ...st, emittedCount: st.emittedCount + 1, gateArmed: false,
      calls: if (st.gateArmed) st.calls + 1 else st.calls },
  }

  action onErrorContinueMatch = all {
    st.route == "continue", st.calls < 3,
    st' = { ...st, calls: st.calls + 1 },
  }

  action recoverMatch = all {
    st.route == "recover", st.phase == 0,
    st' = { ...st, phase: 1, emittedCount: st.emittedCount + 1 },
  }

  action recoverWithSwitch = all {
    st.route == "retry", st.phase == 0, st.attempts < 3,
    st.maxRetries < 0 or st.attempts < st.maxRetries,
    st' = { ...st, attempts: st.attempts + 1 },
  }

  action recoverWithExhausted = all {
    st.route == "retry", st.phase == 0, st.maxRetries >= 0, st.attempts == st.maxRetries,
    st' = { ...st, phase: 2 },
  }

  action onErrorCompleteMatch = all {
    st.route == "complete", st.phase == 0,
    st' = { ...st, phase: 1 },
  }

  action mapErrorTransform = all {
    st.route == "map", st.phase == 0,
    st' = { ...st, phase: 2, errorMapped: true },
  }

  action wireTapFailIsolated = all {
    st.route == "tap", st.calls == 0,
    st' = { ...st, emittedCount: st.emittedCount + 1, calls: 1 },
  }

  action postStopPush = all { st.stoppedAt >= 0, st' = st }

  action idle = st' = st

  action step = any {
    processOkElem, failWithStop, postStopPush, failWithResume, failWithRestart, probeFirst,
    onErrorContinueMatch, recoverMatch, recoverWithSwitch, recoverWithExhausted,
    onErrorCompleteMatch, mapErrorTransform, wireTapFailIsolated, idle,
  }

  val stopTerminatesWithFailure =
    (st.stoppedAt >= 0) implies (st.phase == 2 and st.emittedCount == st.stoppedAt)
  val resumePreservesAccState =
    (st.route == "resume" and st.calls > 0) implies (st.calls == 1 and not(st.gateArmed))
  val restartResetsAccState =
    (st.route == "restart" and st.calls > 0) implies
      (if (st.emittedCount == 0) st.gateArmed else st.calls == 2)
  val recoverWithRespectsMaxRetries = (st.maxRetries >= 0) implies (st.attempts <= st.maxRetries)
  val wireTapErrorNeverFailsStage = (st.route == "tap") implies (st.phase != 2)
  val errorMappedOnlyWhenFailed = st.errorMapped implies (st.phase == 2)

  val invariant = and {
    stopTerminatesWithFailure, resumePreservesAccState, restartResetsAccState,
    recoverWithRespectsMaxRetries, wireTapErrorNeverFailsStage, errorMappedOnlyWhenFailed,
  }

  action bugEmitAfterStop = all {
    st.stoppedAt >= 0, st' = { ...st, emittedCount: st.emittedCount + 1 },
  }

  action bugResumeResetsAcc = all {
    st.route == "resume", st.calls == 1, st.emittedCount == 0,
    st' = { ...st, calls: 2, emittedCount: 1 },
  }

  action bugRestartKeepsDirtyAcc = all {
    st.route == "restart", st.calls == 1, st.emittedCount == 0,
    st' = { ...st, gateArmed: false, emittedCount: 1 },
  }

  action bugRecoverWithExceedsBudget = all {
    st.route == "retry", st.attempts == st.maxRetries,
    st' = { ...st, attempts: st.attempts + 1 },
  }

  action bugWireTapFailsStage = all {
    st.route == "tap", st' = { ...st, calls: 1, phase: 2 },
  }

  action bugMapErrorWithoutFailure = all {
    st.route == "map", st' = { ...st, phase: 1, errorMapped: true },
  }

  run supervisionDirectivesLifecycleTest = start("stop", 0)
    .then(processOkElem)
    .then(failWithStop)
    .then(postStopPush)
    .expect(st.phase == 2 and invariant)

  run resumeTest = start("resume", 0)
    .then(failWithResume)
    .then(probeFirst)
    .then(probeFirst)
    .expect(st.calls == 1 and invariant)

  run restartTest = start("restart", 0)
    .then(failWithRestart)
    .then(probeFirst)
    .then(probeFirst)
    .expect(st.calls == 2 and invariant)

  run continueTest = start("continue", 0)
    .then(onErrorContinueMatch)
    .then(processOkElem)
    .expect(st.calls == 1 and invariant)

  run recoverTest = start("recover", 0)
    .then(processOkElem)
    .then(recoverMatch)
    .expect(st.phase == 1 and st.emittedCount == 2 and invariant)

  run recoverWithBoundedRetriesTest = start("retry", 2)
    .then(recoverWithSwitch)
    .then(recoverWithSwitch)
    .then(recoverWithExhausted)
    .expect(st.phase == 2 and st.attempts == 2 and invariant)

  run onErrorCompleteTest = start("complete", 0)
    .then(processOkElem)
    .then(onErrorCompleteMatch)
    .expect(st.phase == 1 and invariant)

  run mapErrorFailureTest = start("map", 0)
    .then(mapErrorTransform)
    .expect(st.phase == 2 and st.errorMapped and invariant)

  run wireTapTest = start("tap", 0)
    .then(wireTapFailIsolated)
    .then(processOkElem)
    .expect(st.emittedCount == 2 and st.calls == 1 and invariant)

  run bugEmitAfterStopTest = start("stop", 0)
    .then(failWithStop)
    .then(bugEmitAfterStop)
    .expect(not(stopTerminatesWithFailure))

  run bugResumeResetsAccTest = start("resume", 0)
    .then(failWithResume)
    .then(bugResumeResetsAcc)
    .expect(not(resumePreservesAccState))

  run bugRestartKeepsDirtyAccTest = start("restart", 0)
    .then(failWithRestart)
    .then(bugRestartKeepsDirtyAcc)
    .expect(not(restartResetsAccState))

  run bugRecoverWithExceedsBudgetTest = start("retry", 1)
    .then(recoverWithSwitch)
    .then(bugRecoverWithExceedsBudget)
    .expect(not(recoverWithRespectsMaxRetries))

  run bugWireTapFailsStageTest = start("tap", 0)
    .then(bugWireTapFailsStage)
    .expect(not(wireTapErrorNeverFailsStage))

  run bugMapErrorWithoutFailureTest = start("map", 0)
    .then(bugMapErrorWithoutFailure)
    .expect(not(errorMappedOnlyWhenFailed))
}
