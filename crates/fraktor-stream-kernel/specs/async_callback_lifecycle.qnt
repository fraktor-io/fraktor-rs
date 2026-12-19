// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of what a running AsyncCallback does with its queued inputs
// when its handler fails and when its stage stops (Pekko v2.0.0, commit
// 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-608
//     (runAsyncInput: a handler exception fails its promise, then the stage)
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1483-1506,1654-1667
//     (invokeWithFeedback after the stop, afterPostStop fails the waiting promises)
//
// async_callback_map.qnt covers the start (early events) and the stop of an idle callback. This
// module covers the inputs that are queued, not yet run, when the handler fails or the stage stops,
// and a payload whose Drop invokes the callback again (the Rust-specific in-flight, unrun Drop and
// re-entry cases).
//
// This replay starts after initialization. AsyncCallbackPhase is Running (0) or Stopped (1).
module async_callback_lifecycle {
  pure val MAX_QUEUED = 2
  pure val MAX_INVOKED = 4

  // 0 = the stage runs, 1 = the stage stopped.
  var phase: int
  var invoked: int
  var queued: int
  var pending: int
  var done: int
  var failed: int
  var handlerRuns: int
  var ranAfterStop: bool
  var stageFailed: bool
  var reentriesRejected: int
  var reentryAccepted: bool

  action init: bool = all {
    phase' = 0,
    invoked' = 0,
    queued' = 0,
    pending' = 0,
    done' = 0,
    failed' = 0,
    handlerRuns' = 0,
    ranAfterStop' = false,
    stageFailed' = false,
    reentriesRejected' = 0,
    reentryAccepted' = false,
  }

  // GraphStage.scala:1483-1520 - invokeWithFeedback on a running stage queues one input.
  action invokeWithFeedback: bool = all {
    phase == 0,
    queued < MAX_QUEUED,
    invoked < MAX_INVOKED,
    phase' = phase,
    invoked' = invoked + 1,
    queued' = queued + 1,
    pending' = pending + 1,
    done' = done,
    failed' = failed,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  // GraphInterpreter.scala:590-596 - the handler returns: its feedback succeeds.
  action runOk: bool = all {
    phase == 0,
    queued > 0,
    phase' = phase,
    invoked' = invoked,
    queued' = queued - 1,
    pending' = pending - 1,
    done' = done + 1,
    failed' = failed,
    handlerRuns' = handlerRuns + 1,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  // GraphInterpreter.scala:597-603 - the handler fails: its feedback fails, then the stage fails.
  // The stage stops at once (afterPostStop): every other queued input is discarded without running,
  // its feedback fails, and the Drop of its payload invokes the callback again, which is rejected.
  action runFails: bool = all {
    phase == 0,
    queued > 0,
    phase' = 1,
    invoked' = invoked,
    queued' = 0,
    pending' = 0,
    done' = done,
    failed' = failed + pending,
    handlerRuns' = handlerRuns + 1,
    ranAfterStop' = ranAfterStop,
    stageFailed' = true,
    reentriesRejected' = reentriesRejected + (queued - 1),
    reentryAccepted' = reentryAccepted,
  }

  // GraphStage.scala:1654-1667 - the stage stops with inputs still queued: they never run, their
  // feedbacks fail, and each payload's Drop invokes the stopped callback, which rejects it.
  action stopWithQueued: bool = all {
    phase == 0,
    phase' = 1,
    invoked' = invoked,
    queued' = 0,
    pending' = 0,
    done' = done,
    failed' = failed + pending,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected + queued,
    reentryAccepted' = reentryAccepted,
  }

  // GraphStage.scala:1499-1503 - invokeWithFeedback after the stop fails at once.
  action invokeAfterStop: bool = all {
    phase == 1,
    invoked < MAX_INVOKED,
    phase' = phase,
    invoked' = invoked + 1,
    queued' = queued,
    pending' = pending,
    done' = done,
    failed' = failed + 1,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  action idle: bool = all {
    phase' = phase,
    invoked' = invoked,
    queued' = queued,
    pending' = pending,
    done' = done,
    failed' = failed,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  action step: bool = any {
    invokeWithFeedback,
    runOk,
    runFails,
    stopWithQueued,
    invokeAfterStop,
    idle,
  }

  // --- Invariants ---
  val feedbackConserved = invoked == pending + done + failed
  val queuedHaveFeedback = queued == pending
  val stoppedSettlesEverything = (phase == 1) implies (queued == 0 and pending == 0)
  val noHandlerAfterStop = not(ranAfterStop)
  val reentryAfterStopRejected = not(reentryAccepted)
  val failureStopsStage = stageFailed implies (phase == 1 and failed >= 1)

  val invariant = and {
    feedbackConserved,
    queuedHaveFeedback,
    stoppedSettlesEverything,
    noHandlerAfterStop,
    reentryAfterStopRejected,
    failureStopsStage,
  }

  // --- Negative-control bug actions (not in step) ---
  // The failing handler's feedback is left waiting (the bug fixed in #2533).
  action bugFailureLeavesFeedback: bool = all {
    phase == 0,
    queued > 0,
    phase' = 1,
    invoked' = invoked,
    queued' = 0,
    pending' = pending,
    done' = done,
    failed' = failed,
    handlerRuns' = handlerRuns + 1,
    ranAfterStop' = ranAfterStop,
    stageFailed' = true,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  // The stop drops the queued inputs without failing their feedbacks.
  action bugSilentDiscard: bool = all {
    phase == 0,
    queued > 0,
    phase' = 1,
    invoked' = invoked,
    queued' = 0,
    pending' = 0,
    done' = done,
    failed' = failed,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = reentryAccepted,
  }

  // A discarded payload's Drop re-enters the stopped callback and its input is accepted.
  action bugReentryAccepted: bool = all {
    phase == 1,
    phase' = phase,
    invoked' = invoked,
    queued' = queued,
    pending' = pending,
    done' = done,
    failed' = failed,
    handlerRuns' = handlerRuns,
    ranAfterStop' = ranAfterStop,
    stageFailed' = stageFailed,
    reentriesRejected' = reentriesRejected,
    reentryAccepted' = true,
  }

  action mutantStep: bool = any { step, bugSilentDiscard }

  // --- Positive witness runs ---
  run handlerFailureFailsFeedbackAndStageTest =
    init
      .then(invokeWithFeedback)
      .then(runOk)
      .then(invokeWithFeedback)
      .then(invokeWithFeedback)
      .then(runFails)
      .then(invokeAfterStop)
      .expect(and {
        invariant,
        done == 1,
        failed == 3,
        stageFailed,
        reentriesRejected == 1,
      })

  run stopWithQueuedInputsTest =
    init
      .then(invokeWithFeedback)
      .then(invokeWithFeedback)
      .then(stopWithQueued)
      .then(invokeAfterStop)
      .expect(and {
        invariant,
        handlerRuns == 0,
        failed == 3,
        reentriesRejected == 2,
        not(stageFailed),
      })

  // --- Negative-control runs ---
  run bugFailureLeavesFeedbackTest =
    init
      .then(invokeWithFeedback)
      .then(bugFailureLeavesFeedback)
      .expect(not(stoppedSettlesEverything) and not(invariant))

  run bugSilentDiscardTest =
    init
      .then(invokeWithFeedback)
      .then(invokeWithFeedback)
      .then(bugSilentDiscard)
      .expect(not(feedbackConserved) and not(invariant))

  run bugReentryAcceptedTest =
    init
      .then(stopWithQueued)
      .then(bugReentryAccepted)
      .expect(not(reentryAfterStopRejected) and not(invariant))
}
