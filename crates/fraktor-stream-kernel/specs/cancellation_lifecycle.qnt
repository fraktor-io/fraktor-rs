// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of CancellationStrategy (including AfterDelay)
// and lifecycle hooks (DoOnCancel, DoOnFirst with Restart, Sink.onComplete)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:459-567
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:768-795,932-955
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnCancel.scala:33-59
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnFirst.scala:34-77
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CancellationStrategySpec.scala:25-287
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:31-105
module cancellation_lifecycle {
  // Strategy: 0 = CompleteStage, 1 = FailStage, 2 = PropagateFailure
  var effectiveStrategy: int
  // Whether AfterDelay wrapper delays upstream cancel(in, cause)
  var useAfterDelay: bool
  // Cancel cause: 0 = NoMoreElementsNeeded, 1 = StageWasCompleted, 2 = Failure
  var cancelCause: int
  // Whether upstream cancel propagation is delayed on timer
  var delayPending: bool
  var upstreamCancelSent: bool
  // Whether cancelStage was invoked (vs normal upstreamComplete)
  var cancelStageInvoked: bool
  // Stage outcome: 0 = Running, 1 = Completed, 2 = Failed
  var outcome: int
  // First terminal outcome recorded (0 = not yet terminal)
  var firstTerminalOutcome: int
  // Lifecycle hook counters & DoOnFirst armed state
  var doOnCancelCalls: int
  var doOnCancelNormal: bool
  var doOnFirstArmed: bool
  var doOnFirstCalls: int
  var doOnFirstRestarts: int
  var elementsSeen: int
  var onCompleteCalls: int

  pure def resolveOutcome(strat: int, cause: int): int =
    if (strat == 0) 1
    else if (strat == 1) 2
    else if (cause == 0 or cause == 1) 1
    else 2

  action init: bool =
    nondet strat = oneOf(Set(0, 1, 2))
    nondet delayed = oneOf(Set(false, true))
    nondet cause = oneOf(Set(0, 1, 2))
    all {
      effectiveStrategy' = strat,
      useAfterDelay' = delayed,
      cancelCause' = cause,
      delayPending' = false,
      upstreamCancelSent' = false,
      cancelStageInvoked' = false,
      outcome' = 0,
      firstTerminalOutcome' = 0,
      doOnCancelCalls' = 0,
      doOnCancelNormal' = false,
      doOnFirstArmed' = true,
      doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0,
      elementsSeen' = 0,
      onCompleteCalls' = 0,
    }

  // GraphStage.scala:932-951 — cancelStage resolves stage outcome immediately via inner strategy.
  // When AfterDelay is active, upstream cancel(in, cause) is deferred until timer expires.
  action cancelImmediate: bool = all {
    outcome == 0,
    not(useAfterDelay),
    val res = resolveOutcome(effectiveStrategy, cancelCause)
    all {
      effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
      cancelCause' = cancelCause, delayPending' = false, upstreamCancelSent' = true,
      cancelStageInvoked' = true, outcome' = res, firstTerminalOutcome' = res,
      doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
      doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
      doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
      onCompleteCalls' = onCompleteCalls,
    },
  }

  // Attributes.scala:552, GraphStage.scala:768-795 — AfterDelay schedules upstream cancel timer.
  action cancelScheduleDelay: bool = all {
    outcome == 0,
    useAfterDelay,
    not(delayPending),
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = true, upstreamCancelSent' = false,
    cancelStageInvoked' = false, outcome' = 0, firstTerminalOutcome' = 0,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  // GraphStage.scala:768-795,947-950 — AfterDelay timer expires; if already terminal, outcome is unchanged.
  action delayTimerExpire: bool = all {
    delayPending,
    val res = if (outcome == 0) resolveOutcome(effectiveStrategy, cancelCause) else outcome
    all {
      effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
      cancelCause' = cancelCause, delayPending' = false,
      upstreamCancelSent' = if (outcome == 0) true else upstreamCancelSent,
      cancelStageInvoked' = if (outcome == 0) true else cancelStageInvoked,
      outcome' = res,
      firstTerminalOutcome' = if (firstTerminalOutcome == 0) res else firstTerminalOutcome,
      doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
      doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
      doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
      onCompleteCalls' = onCompleteCalls,
    },
  }

  // Normal upstream completion (including before AfterDelay expires).
  action upstreamComplete: bool = all {
    outcome == 0,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = false,
    outcome' = 1, firstTerminalOutcome' = 1,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  // DoOnCancel.scala:46-55 — classifies normal vs error cancel, invokes callback once,
  // and preserves delayPending when AfterDelay is active.
  action doOnCancelTrigger: bool = all {
    outcome == 0,
    doOnCancelCalls == 0,
    val res = resolveOutcome(effectiveStrategy, cancelCause)
    all {
      effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
      cancelCause' = cancelCause,
      delayPending' = useAfterDelay,
      upstreamCancelSent' = not(useAfterDelay),
      cancelStageInvoked' = true,
      outcome' = res, firstTerminalOutcome' = res,
      doOnCancelCalls' = 1,
      doOnCancelNormal' = (cancelCause == 0 or cancelCause == 1),
      doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
      doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
      onCompleteCalls' = onCompleteCalls,
    },
  }

  // DoOnFirst.scala:34-77 — invokes callback when armed, then disarms for subsequent elements.
  action doOnFirstElem: bool = all {
    outcome == 0,
    elementsSeen < 3,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = false,
    doOnFirstCalls' = if (doOnFirstArmed) doOnFirstCalls + 1 else doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts,
    elementsSeen' = elementsSeen + 1,
    onCompleteCalls' = onCompleteCalls,
  }

  // DoOnFirst.scala:55-68 — when callback throws and decider returns Restart, re-arm for next element.
  action doOnFirstRestart: bool = all {
    outcome == 0,
    doOnFirstArmed,
    doOnFirstRestarts < 1,
    elementsSeen < 3,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = true,
    doOnFirstCalls' = doOnFirstCalls + 1,
    doOnFirstRestarts' = doOnFirstRestarts + 1,
    elementsSeen' = elementsSeen + 1,
    onCompleteCalls' = onCompleteCalls,
  }

  // FlowOnCompleteSpec.scala:33-105 — Sink.onComplete notifies once on terminal signal.
  action onCompleteSignal: bool = all {
    outcome != 0,
    onCompleteCalls == 0,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = 1,
  }

  action idle: bool = all {
    outcome != 0,
    not(delayPending),
    onCompleteCalls == 1,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  action step = any {
    cancelImmediate,
    cancelScheduleDelay,
    delayTimerExpire,
    upstreamComplete,
    doOnCancelTrigger,
    doOnFirstElem,
    doOnFirstRestart,
    onCompleteSignal,
    idle,
  }

  // --- Leaf invariants (state-based, no shadow defect flags) ---

  val strategyOutcomeMatchesPekko: bool =
    cancelStageInvoked implies (outcome == resolveOutcome(effectiveStrategy, cancelCause))

  val alternateTerminalSuppressesDelay: bool =
    (firstTerminalOutcome != 0) implies (outcome == firstTerminalOutcome)

  val doOnCancelClassifiesNormalCause: bool =
    (doOnCancelCalls > 0) implies (doOnCancelNormal == (cancelCause == 0 or cancelCause == 1))

  val doOnCancelAtMostOnce: bool = doOnCancelCalls <= 1

  val doOnFirstBoundedByRestarts: bool =
    doOnFirstCalls <= 1 + doOnFirstRestarts and (not(doOnFirstArmed) implies doOnFirstCalls >= 1)

  val onCompleteAtMostOnce: bool = onCompleteCalls <= 1

  val invariant = and {
    strategyOutcomeMatchesPekko,
    alternateTerminalSuppressesDelay,
    doOnCancelClassifiesNormalCause,
    doOnCancelAtMostOnce,
    doOnFirstBoundedByRestarts,
    onCompleteAtMostOnce,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugPropagateFailureCompletesOnError: bool = all {
    outcome == 0,
    effectiveStrategy == 2,
    cancelCause == 2,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = false, upstreamCancelSent' = true,
    cancelStageInvoked' = true, outcome' = 1, firstTerminalOutcome' = 1,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  action bugDelayOverridesTerminal: bool = all {
    outcome == 1,
    delayPending,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = false, upstreamCancelSent' = true,
    cancelStageInvoked' = false, outcome' = 2, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  action bugDoOnCancelMisclassifiesFailure: bool = all {
    outcome == 0,
    cancelCause == 2,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = false, upstreamCancelSent' = true,
    cancelStageInvoked' = true, outcome' = 2, firstTerminalOutcome' = 2,
    doOnCancelCalls' = 1, doOnCancelNormal' = true,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
  }

  action bugDoOnFirstFiresTwiceWithoutRestart: bool = all {
    outcome == 0,
    not(doOnFirstArmed),
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = false, doOnFirstCalls' = doOnFirstCalls + 1,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen + 1,
    onCompleteCalls' = onCompleteCalls,
  }

  action bugOnCompleteFiresTwice: bool = all {
    outcome != 0,
    onCompleteCalls == 1,
    effectiveStrategy' = effectiveStrategy, useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause, delayPending' = delayPending,
    upstreamCancelSent' = upstreamCancelSent, cancelStageInvoked' = cancelStageInvoked,
    outcome' = outcome, firstTerminalOutcome' = firstTerminalOutcome,
    doOnCancelCalls' = doOnCancelCalls, doOnCancelNormal' = doOnCancelNormal,
    doOnFirstArmed' = doOnFirstArmed, doOnFirstCalls' = doOnFirstCalls,
    doOnFirstRestarts' = doOnFirstRestarts, elementsSeen' = elementsSeen,
    onCompleteCalls' = 2,
  }

  // --- Witness runs ---

  run immediatePropagateFailureTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(cancelImmediate)
      .then(onCompleteSignal)
      .expect(outcome == 2 and onCompleteCalls == 1 and invariant)

  run afterDelaySuppressedByCompleteTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = true, cancelCause' = 2,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(cancelScheduleDelay)
      .then(upstreamComplete)
      .then(delayTimerExpire)
      .then(onCompleteSignal)
      .expect(outcome == 1 and not(delayPending) and onCompleteCalls == 1 and invariant)

  run doOnFirstRestartAndDoOnCancelTest =
    all {
      effectiveStrategy' = 0, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(doOnFirstRestart)
      .then(doOnFirstElem)
      .then(doOnFirstElem)
      .then(doOnCancelTrigger)
      .expect(doOnFirstCalls == 2 and doOnFirstRestarts == 1 and doOnCancelCalls == 1 and doOnCancelNormal and outcome == 1 and invariant)

  // --- Negative-control runs ---

  run bugPropagateFailureCompletesOnErrorTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(bugPropagateFailureCompletesOnError)
      .expect(not(strategyOutcomeMatchesPekko))

  run bugDelayOverridesTerminalTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = true, cancelCause' = 2,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(cancelScheduleDelay)
      .then(upstreamComplete)
      .then(bugDelayOverridesTerminal)
      .expect(not(alternateTerminalSuppressesDelay))

  run bugDoOnCancelMisclassifiesFailureTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(bugDoOnCancelMisclassifiesFailure)
      .expect(not(doOnCancelClassifiesNormalCause))

  run bugDoOnFirstFiresTwiceWithoutRestartTest =
    all {
      effectiveStrategy' = 0, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(doOnFirstElem)
      .then(bugDoOnFirstFiresTwiceWithoutRestart)
      .expect(not(doOnFirstBoundedByRestarts))

  run bugOnCompleteFiresTwiceTest =
    all {
      effectiveStrategy' = 0, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, upstreamCancelSent' = false, cancelStageInvoked' = false,
      outcome' = 0, firstTerminalOutcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstArmed' = true, doOnFirstCalls' = 0,
      doOnFirstRestarts' = 0, elementsSeen' = 0, onCompleteCalls' = 0,
    }
      .then(upstreamComplete)
      .then(onCompleteSignal)
      .then(bugOnCompleteFiresTwice)
      .expect(not(onCompleteAtMostOnce))
}
