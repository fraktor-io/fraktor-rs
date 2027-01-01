// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of windowing, grouping, slicing, limiting,
// and intersperse operators (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:148-218,353-406,757-946
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GroupedAdjacentByWeighted.scala:35-191
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485,509-512
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:34-78
//   - stream/src/main/scala/org/apache/pekko/stream/StreamLimitReachedException.scala:16
//   - stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedAdjacentByWeightedSpec.scala:99-183
module window_limit_ops {
  // Mode: 0=GroupedWeighted, 1=GroupedAdjacent, 2=Sliding, 3=LimitWeighted, 4=Take, 5=Drop, 6=Intersperse
  var opMode: int
  // Stage phase: 0=Running, 1=Completed, 2=Failed
  var phase: int
  var paramN: int
  var paramStep: int
  var curWeight: int
  var bufLen: int
  var limitLeft: int
  var emittedCount: int
  var droppedCount: int
  // Sliding completion audit (state-based invariant without shadow defect flag)
  var preCompleteBufLen: int
  var flushedOnComplete: bool
  // Intersperse state: 0=BeforeStart, 1=AfterFirst, 2=Ended
  var intersperseState: int
  var intersperseInputCount: int
  // GroupedAdjacent: the errors of its key and cost functions and of the comparison of two keys, what the decider and
  // the downstream got of them, and the elements that went without a group
  var adjacent: AdjacentErrors

  // Supervision.scala:23-61
  type Directive = Stop | Resume | Restart

  // GroupedAdjacentByWeighted.scala:35-38,107 — `costFn`, `f`, and the `equals` of a key that `f` returned.
  type UserFunction = CostFunction | KeyFunction | KeyComparison

  // One instance of an error: the function that raised it, and its position among the errors of the run.
  type UserError = { function: UserFunction, number: int }

  // GroupedAdjacentByWeighted.scala:97 — what `failStage` gave to the downstream.
  type Received = NoError | Got(UserError)

  // The last step of GroupedAdjacent. `held` is the length of the open group before the error.
  type AdjacentStep =
    | Start
    | PushSameOrOverflow
    | PushNewKey
    | Complete
    | FunctionFails({ function: UserFunction, directive: Directive, held: int })
    | ComparisonFails({ held: int })

  // `sizes` has the length of each emitted group. `released` counts the elements that the last step let go of without a
  // group.
  // The JVM has no destructors: Pekko clears a reference, and no code of the user runs. In Rust the release of an element
  // or a key runs such code, and that may panic. A second panic while the first one unwinds would end the process. `met`
  // counts the releases that would have panicked while another panic, also the one of a user function, was unwinding.
  type AdjacentErrors = {
    raised: int,
    judged: List[UserError],
    received: Received,
    sizes: List[int],
    released: int,
    met: int,
    lastAction: AdjacentStep,
  }

  pure val NO_ERRORS: AdjacentErrors =
    { raised: 0, judged: [], received: NoError, sizes: [], released: 0, met: 0, lastAction: Start }

  // A step without an error, which emits a group of `flushed` elements unless that is 0.
  pure def movedOn(before: AdjacentErrors, taken: AdjacentStep, flushed: int): AdjacentErrors =
    { ...before,
      sizes: if (flushed > 0) before.sizes.append(flushed) else before.sizes,
      released: 0,
      lastAction: taken }

  // GroupedAdjacentByWeighted.scala:66-67,79-80,96-97 — the decider gets the error that the function raised, and the
  // downstream gets that same error when the decider stops the stage.
  pure def failedWith(before: AdjacentErrors, function: UserFunction, directive: Directive, held: int): AdjacentErrors = {
    val error = { function: function, number: before.raised + 1 }
    { ...before,
      raised: before.raised + 1,
      judged: before.judged.append(error),
      received: if (directive == Stop) Got(error) else before.received,
      released: if (directive == Resume) 1 else held + 1,
      lastAction: FunctionFails({ function: function, directive: directive, held: held }) }
  }

  // GroupedAdjacentByWeighted.scala:81-91,107 and GraphInterpreter.scala:472,509-512 — `elemKey != key` is outside both
  // `try` blocks of `onPush`. So its error goes to the interpreter, which fails the stage with it. The decider never
  // gets it, and neither the element nor the open group gets to the downstream.
  pure def comparisonFailed(before: AdjacentErrors, held: int): AdjacentErrors =
    { ...before,
      raised: before.raised + 1,
      received: Got({ function: KeyComparison, number: before.raised + 1 }),
      released: held + 1,
      lastAction: ComparisonFails({ held: held }) }

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2, 3, 4, 5, 6))
    nondet stepVal = oneOf(Set(1, 3))
    all {
      opMode' = mode, phase' = 0, paramN' = 2, paramStep' = stepVal,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2,
      emittedCount' = 0, droppedCount' = 0,
      preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }

  // Ops.scala:798-854 — GroupedWeighted accumulates weight and flushes at >= minWeight.
  action gwPush: bool = all {
    opMode == 0, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = if (curWeight + 1 >= paramN) 0 else curWeight + 1,
    bufLen' = if (curWeight + 1 >= paramN) 0 else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' = if (curWeight + 1 >= paramN) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  // Ops.scala:835-845 — GroupedWeighted flushes non-empty tail on upstream completion.
  action gwComplete: bool = all {
    opMode == 0, phase == 0,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = if (bufLen > 0) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
    flushedOnComplete' = (bufLen > 0), intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  // GroupedAdjacentByWeighted.scala:70-185 — same key within maxWeight accumulates, else flushes prior group.
  action gaPushSameOrOverflow: bool = all {
    opMode == 1, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = if (curWeight + 1 > paramN) 1 else curWeight + 1,
    bufLen' = if (curWeight + 1 > paramN) 1 else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' = if (curWeight + 1 > paramN) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
    adjacent' = movedOn(adjacent, PushSameOrOverflow, if (curWeight + 1 > paramN) bufLen else 0),
  }

  // GroupedAdjacentByWeighted.scala:120-165 — key change flushes current group and starts new group.
  action gaPushNewKey: bool = all {
    opMode == 1, phase == 0, bufLen > 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 1, bufLen' = 1, limitLeft' = limitLeft,
    emittedCount' = emittedCount + 1, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = movedOn(adjacent, PushNewKey, bufLen),
  }

  // GroupedAdjacentByWeighted.scala:168-187 — flushes remaining group on upstream completion.
  action gaComplete: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = if (bufLen > 0) emittedCount + 1 else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
    flushedOnComplete' = (bufLen > 0), intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount,
    adjacent' = movedOn(adjacent, Complete, bufLen),
  }

  // GroupedAdjacentByWeighted.scala:62-82,96-100 — an error of `costFn` or `f` skips the element. Resume keeps the open
  // group, Restart drops it, and Stop fails the stage. `costFn` runs first, so `f` never sees an element without a cost.
  action gaFunctionFails(function: UserFunction, directive: Directive): bool = all {
    opMode == 1, phase == 0, adjacent.raised < 2,
    opMode' = opMode, phase' = if (directive == Stop) 2 else 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = if (directive == Resume) curWeight else 0,
    bufLen' = if (directive == Resume) bufLen else 0,
    limitLeft' = limitLeft, emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = failedWith(adjacent, function, directive, bufLen),
  }

  // GroupedAdjacentByWeighted.scala:81-91,107 — the keys are compared once a group is open, whatever the weight is.
  action gaComparisonFails: bool = all {
    opMode == 1, phase == 0, bufLen > 0, adjacent.raised < 2,
    opMode' = opMode, phase' = 2, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = comparisonFailed(adjacent, bufLen),
  }

  // GroupedAdjacentByWeighted.scala:96 — the decider may answer each error in its own way.
  action gaAnyFunctionFails: bool = {
    nondet function = oneOf(Set(CostFunction, KeyFunction))
    nondet directive = oneOf(Set(Stop, Resume, Restart))
    gaFunctionFails(function, directive)
  }

  // Ops.scala:906-923 — Sliding push with step <= n or step > n.
  action slidingPush: bool = all {
    opMode == 2, phase == 0, emittedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight,
    bufLen' =
      if (bufLen + 1 < paramN) bufLen + 1
      else if (bufLen + 1 == paramN) paramN
      else if (paramStep <= paramN) (bufLen + 1) - paramStep
      else if (bufLen + 1 == paramStep) 0
      else bufLen + 1,
    limitLeft' = limitLeft,
    emittedCount' =
      if (bufLen + 1 == paramN) emittedCount + 1
      else if (bufLen + 1 > paramN and paramStep <= paramN and (bufLen + 1) - paramStep == paramN) emittedCount + 1
      else emittedCount,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  // Ops.scala:929-941 — Sliding flushes on upstream finish iff 0 < bufLen < n.
  action slidingComplete: bool = all {
    opMode == 2, phase == 0,
    val shouldFlush = (bufLen > 0 and bufLen < paramN)
    all {
      opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
      curWeight' = curWeight, bufLen' = 0, limitLeft' = limitLeft,
      emittedCount' = if (shouldFlush) emittedCount + 1 else emittedCount,
      droppedCount' = droppedCount, preCompleteBufLen' = bufLen,
      flushedOnComplete' = shouldFlush, intersperseState' = intersperseState,
      intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
    },
  }

  // Ops.scala:855-890 — LimitWeighted supports cost in {0, 1}; fails if left - cost < 0.
  action limitPush: bool = all {
    opMode == 3, phase == 0, emittedCount < 5,
    nondet cost = oneOf(Set(0, 1))
    all {
      opMode' = opMode,
      phase' = if (limitLeft - cost < 0) 2 else 0,
      paramN' = paramN, paramStep' = paramStep, curWeight' = curWeight, bufLen' = bufLen,
      limitLeft' = limitLeft - cost,
      emittedCount' = if (limitLeft - cost < 0) emittedCount else emittedCount + 1,
      droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
      flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
      intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
    },
  }

  // Ops.scala:353-381 — Take emits up to paramN elements and completes immediately on the N-th.
  action takePush: bool = all {
    opMode == 4, phase == 0, limitLeft > 0,
    opMode' = opMode,
    phase' = if (limitLeft == 1) 1 else 0,
    paramN' = paramN, paramStep' = paramStep, curWeight' = curWeight, bufLen' = bufLen,
    limitLeft' = limitLeft - 1, emittedCount' = emittedCount + 1,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = intersperseState,
    intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  // Ops.scala:382-406 — Drop skips first N elements, then passes through.
  action dropPush: bool = all {
    opMode == 5, phase == 0, emittedCount < 4, droppedCount < 4,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen,
    limitLeft' = if (limitLeft > 0) limitLeft - 1 else 0,
    emittedCount' = if (limitLeft > 0) emittedCount else emittedCount + 1,
    droppedCount' = if (limitLeft > 0) droppedCount + 1 else droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  // Ops.scala:767-785 — Intersperse emits start+elem on first element, inject+elem on subsequent.
  action interspersePush: bool = all {
    opMode == 6, phase == 0, intersperseInputCount < 3,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount + 2,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete,
    intersperseState' = 1,
    intersperseInputCount' = intersperseInputCount + 1, adjacent' = adjacent,
  }

  // Ops.scala:767-795 — Intersperse emits start+end on empty stream, or end after elements.
  action intersperseComplete: bool = all {
    opMode == 6, phase == 0, intersperseState < 2,
    opMode' = opMode, phase' = 1, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = if (intersperseState == 0) emittedCount + 2 else emittedCount + 1,
    droppedCount' = droppedCount, preCompleteBufLen' = preCompleteBufLen,
    flushedOnComplete' = flushedOnComplete, intersperseState' = 2,
    intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  action idle: bool = all {
    (phase != 0 or emittedCount >= 4 or droppedCount >= 4 or intersperseInputCount >= 3),
    opMode' = opMode, phase' = phase, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  action step = any {
    gwPush,
    gwComplete,
    gaPushSameOrOverflow,
    gaPushNewKey,
    gaComplete,
    gaAnyFunctionFails,
    gaComparisonFails,
    slidingPush,
    slidingComplete,
    limitPush,
    takePush,
    dropPush,
    interspersePush,
    intersperseComplete,
    idle,
  }

  // --- Leaf invariants ---

  val configBoundsValid: bool = paramN > 0 and paramStep > 0

  val groupedWeightedEmitsOnThreshold: bool =
    (opMode == 0 and phase == 0) implies (curWeight < paramN)

  val groupedAdjacentRespectsMaxWeight: bool =
    (opMode == 1) implies (curWeight <= paramN)

  val slidingFlushOnlyWhenPartial: bool =
    (opMode == 2 and phase == 1) implies (flushedOnComplete == (preCompleteBufLen > 0 and preCompleteBufLen < paramN))

  val limitNegativeAlwaysFails: bool =
    (opMode == 3 and limitLeft < 0) implies (phase == 2)

  val takeNeverEmitsMoreThanN: bool =
    (opMode == 4) implies (emittedCount <= paramN)

  val intersperseExactCount: bool =
    (opMode == 6 and intersperseState == 2) implies (
      if (intersperseInputCount == 0) emittedCount == 2
      else emittedCount == 2 * intersperseInputCount + 1
    )

  // GroupedAdjacentByWeighted.scala:66-67,79-80,96 — the decider gets every error of a function once, in its order.
  val adjacentDeciderGetsTheRaisedError: bool =
    opMode == 1 implies match adjacent.lastAction {
      | FunctionFails(failure) => and {
          adjacent.judged.length() == adjacent.raised,
          adjacent.judged.length() > 0,
          adjacent.judged[adjacent.judged.length() - 1] == { function: failure.function, number: adjacent.raised },
        }
      | ComparisonFails(_) => true
      | _ => adjacent.judged.length() == adjacent.raised
    }

  // GroupedAdjacentByWeighted.scala:97 — Stop alone fails the stage, and with the error that was raised last.
  val adjacentStopDeliversTheRaisedError: bool =
    opMode == 1 implies match adjacent.lastAction {
      | FunctionFails(failure) =>
        if (failure.directive == Stop)
          phase == 2 and adjacent.received == Got({ function: failure.function, number: adjacent.raised })
        else phase == 0 and adjacent.received == NoError
      | ComparisonFails(_) => true
      | _ => phase != 2 and adjacent.received == NoError
    }

  // GroupedAdjacentByWeighted.scala:81-91,107 and GraphInterpreter.scala:472,509-512 — an error of the comparison of two
  // keys fails the stage with that same error, and the decider has no say.
  val adjacentComparisonErrorFailsTheStage: bool =
    opMode == 1 implies match adjacent.lastAction {
      | ComparisonFails(_) => and {
          phase == 2,
          adjacent.received == Got({ function: KeyComparison, number: adjacent.raised }),
          adjacent.judged.length() == adjacent.raised - 1,
        }
      | _ => true
    }

  // GroupedAdjacentByWeighted.scala:97-99,134-139 — an error takes the element with it, and all but Resume the open
  // group too. Nothing else loses an element.
  val adjacentLosesOnlyWhatTheErrorTakes: bool =
    opMode == 1 implies match adjacent.lastAction {
      | FunctionFails(failure) => adjacent.released == (if (failure.directive == Resume) 1 else failure.held + 1)
      | ComparisonFails(failure) => bufLen == 0 and adjacent.released == failure.held + 1
      | _ => adjacent.released == 0
    }

  // The elements and the keys go one by one, so that no two panics meet.
  val adjacentReleasesNeverMeet: bool =
    opMode == 1 implies adjacent.met == 0

  // GroupedAdjacentByWeighted.scala:98-99,134-139 — only Resume keeps the open group, and without the element.
  val adjacentOnlyResumeKeepsTheGroup: bool =
    opMode == 1 implies match adjacent.lastAction {
      | FunctionFails(failure) => bufLen == (if (failure.directive == Resume) failure.held else 0)
      | _ => true
    }

  val adjacentGroupsAreCounted: bool =
    opMode == 1 implies (adjacent.sizes.length() == emittedCount)

  val invariant = and {
    configBoundsValid,
    groupedWeightedEmitsOnThreshold,
    groupedAdjacentRespectsMaxWeight,
    slidingFlushOnlyWhenPartial,
    limitNegativeAlwaysFails,
    takeNeverEmitsMoreThanN,
    intersperseExactCount,
    adjacentDeciderGetsTheRaisedError,
    adjacentStopDeliversTheRaisedError,
    adjacentOnlyResumeKeepsTheGroup,
    adjacentGroupsAreCounted,
    adjacentComparisonErrorFailsTheStage,
    adjacentLosesOnlyWhatTheErrorTakes,
    adjacentReleasesNeverMeet,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugAcceptZeroConfig: bool = all {
    opMode' = opMode, phase' = 0, paramN' = 0, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount, adjacent' = adjacent,
  }

  action bugGroupedFailsToFlushAtThreshold: bool = all {
    opMode == 0,
    opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 2, bufLen' = 2, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  action bugGroupedAdjacentExceedsMax: bool = all {
    opMode == 1,
    opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 3, bufLen' = 3, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  action bugSlidingFlushesWhenStepGtN: bool = all {
    opMode == 2,
    opMode' = 2, phase' = 1, paramN' = 2, paramStep' = 3,
    curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = emittedCount + 1,
    droppedCount' = 0, preCompleteBufLen' = 2, flushedOnComplete' = true,
    intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  action bugLimitAllowsExceedingMax: bool = all {
    opMode == 3,
    opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = -1, emittedCount' = 3,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  action bugTakeEmitsExtra: bool = all {
    opMode == 4,
    opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 3,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  action bugIntersperseDropsDelimiters: bool = all {
    opMode == 6,
    opMode' = 6, phase' = 1, paramN' = 2, paramStep' = 1,
    curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
    droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
    intersperseState' = 2, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
  }

  // The downstream gets another instance than the one that was raised.
  action bugAdjacentStopSubstitutesTheError: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 2, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...failedWith(adjacent, CostFunction, Stop, bufLen),
      received: Got({ function: CostFunction, number: adjacent.raised + 2 }) },
  }

  // The stage goes on although the decider stops it.
  action bugAdjacentStopGoesOn: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...failedWith(adjacent, KeyFunction, Stop, bufLen), received: NoError },
  }

  // The stage skips the element without asking the decider.
  action bugAdjacentErrorSkipsTheDecider: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...failedWith(adjacent, KeyFunction, Resume, bufLen), judged: adjacent.judged },
  }

  // The key function sees an element whose cost function fails, and its error wins.
  action bugAdjacentKeyRunsBeforeTheCost: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...failedWith(adjacent, CostFunction, Resume, bufLen),
      judged: adjacent.judged.append({ function: KeyFunction, number: adjacent.raised + 1 }) },
  }

  // Resume does what Restart does.
  action bugAdjacentResumeDropsTheGroup: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = failedWith(adjacent, CostFunction, Resume, bufLen),
  }

  // Resume takes the element that has no key into the open group.
  action bugAdjacentResumeKeepsTheElement: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight + 1, bufLen' = bufLen + 1, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = failedWith(adjacent, KeyFunction, Resume, bufLen),
  }

  // Restart does what Resume does.
  action bugAdjacentRestartKeepsTheGroup: bool = all {
    opMode == 1, phase == 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = failedWith(adjacent, KeyFunction, Restart, bufLen),
  }

  // The comparison is supervised like the two functions, and Resume skips the element.
  action bugAdjacentComparisonAsksTheDecider: bool = all {
    opMode == 1, phase == 0, bufLen > 0,
    opMode' = opMode, phase' = 0, paramN' = paramN, paramStep' = paramStep,
    curWeight' = curWeight, bufLen' = bufLen, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...comparisonFailed(adjacent, bufLen),
      judged: adjacent.judged.append({ function: KeyComparison, number: adjacent.raised + 1 }),
      received: NoError,
      released: 1 },
  }

  // The downstream gets another instance than the one that the comparison raised.
  action bugAdjacentComparisonSubstitutesTheError: bool = all {
    opMode == 1, phase == 0, bufLen > 0,
    opMode' = opMode, phase' = 2, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...comparisonFailed(adjacent, bufLen),
      received: Got({ function: KeyComparison, number: adjacent.raised + 2 }) },
  }

  // The element is never released.
  action bugAdjacentComparisonLeaksTheElement: bool = all {
    opMode == 1, phase == 0, bufLen > 0,
    opMode' = opMode, phase' = 2, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...comparisonFailed(adjacent, bufLen), released: bufLen },
  }

  // The element and its key are released while the panic of the comparison unwinds (#4148).
  action bugAdjacentComparisonReleasesMeet: bool = all {
    opMode == 1, phase == 0, bufLen > 0,
    opMode' = opMode, phase' = 2, paramN' = paramN, paramStep' = paramStep,
    curWeight' = 0, bufLen' = 0, limitLeft' = limitLeft,
    emittedCount' = emittedCount, droppedCount' = droppedCount,
    preCompleteBufLen' = preCompleteBufLen, flushedOnComplete' = flushedOnComplete,
    intersperseState' = intersperseState, intersperseInputCount' = intersperseInputCount,
    adjacent' = { ...comparisonFailed(adjacent, bufLen), met: 2 },
  }

  // --- Witness runs ---

  run groupedWeightedAndAdjacentTest =
    all {
      opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gwPush)
      .then(gwPush)
      .then(gwPush)
      .then(gwComplete)
      .expect(emittedCount == 2 and phase == 1 and invariant)

  run groupedAdjacentSplitTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushNewKey)
      .then(gaComplete)
      .expect(emittedCount == 2 and phase == 1 and invariant)

  run slidingStepGtNTest =
    all {
      opMode' = 2, phase' = 0, paramN' = 2, paramStep' = 3,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(slidingPush)
      .then(slidingPush)
      .then(slidingComplete)
      .expect(emittedCount == 1 and phase == 1 and not(flushedOnComplete) and invariant)

  run limitAndTakeTest =
    all {
      opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(limitPush)
      .then(limitPush)
      .then(limitPush)
      .expect(invariant)

  run takeCompletesOnNthTest =
    all {
      opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(takePush)
      .then(takePush)
      .expect(phase == 1 and emittedCount == 2 and invariant)

  run dropTest =
    all {
      opMode' = 5, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 1, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(dropPush)
      .then(dropPush)
      .expect(droppedCount == 1 and emittedCount == 1 and invariant)

  run intersperseStartInjectEndTest =
    all {
      opMode' = 6, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(interspersePush)
      .then(interspersePush)
      .then(intersperseComplete)
      .expect(phase == 1 and emittedCount == 5 and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:99-116
  run adjacentCostErrorStopsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(CostFunction, Stop))
      .expect(phase == 2 and adjacent.received == Got({ function: CostFunction, number: 1 }) and emittedCount == 0 and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:118-128
  run adjacentCostErrorResumesTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(CostFunction, Resume))
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaComplete)
      .expect(phase == 1 and adjacent.sizes == [2, 2] and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:130-139
  run adjacentCostErrorRestartsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(CostFunction, Restart))
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaComplete)
      .expect(phase == 1 and adjacent.sizes == [2] and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:141-149
  run adjacentKeyErrorStopsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Stop))
      .expect(phase == 2 and adjacent.received == Got({ function: KeyFunction, number: 1 }) and emittedCount == 0 and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:151-161
  run adjacentKeyErrorResumesTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Resume))
      .then(gaFunctionFails(KeyFunction, Resume))
      .then(gaPushNewKey)
      .then(gaPushSameOrOverflow)
      .then(gaComplete)
      .expect(phase == 1 and adjacent.sizes == [2, 2] and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:163-172
  run adjacentKeyErrorOfTheLastElementTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Resume))
      .then(gaComplete)
      .expect(phase == 1 and adjacent.sizes == [2] and invariant)

  // FlowGroupedAdjacentByWeightedSpec.scala:174-183
  run adjacentKeyErrorRestartsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Restart))
      .then(gaFunctionFails(KeyFunction, Restart))
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaComplete)
      .expect(phase == 1 and adjacent.sizes == [2] and invariant)

  // GroupedAdjacentByWeighted.scala:96-97 — the downstream gets the error that stops the stage, not an earlier one.
  run adjacentSecondErrorStopsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Resume))
      .then(gaFunctionFails(CostFunction, Stop))
      .expect(phase == 2 and adjacent.received == Got({ function: CostFunction, number: 2 }) and invariant)

  // GroupedAdjacentByWeighted.scala:81-91,107 — the second element of a group, which fits into the weight.
  run adjacentComparisonErrorFailsTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaComparisonFails)
      .expect(phase == 2 and adjacent.received == Got({ function: KeyComparison, number: 1 }) and emittedCount == 0 and invariant)
      .expect(adjacent.judged == [] and adjacent.released == 2)

  // GroupedAdjacentByWeighted.scala:96-98,107 — a decider that has resumed after an error gets no say in the next one.
  run adjacentComparisonErrorAfterAResumedOneTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(gaPushSameOrOverflow)
      .then(gaFunctionFails(KeyFunction, Resume))
      .then(gaComparisonFails)
      .expect(phase == 2 and adjacent.received == Got({ function: KeyComparison, number: 2 }) and emittedCount == 0 and invariant)
      .expect(adjacent.judged == [{ function: KeyFunction, number: 1 }] and adjacent.released == 3)

  // --- Negative-control runs ---

  run bugAcceptZeroConfigTest =
    init.then(bugAcceptZeroConfig).expect(not(configBoundsValid))

  run bugGroupedFailsToFlushAtThresholdTest =
    all {
      opMode' = 0, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugGroupedFailsToFlushAtThreshold)
      .expect(not(groupedWeightedEmitsOnThreshold))

  run bugGroupedAdjacentExceedsMaxTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugGroupedAdjacentExceedsMax)
      .expect(not(groupedAdjacentRespectsMaxWeight))

  run bugSlidingFlushesWhenStepGtNTest =
    all {
      opMode' = 2, phase' = 0, paramN' = 2, paramStep' = 3,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugSlidingFlushesWhenStepGtN)
      .expect(not(slidingFlushOnlyWhenPartial))

  run bugLimitAllowsExceedingMaxTest =
    all {
      opMode' = 3, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 2,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugLimitAllowsExceedingMax)
      .expect(not(limitNegativeAlwaysFails))

  run bugTakeEmitsExtraTest =
    all {
      opMode' = 4, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 2,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugTakeEmitsExtra)
      .expect(not(takeNeverEmitsMoreThanN))

  run bugIntersperseDropsDelimitersTest =
    all {
      opMode' = 6, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 0, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(bugIntersperseDropsDelimiters)
      .expect(not(intersperseExactCount))

  run bugAdjacentStopSubstitutesTheErrorTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentStopSubstitutesTheError)
      .expect(not(adjacentStopDeliversTheRaisedError))

  run bugAdjacentStopGoesOnTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentStopGoesOn)
      .expect(not(adjacentStopDeliversTheRaisedError))

  run bugAdjacentErrorSkipsTheDeciderTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentErrorSkipsTheDecider)
      .expect(not(adjacentDeciderGetsTheRaisedError))

  run bugAdjacentKeyRunsBeforeTheCostTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentKeyRunsBeforeTheCost)
      .expect(not(adjacentDeciderGetsTheRaisedError))

  run bugAdjacentResumeDropsTheGroupTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentResumeDropsTheGroup)
      .expect(not(adjacentOnlyResumeKeepsTheGroup))
      .then(gaComplete)

  run bugAdjacentResumeKeepsTheElementTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentResumeKeepsTheElement)
      .expect(not(adjacentOnlyResumeKeepsTheGroup))
      .then(gaComplete)

  run bugAdjacentRestartKeepsTheGroupTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentRestartKeepsTheGroup)
      .expect(not(adjacentOnlyResumeKeepsTheGroup))
      .then(gaComplete)

  run bugAdjacentComparisonAsksTheDeciderTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentComparisonAsksTheDecider)
      .expect(not(adjacentComparisonErrorFailsTheStage))

  run bugAdjacentComparisonSubstitutesTheErrorTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentComparisonSubstitutesTheError)
      .expect(not(adjacentComparisonErrorFailsTheStage))

  run bugAdjacentComparisonLeaksTheElementTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentComparisonLeaksTheElement)
      .expect(not(adjacentLosesOnlyWhatTheErrorTakes))

  run bugAdjacentComparisonReleasesMeetTest =
    all {
      opMode' = 1, phase' = 0, paramN' = 2, paramStep' = 1,
      curWeight' = 0, bufLen' = 0, limitLeft' = 2, emittedCount' = 0,
      droppedCount' = 0, preCompleteBufLen' = 0, flushedOnComplete' = false,
      intersperseState' = 0, intersperseInputCount' = 0, adjacent' = NO_ERRORS,
    }
      .then(gaPushSameOrOverflow)
      .then(bugAdjacentComparisonReleasesMeet)
      .expect(not(adjacentReleasesNeverMeet))
}
