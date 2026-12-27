// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The receiver asks again after each output, starting with an explicit request for Scan's seed.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:407-467, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:590-659, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2288-2352, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2447-2538
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldSpec.scala:62-90, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanSpec.scala:38-79, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:61-92, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:105-168, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala:32-61, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala:32-61
// Differences: In-place accumulation and typed errors on hosts without the standard library.
// CAUTION (2026-12-27, #3171): Resume keeps partial mutations because copying every accumulator
// before calling user code would require Clone. Validate before mutating. Restart resets the
// state. See docs/pekko-differences/3171-stream-mut-accumulator-resume.yaml.
module linear_transform_fold_contract {
  // fraktor-added: A short stream that can fail between two successful inputs.
  pure val MAX_IN = 3

  // fraktor-added: A nonzero initial value distinguishes reset from an empty reduction.
  pure val ZERO = 10

  // fraktor-added: The normal operand.
  pure val GOOD_IN = 2

  // fraktor-added: The operand that makes the fold predicate false.
  pure val ALT_IN = 3

  // fraktor-added: An even update applied before a callback fails, separating retention from rollback.
  pure val PARTIAL_IN = 4

  // fraktor-added: The operator families observed at the two ports.
  type Operator = MapFilterCollect | CollectFirst | CollectWhile | Scan | Fold | FoldWhile | Reduce | StatefulMap

  // fraktor-added: Terminal signals at the outlet.
  type Phase = Running | Completed | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:451-459
  type Strategy = Stop | Resume | Restart

  // fraktor-added: The last live accumulator is retained for observation at termination.
  type State = {
    operator: Operator, strategy: Strategy, phase: Phase,
    inCount: int, outCount: int, emittedZero: bool, hasAcc: bool,
    accValue: int, closeCount: int, pullPending: bool, statefulTailEmitted: bool,
  }

  // fraktor-added: Failure records pre-call values and whether partial mutation occurred before error.
  type Action =
    | Start({ operator: Operator, strategy: Strategy })
    | TransformStep({ matched: bool }) | CollectFirstMatch | CollectWhileMiss
    | ScanEmitZero | ScanStep | FoldStep | FoldStop | FoldComplete | ReduceStep | ReduceComplete
    | StatefulMapStep | StatefulMapComplete
    | SuperviseFail({ before: int, mutated: bool, held: bool, outputs: int })
    | Finish | Idle

  // fraktor-added: The stream under observation.
  var state: State

  // fraktor-added: The most recent interaction.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:590-649
  pure def seeded(op: Operator): bool = op == Scan or op == Fold or op == FoldWhile

  // fraktor-added: The operators that can receive a failing update.
  pure def accumulates(op: Operator): bool = seeded(op) or op == Reduce or op == StatefulMap

  // fraktor-added: The sender has a request and another input is within the bound.
  pure def ready(state: State, op: Operator): bool = state.operator == op and state.pullPending and state.inCount < MAX_IN

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2520
  pure def closed(s: State): State =
    if (s.operator != StatefulMap) s
    else { ...s, closeCount: s.closeCount + 1, outCount: s.outCount + 1, statefulTailEmitted: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:451-459
  pure def restarted(s: State): State = {
    val reset = closed(s)
    { ...reset, accValue: if (seeded(s.operator)) ZERO else 0, hasAcc: seeded(s.operator),
      outCount: if (s.operator == Scan) s.outCount + 1 else reset.outCount }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:615-649
  action start(op: Operator, strategy: Strategy): bool = all {
    state' = {
      operator: op, strategy: strategy, phase: Running, inCount: 0, outCount: 0,
      emittedZero: false, hasAcc: seeded(op), accValue: if (seeded(op)) ZERO else 0,
      closeCount: 0, pullPending: op != Scan, statefulTailEmitted: false,
    },
    lastAction' = Start({ operator: op, strategy: strategy }),
  }

  // fraktor-added: Only the accumulators vary their supervision strategy.
  action init: bool = {
    nondet op = oneOf(Set(MapFilterCollect, CollectFirst, CollectWhile, Scan, Fold, FoldWhile, Reduce, StatefulMap))
    nondet strategy = oneOf(Set(Stop, Resume, Restart))
    start(op, if (accumulates(op)) strategy else Stop)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147
  action transformStep(matched: bool): bool = all {
    ready(state, MapFilterCollect) or (ready(state, CollectFirst) and not(matched)) or (ready(state, CollectWhile) and matched),
    state' = { ...state, inCount: state.inCount + 1, outCount: state.outCount + (if (matched) 1 else 0),
      pullPending: true },
    lastAction' = TransformStep({ matched: matched }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:35-79
  action collectFirstMatch: bool = all {
    ready(state, CollectFirst),
    state' = { ...state, inCount: state.inCount + 1, outCount: 1, phase: Completed, pullPending: false },
    lastAction' = CollectFirstMatch,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectWhile.scala:35-77
  action collectWhileMiss: bool = all {
    ready(state, CollectWhile),
    state' = { ...state, inCount: state.inCount + 1, phase: Completed, pullPending: false },
    lastAction' = CollectWhileMiss,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:439-445
  action scanEmitZero: bool = all {
    state.operator == Scan, not(state.emittedZero),
    state' = { ...state, emittedZero: true, outCount: 1, pullPending: true },
    lastAction' = ScanEmitZero,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:447-451
  action scanStep: bool = all {
    ready(state, Scan),
    state' = { ...state, inCount: state.inCount + 1, outCount: state.outCount + 1,
      accValue: state.accValue + GOOD_IN },
    lastAction' = ScanStep,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:615-632
  action foldStep: bool = all {
    ready(state, Fold) or ready(state, FoldWhile),
    state' = { ...state, inCount: state.inCount + 1, accValue: state.accValue + GOOD_IN },
    lastAction' = FoldStep,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:618-622
  action foldStop: bool = all {
    ready(state, FoldWhile),
    state' = { ...state, inCount: state.inCount + 1, accValue: state.accValue + ALT_IN,
      outCount: 1, phase: Completed, pullPending: false },
    lastAction' = FoldStop,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:644-649
  action foldComplete: bool = all {
    state.phase == Running, state.operator == Fold or state.operator == FoldWhile,
    state' = { ...state, phase: Completed, pullPending: false, outCount: 1 },
    lastAction' = FoldComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2334
  action reduceStep: bool = all {
    ready(state, Reduce),
    state' = { ...state, inCount: state.inCount + 1, hasAcc: true, accValue: state.accValue + GOOD_IN },
    lastAction' = ReduceStep,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2341
  action reduceComplete: bool = all {
    state.operator == Reduce, state.phase == Running,
    state' = { ...state, phase: if (state.hasAcc) Completed else Failed,
      outCount: if (state.hasAcc) 1 else 0, pullPending: false },
    lastAction' = ReduceComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2472-2477
  action statefulMapStep: bool = all {
    ready(state, StatefulMap),
    state' = { ...state, inCount: state.inCount + 1, outCount: state.outCount + 1,
      hasAcc: true, accValue: state.accValue + GOOD_IN, statefulTailEmitted: false },
    lastAction' = StatefulMapStep,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2507-2513
  action statefulMapComplete: bool = all {
    state.phase == Running, state.operator == StatefulMap,
    state' = { ...state, phase: Completed, pullPending: false, outCount: state.outCount + 1,
      closeCount: state.closeCount + 1, statefulTailEmitted: true },
    lastAction' = StatefulMapComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2472-2485
  action superviseFail(mutated: bool): bool = all {
    accumulates(state.operator), ready(state, state.operator), state.operator != Reduce or state.hasAcc,
    val updated = if (mutated) { ...state, hasAcc: true, accValue: state.accValue + PARTIAL_IN } else state
    val s = { ...updated, inCount: state.inCount + 1 }
    state' = match s.strategy {
      | Stop => closed({ ...s, phase: Failed, pullPending: false })
      | Resume => s
      | Restart => restarted(s)
    },
    lastAction' = SuperviseFail({ before: state.accValue, mutated: mutated, held: state.hasAcc,
      outputs: state.outCount }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:433-445
  action finish: bool = all {
    state.pullPending, not(accumulates(state.operator)) or state.operator == Scan,
    state' = { ...state, phase: Completed, pullPending: false },
    lastAction' = Finish,
  }

  // fraktor-added: A terminal stream has no more signals.
  action idle: bool = all {
    state.phase != Running, state' = state, lastAction' = Idle,
  }

  // fraktor-added: All admitted sender and receiver actions.
  action step: bool = any {
    transformStep(true), transformStep(false), collectFirstMatch, collectWhileMiss,
    scanEmitZero, scanStep, foldStep, foldStop, foldComplete, reduceStep, reduceComplete,
    statefulMapStep, statefulMapComplete, superviseFail(false), superviseFail(true), finish, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147
  val filterMissAlwaysRepulls: bool = match lastAction {
    | TransformStep(t) => t.matched or state.pullPending
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CollectFirst.scala:35-79
  val collectFirstAtMostOneOut: bool = state.operator == CollectFirst implies
    (state.outCount <= 1 and (state.outCount == 1 implies state.phase == Completed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:439-450
  val scanEmitsZeroBeforeElements: bool = (state.operator == Scan and state.inCount > 0) implies
    (state.emittedZero and state.outCount > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:644-649
  val foldEmitsExactlyOnceOnComplete: bool =
    ((state.operator == Fold or state.operator == FoldWhile) and state.phase == Completed) implies state.outCount == 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2314
  val reduceEmptyAlwaysFails: bool =
    (state.operator == Reduce and not(state.hasAcc) and state.phase != Running) implies state.phase == Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2507-2513
  val statefulMapTailEmittedAtComplete: bool =
    (state.operator == StatefulMap and state.phase == Completed) implies state.statefulTailEmitted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2480-2484
  val resumePreservesState: bool = match lastAction {
    | SuperviseFail(prior) => state.strategy == Resume implies
        (state.hasAcc == (prior.held or prior.mutated)
          and state.accValue == prior.before + (if (prior.mutated) PARTIAL_IN else 0)
          and state.closeCount == 0
          and state.outCount == prior.outputs
          and state.pullPending)
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2324-2329
  val restartClearsState: bool = match lastAction {
    | SuperviseFail(prior) => state.strategy == Restart implies and {
        state.hasAcc == seeded(state.operator),
        state.accValue == (if (seeded(state.operator)) ZERO else 0),
        state.outCount == prior.outputs + (if (state.operator == Scan or state.operator == StatefulMap) 1 else 0),
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2480-2484
  val stopFailsImmediately: bool = match lastAction {
    | SuperviseFail(_) => state.strategy == Stop implies state.phase == Failed
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2507-2520
  val statefulMapClosesOnTerminal: bool =
    (state.operator == StatefulMap and state.phase != Running) implies state.closeCount >= 1

  // fraktor-added: The observable requirements for each family.
  val invariant: bool = and {
    filterMissAlwaysRepulls, collectFirstAtMostOneOut, scanEmitsZeroBeforeElements,
    foldEmitsExactlyOnceOnComplete, reduceEmptyAlwaysFails, statefulMapTailEmittedAtComplete,
    resumePreservesState, restartClearsState, stopFailsImmediately, statefulMapClosesOnTerminal,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147
  run transformAndCollectTest = start(MapFilterCollect, Stop)
    .then(transformStep(false)).then(transformStep(true)).then(finish)
    .expect(state.outCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147
  run collectFirstAndWhileTest = start(CollectFirst, Stop)
    .then(transformStep(false)).then(collectFirstMatch)
    .expect(state.outCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-147
  run collectWhileStopsOnMissTest = start(CollectWhile, Stop)
    .then(transformStep(true)).then(collectWhileMiss)
    .expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:439-450
  run scanEmitsZeroThenStepsTest = start(Scan, Stop)
    .then(scanEmitZero).then(scanStep).then(scanStep).then(finish)
    .expect(state.outCount == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:615-649
  run foldAndReduceTest = start(Fold, Stop)
    .then(foldStep).then(foldStep).then(foldComplete)
    .expect(state.accValue == 14 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2341
  run reduceNonEmptyAndEmptyTest = start(Reduce, Stop)
    .then(reduceStep).then(reduceStep).then(reduceComplete)
    .expect(state.accValue == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2472-2513
  run statefulMapLifecycleTest = start(StatefulMap, Stop)
    .then(statefulMapStep).then(statefulMapComplete)
    .expect(state.outCount == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2472-2513
  run statefulMapTwoInputsTest = start(StatefulMap, Stop)
    .then(statefulMapStep).then(statefulMapStep).then(statefulMapComplete)
    .expect(state.outCount == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2314
  run emptyReduceTest = start(Reduce, Stop)
    .then(reduceComplete)
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:644-649
  run emptyFoldTest = start(Fold, Stop)
    .then(foldComplete)
    .expect(state.accValue == ZERO and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:618-622
  run foldWhileTest = start(FoldWhile, Stop)
    .then(foldStep).then(foldStop).then(idle)
    .expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:433-445
  run emptyScanTest = start(Scan, Stop)
    .then(scanEmitZero).then(finish)
    .expect(state.outCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:451-459
  run scanResumeKeepsAccTest = start(Scan, Resume)
    .then(scanEmitZero).then(scanStep).then(superviseFail(false)).then(scanStep)
    .expect(state.accValue == 14 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:451-459
  run scanRestartReemitsZeroTest = start(Scan, Restart)
    .then(scanEmitZero).then(scanStep).then(superviseFail(false))
    .expect(state.outCount == 3 and state.accValue == ZERO and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:451-459
  run scanStopFailsTest = start(Scan, Stop)
    .then(scanEmitZero).then(superviseFail(false))
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldResumeKeepsAccTest = start(Fold, Resume)
    .then(foldStep).then(superviseFail(false)).then(foldComplete)
    .expect(state.accValue == 12 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldRestartResetsToZeroTest = start(Fold, Restart)
    .then(foldStep).then(superviseFail(false)).then(foldComplete)
    .expect(state.accValue == ZERO and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldStopFailsTest = start(Fold, Stop)
    .then(superviseFail(false))
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldWhileResumeTest = start(FoldWhile, Resume)
    .then(foldStep).then(superviseFail(false)).then(foldStop)
    .expect(state.accValue == 15 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldWhileRestartTest = start(FoldWhile, Restart)
    .then(foldStep).then(superviseFail(false)).then(foldComplete)
    .expect(state.accValue == ZERO and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:625-629
  run foldWhileStopTest = start(FoldWhile, Stop)
    .then(superviseFail(false))
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2323-2329
  run reduceResumeKeepsAccTest = start(Reduce, Resume)
    .then(reduceStep).then(superviseFail(false)).then(reduceStep).then(reduceComplete)
    .expect(state.accValue == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2323-2329
  run reduceRestartEmptyFailsTest = start(Reduce, Restart)
    .then(reduceStep).then(superviseFail(false)).then(reduceComplete)
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2323-2329
  run reduceRestartThenStepTest = start(Reduce, Restart)
    .then(reduceStep).then(superviseFail(false)).then(reduceStep).then(reduceComplete)
    .expect(state.accValue == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2323-2329
  run reduceStopTest = start(Reduce, Stop)
    .then(reduceStep).then(superviseFail(false))
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2480-2484
  run statefulMapResumeNoCloseTest = start(StatefulMap, Resume)
    .then(statefulMapStep).then(superviseFail(false)).then(statefulMapStep)
    .expect(state.closeCount == 0 and state.accValue == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2504
  run statefulMapRestartClosesAndResetsTest = start(StatefulMap, Restart)
    .then(statefulMapStep).then(superviseFail(false)).then(statefulMapStep).then(statefulMapComplete)
    .expect(state.closeCount == 2 and state.accValue == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2515-2520
  run statefulMapStopEmitsTailAndFailsTest = start(StatefulMap, Stop)
    .then(statefulMapStep).then(superviseFail(false))
    .expect(state.phase == Failed and state.outCount == 2 and invariant)

  // fraktor-added: Fold Resume retains a partial accumulator mutation made before an error.
  run foldResumeKeepsPartialMutationTest = start(Fold, Resume)
    .then(foldStep).then(superviseFail(true)).then(foldStep).then(foldComplete)
    .expect(state.accValue == 18 and invariant)

  // fraktor-added: Fold Restart discards a partial accumulator mutation and resets to zero.
  run foldRestartDiscardsPartialMutationTest = start(Fold, Restart)
    .then(foldStep).then(superviseFail(true)).then(foldStep).then(foldComplete)
    .expect(state.accValue == 12 and invariant)

  // fraktor-added: FoldWhile Resume retains a partial mutation before continuing to early stop.
  run foldWhileResumeKeepsPartialMutationTest = start(FoldWhile, Resume)
    .then(foldStep).then(superviseFail(true)).then(foldStop)
    .expect(state.accValue == 19 and state.phase == Completed and invariant)

  // fraktor-added: Scan Resume retains a partial mutation without emitting on the failing step.
  run scanResumeKeepsPartialMutationTest = start(Scan, Resume)
    .then(scanEmitZero).then(scanStep).then(superviseFail(true)).then(scanStep)
    .expect(state.outCount == 3 and state.accValue == 18 and invariant)

  // fraktor-added: Reduce Resume retains a partial accumulator mutation made before an error.
  run reduceResumeKeepsPartialMutationTest = start(Reduce, Resume)
    .then(reduceStep).then(superviseFail(true)).then(reduceStep).then(reduceComplete)
    .expect(state.accValue == 8 and invariant)

  // fraktor-added: StatefulMap Resume retains a partial state mutation without closing.
  run statefulMapResumeKeepsPartialMutationTest = start(StatefulMap, Resume)
    .then(statefulMapStep).then(superviseFail(true)).then(statefulMapStep).then(statefulMapComplete)
    .expect(state.closeCount == 1 and state.accValue == 8 and invariant)

  // fraktor-added: StatefulMap Restart closes the mutated state and starts fresh.
  run statefulMapRestartDiscardsPartialMutationTest = start(StatefulMap, Restart)
    .then(statefulMapStep).then(superviseFail(true)).then(statefulMapStep).then(statefulMapComplete)
    .expect(state.closeCount == 2 and state.accValue == 2 and invariant)

  // fraktor-added: StatefulMap Stop closes the partially mutated state before failing.
  run statefulMapStopClosesPartialMutationTest = start(StatefulMap, Stop)
    .then(statefulMapStep).then(superviseFail(true))
    .expect(state.phase == Failed and state.accValue == 6 and state.outCount == 2 and invariant)
}
