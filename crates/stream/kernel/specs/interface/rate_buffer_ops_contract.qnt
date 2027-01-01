// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A receiver controls demand while the sender fills a buffer, builds a batch or supplies an expansion.
// Whatever stops the stream, the receiver gets the very error that was raised, not a copy and not a wrapper.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-1319, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2115-2135
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala:59-208, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:125-396, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchWeightedSpec.scala:27-48, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConflateSpec.scala:171-295, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowExpandSpec.scala:146-202
// Differences: In-place accumulation and typed errors on hosts without the standard library.
// CAUTION (2026-12-27, #3171): Resume keeps partial mutations because copying every accumulator
// before calling user code would require Clone. Validate before mutating. Restart resets the
// state. See docs/pekko-differences/3171-stream-mut-accumulator-resume.yaml.
module rate_buffer_ops_contract {
  // fraktor-added: A small queue reaches every overflow branch.
  pure val BUFFER_CAP = 2

  // fraktor-added: Two unit inputs fit and a heavy one costs three.
  pure val BATCH_MAX = 2

  // fraktor-added: The iterator retains an element after its first emission.
  pure val EXPAND_LEN = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-1319
  type Operator = Buffer | Batch | Conflate | Expand

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  type Overflow = DropHead | DropTail | DropBuffer | Backpressure | Fail

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1115-1126
  type Strategy = Stop | Resume | Restart

  // fraktor-added: Terminal signals at the outlet.
  type Phase = Running | Completed | Failed

  // The error that the receiver got, by where that instance was raised: nowhere yet, by the operator itself, by
  // one of the three functions of the user, or by the sender. `Substituted` is an error that none of them raised.
  // `shouldBe ex` and `subscriber.expectError(ex)` take no other instance.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:125-326
  type Reason = NoFailure | OfOperator | OfCost | OfSeed | OfAggregate | OfUpstream | Substituted

  // fraktor-added: The four operators share the same sender and receiver observations.
  type State = {
    operator: Operator, overflow: Overflow, strategy: Strategy, phase: Phase,
    bufLen: int, outAvailable: bool, inPulled: bool, upstreamDone: bool,
    batchLeft: int, hasAgg: bool, aggMutated: bool, hasPending: bool, pendingCost: int,
    expandIterRem: int, expanded: bool, reason: Reason,
  }

  // fraktor-added: Record pre-call budgets, mutation flags and deferred costs for independent postconditions.
  type Action =
    | Start({ operator: Operator, overflow: Overflow, strategy: Strategy })
    | BufPushDirect | BufEnqueue | BufPull | BufUpstreamComplete
    | BatchPushAggregate({ cost: int }) | BatchPushDeferPending({ cost: int }) | BatchPullFlush({ cost: int })
    | BatchPushCostFail({ left: int, held: bool, wasMutated: bool }) | BatchPushSeedFail
    | BatchPushAggregateFail({ left: int, held: bool, wasMutated: bool, mutated: bool }) | BatchPullPendingFail
    | BatchUpstreamComplete | BatchPullDrain({ pending: bool }) | BatchPullDrainSeedFail
    | ConflatePush | ConflatePull | ConflatePushSeedFail | ConflateUpstreamComplete
    | ConflatePushAggregateFail({ wasMutated: bool, mutated: bool })
    | ExpandPush | ExpandPullFromIter | ExpandUpstreamComplete | UpstreamFail | Idle

  // fraktor-added: The operator and its ports.
  var state: State

  // fraktor-added: The last interaction for replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1107-1110
  pure def accepting(state: State, op: Operator): bool = state.operator == op and state.inPulled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  pure def emptyBatch(s: State): State = {
    ...s, hasAgg: false, aggMutated: false, hasPending: false, pendingCost: 0,
    batchLeft: if (s.operator == Conflate) 1 else BATCH_MAX,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1165
  pure def failed(s: State): State = match s.strategy {
    | Stop => { ...s, phase: Failed, inPulled: false }
    | Resume => { ...s, inPulled: true }
    | Restart => { ...emptyBatch(s), inPulled: true }
  }

  // `failStage(ex)` hands on the exception that it was given. A decider that goes on drops it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1093-1101
  pure def raised(s: State, reason: Reason): State = if (s.strategy == Stop) { ...s, reason: reason } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1107-1109
  action start(op: Operator, overflow: Overflow, strategy: Strategy): bool = all {
    state' = {
      operator: op, overflow: overflow, strategy: strategy, phase: Running,
      bufLen: 0, outAvailable: false, inPulled: true, upstreamDone: false,
      batchLeft: if (op == Conflate) 1 else BATCH_MAX, hasAgg: false, aggMutated: false, hasPending: false,
      pendingCost: 0, expandIterRem: 0, expanded: false, reason: NoFailure,
    },
    lastAction' = Start({ operator: op, overflow: overflow, strategy: strategy }),
  }

  // fraktor-added: Vary only the policies that the operator uses.
  action init: bool = {
    nondet op = oneOf(Set(Buffer, Batch, Conflate, Expand))
    nondet ov = oneOf(Set(DropHead, DropTail, DropBuffer, Backpressure, Fail))
    nondet strategy = oneOf(Set(Stop, Resume, Restart))
    start(op, if (op == Buffer) ov else DropHead, if (op == Batch or op == Conflate) strategy else Stop)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1023-1033
  action bufPushDirect: bool = all {
    accepting(state, Buffer), state.outAvailable,
    state' = { ...state, outAvailable: false },
    lastAction' = BufPushDirect,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  action bufEnqueue: bool = all {
    accepting(state, Buffer), not(state.outAvailable),
    val full = state.bufLen == BUFFER_CAP
    val rejected = full and state.overflow == Fail
    val queued = if (not(full)) state.bufLen + 1 else if (state.overflow == DropBuffer) 1 else BUFFER_CAP
    state' = { ...state, bufLen: queued, phase: if (rejected) Failed else Running,
      reason: if (rejected) OfOperator else NoFailure,
      inPulled: not(rejected) and (state.overflow != Backpressure or queued < BUFFER_CAP) },
    lastAction' = BufEnqueue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1036-1043
  action bufPull: bool = all {
    state.operator == Buffer, state.phase == Running, not(state.outAvailable),
    state' = { ...state, phase: if (state.upstreamDone and state.bufLen == 1) Completed else Running,
      bufLen: if (state.bufLen > 0) state.bufLen - 1 else 0,
      outAvailable: state.bufLen == 0, inPulled: not(state.upstreamDone) },
    lastAction' = BufPull,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1045-1047
  action bufUpstreamComplete: bool = all {
    state.operator == Buffer, state.phase == Running, not(state.upstreamDone),
    state' = { ...state, phase: if (state.bufLen == 0) Completed else Running,
      upstreamDone: true, inPulled: false, outAvailable: false },
    lastAction' = BufUpstreamComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1165
  action batchPushAggregate(cost: int): bool = all {
    accepting(state, Batch), not(state.hasAgg) or state.batchLeft >= cost,
    state' = { ...state, batchLeft: state.batchLeft - cost, hasAgg: true },
    lastAction' = BatchPushAggregate({ cost: cost }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1145-1165
  action batchPushDeferPending(cost: int): bool = all {
    accepting(state, Batch), state.hasAgg, cost > state.batchLeft,
    state' = { ...state, hasPending: true, pendingCost: cost, inPulled: false },
    lastAction' = BatchPushDeferPending({ cost: cost }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  action batchPullFlush: bool = all {
    state.operator == Batch, state.phase == Running, state.hasAgg, not(state.upstreamDone),
    state' = { ...emptyBatch(state), inPulled: true, hasAgg: state.hasPending,
      batchLeft: BATCH_MAX - state.pendingCost },
    lastAction' = BatchPullFlush({ cost: state.pendingCost }),
  }

  // The completion waits for a batch that is held.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1170
  action batchUpstreamComplete: bool = all {
    state.operator == Batch, state.phase == Running, not(state.upstreamDone),
    state' = { ...state, upstreamDone: true, inPulled: false, phase: if (state.hasAgg) Running else Completed },
    lastAction' = BatchUpstreamComplete,
  }

  // After the completion of the sender the pending element becomes the last batch. Unlike a flush, this neither
  // asks for its cost nor touches the budget. The last batch and the completion leave in the same pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1176-1197
  action batchPullDrain: bool = all {
    state.operator == Batch, state.phase == Running, state.hasAgg, state.upstreamDone,
    val pending = state.hasPending
    state' = { ...emptyBatch(state), hasAgg: pending, batchLeft: state.batchLeft,
      phase: if (pending) Running else Completed },
    lastAction' = BatchPullDrain({ pending: state.hasPending }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2428-2431
  action conflatePush: bool = all {
    accepting(state, Conflate),
    state' = { ...state, hasAgg: true },
    lastAction' = ConflatePush,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1172-1202
  action conflatePull: bool = all {
    state.operator == Conflate, state.phase == Running, state.hasAgg,
    state' = { ...state, aggMutated: false, hasAgg: false, outAvailable: false,
      phase: if (state.upstreamDone) Completed else Running },
    lastAction' = ConflatePull,
  }

  // No element of a conflation costs anything, so none is ever pending here.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1170
  action conflateUpstreamComplete: bool = all {
    state.operator == Conflate, state.phase == Running, not(state.upstreamDone),
    state' = { ...state, upstreamDone: true, inPulled: false, phase: if (state.hasAgg) Running else Completed },
    lastAction' = ConflateUpstreamComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1110-1127
  action batchPushCostFail: bool = all {
    accepting(state, Batch),
    state' = failed(raised(state, OfCost)),
    lastAction' = BatchPushCostFail({ left: state.batchLeft, held: state.hasAgg, wasMutated: state.aggMutated }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  action batchPushSeedFail: bool = all {
    accepting(state, Batch), not(state.hasAgg),
    state' = failed(raised(state, OfSeed)),
    lastAction' = BatchPushSeedFail,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  action batchPushAggregateFail(mutated: bool): bool = all {
    accepting(state, Batch), state.hasAgg, state.batchLeft >= 1,
    val updated = raised(if (mutated) { ...state, aggMutated: true } else state, OfAggregate)
    state' = failed(updated),
    lastAction' = BatchPushAggregateFail({ left: state.batchLeft, held: state.hasAgg,
      wasMutated: state.aggMutated, mutated: mutated }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1101
  action batchPullPendingFail: bool = all {
    state.operator == Batch, state.phase == Running, state.hasPending, not(state.upstreamDone),
    state' = failed(raised(emptyBatch(state), OfCost)),
    lastAction' = BatchPullPendingFail,
  }

  // The batch that is held still leaves. A decider that goes on drops the pending element, and nothing is left.
  // Only `restartState` resets the budget.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1176-1210
  action batchPullDrainSeedFail: bool = all {
    state.operator == Batch, state.phase == Running, state.hasPending, state.upstreamDone,
    state' = { ...raised(emptyBatch(state), OfSeed), batchLeft: if (state.strategy == Restart) BATCH_MAX else state.batchLeft,
      phase: if (state.strategy == Stop) Failed else Completed },
    lastAction' = BatchPullDrainSeedFail,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  action conflatePushSeedFail: bool = all {
    accepting(state, Conflate), not(state.hasAgg),
    state' = failed(raised(state, OfSeed)),
    lastAction' = ConflatePushSeedFail,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  action conflatePushAggregateFail(mutated: bool): bool = all {
    accepting(state, Conflate), state.hasAgg,
    val updated = raised(if (mutated) { ...state, aggMutated: true } else state, OfAggregate)
    state' = failed(updated),
    lastAction' = ConflatePushAggregateFail({ wasMutated: state.aggMutated, mutated: mutated }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1254-1261
  action expandPush: bool = all {
    accepting(state, Expand),
    state' = { ...state, expandIterRem: EXPAND_LEN, expanded: false, inPulled: false },
    lastAction' = ExpandPush,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1276-1289
  action expandPullFromIter: bool = all {
    state.operator == Expand, state.phase == Running, state.expandIterRem > 0,
    state' = { ...state, expandIterRem: state.expandIterRem - 1, expanded: true,
      phase: if (state.upstreamDone) Completed else Running, inPulled: not(state.upstreamDone) },
    lastAction' = ExpandPullFromIter,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1267-1274
  action expandUpstreamComplete: bool = all {
    state.operator == Expand, state.phase == Running, not(state.upstreamDone),
    state' = { ...state, upstreamDone: true, inPulled: false,
      phase: if (state.expandIterRem > 0 and not(state.expanded)) Running else Completed },
    lastAction' = ExpandUpstreamComplete,
  }

  // No operator of this contract overrides `onUpstreamFailure`, so the decider has no say.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2130-2134
  action upstreamFail: bool = all {
    state.phase == Running, not(state.upstreamDone),
    state' = { ...state, phase: Failed, inPulled: false, outAvailable: false, reason: OfUpstream },
    lastAction' = UpstreamFail,
  }

  // fraktor-added: A terminal stream rests.
  action idle: bool = all {
    state.phase != Running, state' = state, lastAction' = Idle,
  }

  // fraktor-added: Exercise unit costs and costs larger than the maximum.
  action step: bool = {
    nondet cost = oneOf(Set(1, 3))
    any {
      bufPushDirect, bufEnqueue, bufPull, bufUpstreamComplete,
      batchPushAggregate(cost), batchPushDeferPending(cost), batchPullFlush,
      batchPushCostFail, batchPushSeedFail,
      batchPushAggregateFail(false), batchPushAggregateFail(true), batchPullPendingFail,
      batchUpstreamComplete, batchPullDrain, batchPullDrainSeedFail,
      conflatePush, conflatePull, conflatePushSeedFail, conflateUpstreamComplete,
      conflatePushAggregateFail(false), conflatePushAggregateFail(true),
      expandPush, expandPullFromIter, expandUpstreamComplete, upstreamFail, idle,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  val bufferSizeNeverExceedsCap: bool = state.bufLen >= 0 and state.bufLen <= BUFFER_CAP

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1023-1033
  val bufferDirectPassthrough: bool = lastAction == BufPushDirect implies
    (state.bufLen == 0 and not(state.outAvailable))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1036-1047
  val bufferDrainsBeforeComplete: bool = (state.operator == Buffer and state.phase == Completed) implies state.bufLen == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:998-1009
  val backpressureStopsPullWhenFull: bool =
    (state.overflow == Backpressure and state.bufLen == BUFFER_CAP) implies not(state.inPulled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1145-1165
  val batchPendingBackpressures: bool = state.hasPending implies not(state.inPulled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  val batchPreservesPendingOnFlush: bool = match lastAction {
    | BatchPullFlush(p) => state.hasAgg == (p.cost > 0) and state.batchLeft == BATCH_MAX - p.cost
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1164-1165
  val conflateNeverBackpressures: bool = (state.operator == Conflate and state.phase == Running) implies
    (state.inPulled == not(state.upstreamDone) and not(state.hasPending) and not(state.outAvailable))

  // The stream completes when the sender has completed and nothing is held, never earlier and never later.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1197
  val batchDrainsBeforeComplete: bool = (state.operator == Batch or state.operator == Conflate) implies and {
    state.phase == Completed implies state.upstreamDone,
    (state.upstreamDone and state.phase != Failed) implies
      (state.hasAgg == (state.phase == Running) and not(state.inPulled) and (state.hasPending implies state.hasAgg)),
  }

  // The pending element is never lost: it is the last batch, and the stream waits for one more pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1181-1197
  val batchPreservesPendingOnDrain: bool = match lastAction {
    | BatchPullDrain(p) => and {
        state.hasAgg == p.pending, not(state.hasPending),
        state.phase == (if (p.pending) Running else Completed),
      }
    | _ => true
  }

  // No decider keeps a stream alive that has lost its last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1184-1196
  val drainFailureEndsStream: bool = lastAction == BatchPullDrainSeedFail implies
    (not(state.hasAgg) and state.phase == (if (state.strategy == Stop) Failed else Completed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1267-1285
  val expandCompletesWhenExpandedAndUpstreamDone: bool =
    (state.operator == Expand and state.upstreamDone and state.expanded) implies state.phase == Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  val resumeKeepsBatch: bool = state.strategy == Resume implies (match lastAction {
    | BatchPushAggregateFail(p) =>
        state.batchLeft == p.left and state.hasAgg == p.held
          and state.aggMutated == (p.wasMutated or p.mutated)
    | BatchPushCostFail(p) =>
        state.batchLeft == p.left and state.hasAgg == p.held and state.aggMutated == p.wasMutated
    | ConflatePushAggregateFail(p) =>
        state.hasAgg and state.aggMutated == (p.wasMutated or p.mutated)
    | _ => true
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1093-1101
  val failuresRespectStrategy: bool = {
    val failedCall = match lastAction {
      | BatchPushAggregateFail(_) => true
      | BatchPushCostFail(_) => true
      | BatchPushSeedFail => true
      | BatchPullPendingFail => true
      | ConflatePushAggregateFail(_) => true
      | ConflatePushSeedFail => true
      | _ => false
    }
    failedCall implies and {
      (state.strategy == Stop) iff state.phase == Failed,
      state.strategy != Stop implies state.inPulled,
      (state.strategy == Restart or lastAction == BatchPullPendingFail) implies
        (not(state.hasAgg) and not(state.aggMutated) and not(state.hasPending)
          and state.batchLeft == (if (state.operator == Conflate) 1 else BATCH_MAX)),
    }
  }

  // The receiver gets the error of the step that failed the stream, and none without a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:125-326
  val failuresKeepTheirInstance: bool = {
    val expected = match lastAction {
      | BufEnqueue => OfOperator
      | BatchPushCostFail(_) => OfCost
      | BatchPullPendingFail => OfCost
      | BatchPushSeedFail => OfSeed
      | BatchPullDrainSeedFail => OfSeed
      | ConflatePushSeedFail => OfSeed
      | BatchPushAggregateFail(_) => OfAggregate
      | ConflatePushAggregateFail(_) => OfAggregate
      | UpstreamFail => OfUpstream
      | _ => state.reason
    }
    and {
      state.reason == (if (state.phase == Failed) expected else NoFailure),
      state.reason != Substituted,
      state.phase == Failed implies state.reason != NoFailure,
    }
  }

  // fraktor-added: The obligations of all four operators.
  val invariant: bool = and {
    bufferSizeNeverExceedsCap, bufferDirectPassthrough, bufferDrainsBeforeComplete,
    backpressureStopsPullWhenFull, batchPendingBackpressures, batchPreservesPendingOnFlush,
    conflateNeverBackpressures, expandCompletesWhenExpandedAndUpstreamDone, resumeKeepsBatch, failuresRespectStrategy,
    failuresKeepTheirInstance, batchDrainsBeforeComplete, batchPreservesPendingOnDrain, drainFailureEndsStream,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1047
  run bufferBackpressureAndDrainTest = start(Buffer, Backpressure, Stop)
    .then(bufPull).then(bufPushDirect).then(bufEnqueue).then(bufEnqueue).then(bufUpstreamComplete).then(bufPull).then(bufPull).then(idle)
    .expect(state.phase == Completed and state.bufLen == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  run bufferFailsTest = start(Buffer, Fail, Stop)
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue)
    .expect(state.phase == Failed and state.reason == OfOperator and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  run bufferDropsHeadTest = start(Buffer, DropHead, Stop)
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue).then(bufPull)
    .expect(state.bufLen == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  run bufferDropsTailTest = start(Buffer, DropTail, Stop)
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue).then(bufPull)
    .expect(state.bufLen == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:961-1017
  run bufferDropsAllTest = start(Buffer, DropBuffer, Stop)
    .then(bufEnqueue).then(bufEnqueue).then(bufEnqueue)
    .expect(state.bufLen == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1105
  run batchDeferAndReseedTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchPullFlush).then(batchPullFlush)
    .expect(not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1145-1165
  run batchHeavySeedTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(3)).then(batchPushDeferPending(1)).then(batchPullFlush)
    .expect(state.batchLeft == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1165
  run conflateZeroCostTest = start(Conflate, DropHead, Stop)
    .then(conflatePush).then(conflatePush).then(conflatePush).then(conflatePull)
    .expect(not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1254-1289
  run expandPullAndCompleteTest = start(Expand, DropHead, Stop)
    .then(expandPush).then(expandPullFromIter).then(expandUpstreamComplete)
    .expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1266-1289
  run expandWaitsForPullBeforeCompleteTest = start(Expand, DropHead, Stop)
    .then(expandPush).then(expandUpstreamComplete).then(expandPullFromIter)
    .expect(state.phase == Completed and state.expanded and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1254-1289
  run expandExhaustsIteratorTest = start(Expand, DropHead, Stop)
    .then(expandPush).then(expandPullFromIter).then(expandPullFromIter).then(expandPush)
    .expect(state.expandIterRem == EXPAND_LEN and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run batchAggregateResumePreservesBudgetTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(false)).then(batchPushAggregate(1))
    .expect(state.batchLeft == 0 and state.inPulled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run batchAggregateRestartDropsAggTest = start(Batch, DropHead, Restart)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(false))
    .expect(not(state.hasAgg) and state.batchLeft == BATCH_MAX and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run batchAggregateStopFailsTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(false))
    .expect(state.phase == Failed and state.reason == OfAggregate and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run conflateAggregateResumeKeepsAggTest = start(Conflate, DropHead, Resume)
    .then(conflatePush).then(conflatePushAggregateFail(false)).then(conflatePush).then(conflatePull)
    .expect(not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run conflateAggregateRestartResetsAggTest = start(Conflate, DropHead, Restart)
    .then(conflatePush).then(conflatePushAggregateFail(false))
    .expect(not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1148-1161
  run conflateAggregateStopTest = start(Conflate, DropHead, Stop)
    .then(conflatePush).then(conflatePushAggregateFail(false))
    .expect(state.phase == Failed and state.reason == OfAggregate and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1101
  run batchPendingFlushStopTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchPullPendingFail)
    .expect(state.phase == Failed and state.reason == OfCost and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1110-1127
  run batchCostStopTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushCostFail)
    .expect(state.phase == Failed and state.reason == OfCost and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run batchSeedStopTest = start(Batch, DropHead, Stop)
    .then(batchPushSeedFail)
    .expect(state.phase == Failed and state.reason == OfSeed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run conflateSeedStopTest = start(Conflate, DropHead, Stop)
    .then(conflatePushSeedFail)
    .expect(state.phase == Failed and state.reason == OfSeed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1101
  run batchPendingFlushResumeTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchPullPendingFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1110-1127
  run batchCostResumeTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushCostFail)
    .expect(state.inPulled and state.hasAgg and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run batchSeedResumeTest = start(Batch, DropHead, Resume)
    .then(batchPushSeedFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run conflateSeedResumeTest = start(Conflate, DropHead, Resume)
    .then(conflatePushSeedFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1079-1101
  run batchPendingFlushRestartTest = start(Batch, DropHead, Restart)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchPullPendingFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1110-1127
  run batchCostRestartTest = start(Batch, DropHead, Restart)
    .then(batchPushAggregate(1)).then(batchPushCostFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run batchSeedRestartTest = start(Batch, DropHead, Restart)
    .then(batchPushSeedFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1130-1144
  run conflateSeedRestartTest = start(Conflate, DropHead, Restart)
    .then(conflatePushSeedFail)
    .expect(state.inPulled and not(state.hasAgg) and invariant)

  // fraktor-added: Batch Resume retains a partial aggregate mutation while consuming no budget.
  run batchAggregateResumeKeepsPartialMutationTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(true)).then(batchPushAggregate(1)).then(batchPullFlush)
    .expect(not(state.hasAgg) and not(state.aggMutated) and state.batchLeft == BATCH_MAX and invariant)

  // fraktor-added: Batch Restart discards a partial aggregate mutation and restores the full budget.
  run batchAggregateRestartDropsPartialMutationTest = start(Batch, DropHead, Restart)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(true)).then(batchPushAggregate(1)).then(batchPullFlush)
    .expect(not(state.hasAgg) and not(state.aggMutated) and state.batchLeft == BATCH_MAX and invariant)

  // fraktor-added: Batch Stop fails immediately after a partial aggregate mutation.
  run batchAggregateStopKeepsPartialMutationTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushAggregateFail(true))
    .expect(state.phase == Failed and state.reason == OfAggregate and state.aggMutated and invariant)

  // fraktor-added: Conflate Resume retains a partial aggregate mutation until flush.
  run conflateAggregateResumeKeepsPartialMutationTest = start(Conflate, DropHead, Resume)
    .then(conflatePush).then(conflatePushAggregateFail(true)).then(conflatePush).then(conflatePull)
    .expect(not(state.hasAgg) and not(state.aggMutated) and invariant)

  // fraktor-added: Conflate Restart discards a partial aggregate mutation and resets the aggregate.
  run conflateAggregateRestartDropsPartialMutationTest = start(Conflate, DropHead, Restart)
    .then(conflatePush).then(conflatePushAggregateFail(true)).then(conflatePush).then(conflatePull)
    .expect(not(state.hasAgg) and not(state.aggMutated) and invariant)

  // fraktor-added: Conflate Stop fails immediately after a partial aggregate mutation.
  run conflateAggregateStopKeepsPartialMutationTest = start(Conflate, DropHead, Stop)
    .then(conflatePush).then(conflatePushAggregateFail(true))
    .expect(state.phase == Failed and state.reason == OfAggregate and state.aggMutated and invariant)

  // The decider that goes on is not asked about a failure of the sender, and what the batch holds is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2130-2134
  run batchUpstreamFailureTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(upstreamFail).then(idle)
    .expect(state.phase == Failed and state.reason == OfUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2130-2134
  run conflateUpstreamFailureTest = start(Conflate, DropHead, Restart)
    .then(conflatePush).then(upstreamFail)
    .expect(state.phase == Failed and state.reason == OfUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2130-2134
  run bufferUpstreamFailureTest = start(Buffer, Backpressure, Stop)
    .then(bufEnqueue).then(upstreamFail)
    .expect(state.phase == Failed and state.reason == OfUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2130-2134
  run expandUpstreamFailureTest = start(Expand, DropHead, Stop)
    .then(expandPush).then(upstreamFail)
    .expect(state.phase == Failed and state.reason == OfUpstream and invariant)

  // The completion of the sender with nothing held.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1170
  run batchCompletesWithNothingHeldTest = start(Batch, DropHead, Stop)
    .then(batchUpstreamComplete).then(idle)
    .expect(state.phase == Completed and invariant)

  // `sendComplete` arrives while the batch waits. One request gets the batch and the completion.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala:179-185
  run batchCompletesAfterHeldBatchTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushAggregate(1)).then(batchUpstreamComplete)
    .expect(state.phase == Running and state.hasAgg and invariant)
    .then(batchPullDrain).then(idle)
    .expect(state.phase == Completed and not(state.hasAgg) and invariant)

  // The batch, the pending element and the completion, with two requests.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1176-1197
  run batchCompletesAfterPendingElementTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchUpstreamComplete).then(batchPullDrain)
    .expect(state.phase == Running and state.hasAgg and not(state.hasPending) and invariant)
    .then(batchPullDrain).then(idle)
    .expect(state.phase == Completed and not(state.hasAgg) and invariant)

  // The flush has already made a batch of the pending element when the sender completes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1197
  run batchCompletesAfterReseedTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchPullFlush).then(batchUpstreamComplete)
    .expect(state.phase == Running and state.hasAgg and invariant)
    .then(batchPullDrain)
    .expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1186-1189
  run batchDrainSeedStopTest = start(Batch, DropHead, Stop)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchUpstreamComplete).then(batchPullDrainSeedFail)
    .expect(state.phase == Failed and state.reason == OfSeed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1190-1196
  run batchDrainSeedResumeTest = start(Batch, DropHead, Resume)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchUpstreamComplete).then(batchPullDrainSeedFail)
    .expect(state.phase == Completed and state.reason == NoFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1191-1196
  run batchDrainSeedRestartTest = start(Batch, DropHead, Restart)
    .then(batchPushAggregate(1)).then(batchPushDeferPending(3)).then(batchUpstreamComplete).then(batchPullDrainSeedFail)
    .expect(state.phase == Completed and state.reason == NoFailure and invariant)

  // The completion of the sender with nothing held, after one conflation has left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1170
  run conflateCompletesWithNothingHeldTest = start(Conflate, DropHead, Stop)
    .then(conflatePush).then(conflatePull).then(conflateUpstreamComplete).then(idle)
    .expect(state.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1168-1180
  run conflateCompletesAfterHeldAggregateTest = start(Conflate, DropHead, Stop)
    .then(conflatePush).then(conflatePush).then(conflateUpstreamComplete)
    .expect(state.phase == Running and state.hasAgg and invariant)
    .then(conflatePull).then(idle)
    .expect(state.phase == Completed and not(state.hasAgg) and invariant)
}
