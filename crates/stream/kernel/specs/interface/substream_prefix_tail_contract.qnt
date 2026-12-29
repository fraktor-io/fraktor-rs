// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a user of `prefixAndTail` and `flatMapPrefix` sees: the prefix is handed over once, the rest of
// the stream goes to the tail or through the nested flow, and an early cancellation follows the
// `NestedMaterializationCancellationPolicy`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:269-380, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:28-203, stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:640-690, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:977-1000
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:35-296, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:45-760
// Differences: none.
module substream_prefix_tail_contract {
  // fraktor-added: two elements show a prefix that is incomplete and one that is complete.
  pure val MAX_PREFIX = 2

  // fraktor-added: one element behind the prefix, and one from the nested flow, show that they pass.
  pure val MAX_PASSED = 1

  // `Propagating`, `Eager` and `Failing` are `flatMapPrefix`: with each value of the policy, and with
  // a factory that throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:39-43
  type Operator = PrefixAndTail | Propagating | Eager | Failing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:895-937
  type Tail = NoTail | TailOffered | TailSubscribed | TailCompleted | TailFailed | TailTimedOut | TailCancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:139-163
  type Port = Absent | Open | Closed | Broken

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:57-63
  type Value = NoValue | Pending | Materialized | NeverMaterialized | AbruptlyStopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:97-129
  type Downstream = Quiet | Asked | Ended | Broke | Cancelled

  // `handovers` counts the pairs that were emitted, or the calls of the factory.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:45-53
  type State = {
    operator: Operator, prefixLeft: int, handovers: int, passed: int, received: int,
    tail: Tail, nestedInput: Port, nestedOutput: Port, value: Value, cancelDeferred: bool,
    upstreamClosed: bool, downstream: Downstream, stopped: bool,
  }

  // fraktor-added: record each stimulus for replay.
  type Action = Init({ operator: Operator, prefix: int }) | DownstreamPull | PushPrefixElement | PassElement
    | NestedFlowEmits | NestedFlowCompletesOutput | NestedFlowCancelsInput
    | TailSubscribeAndPull | TailSubscriberCancel | TailSubscriptionTimeoutCancel
    | EarlyDownstreamCancel | LateDownstreamCancel | OnUpstreamFinish | OnUpstreamFailure
    | AbruptTerminatePostStop

  // fraktor-added: one materialized operator.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:97-111
  pure def starting(operator: Operator, prefix: int): State = {
    operator: operator, prefixLeft: prefix, handovers: 0, passed: 0, received: 0,
    tail: NoTail, nestedInput: Absent, nestedOutput: Absent,
    value: if (operator == PrefixAndTail) NoValue else Pending, cancelDeferred: false,
    upstreamClosed: false, downstream: Quiet, stopped: false,
  }

  // The operator ends once both sides of the nested flow did.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:144-162
  pure def settle(s: State): State =
    { ...s, stopped: s.nestedInput != Open and s.nestedOutput != Open }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:320-359
  pure def offerTail(s: State): State = {
    ...s, handovers: s.handovers + 1, downstream: Ended, stopped: s.upstreamClosed,
    tail: if (s.upstreamClosed) TailCompleted else TailOffered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:168-196
  pure def materializeFlow(s: State): State = settle({
    ...s, handovers: s.handovers + 1, value: Materialized, cancelDeferred: false,
    nestedInput: if (s.upstreamClosed) Closed else Open,
    nestedOutput: if (s.downstream == Cancelled) Closed else Open,
  })

  // Downstream sees the failure unless it cancelled before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:981-1000
  pure def failStage(s: State): State = {
    ...s, cancelDeferred: false, upstreamClosed: true, stopped: true,
    downstream: if (s.downstream == Cancelled) Cancelled else Broke,
    value: if (s.value == Pending) NeverMaterialized else s.value,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:131-200
  pure def handOver(s: State): State = match s.operator {
    | PrefixAndTail => offerTail(s)
    | Propagating => materializeFlow(s)
    | Eager => materializeFlow(s)
    | Failing => failStage({ ...s, handovers: s.handovers + 1 })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:113-129
  pure def cancelEarly(s: State): State = {
    val cancelled = { ...s, downstream: Cancelled }
    if (s.operator == PrefixAndTail) { ...cancelled, upstreamClosed: true, stopped: true }
    else if (s.operator == Eager) failStage(cancelled)
    else if (s.prefixLeft == 0) handOver(cancelled)
    else { ...cancelled, cancelDeferred: true }
  }

  // Without demand, `prefixAndTail` keeps the short prefix until downstream pulls.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:349-359
  pure def finishUpstream(s: State): State = {
    val finished = { ...s, upstreamClosed: true }
    if (s.handovers == 0) {
      if (s.operator == PrefixAndTail and s.downstream != Asked) finished else handOver(finished)
    }
    else if (s.operator == PrefixAndTail) { ...finished, tail: TailCompleted, stopped: true }
    else settle({ ...finished, nestedInput: Closed })
  }

  // Behind the prefix only the tail or the nested flow sees the failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:87-95
  pure def failUpstream(s: State): State =
    if (s.handovers == 0) failStage(s)
    else if (s.operator == PrefixAndTail) { ...s, upstreamClosed: true, tail: TailFailed, stopped: true }
    else settle({ ...s, upstreamClosed: true, nestedInput: Broken })

  // An open tail completes, and the nested flow stops with the stream that runs it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:981-1000
  pure def stopAbruptly(s: State): State = {
    ...s, cancelDeferred: false, upstreamClosed: true, stopped: true,
    tail: if (s.tail == TailOffered or s.tail == TailSubscribed) TailCompleted else s.tail,
    nestedInput: if (s.nestedInput == Open) Closed else s.nestedInput,
    nestedOutput: if (s.nestedOutput == Open) Closed else s.nestedOutput,
    value: if (s.value == Pending) AbruptlyStopped else s.value,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:39-55
  action start(operator: Operator, prefix: int): bool = all {
    state' = starting(operator, prefix),
    lastAction' = Init({ operator: operator, prefix: prefix }),
  }

  // fraktor-added: every operator, with and without a prefix to wait for.
  action init: bool = any {
    start(PrefixAndTail, 0), start(PrefixAndTail, MAX_PREFIX),
    start(Propagating, 0), start(Propagating, MAX_PREFIX),
    start(Eager, 0), start(Eager, MAX_PREFIX),
    start(Failing, 0), start(Failing, MAX_PREFIX),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:97-111
  action downstreamPull: bool = all {
    not(state.stopped), state.downstream == Quiet,
    val asked = { ...state, downstream: Asked }
    state' = if (state.handovers == 0 and (state.prefixLeft == 0 or state.upstreamClosed)) handOver(asked) else asked,
    lastAction' = DownstreamPull,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:65-78
  action pushPrefixElement: bool = all {
    not(state.upstreamClosed), state.handovers == 0, state.prefixLeft > 0,
    state.downstream == Asked or state.cancelDeferred,
    val taken = { ...state, prefixLeft: state.prefixLeft - 1 }
    state' = if (taken.prefixLeft == 0) handOver(taken) else taken,
    lastAction' = PushPrefixElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:65-67
  action passElement: bool = all {
    not(state.upstreamClosed), state.passed < MAX_PASSED,
    state.tail == TailSubscribed or state.nestedInput == Open,
    state' = { ...state, passed: state.passed + 1 },
    lastAction' = PassElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:140-142
  action nestedFlowEmits: bool = all {
    state.nestedOutput == Open, state.downstream == Asked, state.received < MAX_PASSED,
    state' = { ...state, received: state.received + 1 },
    lastAction' = NestedFlowEmits,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:144-146
  action nestedFlowCompletesOutput: bool = all {
    state.nestedOutput == Open,
    state' = settle({ ...state, nestedOutput: Closed, downstream: Ended }),
    lastAction' = NestedFlowCompletesOutput,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:158-162
  action nestedFlowCancelsInput: bool = all {
    state.nestedInput == Open,
    state' = settle({ ...state, nestedInput: Closed, upstreamClosed: true }),
    lastAction' = NestedFlowCancelsInput,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:311-318
  action tailSubscribeAndPull: bool = all {
    state.tail == TailOffered,
    state' = { ...state, tail: TailSubscribed },
    lastAction' = TailSubscribeAndPull,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:235-259
  action tailSubscriberCancel: bool = all {
    state.tail == TailSubscribed,
    state' = { ...state, tail: TailCancelled, upstreamClosed: true, stopped: true },
    lastAction' = TailSubscriberCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:290-298
  action tailSubscriptionTimeoutCancel: bool = all {
    state.tail == TailOffered,
    state' = { ...state, tail: TailTimedOut, upstreamClosed: true, stopped: true },
    lastAction' = TailSubscriptionTimeoutCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:117-128
  action earlyDownstreamCancel: bool = all {
    not(state.stopped), state.handovers == 0, state.downstream != Cancelled,
    state' = cancelEarly(state),
    lastAction' = EarlyDownstreamCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:114-115
  action lateDownstreamCancel: bool = all {
    state.nestedOutput == Open,
    state' = settle({ ...state, nestedOutput: Closed, downstream: Cancelled }),
    lastAction' = LateDownstreamCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:80-85
  action onUpstreamFinish: bool = all {
    not(state.stopped), not(state.upstreamClosed),
    state' = finishUpstream(state),
    lastAction' = OnUpstreamFinish,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:87-95
  action onUpstreamFailure: bool = all {
    not(state.stopped), not(state.upstreamClosed),
    state' = failUpstream(state),
    lastAction' = OnUpstreamFailure,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:57-63
  action abruptTerminatePostStop: bool = all {
    not(state.stopped),
    state' = stopAbruptly(state),
    lastAction' = AbruptTerminatePostStop,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    downstreamPull, pushPrefixElement, passElement,
    nestedFlowEmits, nestedFlowCompletesOutput, nestedFlowCancelsInput,
    tailSubscribeAndPull, tailSubscriberCancel, tailSubscriptionTimeoutCancel,
    earlyDownstreamCancel, lateDownstreamCancel,
    onUpstreamFinish, onUpstreamFailure, abruptTerminatePostStop,
  }

  // fraktor-added: the nested flow starts without hearing of the cancellation before it.
  action bugDropDeferredCancelOnMaterialize: bool = all {
    state' = { ...handOver({ ...state, prefixLeft: 0 }), nestedOutput: Open },
    lastAction' = PushPrefixElement,
  }

  // fraktor-added: an abrupt stop forgets the materialized value.
  action bugStopLeavesMatPromisePending: bool = all {
    state' = { ...stopAbruptly(state), value: Pending },
    lastAction' = AbruptTerminatePostStop,
  }

  // fraktor-added: an element behind the prefix calls the factory again.
  action bugReentrantDoubleMaterialize: bool = all {
    state' = { ...state, passed: state.passed + 1, handovers: state.handovers + 1 },
    lastAction' = PassElement,
  }

  // fraktor-added: the operator stops at the timeout but the tail stays usable.
  action bugTimeoutLeavesTailOpen: bool = all {
    state' = { ...state, upstreamClosed: true, stopped: true },
    lastAction' = TailSubscriptionTimeoutCancel,
  }

  // fraktor-added: an element behind the prefix still counts for the prefix.
  action bugPrefixLeftUnderflow: bool = all {
    state' = { ...state, passed: state.passed + 1, prefixLeft: state.prefixLeft - 1 },
    lastAction' = PassElement,
  }

  // fraktor-added: an early cancellation stops the operator although the policy propagates it.
  action bugEagerCancelIgnoresPropagate: bool = all {
    state' = failStage({ ...state, downstream: Cancelled }),
    lastAction' = EarlyDownstreamCancel,
  }

  // fraktor-added: a late cancellation cuts the nested flow off from an upstream that still runs.
  action bugCancelStopsNestedInput: bool = all {
    state' = { ...state, nestedInput: Closed, nestedOutput: Closed, downstream: Cancelled },
    lastAction' = LateDownstreamCancel,
  }

  // fraktor-added: a nested flow that fails while it is materialized leaves the value to the abrupt stop.
  action bugNestedFailureEndsAbruptly: bool = all {
    state' = { ...handOver({ ...state, prefixLeft: 0 }), value: AbruptlyStopped },
    lastAction' = PushPrefixElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:65-73
  val prefixLeftNonNegative: bool = state.prefixLeft >= 0 and state.prefixLeft <= MAX_PREFIX

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:182-186
  val deferredCancelAppliedOnMaterialize: bool = state.handovers > 0 implies
    (not(state.cancelDeferred) and (state.downstream == Cancelled implies state.nestedOutput != Open))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:57-63
  val matPromiseResolvedOnFlatMapStop: bool = state.stopped implies state.value != Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:290-298
  val subscriptionTimeoutClosesTail: bool = state.stopped implies and {
    state.upstreamClosed, state.tail != TailOffered, state.tail != TailSubscribed,
    state.nestedInput != Open, state.nestedOutput != Open,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:65-78
  val noReentrantDoubleMaterialize: bool = state.handovers <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:326-370
  val propagatedCancelWaitsForPrefix: bool =
    (lastAction == EarlyDownstreamCancel and state.operator == Propagating) implies not(state.stopped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:272-289
  val openUpstreamKeepsNestedInput: bool =
    state.value == Materialized implies (state.nestedInput == Open iff not(state.upstreamClosed))

  // One `try` covers the factory and the materialization of the nested flow.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:168-179
  val failedHandoverIsNeverMaterialized: bool =
    (state.operator == Failing and state.handovers > 0) implies state.value == NeverMaterialized

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    prefixLeftNonNegative, deferredCancelAppliedOnMaterialize, matPromiseResolvedOnFlatMapStop,
    subscriptionTimeoutClosesTail, noReentrantDoubleMaterialize, propagatedCancelWaitsForPrefix,
    openUpstreamKeepsNestedInput, failedHandoverIsNeverMaterialized,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:57-66
  run prefixAndTailSubscribeAndCompleteTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).expect(state.tail == TailOffered and state.downstream == Ended)
    .then(tailSubscribeAndPull).then(passElement).then(onUpstreamFinish)
    .expect(state.tail == TailCompleted and state.passed == 1 and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:124-143
  run prefixAndTailSubscriptionTimeoutTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(tailSubscriptionTimeoutCancel)
    .expect(state.tail == TailTimedOut and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:68-77
  run prefixAndTailZeroTakeCountTest = start(PrefixAndTail, 0).then(downstreamPull)
    .expect(state.handovers == 1 and state.tail == TailOffered).then(tailSubscribeAndPull).then(passElement)
    .then(abruptTerminatePostStop).expect(state.tail == TailCompleted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:349-355
  run prefixAndTailShortInputWaitsForDemandTest = start(PrefixAndTail, 2).then(onUpstreamFinish)
    .expect(not(state.stopped) and state.handovers == 0).then(downstreamPull)
    .expect(state.handovers == 1 and state.tail == TailCompleted and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:172-188
  run prefixAndTailFailureBeforePrefixTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(onUpstreamFailure)
    .expect(state.downstream == Broke and state.handovers == 0 and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:190-215
  run prefixAndTailFailureBehindPrefixTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(tailSubscribeAndPull).then(onUpstreamFailure)
    .expect(state.downstream == Ended and state.tail == TailFailed and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:217-233
  run prefixAndTailMasterCancelTest = start(PrefixAndTail, 2).then(downstreamPull).then(pushPrefixElement)
    .then(earlyDownstreamCancel).expect(state.upstreamClosed and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala:235-259
  run prefixAndTailTailCancelTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(tailSubscribeAndPull).then(tailSubscriberCancel)
    .expect(state.upstreamClosed and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:326-370
  run flatMapPrefixDeferredCancelTest = start(Propagating, 2).then(downstreamPull).then(pushPrefixElement)
    .then(earlyDownstreamCancel).expect(state.cancelDeferred and state.value == Pending and not(state.upstreamClosed))
    .then(pushPrefixElement)
    .expect(state.value == Materialized and state.nestedOutput == Closed and state.nestedInput == Open)
    .then(passElement).then(nestedFlowCancelsInput).expect(state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:632-647
  run flatMapPrefixCancelBeforePullRequestsPrefixTest = start(Propagating, 2).then(earlyDownstreamCancel)
    .then(pushPrefixElement).then(pushPrefixElement).then(onUpstreamFinish)
    .expect(state.value == Materialized and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:649-664
  run flatMapPrefixCancelWithoutPrefixTest = start(Propagating, 0).then(earlyDownstreamCancel)
    .expect(state.value == Materialized and state.nestedOutput == Closed and state.nestedInput == Open)
    .then(passElement).then(nestedFlowCancelsInput).expect(state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:154-180
  run flatMapPrefixEmptyUpstreamEmitsTest = start(Propagating, 2).then(downstreamPull).then(onUpstreamFinish)
    .expect(state.nestedInput == Closed and state.nestedOutput == Open and not(state.stopped))
    .then(nestedFlowEmits).then(nestedFlowCompletesOutput)
    .expect(state.received == 1 and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:125-128
  run flatMapPrefixNoPropagateAndUpstreamFailTest = start(Eager, 2).then(downstreamPull)
    .then(earlyDownstreamCancel).expect(state.value == NeverMaterialized and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:245-256
  run flatMapPrefixNestedFlowCancelsInputAndEmitsTest = start(Eager, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(nestedFlowCancelsInput)
    .expect(state.upstreamClosed and not(state.stopped)).then(nestedFlowEmits)
    .then(lateDownstreamCancel).expect(state.received == 1 and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:272-289
  run flatMapPrefixNestedFlowOutlivesDownstreamTest = start(Eager, 0).then(downstreamPull)
    .then(nestedFlowCompletesOutput).expect(state.downstream == Ended and not(state.stopped))
    .then(passElement).then(onUpstreamFinish).expect(state.passed == 1 and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:291-324
  run flatMapPrefixLateCancelTest = start(Eager, 0).then(downstreamPull).then(lateDownstreamCancel)
    .expect(state.nestedOutput == Closed and state.nestedInput == Open and not(state.stopped))
    .then(passElement).then(nestedFlowCancelsInput).expect(state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:90-93
  run flatMapPrefixUpstreamFailureBeforeMatTest = start(Propagating, 2).then(downstreamPull)
    .then(onUpstreamFailure)
    .expect(state.value == NeverMaterialized and state.downstream == Broke and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:87-89
  run flatMapPrefixUpstreamFailureAfterMatTest = start(Propagating, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(onUpstreamFailure)
    .expect(state.nestedInput == Broken and state.downstream == Asked and not(state.stopped))
    .then(nestedFlowEmits).then(nestedFlowCompletesOutput).expect(state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:111-123
  run flatMapPrefixFactoryFailureTest = start(Failing, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement)
    .expect(state.value == NeverMaterialized and state.downstream == Broke and state.upstreamClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:539-552
  run flatMapPrefixFactoryFailureAfterCancelTest = start(Failing, 2).then(earlyDownstreamCancel)
    .then(pushPrefixElement).then(pushPrefixElement)
    .expect(state.value == NeverMaterialized and state.downstream == Cancelled and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:458-486
  run flatMapPrefixAbruptTerminationTest = start(Propagating, 2).then(downstreamPull).then(pushPrefixElement)
    .then(abruptTerminatePostStop).expect(state.value == AbruptlyStopped and state.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala:488-508
  run flatMapPrefixAbruptTerminationAfterMatTest = start(Propagating, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(passElement).then(abruptTerminatePostStop)
    .expect(state.value == Materialized and state.nestedInput == Closed and state.stopped and invariant)

  // fraktor-added: the nested output of a cancelled stream must be closed.
  run bugDropDeferredCancelOnMaterializeTest = start(Propagating, 2).then(downstreamPull).then(pushPrefixElement)
    .then(earlyDownstreamCancel).then(bugDropDeferredCancelOnMaterialize)
    .expect(not(deferredCancelAppliedOnMaterialize) and not(invariant))

  // fraktor-added: a stopped operator must have resolved its value.
  run bugStopLeavesMatPromisePendingTest = start(Propagating, 2).then(bugStopLeavesMatPromisePending)
    .expect(not(matPromiseResolvedOnFlatMapStop) and not(invariant))

  // fraktor-added: the factory runs once.
  run bugReentrantDoubleMaterializeTest = start(Propagating, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(bugReentrantDoubleMaterialize)
    .expect(not(noReentrantDoubleMaterialize) and not(invariant))

  // fraktor-added: a tail that timed out cannot be used.
  run bugTimeoutLeavesTailOpenTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(bugTimeoutLeavesTailOpen)
    .expect(not(subscriptionTimeoutClosesTail) and not(invariant))

  // fraktor-added: the prefix has no more elements than asked for.
  run bugPrefixLeftUnderflowTest = start(PrefixAndTail, 2).then(downstreamPull)
    .then(pushPrefixElement).then(pushPrefixElement).then(tailSubscribeAndPull).then(bugPrefixLeftUnderflow)
    .expect(not(prefixLeftNonNegative) and not(invariant))

  // fraktor-added: the policy keeps the stream running until the nested flow hears of the cancellation.
  run bugEagerCancelIgnoresPropagateTest = start(Propagating, 2).then(downstreamPull)
    .then(bugEagerCancelIgnoresPropagate).expect(not(propagatedCancelWaitsForPrefix) and not(invariant))

  // fraktor-added: the nested flow keeps consuming behind a late cancellation.
  run bugCancelStopsNestedInputTest = start(Propagating, 0).then(downstreamPull)
    .then(bugCancelStopsNestedInput).expect(not(openUpstreamKeepsNestedInput) and not(invariant))

  // fraktor-added: the cause of a failed materialization is not lost.
  run bugNestedFailureEndsAbruptlyTest = start(Failing, 2).then(downstreamPull).then(pushPrefixElement)
    .then(bugNestedFailureEndsAbruptly).expect(not(failedHandoverIsNeverMaterialized) and not(invariant))
}
