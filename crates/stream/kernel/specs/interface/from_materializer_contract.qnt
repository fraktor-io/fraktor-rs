// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a user of `fromMaterializer` sees: the graph is created when the stage starts, and a failure of
// the factory or of the materialization fails both the stream and the materialized value with its cause.
//
// The model does not say what the value becomes when the stage stops before it starts.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:34-128
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:28-318
// Differences: none.
module from_materializer_contract {
  // `Sink` is a flow whose downstream belongs to the created sink.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:34-95
  type Operator = Source | Flow | Sink

  // What the user's code does: `MaterializationFails` throws in `mapMaterializedValue` of the created graph.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:204-225
  type Creation = Created | FactoryFails | MaterializationFails

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:71-85
  type Value = Pending | Materialized | FailedWithCause | AbruptlyStopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:52-69
  type Upstream = NoInput | Supplying | Exhausted | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:52-69
  type Downstream = NoOutput | Waiting | Completed | Broke

  // fraktor-added: one record for what the user sees.
  type State = {
    operator: Operator, creation: Creation, value: Value, upstream: Upstream, downstream: Downstream,
  }

  // fraktor-added: record each stimulus for replay.
  type Action = Init({ operator: Operator, creation: Creation }) | StartStage | FinishStream | Idle

  // fraktor-added: one stream with a deferred graph.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:43-46
  pure def described(operator: Operator, creation: Creation): State = {
    operator: operator, creation: creation, value: Pending,
    upstream: if (operator == Source) NoInput else Supplying,
    downstream: if (operator == Sink) NoOutput else Waiting,
  }

  // The stage fails, which cancels upstream and fails downstream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:79-83
  pure def failed(s: State): State = {
    ...s, value: FailedWithCause,
    upstream: if (s.upstream == Supplying) Cancelled else s.upstream,
    downstream: if (s.downstream == Waiting) Broke else s.downstream,
  }

  // One `try` covers the factory and the materialization of what it creates.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:71-85
  pure def started(s: State): State = match s.creation {
    | Created => { ...s, value: Materialized }
    | FactoryFails => failed(s)
    | MaterializationFails => failed(s)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:43-46
  action start(o: Operator, c: Creation): bool = all {
    state' = described(o, c),
    lastAction' = Init({ operator: o, creation: c }),
  }

  // fraktor-added: every operator with every outcome of the user's code.
  action init: bool = {
    nondet o = Set(Source, Flow, Sink).oneOf()
    nondet c = Set(Created, FactoryFails, MaterializationFails).oneOf()
    start(o, c)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:71-85
  action startStage: bool = all {
    state.value == Pending,
    state' = started(state),
    lastAction' = StartStage,
  }

  // The first stage of the stream completes, which is in the created graph for a source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:55-65
  action finishStream: bool = all {
    state.value == Materialized,
    state.upstream == Supplying or state.downstream == Waiting,
    state' = {
      ...state, upstream: if (state.upstream == Supplying) Exhausted else state.upstream,
      downstream: if (state.downstream == Waiting) Completed else state.downstream,
    },
    lastAction' = FinishStream,
  }

  // fraktor-added: terminal stutter once the value and both sides are settled, so that Apalache reports no
  // deadlock there.
  action idle: bool = all {
    state.value != Pending, state.upstream != Supplying, state.downstream != Waiting,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startStage, finishStream, idle }

  // fraktor-added: only the factory is guarded, so the value is left to the abrupt stop of the stage.
  action bugFailureEndsAbruptly: bool = all {
    state' = { ...started(state), value: AbruptlyStopped },
    lastAction' = StartStage,
  }

  // fraktor-added: the failure reaches the value but not the stream above.
  action bugFailureKeepsUpstream: bool = all {
    state' = { ...started(state), upstream: Supplying },
    lastAction' = StartStage,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:78-83
  val theValueKeepsTheCause: bool = state.value != Pending implies
    state.value == (if (state.creation == Created) Materialized else FailedWithCause)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:79-83
  val aFailureEndsTheStream: bool = (state.value != Pending and state.creation != Created) implies
    (state.upstream != Supplying and state.downstream != Waiting and state.downstream != Completed)

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and { theValueKeepsTheCause, aFailureEndsTheStream }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:46-54
  run sourceIsCreatedTest = start(Source, Created).then(startStage)
    .expect(state.value == Materialized and state.downstream == Waiting and invariant)
    .then(finishStream).expect(state.downstream == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:104-113
  run sourceFactoryFailsTest = start(Source, FactoryFails).then(startStage)
    .expect(state.value == FailedWithCause and state.downstream == Broke and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:115-125
  run sourceMaterializationFailsTest = start(Source, MaterializationFails).then(startStage)
    .expect(state.value == FailedWithCause and state.downstream == Broke and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:146-154
  run flowIsCreatedTest = start(Flow, Created).then(startStage)
    .expect(state.value == Materialized and state.downstream == Waiting and invariant)
    .then(finishStream).expect(state.downstream == Completed and state.upstream == Exhausted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:204-213
  run flowFactoryFailsTest = start(Flow, FactoryFails).then(startStage)
    .expect(state.value == FailedWithCause and state.downstream == Broke and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:215-225
  run flowMaterializationFailsTest = start(Flow, MaterializationFails).then(startStage)
    .expect(state.value == FailedWithCause and state.downstream == Broke and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:246-252
  run sinkIsCreatedTest = start(Sink, Created).then(startStage)
    .expect(state.value == Materialized and state.upstream == Supplying and invariant)
    .then(finishStream).expect(state.upstream == Exhausted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:302-309
  run sinkFactoryFailsTest = start(Sink, FactoryFails).then(startStage)
    .expect(state.value == FailedWithCause and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:311-318
  run sinkMaterializationFailsTest = start(Sink, MaterializationFails).then(startStage)
    .expect(state.value == FailedWithCause and state.upstream == Cancelled and invariant)

  // fraktor-added: the cause of a failed materialization is not lost.
  run bugSourceFailureEndsAbruptlyTest = start(Source, MaterializationFails).then(bugFailureEndsAbruptly)
    .expect(not(theValueKeepsTheCause) and not(invariant))

  // fraktor-added: the cause of a failed materialization is not lost.
  run bugFlowFailureEndsAbruptlyTest = start(Flow, MaterializationFails).then(bugFailureEndsAbruptly)
    .expect(not(theValueKeepsTheCause) and not(invariant))

  // fraktor-added: the cause of a failed materialization is not lost.
  run bugSinkFailureEndsAbruptlyTest = start(Sink, MaterializationFails).then(bugFailureEndsAbruptly)
    .expect(not(theValueKeepsTheCause) and not(invariant))

  // fraktor-added: a failed flow does not leave its upstream running.
  run bugFailureKeepsUpstreamTest = start(Flow, MaterializationFails).then(bugFailureKeepsUpstream)
    .expect(not(aFailureEndsTheStream) and not(invariant))
}
