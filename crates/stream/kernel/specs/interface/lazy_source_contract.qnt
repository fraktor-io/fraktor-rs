// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a receiver and the created source see of `Source.lazySource`: the first demand creates the source,
// each demand asks it once, and its end is the end of the stream, without another demand.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:37-101, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2124-2135
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:132-273, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:199-214
// Differences: none.
module lazy_source_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:54-87
  type Creation = Created | FactoryFails | MaterializationFails

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:48-92
  type Phase = Running | Completed | Failed | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:45-94
  type MatValue = Pending | Materialized | FailedWithCause | NeverMaterialized

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:54-73
  type Inner = Absent | Unasked | Asked | Ended | Cancelled

  // fraktor-added: what a replay compares: the calls of the factory, the demands and the elements of the
  // receiver, the end that it sees, the materialized value, and what the created source sees.
  type State = {
    creation: Creation, calls: int, requested: int, got: int, phase: Phase, value: MatValue, inner: Inner,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ creation: Creation })
    | Request
    | InnerGives
    | InnerGivesTheLast
    | InnerCompletes
    | InnerFails
    | DownstreamLeaves
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:45-90
  pure def initial(creation: Creation): State =
    { creation: creation, calls: 0, requested: 0, got: 0, phase: Running, value: Pending, inner: Absent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:53-88
  pure def created(s: State): State =
    if (s.creation == Created) { ...s, calls: s.calls + 1, value: Materialized, inner: Asked }
    else { ...s, calls: s.calls + 1, value: FailedWithCause, phase: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:63-69
  pure def asked(s: State): State = {
    val demanded = { ...s, requested: s.requested + 1 }
    if (s.inner == Absent) created(demanded) else { ...demanded, inner: Asked }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:77
  pure def given(s: State): State = { ...s, got: s.got + 1, inner: Unasked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  pure def finished(s: State): State = { ...s, phase: Completed, inner: Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  pure def broken(s: State): State = { ...s, phase: Failed, inner: Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:48-74
  pure def left(s: State): State =
    if (s.inner == Absent) { ...s, phase: Left, value: NeverMaterialized }
    else { ...s, phase: Left, inner: Cancelled }

  // fraktor-added: the created source can still end.
  pure def innerIsOpen(s: State): bool = s.inner == Unasked or s.inner == Asked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:44-90
  action begin(creation: Creation): bool = all {
    state' = initial(creation), lastAction' = Begin({ creation: creation }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:44-90
  action init: bool = {
    nondet creation = Set(Created, FactoryFails, MaterializationFails).oneOf()
    begin(creation)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:53-69
  action request: bool = all {
    state.phase == Running, state.inner == Absent or state.inner == Unasked,
    state' = asked(state), lastAction' = Request,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:77
  action innerGives: bool = all {
    state.inner == Asked, state.got < MAX_ELEMENTS,
    state' = given(state), lastAction' = InnerGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:211-213
  action innerGivesTheLast: bool = all {
    state.inner == Asked, state.got < MAX_ELEMENTS,
    state' = finished(given(state)), lastAction' = InnerGivesTheLast,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  action innerCompletes: bool = all {
    innerIsOpen(state),
    state' = finished(state), lastAction' = InnerCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:192-209
  action innerFails: bool = all {
    innerIsOpen(state),
    state' = broken(state), lastAction' = InnerFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:48-74
  action downstreamLeaves: bool = all {
    state.phase == Running,
    state' = left(state), lastAction' = DownstreamLeaves,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.phase != Running,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    request, innerGives, innerGivesTheLast, innerCompletes, innerFails, downstreamLeaves, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128-2134
  val endsWithTheInnerSource: bool = state.inner == Ended implies state.phase != Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:53-69
  val asksOnlyForADemand: bool = state.inner == Asked implies state.requested == state.got + 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:139-152
  val createsForTheFirstDemand: bool = state.calls == (if (state.requested == 0) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:45-94
  val theValueFollowsTheCreation: bool = and {
    state.value == Pending iff (state.calls == 0 and state.phase == Running),
    state.value == NeverMaterialized iff (state.calls == 0 and state.phase == Left),
    state.value == Materialized iff state.inner != Absent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:160-172
  val leavingCancelsTheInnerSource: bool = state.phase == Left implies not(innerIsOpen(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:37-101
  val invariant: bool = and {
    endsWithTheInnerSource,
    asksOnlyForADemand,
    createsForTheFirstDemand,
    theValueFollowsTheCreation,
    leavingCancelsTheInnerSource,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala:199-214
  run completesWithTheLastElementTest = begin(Created)
    .then(request).then(innerGives)
    .expect(state.got == 1 and state.phase == Running and state.inner == Unasked and invariant)
    .then(request).then(innerGivesTheLast)
    .expect(state.got == 2 and state.requested == 2 and state.phase == Completed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  run completesWithoutADemandTest = begin(Created)
    .then(request).then(innerGives).then(innerCompletes)
    .expect(state.got == 1 and state.requested == 1 and state.phase == Completed and invariant)

  // fraktor-added: a created source without elements, `Source.empty`, answers the first demand with its end.
  run emptyInnerSourceTest = begin(Created)
    .then(request).then(innerCompletes)
    .expect(state.got == 0 and state.phase == Completed and state.value == Materialized and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:192-209
  run failsWithTheInnerSourceTest = begin(Created)
    .then(request).then(innerGives).then(innerFails)
    .expect(state.got == 1 and state.phase == Failed and state.value == Materialized and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:211-215
  run failedInnerSourceTest = begin(Created)
    .then(request).then(innerFails)
    .expect(state.got == 0 and state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:139-158
  run leavingBeforeADemandTest = begin(Created)
    .then(downstreamLeaves)
    .expect(state.calls == 0 and state.value == NeverMaterialized and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:160-172
  run leavingAfterAnElementTest = begin(Created)
    .then(request).then(innerGives).then(downstreamLeaves)
    .expect(state.inner == Cancelled and state.value == Materialized and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:243-260
  run leavingWithADemandTest = begin(Created)
    .then(request).then(downstreamLeaves)
    .expect(state.inner == Cancelled and state.phase == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:217-222
  run factoryFailsTest = begin(FactoryFails)
    .then(request)
    .expect(state.value == FailedWithCause and state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala:224-241
  run materializationFailsTest = begin(MaterializationFails)
    .then(request)
    .expect(state.value == FailedWithCause and state.phase == Failed and invariant)
}
