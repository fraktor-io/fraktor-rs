// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a user of nested `Sink.fromMaterializer` calls sees: every created sink is materialized, also when the
// upstream is over before the first of them exists, and the end of the upstream reaches the innermost sink.
//
// `from_materializer_contract.qnt` states what one `fromMaterializer` promises and what a failing factory does.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:167-174, stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:34-85
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:264-300
// Differences: none.
module nested_from_materializer_contract {
  // `Exhausted` has completed and `Broken` has failed, before the stream starts or while it runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:63-65
  type Upstream = Supplying | Exhausted | Broken

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:71-84
  type Value = Pending | Materialized

  // The value of the innermost sink, which waits for the end of the upstream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:264-274
  type Result = Unsettled | Completed | FailedWithCause

  // fraktor-added: one record for what the user sees.
  type State = { upstream: Upstream, outer: Value, inner: Value, result: Result }

  // fraktor-added: record each stimulus for replay.
  type Action = Init({ upstream: Upstream }) | StartStream | EndUpstream({ upstream: Upstream }) | Idle

  // fraktor-added: one stream into a sink that is created inside a created sink.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:167-174
  pure def described(upstream: Upstream): State = {
    upstream: upstream, outer: Pending, inner: Pending, result: Unsettled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:63-65
  pure def resultOf(upstream: Upstream): Result = match upstream {
    | Supplying => Unsettled
    | Exhausted => Completed
    | Broken => FailedWithCause
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:167-174
  action start(u: Upstream): bool = all {
    state' = described(u),
    lastAction' = Init({ upstream: u }),
  }

  // fraktor-added: an upstream that runs, one that is empty and one that has failed.
  action init: bool = {
    nondet u = Set(Supplying, Exhausted, Broken).oneOf()
    start(u)
  }

  // The outlet of the outer sink is open until the created sink is materialized, so the outer stream does not
  // end with its upstream and leaves the inner sink its turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:167-174
  action startStream: bool = all {
    state.outer == Pending,
    state' = { ...state, outer: Materialized, inner: Materialized, result: resultOf(state.upstream) },
    lastAction' = StartStream,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:63-65
  action endWith(u: Upstream): bool = all {
    state.outer == Materialized,
    state.upstream == Supplying,
    state' = { ...state, upstream: u, result: resultOf(u) },
    lastAction' = EndUpstream({ upstream: u }),
  }

  // fraktor-added: the upstream completes or fails.
  action endUpstream: bool = {
    nondet u = Set(Exhausted, Broken).oneOf()
    endWith(u)
  }

  // fraktor-added: terminal stutter once the result is there, so that Apalache reports no deadlock.
  action idle: bool = all {
    state.result != Unsettled,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startStream, endUpstream, idle }

  // fraktor-added: the outer stream ends with its upstream, before the inner sink has started.
  action bugStreamEndsWithItsUpstream: bool = all {
    state' = { ...state, outer: Materialized },
    lastAction' = StartStream,
  }

  // fraktor-added: the outer stream ends with its upstream, and what the inner sink has created never runs.
  action bugInnermostSinkNeverRuns: bool = all {
    state' = { ...state, outer: Materialized, inner: Materialized },
    lastAction' = StartStream,
  }

  // fraktor-added: the end of the upstream stays in the outer stream.
  action bugEndStaysOutside: bool = all {
    state' = { ...state, upstream: Broken },
    lastAction' = EndUpstream({ upstream: Broken }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:264-300
  val everyCreatedSinkIsMaterialized: bool = state.inner == state.outer

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:63-65
  val theEndReachesTheInnermostSink: bool = state.outer == Materialized implies
    state.result == resultOf(state.upstream)

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    everyCreatedSinkIsMaterialized,
    theEndReachesTheInnermostSink,
    state.outer == Pending implies state.result == Unsettled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala:264-274
  run anEmptyUpstreamTest = start(Exhausted).then(startStream)
    .expect(state.inner == Materialized and state.result == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:65
  run aFailedUpstreamTest = start(Broken).then(startStream)
    .expect(state.inner == Materialized and state.result == FailedWithCause and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:64
  run anUpstreamThatCompletesTest = start(Supplying).then(startStream)
    .expect(state.inner == Materialized and state.result == Unsettled and invariant)
    .then(endWith(Exhausted)).expect(state.result == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SetupStage.scala:65
  run anUpstreamThatFailsTest = start(Supplying).then(startStream)
    .expect(state.inner == Materialized and state.result == Unsettled and invariant)
    .then(endWith(Broken)).expect(state.result == FailedWithCause and invariant)

  // fraktor-added: the inner sink of an empty upstream is not lost.
  run bugEmptyUpstreamLosesTheInnerSinkTest = start(Exhausted).then(bugStreamEndsWithItsUpstream)
    .expect(not(everyCreatedSinkIsMaterialized) and not(invariant))

  // fraktor-added: the innermost sink of an empty upstream runs.
  run bugEmptyUpstreamNeverSettlesTest = start(Exhausted).then(bugInnermostSinkNeverRuns)
    .expect(not(theEndReachesTheInnermostSink) and not(invariant))

  // fraktor-added: the innermost sink of a failed upstream runs.
  run bugFailedUpstreamNeverSettlesTest = start(Broken).then(bugInnermostSinkNeverRuns)
    .expect(not(theEndReachesTheInnermostSink) and not(invariant))

  // fraktor-added: the innermost sink sees the end of an upstream that ran.
  run bugEndStaysOutsideTest = start(Supplying).then(startStream).then(bugEndStaysOutside)
    .expect(not(theEndReachesTheInnermostSink) and not(invariant))
}
