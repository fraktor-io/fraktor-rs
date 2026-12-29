// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the upstream, the created sink and the holder of the materialized value see of
// `Sink.eagerFutureSink`. The stage asks for one element when it starts. The result of the future reaches it
// afterwards, also when the future has completed before. Until then the stage holds the element and the end of
// the upstream.
//
// Two orders fail as they do in Pekko: the created sink meets the first demand of the stage unanswered, and
// then asks as well (`pull` twice), or the element arrives before the created sink asks (`push` without a pull).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:655-773, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:740-750, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1841-1845
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:34-191
// Differences: none.
module eager_future_sink_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 2

  // fraktor-added: what the upstream does with the demand of the starting stage, before it returns.
  type Greeting = Silent | Gives | GivesTheLast | GivesAndBreaks | Completes | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:672-677
  type Outcome = Unresolved | HasSink | HasUnusableSink | HasFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:671-740
  type Upstream = Asked | Unasked | Completed | Broken | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:662-767
  type MatValue = Pending | Materialized | FailedWithCause | Abrupt

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:703-745
  type Inner = Absent | Resting | Asking | Finished | Failed | Left

  // fraktor-added: what a replay compares: how the run began, the elements that the upstream gave, the side of
  // the upstream, the materialized value, and the side of the created sink with the elements that it got.
  type State = { greeting: Greeting, given: int, upstream: Upstream, value: MatValue, inner: Inner, got: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ greeting: Greeting, future: Outcome })
    | Resolve({ future: Outcome })
    | UpstreamGives
    | UpstreamCompletes
    | UpstreamBreaks
    | InnerAsks
    | InnerLeaves
    | MaterializerStops
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:670-671
  pure def started(greeting: Greeting): State =
    { greeting: greeting, given: 0, upstream: Asked, value: Pending, inner: Absent, got: 0 }

  // fraktor-added: the upstream has not ended and has not been cancelled.
  pure def upstreamIsOpen(s: State): bool = s.upstream == Asked or s.upstream == Unasked

  // fraktor-added: the created sink can still ask and leave.
  pure def innerIsOpen(s: State): bool = s.inner == Resting or s.inner == Asking

  // fraktor-added: the stage waits for the future, or runs with an open created sink.
  pure def isRunning(s: State): bool = s.value == Pending or innerIsOpen(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:689
  pure def holds(s: State): bool = s.given > s.got

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:956-1000
  pure def left(s: State): State = if (upstreamIsOpen(s)) { ...s, upstream: Cancelled } else s

  // Once the created sink is there: Sinks.scala:712.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:688-690
  pure def given(s: State): State = {
    val taken = { ...s, given: s.given + 1, upstream: Unasked }
    match s.inner {
      | Absent => taken
      | Asking => { ...taken, inner: Resting, got: s.got + 1 }
      | _ => left({ ...taken, inner: Failed })
    }
  }

  // Once the created sink is there: Sinks.scala:713-716.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:692-694
  pure def completed(s: State): State =
    if (s.inner == Absent) { ...s, upstream: Completed }
    else { ...s, upstream: Completed, inner: Finished }

  // Once the created sink is there: Sinks.scala:717-720.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:696-699
  pure def broken(s: State): State =
    if (s.inner == Absent) { ...s, upstream: Broken }
    else { ...s, upstream: Broken, inner: Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:748-757
  pure def sinkIsReady(s: State): State = {
    val materialized = { ...s, value: Materialized }
    if (s.upstream == Broken) { ...materialized, inner: Failed }
    else if (s.upstream == Completed and not(holds(s))) { ...materialized, inner: Finished }
    else { ...materialized, inner: Resting }
  }

  // A sink that does not materialize: Sinks.scala:758-762.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:672-677
  pure def resolved(s: State, future: Outcome): State = match future {
    | Unresolved => s
    | HasSink => sinkIsReady(s)
    | HasUnusableSink => left({ ...s, value: FailedWithCause })
    | HasFailed => left({ ...s, value: FailedWithCause })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:723-740
  pure def asked(s: State): State =
    if (holds(s)) { ...s, got: s.got + 1, inner: if (s.upstream == Completed) Finished else Resting }
    else if (s.upstream == Unasked) { ...s, upstream: Asked, inner: Asking }
    else left({ ...s, inner: Failed })

  // fraktor-added: what the upstream does with the first demand.
  pure def greeted(s: State): State = match s.greeting {
    | Silent => s
    | Gives => given(s)
    | GivesTheLast => completed(given(s))
    | GivesAndBreaks => broken(given(s))
    | Completes => completed(s)
    | Breaks => broken(s)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:670-685
  pure def begun(greeting: Greeting, future: Outcome): State = resolved(greeted(started(greeting)), future)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:670-685
  action begin(greeting: Greeting, future: Outcome): bool = all {
    state' = begun(greeting, future), lastAction' = Begin({ greeting: greeting, future: future }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:670-685
  action init: bool = {
    nondet greeting = Set(Silent, Gives, GivesTheLast, GivesAndBreaks, Completes, Breaks).oneOf()
    nondet future = Set(Unresolved, HasSink, HasUnusableSink, HasFailed).oneOf()
    begin(greeting, future)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:672-679
  action resolve(future: Outcome): bool = all {
    state.value == Pending,
    state' = resolved(state, future), lastAction' = Resolve({ future: future }),
  }

  // Once the created sink is there: Sinks.scala:712.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:688-690
  action upstreamGives: bool = all {
    isRunning(state), state.upstream == Asked, state.given < MAX_ELEMENTS,
    state' = given(state), lastAction' = UpstreamGives,
  }

  // Once the created sink is there: Sinks.scala:713-716.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:692-694
  action upstreamCompletes: bool = all {
    isRunning(state), upstreamIsOpen(state),
    state' = completed(state), lastAction' = UpstreamCompletes,
  }

  // Once the created sink is there: Sinks.scala:717-720.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:696-699
  action upstreamBreaks: bool = all {
    isRunning(state), upstreamIsOpen(state),
    state' = broken(state), lastAction' = UpstreamBreaks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:724-740
  action innerAsks: bool = all {
    state.inner == Resting,
    state' = asked(state), lastAction' = InnerAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:741-744
  action innerLeaves: bool = all {
    innerIsOpen(state),
    state' = left({ ...state, inner: Left }), lastAction' = InnerLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:765-767
  action materializerStops: bool = all {
    state.value == Pending,
    state' = { ...state, value: Abrupt }, lastAction' = MaterializerStops,
  }

  // fraktor-added: terminal stutter once the stage is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    not(isRunning(state)),
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet future = Set(HasSink, HasUnusableSink, HasFailed).oneOf()
    any {
      resolve(future), upstreamGives, upstreamCompletes, upstreamBreaks, innerAsks, innerLeaves,
      materializerStops, idle,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-43
  val theFirstElementIsHeld: bool = state.got == 0 implies and {
    (state.greeting == Gives and state.inner == Failed) implies state.upstream == Broken,
    state.greeting == GivesTheLast implies not(Set(Finished, Failed).contains(state.inner)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-54
  val holdsAtMostOneElement: bool = innerIsOpen(state) implies state.given - state.got <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:703-708
  val theValueFollowsTheSink: bool = (state.value == Materialized) iff (state.inner != Absent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:748-751
  val aBrokenUpstreamBreaksTheSink: bool =
    (state.upstream == Broken and state.value == Materialized) implies state.inner == Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:56-76
  val aSinkOutlivesTheUpstreamOnlyWithAnElement: bool =
    (state.upstream == Completed and innerIsOpen(state)) implies holds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:162-169
  val noDemandOutlivesTheStage: bool =
    (state.value != Abrupt and upstreamIsOpen(state)) implies isRunning(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:655-773
  val invariant: bool = and {
    theFirstElementIsHeld,
    holdsAtMostOneElement,
    theValueFollowsTheSink,
    aBrokenUpstreamBreaksTheSink,
    aSinkOutlivesTheUpstreamOnlyWithAnElement,
    noDemandOutlivesTheStage,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-43
  run completedFutureHoldsTheElementTest = begin(Gives, HasSink)
    .expect(state.inner == Resting and state.given == 1 and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-43
  run completedFutureHoldsTheLastElementTest = begin(GivesTheLast, HasSink)
    .expect(state.inner == Resting and state.upstream == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-43
  run completedFutureTest = begin(Gives, HasSink)
    .expect(state.inner == Resting and state.given == 1 and state.got == 0 and invariant)
    .then(innerAsks).expect(state.got == 1 and state.upstream == Unasked and invariant)
    .then(innerAsks).then(upstreamGives).then(upstreamCompletes)
    .expect(state.got == 2 and state.inner == Finished and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:45-54
  run futureCompletesAfterAnElementTest = begin(Gives, Unresolved)
    .then(resolve(HasSink)).then(innerAsks).then(innerAsks).then(upstreamGives)
    .expect(state.got == 2 and state.inner == Resting and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:36-43
  run completedFutureWithTheLastElementTest = begin(GivesTheLast, HasSink)
    .expect(state.inner == Resting and holds(state) and invariant)
    .then(innerAsks).expect(state.got == 1 and state.inner == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:56-64
  run emptyUpstreamTest = begin(Completes, HasSink)
    .expect(state.value == Materialized and state.inner == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:66-76
  run emptyUpstreamBeforeTheFutureTest = begin(Completes, Unresolved)
    .then(resolve(HasSink)).expect(state.inner == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:78-85
  run failedFutureTest = begin(Gives, HasFailed)
    .expect(state.value == FailedWithCause and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:171-179
  run futureFailsLateTest = begin(Gives, Unresolved)
    .then(resolve(HasFailed)).expect(state.value == FailedWithCause and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:674-677
  run futureFailsAfterTheUpstreamBrokeTest = begin(Breaks, Unresolved)
    .then(resolve(HasFailed)).expect(state.value == FailedWithCause and state.upstream == Broken and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:87-107
  run brokenUpstreamTest = begin(Breaks, Unresolved)
    .then(resolve(HasSink)).expect(state.inner == Failed and state.value == Materialized and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:109-119
  run upstreamBreaksBehindAHeldElementTest = begin(GivesAndBreaks, Unresolved)
    .then(resolve(HasSink)).expect(state.inner == Failed and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:713-716
  run upstreamCompletesBeforeTheSinkAsksTest = begin(Gives, HasSink)
    .then(upstreamCompletes).expect(state.inner == Finished and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:162-169
  run innerLeavesTest = begin(Gives, HasSink)
    .then(innerAsks).then(innerLeaves)
    .expect(state.upstream == Cancelled and state.inner == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:741-744
  run innerLeavesWithADemandTest = begin(Gives, HasSink)
    .then(innerAsks).then(innerAsks).then(innerLeaves)
    .expect(state.upstream == Cancelled and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:150-160
  run sinkBeforeTheFirstElementTest = begin(Silent, HasSink)
    .expect(state.value == Materialized and state.inner == Resting and invariant)
    .then(innerAsks).expect(state.inner == Failed and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1841-1845
  run elementBeforeTheSinkAsksTest = begin(Silent, HasSink)
    .then(upstreamGives).expect(state.inner == Failed and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:758-762
  run unusableSinkTest = begin(Gives, HasUnusableSink)
    .expect(state.value == FailedWithCause and state.inner == Absent and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala:181-191
  run materializerStopsTest = begin(Silent, Unresolved)
    .then(materializerStops).expect(state.value == Abrupt and invariant)
}
