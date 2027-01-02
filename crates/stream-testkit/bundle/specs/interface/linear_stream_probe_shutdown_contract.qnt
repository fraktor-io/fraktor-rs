// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a subscriber and a publisher see when the materializer stops while `upstream ~> operator ~> subscriber` runs in
// one island.
//
// The upstream is either a publisher outside the island, behind an input boundary, or a source that is a stage of the
// island. Only a publisher is a boundary, so only then does a failure run through the operator before the stages stop.
// Whatever the stages do, a subscriber that has not seen an end gets the reason of the stop in the end.
//
// The publisher sends only on demand, so no element waits in the input buffer of its boundary.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-283, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:515-611, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-929, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:279-318, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:773-789
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:370-413
// Differences: none.
module linear_stream_probe_shutdown_contract {
  // fraktor-added: bound of the elements of one stream.
  pure val MAX_ELEMENTS = 2

  // A publisher has an input boundary, and a source inside the island has none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:895-903
  type Origin = Publisher | Source

  // What the operator does with a failure. `Holds` is a recovery whose fallback waits for demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:291-311
  type Operator = PassesOn | Recovers | Holds

  // When a cancellation of the subscriber leaves the output boundary: `Later` waits for a delay, which the model never
  // lets pass.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:773-789
  type Strategy = AtOnce | Later

  // `CancelledByShutdown` has no cause, and `CancelledBySubscriber` has the cause of the subscriber.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-283
  type Upstream = Open | Ended | CancelledBySubscriber | CancelledByShutdown

  // `Failed` has the failure of the publisher, and `Aborted` has the reason of the shutdown.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:515-535
  type Subscriber = Running | Completed | Failed | Aborted | Cancelled

  // `received` counts elements, and `ends` counts the signals that end the subscriber.
  // fraktor-added: what a replay compares, with the constants of the stream and its open demand.
  type State = {
    origin: Origin, operator: Operator, strategy: Strategy, upstream: Upstream, subscriber: Subscriber,
    demand: int, received: int, ends: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ origin: Origin, operator: Operator, strategy: Strategy })
    | Request
    | SendNext
    | SendComplete
    | SendError
    | Cancel
    | Shutdown

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:515-525
  pure def completed(s: State): State =
    { ...s, upstream: if (s.upstream == Open) Ended else s.upstream, subscriber: Completed, ends: s.ends + 1 }

  // The fallback goes out as the last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:291-305
  pure def completedByTheFallback(s: State, upstream: Upstream): State =
    { ...s, upstream: upstream, subscriber: Completed, demand: 0, received: s.received + 1, ends: s.ends + 1 }

  // The output boundary passes the reason on unless its stream has ended or the subscriber has cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-535
  pure def aborted(s: State, upstream: Upstream): State =
    { ...s, upstream: upstream, subscriber: Aborted, ends: s.ends + 1 }

  // The fallback of the operator meets a request.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:299-305
  pure def fallbackIsAsked(s: State): bool = and { s.origin == Publisher, s.operator == Recovers, s.demand > 0 }

  // An open publisher is cancelled. A source inside the island only stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  pure def stopped(s: State): Upstream = match s.upstream {
    | Open => if (s.origin == Publisher) CancelledByShutdown else Ended
    | _ => s.upstream
  }

  // Input boundaries first, then the stages, and the output boundaries last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:895-927
  pure def afterShutdown(s: State): State =
    if (s.subscriber != Running) { ...s, upstream: stopped(s) }
    else if (fallbackIsAsked(s) and s.upstream == Open) completedByTheFallback(s, stopped(s))
    else aborted(s, stopped(s))

  // fraktor-added: starts one of the streams.
  action begin(origin: Origin, operator: Operator, strategy: Strategy): bool = all {
    state' = {
      origin: origin, operator: operator, strategy: strategy, upstream: Open, subscriber: Running,
      demand: 0, received: 0, ends: 0,
    },
    lastAction' = Begin({ origin: origin, operator: operator, strategy: strategy }),
  }

  // fraktor-added: every stream that the model knows.
  action init: bool = {
    nondet origin = Set(Publisher, Source).oneOf()
    nondet operator = Set(PassesOn, Recovers).oneOf()
    nondet strategy = Set(AtOnce, Later).oneOf()
    begin(origin, operator, strategy)
  }

  // A source sends one element for each request, and completes together with its last one. A request behind the end of
  // the stream has no effect.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:585-594
  action request: bool = all {
    state.demand + state.received < MAX_ELEMENTS or state.subscriber != Running or state.operator == Holds,
    state' =
      if (state.subscriber != Running) state
      else if (state.operator == Holds) completedByTheFallback(state, state.upstream)
      else if (state.origin == Publisher) { ...state, demand: state.demand + 1 }
      else if (state.received + 1 == MAX_ELEMENTS) completed({ ...state, received: state.received + 1 })
      else { ...state, received: state.received + 1 },
    lastAction' = Request,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:240-248
  action sendNext: bool = all {
    state.origin == Publisher, state.upstream == Open, state.subscriber == Running, state.demand > 0,
    state' = { ...state, demand: state.demand - 1, received: state.received + 1 },
    lastAction' = SendNext,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:279-283
  action sendComplete: bool = all {
    state.origin == Publisher, state.upstream == Open, state.subscriber == Running,
    state' = completed(state),
    lastAction' = SendComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-268
  action sendError: bool = all {
    state.origin == Publisher, state.upstream == Open, state.subscriber == Running,
    state' =
      if (fallbackIsAsked(state)) completedByTheFallback(state, Ended)
      else if (state.operator == Recovers) { ...state, upstream: Ended, operator: Holds }
      else { ...state, upstream: Ended, subscriber: Failed, ends: state.ends + 1 },
    lastAction' = SendError,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  action cancel: bool = all {
    state.subscriber == Running,
    state' = {
      ...state, subscriber: Cancelled,
      upstream: if (state.upstream == Open and state.strategy == AtOnce) CancelledBySubscriber else state.upstream,
    },
    lastAction' = Cancel,
  }

  // fraktor-added: names the step for the replay, whichever way it leaves the state.
  action shutDownTo(after: State): bool = all { state' = after, lastAction' = Shutdown }

  // A second shutdown has no effect.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-929
  action shutdown: bool = shutDownTo(afterShutdown(state))

  // fraktor-added: next-state relation of the model.
  action step: bool = any { request, sendNext, sendComplete, sendError, cancel, shutdown }

  // fraktor-added: negative control, the output boundary gets no reason when no failure ran through the stages (#4219).
  action mutantForgetsTheSubscriber: bool = all {
    state.subscriber == Running, state.origin == Source,
    shutDownTo({ ...state, upstream: Ended }),
  }

  // fraktor-added: negative control, the input boundary fails its outlet but does not cancel the publisher (#4219).
  action mutantForgetsThePublisher: bool = all {
    state.subscriber == Running, state.origin == Publisher, state.upstream == Open,
    shutDownTo({ ...afterShutdown(state), upstream: Ended }),
  }

  // fraktor-added: negative control, the output boundary fails although the failure has come through the stages.
  action mutantFailsTwice: bool = all {
    state.subscriber == Running,
    shutDownTo(aborted(afterShutdown(state), stopped(state))),
  }

  // fraktor-added: negative control, the output boundary fails behind the end of its stream.
  action mutantFailsBehindTheEnd: bool = all {
    state.subscriber != Running,
    shutDownTo(aborted(state, state.upstream)),
  }

  // fraktor-added: negative control, the output boundary fails a subscriber whose cancellation waits for its delay.
  action mutantFailsACancelledSubscriber: bool = all {
    state.subscriber == Cancelled, state.strategy == Later,
    shutDownTo({ ...afterShutdown(state), ends: state.ends + 1 }),
  }

  // fraktor-added: negative control, the source inside the island is treated as an input boundary.
  action mutantCancelsTheSource: bool = all {
    state.subscriber == Running, state.origin == Source,
    shutDownTo(aborted(state, CancelledByShutdown)),
  }

  // fraktor-added: negative control, the output boundary fails before the stages have handled the failure.
  action mutantSkipsTheStages: bool = all {
    state.subscriber == Running, fallbackIsAsked(state),
    shutDownTo(aborted(state, stopped(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:913-920
  val theShutdownEndsTheSubscriber: bool = lastAction == Shutdown implies state.subscriber != Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-535
  val theSubscriberEndsOnce: bool =
    state.ends == (if (state.subscriber == Running or state.subscriber == Cancelled) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  val theShutdownCancelsAPublisher: bool =
    and { state.subscriber == Aborted, state.origin == Publisher, state.operator != Holds }
      implies state.upstream == CancelledByShutdown

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:895-903
  val theShutdownCancelsNoSource: bool = state.upstream == CancelledByShutdown implies state.origin == Publisher

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:891-905
  val theStagesGoFirst: bool = state.subscriber == Aborted implies not(fallbackIsAsked(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:913-927
  val noBoundaryStaysOpen: bool = and {
    lastAction == Shutdown implies state.upstream != Open,
    state.upstream == Open implies
      or { state.subscriber == Running, state.subscriber == Cancelled and state.strategy == Later },
  }

  // fraktor-added: what every state keeps, so that the invariant is inductive.
  val stateIsSound: bool = and {
    state.demand >= 0, state.received >= 0, state.demand + state.received <= MAX_ELEMENTS + 1,
    state.subscriber == Running implies state.demand + state.received <= MAX_ELEMENTS,
    state.operator == Holds implies and { state.origin == Publisher, state.upstream == Ended },
    (state.subscriber == Running and state.upstream != Open) implies state.operator == Holds,
    (state.subscriber == Running and state.operator == Holds) implies state.demand == 0,
    state.origin == Source implies state.demand == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-929
  val invariant: bool = and {
    theShutdownEndsTheSubscriber,
    theSubscriberEndsOnce,
    theShutdownCancelsAPublisher,
    theShutdownCancelsNoSource,
    theStagesGoFirst,
    noBoundaryStaysOpen,
    stateIsSound,
  }

  // The stream of the Pekko spec, whose source has more elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:370-413
  run theShutdownFailsARunningSourceTest = begin(Source, PassesOn, AtOnce)
    .then(request).then(shutdown)
    .expect(state.subscriber == Aborted and state.received == 1 and state.upstream == Ended and invariant)

  // A source has no input boundary, so the recovery sees no failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:895-920
  run theRecoveryBehindASourceSeesNothingTest = begin(Source, Recovers, AtOnce)
    .then(request).then(shutdown).expect(state.subscriber == Aborted and state.received == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:913-920
  run theShutdownFailsAnIdleSourceTest = begin(Source, PassesOn, AtOnce)
    .then(shutdown).expect(state.subscriber == Aborted and state.received == 0 and invariant)
    .then(shutdown).expect(state.ends == 1 and invariant)
    .then(request).expect(state.received == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-535
  run theShutdownPassesACompletedSourceTest = begin(Source, PassesOn, AtOnce)
    .then(2.reps(_ => request)).expect(state.subscriber == Completed and invariant)
    .then(shutdown).expect(state.subscriber == Completed and state.ends == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:596-603
  run theShutdownPassesACancelledSourceTest = begin(Source, PassesOn, AtOnce)
    .then(request).then(cancel).then(shutdown)
    .expect(state.subscriber == Cancelled and state.upstream == CancelledBySubscriber and invariant)

  // The subscriber has cancelled, although its boundary is still open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:527-529
  run theShutdownPassesADelayedCancellationTest = begin(Source, PassesOn, Later)
    .then(request).then(cancel).expect(state.subscriber == Cancelled and state.upstream == Open and invariant)
    .then(shutdown).expect(state.subscriber == Cancelled and state.ends == 0 and state.upstream == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  run theShutdownCancelsThePublisherInsteadTest = begin(Publisher, PassesOn, Later)
    .then(request).then(cancel).then(shutdown)
    .expect(state.subscriber == Cancelled and state.upstream == CancelledByShutdown and state.ends == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  run theShutdownCancelsThePublisherTest = begin(Publisher, PassesOn, AtOnce)
    .then(2.reps(_ => request)).then(sendNext).then(shutdown)
    .expect(state.subscriber == Aborted and state.upstream == CancelledByShutdown and invariant)
    .then(shutdown).expect(state.ends == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:299-305
  run theFallbackTakesThePlaceOfTheReasonTest = begin(Publisher, Recovers, AtOnce)
    .then(request).then(shutdown)
    .expect(state.subscriber == Completed and state.received == 1 and state.upstream == CancelledByShutdown)
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:306-308
  run theFallbackWaitsInVainTest = begin(Publisher, Recovers, AtOnce)
    .then(shutdown).expect(state.subscriber == Aborted and state.received == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:913-920
  run theShutdownEndsAHeldFallbackTest = begin(Publisher, Recovers, AtOnce)
    .then(sendError).expect(state.subscriber == Running and state.operator == Holds and invariant)
    .then(shutdown).expect(state.subscriber == Aborted and state.upstream == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:291-296
  run theFallbackComesWithTheRequestTest = begin(Publisher, Recovers, AtOnce)
    .then(sendError).then(request).expect(state.subscriber == Completed and state.received == 1 and invariant)
    .then(shutdown).expect(state.ends == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-283
  run theShutdownPassesAnEndedPublisherTest = begin(Publisher, PassesOn, AtOnce)
    .then(sendComplete).then(shutdown).expect(state.subscriber == Completed and state.upstream == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:263-277
  run theShutdownPassesAFailedPublisherTest = begin(Publisher, PassesOn, AtOnce)
    .then(request).then(sendError).then(shutdown)
    .expect(state.subscriber == Failed and state.upstream == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-238
  run theShutdownPassesACancelledPublisherTest = begin(Publisher, PassesOn, AtOnce)
    .then(cancel).then(shutdown)
    .expect(state.subscriber == Cancelled and state.upstream == CancelledBySubscriber and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgetsTheSubscriberTest = begin(Source, PassesOn, AtOnce)
    .then(request).then(mutantForgetsTheSubscriber).expect(not(theShutdownEndsTheSubscriber))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgetsThePublisherTest = begin(Publisher, PassesOn, AtOnce)
    .then(request).then(mutantForgetsThePublisher).expect(not(theShutdownCancelsAPublisher))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFailsTwiceTest = begin(Publisher, PassesOn, AtOnce)
    .then(request).then(mutantFailsTwice).expect(not(theSubscriberEndsOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFailsBehindTheEndTest = begin(Source, PassesOn, AtOnce)
    .then(2.reps(_ => request)).then(mutantFailsBehindTheEnd).expect(not(theSubscriberEndsOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFailsACancelledSubscriberTest = begin(Source, PassesOn, Later)
    .then(request).then(cancel).then(mutantFailsACancelledSubscriber).expect(not(theSubscriberEndsOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCancelsTheSourceTest = begin(Source, PassesOn, AtOnce)
    .then(request).then(mutantCancelsTheSource).expect(not(theShutdownCancelsNoSource))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSkipsTheStagesTest = begin(Publisher, Recovers, AtOnce)
    .then(request).then(mutantSkipsTheStages).expect(not(theStagesGoFirst))
}
