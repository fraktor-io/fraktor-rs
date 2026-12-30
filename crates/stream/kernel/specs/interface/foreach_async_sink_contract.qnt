// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the holder of the materialized value, the upstream and the user's function see of
// `Sink.foreachAsync(parallelism)(f)`: how many futures of `f` run together, when the upstream is asked for
// the next element, and how the value ends.
//
// `Sink.ignore` always asks `mapAsyncUnordered` for the next result, so a result never waits. An element
// holds its place only while its future runs. What an abrupt stop of the materializer does to the value is
// the matter of `Sink.ignore` and is not part of this model.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-353, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1503-1607, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:442-476, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:35-267
// Differences: none.
module foreach_async_sink_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1505
  pure val TOO_LITTLE_PARALLELISM = "requirement failed: parallelism must be at least 1"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1568
  type Strategy = Stop | Resume | Restart

  // What `f` gives for an element: a future that runs, one that has succeeded, one that has failed, or an
  // exception instead of a future.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1578-1589
  type Answer = Runs | Succeeds | Fails | Throws

  // `Unused` is the upstream of a sink that could not be made.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1555-1573
  type Upstream = Unused | Running | Completed | Broken | Cancelled

  // A failure of `f` or of its future comes with the element that it belongs to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:346-353
  type Value =
    | Pending
    | Done
    | FailedWithTheUpstream
    | FailedWithTheFunction(int)
    | Refused(str)

  // fraktor-added: what a replay compares, apart from `open`: the sink, the elements that `f` was called
  // with, how often the decider was asked, whether the upstream has been asked for an element, the side of
  // the upstream, and the materialized value. `open` names the elements whose future has not ended.
  type State = {
    strategy: Strategy, parallelism: int, called: List[int], open: Set[int], decided: int, asked: bool,
    upstream: Upstream, value: Value,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ strategy: Strategy, parallelism: int })
    | Give({ element: int, answer: Answer })
    | FutureSucceeds({ element: int })
    | FutureFails({ element: int })
    | UpstreamCompletes
    | UpstreamBreaks
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // `Sink.ignore` asks when it starts, and that reaches the upstream (GraphStages.scala:453).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1505
  pure def begun(strategy: Strategy, parallelism: int): State = {
    val fresh = {
      strategy: strategy, parallelism: parallelism, called: List(), open: Set(), decided: 0, asked: true,
      upstream: Running, value: Pending,
    }
    if (parallelism < 1) { ...fresh, asked: false, upstream: Unused, value: Refused(TOO_LITTLE_PARALLELISM) }
    else fresh
  }

  // The stage after an element has left it, or has taken a place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1555-1590
  pure def goesOn(s: State): State =
    if (s.upstream == Completed) { ...s, asked: false, value: if (s.open == Set()) Done else Pending }
    else { ...s, asked: s.open.size() < s.parallelism }

  // For an exception of `f`: Ops.scala:1586-1588.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1567-1573
  pure def failed(s: State, element: int): State = {
    val judged = { ...s, decided: s.decided + 1 }
    if (s.strategy == Stop) {
      ...judged, asked: false, upstream: if (s.upstream == Running) Cancelled else s.upstream,
      value: FailedWithTheFunction(element),
    } else goesOn(judged)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1577-1591
  pure def gave(s: State, element: int, answer: Answer): State = {
    val called = { ...s, called: s.called.append(element) }
    match answer {
      | Runs => goesOn({ ...called, open: s.open.union(Set(element)) })
      | Succeeds => goesOn(called)
      | Fails => failed(called, element)
      | Throws => failed(called, element)
    }
  }

  // A stage that has ended does not hear the futures that still run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1575
  pure def ended(s: State, element: int, succeeds: bool): State = {
    val freed = { ...s, open: s.open.exclude(Set(element)) }
    if (s.value != Pending) freed
    else if (succeeds) goesOn(freed)
    else failed(freed, element)
  }

  // The stage keeps the default `onUpstreamFailure`, which fails it at once. `Sink.ignore` passes the error on
  // to the value (GraphStages.scala:461-464).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  pure def broken(s: State): State = { ...s, asked: false, upstream: Broken, value: FailedWithTheUpstream }

  // fraktor-added: the upstream can still act.
  pure def isRunning(s: State): bool = s.upstream == Running and s.value == Pending

  // fraktor-added: the value holds the failure of the function.
  pure def failedWithTheFunction(s: State): bool = match s.value {
    | FailedWithTheFunction(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-353
  action begin(strategy: Strategy, parallelism: int): bool = all {
    state' = begun(strategy, parallelism),
    lastAction' = Begin({ strategy: strategy, parallelism: parallelism }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-353
  action init: bool = {
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    nondet parallelism = Set(0, 1, 2).oneOf()
    begin(strategy, parallelism)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1577-1591
  action give(element: int, answer: Answer): bool = all {
    isRunning(state), state.asked, element == state.called.length() + 1, element <= MAX_ELEMENTS,
    state' = gave(state, element, answer), lastAction' = Give({ element: element, answer: answer }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1558-1563
  action futureSucceeds(element: int): bool = all {
    state.open.contains(element),
    state' = ended(state, element, true), lastAction' = FutureSucceeds({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1567-1573
  action futureFails(element: int): bool = all {
    state.open.contains(element),
    state' = ended(state, element, false), lastAction' = FutureFails({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1593-1595
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = goesOn({ ...state, upstream: Completed }), lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action upstreamBreaks: bool = all {
    isRunning(state),
    state' = broken(state), lastAction' = UpstreamBreaks,
  }

  // fraktor-added: terminal stutter once the value is there, so that Apalache reports no deadlock.
  action idle: bool = all {
    state.value != Pending,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2, 3).oneOf()
    nondet answer = Set(Runs, Succeeds, Fails, Throws).oneOf()
    any {
      give(element, answer), futureSucceeds(element), futureFails(element), upstreamCompletes, upstreamBreaks, idle,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:180-205
  val noMoreFuturesThanTheParallelism: bool = state.open.size() <= state.parallelism

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1590
  val aFreePlaceIsFilled: bool =
    (isRunning(state) and state.open.size() < state.parallelism) implies state.asked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:171-177
  val doneAfterTheLastFuture: bool = state.value == Done implies (state.upstream == Completed and state.open == Set())

  // Also when the last future has failed and the strategy goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1564-1572
  val theLastFutureEndsTheStream: bool =
    (state.upstream == Completed and state.open == Set()) implies state.value != Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:207-230
  val onlyStopFailsTheStream: bool = failedWithTheFunction(state) implies state.strategy == Stop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:232-264
  val stopFailsTheStream: bool = (state.strategy == Stop and state.decided > 0) implies failedWithTheFunction(state)

  // What still runs when the stream has failed is not asked about.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1568
  val theStreamFailsOnce: bool = state.strategy == Stop implies state.decided <= 1

  // Also while futures run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  val theErrorOfTheUpstreamPasses: bool = state.upstream == Broken iff state.value == FailedWithTheUpstream

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:232-264
  val noUpstreamRunsBehindTheEnd: bool = state.value != Pending implies state.upstream != Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1505
  val noSinkWithoutParallelism: bool = state.parallelism < 1 iff state.value == Refused(TOO_LITTLE_PARALLELISM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-353
  val invariant: bool = and {
    noMoreFuturesThanTheParallelism,
    aFreePlaceIsFilled,
    doneAfterTheLastFuture,
    theLastFutureEndsTheStream,
    onlyStopFailsTheStream,
    stopFailsTheStream,
    theStreamFailsOnce,
    theErrorOfTheUpstreamPasses,
    noUpstreamRunsBehindTheEnd,
    noSinkWithoutParallelism,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:38-42
  run emptySourceTest = begin(Stop, 2).expect(state.asked and invariant)
    .then(upstreamCompletes).expect(state.value == Done and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:44-72
  run elementsRunTogetherTest = begin(Stop, 2)
    .then(give(1, Runs)).expect(state.asked and invariant)
    .then(give(2, Runs)).expect(state.open == Set(1, 2) and invariant)
    .then(futureSucceeds(1)).then(futureSucceeds(2)).then(upstreamCompletes)
    .expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:74-150
  run aSlowFunctionHoldsTheUpstreamTest = begin(Stop, 1)
    .then(give(1, Runs)).expect(not(state.asked) and invariant)
    .then(futureSucceeds(1)).expect(state.asked and invariant)
    .then(give(2, Runs)).expect(state.called == List(1, 2) and not(state.asked) and invariant)
    .then(futureSucceeds(2)).then(upstreamCompletes).expect(state.value == Done and invariant)

  // The upstream has completed before, so the last future ends the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:153-178
  run futuresEndInAnyOrderTest = begin(Stop, 2)
    .then(give(1, Runs)).then(give(2, Runs)).then(upstreamCompletes).expect(state.value == Pending and invariant)
    .then(futureSucceeds(2)).expect(state.value == Pending and not(state.asked) and invariant)
    .then(futureSucceeds(1)).expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:180-205
  run noMoreFuturesTogetherTest = begin(Stop, 2)
    .then(give(1, Runs)).then(give(2, Runs)).expect(not(state.asked) and invariant)
    .then(futureSucceeds(1)).then(give(3, Runs)).expect(state.called == List(1, 2, 3) and not(state.asked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1581-1583
  run aFutureThatHasSucceededHoldsNoPlaceTest = begin(Stop, 1)
    .then(give(1, Succeeds)).then(give(2, Succeeds)).expect(state.asked and invariant)
    .then(upstreamCompletes).expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:207-230
  run resumeSkipsTheFailedElementTest = begin(Resume, 2)
    .then(give(1, Runs)).then(give(2, Runs))
    .then(futureFails(2)).expect(state.decided == 1 and state.asked and invariant)
    .then(give(3, Fails)).expect(state.decided == 2 and state.asked and invariant)
    .then(futureSucceeds(1)).then(upstreamCompletes).expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1585-1590
  run restartSkipsTheElementThatThrowsTest = begin(Restart, 1)
    .then(give(1, Throws)).expect(state.decided == 1 and state.asked and invariant)
    .then(give(2, Succeeds)).then(upstreamCompletes).expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1567-1572
  run theLastFutureFailsUnderRestartTest = begin(Restart, 1)
    .then(give(1, Runs)).then(upstreamCompletes)
    .then(futureFails(1)).expect(state.value == Done and state.decided == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala:232-264
  run stopFailsTheStreamTest = begin(Stop, 2)
    .then(give(1, Succeeds)).then(give(2, Runs)).then(give(3, Runs))
    .then(futureFails(3)).expect(state.value == FailedWithTheFunction(3) and state.upstream == Cancelled and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1585-1589
  run stopFailsTheStreamThatThrowsTest = begin(Stop, 1)
    .then(give(1, Throws)).expect(state.value == FailedWithTheFunction(1) and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1567-1569
  run stopAfterTheUpstreamHasCompletedTest = begin(Stop, 1)
    .then(give(1, Runs)).then(upstreamCompletes)
    .then(futureFails(1)).expect(state.value == FailedWithTheFunction(1) and state.upstream == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1568
  run aLateFailureChangesNothingTest = begin(Stop, 2)
    .then(give(1, Runs)).then(give(2, Runs)).then(futureFails(1))
    .then(futureFails(2)).expect(state.value == FailedWithTheFunction(1) and state.decided == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run aBrokenUpstreamDoesNotWaitTest = begin(Resume, 2)
    .then(give(1, Runs)).then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)
    .then(futureSucceeds(1)).expect(state.value == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1505
  run noParallelismTest = begin(Stop, 0)
    .expect(state.value == Refused(TOO_LITTLE_PARALLELISM) and invariant)
}
