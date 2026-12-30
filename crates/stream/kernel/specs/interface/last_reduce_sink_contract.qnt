// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the holder of the materialized value and the upstream see of `Sink.head`, `Sink.last`, `Sink.lastOption`
// and `Sink.reduce`, above all how each of them answers a stream that ends without a value: `head`, `last` and
// `reduce` fail with a `NoSuchElementException`, each with its own message, and `lastOption` gives `None`.
//
// The upstream runs in the island of the sink. A materializer that stops therefore reaches the sink only as
// `postStop`. `TakeLastStage` has none, so the value of `last` and of `lastOption` then stays open for good.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:195-200, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:219-237, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:552-553, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:141-181, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:189-222, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2288-2346
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:29-77, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:28-79, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:26-99
// Differences: none.
module last_reduce_sink_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // The element that the reducing function does not take.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:69
  pure val POISON = 50

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:200
  pure val HEAD_OF_EMPTY_STREAM = "head of empty stream"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:221
  pure val LAST_OF_EMPTY_STREAM = "last of empty stream"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2312
  pure val REDUCE_OVER_EMPTY_STREAM = "reduce over empty stream"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:195-237
  type Operator = Head | Last | LastOption | Reduce

  // Only `reduce` runs the code of a user, so the strategy says nothing about the others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2323-2330
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:156-180
  type Upstream = Asked | Completed | Broken | Cancelled

  // The failures are a `NoSuchElementException` with its message, the error of the upstream, the error of the
  // reducing function, and an `AbruptStageTerminationException`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:219-237
  type Value =
    | Pending
    | Gave(int)
    | GaveNone
    | NoSuchElement(str)
    | FailedWithTheUpstream
    | FailedWithTheFunction
    | Abrupt

  // What the sink keeps of the elements so far.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2295-2314
  type Kept = Nothing | Something(int)

  // fraktor-added: what a replay compares: the sink, the elements that the upstream gave, the side of the
  // upstream, whether the materializer has stopped, and the materialized value.
  type State = {
    operator: Operator, strategy: Strategy, given: List[int], upstream: Upstream, stopped: bool, value: Value,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ operator: Operator, strategy: Strategy })
    | Give({ element: int })
    | UpstreamCompletes
    | UpstreamBreaks
    | MaterializerStops
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:156
  pure def begun(operator: Operator, strategy: Strategy): State =
    { operator: operator, strategy: strategy, given: List(), upstream: Asked, stopped: false, value: Pending }

  // The first element after a start or a restart does not go through the function.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2301-2334
  pure def reduced(strategy: Strategy, kept: Kept, element: int): Kept = match kept {
    | Nothing => Something(element)
    | Something(sum) =>
      if (element != POISON) Something(sum + element)
      else if (strategy == Restart) Nothing
      else kept
  }

  // `head` keeps nothing: its first element ends the stream. For `reduce`: Ops.scala:2301-2334.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:158-165
  pure def keptOf(s: State): Kept =
    s.given.foldl(Nothing, (kept, element) =>
      if (s.operator == Reduce) reduced(s.strategy, kept, element) else Something(element))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2317-2324
  pure def stopsTheStream(s: State, element: int): bool =
    s.operator == Reduce and s.strategy == Stop and element == POISON and keptOf(s) != Nothing

  // For `head`: Sinks.scala:200-203.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:158-165
  pure def gave(s: State, element: int): State = {
    val taken = { ...s, given: s.given.append(element) }
    if (s.operator == Head) { ...taken, upstream: Cancelled, value: Gave(element) }
    else if (stopsTheStream(s, element)) { ...taken, upstream: Cancelled, value: FailedWithTheFunction }
    else taken
  }

  // For `reduce`: Ops.scala:2311-2312, whose failure `HeadOptionStage` hands on (Sinks.scala:211-214).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:195-237
  pure def answerWithoutAValue(operator: Operator): Value = match operator {
    | Head => NoSuchElement(HEAD_OF_EMPTY_STREAM)
    | Last => NoSuchElement(LAST_OF_EMPTY_STREAM)
    | LastOption => GaveNone
    | Reduce => NoSuchElement(REDUCE_OVER_EMPTY_STREAM)
  }

  // For `reduce`: Ops.scala:2338-2341.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:167-172
  pure def completed(s: State): State = {
    val answer = match keptOf(s) {
      | Something(result) => Gave(result)
      | Nothing => answerWithoutAValue(s.operator)
    }
    { ...s, upstream: Completed, value: answer }
  }

  // `reduce` ends in the stage of `head`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  pure def hearsTheStop(operator: Operator): bool = operator.in(Set(Head, Reduce))

  // `HeadOptionStage` fails its value in `postStop` (Sinks.scala:216-218), `TakeLastStage` does not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-905
  pure def stopped(s: State): State =
    { ...s, stopped: true, value: if (hearsTheStop(s.operator)) Abrupt else Pending }

  // fraktor-added: the upstream can still act.
  pure def isRunning(s: State): bool = s.upstream == Asked and not(s.stopped)

  // fraktor-added: the stream ended normally and no element was left out.
  pure def endedWithoutPoison(s: State): bool =
    s.upstream == Completed and s.given.length() > 0 and s.given.select(e => e == POISON).length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:156
  action begin(operator: Operator, strategy: Strategy): bool = all {
    state' = begun(operator, strategy), lastAction' = Begin({ operator: operator, strategy: strategy }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2298-2299
  action init: bool = {
    nondet operator = Set(Head, Last, LastOption, Reduce).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    begin(operator, if (operator == Reduce) strategy else Stop)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:158-165
  action give(element: int): bool = all {
    isRunning(state), state.given.length() < MAX_ELEMENTS,
    state' = gave(state, element), lastAction' = Give({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:167-172
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = completed(state), lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177
  action upstreamBreaks: bool = all {
    isRunning(state),
    state' = { ...state, upstream: Broken, value: FailedWithTheUpstream }, lastAction' = UpstreamBreaks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-905
  action materializerStops: bool = all {
    isRunning(state),
    state' = stopped(state), lastAction' = MaterializerStops,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    not(isRunning(state)),
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2, POISON).oneOf()
    any { give(element), upstreamCompletes, upstreamBreaks, materializerStops, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:42-64
  val headGivesTheFirstElementAndCancels: bool = (state.operator == Head and state.given.length() > 0) implies
    state.value == Gave(state.given[0]) and state.given.length() == 1 and state.upstream == Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:73-77
  val headOfAnEmptyStreamNamesItself: bool =
    (state.operator == Head and state.upstream == Completed) implies
      state.value == NoSuchElement(HEAD_OF_EMPTY_STREAM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:30-38
  val lastGivesTheLastElement: bool =
    (state.operator != Reduce and state.upstream == Completed and state.given.length() > 0) implies
      state.value == Gave(state.given[state.given.length() - 1])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:43-45
  val reduceGivesTheSum: bool = (state.operator == Reduce and endedWithoutPoison(state)) implies
    state.value == Gave(state.given.foldl(0, (sum, element) => sum + element))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:47-51
  val lastOfAnEmptyStreamNamesItself: bool =
    (state.operator == Last and state.upstream == Completed and state.given.length() == 0) implies
      state.value == NoSuchElement(LAST_OF_EMPTY_STREAM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:67-76
  val lastOptionNeverMissesAnElement: bool = state.operator == LastOption implies match state.value {
    | NoSuchElement(_) => false
    | _ => state.upstream == Completed implies state.value != Pending
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:83-99
  val reduceOfAnEmptyStreamNamesItself: bool =
    (state.operator == Reduce and state.upstream == Completed and state.given.length() == 0) implies
      state.value == NoSuchElement(REDUCE_OVER_EMPTY_STREAM)

  // A restart forgets everything, also when no element follows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2325-2327
  val aRestartEmptiesTheReduction: bool = and {
    state.strategy == Restart, state.upstream == Completed, state.given.length() == 2, state.given[1] == POISON,
  } implies state.value == NoSuchElement(REDUCE_OVER_EMPTY_STREAM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:40-45
  val theFirstErrorIsKept: bool = state.upstream == Broken implies state.value == FailedWithTheUpstream

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:61-65
  val onlyHeadAndTheFunctionCancel: bool = (state.upstream == Cancelled) iff or {
    state.operator == Head and state.given.length() > 0,
    state.value == FailedWithTheFunction,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:156-181
  val theValueIsOpenWhileTheStreamRuns: bool = isRunning(state) implies state.value == Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  val onlyHeadAndReduceHearTheStop: bool = state.stopped implies
    state.value == (if (state.operator == Head or state.operator == Reduce) Abrupt else Pending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:195-237
  val invariant: bool = and {
    headGivesTheFirstElementAndCancels,
    headOfAnEmptyStreamNamesItself,
    lastGivesTheLastElement,
    reduceGivesTheSum,
    lastOfAnEmptyStreamNamesItself,
    lastOptionNeverMissesAnElement,
    reduceOfAnEmptyStreamNamesItself,
    aRestartEmptiesTheReduction,
    theFirstErrorIsKept,
    onlyHeadAndTheFunctionCancel,
    theValueIsOpenWhileTheStreamRuns,
    onlyHeadAndReduceHearTheStop,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:42-50
  run headTest = begin(Head, Stop)
    .then(give(1)).expect(state.value == Gave(1) and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:66-71
  run headOfABrokenStreamTest = begin(Head, Stop)
    .then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:73-77
  run headOfAnEmptyStreamTest = begin(Head, Stop)
    .then(upstreamCompletes).expect(state.value == NoSuchElement(HEAD_OF_EMPTY_STREAM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:30-38
  run lastTest = begin(Last, Stop)
    .then(give(1)).expect(state.value == Pending and state.upstream == Asked and invariant)
    .then(give(2)).then(upstreamCompletes).expect(state.value == Gave(2) and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:40-45
  run lastOfABrokenStreamTest = begin(Last, Stop)
    .then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)

  // The stage keeps its element to itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:174-177
  run lastOfAStreamThatBreaksLateTest = begin(Last, Stop)
    .then(give(1)).then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:47-51
  run lastOfAnEmptyStreamTest = begin(Last, Stop)
    .then(upstreamCompletes).expect(state.value == NoSuchElement(LAST_OF_EMPTY_STREAM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:56-58
  run lastOptionTest = begin(LastOption, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes).expect(state.value == Gave(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:60-65
  run lastOptionOfABrokenStreamTest = begin(LastOption, Stop)
    .then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala:67-76
  run lastOptionOfAnEmptyStreamTest = begin(LastOption, Stop)
    .then(upstreamCompletes).expect(state.value == GaveNone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:43-45
  run reduceTest = begin(Reduce, Stop)
    .then(give(1)).then(give(2)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Gave(5) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:55-59
  run reduceOfABrokenStreamTest = begin(Reduce, Stop)
    .then(give(1)).then(upstreamBreaks).expect(state.value == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:61-65
  run reduceStopsTest = begin(Reduce, Stop)
    .then(give(1)).then(give(POISON))
    .expect(state.value == FailedWithTheFunction and state.upstream == Cancelled and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:67-73
  run reduceResumesTest = begin(Reduce, Resume)
    .then(give(1)).then(give(POISON)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Gave(3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:75-81
  run reduceRestartsTest = begin(Reduce, Restart)
    .then(give(1)).then(give(POISON)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Gave(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2325-2327
  run reduceRestartsWithNothingBehindTest = begin(Reduce, Restart)
    .then(give(1)).then(give(POISON)).then(upstreamCompletes)
    .expect(state.value == NoSuchElement(REDUCE_OVER_EMPTY_STREAM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2305-2309
  run reduceTakesTheFirstElementAsItIsTest = begin(Reduce, Stop)
    .then(give(POISON)).then(give(1)).then(upstreamCompletes)
    .expect(state.value == Gave(51) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala:83-99
  run reduceOfAnEmptyStreamTest = begin(Reduce, Stop)
    .then(upstreamCompletes).expect(state.value == NoSuchElement(REDUCE_OVER_EMPTY_STREAM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-905
  run stopLeavesLastOpenTest = begin(Last, Stop)
    .then(give(1)).then(materializerStops).expect(state.value == Pending and invariant).then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-905
  run stopLeavesLastOptionOpenTest = begin(LastOption, Stop)
    .then(materializerStops).expect(state.value == Pending and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  run stopFailsHeadTest = begin(Head, Stop)
    .then(materializerStops).expect(state.value == Abrupt and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:216-218
  run stopFailsReduceTest = begin(Reduce, Stop)
    .then(give(1)).then(materializerStops).expect(state.value == Abrupt and invariant)
}
