// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Observable contract of the `Sink` combinators and stages added for `SinkSpec`:
// `Sink.count`, `Sink.cancelled`, `Sink.ignore`, `Sink.never`, `Sink.foreach`, `Sink.contramap`,
// `Sink.forall`, `Sink.none`, `Sink.exists`, `Sink.combine` (empty, single type-preserving bypass,
// single routed), `Sink.combineMat`, `Sink.combine` (many), and `Sink.preMaterialize`.
// The combinators take a fan-out strategy that keeps the element type, or one that changes it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-553, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CountSink.scala:30-66, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:129-135, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:442-510, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-88, stream/src/main/scala/org/apache/pekko/stream/TypePreservingFanOut.scala:44, stream/src/main/scala/org/apache/pekko/stream/UniformFanOutShape.scala:18-42, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:887-920
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:113-563, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:30-64
// Differences: none.
module sink_combinators_contract {
  // fraktor-added: bound of elements emitted in one run of the model.
  pure val MAX_ELEMENTS = 3

  // Element that throws inside `forall` / `none` / `exists` predicates and inside the function of `foreach`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:416-420
  pure val POISON = 2

  // Element that short-circuits `forall` (false), `none` (false), and `exists` (true).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:396-483
  pure val TRIGGER = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-553
  type Operator =
    | Count
    | CancelledSink
    | Ignore
    | Never
    | Foreach
    | Contramap
    | Forall
    | NoneOf
    | Exists
    | CombineEmpty
    | CombineSingleBypass
    | CombineSingleRouted
    | CombineSingleTransformed
    | CombineMat
    | CombineMatTransformed
    | CombineMany
    | CombineManyTransformed
    | PreMaterialized

  // Supervision strategy for the sinks with a function of the user (`foreach`, `forall`, `none`, `exists`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:414-509
  type Strategy = Stop | Restart

  // Upstream demand and terminal state observed by the sender stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:442-510
  type Upstream = Asked | Waiting | Completed | Failed | Cancelled | Aborted

  // The stage that an abrupt termination names: the logic whose `postStop` fails the materialized value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/ActorMaterializer.scala:172-175
  type AbortedStage = IgnoreSinkStage | OtherStage

  // Materialized outcome observed by the caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:279-539
  type Value =
    | Pending
    | Done
    | BoolVal(bool)
    | Num(int)
    | FailedByUpstream
    | FailedByFunction
    | Abrupt(AbortedStage)

  // fraktor-added: single state record for the sink, its upstream sender, and the caller.
  // `routed` counts the calls of the function that the user gave to the fan-out strategy, and `branches`
  // is the materialized outcome of each combined sink, in the order of the sinks.
  type State = {
    operator: Operator,
    strategy: Strategy,
    given: List[int],
    upstream: Upstream,
    value: Value,
    routed: int,
    branches: List[Value],
  }

  // fraktor-added: action recorded for each replay step.
  type Action =
    | Begin({ operator: Operator, strategy: Strategy })
    | Give({ element: int })
    | UpstreamCompletes
    | UpstreamFails
    | MaterializerShutsDown
    | Idle

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: records the last action taken for MBT replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:486-539
  pure def isPredicateOp(op: Operator): bool =
    op == Forall or op == NoneOf or op == Exists

  // The sinks that run a function of the user under the inherited supervision strategy. `foreach` does so
  // because it is a `map` in front of `Sink.ignore`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344
  pure def isSupervisedOp(op: Operator): bool =
    isPredicateOp(op) or op == Foreach

  // Strategies over `UniformFanOutShape[T, U]` whose branches take another element type than the sink.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:358-416
  pure def transformsElements(op: Operator): bool =
    op == CombineSingleTransformed or
      op == CombineMatTransformed or op == CombineManyTransformed

  // fraktor-added: what the type-transforming strategies of the model make of an element.
  pure def transformed(element: int): int = element * 10

  // How many sinks the operator combines.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:358-416
  pure def branchCount(op: Operator): int = match op {
    | CombineSingleBypass => 1
    | CombineSingleRouted => 1
    | CombineSingleTransformed => 1
    | CombineMat => 2
    | CombineMatTransformed => 2
    | CombineMany => 3
    | CombineManyTransformed => 3
    | _ => 0
  }

  // fraktor-added: every branch of `op` with the same outcome.
  // Apalache takes no list whose length depends on the state, so each length is written out.
  pure def allBranches(op: Operator, outcome: Value): List[Value] =
    if (branchCount(op) == 0) List()
    else if (branchCount(op) == 1) List(outcome)
    else if (branchCount(op) == 2) List(outcome, outcome)
    else List(outcome, outcome, outcome)

  // The sinks that end in `Sink.ignore`: `foreach` maps into it. The branches of `CombineMany` and of the
  // type-transforming combinations are `foreach` sinks in this model.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:329-344
  pure def endsInIgnoreSink(op: Operator): bool =
    op == Ignore or
      op == Foreach or
      op == CombineMany or transformsElements(op)

  // `Sink.ignore` fails its value with itself as the terminated stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  pure def abruptValue(op: Operator): Value =
    if (endsInIgnoreSink(op)) Abrupt(IgnoreSinkStage) else Abrupt(OtherStage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:185-399
  pure def cancelsImmediately(op: Operator): bool =
    op == CancelledSink or op == CombineEmpty

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:185-539
  pure def initialState(op: Operator, strategy: Strategy): State = {
    val upstream =
      if (cancelsImmediately(op)) Cancelled
      else if (op == Never) Waiting
      else Asked
    val value =
      if (op == CancelledSink) Done
      else if (op == CombineEmpty) Num(0)
      else Pending
    {
      operator: op, strategy: strategy, given: List(), upstream: upstream, value: value, routed: 0,
      branches: allBranches(op, Pending),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48
  pure def sumIncremented(xs: List[int]): int =
    xs.foldl(0, (acc, x) => acc + x + 1)

  // fraktor-added: sum of what a type-transforming strategy hands on.
  pure def sumTransformed(xs: List[int]): int =
    xs.foldl(0, (acc, x) => acc + transformed(x))

  // `foreach` finishes its function on every element for which the function does not throw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  pure def handledCount(xs: List[int]): int =
    xs.select(x => x != POISON).length()

  // Each branch sink counts the elements that it gets, or sums up the transformed ones.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:358-416
  pure def branchValue(op: Operator, xs: List[int]): Value =
    if (transformsElements(op)) Num(sumTransformed(xs)) else Num(xs.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:279-539
  pure def completedValue(op: Operator, xs: List[int]): Value = match op {
    | Count => Num(xs.length())
    | CancelledSink => Done
    | Ignore => Done
    | Never => Done
    | Foreach => Num(handledCount(xs))
    | Contramap => Num(sumIncremented(xs))
    | Forall => BoolVal(true)
    | NoneOf => BoolVal(true)
    | Exists => BoolVal(false)
    | CombineEmpty => Num(0)
    | CombineSingleBypass => Num(xs.length())
    | CombineSingleRouted => Num(xs.length())
    | CombineSingleTransformed => Num(sumTransformed(xs))
    | CombineMat => Num(xs.length() * 2)
    | CombineMatTransformed => Num(sumTransformed(xs) * 2)
    | CombineMany => Num(xs.length() * 3)
    | CombineManyTransformed => Num(sumTransformed(xs) * 3)
    | PreMaterialized => Num(xs.length())
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:486-539
  pure def shortCircuitValue(op: Operator): Value = match op {
    | Forall => BoolVal(false)
    | NoneOf => BoolVal(false)
    | Exists => BoolVal(true)
    | _ => Pending
  }

  // Only a strategy that is not type-preserving keeps its place in front of a single sink.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:399-417
  pure def runsPartitioner(op: Operator): bool =
    op == CombineSingleRouted

  // `Partition` runs its partitioner once for each element that it takes (`Graph.scala:887-891`), and a
  // type-transforming strategy its transformation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-539
  pure def onGive(s: State, element: int): State = {
    val calls = if (runsPartitioner(s.operator) or transformsElements(s.operator)) 1 else 0
    val taken = { ...s, given: s.given.append(element), routed: s.routed + calls }
    if (isSupervisedOp(s.operator) and element == POISON and s.strategy == Stop)
      { ...taken, upstream: Cancelled, value: FailedByFunction }
    else if (isPredicateOp(s.operator) and element == TRIGGER)
      { ...taken, upstream: Cancelled, value: shortCircuitValue(s.operator) }
    else
      taken
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-553
  action begin(op: Operator, strategy: Strategy): bool = all {
    isSupervisedOp(op) or strategy == Stop,
    state' = initialState(op, strategy),
    lastAction' = Begin({ operator: op, strategy: strategy }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-553
  action init: bool = {
    nondet op = Set(
      Count, CancelledSink, Ignore, Never, Foreach, Contramap,
      Forall, NoneOf, Exists,
      CombineEmpty, CombineSingleBypass, CombineSingleRouted, CombineSingleTransformed,
      CombineMat, CombineMatTransformed, CombineMany, CombineManyTransformed, PreMaterialized
    ).oneOf()
    nondet strategy = Set(Stop, Restart).oneOf()
    begin(op, strategy)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:279-539
  action give(element: int): bool = all {
    state.upstream == Asked,
    state.given.length() < MAX_ELEMENTS,
    state' = onGive(state, element),
    lastAction' = Give({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CountSink.scala:46-49
  action upstreamCompletes: bool = all {
    state.upstream == Asked or state.upstream == Waiting,
    state' = {
      ...state,
      upstream: Completed,
      value: completedValue(state.operator, state.given),
      branches: allBranches(state.operator, branchValue(state.operator, state.given)),
    },
    lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CountSink.scala:51-54
  action upstreamFails: bool = all {
    state.upstream == Asked or state.upstream == Waiting,
    state' = {
      ...state,
      upstream: Failed,
      value: FailedByUpstream,
      branches: allBranches(state.operator, FailedByUpstream),
    },
    lastAction' = UpstreamFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  action materializerShutsDown: bool = all {
    state.upstream == Asked or state.upstream == Waiting,
    state' = {
      ...state,
      upstream: Aborted,
      value: abruptValue(state.operator),
      branches: allBranches(state.operator, abruptValue(state.operator)),
    },
    lastAction' = MaterializerShutsDown,
  }

  // fraktor-added: keeps terminal states stutter-invariant so traces never deadlock.
  action idle: bool = all {
    state.upstream != Asked and state.upstream != Waiting,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, POISON, TRIGGER).oneOf()
    any { give(element), upstreamCompletes, upstreamFails, materializerShutsDown, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:494-510
  val neverSinkNeverPulls: bool =
    (state.operator == Never) implies (state.upstream != Asked and state.given.length() == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:129-135
  val cancelledSinksCancelImmediately: bool =
    (state.operator == CancelledSink or state.operator == CombineEmpty) implies
      (state.upstream == Cancelled and state.given.length() == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:279-539
  val valueMatchesTerminalState: bool = and {
    (state.upstream == Asked or state.upstream == Waiting) iff state.value == Pending,
    (state.upstream == Completed) implies (state.value == completedValue(state.operator, state.given)),
    (state.upstream == Failed) iff state.value == FailedByUpstream,
    (state.upstream == Aborted) iff (state.value == Abrupt(IgnoreSinkStage) or state.value == Abrupt(OtherStage)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CountSink.scala:42-49
  val countEqualsLength: bool =
    (state.operator == Count and state.upstream == Completed) implies (state.value == Num(state.given.length()))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48
  val contramapIncrementsEveryElement: bool =
    (state.operator == Contramap and state.upstream == Completed) implies
      (state.value == Num(state.given.foldl(0, (acc, x) => acc + x) + state.given.length()))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:486-489
  val forallShortCircuitsFalse: bool =
    (state.operator == Forall and state.upstream == Cancelled and state.value != FailedByFunction) implies
      (state.value == BoolVal(false))

  // A strategy that is not type-preserving runs its function on every element, also in front of a single
  // sink, and no other operator of this model has a function in its strategy.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:399-417
  val routedStrategySeesEveryElement: bool = match state.operator {
    | CombineSingleRouted => state.routed == state.given.length()
    | CombineSingleTransformed => state.routed == state.given.length()
    | CombineMatTransformed => state.routed == state.given.length()
    | CombineManyTransformed => state.routed == state.given.length()
    | _ => state.routed == 0
  }

  // Each combined sink ends when the stream ends, and not before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:117-141
  val everyBranchEndsWithTheStream: bool = and {
    state.branches.length() == branchCount(state.operator),
    state.branches.indices().forall(i => (state.branches[i] == Pending) iff (state.value == Pending)),
  }

  // The caller combines what the branches materialize.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:143-169
  val combinedValueAddsTheBranches: bool =
    (state.upstream == Completed and branchCount(state.operator) > 0) implies
      (state.value == Num(state.branches.foldl(0, (acc, branch) => match branch {
        | Num(n) => acc + n
        | _ => acc
      })))

  // `foreach` is a `map` in front of `Sink.ignore`, which is the stage that an abrupt termination names.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:343-344
  val foreachEndsInIgnoreSink: bool =
    (state.operator == Foreach and state.upstream == Aborted) implies (state.value == Abrupt(IgnoreSinkStage))

  // The strategy `Restart` skips the element for which the function of `foreach` throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  val foreachSkipsWhatItsFunctionRejects: bool =
    (state.operator == Foreach and state.upstream == Completed) implies
      (state.value == Num(state.given.foldl(0, (acc, x) => if (x == POISON) acc else acc + 1)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:48-553
  val invariant: bool = and {
    neverSinkNeverPulls,
    cancelledSinksCancelImmediately,
    valueMatchesTerminalState,
    countEqualsLength,
    contramapIncrementsEveryElement,
    forallShortCircuitsFalse,
    routedStrategySeesEveryElement,
    everyBranchEndsWithTheStream,
    combinedValueAddsTheBranches,
    foreachEndsInIgnoreSink,
    foreachSkipsWhatItsFunctionRejects,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:359-368
  run countCountsElementsTest = begin(Count, Stop)
    .then(give(1)).then(give(2)).then(give(3))
    .then(upstreamCompletes).then(idle)
    .expect(state.value == Num(3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/CountSink.scala:56-58
  run countFailsAbruptlyOnShutdownTest = begin(Count, Stop)
    .then(give(1)).then(materializerShutsDown).then(idle)
    .expect(state.value == Abrupt(OtherStage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:129-135
  run cancelledCancelsImmediatelyTest = begin(CancelledSink, Stop)
    .then(idle)
    .expect(state.upstream == Cancelled and state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:288-297
  run ignoreFailsAbruptlyOnShutdownTest = begin(Ignore, Stop)
    .then(materializerShutsDown).then(idle)
    .expect(state.value == Abrupt(IgnoreSinkStage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:302-326
  run neverCompletesAndAbortsTest = begin(Never, Stop)
    .then(upstreamCompletes).then(idle)
    .expect(state.value == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:320-326
  run neverFailsAbruptlyOnShutdownTest = begin(Never, Stop)
    .then(materializerShutsDown).then(idle)
    .expect(state.value == Abrupt(OtherStage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:372-385
  run foreachRunsOnEveryElementTest = begin(Foreach, Stop)
    .then(give(1)).then(give(3)).then(upstreamCompletes)
    .expect(state.value == Num(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala:59-64
  run foreachFailsWhenItsFunctionThrowsTest = begin(Foreach, Stop)
    .then(give(1)).then(give(POISON)).then(idle)
    .expect(state.upstream == Cancelled and state.value == FailedByFunction and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  run foreachRestartsOnFailureTest = begin(Foreach, Restart)
    .then(give(1)).then(give(POISON)).then(give(3)).then(upstreamCompletes)
    .expect(state.value == Num(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  run foreachAbortsInIgnoreSinkTest = begin(Foreach, Stop)
    .then(give(1)).then(materializerShutsDown).then(idle)
    .expect(state.value == Abrupt(IgnoreSinkStage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:281-283
  run contramapTransformsInputTest = begin(Contramap, Stop)
    .then(give(1)).then(give(3)).then(upstreamCompletes)
    .expect(state.value == Num(6) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:396-400
  run forallShortCircuitsOnMismatchTest = begin(Forall, Stop)
    .then(give(1)).then(give(TRIGGER)).then(idle)
    .expect(state.upstream == Cancelled and state.value == BoolVal(false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:414-426
  run forallRestartsOnFailureTest = begin(Forall, Restart)
    .then(give(1)).then(give(POISON)).then(upstreamCompletes)
    .expect(state.value == BoolVal(true) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:456-468
  run noneRestartsThenShortCircuitsTest = begin(NoneOf, Restart)
    .then(give(1)).then(give(POISON)).then(give(TRIGGER))
    .expect(state.upstream == Cancelled and state.value == BoolVal(false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:479-509
  run existsShortCircuitsAndRestartsTest = begin(Exists, Restart)
    .then(give(1)).then(give(POISON)).then(upstreamCompletes)
    .expect(state.value == BoolVal(false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:479-483
  run existsMatchesTriggerTest = begin(Exists, Stop)
    .then(give(1)).then(give(TRIGGER)).then(idle)
    .expect(state.upstream == Cancelled and state.value == BoolVal(true) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:399
  run combineEmptyCancelsImmediatelyTest = begin(CombineEmpty, Stop)
    .expect(state.upstream == Cancelled and state.value == Num(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:198-212
  run combineSingleBypassTest = begin(CombineSingleBypass, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:214-222
  run combineSingleRoutedTest = begin(CombineSingleRouted, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(2) and state.routed == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:395-416
  run combineSingleTransformedTest = begin(CombineSingleTransformed, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(30) and state.routed == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:157-169
  run combineMatCombinesBothTest = begin(CombineMat, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(4) and state.branches == List(Num(2), Num(2)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:379-389
  run combineMatTransformedTest = begin(CombineMatTransformed, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(60) and state.branches == List(Num(30), Num(30)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:117-141
  run combineManyFansOutTest = begin(CombineMany, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(6) and state.branches == List(Num(2), Num(2), Num(2)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:358-376
  run combineManyTransformedTest = begin(CombineManyTransformed, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(90) and state.branches == List(Num(30), Num(30), Num(30)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:358-376
  run combineManyFailsEveryBranchTest = begin(CombineMany, Stop)
    .then(give(1)).then(upstreamFails).then(idle)
    .expect(state.branches == List(FailedByUpstream, FailedByUpstream, FailedByUpstream) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:466-468
  run combineManyAbortsEveryBranchTest = begin(CombineMany, Stop)
    .then(give(1)).then(materializerShutsDown).then(idle)
    .expect(state.value == Abrupt(IgnoreSinkStage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala:514-527
  run preMaterializeFeedsSinkTest = begin(PreMaterialized, Stop)
    .then(give(1)).then(give(2)).then(upstreamCompletes)
    .expect(state.value == Num(2) and invariant)
}
