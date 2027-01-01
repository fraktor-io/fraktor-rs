// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Appending the identity flow, or appending to it, adds no stage and keeps the combined value.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:68-88, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:81-115, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:157-164, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:430-453, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:958-964, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Materialization.scala:23-32
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:321-343, stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala:506-509
// Differences: none.
module via_identity_contract {
  // `Flow[T]`, `Flow[T]` with a name, which is another flow, and an operator of the user with a value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:81-81
  type Part = IdentityFlow | NamedIdentity | UserPart

  // What the flow or the sink is appended to, and whether it is a flow or a sink.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:85-164
  type Operator = SourceVia | FlowVia | FlowTo

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Materialization.scala:23-32
  type Combiner = KeepLeft | KeepRight | KeepBoth | KeepNone | OwnPair

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:88-109
  type Value = NoValue | LeftValue | RightValue

  // fraktor-added: the user operator that an element passes.
  type Side = OnTheLeft | OnTheRight

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:85-164
  type State = {
    operator: Operator, left: Part, right: Part, combine: Combiner,
    isLeft: bool, isRight: bool, stageCount: int, value: List[Value], path: List[Side],
  }

  // fraktor-added: record each composition for replay.
  type Action = Via({ operator: Operator, left: Part, right: Part })
    | ViaMat({ operator: Operator, left: Part, right: Part, combine: Combiner })

  // fraktor-added: what was composed last.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Materialization.scala:23-32
  pure def combined(combine: Combiner, left: Value, right: Value): List[Value] = match combine {
    | KeepLeft => [left]
    | KeepRight => [right]
    | KeepNone => [NoValue]
    | KeepBoth => [left, right]
    | OwnPair => [left, right]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:434-435
  pure def valueOf(part: Part, own: Value): Value = if (part == UserPart) own else NoValue

  // fraktor-added: the user operators among both sides, from the left to the right.
  pure def userParts(left: Part, right: Part): List[Side] =
    (if (left == UserPart) [OnTheLeft] else []).concat(if (right == UserPart) [OnTheRight] else [])

  // A source or a sink is never the identity, which is a flow.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:70-72
  pure def isComposable(operator: Operator, left: Part, right: Part): bool = match operator {
    | SourceVia => left == UserPart
    | FlowVia => true
    | FlowTo => right == UserPart
  }

  // Both sides in a row, with the stage of each.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:81-88
  pure def wired(operator: Operator, left: Part, right: Part, combine: Combiner): State = {
    operator: operator, left: left, right: right, combine: combine, isLeft: false, isRight: false, stageCount: 2,
    value: combined(combine, valueOf(left, LeftValue), valueOf(right, RightValue)), path: userParts(left, right),
  }

  // `Keep.left` returns the source, `Keep.right` and `Keep.none` append nothing to it. Every other function
  // appends the stage of the identity.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:70-88
  pure def sourceVia(left: Part, right: Part, combine: Combiner): State = {
    val both = wired(SourceVia, left, right, combine)
    if (right == IdentityFlow)
      match combine {
        | KeepLeft => { ...both, isLeft: true, stageCount: 1 }
        | KeepRight => { ...both, stageCount: 1, value: [NoValue] }
        | KeepNone => { ...both, stageCount: 1, value: [NoValue] }
        | KeepBoth => both
        | OwnPair => both
      }
    else both
  }

  // The identity on the left goes first. `Keep.left` becomes `Keep.none` there, and `Keep.right` becomes
  // `Keep.none` for the identity on the right.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:85-115
  pure def flowVia(left: Part, right: Part, combine: Combiner): State = {
    val both = wired(FlowVia, left, right, combine)
    if (left == IdentityFlow)
      { ...both, stageCount: 1, isRight: combine == KeepRight,
        isLeft: combine == KeepRight and right == IdentityFlow,
        value: combined(if (combine == KeepLeft) KeepNone else combine, NoValue, valueOf(right, RightValue)) }
    else if (right == IdentityFlow)
      { ...both, stageCount: 1, isLeft: combine == KeepLeft,
        value: combined(if (combine == KeepRight) KeepNone else combine, valueOf(left, LeftValue), NoValue) }
    else both
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:157-164
  pure def flowTo(left: Part, right: Part, combine: Combiner): State = {
    val both = wired(FlowTo, left, right, combine)
    if (left == IdentityFlow) { ...both, stageCount: 1, isRight: combine == KeepRight } else both
  }

  // fraktor-added: one entry to the three operators.
  pure def composed(operator: Operator, left: Part, right: Part, combine: Combiner): State = match operator {
    | SourceVia => sourceVia(left, right, combine)
    | FlowVia => flowVia(left, right, combine)
    | FlowTo => flowTo(left, right, combine)
  }

  // `via` and `to` keep the value of the left side.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:68-68
  action via(o: Operator, l: Part, r: Part): bool = all {
    isComposable(o, l, r),
    state' = composed(o, l, r, KeepLeft),
    lastAction' = Via({ operator: o, left: l, right: r }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:85-164
  action viaMat(o: Operator, l: Part, r: Part, c: Combiner): bool = all {
    isComposable(o, l, r),
    state' = composed(o, l, r, c),
    lastAction' = ViaMat({ operator: o, left: l, right: r, combine: c }),
  }

  // fraktor-added: every operator, every pair of sides and every combiner.
  action init: bool = {
    nondet o = Set(SourceVia, FlowVia, FlowTo).oneOf()
    nondet l = Set(IdentityFlow, NamedIdentity, UserPart).filter(p => o == SourceVia implies p == UserPart).oneOf()
    nondet r = Set(IdentityFlow, NamedIdentity, UserPart).filter(p => o == FlowTo implies p == UserPart).oneOf()
    nondet c = Set(KeepLeft, KeepRight, KeepBoth, KeepNone, OwnPair).oneOf()
    any { via(o, l, r), viaMat(o, l, r, c) }
  }

  // fraktor-added: a composition does not depend on the one before.
  action step: bool = init

  // A source appends the identity if its value reaches a function other than the three of `Keep`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:72-84
  val onlyTheIdentityIsLeftOut = {
    val identity = state.left == IdentityFlow or state.right == IdentityFlow
    val appended = state.operator == SourceVia and Set(KeepBoth, OwnPair).contains(state.combine)
    state.stageCount == (if (identity and not(appended)) 1 else 2)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:88-109
  val theValueIsAlwaysCombined = state.value ==
    combined(state.combine, valueOf(state.left, LeftValue), valueOf(state.right, RightValue))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:321-343
  val theSameGraphOnlyIfItsValueIsKept = and {
    state.isLeft implies (state.right == IdentityFlow and state.value == [valueOf(state.left, LeftValue)]),
    state.isRight implies (state.left == IdentityFlow and state.value == [valueOf(state.right, RightValue)]),
    (state.left == UserPart and state.right == IdentityFlow) implies (state.isLeft iff state.combine == KeepLeft),
    (state.left == IdentityFlow and state.right == UserPart) implies (state.isRight iff state.combine == KeepRight),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:85-115
  val elementsPassEveryUserPart = state.path.length() ==
    (if (state.left == UserPart) 1 else 0) + (if (state.right == UserPart) 1 else 0)

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and { onlyTheIdentityIsLeftOut, theValueIsAlwaysCombined, theSameGraphOnlyIfItsValueIsKept,
    elementsPassEveryUserPart }

  // `Source.empty.via(Flow[T])` is `Source.empty` for the same reason.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:72-75
  run aSourceViaTheIdentityIsItselfTest = via(SourceVia, UserPart, IdentityFlow)
    .expect(state.isLeft and state.stageCount == 1 and state.value == [LeftValue] and invariant)
    .then(viaMat(SourceVia, UserPart, IdentityFlow, KeepLeft)).expect(state.isLeft and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:76-80
  run aSourceThatDropsItsValueIsAnotherOneTest = viaMat(SourceVia, UserPart, IdentityFlow, KeepRight)
    .expect(not(state.isLeft) and state.stageCount == 1 and state.value == [NoValue] and invariant)
    .then(viaMat(SourceVia, UserPart, IdentityFlow, KeepNone))
    .expect(not(state.isLeft) and state.stageCount == 1 and state.value == [NoValue] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:81-84
  run aSourceWiresTheIdentityForAnotherCombinerTest = viaMat(SourceVia, UserPart, IdentityFlow, KeepBoth)
    .expect(state.stageCount == 2 and state.value == [LeftValue, NoValue] and invariant)
    .then(viaMat(SourceVia, UserPart, IdentityFlow, OwnPair))
    .expect(state.stageCount == 2 and state.value == [LeftValue, NoValue] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:321-331
  run theIdentityThatIsPassedInTest = via(FlowVia, UserPart, IdentityFlow)
    .expect(state.isLeft and state.stageCount == 1 and invariant)
    .then(viaMat(FlowVia, UserPart, IdentityFlow, KeepLeft)).expect(state.isLeft and invariant)
    .then(viaMat(FlowVia, UserPart, IdentityFlow, KeepRight))
    .expect(not(state.isLeft) and state.stageCount == 1 and state.value == [NoValue] and invariant)
    .then(viaMat(FlowVia, UserPart, IdentityFlow, KeepNone)).expect(state.stageCount == 1 and invariant)
    .then(viaMat(FlowVia, UserPart, IdentityFlow, KeepBoth))
    .expect(state.stageCount == 1 and state.value == [LeftValue, NoValue] and invariant)
    .then(viaMat(FlowVia, UserPart, IdentityFlow, OwnPair)).expect(state.stageCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala:333-343
  run theIdentityItselfTest = viaMat(FlowVia, IdentityFlow, UserPart, KeepRight)
    .expect(state.isRight and state.stageCount == 1 and invariant)
    .then(via(FlowVia, IdentityFlow, UserPart))
    .expect(not(state.isRight) and state.stageCount == 1 and state.value == [NoValue] and invariant)
    .then(viaMat(FlowVia, IdentityFlow, UserPart, KeepNone)).expect(state.stageCount == 1 and invariant)
    .then(viaMat(FlowVia, IdentityFlow, UserPart, KeepBoth))
    .expect(state.stageCount == 1 and state.value == [NoValue, RightValue] and invariant)
    .then(viaMat(FlowVia, IdentityFlow, UserPart, OwnPair)).expect(state.stageCount == 1 and invariant)

  // `via` of two identities makes a flow of its own, because the left one goes first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:87-97
  run twoIdentitiesTest = viaMat(FlowVia, IdentityFlow, IdentityFlow, KeepRight)
    .expect(state.isLeft and state.isRight and state.stageCount == 1 and invariant)
    .then(via(FlowVia, IdentityFlow, IdentityFlow))
    .expect(not(state.isLeft) and not(state.isRight) and state.stageCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:157-164
  run aSinkBehindTheIdentityTest = viaMat(FlowTo, IdentityFlow, UserPart, KeepRight)
    .expect(state.isRight and state.stageCount == 1 and invariant)
    .then(viaMat(FlowTo, IdentityFlow, UserPart, KeepLeft))
    .expect(not(state.isRight) and state.stageCount == 1 and state.value == [NoValue] and invariant)
    .then(viaMat(FlowTo, IdentityFlow, UserPart, OwnPair))
    .expect(state.stageCount == 1 and state.value == [NoValue, RightValue] and invariant)
    .then(viaMat(FlowTo, UserPart, UserPart, KeepBoth))
    .expect(state.stageCount == 2 and state.value == [LeftValue, RightValue] and invariant)

  // Another name makes another builder.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:81-81
  run aNamedIdentityIsAFlowLikeAnyOtherTest = via(SourceVia, UserPart, NamedIdentity)
    .expect(not(state.isLeft) and state.stageCount == 2 and invariant)
    .then(via(FlowVia, UserPart, NamedIdentity)).expect(not(state.isLeft) and state.stageCount == 2 and invariant)
    .then(viaMat(FlowVia, NamedIdentity, UserPart, KeepRight)).expect(not(state.isRight) and state.stageCount == 2 and invariant)
    .then(viaMat(FlowTo, NamedIdentity, UserPart, KeepRight)).expect(not(state.isRight) and state.stageCount == 2 and invariant)
    .then(via(FlowVia, NamedIdentity, IdentityFlow)).expect(state.isLeft and state.stageCount == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:85-88
  run userPartsAreWiredTest = via(SourceVia, UserPart, UserPart)
    .expect(state.stageCount == 2 and state.path == [OnTheLeft, OnTheRight] and invariant)
    .then(viaMat(FlowVia, UserPart, UserPart, KeepRight)).expect(state.value == [RightValue] and invariant)
    .then(viaMat(FlowVia, UserPart, UserPart, KeepBoth)).expect(state.value == [LeftValue, RightValue] and invariant)
    .then(viaMat(SourceVia, UserPart, UserPart, KeepNone)).expect(state.value == [NoValue] and invariant)
}
