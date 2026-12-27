// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Stacking a bidirectional flow with the identity adds no stages and keeps the combined value.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:50-113, stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:178-240, stream/src/main/scala/org/apache/pekko/stream/Materialization.scala:23-32
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:135-174
// Differences: none.
module bidi_atop_identity_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:237-238
  pure val STAGES_OF_A_FLOW = 2

  // The one identity, an identity with a name, which is a new graph, and a flow of the user.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:191-240
  type Layer = IdentityFlow | NamedIdentity | UserFlow

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Materialization.scala:23-32
  type Combiner = KeepLeft | KeepRight | KeepBoth | KeepNone | OwnPair

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:74-94
  type Value = NoValue | LeftValue | RightValue

  // fraktor-added: the user flow that an element passes.
  type Side = OnTheLeft | OnTheRight

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:71-113
  type State = {
    left: Layer, right: Layer, combine: Combiner,
    isLeft: bool, isRight: bool, stageCount: int, value: List[Value], down: List[Side], up: List[Side],
  }

  // fraktor-added: record each stacking for replay.
  type Action = Atop({ left: Layer, right: Layer }) | AtopMat({ left: Layer, right: Layer, combine: Combiner })

  // fraktor-added: the flow that was stacked last.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Materialization.scala:23-32
  pure def combined(combine: Combiner, left: Value, right: Value): List[Value] = match combine {
    | KeepLeft => [left]
    | KeepRight => [right]
    | KeepNone => [NoValue]
    | KeepBoth => [left, right]
    | OwnPair => [left, right]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:237-240
  pure def valueOf(layer: Layer, own: Value): Value = if (layer == UserFlow) own else NoValue

  // fraktor-added: the user flows among both layers, from the left to the right.
  pure def userFlows(left: Layer, right: Layer): List[Side] =
    (if (left == UserFlow) [OnTheLeft] else []).concat(if (right == UserFlow) [OnTheRight] else [])

  // A flow that is reused as it is. The identity is a single graph.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:73-95
  pure def reused(s: State, itself: bool, value: List[Value]): State = {
    val both = itself and s.left == IdentityFlow and s.right == IdentityFlow
    { ...s, isLeft: itself and (both or s.left != IdentityFlow), isRight: itself and (both or s.right != IdentityFlow),
      stageCount: STAGES_OF_A_FLOW, value: value }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:71-113
  pure def stacked(left: Layer, right: Layer, combine: Combiner): State = {
    val sides = userFlows(left, right)
    val wired = {
      left: left, right: right, combine: combine, isLeft: false, isRight: false,
      stageCount: 2 * STAGES_OF_A_FLOW, value: combined(combine, valueOf(left, LeftValue), valueOf(right, RightValue)),
      down: sides, up: if (sides.length() == 2) [OnTheRight, OnTheLeft] else sides,
    }
    if (left == IdentityFlow)
      match combine {
        | KeepRight => reused(wired, true, [valueOf(right, RightValue)])
        | KeepLeft => reused(wired, false, [NoValue])
        | KeepNone => reused(wired, false, [NoValue])
        | KeepBoth => reused(wired, false, [NoValue, valueOf(right, RightValue)])
        | OwnPair => reused(wired, false, [NoValue, valueOf(right, RightValue)])
      }
    else if (right == IdentityFlow)
      match combine {
        | KeepLeft => reused(wired, true, [valueOf(left, LeftValue)])
        | KeepRight => reused(wired, false, [NoValue])
        | KeepNone => reused(wired, false, [NoValue])
        | KeepBoth => reused(wired, false, [valueOf(left, LeftValue), NoValue])
        | OwnPair => reused(wired, false, [valueOf(left, LeftValue), NoValue])
      }
    else wired
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:50-51
  action atop(l: Layer, r: Layer): bool = all {
    state' = stacked(l, r, KeepLeft),
    lastAction' = Atop({ left: l, right: r }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:71-113
  action atopMat(l: Layer, r: Layer, c: Combiner): bool = all {
    state' = stacked(l, r, c),
    lastAction' = AtopMat({ left: l, right: r, combine: c }),
  }

  // fraktor-added: every pair of flows and every combiner.
  action init: bool = {
    nondet l = Set(IdentityFlow, NamedIdentity, UserFlow).oneOf()
    nondet r = Set(IdentityFlow, NamedIdentity, UserFlow).oneOf()
    nondet c = Set(KeepLeft, KeepRight, KeepBoth, KeepNone, OwnPair).oneOf()
    any { atop(l, r), atopMat(l, r, c) }
  }

  // fraktor-added: a stacking does not depend on the one before.
  action step: bool = init

  // fraktor-added: an incorrect stacking with the state that it claims.
  action wrongly(l: Layer, r: Layer, c: Combiner, claimed: State): bool = all {
    state' = claimed,
    lastAction' = AtopMat({ left: l, right: r, combine: c }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:73-113
  val onlyTheIdentityIsLeftOut =
    state.stageCount == (if (state.left == IdentityFlow or state.right == IdentityFlow) 2 else 4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:68-94
  val theValueIsAlwaysCombined = state.value ==
    combined(state.combine, valueOf(state.left, LeftValue), valueOf(state.right, RightValue))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:139-145
  val theSameFlowOnlyIfItsValueIsKept = and {
    state.isLeft implies (state.right == IdentityFlow and state.value == [valueOf(state.left, LeftValue)]),
    state.isRight implies (state.left == IdentityFlow and state.value == [valueOf(state.right, RightValue)]),
    (state.left == UserFlow and state.right == IdentityFlow) implies (state.isLeft iff state.combine == KeepLeft),
    (state.left == IdentityFlow and state.right == UserFlow) implies (state.isRight iff state.combine == KeepRight),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:107-108
  val elementsPassEveryUserFlow = and {
    state.down.length() == state.up.length(),
    state.down.length() == Set(state.left, state.right).filter(l => l == UserFlow).size()
      + (if (state.left == UserFlow and state.right == UserFlow) 1 else 0),
  }

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and { onlyTheIdentityIsLeftOut, theValueIsAlwaysCombined, theSameFlowOnlyIfItsValueIsKept,
    elementsPassEveryUserFlow }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:139-141
  run keptFlowIsReturnedItselfTest = atop(UserFlow, IdentityFlow)
    .expect(state.isLeft and state.stageCount == 2 and invariant)
    .then(atopMat(UserFlow, IdentityFlow, KeepLeft)).expect(state.isLeft and invariant)
    .then(atopMat(IdentityFlow, UserFlow, KeepRight)).expect(state.isRight and state.stageCount == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:143-145
  run droppedValueMakesAnotherFlowTest = atop(IdentityFlow, UserFlow)
    .expect(not(state.isRight) and state.stageCount == 2 and state.value == [NoValue] and invariant)
    .then(atopMat(UserFlow, IdentityFlow, KeepRight)).expect(not(state.isLeft) and state.value == [NoValue] and invariant)
    .then(atopMat(IdentityFlow, UserFlow, KeepNone)).expect(state.value == [NoValue] and invariant)
    .then(atopMat(UserFlow, IdentityFlow, KeepNone)).expect(state.value == [NoValue] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:166-174
  run otherCombinerSeesNotUsedTest = atopMat(IdentityFlow, UserFlow, OwnPair)
    .expect(state.value == [NoValue, RightValue] and state.stageCount == 2 and invariant)
    .then(atopMat(UserFlow, IdentityFlow, OwnPair)).expect(state.value == [LeftValue, NoValue] and invariant)
    .then(atopMat(IdentityFlow, UserFlow, KeepBoth)).expect(state.value == [NoValue, RightValue] and invariant)
    .then(atopMat(UserFlow, IdentityFlow, KeepBoth)).expect(state.value == [LeftValue, NoValue] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:73-78
  run twoIdentitiesTest = atopMat(IdentityFlow, IdentityFlow, KeepRight)
    .expect(state.isLeft and state.isRight and state.stageCount == 2 and invariant)
    .then(atop(IdentityFlow, IdentityFlow)).expect(not(state.isLeft) and state.stageCount == 2 and invariant)
    .then(atopMat(IdentityFlow, IdentityFlow, OwnPair)).expect(state.value == [NoValue, NoValue] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:191-207
  run namedIdentityIsAFlowLikeAnyOtherTest = atop(UserFlow, NamedIdentity)
    .expect(not(state.isLeft) and state.stageCount == 4 and invariant)
    .then(atopMat(NamedIdentity, UserFlow, KeepRight)).expect(not(state.isRight) and state.stageCount == 4 and invariant)
    .then(atop(NamedIdentity, IdentityFlow)).expect(state.isLeft and state.stageCount == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:96-113
  run userFlowsAreWiredTest = atop(UserFlow, UserFlow)
    .expect(state.stageCount == 4 and state.up == [OnTheRight, OnTheLeft] and invariant)
    .then(atopMat(UserFlow, UserFlow, KeepRight)).expect(state.value == [RightValue] and invariant)
    .then(atopMat(UserFlow, UserFlow, KeepBoth)).expect(state.value == [LeftValue, RightValue] and invariant)
    .then(atopMat(UserFlow, UserFlow, KeepNone)).expect(state.value == [NoValue] and invariant)
    .then(atopMat(UserFlow, UserFlow, OwnPair)).expect(state.value == [LeftValue, RightValue] and invariant)

  // fraktor-added: the user flow comes back unchanged although its value is dropped.
  run mutantKeepsTheDroppedValueTest = atopMat(UserFlow, IdentityFlow, KeepLeft)
    .then(wrongly(IdentityFlow, UserFlow, KeepLeft,
      { ...stacked(IdentityFlow, UserFlow, KeepLeft), isRight: true, value: [RightValue] }))

  // fraktor-added: the stages of the identity are wired in.
  run mutantWiresTheIdentityTest = atopMat(UserFlow, UserFlow, KeepLeft)
    .then(wrongly(UserFlow, IdentityFlow, KeepLeft, { ...stacked(UserFlow, IdentityFlow, KeepLeft), stageCount: 4 }))

  // fraktor-added: the result is another flow although the kept value belongs to the right flow.
  run mutantCopiesTheKeptFlowTest = atopMat(UserFlow, IdentityFlow, KeepLeft)
    .then(wrongly(IdentityFlow, UserFlow, KeepRight, { ...stacked(IdentityFlow, UserFlow, KeepRight), isRight: false }))

  // fraktor-added: a named identity is left out as well.
  run mutantLeavesTheNamedIdentityOutTest = atopMat(UserFlow, IdentityFlow, KeepLeft)
    .then(wrongly(UserFlow, NamedIdentity, KeepLeft, { ...stacked(UserFlow, NamedIdentity, KeepLeft), stageCount: 2 }))
}
