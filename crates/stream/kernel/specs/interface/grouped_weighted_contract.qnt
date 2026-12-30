// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the caller, the upstream and the downstream see of `groupedWeighted(minWeight)(costFn)`: which minimum it
// takes, which elements come out as one group, when it asks for the next element, and how it answers an element
// with a negative weight.
//
// The supervision strategy has no say: a negative weight goes to `failStage` directly.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1842-1859, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:798-850, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134-2157
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:28-112
// Differences: none.
module grouped_weighted_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:800
  pure val MINIMUM_REFUSED = "requirement failed: minWeight must be greater than 0"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:827-834
  type Upstream = Waits | Asked | Completed | Broken | Cancelled

  // `NegativeWeight` stands for the message that names the weight and the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:800-846
  type End =
    | Open
    | Refused(str)
    | Done
    | NegativeWeight({ weight: int, element: int })
    | FailedWithTheUpstream
    | Left

  // fraktor-added: what a replay compares: the minimum, the elements that the upstream gave, the groups that the
  // downstream got, the side of the upstream, and the end that the caller or the downstream saw.
  type State = { minWeight: int, given: List[int], groups: List[List[int]], upstream: Upstream, end: End }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Build({ minWeight: int })
    | Ask
    | Give({ element: int })
    | UpstreamCompletes
    | UpstreamBreaks
    | DownstreamCancels
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the cost function of the caller. The element 1 weighs -1, as in FlowGroupedWeightedSpec.scala:105.
  pure def costOf(element: int): int = element - 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:798-811
  pure def built(minWeight: int): State = {
    val end = if (minWeight > 0) Open else Refused(MINIMUM_REFUSED)
    { minWeight: minWeight, given: List(), groups: List(), upstream: Waits, end: end }
  }

  // fraktor-added: the sum of the weights, which Pekko counts down from the minimum.
  pure def weightOf(elements: List[int]): int = elements.foldl(0, (sum, element) => sum + costOf(element))

  // fraktor-added: all elements of the groups in their order.
  pure def elementsOf(groups: List[List[int]]): List[int] = groups.foldl(List(), (joined, group) => joined.concat(group))

  // The elements that wait for their group to be full.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:819-824
  pure def openGroup(s: State): List[int] = s.given.slice(elementsOf(s.groups).length(), s.given.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:813-830
  pure def gave(s: State, element: int): State = {
    val weight = costOf(element)
    val group = openGroup(s).append(element)
    val taken = { ...s, given: s.given.append(element) }
    if (weight < 0)
      { ...taken, upstream: Cancelled, end: NegativeWeight({ weight: weight, element: element }) }
    else if (weightOf(group) >= s.minWeight)
      { ...taken, groups: s.groups.append(group), upstream: Waits }
    else taken
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:836-845
  pure def completed(s: State): State = {
    val rest = openGroup(s)
    val groups = if (rest.length() > 0) s.groups.append(rest) else s.groups
    { ...s, groups: groups, upstream: Completed, end: Done }
  }

  // fraktor-added: the stream still runs.
  pure def isRunning(s: State): bool = s.end == Open

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1858-1859
  action build(minWeight: int): bool = all {
    state' = built(minWeight), lastAction' = Build({ minWeight: minWeight }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1858-1859
  action init: bool = {
    nondet minWeight = Set(-1, 0, 1, 2, 3).oneOf()
    build(minWeight)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:832-834
  action ask: bool = all {
    isRunning(state), state.upstream == Waits,
    state' = { ...state, upstream: Asked }, lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:813-830
  action give(element: int): bool = all {
    isRunning(state), state.upstream == Asked, state.given.length() < MAX_ELEMENTS,
    state' = gave(state, element), lastAction' = Give({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:836-845
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = completed(state), lastAction' = UpstreamCompletes,
  }

  // The stage does not override `onUpstreamFailure`, so the open group is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action upstreamBreaks: bool = all {
    isRunning(state),
    state' = { ...state, upstream: Broken, end: FailedWithTheUpstream }, lastAction' = UpstreamBreaks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  action downstreamCancels: bool = all {
    isRunning(state),
    state' = { ...state, upstream: Cancelled, end: Left }, lastAction' = DownstreamCancels,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    not(isRunning(state)) or state.given.length() >= MAX_ELEMENTS,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(1, 2, 3, 4).oneOf()
    any { ask, give(element), upstreamCompletes, upstreamBreaks, downstreamCancels, idle }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:86-100
  val onlyAPositiveMinimumIsTaken: bool = (state.minWeight <= 0) iff
    (state.end == Refused("requirement failed: minWeight must be greater than 0"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:102-112
  val aNegativeWeightFailsTheStage: bool = state.given.indices().forall(i => state.given[i] < 2 implies and {
    i == state.given.length() - 1,
    state.end == NegativeWeight({ weight: state.given[i] - 2, element: state.given[i] }),
    state.upstream == Cancelled,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:816-817
  val nothingElseBlamesAWeight: bool = match state.end {
    | NegativeWeight(blamed) => blamed.weight < 0
    | _ => true
  }

  // Only the completion of the upstream lets a lighter group out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:64-84
  val everyGroupIsFull: bool = state.groups.indices().forall(i => or {
    weightOf(state.groups[i]) >= state.minWeight,
    state.end == Done and i == state.groups.length() - 1,
  })

  // A group goes out with the first element that fills it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:64-71
  val noGroupTakesMoreThanItNeeds: bool = state.groups.indices().forall(i => {
    val group = state.groups[i]
    group.length() > 0 and weightOf(group.slice(0, group.length() - 1)) < state.minWeight
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:821-828
  val theOpenGroupIsLight: bool = isRunning(state) implies weightOf(openGroup(state)) < state.minWeight

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:37-62
  val aCompletionGivesEveryElement: bool = state.end == Done implies elementsOf(state.groups) == state.given

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:816-830
  val theGroupsKeepTheOrder: bool =
    elementsOf(state.groups) == state.given.slice(0, elementsOf(state.groups).length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:821-834
  val nothingWaitsWithoutADemand: bool = state.upstream == Waits implies openGroup(state).length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:798-850
  val invariant: bool = and {
    onlyAPositiveMinimumIsTaken,
    aNegativeWeightFailsTheStage,
    nothingElseBlamesAWeight,
    everyGroupIsFull,
    noGroupTakesMoreThanItNeeds,
    theOpenGroupIsLight,
    aCompletionGivesEveryElement,
    theGroupsKeepTheOrder,
    nothingWaitsWithoutADemand,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:29-35
  run emptySourceTest = build(1)
    .then(ask).then(upstreamCompletes).expect(state.groups == List() and state.end == Done and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:37-44
  run weightlessElementsTest = build(1)
    .then(ask).then(give(2)).then(give(2)).expect(state.groups == List() and state.upstream == Asked)
    .then(upstreamCompletes).expect(state.groups == List([2, 2]) and state.end == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:46-53
  run minimumIsTheWholeWeightTest = build(3)
    .then(ask).then(give(3)).then(give(3)).then(give(3))
    .expect(state.groups == List([3, 3, 3]) and state.upstream == Waits and invariant)
    .then(upstreamCompletes).expect(state.groups == List([3, 3, 3]) and state.end == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:64-71
  run groupAfterGroupTest = build(2)
    .then(ask).then(give(3)).then(give(4)).expect(state.groups == List([3, 4]) and state.upstream == Waits)
    .then(ask).then(give(3)).expect(state.groups == List([3, 4]) and state.upstream == Asked)
    .then(give(4)).then(upstreamCompletes)
    .expect(state.groups == List([3, 4], [3, 4]) and state.end == Done and invariant)

  // The weight of a group does not count for the next one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:821-845
  run lightGroupBehindAFullOneTest = build(2)
    .then(ask).then(give(4)).then(ask).then(give(3)).expect(state.groups == List([4]) and state.upstream == Asked)
    .then(upstreamCompletes).expect(state.groups == List([4], [3]) and state.end == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:86-92
  run negativeMinimumTest = build(-1).expect(state.end == Refused(MINIMUM_REFUSED) and invariant).then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:94-100
  run zeroMinimumTest = build(0).expect(state.end == Refused(MINIMUM_REFUSED) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala:102-112
  run negativeWeightTest = build(1)
    .then(ask).expect(state.end == Open)
    .then(give(1)).expect(state.end == NegativeWeight({ weight: -1, element: 1 }) and invariant)

  // The groups before stay, and the open one is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:816-817
  run negativeWeightBehindALightGroupTest = build(2)
    .then(ask).then(give(4)).then(ask).then(give(3)).then(give(1))
    .expect(state.groups == List([4]) and state.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  run upstreamBreaksTest = build(2)
    .then(ask).then(give(3)).then(upstreamBreaks)
    .expect(state.groups == List() and state.end == FailedWithTheUpstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  run downstreamCancelsTest = build(2)
    .then(ask).then(give(3)).then(downstreamCancels)
    .expect(state.groups == List() and state.upstream == Cancelled and invariant)
}
