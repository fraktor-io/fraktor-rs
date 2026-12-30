// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users around `Flow.switchMap` see: the main stream, the receiver, and the inner sources, which
// give an element only when a step tells them to. A source that waits for its next element is told to stop
// as soon as the next source arrives or the operator ends. `Source.empty` is never run: a stream whose main
// stream ends right behind it is over in that same step, before anything else in its island has its turn.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:40-135, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1703-1757, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:777-886, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:696-703, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:975-1002
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:40-278
// Differences: none.
//
// An inner source keeps its number as its element, so the receiver tells which source it hears.
module switch_map_contract {
  // fraktor-added: bound of the inner sources of one stream.
  pure val MAX_SOURCES = 3

  // fraktor-added: bound of the requests of the receiver.
  pure val MAX_REQUESTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:52-131
  type Phase = Running | Completed | Failed | Left

  // How the main stream ended: by itself, or because the operator told it to stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-65
  type Main = Open | Ended | Cancelled

  // The inner source that the operator listens to: none, one that was asked for an element, one whose
  // element waits for the receiver, or one that has completed behind such an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:73-115
  type Current = NoSource | Waiting | Holding | HoldingLast

  // fraktor-added: what a replay compares: the elements of the receiver and the source of the last one, the
  // end that the receiver sees, the end and the demand of the main stream, the number of inner sources that
  // run on, whether the last of them was asked for an element, and whether the receiver saw the completion in
  // the step in which the main stream ended, before anything else in the island had its turn.
  type Seen =
    { got: int, last: int, phase: Phase, main: Main, mainAsked: bool, open: int, asked: bool, atOnce: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:50-131
  type State = { seen: Seen, current: Current, sources: int, requests: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | MainPush
    | MainPushEmpty
    | MainPushBroken
    | MainPushEmptyLast
    | MainPushMadeOfEmptyLast
    | MapFails
    | OvertakenElement
    | OvertakenFinish
    | SubPush
    | SubFinish
    | SubFail
    | MainFinish
    | MainFail
    | DownstreamPull
    | DownstreamCancel
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:52-57
  pure val initial: State = {
    seen: { got: 0, last: 0, phase: Running, main: Open, mainAsked: true, open: 0, asked: false, atOnce: false },
    current: NoSource, sources: 0, requests: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-65
  pure def mainIsOpen(s: State): bool = s.seen.phase == Running and s.seen.main == Open

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-129
  pure def letGo(s: State): State = { ...s, current: NoSource, seen: { ...s.seen, open: 0, asked: false } }

  // The operator asks the new source and the main stream at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-114
  pure def switched(s: State): State =
    { ...s, current: Waiting, sources: s.sources + 1, seen: { ...s.seen, open: 1, asked: true, mainAsked: true } }

  // Whatever ends the operator, the source is told to stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999
  pure def stopped(s: State, phase: Phase): State = {
    val main = if (s.seen.main == Open) Cancelled else s.seen.main
    { ...letGo(s), seen: { ...letGo(s).seen, phase: phase, main: main, mainAsked: false } }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:117-120
  pure def removed(s: State): State = if (s.seen.main == Open) letGo(s) else stopped(s, Completed)

  // The receiver waits for an element (`isAvailable(out)`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:67-105
  pure def isAsked(s: State): bool = s.requests > s.seen.got

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:73-105
  pure def emitted(s: State): State =
    { ...s, seen: { ...s.seen, got: s.seen.got + 1, last: s.sources } }

  // fraktor-added: the state behind an end of the main stream.
  pure def mainEnded(s: State): State = { ...s, seen: { ...s.seen, main: Ended, mainAsked: false } }

  // The main stream ends while the operator listens to no source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:65
  pure def completedAtOnce(s: State): State = {
    val over = stopped(mainEnded(s), Completed)
    { ...over, seen: { ...over.seen, atOnce: true } }
  }

  // The source in front of the end of the main stream was run and had no element. A source that runs has its
  // turn only behind the step that has started it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:975-1002
  pure def completedLater(s: State): State = stopped(mainEnded(letGo(s)), Completed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:67-84
  pure def pulled(s: State): State = match s.current {
    | NoSource => s
    | Waiting => s
    | Holding => { ...emitted(s), current: Waiting, seen: { ...emitted(s).seen, asked: true } }
    | HoldingLast => removed(emitted(s))
  }

  // fraktor-added: `stop`, in which the source of `s` that waits for its element was not told to stop.
  pure def keepsTheWaitingSource(s: State, stop: State): State =
    { ...stop, seen: { ...stop.seen, open: stop.seen.open + s.seen.open, asked: s.seen.asked } }

  // fraktor-added: the step to `target`, named `name`.
  action moves(target: State, name: Action): bool = all { state' = target, lastAction' = name }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:54-57
  action init: bool = moves(initial, Init)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-95
  action mainPush: bool = all { mainIsOpen(state), state.sources < MAX_SOURCES, moves(switched(state), MainPush) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-95
  action mainPushEmpty: bool = all { mainIsOpen(state), moves(letGo(state), MainPushEmpty) }

  // The main stream gives `Source.empty` and ends in the same step. No source is run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-95
  action mainPushEmptyLast: bool = all { mainIsOpen(state), moves(completedAtOnce(letGo(state)), MainPushEmptyLast) }

  // The same with a source that is made from `Source.empty`. It is another source, so it is run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443
  action mainPushMadeOfEmptyLast: bool = all {
    mainIsOpen(state), moves(completedLater(state), MainPushMadeOfEmptyLast),
  }

  // The next source fails while it is materialized.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:97-115
  action mainPushBroken: bool = all { mainIsOpen(state), moves(stopped(state, Failed), MainPushBroken) }

  // `switchMap` is a `map` in front of the operator, and the function of the user fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2898-2899
  action mapFails: bool = all { mainIsOpen(state), moves(stopped(state, Failed), MapFails) }

  // The source gives an element, and the next source arrives behind it. Nothing has asked for the element, so
  // the receiver never sees it, whether or not it was on its way when the operator switched.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713-1730
  action overtakenElement: bool = all {
    mainIsOpen(state), state.current == Waiting, not(isAsked(state)), state.sources < MAX_SOURCES,
    moves(switched(state), OvertakenElement),
  }

  // The source completes, and the next source arrives behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713-1730
  action overtakenFinish: bool = all {
    mainIsOpen(state), state.current == Waiting, state.sources < MAX_SOURCES,
    moves(switched(state), OvertakenFinish),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:99-105
  action subPush: bool = all {
    state.seen.phase == Running, state.current == Waiting,
    moves(
      if (isAsked(state)) emitted(state) else { ...state, current: Holding, seen: { ...state.seen, asked: false } },
      SubPush
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:107-109
  action subFinish: bool = all {
    state.seen.phase == Running, Set(Waiting, Holding).contains(state.current),
    moves(
      if (state.current == Holding) { ...letGo(state), current: HoldingLast } else removed(state),
      SubFinish
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1725-1729
  action subFail: bool = all {
    state.seen.phase == Running, Set(Waiting, Holding).contains(state.current),
    moves(stopped(state, Failed), SubFail),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:65
  action mainFinish: bool = all {
    mainIsOpen(state),
    moves(
      if (state.current == NoSource) completedAtOnce(state) else mainEnded(state),
      MainFinish
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:140-152
  action mainFail: bool = all { mainIsOpen(state), moves(stopped(mainEnded(state), Failed), MainFail) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:67-84
  action downstreamPull: bool = all {
    state.seen.phase == Running, not(isAsked(state)), state.requests < MAX_REQUESTS,
    moves(pulled({ ...state, requests: state.requests + 1 }), DownstreamPull),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:170-179
  action downstreamCancel: bool = all {
    state.seen.phase == Running, moves(stopped(state, Left), DownstreamCancel),
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.seen.phase != Running, moves(state, Idle) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    mainPush,
    mainPushEmpty,
    mainPushEmptyLast,
    mainPushMadeOfEmptyLast,
    mainPushBroken,
    mapFails,
    overtakenElement,
    overtakenFinish,
    subPush,
    subFinish,
    subFail,
    mainFinish,
    mainFail,
    downstreamPull,
    downstreamCancel,
    idle,
  }

  // fraktor-added: a switch does not reach a source that waits for its element (#3621).
  action bugSwitchKeepsPrevious: bool = moves(keepsTheWaitingSource(state, switched(state)), MainPush)

  // fraktor-added: a failure of the main stream does not reach a source that waits for its element (#3621).
  action bugFailWithoutCancel: bool =
    moves(keepsTheWaitingSource(state, stopped(mainEnded(state), Failed)), MainFail)

  // fraktor-added: a cancellation does not reach a source that waits for its element (#3621).
  action bugLeaveWithoutCancel: bool =
    moves(keepsTheWaitingSource(state, stopped(state, Left)), DownstreamCancel)

  // fraktor-added: a failure of the function does not reach a source that waits for its element (#3621).
  action bugMapFailureKeepsPrevious: bool = moves(keepsTheWaitingSource(state, stopped(state, Failed)), MapFails)

  // fraktor-added: a source that cannot be materialized passes for an empty one.
  action bugBrokenSourceIsIgnored: bool = moves(letGo(state), MainPushBroken)

  // fraktor-added: the element of a source that was let go reaches the receiver.
  action bugEmitStaleElement: bool =
    moves({ ...switched(state), seen: { ...switched(state).seen, got: 1, last: state.sources } }, OvertakenElement)

  // fraktor-added: the completion of a source that was let go removes its successor.
  action bugStaleFinishRemovesCurrent: bool =
    moves({ ...switched(state), seen: letGo(switched(state)).seen }, OvertakenFinish)

  // fraktor-added: the operator does not wait for the last source.
  action bugCompleteWithActiveSubstream: bool =
    moves({ ...stopped(mainEnded(state), Completed), current: state.current }, MainFinish)

  // fraktor-added: the operator does not ask the main stream again.
  action bugNoRepullAfterSwitch: bool =
    moves({ ...switched(state), seen: { ...switched(state).seen, mainAsked: false } }, MainPush)

  // fraktor-added: the operator runs `Source.empty` like any other source (#3641).
  action bugRunsTheEmptySource: bool = moves(completedLater(state), MainPushEmptyLast)

  // fraktor-added: a source that is made from `Source.empty` passes for it (#3641).
  action bugLeavesOutASourceMadeOfEmpty: bool = moves(completedAtOnce(letGo(state)), MainPushMadeOfEmptyLast)

  // A source runs on exactly as long as the operator listens to it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-129
  val singleLiveSubstream: bool =
    state.seen.open == (if (Set(Waiting, Holding).contains(state.current)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:214-244
  val noStaleEmission: bool = state.seen.got <= state.requests

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:65-120
  val completesOnlyAfterLastSubstream: bool =
    state.seen.phase == Completed implies (state.seen.main == Ended and state.current == NoSource)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:122-131
  val stoppedCancelsSubstream: bool = state.seen.phase != Running implies state.seen.open == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:246-277
  val neverBackpressuresUpstream: bool = mainIsOpen(state) implies state.seen.mainAsked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:87-137
  val failuresFailTheStream: bool =
    Set(MainPushBroken, MapFails, SubFail, MainFail).contains(lastAction) implies state.seen.phase == Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:89-94
  val emptySourceIsNotRun: bool = lastAction == MainPushEmptyLast implies state.seen.atOnce

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443
  val sourceMadeOfEmptyIsRun: bool = lastAction == MainPushMadeOfEmptyLast implies not(state.seen.atOnce)

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    singleLiveSubstream,
    noStaleEmission,
    completesOnlyAfterLastSubstream,
    stoppedCancelsSubstream,
    neverBackpressuresUpstream,
    failuresFailTheStream,
    emptySourceIsNotRun,
    sourceMadeOfEmptyIsRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:42-48
  run lastSubstreamCompletesStageTest = init
    .then(mainPush).then(downstreamPull).then(subPush).then(mainFinish).then(subPush).then(subFinish)
    .expect(state.seen.phase == Running and state.seen.got == 1 and invariant)
    .then(downstreamPull)
    .expect(state.seen.phase == Completed and state.seen.got == 2 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:107-120
  run waitingSourceCompletesTheStreamTest = init
    .then(mainPush).then(mainFinish)
    .expect(state.seen.phase == Running and invariant)
    .then(subFinish)
    .expect(state.seen.phase == Completed and invariant)

  // The first source waits for an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:181-198
  run switchCancelsPreviousTest = init
    .then(downstreamPull).then(mainPush).then(mainPush)
    .expect(state.sources == 2 and state.seen.open == 1 and invariant)
    .then(subPush)
    .expect(state.seen.last == 2 and invariant)

  // The first source has given an element, which waits for the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-95
  run switchDropsTheWaitingElementTest = init
    .then(mainPush).then(subPush).then(mainPush).then(downstreamPull)
    .expect(state.seen.got == 0 and state.seen.open == 1 and invariant)
    .then(subPush)
    .expect(state.seen.last == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:67-84
  run emptySourceSwitchTest = init
    .then(downstreamPull).then(mainPush).then(mainPushEmpty)
    .expect(state.seen.phase == Running and state.seen.open == 0 and invariant)
    .then(mainFinish)
    .expect(state.seen.phase == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:140-152
  run mainFailureCancelsSubstreamTest = init
    .then(downstreamPull).then(mainPush).then(mainFail)
    .expect(state.seen.phase == Failed and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:154-167
  run mapFailureCancelsSubstreamTest = init
    .then(downstreamPull).then(mainPush).then(mapFails)
    .expect(state.seen.phase == Failed and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:112-117
  run substreamFailureBubblesUpTest = init
    .then(downstreamPull).then(mainPush).then(subFail)
    .expect(state.seen.phase == Failed and state.seen.main == Cancelled and invariant)

  // The main stream is over already, and an element still waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1725-1729
  run lateSubstreamFailureBubblesUpTest = init
    .then(mainPush).then(subPush).then(mainFinish).then(subFail)
    .expect(state.seen.phase == Failed and state.seen.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:120-137
  run brokenSourceFailsTheStreamTest = init
    .then(downstreamPull).then(mainPush).then(mainPushBroken)
    .expect(state.seen.phase == Failed and state.seen.open == 0 and state.seen.main == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala:170-179
  run downstreamCancelCancelsSubstreamTest = init
    .then(downstreamPull).then(mainPush).then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.open == 0 and invariant)

  // fraktor-added: the same for a source whose element waits for the receiver.
  run downstreamCancelReachesAHoldingSourceTest = init
    .then(mainPush).then(subPush).then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713-1730
  run overtakenElementIsDroppedTest = init
    .then(mainPush).then(overtakenElement).then(downstreamPull)
    .expect(state.seen.got == 0 and state.seen.open == 1 and invariant)
    .then(subPush)
    .expect(state.seen.last == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713-1730
  run staleCompletionKeepsCurrentTest = init
    .then(mainPush).then(overtakenFinish).then(mainFinish)
    .expect(state.seen.phase == Running and state.seen.open == 1 and invariant)
    .then(subFinish)
    .expect(state.seen.phase == Completed and invariant)

  // The first and only source is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-95
  run onlyAnEmptySourceTest = init
    .then(mainPushEmptyLast)
    .expect(state.seen.phase == Completed and state.seen.atOnce and invariant)

  // The empty source takes the place of a source whose element waits for the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:86-95
  run emptySourceEndsTheStreamAtOnceTest = init
    .then(mainPush).then(subPush).then(mainPushEmptyLast)
    .expect(state.seen.phase == Completed and state.seen.atOnce and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:59-95
  run emptySourceBetweenSourcesTest = init
    .then(mainPushEmpty).then(downstreamPull).then(mainPush).then(mainPushEmpty)
    .expect(state.seen.open == 0 and state.seen.mainAsked and invariant)
    .then(mainPush).then(subPush)
    .expect(state.seen.got == 1 and state.seen.last == 2 and invariant)

  // The receiver leaves while the operator has no source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Switch.scala:122-131
  run downstreamCancelBehindAnEmptySourceTest = init
    .then(downstreamPull).then(mainPushEmpty).then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.main == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:438-443
  run sourceMadeOfEmptyIsRunTest = init
    .then(mainPush).then(mainPushMadeOfEmptyLast)
    .expect(state.seen.phase == Completed and not(state.seen.atOnce) and invariant)

  // fraktor-added: a source that waits for its element is told of the switch at once.
  run bugSwitchKeepsPreviousTest = init.then(mainPush).then(bugSwitchKeepsPrevious)
    .expect(not(singleLiveSubstream) and not(invariant))

  // fraktor-added: a source that waits for its element is told of the failure at once.
  run bugFailWithoutCancelTest = init.then(mainPush).then(bugFailWithoutCancel)
    .expect(not(stoppedCancelsSubstream) and not(invariant))

  // fraktor-added: a source that waits for its element is told of the cancellation at once.
  run bugLeaveWithoutCancelTest = init.then(mainPush).then(bugLeaveWithoutCancel)
    .expect(not(stoppedCancelsSubstream) and not(invariant))

  // fraktor-added: a source that waits for its element is told of the failed function at once.
  run bugMapFailureKeepsPreviousTest = init.then(mainPush).then(bugMapFailureKeepsPrevious)
    .expect(not(stoppedCancelsSubstream) and not(invariant))

  // fraktor-added: the operator fails with the materialization of a source.
  run bugBrokenSourceIsIgnoredTest = init.then(mainPush).then(bugBrokenSourceIsIgnored)
    .expect(not(failuresFailTheStream) and not(invariant))

  // fraktor-added: an element without a demand is not passed on.
  run bugEmitStaleElementTest = init.then(mainPush).then(bugEmitStaleElement)
    .expect(not(noStaleEmission) and not(invariant))

  // fraktor-added: a completion counts for its own source only.
  run bugStaleFinishRemovesCurrentTest = init.then(mainPush).then(bugStaleFinishRemovesCurrent)
    .expect(not(singleLiveSubstream) and not(invariant))

  // fraktor-added: the operator waits for the last source.
  run bugCompleteWithActiveSubstreamTest = init.then(mainPush).then(bugCompleteWithActiveSubstream)
    .expect(not(completesOnlyAfterLastSubstream) and not(invariant))

  // fraktor-added: the main stream is asked again after each source.
  run bugNoRepullAfterSwitchTest = init.then(bugNoRepullAfterSwitch)
    .expect(not(neverBackpressuresUpstream) and not(invariant))

  // fraktor-added: `Source.empty` is not run (#3641).
  run bugRunsTheEmptySourceTest = init.then(mainPush).then(bugRunsTheEmptySource)
    .expect(not(emptySourceIsNotRun) and not(invariant))

  // fraktor-added: only `Source.empty` itself is left out (#3641).
  run bugLeavesOutASourceMadeOfEmptyTest = init.then(mainPush).then(bugLeavesOutASourceMadeOfEmpty)
    .expect(not(sourceMadeOfEmptyIsRun) and not(invariant))
}
