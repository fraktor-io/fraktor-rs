// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users around `Flow.flatMapConcat` see: the main stream, the receiver, and the inner sources, which
// give an element only when a step tells them to. One inner source runs at a time. It is asked for its next
// element at once, before the receiver wants it, and the main stream is asked again only when the source is
// over. `Source.empty` is never run: a stream whose main stream ends right behind it is over in that same step.
// Whatever fails the stream, the receiver gets the very error that was raised, not a copy and not a wrapper.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2802-2802, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2830-2846, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:49-265, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:777-886, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:60-88, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1703-1757, stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:396-443, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:975-1002
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:26-229, stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/StreamTestKit.scala:619-627
// Differences: none.
//
// An inner source keeps its number as its element, so the receiver tells which source it hears. The sources that
// Pekko reads without running them are left out, apart from `Source.empty`.
module flat_map_concat_contract {
  // fraktor-added: bound of the inner sources of one stream.
  pure val MAX_SOURCES = 3

  // fraktor-added: bound of the requests of the receiver.
  pure val MAX_REQUESTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:58-261
  type Phase = Running | Completed | Failed | Left

  // How the main stream ended: by itself, or because the operator told it to stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-113
  type Main = Open | Ended | Cancelled

  // The inner source that takes the one place: none, one that was asked for an element, one whose element
  // waits for the receiver, or one that has completed behind such an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:89-94
  type Current = NoSource | Waiting | Holding | HoldingLast

  // The error that the receiver got, by where that instance was raised: nowhere yet, by the main stream, by the
  // function of the user, by an inner source, or while an inner source was materialized. `Substituted` is an
  // error that none of them raised. `subscriber.expectError(testException)` takes no other instance.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:68-158
  type Reason = NoFailure | OfMain | OfFunction | OfSource | OfMaterialization | Substituted

  // fraktor-added: what a replay compares: the elements of the receiver and the source of the last one, the
  // end that the receiver sees, the end and the demand of the main stream, the number of inner sources that
  // run on, whether the last of them was asked for an element, whether the receiver saw the completion in
  // the step in which the main stream ended, before anything else in the island had its turn, and the error
  // that the receiver got.
  type Seen = {
    got: int, last: int, phase: Phase, main: Main, mainAsked: bool, open: int, asked: bool, atOnce: bool,
    reason: Reason,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:59-69
  type State = { seen: Seen, current: Current, sources: int, requests: int, pushed: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | MainPush
    | MainPushEmpty
    | MainPushBroken
    | MainPushEmptyLast
    | MapFails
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

  // Nothing asks the main stream before the receiver wants an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-125
  pure val initial: State = {
    seen: {
      got: 0, last: 0, phase: Running, main: Open, mainAsked: false, open: 0, asked: false, atOnce: false,
      reason: NoFailure,
    },
    current: NoSource, sources: 0, requests: 0, pushed: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  pure def mainIsOpen(s: State): bool = s.seen.phase == Running and s.seen.main == Open

  // The main stream gives a source only when it was asked for one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-111
  pure def mainMayGive(s: State): bool = mainIsOpen(s) and s.seen.mainAsked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-245
  pure def letGo(s: State): State = { ...s, current: NoSource, seen: { ...s.seen, open: 0, asked: false } }

  // The new source is asked at once. It takes the one place, so the main stream is not asked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-111
  pure def attached(s: State): State =
    { ...s, current: Waiting, sources: s.sources + 1, seen: { ...s.seen, open: 1, asked: true, mainAsked: false } }

  // Whatever ends the operator, the source is told to stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:248-259
  pure def stopped(s: State, phase: Phase): State = {
    val main = if (s.seen.main == Open) Cancelled else s.seen.main
    { ...letGo(s), seen: { ...letGo(s).seen, phase: phase, main: main, mainAsked: false } }
  }

  // `failStage(ex)` hands on the error that it was given.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999
  pure def failedWith(s: State, reason: Reason): State = {
    val over = stopped(s, Failed)
    { ...over, seen: { ...over.seen, reason: reason } }
  }

  // The place is free again: the main stream is asked, or the stream is over with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-245
  pure def removed(s: State): State =
    if (s.seen.main == Open) { ...letGo(s), seen: { ...letGo(s).seen, mainAsked: true } } else stopped(s, Completed)

  // The receiver waits for an element (`isAvailable(out)`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:217-224
  pure def isAsked(s: State): bool = s.requests > s.seen.got

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:88-94
  pure def emitted(s: State): State = { ...s, seen: { ...s.seen, got: s.seen.got + 1, last: s.sources } }

  // fraktor-added: the state behind an end of the main stream.
  pure def mainEnded(s: State): State = { ...s, seen: { ...s.seen, main: Ended, mainAsked: false } }

  // The main stream ends while no source has the place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  pure def completedAtOnce(s: State): State = {
    val over = stopped(mainEnded(s), Completed)
    { ...over, seen: { ...over.seen, atOnce: true } }
  }

  // The first demand of the receiver asks the main stream. A later one takes the element that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-125
  pure def pulled(s: State): State = match s.current {
    | NoSource => { ...s, seen: { ...s.seen, mainAsked: true } }
    | Waiting => s
    | Holding => { ...emitted(s), current: Waiting, seen: { ...emitted(s).seen, asked: true } }
    | HoldingLast => removed(emitted(s))
  }

  // fraktor-added: `stop`, in which the source of `s` that waits for its element was not told to stop.
  pure def keepsTheWaitingSource(s: State, stop: State): State =
    { ...stop, seen: { ...stop.seen, open: stop.seen.open + s.seen.open, asked: s.seen.asked } }

  // fraktor-added: the step to `target`, named `name`.
  action moves(target: State, name: Action): bool = all { state' = target, lastAction' = name }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:58-69
  action init: bool = moves(initial, Init)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-111
  action mainPush: bool = all { mainMayGive(state), state.sources < MAX_SOURCES, moves(attached(state), MainPush) }

  // The empty source takes no place, so the main stream is asked again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-154
  action mainPushEmpty: bool = all { mainMayGive(state), moves(state, MainPushEmpty) }

  // The main stream gives `Source.empty` and ends in the same step. No source is run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-154
  action mainPushEmptyLast: bool = all { mainMayGive(state), moves(completedAtOnce(state), MainPushEmptyLast) }

  // The next source fails while it is materialized.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-231
  action mainPushBroken: bool = all { mainMayGive(state), moves(failedWith(state, OfMaterialization), MainPushBroken) }

  // `flatMapConcat` is a `map` in front of the operator, and the function of the user throws. `Map` fails with
  // the exception that it has caught (`case Supervision.Stop => failStage(ex)`, `Ops.scala:75-78`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:119-134
  action mapFails: bool = all { mainMayGive(state), moves(failedWith(state, OfFunction), MapFails) }

  // The source is asked again as soon as its element is on its way.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-224
  action subPush: bool = all {
    state.seen.phase == Running, state.current == Waiting,
    moves(
      if (isAsked(state))
        { ...emitted(state), pushed: state.pushed + 1 }
      else
        { ...state, current: Holding, pushed: state.pushed + 1, seen: { ...state.seen, asked: false } },
      SubPush
    ),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:225-245
  action subFinish: bool = all {
    state.seen.phase == Running, Set(Waiting, Holding).contains(state.current),
    moves(
      if (state.current == Holding) { ...letGo(state), current: HoldingLast } else removed(state),
      SubFinish
    ),
  }

  // An element that waits for the receiver is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1725-1729
  action subFail: bool = all {
    state.seen.phase == Running, Set(Waiting, Holding).contains(state.current),
    moves(failedWith(state, OfSource), SubFail),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  action mainFinish: bool = all {
    mainIsOpen(state),
    moves(if (state.current == NoSource) completedAtOnce(state) else mainEnded(state), MainFinish),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:68-90
  action mainFail: bool = all { mainIsOpen(state), moves(failedWith(mainEnded(state), OfMain), MainFail) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:114-125
  action downstreamPull: bool = all {
    state.seen.phase == Running, not(isAsked(state)), state.requests < MAX_REQUESTS,
    moves(pulled({ ...state, requests: state.requests + 1 }), DownstreamPull),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:160-183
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
    mainPushBroken,
    mapFails,
    subPush,
    subFinish,
    subFail,
    mainFinish,
    mainFail,
    downstreamPull,
    downstreamCancel,
    idle,
  }

  // fraktor-added: the first demand of the receiver stays with the operator.
  action bugFirstDemandIsLost: bool = moves({ ...state, requests: 1 }, DownstreamPull)

  // fraktor-added: the operator has room for a second source.
  action bugAsksTheMainStreamForASecondSource: bool =
    moves({ ...attached(state), seen: { ...attached(state).seen, mainAsked: true } }, MainPush)

  // fraktor-added: the source is asked only when the receiver is, as `flatMapConcat` with a parallelism does.
  action bugDoesNotReadAhead: bool =
    moves({ ...emitted(state), pushed: state.pushed + 1, seen: { ...emitted(state).seen, asked: false } }, SubPush)

  // fraktor-added: nobody asks the main stream for the source behind the first one.
  action bugStopsBehindTheFirstSource: bool = moves(letGo(state), SubFinish)

  // fraktor-added: the last element of a source is lost with the source.
  action bugLosesTheLastElement: bool = moves(removed({ ...state, requests: 2 }), DownstreamPull)

  // fraktor-added: the failure of a source waits behind its element.
  action bugFailureWaitsBehindTheElement: bool = moves({ ...letGo(state), current: HoldingLast }, SubFail)

  // fraktor-added: the end of the main stream does not wait for the last source.
  action bugCompletesWithAnOpenSource: bool =
    moves({ ...stopped(mainEnded(state), Completed), current: state.current }, MainFinish)

  // fraktor-added: a failure of the main stream does not reach a source that waits for its element.
  action bugFailWithoutCancel: bool =
    moves(keepsTheWaitingSource(state, failedWith(mainEnded(state), OfMain)), MainFail)

  // fraktor-added: a cancellation does not reach a source that waits for its element.
  action bugLeaveWithoutCancel: bool =
    moves(keepsTheWaitingSource(state, stopped(state, Left)), DownstreamCancel)

  // fraktor-added: a source that cannot be materialized passes for an empty one.
  action bugBrokenSourceIsIgnored: bool = moves(state, MainPushBroken)

  // fraktor-added: an element for which the function fails passes for an empty source.
  action bugFailedFunctionIsIgnored: bool = moves(state, MapFails)

  // fraktor-added: an empty source keeps the main stream from being asked again.
  action bugEmptySourceTakesThePlace: bool =
    moves({ ...state, seen: { ...state.seen, mainAsked: false } }, MainPushEmpty)

  // fraktor-added: the operator runs `Source.empty` like any other source.
  action bugRunsTheEmptySource: bool = moves(stopped(mainEnded(state), Completed), MainPushEmptyLast)

  // fraktor-added: the receiver gets another error in place of the one of the main stream.
  action bugMainFailureIsSubstituted: bool = moves(failedWith(mainEnded(state), Substituted), MainFail)

  // fraktor-added: the receiver gets another error in place of the one that the function has thrown.
  action bugFunctionFailureIsSubstituted: bool = moves(failedWith(state, Substituted), MapFails)

  // fraktor-added: the receiver gets another error in place of the one of the inner source.
  action bugSourceFailureIsSubstituted: bool = moves(failedWith(state, Substituted), SubFail)

  // fraktor-added: the receiver gets another error in place of the one of the materialization.
  action bugMaterializationFailureIsSubstituted: bool = moves(failedWith(state, Substituted), MainPushBroken)

  // A source runs on exactly as long as it has the place and has not completed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-259
  val oneSourceRuns: bool =
    state.seen.open == (if (Set(Waiting, Holding).contains(state.current)) 1 else 0)

  // The next source is wanted exactly when the place is free and the receiver has asked once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-125
  val mainIsAskedWhenThePlaceIsFree: bool =
    mainIsOpen(state) implies (state.seen.mainAsked == (state.current == NoSource and state.requests > 0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:216-228
  val runningSourceIsAsked: bool = state.seen.asked == (state.current == Waiting)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1713-1730
  val noElementWithoutDemand: bool = state.seen.got <= state.requests

  // The element of a source never waits while the receiver wants one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:88-125
  val noDemandPassesAWaitingElement: bool =
    Set(Holding, HoldingLast).contains(state.current) implies not(isAsked(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-245
  val completesOnlyBehindTheLastSource: bool =
    state.seen.phase == Completed implies (state.seen.main == Ended and state.current == NoSource)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-259
  val endCancelsTheSource: bool = state.seen.phase != Running implies state.seen.open == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:68-158
  val failuresFailTheStream: bool =
    Set(MainPushBroken, MapFails, SubFail, MainFail).contains(lastAction) implies state.seen.phase == Failed

  // The receiver gets the error of the step that failed the stream, and none without a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:68-158
  val failuresKeepTheirInstance: bool = and {
    (state.seen.phase == Failed) == (state.seen.reason != NoFailure),
    state.seen.reason != Substituted,
    lastAction == MainFail implies state.seen.reason == OfMain,
    lastAction == MapFails implies state.seen.reason == OfFunction,
    lastAction == SubFail implies state.seen.reason == OfSource,
    lastAction == MainPushBroken implies state.seen.reason == OfMaterialization,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:126-154
  val emptySourceIsNotRun: bool = lastAction == MainPushEmptyLast implies state.seen.atOnce

  // Every element given by an inner source reaches the receiver or waits for it, unless failure or cancellation discards it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:88-94
  val noElementIsLost: bool =
    if (Set(Running, Completed).contains(state.seen.phase))
      state.seen.got + (if (Set(Holding, HoldingLast).contains(state.current)) 1 else 0) == state.pushed
    else
      state.seen.got <= state.pushed

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    oneSourceRuns,
    mainIsAskedWhenThePlaceIsFree,
    runningSourceIsAsked,
    noElementWithoutDemand,
    noDemandPassesAWaitingElement,
    completesOnlyBehindTheLastSource,
    endCancelsTheSource,
    failuresFailTheStream,
    failuresKeepTheirInstance,
    emptySourceIsNotRun,
    noElementIsLost,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:32-49
  run concatenatesTheSourcesTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subFinish).then(mainPushEmpty)
    .expect(state.seen.got == 1 and state.seen.mainAsked and invariant)
    .then(mainPush).then(downstreamPull).then(subPush).then(mainFinish)
    .expect(state.seen.phase == Running and state.seen.last == 2 and invariant)
    .then(subFinish)
    .expect(state.seen.phase == Completed and invariant)
    .then(idle)

  // The source gives an element that nobody has asked the operator for, and the next one waits behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:88-94
  run elementWaitsForTheReceiverTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subPush)
    .expect(state.seen.got == 1 and not(state.seen.asked) and invariant)
    .then(downstreamPull)
    .expect(state.seen.got == 2 and state.seen.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:88-94
  run lastElementWaitsForTheReceiverTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(subFinish)
    .expect(state.seen.open == 0 and not(state.seen.mainAsked) and invariant)
    .then(downstreamPull)
    .expect(state.seen.got == 2 and state.seen.mainAsked and invariant)

  // The main stream is over before the last element is taken.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:233-245
  run lastElementCompletesTheStreamTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(mainFinish).then(subFinish)
    .expect(state.seen.phase == Running and invariant)
    .then(downstreamPull)
    .expect(state.seen.phase == Completed and state.seen.got == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:68-90
  run mainFailureCancelsTheSourceTest = init
    .then(downstreamPull).then(mainPush).then(mainFail)
    .expect(state.seen.phase == Failed and state.seen.reason == OfMain and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:119-134
  run failedFunctionFailsTheStreamTest = init
    .then(downstreamPull).then(mapFails)
    .expect(state.seen.phase == Failed and state.seen.reason == OfFunction and state.seen.main == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:214-231
  run brokenSourceFailsTheStreamTest = init
    .then(downstreamPull).then(mainPushBroken)
    .expect(state.seen.phase == Failed and state.seen.reason == OfMaterialization and state.seen.main == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:136-158
  run failedSourceFailsTheStreamTest = init
    .then(downstreamPull).then(mainPush).then(subFail)
    .expect(state.seen.phase == Failed and state.seen.reason == OfSource and state.seen.main == Cancelled and invariant)

  // The element that waits for the receiver is lost with the source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1725-1729
  run failurePassesTheWaitingElementTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(mainFinish).then(subFail)
    .expect(state.seen.phase == Failed and state.seen.reason == OfSource and state.seen.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:160-183
  run cancellationReachesTheSourceTest = init
    .then(downstreamPull).then(mainPush).then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.open == 0 and state.seen.main == Cancelled and invariant)

  // fraktor-added: the same for a source whose element waits for the receiver.
  run cancellationReachesAHoldingSourceTest = init
    .then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.open == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala:212-227
  run earlyCancellationReachesTheMainStreamTest = init
    .then(downstreamCancel)
    .expect(state.seen.phase == Left and state.seen.main == Cancelled and invariant)

  // The receiver has not asked for anything yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:113-113
  run emptyMainStreamCompletesAtOnceTest = init
    .then(mainFinish)
    .expect(state.seen.phase == Completed and state.seen.atOnce and invariant)

  // The first and only source is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:107-154
  run onlyAnEmptySourceTest = init
    .then(downstreamPull).then(mainPushEmptyLast)
    .expect(state.seen.phase == Completed and state.seen.atOnce and invariant)

  // fraktor-added: the first demand of the receiver asks the main stream.
  run bugFirstDemandIsLostTest = init.then(bugFirstDemandIsLost)
    .expect(not(mainIsAskedWhenThePlaceIsFree) and not(invariant))

  // fraktor-added: one source runs at a time.
  run bugAsksTheMainStreamForASecondSourceTest = init.then(downstreamPull).then(bugAsksTheMainStreamForASecondSource)
    .expect(not(mainIsAskedWhenThePlaceIsFree) and not(invariant))

  // fraktor-added: the source is asked again at once.
  run bugDoesNotReadAheadTest = init.then(downstreamPull).then(mainPush).then(bugDoesNotReadAhead)
    .expect(not(runningSourceIsAsked) and not(invariant))

  // fraktor-added: the end of a source asks the main stream.
  run bugStopsBehindTheFirstSourceTest = init.then(downstreamPull).then(mainPush).then(bugStopsBehindTheFirstSource)
    .expect(not(mainIsAskedWhenThePlaceIsFree) and not(invariant))

  // fraktor-added: the last element reaches the receiver.
  run bugLosesTheLastElementTest = init.then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(subFinish).then(bugLosesTheLastElement)
    .expect(not(noElementIsLost) and not(invariant))

  // fraktor-added: the failure of a source passes its element.
  run bugFailureWaitsBehindTheElementTest = init.then(downstreamPull).then(mainPush).then(subPush).then(subPush).then(bugFailureWaitsBehindTheElement)
    .expect(not(failuresFailTheStream) and not(invariant))

  // fraktor-added: the stream goes on until the last source is over.
  run bugCompletesWithAnOpenSourceTest = init.then(downstreamPull).then(mainPush).then(bugCompletesWithAnOpenSource)
    .expect(not(completesOnlyBehindTheLastSource) and not(invariant))

  // fraktor-added: a source that waits for its element is told of the failure at once.
  run bugFailWithoutCancelTest = init.then(downstreamPull).then(mainPush).then(bugFailWithoutCancel)
    .expect(not(endCancelsTheSource) and not(invariant))

  // fraktor-added: a source that waits for its element is told of the cancellation at once.
  run bugLeaveWithoutCancelTest = init.then(downstreamPull).then(mainPush).then(bugLeaveWithoutCancel)
    .expect(not(endCancelsTheSource) and not(invariant))

  // fraktor-added: a source that cannot be materialized fails the stream.
  run bugBrokenSourceIsIgnoredTest = init.then(downstreamPull).then(bugBrokenSourceIsIgnored)
    .expect(not(failuresFailTheStream) and not(invariant))

  // fraktor-added: a failure of the function fails the stream.
  run bugFailedFunctionIsIgnoredTest = init.then(downstreamPull).then(bugFailedFunctionIsIgnored)
    .expect(not(failuresFailTheStream) and not(invariant))

  // fraktor-added: an empty source is followed by the next one.
  run bugEmptySourceTakesThePlaceTest = init.then(downstreamPull).then(bugEmptySourceTakesThePlace)
    .expect(not(mainIsAskedWhenThePlaceIsFree) and not(invariant))

  // fraktor-added: the stream is over in the step of the empty source.
  run bugRunsTheEmptySourceTest = init.then(downstreamPull).then(bugRunsTheEmptySource)
    .expect(not(emptySourceIsNotRun) and not(invariant))

  // fraktor-added: the error of the main stream reaches the receiver as it is.
  run bugMainFailureIsSubstitutedTest = init.then(downstreamPull).then(mainPush).then(bugMainFailureIsSubstituted)
    .expect(not(failuresKeepTheirInstance) and not(invariant))

  // fraktor-added: the error of the function reaches the receiver as it is.
  run bugFunctionFailureIsSubstitutedTest = init.then(downstreamPull).then(bugFunctionFailureIsSubstituted)
    .expect(not(failuresKeepTheirInstance) and not(invariant))

  // fraktor-added: the error of an inner source reaches the receiver as it is.
  run bugSourceFailureIsSubstitutedTest = init.then(downstreamPull).then(mainPush).then(bugSourceFailureIsSubstituted)
    .expect(not(failuresKeepTheirInstance) and not(invariant))

  // fraktor-added: the error of the materialization reaches the receiver as it is.
  run bugMaterializationFailureIsSubstitutedTest = init
    .then(downstreamPull).then(bugMaterializationFailureIsSubstituted)
    .expect(not(failuresKeepTheirInstance) and not(invariant))
}
