// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a stage has told, settled and released once it has stopped, also when the code of the user panics in a call of
// that stage. Each run has one stage: one that waits for `invokeWithFeedback`, `Sink.actorRefWithBackpressure`,
// `Sink.actorRef`, or `Source.actorRef` with a full buffer and no demand.
//
// A `tell`, a log and the listener of a promise run no code of the user on the thread of a stage in Pekko. Where one
// of them does, its panic stands for the end of the call at that line, and the next lines do not run. The order of the
// lines says what is left to do: `postStop` reads `completionSignalled`, every promise still fails, and every element
// still goes.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1678, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:48-111, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:41-80, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:98-178
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSinkSpec.scala:110-156, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSinkSpec.scala:218-260, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSourceSpec.scala:51-67, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:145-154
// Differences: none.
module stage_stop_order_contract {
  // The size of the buffer of the source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:60-63
  pure val BUFFER = 2

  // fraktor-added: bound of the elements and of the invocations in one run of the model.
  pure val MAX_TAKEN = 4

  // fraktor-added: the stage of a run.
  type Stage = Waiting | AcknowledgedSink | PlainSink | DropHeadSource | DropTailSource | DropBufferSource

  // What the target of a sink heard of the end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:107-111
  type LastWord = Nothing | Completion | CompletionThenFailure

  // `isBrittle` says that the code of the user panics: the target of a sink at the completion message, each listener of
  // a promise, or the one that reads the log of an overflow. `held` counts the elements in the buffer, and `errors` the
  // different errors of the promises. `settledEarly` counts the promises that were settled when the stage actor stopped.
  // fraktor-added: what a replay compares, apart from `isReady`, `isEnding` and `held`.
  type State = {
    stage: Stage, isBrittle: bool, isRunning: bool, isReady: bool, isEnding: bool,
    taken: int, held: int, told: int, released: int, lastWord: LastWord,
    invoked: int, pending: int, woken: int, errors: int, settledEarly: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Begin({ stage: Stage, isBrittle: bool }) | Invoke | Stop | Take | Acknowledge | Finish | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // A sink with backpressure waits for the answer to its first message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:70-75
  pure def started(stage: Stage, isBrittle: bool): State = {
    stage: stage, isBrittle: isBrittle, isRunning: true, isReady: false, isEnding: false,
    taken: 0, held: 0, told: 0, released: 0, lastWord: Nothing,
    invoked: 0, pending: 0, woken: 0, errors: 0, settledEarly: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:127-152
  pure def isSource(stage: Stage): bool =
    stage == DropHeadSource or stage == DropTailSource or stage == DropBufferSource

  // The number of elements that the strategy takes out of the full buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:129-152
  pure def dropped(stage: Stage): int = if (stage == DropBufferSource) BUFFER else 1

  // The stage actor stops, and then one exception fails every promise that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1667
  pure def stopped(s: State, errors: int, woken: int, settledEarly: int): State =
    { ...s, isRunning: false, pending: 0, errors: errors, woken: woken, settledEarly: settledEarly }

  // fraktor-added: the number of errors when all promises share one.
  pure def sharedError(s: State): int = if (s.pending == 0) 0 else 1

  // The sink ends with `word`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:81-85
  pure def finished(s: State, word: LastWord): State = { ...s, isRunning: false, isReady: false, lastWord: word }

  // `completionSignalled` is still false when the `tell` of the message does not return, so `postStop` tells of the
  // abrupt end. The plain sink sets it first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:107-111
  pure def wordOfTheEnd(s: State): LastWord =
    if (s.stage == AcknowledgedSink and s.isBrittle) CompletionThenFailure else Completion

  // fraktor-added: starts one stage.
  action begin(stage: Stage, isBrittle: bool): bool = all {
    state' = started(stage, isBrittle),
    lastAction' = Begin({ stage: stage, isBrittle: isBrittle }),
  }

  // fraktor-added: every stage that the model knows.
  action init: bool = {
    nondet stage =
      Set(Waiting, AcknowledgedSink, PlainSink, DropHeadSource, DropTailSource, DropBufferSource).oneOf()
    nondet isBrittle = Set(true, false).oneOf()
    begin(stage, isBrittle)
  }

  // A call of `invokeWithFeedback` whose event the stage does not run before it stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1483-1506
  action invoke: bool = all {
    state.isRunning, state.stage == Waiting, state.invoked < MAX_TAKEN,
    state' = { ...state, invoked: state.invoked + 1, pending: state.pending + 1 },
    lastAction' = Invoke,
  }

  // fraktor-added: the stage with the promises stops and leaves `after`.
  action stopWith(after: State): bool = all {
    state.isRunning, state.stage == Waiting,
    state' = after,
    lastAction' = Stop,
  }

  // Every listener hears of its promise, also behind one that panics.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1667
  action stop: bool = stopWith(stopped(state, sharedError(state), state.pending, 0))

  // The sink gets an element while the target owes an answer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:87-94
  action takeIntoTheBuffer: bool = all {
    state.isRunning, state.stage == AcknowledgedSink, not(state.isReady), not(state.isEnding), state.taken < MAX_TAKEN,
    state' = { ...state, taken: state.taken + 1, held: state.held + 1 },
    lastAction' = Take,
  }

  // The sink passes its element on at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:87-94
  action passToTheTarget: bool = all {
    state.isRunning, state.taken < MAX_TAKEN, not(state.isEnding),
    state.stage == PlainSink or (state.stage == AcknowledgedSink and state.isReady),
    state' = { ...state, taken: state.taken + 1, told: state.told + 1, isReady: false },
    lastAction' = Take,
  }

  // The buffer of the source has room.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:124-126
  action enqueue: bool = all {
    state.isRunning, isSource(state.stage), state.held < BUFFER,
    state' = { ...state, taken: state.taken + 1, held: state.held + 1 },
    lastAction' = Take,
  }

  // The buffer is full, and the strategy makes room for the new element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:127-152
  action overflow: bool = all {
    state.isRunning, isSource(state.stage), state.held == BUFFER, state.taken < MAX_TAKEN, not(state.isBrittle),
    state' = {
      ...state, taken: state.taken + 1, held: BUFFER - dropped(state.stage) + 1,
      released: state.released + dropped(state.stage),
    },
    lastAction' = Take,
  }

  // The log of the overflow comes before any change of the buffer. Its panic fails the stage, which then holds the
  // buffered elements and the new one. `released` of them go without harm.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:129-136
  action breakInTheLog(released: int): bool = all {
    state.isRunning, isSource(state.stage), state.held == BUFFER, state.isBrittle,
    state' = { ...state, taken: state.taken + 1, held: 0, released: state.released + released, isRunning: false },
    lastAction' = Take,
  }

  // The element that the sink sends next, or the end once its buffer is empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-68
  action acknowledge: bool = all {
    state.isRunning, state.stage == AcknowledgedSink, not(state.isReady),
    state' =
      if (state.held > 0) { ...state, held: state.held - 1, told: state.told + 1 }
      else if (state.isEnding) finished(state, wordOfTheEnd(state))
      else { ...state, isReady: true },
    lastAction' = Acknowledge,
  }

  // fraktor-added: the upstream of a sink with nothing in its buffer ends, and the target hears `word`.
  action finishWith(word: LastWord): bool = all {
    state.isRunning, state.stage == AcknowledgedSink or state.stage == PlainSink, not(state.isEnding), state.held == 0,
    state' = finished(state, word),
    lastAction' = Finish,
  }

  // The sink first sends what its buffer holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:96-99
  action finishLater: bool = all {
    state.isRunning, state.stage == AcknowledgedSink, not(state.isEnding), state.held > 0,
    state' = { ...state, isEnding: true },
    lastAction' = Finish,
  }

  // fraktor-added: an element arrives.
  action take: bool = any { takeIntoTheBuffer, passToTheTarget, enqueue, overflow, breakInTheLog(BUFFER + 1) }

  // The upstream of the sink ends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:96-99
  action finish: bool = any { finishWith(wordOfTheEnd(state)), finishLater }

  // fraktor-added: terminal stutter once the stage has stopped or the source has had all its elements.
  action idle: bool = all {
    not(state.isRunning) or state.taken == MAX_TAKEN,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { invoke, stop, take, acknowledge, finish, idle }

  // fraktor-added: negative control, the promises fail before the stage actor stops (#4224).
  action mutantPromisesFailFirst: bool = stopWith(stopped(state, sharedError(state), state.pending, state.pending))

  // fraktor-added: negative control, each promise fails with an error of its own (#4224).
  action mutantErrorForEachPromise: bool = stopWith(stopped(state, state.pending, state.pending, 0))

  // fraktor-added: negative control, the first listener that panics ends the round (#4224).
  action mutantListenerEndsTheRound: bool = stopWith(stopped(state, sharedError(state), 1, 0))

  // fraktor-added: negative control, the sink with backpressure sets its flag before it sends the message (#4224).
  action mutantFlagBeforeTheMessage: bool = finishWith(Completion)

  // fraktor-added: negative control, the plain sink sets its flag behind the message.
  action mutantPlainFlagBehindTheMessage: bool = finishWith(CompletionThenFailure)

  // fraktor-added: negative control, the new element goes while the panic of the log unwinds (#4224).
  action mutantNewElementMeetsThePanic: bool = breakInTheLog(BUFFER)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1655-1658
  val theStageActorStopsFirst: bool = state.settledEarly == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1662-1665
  val thePromisesShareOneError: bool = state.errors <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1662-1665
  val everyListenerHears: bool = not(state.isRunning) implies (state.pending == 0 and state.woken == state.invoked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:107-111
  val theTargetHearsOfTheEnd: bool =
    (not(state.isRunning) and (state.stage == AcknowledgedSink or state.stage == PlainSink))
      implies state.lastWord == wordOfTheEnd(state)

  // The garbage collector takes what no one holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:127-152
  val noElementIsLost: bool = state.taken == state.held + state.told + state.released

  // fraktor-added: what holds in every state.
  val invariant: bool = and {
    theStageActorStopsFirst, thePromisesShareOneError, everyListenerHears, theTargetHearsOfTheEnd, noElementIsLost,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1667
  run thePromisesFailTogetherTest = begin(Waiting, false)
    .then(invoke).then(invoke).then(stop)
    .expect(state.errors == 1 and state.woken == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1662-1665
  run everyListenerHearsBehindAPanicTest = begin(Waiting, true)
    .then(3.reps(_ => invoke)).then(stop)
    .expect(state.errors == 1 and state.woken == 3 and invariant)

  // No exception is made for a stage that waits for nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1662-1663
  run aStageWithoutPromisesStopsTest = begin(Waiting, false)
    .then(stop).expect(state.errors == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:81-85
  run theSinkEndsAfterItsLastElementTest = begin(AcknowledgedSink, false)
    .then(acknowledge).then(take).then(finish)
    .expect(state.told == 1 and state.lastWord == Completion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:107-111
  run theTargetHearsOfTheAbruptEndTest = begin(AcknowledgedSink, true)
    .then(acknowledge).then(take).then(finish)
    .expect(state.told == 1 and state.lastWord == CompletionThenFailure and invariant)

  // The sink sends its buffer, and the answer to the last element ends it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-68
  run theTargetHearsOfTheAbruptEndBehindTheBufferTest = begin(AcknowledgedSink, true)
    .then(take).then(take).then(finish).expect(state.isRunning and invariant)
    .then(acknowledge).then(acknowledge).expect(state.told == 2 and state.isRunning and invariant)
    .then(acknowledge).expect(state.lastWord == CompletionThenFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:76-80
  run thePlainSinkTellsNothingMoreTest = begin(PlainSink, true)
    .then(take).then(finish).expect(state.told == 1 and state.lastWord == Completion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:129-136
  run theHeadMakesRoomTest = begin(DropHeadSource, false)
    .then(3.reps(_ => take)).expect(state.released == 1 and state.held == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152
  run theBufferMakesRoomTest = begin(DropBufferSource, false)
    .then(4.reps(_ => take)).expect(state.released == 2 and state.held == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:129-136
  run everyElementGoesBehindThePanicOfTheLogTest = begin(DropHeadSource, true)
    .then(3.reps(_ => take)).expect(state.released == 3 and not(state.isRunning) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:137-144
  run everyElementGoesWithTheTailTest = begin(DropTailSource, true)
    .then(3.reps(_ => take)).expect(state.released == 3 and not(state.isRunning) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-152
  run everyElementGoesWithTheBufferTest = begin(DropBufferSource, true)
    .then(3.reps(_ => take)).expect(state.released == 3 and not(state.isRunning) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantPromisesFailFirstTest = begin(Waiting, false)
    .then(invoke).then(invoke).then(mutantPromisesFailFirst).expect(not(theStageActorStopsFirst))

  // fraktor-added: the negative control breaks the invariant.
  run mutantErrorForEachPromiseTest = begin(Waiting, false)
    .then(invoke).then(invoke).then(mutantErrorForEachPromise).expect(not(thePromisesShareOneError))

  // fraktor-added: the negative control breaks the invariant.
  run mutantListenerEndsTheRoundTest = begin(Waiting, true)
    .then(invoke).then(invoke).then(mutantListenerEndsTheRound).expect(not(everyListenerHears))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFlagBeforeTheMessageTest = begin(AcknowledgedSink, true)
    .then(acknowledge).then(mutantFlagBeforeTheMessage).expect(not(theTargetHearsOfTheEnd))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPlainFlagBehindTheMessageTest = begin(PlainSink, true)
    .then(mutantPlainFlagBehindTheMessage).expect(not(theTargetHearsOfTheEnd))

  // fraktor-added: the negative control breaks the invariant.
  run mutantNewElementMeetsThePanicTest = begin(DropHeadSource, true)
    .then(take).then(take).then(mutantNewElementMeetsThePanic).expect(not(noElementIsLost))
}
