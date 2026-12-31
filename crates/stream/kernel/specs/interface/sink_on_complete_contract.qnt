// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a caller of `Sink.onComplete` sees: the stages that run, the calls of the callback, and what the
// interpreter logs when the callback throws.
//
// The callback has a stage of its own in front of `Sink.ignore`. It runs before that stage ends, so a callback
// that throws at the end of the upstream fails the stage, and `postStop` calls it once more with the abrupt
// termination.
//
// The sender runs in the same interpreter as the sink. Behind a publisher a shutdown fails the input boundary
// first (`ActorGraphInterpreter.scala:887-906`), so it reaches the sink as `upstreamFails`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:560-600, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-472, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-512, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:31-105, stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:148-187
// Differences: none.
module sink_on_complete_contract {
  // fraktor-added: bound of elements emitted in one run of the model.
  pure val MAX_ELEMENTS = 2

  // fraktor-added: what the callback of the user does. `ThrowsOnce` returns from its second call.
  type Callback = Returns | ThrowsOnce | Throws

  // The stages of the sink: `via(newOnCompleteStage()).to(Sink.ignore)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:599
  type Stages = CallbackThenIgnore | OtherStages

  // How the stream stands: the sender is asked for an element, or it has completed or failed, or the
  // materializer was shut down before that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  type Upstream = Asked | Completed | Failed | Aborted

  // One call of the callback, with its argument: `Success(Done)`, `Failure(cause)` with the cause of the
  // sender, or `Failure(AbruptStageTerminationException)`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  type Call = NotCalled | WithSuccess | WithCause | WithAbruptTermination

  // fraktor-added: single state record. `first` and `second` are the calls of the callback, `stageError` says
  // that a failure of the stage was logged, and `stopError` that a failure of its `postStop` was.
  type State = {
    callback: Callback,
    stages: Stages,
    given: int,
    upstream: Upstream,
    first: Call,
    second: Call,
    stageError: bool,
    stopError: bool,
  }

  // fraktor-added: action recorded for each replay step.
  type Action =
    | Begin({ callback: Callback })
    | Give
    | UpstreamCompletes
    | UpstreamFails
    | MaterializerShutsDown

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: records the last action taken for MBT replay.
  var lastAction: Action

  // `Sink.ignore` asks when it starts, and the stage of the callback passes that on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:574-576
  pure def initialState(callback: Callback): State = {
    callback: callback,
    stages: CallbackThenIgnore,
    given: 0,
    upstream: Asked,
    first: NotCalled,
    second: NotCalled,
    stageError: false,
    stopError: false,
  }

  // The handler calls the callback before it ends the stage. When the callback throws, the interpreter logs
  // the error and fails the stage, and `postStop` finds that no completion was signalled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  pure def endedByUpstream(s: State, upstream: Upstream, call: Call): State = {
    val threw = s.callback != Returns
    {
      ...s,
      upstream: upstream,
      first: call,
      second: if (threw) WithAbruptTermination else NotCalled,
      stageError: threw,
      stopError: s.callback == Throws,
    }
  }

  // `postStop` alone calls the callback, and `finalizeStage` logs what it throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
  pure def endedAbruptly(s: State): State =
    { ...s, upstream: Aborted, first: WithAbruptTermination, stopError: s.callback != Returns }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:560-600
  action begin(callback: Callback): bool = all {
    state' = initialState(callback),
    lastAction' = Begin({ callback: callback }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:560-600
  action init: bool = {
    nondet callback = Set(Returns, ThrowsOnce, Throws).oneOf()
    begin(callback)
  }

  // An element is dropped, and the next one asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:574
  action give: bool = all {
    state.upstream == Asked,
    state.given < MAX_ELEMENTS,
    state' = { ...state, given: state.given + 1 },
    lastAction' = Give,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:584-588
  action upstreamCompletes: bool = all {
    state.upstream == Asked,
    state' = endedByUpstream(state, Completed, WithSuccess),
    lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-582
  action upstreamFails: bool = all {
    state.upstream == Asked,
    state' = endedByUpstream(state, Failed, WithCause),
    lastAction' = UpstreamFails,
  }

  // A stream that has ended has no stage left that a shutdown could stop.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:590-592
  action materializerShutsDown: bool = all {
    state' = if (state.upstream == Asked) endedAbruptly(state) else state,
    lastAction' = MaterializerShutsDown,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { give, upstreamCompletes, upstreamFails, materializerShutsDown }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:599
  val callbackRunsInFrontOfIgnore: bool = state.stages == CallbackThenIgnore

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  val firstCallTellsTheEnd: bool = match state.upstream {
    | Asked => state.first == NotCalled
    | Completed => state.first == WithSuccess
    | Failed => state.first == WithCause
    | Aborted => state.first == WithAbruptTermination
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:45-66
  val callbackThatReturnsIsCalledOnce: bool =
    state.callback == Returns implies (state.second == NotCalled and not(state.stageError) and not(state.stopError))

  // A call counts only once it has returned, so the failed one is followed by the abrupt termination.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  val callbackThatThrowsHearsOfTheAbruptEnd: bool =
    (state.callback != Returns and (state.upstream == Completed or state.upstream == Failed)) implies
      state.second == WithAbruptTermination

  // There is a second call exactly when the first one has failed the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-472
  val failedStageIsLogged: bool = state.stageError iff state.second != NotCalled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
  val failureOfPostStopIsLogged: bool = and {
    (state.callback == Throws and state.upstream != Asked) implies state.stopError,
    (state.callback == ThrowsOnce and state.second != NotCalled) implies not(state.stopError),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:560-600
  val invariant: bool = and {
    callbackRunsInFrontOfIgnore,
    firstCallTellsTheEnd,
    callbackThatReturnsIsCalledOnce,
    callbackThatThrowsHearsOfTheAbruptEnd,
    failedStageIsLogged,
    failureOfPostStopIsLogged,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:33-43
  run normalCompletionTest = begin(Returns)
    .then(give).expect(state.first == NotCalled and invariant)
    .then(upstreamCompletes)
    .then(materializerShutsDown)
    .expect(state.first == WithSuccess and state.second == NotCalled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:45-55
  run firstErrorTest = begin(Returns)
    .then(upstreamFails)
    .then(materializerShutsDown)
    .expect(state.first == WithCause and state.second == NotCalled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:57-66
  run emptyStreamTest = begin(Returns)
    .then(upstreamCompletes)
    .then(materializerShutsDown)
    .expect(state.first == WithSuccess and state.second == NotCalled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala:148-187
  run abruptTerminationTest = begin(Returns)
    .then(give)
    .then(materializerShutsDown)
    .then(materializerShutsDown)
    .expect(state.first == WithAbruptTermination and state.second == NotCalled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:584-592
  run callbackThrowsAtCompletionTest = begin(Throws)
    .then(give)
    .then(upstreamCompletes)
    .then(materializerShutsDown)
    .expect(state.first == WithSuccess and state.second == WithAbruptTermination and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  run callbackThrowsAtFailureTest = begin(Throws)
    .then(upstreamFails)
    .then(materializerShutsDown)
    .expect(state.first == WithCause and state.second == WithAbruptTermination and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:584-592
  run callbackThrowsOnceAtCompletionTest = begin(ThrowsOnce)
    .then(upstreamCompletes)
    .expect(state.stageError and not(state.stopError) and state.second == WithAbruptTermination and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:578-592
  run callbackThrowsOnceAtFailureTest = begin(ThrowsOnce)
    .then(upstreamFails)
    .expect(state.stageError and not(state.stopError) and state.second == WithAbruptTermination and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:860-868
  run callbackThrowsAtAbruptTerminationTest = begin(Throws)
    .then(give)
    .then(materializerShutsDown)
    .then(materializerShutsDown)
    .expect(state.first == WithAbruptTermination and state.second == NotCalled and state.stopError and invariant)
}
