// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the upstream of `Sink.source` and the receivers of the materialized `Source` see.
//
// The first receiver decides when the upstream is asked, and an end on either side reaches the other one. A
// second receiver is refused. The subscription timeout looks at a source that nobody has pulled: by its mode it
// closes the source, only warns, or does nothing. It does not close a source that already has its receiver.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:38-121, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:895-977, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1784-1868, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:311-324
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:31-85
// Differences: none.
module source_sink_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:82-93
  type TimeoutMode = Cancels | Warns | DoesNothing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:96-114
  type Upstream = Unasked | Asked | Completed | Broken | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:949-971
  type Receiver = Absent | Resting | Asking | Finished | Failed | TimedOut | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:954-955
  type Second = NotTried | Refused | Served

  // `warnings` counts the logged warnings, and `timeIsUp` says that the subscription timeout has passed.
  // fraktor-added: one record for the two neighbours of the stage.
  type State = {
    mode: TimeoutMode,
    upstream: Upstream,
    receiver: Receiver,
    second: Second,
    got: int,
    timeIsUp: bool,
    warnings: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ mode: TimeoutMode })
    | Subscribe
    | SubscribeAgain
    | ReceiverAsks
    | ReceiverLeaves
    | UpstreamGives
    | UpstreamCompletes
    | UpstreamBreaks
    | TimeRunsOut

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The stage does not pull before the source is pulled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:70-75
  pure def begun(mode: TimeoutMode): State = {
    mode: mode,
    upstream: Unasked,
    receiver: Absent,
    second: NotTried,
    got: 0,
    timeIsUp: false,
    warnings: 0,
  }

  // fraktor-added: the upstream has neither ended nor been cancelled, so the stage runs.
  pure def isRunning(s: State): bool = s.upstream == Unasked or s.upstream == Asked

  // fraktor-added: the receiver has not seen an end.
  pure def isReceiving(s: State): bool = s.receiver == Resting or s.receiver == Asking

  // fraktor-added: no demand has reached the stage, so its timer still runs.
  pure def isUnused(s: State): bool = s.got == 0 and (s.receiver == Absent or s.receiver == Resting)

  // A source that has ended before its materialization keeps its end for the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:949-958
  pure def subscribed(s: State): State = {
    ...s,
    receiver: match s.upstream {
      | Completed => Finished
      | Broken => Failed
      | Cancelled => TimedOut
      | _ => Resting
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:954-955
  pure def subscribedAgain(s: State): State = { ...s, second: Refused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:61-66
  pure def asked(s: State): State = { ...s, upstream: Asked, receiver: Asking }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:111-114
  pure def left(s: State): State = { ...s, upstream: Cancelled, receiver: Left }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:96
  pure def given(s: State): State = { ...s, upstream: Unasked, receiver: Resting, got: s.got + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:99-104
  pure def completed(s: State): State =
    { ...s, upstream: Completed, receiver: if (s.receiver == Absent) Absent else Finished }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:106-109
  pure def broken(s: State): State =
    { ...s, upstream: Broken, receiver: if (s.receiver == Absent) Absent else Failed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:77-94
  pure def timedOut(before: State): State = {
    val s = { ...before, timeIsUp: true }
    if (not(isRunning(s)) or not(isUnused(s))) s
    else match s.mode {
      | Cancels => if (s.receiver == Absent) { ...s, upstream: Cancelled } else s
      | Warns => { ...s, warnings: s.warnings + 1 }
      | DoesNothing => s
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:70-75
  action begin(mode: TimeoutMode): bool = all {
    state' = begun(mode),
    lastAction' = Begin({ mode: mode }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:82-93
  action init: bool = {
    nondet mode = Set(Cancels, Warns, DoesNothing).oneOf()
    begin(mode)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:960-967
  action subscribe: bool = all {
    state.receiver == Absent,
    state' = subscribed(state),
    lastAction' = Subscribe,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:972-973
  action subscribeAgain: bool = all {
    isReceiving(state) or state.receiver == Left,
    state.second == NotTried,
    state' = subscribedAgain(state),
    lastAction' = SubscribeAgain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:969
  action receiverAsks: bool = all {
    state.receiver == Resting,
    state' = asked(state),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:970
  action receiverLeaves: bool = all {
    isReceiving(state),
    state' = left(state),
    lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:96
  action upstreamGives: bool = all {
    state.upstream == Asked,
    state.got < MAX_ELEMENTS,
    state' = given(state),
    lastAction' = UpstreamGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:99-104
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = completed(state),
    lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:106-109
  action upstreamBreaks: bool = all {
    isRunning(state),
    state' = broken(state),
    lastAction' = UpstreamBreaks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:74
  action timeRunsOut: bool = all {
    not(state.timeIsUp),
    state' = timedOut(state),
    lastAction' = TimeRunsOut,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    subscribe, subscribeAgain, receiverAsks, receiverLeaves, upstreamGives, upstreamCompletes, upstreamBreaks,
    timeRunsOut,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:70-78
  val onlyTheReceiverAsks: bool = (state.upstream == Asked) iff (state.receiver == Asking)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:31-39
  val theEndReachesTheReceiver: bool = and {
    (state.upstream == Completed and state.receiver != Absent) implies state.receiver == Finished,
    (state.upstream == Broken and state.receiver != Absent) implies state.receiver == Failed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:41-50
  val aLeaverCancels: bool = state.receiver == Left implies state.upstream == Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:52-68
  val anUnusedSourceTimesOut: bool = (state.mode == Cancels and state.timeIsUp and state.receiver == Absent) implies
    not(isRunning(state))

  // The timeout cancels nothing in the other modes, and never a stream with a receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:933-937
  val onlyAnUnusedSourceTimesOut: bool = and {
    state.receiver == TimedOut implies state.mode == Cancels and state.timeIsUp and state.got == 0,
    (state.upstream == Cancelled and state.receiver != Left) implies state.mode == Cancels and state.timeIsUp,
    isReceiving(state) implies isRunning(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:87-93
  val onlyWarnsWarns: bool = state.warnings > 0 implies state.mode == Warns and state.timeIsUp and state.warnings == 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:312-313
  val onlyOneReceiver: bool = state.second != Served

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:38-121
  val invariant: bool = and {
    onlyTheReceiverAsks,
    theEndReachesTheReceiver,
    aLeaverCancels,
    anUnusedSourceTimesOut,
    onlyAnUnusedSourceTimesOut,
    onlyWarnsWarns,
    onlyOneReceiver,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:31-34
  run elementsReachTheReceiverTest = begin(Cancels)
    .expect(state.upstream == Unasked and invariant)
    .then(subscribe).expect(state.upstream == Unasked and invariant)
    .then(receiverAsks).then(upstreamGives).then(receiverAsks).then(upstreamGives)
    .expect(state.got == 2 and state.upstream == Unasked and invariant)
    .then(upstreamCompletes).expect(state.receiver == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:36-39
  run completionWaitsForTheReceiverTest = begin(Cancels)
    .then(upstreamCompletes).expect(state.receiver == Absent and invariant)
    .then(timeRunsOut).then(subscribe).expect(state.receiver == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:41-50
  run aLeaverCancelsTheUpstreamTest = begin(Cancels)
    .then(subscribe).then(receiverLeaves)
    .expect(state.upstream == Cancelled and state.receiver == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:111-114
  run aLeaverWithADemandCancelsTheUpstreamTest = begin(Cancels)
    .then(subscribe).then(receiverAsks).then(upstreamGives).then(receiverAsks).then(receiverLeaves)
    .expect(state.upstream == Cancelled and state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala:52-68
  run anUnusedSourceTimesOutTest = begin(Cancels)
    .then(timeRunsOut).expect(state.upstream == Cancelled and state.receiver == Absent and invariant)
    .then(subscribe).expect(state.receiver == TimedOut and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:933-937
  run aMaterializedSourceOutlivesTheTimeoutTest = begin(Cancels)
    .then(subscribe).then(timeRunsOut).expect(state.receiver == Resting and invariant)
    .then(receiverAsks).then(upstreamGives).expect(state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:63
  run aDemandStopsTheTimerTest = begin(Warns)
    .then(subscribe).then(receiverAsks).then(timeRunsOut)
    .expect(state.warnings == 0 and state.receiver == Asking and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:89-92
  run aWarningKeepsTheSourceTest = begin(Warns)
    .then(timeRunsOut).expect(state.warnings == 1 and state.upstream == Unasked and invariant)
    .then(subscribe).then(receiverAsks).then(upstreamGives).expect(state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:87-88
  run theTimeoutCanDoNothingTest = begin(DoesNothing)
    .then(timeRunsOut).expect(state.warnings == 0 and state.upstream == Unasked and invariant)
    .then(subscribe).then(receiverAsks).expect(state.upstream == Asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:106-109
  run aFailureReachesTheReceiverTest = begin(Cancels)
    .then(subscribe).then(receiverAsks).then(upstreamBreaks)
    .expect(state.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:954
  run aFailureWaitsForTheReceiverTest = begin(Cancels)
    .then(upstreamBreaks).then(timeRunsOut).then(subscribe)
    .expect(state.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:312-313
  run aSecondReceiverIsRefusedTest = begin(Cancels)
    .then(subscribe).then(subscribeAgain).expect(state.second == Refused and state.receiver == Resting and invariant)
    .then(receiverAsks).then(upstreamGives).expect(state.got == 1 and invariant)
}
