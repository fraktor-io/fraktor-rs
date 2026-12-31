// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the owner of the `OutputStream` and the upstream of `StreamConverters.fromOutputStream` see: every
// chunk is written in one call, the end of the stage flushes and closes the stream, and the `IOResult` is the
// first outcome with the number of bytes that were written.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:32-108
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:38-154
// Differences: none.
//
// Every chunk has one byte. The way of the stage onto the blocking dispatcher is the subject of
// `blocking_io_dispatcher_contract`.
module output_stream_sink_contract {
  // fraktor-added: bound of the chunks in one run of the model.
  pure val MAX_CHUNKS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:113-140
  type Fault = NoFault | WriteFault | FlushFault | CloseFault

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:42-98
  type Outcome =
    | NoOutcome
    | Succeeded
    | OpeningFailed
    | WriteFailed
    | FlushFailed
    | CloseFailed
    | UpstreamFailed

  // fraktor-added: what the two sides see, compared after every step of a replay. `flushes` and `closes` count
  // the calls, also those that fail, and `written` the chunks that the stream took. `count` is the one of the
  // `IOResult`.
  type Seen = { outcome: Outcome, count: int, written: int, flushes: int, closes: int, demand: bool }

  // fraktor-added: what they see, and how the two sides behave. `bytes` is the number that the stage counts.
  type State = {
    seen: Seen,
    started: bool,
    over: bool,
    autoFlush: bool,
    fault: Fault,
    bytes: int,
    upstreamFailed: bool,
  }

  // fraktor-added: how the stream is started.
  type Setup = { autoFlush: bool, fault: Fault }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | StreamStarts(Setup)
    | StreamStartsWithoutOutput
    | UpstreamSends
    | UpstreamCompletes
    | UpstreamFails
    | StreamStops
    | Idle
    | MutantStreamStops
    | MutantUpstreamFails
    | MutantUpstreamCompletes

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:42-45
  pure val initial: State = {
    seen: { outcome: NoOutcome, count: 0, written: 0, flushes: 0, closes: 0, demand: false },
    started: false, over: false, autoFlush: false, fault: NoFault, bytes: 0, upstreamFailed: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:57
  // Only the first outcome counts.
  pure def decided(s: State, outcome: Outcome): State =
    if (s.seen.outcome != NoOutcome) s
    else { ...s, seen: { ...s.seen, outcome: outcome, count: s.bytes } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:91
  pure def flushed(s: State): State = {
    val called = { ...s, seen: { ...s.seen, flushes: s.seen.flushes + 1 } }
    if (s.fault == FlushFault) decided(called, FlushFailed) else called
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:88-99
  // A flush that fails leaves the stream open: the call of `close` stands behind it in the same `try`.
  pure def stopped(s: State): State = {
    val over = flushed({ ...s, over: true, seen: { ...s.seen, demand: false } })
    if (s.fault == FlushFault) over
    else {
      val closed = { ...over, seen: { ...over.seen, closes: over.seen.closes + 1 } }
      decided(closed, if (s.fault == CloseFault) CloseFailed else Succeeded)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:60-73
  // The bytes count when the flush behind the write has succeeded.
  pure def sent(s: State): State = {
    val written = { ...s, seen: { ...s.seen, written: s.seen.written + 1 } }
    val behind = if (s.autoFlush) flushed(written) else written
    if (s.fault == WriteFault) stopped(decided(s, WriteFailed))
    else if (behind.seen.outcome == FlushFailed) stopped(behind)
    else { ...behind, bytes: s.bytes + 1 }
  }

  // fraktor-added: the stage runs.
  pure def isRunning(s: State): bool = s.started and not(s.over)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:41-47
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:49-52
  action streamStarts(autoFlush: bool, fault: Fault): bool = all {
    not(state.started),
    state' = { ...state, started: true, autoFlush: autoFlush, fault: fault, seen: { ...state.seen, demand: true } },
    lastAction' = StreamStarts({ autoFlush: autoFlush, fault: fault }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:99-111
  action streamStartsWithoutOutput: bool = all {
    not(state.started),
    state' = decided({ ...state, started: true, over: true }, OpeningFailed), lastAction' = StreamStartsWithoutOutput,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:39-54
  action upstreamSends: bool = all {
    isRunning(state), state.seen.written < MAX_CHUNKS,
    state' = sent(state), lastAction' = UpstreamSends,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:79-86
  // Flushes once for the completion, and once more for the stop.
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = stopped(flushed(state)), lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:87-97
  action upstreamFails: bool = all {
    isRunning(state),
    state' = stopped(decided({ ...state, upstreamFailed: true }, UpstreamFailed)), lastAction' = UpstreamFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:88-99
  // An abrupt stop is a success for the `IOResult`.
  action streamStops: bool = all {
    isRunning(state),
    state' = stopped(state), lastAction' = StreamStops,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.over,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet autoFlush = Set(false, true).oneOf()
    nondet fault = Set(NoFault, WriteFault, FlushFault, CloseFault).oneOf()
    any {
      streamStarts(autoFlush, fault), streamStartsWithoutOutput, upstreamSends, upstreamCompletes, upstreamFails,
      streamStops, idle,
    }
  }

  // fraktor-added: negative control, the stop closes a stream that is closed already.
  action mutantClosesTwice: bool = all {
    state.over,
    state' = { ...state, seen: { ...state.seen, closes: state.seen.closes + 1 } }, lastAction' = MutantStreamStops,
  }

  // fraktor-added: negative control, the stop takes the place of the failure.
  action mutantStopHidesTheFailure: bool = all {
    isRunning(state),
    state' = stopped({ ...state, upstreamFailed: true }), lastAction' = MutantUpstreamFails,
  }

  // fraktor-added: negative control, the stream stays open.
  action mutantLeavesTheStreamOpen: bool = all {
    isRunning(state),
    state' = { ...stopped(flushed(state)), seen: { ...stopped(flushed(state)).seen, closes: 0 } },
    lastAction' = MutantUpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:74-85
  val closedOnce: bool =
    state.seen.closes == (if (state.over and state.fault != FlushFault and state.seen.outcome != OpeningFailed) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:94
  val endsWithAnOutcome: bool = state.over iff state.seen.outcome != NoOutcome

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:52-53
  // Only the chunk of a failed automatic flush is written and not counted.
  val countsTheBytes: bool = and {
    state.over implies state.seen.count == state.bytes,
    state.seen.written - state.bytes == (if (state.over and state.autoFlush and state.seen.outcome == FlushFailed
      and state.seen.written > 0) 1 else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:75-77
  val failedUpstreamIsTheOutcome: bool = state.upstreamFailed implies state.seen.outcome == UpstreamFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:113-140
  val succeedsOnlyWithoutAFault: bool =
    state.seen.outcome == Succeeded implies Set(NoFault, WriteFault).contains(state.fault)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:56-72
  val flushesBehindEveryWrite: bool = state.autoFlush implies state.seen.flushes >= state.seen.written

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:49-73
  val asksWhileItRuns: bool = state.seen.demand iff isRunning(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:38-154
  val invariant: bool = and {
    closedOnce,
    endsWithAnOutcome,
    countsTheBytes,
    failedUpstreamIsTheOutcome,
    succeedsOnlyWithoutAFault,
    flushesBehindEveryWrite,
    asksWhileItRuns,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:39-54
  run writesEveryChunkTest = init
    .then(streamStarts(false, NoFault)).then(upstreamSends).then(upstreamSends).then(upstreamSends)
    .expect(state.seen.written == 3 and state.seen.flushes == 0 and invariant)
    .then(upstreamCompletes)
    .expect(state.seen.outcome == Succeeded and state.seen.count == 3 and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:56-72
  run autoFlushFollowsEveryWriteTest = init
    .then(streamStarts(true, NoFault)).then(upstreamSends).expect(state.seen.flushes == 1 and invariant)
    .then(upstreamSends).expect(state.seen.flushes == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:74-97
  run failedUpstreamClosesTheStreamTest = init
    .then(streamStarts(false, NoFault)).then(upstreamSends).then(upstreamFails)
    .expect(state.seen.outcome == UpstreamFailed and state.seen.count == 1 and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:99-111
  run failedOpeningClosesNothingTest = init
    .then(streamStartsWithoutOutput)
    .expect(state.seen.outcome == OpeningFailed and state.seen.closes == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:113-126
  run failedWriteClosesTheStreamTest = init
    .then(streamStarts(false, WriteFault)).then(upstreamSends)
    .expect(state.seen.outcome == WriteFailed and state.seen.count == 0 and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:128-140
  run failedCloseIsTheOutcomeTest = init
    .then(streamStarts(false, CloseFault)).then(upstreamSends).then(upstreamCompletes)
    .expect(state.seen.outcome == CloseFailed and state.seen.count == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:75-98
  run failedUpstreamComesBeforeTheFailedCloseTest = init
    .then(streamStarts(false, CloseFault)).then(upstreamFails)
    .expect(state.seen.outcome == UpstreamFailed and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:79-98
  run failedFlushLeavesTheStreamOpenTest = init
    .then(streamStarts(false, FlushFault)).then(upstreamSends).then(upstreamCompletes)
    .expect(state.seen.outcome == FlushFailed and state.seen.count == 1 and state.seen.closes == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:60-73
  run failedAutoFlushDoesNotCountTheBytesTest = init
    .then(streamStarts(true, FlushFault)).then(upstreamSends)
    .expect(state.seen.outcome == FlushFailed and state.seen.written == 1 and state.seen.count == 0
      and state.seen.flushes == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala:142-152
  run completionClosesTheStreamTest = init
    .then(streamStarts(false, NoFault)).then(upstreamCompletes)
    .expect(state.seen.outcome == Succeeded and state.seen.count == 0 and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:88-99
  run stopIsASuccessTest = init
    .then(streamStarts(false, NoFault)).then(upstreamSends).then(streamStops)
    .expect(state.seen.outcome == Succeeded and state.seen.count == 1 and state.seen.closes == 1 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantClosesTwiceTest = init
    .then(streamStarts(false, NoFault)).then(streamStops).then(mutantClosesTwice).expect(not(closedOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopHidesTheFailureTest = init
    .then(streamStarts(false, NoFault)).then(mutantStopHidesTheFailure).expect(not(failedUpstreamIsTheOutcome))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeavesTheStreamOpenTest = init
    .then(streamStarts(false, NoFault)).then(mutantLeavesTheStreamOpen).expect(not(closedOnce))
}
