// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the owner of the `InputStream` and the receiver of `StreamConverters.fromInputStream` see: each demand
// reads once, the stream is closed once however the stage ends, and the `IOResult` is the first outcome with
// the number of bytes that were read.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:40-143
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:46-169
// Differences: none.
//
// The way of the stage onto the blocking dispatcher is the subject of `blocking_io_dispatcher_contract`.
module input_stream_source_contract {
  // fraktor-added: bound of the reads in one run of the model.
  pure val MAX_READS = 3

  // fraktor-added: the lengths that a read returns.
  pure val LENGTHS: Set[int] = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:51-135
  type Outcome =
    | NoOutcome
    | Succeeded
    | OpeningFailed
    | ReadFailed
    | CloseFailed
    | DownstreamFailed
    | StoppedAbruptly

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:71-100
  type Receiver = Receiving | Completed | Failed | Left

  // fraktor-added: what the two sides see, compared after every step of a replay. `count` is the one of the
  // `IOResult`, and `received` the number of bytes of the receiver.
  type Seen = { outcome: Outcome, count: int, closes: int, received: int, receiver: Receiver }

  // fraktor-added: what they see, and how the `InputStream` behaves.
  type State = { seen: Seen, started: bool, over: bool, closeFails: bool, reads: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | StreamStarts({ closeFails: bool })
    | StreamStartsWithoutInput
    | ReceiverAsks({ len: int })
    | ReceiverAsksAtTheEnd
    | ReceiverAsksAndTheReadFails
    | ReceiverLeaves
    | ReceiverFails
    | StreamStops
    | Idle
    | MutantStreamStops
    | MutantReceiverLeaves
    | MutantReceiverAsksAtTheEnd

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:52-57
  pure val initial: State = {
    seen: { outcome: NoOutcome, count: 0, closes: 0, received: 0, receiver: Receiving },
    started: false, over: false, closeFails: false, reads: 0,
  }

  // fraktor-added: the end of the stage, with the outcome and what the receiver sees of it.
  pure def ended(s: State, outcome: Outcome, receiver: Receiver): State =
    { ...s, over: true, seen: { ...s.seen, outcome: outcome, count: s.seen.received, receiver: receiver } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:126-135
  // A close that fails is the first outcome, so it takes the place of the one that led to the close.
  pure def closed(s: State, outcome: Outcome, receiver: Receiver): State = {
    val once = { ...s, seen: { ...s.seen, closes: s.seen.closes + 1 } }
    if (s.closeFails) ended(once, CloseFailed, if (receiver == Left) Left else Failed) else ended(once, outcome, receiver)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:111
  pure def uncounted(s: State): State = { ...s, seen: { ...s.seen, count: 0 } }

  // fraktor-added: the stage runs.
  pure def isRunning(s: State): bool = s.started and not(s.over)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:49-50
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:61-63
  action streamStarts(closeFails: bool): bool = all {
    not(state.started), not(state.over),
    state' = { ...state, started: true, closeFails: closeFails }, lastAction' = StreamStarts({ closeFails: closeFails }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:78-89
  action streamStartsWithoutInput: bool = all {
    not(state.started), not(state.over),
    state' = ended({ ...state, started: true }, OpeningFailed, Failed), lastAction' = StreamStartsWithoutInput,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:73-78
  action receiverAsks(len: int): bool = all {
    isRunning(state), state.reads < MAX_READS,
    state' = { ...state, reads: state.reads + 1, seen: { ...state.seen, received: state.seen.received + len } },
    lastAction' = ReceiverAsks({ len: len }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:74-75
  action receiverAsksAtTheEnd: bool = all {
    isRunning(state),
    state' = closed(state, Succeeded, Completed), lastAction' = ReceiverAsksAtTheEnd,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:91-100
  action receiverAsksAndTheReadFails: bool = all {
    isRunning(state),
    state' = closed(state, ReadFailed, Failed), lastAction' = ReceiverAsksAndTheReadFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:86-91
  action receiverLeaves: bool = all {
    isRunning(state),
    state' = closed(state, Succeeded, Left), lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:92-97
  action receiverFails: bool = all {
    isRunning(state),
    state' = closed(state, DownstreamFailed, Left), lastAction' = ReceiverFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:102-113
  // The one close whose failure is not reported, and the one outcome without a number of bytes.
  action streamStops: bool = all {
    isRunning(state),
    state' = uncounted(closed({ ...state, closeFails: false }, StoppedAbruptly, state.seen.receiver)), lastAction' = StreamStops,
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.over,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet len = LENGTHS.oneOf()
    nondet closeFails = Set(false, true).oneOf()
    any {
      streamStarts(closeFails), streamStartsWithoutInput, receiverAsks(len), receiverAsksAtTheEnd,
      receiverAsksAndTheReadFails, receiverLeaves, receiverFails, streamStops, idle,
    }
  }

  // fraktor-added: negative control, the end of the stage closes a stream that is closed already.
  action mutantClosesTwice: bool = all {
    state.over,
    state' = { ...state, seen: { ...state.seen, closes: state.seen.closes + 1 } }, lastAction' = MutantStreamStops,
  }

  // fraktor-added: negative control, a receiver that leaves lets the stream stay open.
  action mutantLeavesTheStreamOpen: bool = all {
    isRunning(state),
    state' = ended(state, Succeeded, Left), lastAction' = MutantReceiverLeaves,
  }

  // fraktor-added: negative control, a close that fails is not reported.
  action mutantHidesTheFailedClose: bool = all {
    isRunning(state), state.closeFails,
    state' = ended({ ...state, seen: { ...state.seen, closes: state.seen.closes + 1 } }, Succeeded, Completed),
    lastAction' = MutantReceiverAsksAtTheEnd,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:126-142
  val closedOnce: bool = state.seen.closes == (if (state.over and state.seen.outcome != OpeningFailed) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:57
  val endsWithAnOutcome: bool = state.over iff state.seen.outcome != NoOutcome

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:55-61
  val countsTheBytes: bool =
    state.over implies state.seen.count == (if (state.seen.outcome == StoppedAbruptly) 0 else state.seen.received)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:63-76
  val succeedsOnlyWithAClose: bool = (state.started and state.seen.outcome == Succeeded) implies not(state.closeFails)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:46-169
  val invariant: bool = and { closedOnce, endsWithAnOutcome, countsTheBytes, succeedsOnlyWithAClose }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:55-61
  run readsToTheEndTest = init
    .then(streamStarts(false)).then(receiverAsks(2)).then(receiverAsks(1)).then(receiverAsksAtTheEnd)
    .expect(state.seen.outcome == Succeeded and state.seen.count == 3 and state.seen.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:63-76
  run failedCloseIsTheOutcomeTest = init
    .then(streamStarts(true)).then(receiverAsks(1)).then(receiverAsksAtTheEnd)
    .expect(state.seen.outcome == CloseFailed and state.seen.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:78-89
  run failedOpeningClosesNothingTest = init
    .then(streamStartsWithoutInput)
    .expect(state.seen.outcome == OpeningFailed and state.seen.closes == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:91-100
  run failedReadClosesTheStreamTest = init
    .then(streamStarts(false)).then(receiverAsks(2)).then(receiverAsksAndTheReadFails)
    .expect(state.seen.outcome == ReadFailed and state.seen.count == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:121-135
  run failedCloseComesBeforeTheFailedReadTest = init
    .then(streamStarts(true)).then(receiverAsksAndTheReadFails)
    .expect(state.seen.outcome == CloseFailed and state.seen.receiver == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:102-112
  run receiverThatLeavesGetsTheCountTest = init
    .then(streamStarts(false)).then(receiverAsks(1)).then(receiverLeaves)
    .expect(state.seen.outcome == Succeeded and state.seen.count == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:86-98
  run failedCloseAfterTheReceiverLeftTest = init
    .then(streamStarts(true)).then(receiverLeaves).expect(state.seen.outcome == CloseFailed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:92-97
  run failedReceiverIsTheOutcomeTest = init
    .then(streamStarts(false)).then(receiverAsks(2)).then(receiverFails)
    .expect(state.seen.outcome == DownstreamFailed and state.seen.count == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:114-142
  run stopClosesTheStreamTest = init
    .then(streamStarts(false)).then(receiverAsks(1)).then(streamStops)
    .expect(state.seen.outcome == StoppedAbruptly and state.seen.closes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:104-111
  run stopHidesTheFailedCloseTest = init
    .then(streamStarts(true)).then(streamStops)
    .expect(state.seen.outcome == StoppedAbruptly and state.seen.closes == 1 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantClosesTwiceTest = init
    .then(streamStarts(false)).then(receiverLeaves).then(mutantClosesTwice).expect(not(closedOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLeavesTheStreamOpenTest = init
    .then(streamStarts(false)).then(mutantLeavesTheStreamOpen).expect(not(closedOnce))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHidesTheFailedCloseTest = init
    .then(streamStarts(true)).then(mutantHidesTheFailedClose).expect(not(succeedsOnlyWithAClose))
}
