// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the writer and the receiver of `StreamConverters.asOutputStream` see: a write takes one of
// `MAX_BUFFER` permits, a chunk that is pushed gives it back, and `close` completes the stream behind
// the chunks that still wait for a demand. Only a permit or the write timeout ends the wait of a writer.
// The end of the stage does not: it gives no permit back and wakes nobody.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:37-123, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1290-1310, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342-1350, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1484-1504, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1668
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:67-225
// Differences: none.
//
// One thread writes and closes, and it closes once. The length of the write timeout is not part of the
// model: that it has passed is a step, which the writer can take whenever it waits.
module output_stream_source_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:211
  pure val MAX_BUFFER = 2

  // fraktor-added: bound of the writes in one run of the model.
  pure val MAX_WRITES = 5

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:116-122
  type CloseCall = NotClosed | CloseSent | CloseDone | CloseFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:75
  type Receiver = Receiving | Left | Completed

  // fraktor-added: what the two sides see, compared after every step of a replay.
  type Seen = {
    accepted: int,
    refused: int,
    timedOut: int,
    waiting: bool,
    closeCall: CloseCall,
    received: int,
    lastReceived: int,
    receiver: Receiver,
  }

  // fraktor-added: what they see, and the state of the stage. `sentAfterClose` counts the chunks that are on
  // their way to the stage behind `Close`. `queued` keeps the chunks that the end of the stage left behind.
  type State = {
    seen: Seen,
    writes: int,
    permits: int,
    sent: int,
    sentAfterClose: int,
    queued: int,
    asked: bool,
    closing: bool,
    over: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | WriterWrites
    | WriterTimesOut
    | WriterCloses
    | StageTakesChunk
    | StageTakesClose
    | ReceiverAsks
    | ReceiverLeaves
    | StageStops
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:53
  pure val initial: State = {
    seen: {
      accepted: 0, refused: 0, timedOut: 0, waiting: false, closeCall: NotClosed, received: 0,
      lastReceived: 0, receiver: Receiving,
    },
    writes: 0, permits: MAX_BUFFER, sent: 0, sentAfterClose: 0, queued: 0, asked: false, closing: false, over: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:90
  pure def withChunkSent(s: State): State =
    if (s.seen.closeCall == NotClosed) { ...s, permits: s.permits - 1, sent: s.sent + 1 }
    else { ...s, permits: s.permits - 1, sentAfterClose: s.sentAfterClose + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-93
  // The permit comes first, also when the stage is gone. The chunk that is refused then keeps its permit.
  pure def written(s: State): State = {
    val counted = { ...s, writes: s.writes + 1 }
    if (s.permits == 0) { ...counted, seen: { ...s.seen, waiting: true } }
    else if (s.over) { ...counted, permits: s.permits - 1, seen: { ...s.seen, refused: s.seen.refused + 1 } }
    else withChunkSent(counted)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  pure def gaveUp(s: State): State =
    { ...s, seen: { ...s.seen, waiting: false, timedOut: s.seen.timedOut + 1 } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:63
  pure def pushed(s: State): State = {
    val released = { ...s, permits: s.permits + 1, asked: false,
      seen: { ...s.seen, received: s.seen.received + 1, lastReceived: s.seen.lastReceived + 1 } }
    if (s.seen.waiting and released.permits > 0) withChunkSent({ ...released, seen: { ...released.seen, waiting: false } })
    else released
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1668
  // Fails what is on its way to the stage. A writer that waits for a permit waits on, and the chunks in the
  // buffer keep their permits (`OutputStreamSourceStage` has no `postStop`).
  pure def ended(s: State, receiver: Receiver): State = { ...s,
    over: true, sent: 0, sentAfterClose: 0, asked: false,
    seen: { ...s.seen,
      refused: s.seen.refused + s.sent + s.sentAfterClose,
      closeCall: if (s.seen.closeCall == CloseSent) CloseFailed else s.seen.closeCall,
      receiver: receiver } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  pure def chunkTaken(s: State): State = {
    val taken = { ...s, seen: { ...s.seen, accepted: s.seen.accepted + 1 } }
    if (s.asked) pushed(taken) else { ...taken, queued: s.queued + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:970-974
  pure def closeTaken(s: State): State = {
    val taken = { ...s, closing: true, seen: { ...s.seen, closeCall: CloseDone } }
    if (s.queued == 0) ended(taken, Completed) else taken
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1290-1310
  pure def demanded(s: State): State =
    if (s.queued == 0) { ...s, asked: true }
    else {
      val later = pushed({ ...s, queued: s.queued - 1 })
      if (s.closing and later.queued == 0) ended(later, Completed) else later
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:209-213
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:123
  action writerWrites: bool = all {
    not(state.seen.waiting), state.writes < MAX_WRITES,
    state' = written(state), lastAction' = WriterWrites,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  action writerTimesOut: bool = all {
    state.seen.waiting,
    state' = gaveUp(state), lastAction' = WriterTimesOut,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:116-122
  action writerCloses: bool = all {
    not(state.seen.waiting), state.seen.closeCall == NotClosed,
    state' = { ...state, seen: { ...state.seen, closeCall: if (state.over) CloseFailed else CloseSent } },
    lastAction' = WriterCloses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:62-63
  action stageTakesChunk: bool = all {
    state.sent > 0 or (state.sentAfterClose > 0 and state.closing),
    state' = chunkTaken(if (state.sent > 0) { ...state, sent: state.sent - 1 }
      else { ...state, sentAfterClose: state.sentAfterClose - 1 }),
    lastAction' = StageTakesChunk,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:64-65
  action stageTakesClose: bool = all {
    state.sent == 0, state.seen.closeCall == CloseSent,
    state' = closeTaken(state), lastAction' = StageTakesClose,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:128
  action receiverAsks: bool = all {
    not(state.over), not(state.asked),
    state' = demanded(state), lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:154
  action receiverLeaves: bool = all {
    not(state.over),
    state' = ended(state, Left), lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:190-203
  action stageStops: bool = all {
    not(state.over),
    state' = ended(state, state.seen.receiver), lastAction' = StageStops,
  }

  // fraktor-added: terminal stutter once the stage is gone and the writer has used up its calls, so that Apalache
  // reports no deadlock there.
  action idle: bool = all {
    state.over, not(state.seen.waiting), state.writes == MAX_WRITES, state.seen.closeCall != NotClosed,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    writerWrites, writerTimesOut, writerCloses, stageTakesChunk, stageTakesClose, receiverAsks, receiverLeaves,
    stageStops, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:48-63
  // Every permit is free or belongs to a chunk that was not pushed, also when the stage is gone.
  val permitsAreConserved: bool =
    state.permits + state.sent + state.sentAfterClose + state.queued + state.seen.refused == MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:122-129
  val writerWaitsOnlyForAPermit: bool = state.seen.waiting implies state.permits == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:78-90
  val closeDoesNotTruncate: bool =
    state.seen.receiver == Completed implies
      (state.seen.received == state.seen.accepted and state.seen.closeCall == CloseDone)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1247
  val acceptedChunksArriveInOrder: bool = and {
    state.seen.accepted == state.seen.received + state.queued,
    state.seen.lastReceived == state.seen.received,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:205-225
  val closingEndsWithTheLastChunk: bool = (state.closing and state.queued == 0) implies state.over

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-93
  val everyWriteIsAnswered: bool =
    state.writes == state.seen.accepted + state.seen.refused + state.seen.timedOut + state.sent
      + state.sentAfterClose + (if (state.seen.waiting) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:116-122
  val closeIsAnswered: bool = state.over implies state.seen.closeCall != CloseSent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:66-225
  val invariant: bool = and {
    permitsAreConserved,
    writerWaitsOnlyForAPermit,
    closeDoesNotTruncate,
    acceptedChunksArriveInOrder,
    closingEndsWithTheLastChunk,
    everyWriteIsAnswered,
    closeIsAnswered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:67-76
  run readsBytesTest = init
    .then(writerWrites).then(stageTakesChunk).then(receiverAsks).then(writerCloses).then(stageTakesClose)
    .expect(state.seen.received == 1 and state.seen.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:78-90
  run closeDrainsTheBufferTest = init
    .then(writerWrites).then(stageTakesChunk).then(writerWrites).then(stageTakesChunk)
    .then(writerCloses).then(stageTakesClose)
    .expect(state.seen.receiver == Receiving and state.seen.closeCall == CloseDone and invariant)
    .then(receiverAsks).expect(state.seen.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.seen.received == 2 and state.seen.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:205-225
  run closeOvertakesNoChunkTest = init
    .then(writerWrites).then(writerWrites).then(writerCloses).then(receiverAsks)
    .then(stageTakesChunk).expect(state.seen.received == 1 and invariant)
    .then(stageTakesChunk).then(stageTakesClose).then(receiverAsks)
    .expect(state.seen.received == 2 and state.seen.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:110-134
  run fullBufferHoldsTheWriterTest = init
    .then(writerWrites).then(writerWrites).then(stageTakesChunk).then(stageTakesChunk)
    .then(writerWrites).expect(state.seen.waiting and invariant)
    .then(receiverAsks).expect(not(state.seen.waiting) and state.seen.received == 1 and invariant)
    .then(stageTakesChunk).then(receiverAsks).then(receiverAsks)
    .expect(state.seen.received == 3 and state.permits == MAX_BUFFER and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:62-63
  // The receiver asks before the chunk is there, so the chunk never waits in the buffer.
  run chunkPushedAtOnceFreesTheWriterTest = init
    .then(writerWrites).then(writerWrites).then(writerWrites).expect(state.seen.waiting and invariant)
    .then(receiverAsks).expect(state.seen.waiting and state.seen.received == 0 and invariant)
    .then(stageTakesChunk).expect(not(state.seen.waiting) and state.seen.received == 1 and invariant)
    .then(stageTakesChunk).then(stageTakesChunk).then(receiverAsks).then(receiverAsks)
    .expect(state.seen.received == 3 and state.permits == MAX_BUFFER and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1297-1304
  run writeBehindACloseThatDrainsTest = init
    .then(writerWrites).then(stageTakesChunk).then(writerCloses).then(stageTakesClose)
    .then(writerWrites).then(stageTakesChunk).then(receiverAsks)
    .expect(state.seen.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.seen.received == 2 and state.seen.receiver == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:136-143
  run writeAfterCompletionFailsTest = init
    .then(writerCloses).then(writerWrites).then(stageTakesClose)
    .expect(state.seen.refused == 1 and state.seen.receiver == Completed and invariant)
    .then(writerWrites).expect(state.seen.refused == 2 and invariant)
    .then(writerWrites).expect(state.seen.refused == 2 and state.seen.waiting and invariant)
    .then(writerTimesOut).expect(state.seen.timedOut == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:145-159
  run writeAfterCancellationFailsTest = init
    .then(writerWrites).then(receiverAsks).then(stageTakesChunk).then(receiverLeaves)
    .then(writerWrites).then(writerCloses)
    .expect(state.seen.refused == 1 and state.seen.closeCall == CloseFailed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  run cancellationLeavesTheWriterWaitingTest = init
    .then(writerWrites).then(writerWrites).then(stageTakesChunk).then(writerWrites).then(receiverLeaves)
    .expect(state.seen.accepted == 1 and state.seen.refused == 1 and state.seen.waiting and invariant)
    .then(writerTimesOut)
    .expect(state.seen.refused == 1 and state.seen.timedOut == 1 and not(state.seen.waiting) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  run stopLeavesTheWriterWaitingTest = init
    .then(writerWrites).then(writerWrites).then(stageTakesChunk).then(writerWrites).then(stageStops)
    .expect(state.seen.refused == 1 and state.seen.waiting and invariant)
    .then(writerTimesOut).expect(state.seen.timedOut == 1 and not(state.seen.waiting) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  run writeToAFullBufferAfterTheEndTimesOutTest = init
    .then(writerWrites).then(writerWrites).then(stageTakesChunk).then(stageTakesChunk).then(receiverLeaves)
    .then(writerWrites).expect(state.seen.refused == 0 and state.seen.waiting and invariant)
    .then(writerTimesOut).then(writerWrites).then(writerTimesOut)
    .expect(state.seen.refused == 0 and state.seen.timedOut == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  run writerThatGaveUpTakesNoPermitTest = init
    .then(writerWrites).then(writerWrites).then(stageTakesChunk).then(stageTakesChunk)
    .then(writerWrites).then(writerTimesOut).then(receiverAsks)
    .expect(state.seen.received == 1 and state.permits == 1 and state.seen.timedOut == 1 and invariant)
    .then(writerWrites).then(stageTakesChunk).expect(state.seen.accepted == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:190-203
  run stopDuringTheDrainTest = init
    .then(writerWrites).then(stageTakesChunk).then(writerCloses).then(stageTakesClose).then(stageStops)
    .then(writerWrites)
    .expect(state.seen.receiver == Receiving and state.seen.refused == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:190-203
  run stopFailsACloseOnItsWayTest = init
    .then(writerWrites).then(writerCloses).then(stageStops)
    .expect(state.seen.refused == 1 and state.seen.closeCall == CloseFailed and invariant)
}
