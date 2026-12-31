// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a caller of `write(b, off, len)` on the `OutputStream` of `StreamConverters.asOutputStream` sees.
// Only an empty array is left out. Every other call sends one chunk with the part of the range that is in
// the array, and that part may be empty. Each chunk takes a permit, so it can wait, time out or fail.
// The end of the stream gives no permit back and ends no wait: a write fails only if it got a permit, and
// without one it lasts the whole write timeout, also when the receiver cancels in the meantime.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:77-123, actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3177-3185, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1290-1310, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342-1350, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1484-1504, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1654-1668
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:67-76, stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:78-90, stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:92-108, stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:110-134, stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:136-143, stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:145-159
// Differences: none.
//
// The input buffer holds one chunk, one thread writes and closes, and it closes once. Each step is a whole
// call, which has returned. `off` and `len` are at least zero, as a `usize` is. The permits of a larger
// buffer and the chunks on their way are the subject of `output_stream_source_contract.qnt`.
module output_stream_contract {
  // fraktor-added: the array of the writes that are not empty has this many bytes, `1`, `2` and `3`.
  pure val ARRAY_SIZE = 3

  // fraktor-added: offsets at the start, within, at the end and behind the end of the array.
  pure val OFFSETS = Set(0, 1, 3, 4)

  // fraktor-added: lengths of nothing, of a part, of the whole array, and the largest `Int`.
  pure val LENGTHS = Set(0, 2, 3, 2147483647)

  // fraktor-added: bound of the chunks in one run of the model.
  pure val MAX_CHUNKS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:84-94
  // What the last call gave. No rule of the contract gives `InvalidInput`, only a negative control does.
  type Answer = NoCall | Returned | TimedOut | Failed | InvalidInput

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3177-3185
  // The first byte of a chunk, or zero if it has none, and the number of its bytes.
  type Chunk = { first: int, size: int }

  // fraktor-added: what the writer and the receiver see, compared after every step of a replay.
  // `waited` tells that the last call lasted at least the write timeout.
  type Seen = { answer: Answer, waited: bool, received: int, lastChunk: Chunk, completed: bool }

  // fraktor-added: what they see, the writes of a nonempty array that returned, those that failed, the chunk
  // in the buffer, and whether the receiver has cancelled.
  type State = {
    seen: Seen, written: int, failed: int, full: bool, waiting: Chunk, closing: bool, cancelled: bool,
  }

  // fraktor-added: the step that a replay plays, with the range of a write.
  type Action =
    | Begin
    | WriteEmptyArray({ off: int, len: int })
    | WriteRange({ off: int, len: int })
    | Flush
    | Close
    | ReceiverAsks
    | ReceiverCancels
    | ReceiverCancelsDuringWrite({ off: int, len: int })
    | MutantEmptyRangeIsLeftOut({ off: int, len: int })
    | MutantEmptyArrayIsSent({ off: int, len: int })
    | MutantRangeOutsideIsRefused({ off: int, len: int })
    | MutantRangeIsNotCut({ off: int, len: int })
    | MutantCancelFailsTheWaitingWrite({ off: int, len: int })
    | MutantEndNeedsNoPermit({ off: int, len: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:53
  pure val initial: State = {
    seen: { answer: NoCall, waited: false, received: 0, lastChunk: { first: 0, size: 0 }, completed: false },
    written: 0, failed: 0, full: false, waiting: { first: 0, size: 0 }, closing: false, cancelled: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3178-3179
  pure def sizeInArray(off: int, len: int): int =
    if (off >= ARRAY_SIZE) 0 else if (len < ARRAY_SIZE - off) len else ARRAY_SIZE - off

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3177-3185
  pure def partOf(off: int, len: int): Chunk =
    if (sizeInArray(off, len) == 0) { first: 0, size: 0 }
    else { first: off + 1, size: sizeInArray(off, len) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:84-94
  pure def answered(s: State, answer: Answer): State =
    { ...s, seen: { ...s.seen, answer: answer, waited: answer == TimedOut } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1484-1504
  pure def isOver(s: State): bool = s.seen.completed or s.cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:63
  // Only a chunk that is pushed gives the permit back. The one in the buffer has it, and so has one that failed.
  pure def hasPermit(s: State): bool = not(s.full) and s.failed == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:84-94
  // Asks for the permit first, also after the end of the stream.
  pure def written(s: State, chunk: Chunk): State =
    if (not(hasPermit(s))) answered(s, TimedOut)
    else if (isOver(s)) answered({ ...s, failed: s.failed + 1 }, Failed)
    else answered({ ...s, written: s.written + 1, full: true, waiting: chunk }, Returned)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:67-69
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  // Returns at once, whatever the range is and even if the buffer is full or the stream has ended.
  action writeEmptyArray(off: int, len: int): bool = all {
    state' = answered(state, Returned), lastAction' = WriteEmptyArray({ off: off, len: len }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:84-94
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  // Looks at the array only, not at the range. Without a permit the call times out.
  action writeRange(off: int, len: int): bool = all {
    state.written < MAX_CHUNKS,
    state' = written(state, partOf(off, len)), lastAction' = WriteRange({ off: off, len: len }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:109-113
  action flush: bool = all { state' = answered(state, Returned), lastAction' = Flush }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:116-122
  // The stream completes at once, or behind the chunk that waits. After a cancellation the call fails.
  action close: bool = all {
    not(state.closing),
    state' = {
      val closing = { ...state, closing: true }
      if (state.cancelled) answered(closing, Failed)
      else answered({ ...closing, seen: { ...state.seen, completed: not(state.full) } }, Returned)
    },
    lastAction' = Close,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:63
  // The chunk that waits is pushed, and its permit is free again.
  action receiverAsks: bool = all {
    state.full, not(state.cancelled),
    state' = answered({ ...state,
      full: false, waiting: { first: 0, size: 0 },
      seen: { ...state.seen, received: state.seen.received + 1, lastChunk: state.waiting, completed: state.closing },
    }, NoCall),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342-1350
  // The chunk in the buffer is never pushed, so its permit does not come back.
  action receiverCancels: bool = all {
    not(isOver(state)),
    state' = answered({ ...state, cancelled: true }, NoCall), lastAction' = ReceiverCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342-1350
  // The receiver cancels while the call waits for the permit, and the call waits on.
  action receiverCancelsDuringWrite(off: int, len: int): bool = all {
    state.full, not(isOver(state)),
    state' = answered({ ...state, cancelled: true }, TimedOut),
    lastAction' = ReceiverCancelsDuringWrite({ off: off, len: len }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet off = OFFSETS.oneOf()
    nondet len = LENGTHS.oneOf()
    any {
      writeEmptyArray(off, len), writeRange(off, len), flush, close, receiverAsks, receiverCancels,
      receiverCancelsDuringWrite(off, len),
    }
  }

  // fraktor-added: negative control, a range of no bytes is left out as an empty array is.
  action mutantEmptyRangeIsLeftOut(off: int, len: int): bool = all {
    len == 0,
    state' = answered({ ...state, written: state.written + 1 }, Returned),
    lastAction' = MutantEmptyRangeIsLeftOut({ off: off, len: len }),
  }

  // fraktor-added: negative control, an empty array is sent as an empty chunk and takes the permit.
  action mutantEmptyArrayIsSent(off: int, len: int): bool = all {
    hasPermit(state), not(isOver(state)),
    state' = answered({ ...state, full: true, waiting: { first: 0, size: 0 } }, Returned),
    lastAction' = MutantEmptyArrayIsSent({ off: off, len: len }),
  }

  // fraktor-added: negative control, a range that leaves the array is an invalid argument.
  action mutantRangeOutsideIsRefused(off: int, len: int): bool = all {
    off + len > ARRAY_SIZE,
    state' = answered(state, InvalidInput), lastAction' = MutantRangeOutsideIsRefused({ off: off, len: len }),
  }

  // fraktor-added: negative control, the chunk has the length of the range and not of its part in the array.
  action mutantRangeIsNotCut(off: int, len: int): bool = all {
    hasPermit(state), not(isOver(state)), off + len > ARRAY_SIZE,
    state' = written(state, { first: off + 1, size: len }),
    lastAction' = MutantRangeIsNotCut({ off: off, len: len }),
  }

  // fraktor-added: negative control, a cancellation ends the wait of the write, which fails at once.
  action mutantCancelFailsTheWaitingWrite(off: int, len: int): bool = all {
    state.full, not(isOver(state)),
    state' = answered({ ...state, cancelled: true, failed: state.failed + 1 }, Failed),
    lastAction' = MutantCancelFailsTheWaitingWrite({ off: off, len: len }),
  }

  // fraktor-added: negative control, after the end a write fails at once even if no permit is free.
  action mutantEndNeedsNoPermit(off: int, len: int): bool = all {
    isOver(state), not(hasPermit(state)),
    state' = answered({ ...state, failed: state.failed + 1 }, Failed),
    lastAction' = MutantEndNeedsNoPermit({ off: off, len: len }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  // A write of a nonempty array that returned is one chunk, and a write of an empty array is none.
  val everyWriteOfAnArrayIsOneChunk: bool =
    state.written == state.seen.received + (if (state.full) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3177-3185
  val chunksAreInTheArray: bool = and {
    0 <= state.waiting.size, state.waiting.first + state.waiting.size <= ARRAY_SIZE + 1,
    0 <= state.seen.lastChunk.size, state.seen.lastChunk.first + state.seen.lastChunk.size <= ARRAY_SIZE + 1,
    (state.waiting.first == 0) == (state.waiting.size == 0),
    (state.seen.lastChunk.first == 0) == (state.seen.lastChunk.size == 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  val timesOutOnlyWithoutAPermit: bool = state.seen.answer == TimedOut implies not(hasPermit(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  val onlyAPermitEndsTheWait: bool = state.seen.waited == (state.seen.answer == TimedOut)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-93
  // The buffer of one chunk has one permit. The chunk that waits has it, or the one write that failed.
  val failsOnlyWithAPermit: bool = state.failed + (if (state.full) 1 else 0) <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:89-93
  val failsOnlyAfterTheEnd: bool = state.seen.answer == Failed implies isOver(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  val noRangeIsInvalid: bool = state.seen.answer != InvalidInput

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:78-90
  val completesBehindTheLastChunk: bool =
    state.seen.completed == (state.closing and not(state.full) and not(state.cancelled))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:66-143
  val invariant: bool = and {
    everyWriteOfAnArrayIsOneChunk,
    chunksAreInTheArray,
    timesOutOnlyWithoutAPermit,
    onlyAPermitEndsTheWait,
    failsOnlyWithAPermit,
    failsOnlyAfterTheEnd,
    noRangeIsInvalid,
    completesBehindTheLastChunk,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  run emptyArrayTakesNoPermitTest = init
    .then(writeEmptyArray(0, 0)).then(writeEmptyArray(4, 2)).then(writeRange(0, 3))
    .expect(state.seen.answer == Returned and invariant)
    .then(writeEmptyArray(0, 0)).expect(state.seen.answer == Returned and invariant)
    .then(receiverAsks).expect(state.seen.received == 1 and state.seen.lastChunk.size == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:102-106
  run emptyRangeTakesThePermitTest = init
    .then(writeRange(0, 0)).expect(state.seen.answer == Returned and invariant)
    .then(writeRange(0, 2)).expect(state.seen.answer == TimedOut and invariant)
    .then(receiverAsks).expect(state.seen.received == 1 and state.seen.lastChunk.size == 0 and invariant)
    .then(writeRange(1, 2)).then(receiverAsks)
    .expect(state.seen.received == 2 and state.seen.lastChunk == { first: 2, size: 2 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:3177-3185
  run rangeIsCutAtTheEndOfTheArrayTest = init
    .then(writeRange(1, 2147483647)).then(receiverAsks)
    .expect(state.seen.lastChunk == { first: 2, size: 2 } and invariant)
    .then(writeRange(3, 2)).then(receiverAsks).expect(state.seen.lastChunk.size == 0 and invariant)
    .then(writeRange(4, 2147483647)).expect(state.seen.answer == Returned and invariant)
    .then(receiverAsks).expect(state.seen.received == 3 and state.seen.lastChunk.size == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:78-90
  run emptyRangeIsDrainedBehindCloseTest = init
    .then(writeRange(4, 2)).then(flush).then(close)
    .expect(state.seen.answer == Returned and not(state.seen.completed) and invariant)
    .then(writeRange(0, 0)).expect(state.seen.answer == TimedOut and invariant)
    .then(receiverAsks).expect(state.seen.received == 1 and state.seen.completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:136-143
  run onlyAnEmptyArrayIsLeftOutAfterTheEndTest = init
    .then(close).expect(state.seen.completed and invariant)
    .then(writeEmptyArray(0, 0)).expect(state.seen.answer == Returned and invariant)
    .then(writeRange(0, 0)).expect(state.seen.answer == Failed and invariant)
    .then(writeRange(4, 2)).expect(state.seen.answer == TimedOut and invariant)
    .then(flush).expect(state.seen.answer == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:85-87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342-1350
  run cancelDoesNotEndTheWaitTest = init
    .then(writeRange(0, 3)).expect(state.seen.answer == Returned and invariant)
    .then(receiverCancelsDuringWrite(0, 3))
    .expect(state.seen.answer == TimedOut and state.seen.waited and state.cancelled and invariant)
    .then(writeRange(0, 3)).expect(state.seen.answer == TimedOut and state.seen.waited and invariant)
    .then(writeEmptyArray(0, 0)).expect(state.seen.answer == Returned and invariant)
    .then(close).expect(state.seen.answer == Failed and not(state.seen.completed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala:145-159
  run writeAfterCancelTakesThePermitTest = init
    .then(writeRange(0, 3)).then(receiverAsks).then(receiverCancels)
    .expect(state.seen.received == 1 and invariant)
    .then(writeRange(0, 3)).expect(state.seen.answer == Failed and not(state.seen.waited) and invariant)
    .then(writeRange(0, 3)).expect(state.seen.answer == TimedOut and state.seen.waited and invariant)

  // fraktor-added: a range of no bytes that is left out breaks the invariant.
  run mutantEmptyRangeIsLeftOutTest = init
    .then(writeRange(0, 3)).then(mutantEmptyRangeIsLeftOut(0, 0)).expect(not(everyWriteOfAnArrayIsOneChunk))

  // fraktor-added: an empty array that is sent breaks the invariant, and the next write has no permit.
  run mutantEmptyArrayIsSentTest = init
    .then(mutantEmptyArrayIsSent(0, 0)).expect(not(everyWriteOfAnArrayIsOneChunk))
    .then(writeRange(0, 3)).expect(state.seen.answer == TimedOut)

  // fraktor-added: a range that is refused breaks the invariant.
  run mutantRangeOutsideIsRefusedTest = init
    .then(mutantRangeOutsideIsRefused(1, 3)).expect(not(noRangeIsInvalid))

  // fraktor-added: a chunk that is longer than its part of the array breaks the invariant.
  run mutantRangeIsNotCutTest = init
    .then(mutantRangeIsNotCut(1, 3)).then(receiverAsks).expect(not(chunksAreInTheArray))

  // fraktor-added: a waiting write that a cancellation fails breaks the invariant.
  run mutantCancelFailsTheWaitingWriteTest = init
    .then(writeRange(0, 3)).then(mutantCancelFailsTheWaitingWrite(0, 3)).expect(not(failsOnlyWithAPermit))

  // fraktor-added: a write that fails without a permit after the end breaks the invariant.
  run mutantEndNeedsNoPermitTest = init
    .then(receiverCancels).then(writeRange(0, 3)).then(mutantEndNeedsNoPermit(0, 3))
    .expect(not(failsOnlyWithAPermit))
}
