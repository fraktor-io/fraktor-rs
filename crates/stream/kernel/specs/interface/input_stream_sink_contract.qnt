// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the reader and the upstream of `StreamConverters.asInputStream` see: a read takes what has arrived
// and waits only when nothing has, the upstream is asked for more when a chunk has been read to its end,
// and the end of the stream reaches the reader behind the data.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:53-256
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:59-285
// Differences: none.
//
// One thread reads and closes. The length of the read timeout is not part of the model: a read that finds
// nothing times out, unless the step says what arrives while it waits. A read before the stage has started
// is not part of it either. `InputStream.read(array, begin, length)` is the read of the model.
module input_stream_sink_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:49
  pure val CHUNK = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:61-64
  // The buffer of 2 elements, a slot for `Initialized` and one for the end of the stream.
  pure val CAPACITY = 4

  // fraktor-added: bound of the chunks in one run of the model.
  pure val MAX_CHUNKS = 5

  // fraktor-added: shorter than a chunk, as long, and longer.
  pure val LENGTHS: Set[int] = Set(1, 2, 3, 5)

  // fraktor-added: what can arrive while a read waits.
  pure val SIGNALS: Set[Signal] = Set(Chunk, Completion, Failure, Stop)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:87-111
  type Signal = Chunk | Completion | Failure | Stop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:158-191
  type Answer =
    | NotAsked
    | Bytes
    | EndOfStream
    | UpstreamFailed
    | StoppedAbruptly
    | TimedOut
    | Closed
    | InvalidArguments

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:124-130
  type Upstream = Sending | Completed | Failed | Cancelled | Stopped

  // fraktor-added: what the two sides see, compared after every step of a replay. `answer` and `got` belong to
  // the last step, `lastByte` is the number of the last byte that a read has returned.
  type Seen = { answer: Answer, got: int, lastByte: int, demand: bool, upstream: Upstream }

  // fraktor-added: what they see, and the state between them. `rest` is what the reader left of the chunk that
  // it reads, `heard` counts its messages on the way to the stage, and `told` all of them. `ending` is the end
  // that waits in the queue. `lost` counts the bytes that a failed read had copied, and
  // `wanted` is the length of the read, if the last step was one.
  type State = {
    seen: Seen,
    chunks: int,
    queued: int,
    rest: int,
    ending: Set[Signal],
    started: bool,
    atEnd: bool,
    closed: bool,
    heard: int,
    told: int,
    closing: bool,
    lost: int,
    wanted: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | UpstreamSends
    | UpstreamSendsAnEmptyChunk
    | UpstreamCompletes
    | UpstreamFails
    | StreamStops
    | ReaderReads({ len: int })
    | ReaderReadsNothing
    | ReaderWaitsFor({ len: int, signal: Signal })
    | ReaderMisreads
    | ReaderCloses
    | StageHearsTheReader
    | MutantReaderReads({ len: int })
    | MutantReaderWaitsFor({ len: int, signal: Signal })
    | MutantReaderCloses
    | MutantUpstreamSends
    | MutantStageHearsTheReader

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:82-85
  pure val initial: State = {
    seen: { answer: NotAsked, got: 0, lastByte: 0, demand: true, upstream: Sending },
    chunks: 0, queued: 0, rest: 0, ending: Set(), started: false, atEnd: false, closed: false,
    heard: 0, told: 0, closing: false, lost: 0, wanted: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:78-80
  // `Initialized` keeps its slot until the first read. The last free slot is for the end of the stream.
  pure def hasRoom(s: State): bool = CAPACITY - s.queued - (if (s.started) 0 else 1) > 1

  // fraktor-added: only a step of the reader has an answer.
  pure def quiet(s: State): State = { ...s, wanted: 0, seen: { ...s.seen, answer: NotAsked, got: 0 } }

  // fraktor-added: the answer of a step of the reader.
  pure def answered(s: State, answer: Answer, got: int): State =
    { ...s, seen: { ...s.seen, answer: answer, got: got, lastByte: s.seen.lastByte + got } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:87-95
  pure def sent(s: State): State = {
    val added = { ...s, chunks: s.chunks + 1, queued: s.queued + 1 }
    { ...added, seen: { ...s.seen, demand: hasRoom(added) } }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:97-111
  // The stage hears nothing any more.
  pure def ended(s: State, ending: Signal, upstream: Upstream): State = { ...s,
    ending: Set(ending), heard: 0, closing: false, seen: { ...s.seen, demand: false, upstream: upstream } }

  // fraktor-added: the state behind one signal.
  pure def signalled(s: State, signal: Signal): State = match signal {
    | Chunk => sent(s)
    | Completion => ended(s, Completion, Completed)
    | Failure => ended(s, Failure, Failed)
    | Stop => ended(s, Stop, Stopped)
  }

  // fraktor-added: the stage runs.
  pure def isRunning(s: State): bool = s.seen.upstream == Sending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:46
  // A message to a stage that is gone is dropped.
  pure def acknowledged(s: State): State =
    if (isRunning(s)) { ...s, heard: s.heard + 1, told: s.told + 1 } else s

  // fraktor-added: the bytes that a read can take without waiting.
  pure def available(s: State): int = s.rest + CHUNK * s.queued

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:97-111
  pure def failureOf(ending: Set[Signal]): Answer =
    if (ending.contains(Failure)) UpstreamFailed else StoppedAbruptly

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:171-183
  pure def nothingFound(s: State): State =
    if (s.ending == Set()) answered(s, TimedOut, 0)
    else if (s.ending == Set(Completion)) answered({ ...s, atEnd: true, ending: Set() }, EndOfStream, 0)
    else answered({ ...s, atEnd: true, ending: Set() }, failureOf(s.ending), 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:193-228
  // One read tells the stage once, whatever number of chunks it has finished.
  pure def copied(s: State, len: int): State = {
    val n = if (len < available(s)) len else available(s)
    val left = available(s) - n
    val first = if (s.rest > 0) s.rest else CHUNK
    val taken = { ...s, queued: left / CHUNK, rest: left % CHUNK }
    answered(if (n >= first) acknowledged(taken) else taken, Bytes, n)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:240-255
  // A read that wants more than there is looks at the end as well. A failure then takes the place of the bytes,
  // and the reader does not remember it.
  pure def read(s: State, len: int): State = {
    val awake = { ...s, started: true, wanted: len }
    if (s.closed) answered({ ...s, wanted: len }, Closed, 0)
    else if (s.atEnd) answered(awake, EndOfStream, 0)
    else if (available(s) == 0) nothingFound(awake)
    else if (len <= available(s) or s.ending == Set()) copied(awake, len)
    else if (s.ending == Set(Completion)) copied({ ...awake, atEnd: true, ending: Set() }, len)
    else answered({ ...awake, queued: 0, rest: 0, ending: Set(), lost: s.lost + available(s) }, failureOf(s.ending), 0)
  }

  // fraktor-added: a read finds nothing, and waits.
  pure def waits(s: State): bool =
    and { not(s.closed), not(s.atEnd), available(s) == 0, s.ending == Set() }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:70-80
  pure def heardByTheStage(s: State): State =
    if (s.heard > 0) { ...s, heard: s.heard - 1, seen: { ...s.seen, demand: s.seen.demand or hasRoom(s) } }
    else ended(s, Stop, Cancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:91
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:87-95
  action upstreamSends: bool = all {
    state.seen.demand, state.chunks < MAX_CHUNKS,
    state' = quiet(sent(state)), lastAction' = UpstreamSends,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:103-112
  action upstreamSendsAnEmptyChunk: bool = all {
    state.seen.demand,
    state' = quiet(state), lastAction' = UpstreamSendsAnEmptyChunk,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:97-101
  action upstreamCompletes: bool = all {
    isRunning(state),
    state' = quiet(signalled(state, Completion)), lastAction' = UpstreamCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:103-107
  action upstreamFails: bool = all {
    isRunning(state),
    state' = quiet(signalled(state, Failure)), lastAction' = UpstreamFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:250-259
  action streamStops: bool = all {
    isRunning(state),
    state' = quiet(signalled(state, Stop)), lastAction' = StreamStops,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:158-191
  action readerReads(len: int): bool = all { state' = read(state, len), lastAction' = ReaderReads({ len: len }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:274-284
  action readerReadsNothing: bool = all { state' = answered(quiet(state), Bytes, 0), lastAction' = ReaderReadsNothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:90-101
  action readerWaitsFor(len: int, signal: Signal): bool = all {
    isRunning(state), waits(state), signal == Chunk implies (state.seen.demand and state.chunks < MAX_CHUNKS),
    state' = read(signalled({ ...state, started: true }, signal), len),
    lastAction' = ReaderWaitsFor({ len: len, signal: signal }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:156-164
  action readerMisreads: bool = all {
    state' = answered(quiet(state), InvalidArguments, 0),
    lastAction' = ReaderMisreads,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:202-207
  action readerCloses: bool = all {
    state' = quiet({ ...state, closed: true, closing: not(state.closed) and isRunning(state) or state.closing }),
    lastAction' = ReaderCloses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:70-74
  action stageHearsTheReader: bool = all {
    state.heard > 0 or state.closing,
    state' = quiet(heardByTheStage(state)), lastAction' = StageHearsTheReader,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet len = LENGTHS.oneOf()
    nondet signal = SIGNALS.oneOf()
    any {
      upstreamSends, upstreamSendsAnEmptyChunk, upstreamCompletes, upstreamFails, streamStops, readerReads(len),
      readerReadsNothing, readerWaitsFor(len, signal), readerMisreads, readerCloses, stageHearsTheReader,
    }
  }

  // fraktor-added: negative control, a chunk that is only partly read counts as read.
  action mutantReaderTellsTooEarly(len: int): bool = all {
    state' = acknowledged(read(state, len)), lastAction' = MutantReaderReads({ len: len }),
  }

  // fraktor-added: negative control, a chunk that is read to its end is kept a secret.
  action mutantReaderTellsNothing(len: int): bool = all {
    state' = { ...read(state, len), heard: state.heard, told: state.told }, lastAction' = MutantReaderReads({ len: len }),
  }

  // fraktor-added: negative control, `close` counts the chunk that it drops as read.
  action mutantCloseTellsOfADroppedChunk: bool = all {
    isRunning(state), not(state.closed), state.rest > 0,
    state' = quiet({ ...acknowledged(state), closed: true, closing: true }), lastAction' = MutantReaderCloses,
  }

  // fraktor-added: negative control, a read that a failure ends returns the bytes in front of the failure.
  action mutantReaderHidesTheFailure(len: int): bool = all {
    state.ending == Set(Failure), len > available(state),
    state' = copied({ ...state, wanted: len }, len), lastAction' = MutantReaderReads({ len: len }),
  }

  // fraktor-added: negative control, the end of the stream overtakes the data.
  action mutantEndOvertakesTheData(len: int): bool = all {
    state.ending == Set(Completion),
    state' = answered({ ...state, atEnd: true }, EndOfStream, 0), lastAction' = MutantReaderReads({ len: len }),
  }

  // fraktor-added: negative control, a stop leaves the reader waiting.
  action mutantStopWakesNobody(len: int): bool = all {
    waits(state),
    state' = answered(ended(state, Stop, Stopped), TimedOut, 0),
    lastAction' = MutantReaderWaitsFor({ len: len, signal: Stop }),
  }

  // fraktor-added: negative control, the stage asks for a chunk that has no slot.
  action mutantStageAsksWithoutRoom: bool = all {
    state' = quiet({ ...sent(state), seen: { ...state.seen, demand: true } }), lastAction' = MutantUpstreamSends,
  }

  // fraktor-added: negative control, the stage does not ask when the reader has finished a chunk.
  action mutantStageAsksNoMore: bool = all {
    state.heard > 0,
    state' = quiet({ ...state, heard: state.heard - 1 }), lastAction' = MutantStageHearsTheReader,
  }

  // fraktor-added: negative control, the stage goes on when the reader has closed.
  action mutantCloseCancelsNothing: bool = all {
    state.closing, state.heard == 0,
    state' = quiet({ ...state, closing: false }), lastAction' = MutantStageHearsTheReader,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:88-89
  val theEndHasASlot: bool = state.queued + (if (state.started) 0 else 1) + 1 <= CAPACITY

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:78-80
  val asksOnlyWithRoom: bool = state.seen.demand implies (isRunning(state) and hasRoom(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:193-199
  // Without a demand and with room, a chunk is being read, or the news that it was read is on its way.
  val asksWhenAChunkIsRead: bool =
    (isRunning(state) and not(state.seen.demand) and hasRoom(state)) implies (state.rest > 0 or state.heard > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:193-199
  val tellsOnlyOfFinishedChunks: bool =
    state.told <= state.chunks - state.queued - (if (state.rest > 0) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:166-195
  val everyByteArrivesInOrder: bool =
    state.seen.lastByte + available(state) + state.lost == CHUNK * state.chunks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:206-220
  val onlyAFailureLosesBytes: bool = state.lost > 0 implies Set(Failed, Stopped).contains(state.seen.upstream)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:132-144
  val theEndComesBehindTheData: bool = state.atEnd implies available(state) == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:240-255
  val shortReadMeetsNoFailure: bool =
    (state.seen.answer == Bytes and state.seen.got < state.wanted) implies (state.ending == Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:90-101
  val timesOutOnlyWithoutNews: bool =
    state.seen.answer == TimedOut implies (available(state) == 0 and state.ending == Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:201-207
  val closeCancels: bool = (state.closed and isRunning(state)) implies state.closing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:59-285
  val invariant: bool = and {
    theEndHasASlot,
    asksOnlyWithRoom,
    asksWhenAChunkIsRead,
    tellsOnlyOfFinishedChunks,
    everyByteArrivesInOrder,
    onlyAFailureLosesBytes,
    theEndComesBehindTheData,
    shortReadMeetsNoFailure,
    timesOutOnlyWithoutNews,
    closeCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:66-78
  run readsAcrossChunksTest = init
    .then(upstreamSends).then(upstreamSends).then(readerReads(1)).expect(state.seen.lastByte == 1 and invariant)
    .then(readerReads(2)).expect(state.seen.lastByte == 3 and state.heard == 1 and invariant)
    .then(readerReads(2)).expect(state.seen.got == 1 and state.seen.lastByte == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:146-154
  run chunkIsAskedForWhenTheLastIsReadTest = init
    .then(upstreamSends).then(upstreamSends).expect(not(state.seen.demand) and invariant)
    .then(readerReads(1)).expect(not(state.seen.demand) and state.heard == 0 and invariant)
    .then(readerReads(1)).then(stageHearsTheReader).expect(state.seen.demand and invariant)
    .then(upstreamSends).expect(state.seen.demand and invariant)
    .then(upstreamSends).expect(not(state.seen.demand) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:166-180
  run oneReadOfSeveralChunksAsksOnceTest = init
    .then(readerReads(1)).expect(state.seen.answer == TimedOut and invariant)
    .then(upstreamSends).then(upstreamSends).then(upstreamSends).expect(not(state.seen.demand) and invariant)
    .then(readerReads(5)).expect(state.seen.got == 5 and state.heard == 1 and invariant)
    .then(stageHearsTheReader).then(readerReads(5)).expect(state.seen.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:78-80
  run newsWithoutRoomAsksForNothingTest = init
    .then(readerReads(1)).then(upstreamSends).then(readerReads(2))
    .then(upstreamSends).then(upstreamSends).then(upstreamSends).then(stageHearsTheReader)
    .expect(not(state.seen.demand) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:90-101
  run blockedReadGetsTheNextChunkTest = init
    .then(readerWaitsFor(2, Chunk)).expect(state.seen.got == 2 and invariant)
    .then(stageHearsTheReader).then(upstreamCompletes).then(readerReads(1))
    .expect(state.seen.answer == EndOfStream and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:103-112
  run emptyChunkWakesNobodyTest = init
    .then(upstreamSendsAnEmptyChunk).expect(state.seen.demand and invariant)
    .then(readerReads(1)).expect(state.seen.answer == TimedOut and invariant)
    .then(readerWaitsFor(1, Completion)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:132-144
  run completionComesBehindTheDataTest = init
    .then(upstreamSends).then(upstreamCompletes).then(readerReads(3))
    .expect(state.seen.got == 2 and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:206-220
  run failureComesBehindTheDataTest = init
    .then(upstreamSends).then(upstreamFails).then(readerReads(2)).expect(state.seen.got == 2 and invariant)
    .then(readerReads(1)).expect(state.seen.answer == UpstreamFailed and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:240-255
  run failureTakesThePlaceOfTheBytesTest = init
    .then(upstreamSends).then(upstreamFails).then(readerReads(1)).then(readerReads(3))
    .expect(state.seen.answer == UpstreamFailed and state.lost == 1 and invariant)
    .then(readerReads(1)).expect(state.seen.answer == TimedOut and invariant)
    .then(readerReads(1)).expect(state.seen.answer == TimedOut and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:261-272
  run failureWakesTheReaderTest = init
    .then(readerWaitsFor(5, Failure)).expect(state.seen.answer == UpstreamFailed and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:250-259
  run stopWakesTheReaderTest = init
    .then(readerWaitsFor(1, Stop)).expect(state.seen.answer == StoppedAbruptly and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:250-259
  run stopBeforeTheFirstReadTest = init
    .then(streamStops).then(readerReads(1)).expect(state.seen.answer == StoppedAbruptly and invariant)
    .then(readerReads(1)).expect(state.seen.answer == EndOfStream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:124-130
  run closeCancelsTheUpstreamTest = init
    .then(upstreamSends).then(readerReads(1)).then(readerCloses).expect(state.heard == 0 and invariant)
    .then(stageHearsTheReader).expect(state.seen.upstream == Cancelled and invariant)
    .then(readerReads(1)).expect(state.seen.answer == Closed and invariant)
    .then(readerCloses).expect(state.seen.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:201-207
  run closeComesBehindTheNewsTest = init
    .then(upstreamSends).then(upstreamSends).then(readerReads(2)).then(readerCloses)
    .then(stageHearsTheReader).expect(state.seen.demand and state.seen.upstream == Sending and invariant)
    .then(stageHearsTheReader).expect(state.seen.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:193-207
  // The read finishes two chunks and begins a third. It tells the stage once, and `close` tells it nothing of the
  // chunk that it drops.
  run closeComesBehindOneNewsOfTwoChunksTest = init
    .then(readerReads(1)).then(upstreamSends).then(upstreamSends).then(upstreamSends)
    .then(readerReads(5)).expect(state.seen.got == 5 and state.rest == 1 and state.heard == 1 and invariant)
    .then(readerCloses).expect(state.heard == 1 and invariant)
    .then(stageHearsTheReader).expect(state.seen.demand and state.seen.upstream == Sending and invariant)
    .then(stageHearsTheReader).expect(state.seen.upstream == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala:156-164
  run wrongAndEmptyReadsTakeNothingTest = init
    .then(upstreamSends).then(readerMisreads).expect(state.seen.answer == InvalidArguments and invariant)
    .then(readerReadsNothing).expect(state.seen.answer == Bytes and state.seen.got == 0 and invariant)
    .then(readerCloses).then(readerReadsNothing).expect(state.seen.answer == Bytes and invariant)
    .then(readerMisreads).expect(state.seen.answer == InvalidArguments and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReaderTellsTooEarlyTest = init
    .then(upstreamSends).then(upstreamSends).then(mutantReaderTellsTooEarly(1)).expect(not(tellsOnlyOfFinishedChunks))
    .then(stageHearsTheReader)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReaderTellsNothingTest = init
    .then(upstreamSends).then(upstreamSends).then(mutantReaderTellsNothing(2)).expect(not(asksWhenAChunkIsRead))
    .then(readerCloses).then(stageHearsTheReader)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCloseTellsOfADroppedChunkTest = init
    .then(upstreamSends).then(readerReads(1)).then(mutantCloseTellsOfADroppedChunk)
    .expect(not(tellsOnlyOfFinishedChunks)).then(stageHearsTheReader)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReaderHidesTheFailureTest = init
    .then(upstreamSends).then(upstreamFails).then(readerReads(1)).then(mutantReaderHidesTheFailure(3))
    .expect(not(shortReadMeetsNoFailure))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEndOvertakesTheDataTest = init
    .then(upstreamSends).then(upstreamCompletes).then(mutantEndOvertakesTheData(1)).expect(not(theEndComesBehindTheData))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopWakesNobodyTest = init.then(mutantStopWakesNobody(1)).expect(not(timesOutOnlyWithoutNews))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStageAsksWithoutRoomTest = init
    .then(upstreamSends).then(mutantStageAsksWithoutRoom).expect(not(asksOnlyWithRoom))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStageAsksNoMoreTest = init
    .then(upstreamSends).then(upstreamSends).then(readerReads(2)).then(mutantStageAsksNoMore)
    .expect(not(asksWhenAChunkIsRead))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCloseCancelsNothingTest = init
    .then(readerCloses).then(mutantCloseCancelsNothing).expect(not(closeCancels))
}
