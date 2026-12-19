// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the blocking stream converters: the InputStream
// sink adapter (asInputStream), the OutputStream source adapter (asOutputStream), the
// InputStream source (fromInputStream) and the OutputStream sink (fromOutputStream)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSinkStage.scala:53-256
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamSourceStage.scala:37-123
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:40-142
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:35-104
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) a chunk polled into the adapter and only partly read is acknowledged after it is consumed,
//   (2) a stage dropped while the reader or writer still waits wakes it with an error (no hang),
//   (3) an acknowledgement callback arriving while a pull is outstanding does not pull twice.
// spec-kind: interface
module io_stream_converters {
  pure val MAX_BUFFER = 2
  pure val CAPACITY = MAX_BUFFER + 2

  // InputStreamSinkStage.scala:78-80 — the stage pulls only with spare queue capacity
  pure def mayPull(queueRemaining: int, alreadyPulled: bool): bool = queueRemaining > 1 and not(alreadyPulled)

  // InputStreamSinkStage.scala:158-164 — read argument validation and the zero-length read
  pure def readArgsValid(arrayLength: int, begin: int, readLength: int): bool =
    arrayLength > 0 and begin >= 0 and readLength >= 0 and begin + readLength <= arrayLength

  // One input sequence, observed independently through poll_read, read_range and Read::read.
  // 0 ongoing, 1 EOF, 2 error, 3 data timeout, 4 partial success.
  type ReaderResult = { kernel: int, rangeRead: int, stdRead: int }
  pure def sameResult(n: int): ReaderResult = { kernel: n, rangeRead: n, stdRead: n }

  // queue terminal marker: 0 = none, 1 = Finished, 2 = Failed, 3 = Failed before start
  type ConvertersState = {
    queued: int,
    marker: int,
    pulled: bool,
    pullsOutstanding: int,
    detached: bool,
    partlyRead: bool,
    acksSent: int,
    pendingAcks: int,
    initPending: bool,
    chunksTaken: int,
    chunksDropped: int,
    stageAlive: bool,
    completionSignalled: bool,
    readerResult: ReaderResult,
    failedAfterCopy: bool,
    adapterClosed: bool,
    permits: int,
    inFlightSends: int,
    emitted: int,
    writerBlocked: bool,
    writerResult: int,
    outStageAlive: bool,
    issCloses: int,
    issMat: int,
    issMatCompletions: int,
    issStopped: bool,
    ossMat: int,
    ossMatCompletions: int,
    ossCloses: int,
    ossStopped: bool,
  }

  var st: ConvertersState

  pure val initialState: ConvertersState = {
    queued: 0, marker: 0, pulled: true, pullsOutstanding: 1, detached: false, partlyRead: false,
    acksSent: 0, pendingAcks: 0, initPending: true, chunksTaken: 0, chunksDropped: 0, stageAlive: true, completionSignalled: false, readerResult: sameResult(0),
    failedAfterCopy: false,
    adapterClosed: false, permits: MAX_BUFFER, inFlightSends: 0, emitted: 0, writerBlocked: false,
    writerResult: 0, outStageAlive: true,
    issCloses: 0, issMat: 0, issMatCompletions: 0, issStopped: false,
    ossMat: 0, ossMatCompletions: 0, ossCloses: 0, ossStopped: false,
  }

  action init: bool = st' = initialState

  // Rust (2): releasing an unstarted stage drops StageEnd without ever queuing Initialized.
  action initDropped: bool = st' = {
    ...initialState, pulled: false, pullsOutstanding: 0, stageAlive: false, marker: 3,
  }

  action readerInitFailed: bool = all {
    not(st.adapterClosed), st.initPending, st.marker == 3, st.readerResult.kernel == 0,
    st' = { ...st, readerResult: sameResult(2) },
  }

  // InputStreamSinkStage.scala:64, 82-84 — the queue of maxBuffer + 2 starts with Initialized
  val queueSlotsUsed: int = st.queued + (if (st.initPending) 1 else 0)

  // InputStreamSinkStage.scala:87-95 — an element is queued; pull again while capacity allows
  action sinkOnPush: bool = all {
    st.stageAlive, st.pulled, mayPull(CAPACITY - queueSlotsUsed, false),
    st' = { ...st, queued: st.queued + 1,
            pulled: mayPull(CAPACITY - (queueSlotsUsed + 1), false),
            pullsOutstanding: if (mayPull(CAPACITY - (queueSlotsUsed + 1), false)) 1 else 0 },
  }

  // InputStreamSinkStage.scala:97-101 — upstream finish queues Finished and completes the stage
  action sinkUpstreamFinish: bool = all {
    st.stageAlive, st.marker == 0,
    st' = { ...st, marker: 1, completionSignalled: true, stageAlive: false, pulled: false, pullsOutstanding: 0 },
  }

  action sinkUpstreamFails: bool = all {
    st.stageAlive, st.marker == 0,
    st' = { ...st, marker: 2, completionSignalled: true, stageAlive: false, pulled: false, pullsOutstanding: 0 },
  }

  // InputStreamSinkStage.scala:109-111 — Rust (2): an abrupt stop queues Failed so a reader wakes
  action sinkAbruptStop: bool = all {
    st.stageAlive,
    st' = { ...st, marker: if (st.completionSignalled) st.marker else 2, stageAlive: false, pulled: false,
            pullsOutstanding: 0 },
  }

  // InputStreamSinkStage.scala:230-237 — the first read removes Initialized from the queue
  action readerInit: bool = all {
    not(st.adapterClosed), st.initPending, st.marker != 3,
    st' = { ...st, initPending: false },
  }

  // InputStreamSinkStage.scala:240-246 — the adapter polls a chunk into detachedChunk
  action readerTakeChunk: bool = all {
    not(st.adapterClosed), not(st.initPending), not(st.detached), st.queued > 0, st.readerResult.kernel == 0,
    st' = { ...st, queued: st.queued - 1, detached: true, chunksTaken: st.chunksTaken + 1 },
  }

  // InputStreamSinkStage.scala:221-224 — Rust (1): a read smaller than the chunk keeps the rest
  action readerPartialRead: bool = all {
    st.detached, not(st.partlyRead),
    st' = { ...st, partlyRead: true },
  }

  // InputStreamSinkStage.scala:193-198 — consuming the chunk acknowledges it to the stage
  action readerFinishChunk: bool = all {
    st.detached,
    st' = { ...st, detached: false, partlyRead: false, acksSent: st.acksSent + 1, pendingAcks: st.pendingAcks + 1 },
  }

  // InputStreamSinkStage.scala:70-72, 78-80 — the acknowledgement callback pulls if allowed
  action stageOnAck: bool = all {
    st.stageAlive, st.pendingAcks > 0, not(st.pulled), mayPull(CAPACITY - queueSlotsUsed, false),
    st' = { ...st, pulled: true, pullsOutstanding: 1, pendingAcks: st.pendingAcks - 1 },
  }

  // InputStreamSinkStage.scala:78-80 — without spare capacity the acknowledgement returns without pulling
  action stageOnAckWithoutCapacity: bool = all {
    st.stageAlive, st.pendingAcks > 0, not(st.pulled), not(mayPull(CAPACITY - queueSlotsUsed, false)),
    st' = { ...st, pendingAcks: st.pendingAcks - 1 },
  }

  // Rust (3): an acknowledgement while a pull is outstanding does not pull again
  action stageOnAckWhilePulled: bool = all {
    st.stageAlive, st.pendingAcks > 0, st.pulled,
    st' = { ...st, pendingAcks: st.pendingAcks - 1 },
  }

  // InputStreamSinkStage.scala:171-182, 247-250 — the reader sees -1 or an IOException
  action readerSeeMarker: bool = all {
    not(st.adapterClosed), not(st.initPending), not(st.detached), st.queued == 0, st.marker != 0, st.readerResult.kernel == 0,
    st' = { ...st, readerResult: sameResult(if (st.marker == 1) 1 else 2) },
  }

  // A trailing failure skips the ack. Read::read reports the copied count first.
  action readerReadThroughFailure: bool = all {
    st.detached, st.queued == 0, st.marker == 2, st.readerResult.kernel == 0,
    st' = { ...st, detached: false, partlyRead: false, chunksDropped: st.chunksDropped + 1,
            readerResult: { kernel: 2, rangeRead: 2, stdRead: 4 }, failedAfterCopy: true },
  }

  // The kernel returns EOF. Only the blocking reader has a timer to repeat the data wait
  // after grabDataChunk consumed Failed (InputStreamSinkStage.scala:171-181, 250).
  action readerAfterFailure: bool = all {
    not(st.adapterClosed), st.readerResult.kernel == 2 or st.failedAfterCopy,
    st' = { ...st, readerResult: if (st.failedAfterCopy)
      { kernel: 1, rangeRead: 3, stdRead: if (st.readerResult.stdRead == 4) 2 else 3 }
      else sameResult(1) },
  }

  // InputStreamSinkStage.scala:201-207 — close() tells a live stage to complete and drops the
  // detached chunk without acknowledging it
  action readerClose: bool = all {
    not(st.adapterClosed),
    st' = { ...st, adapterClosed: true, stageAlive: false, completionSignalled: true, pulled: false,
            pullsOutstanding: 0, detached: false, partlyRead: false,
            chunksDropped: st.chunksDropped + (if (st.detached) 1 else 0) },
  }

  // OutputStreamSourceStage.scala:84-92 — a write takes a permit and sends to the stage
  action writerWrite: bool = all {
    st.outStageAlive, st.writerResult == 0, not(st.writerBlocked), st.permits > 0,
    st' = { ...st, permits: st.permits - 1, inFlightSends: st.inFlightSends + 1 },
  }

  // OutputStreamSourceStage.scala:85-87 — without a permit the writer blocks
  action writerBlocks: bool = all {
    st.outStageAlive, st.writerResult == 0, not(st.writerBlocked), st.permits == 0,
    st' = { ...st, writerBlocked: true },
  }

  // OutputStreamSourceStage.scala:62-63 — the emit releases the permit afterwards
  action stageEmitSend: bool = all {
    st.outStageAlive, st.inFlightSends > 0,
    st' = { ...st, emitted: st.emitted + 1,
            inFlightSends: if (st.writerBlocked) st.inFlightSends else st.inFlightSends - 1,
            permits: if (st.writerBlocked) st.permits else st.permits + 1,
            writerBlocked: false },
  }

  // OutputStreamSourceStage.scala:64-65, 116-121 — close completes the stage
  action writerClose: bool = all {
    st.outStageAlive, st.writerResult == 0, not(st.writerBlocked), st.inFlightSends == 0,
    st' = { ...st, outStageAlive: false, writerResult: 1 },
  }

  // OutputStreamSourceSpec "not leave blocked threads" — Rust (2): a stopped stage fails the
  // pending sends and wakes a blocked writer with an IOException
  action outStageStops: bool = all {
    st.outStageAlive,
    st' = { ...st, outStageAlive: false, inFlightSends: 0, writerBlocked: false,
            writerResult: if (st.writerResult == 0) 2 else st.writerResult },
  }

  // InputStreamSource.scala:71-79, 115-119 — read -1 closes the stream and succeeds
  action issReadEnd: bool = all {
    not(st.issStopped),
    st' = { ...st, issCloses: 1, issMat: if (st.issMat == 0) 1 else st.issMat,
            issMatCompletions: if (st.issMat == 0) 1 else st.issMatCompletions, issStopped: true },
  }

  // InputStreamSource.scala:80-84, 121-124 — a read failure closes the stream and fails
  action issReadFails: bool = all {
    not(st.issStopped),
    st' = { ...st, issCloses: 1, issMat: if (st.issMat == 0) 2 else st.issMat,
            issMatCompletions: if (st.issMat == 0) 1 else st.issMatCompletions, issStopped: true },
  }

  // InputStreamSource.scala:86-100 — a cancel closes the stream; non-failure cancel succeeds
  action issCancel: bool = all {
    not(st.issStopped),
    st' = { ...st, issCloses: 1, issMat: if (st.issMat == 0) 1 else st.issMat,
            issMatCompletions: if (st.issMat == 0) 1 else st.issMatCompletions, issStopped: true },
  }

  // InputStreamSource.scala:102-113 — Rust (2): an abrupt stop closes the stream and fails
  action issAbruptStop: bool = all {
    not(st.issStopped),
    st' = { ...st, issCloses: 1, issMat: if (st.issMat == 0) 2 else st.issMat,
            issMatCompletions: if (st.issMat == 0) 1 else st.issMatCompletions, issStopped: true },
  }

  // OutputStreamGraphStage.scala:60-77 — a write or upstream failure fails the IOResult first
  action ossFails: bool = all {
    not(st.ossStopped), st.ossMat == 0,
    st' = { ...st, ossMat: 2, ossMatCompletions: 1 },
  }

  // OutputStreamGraphStage.scala:88-99 — postStop flushes and closes; success only if still pending
  action ossPostStop: bool = all {
    not(st.ossStopped),
    st' = { ...st, ossStopped: true, ossCloses: 1, ossMat: if (st.ossMat == 0) 1 else st.ossMat,
            ossMatCompletions: if (st.ossMat == 0) 1 else st.ossMatCompletions },
  }

  action idle: bool = st' = st

  action step: bool = any {
    sinkOnPush,
    sinkUpstreamFinish,
    sinkUpstreamFails,
    sinkAbruptStop,
    readerInit,
    readerInitFailed,
    readerTakeChunk,
    readerPartialRead,
    readerFinishChunk,
    stageOnAck,
    stageOnAckWithoutCapacity,
    stageOnAckWhilePulled,
    readerSeeMarker,
    readerReadThroughFailure,
    readerAfterFailure,
    readerClose,
    writerWrite,
    writerBlocks,
    stageEmitSend,
    writerClose,
    outStageStops,
    issReadEnd,
    issReadFails,
    issCancel,
    issAbruptStop,
    ossFails,
    ossPostStop,
    idle,
  }

  // --- Invariants ---
  val queueWithinCapacity = queueSlotsUsed + 1 <= CAPACITY
  val atMostOnePullOutstanding = st.pullsOutstanding <= 1
  // InputStreamSinkStage.scala:193-207 — every consumed chunk is acknowledged once and a chunk dropped
  // by close() or a failed read never is, closed adapter or not
  val ackOnlyAfterChunkConsumed = st.acksSent + st.chunksDropped + (if (st.detached) 1 else 0) == st.chunksTaken
  val stoppedStageWakesReader = (not(st.stageAlive) and not(st.adapterClosed)) implies st.marker != 0
  val blockingTimeoutAfterCopy = and {
    (st.readerResult.rangeRead == 3) == (st.readerResult.kernel == 1 and st.failedAfterCopy),
    (st.readerResult.stdRead == 4) == (st.readerResult.kernel == 2 and st.failedAfterCopy),
  }
  val permitsConserved = not(st.outStageAlive) or st.permits + st.inFlightSends == MAX_BUFFER
  // OutputStreamSourceStage.scala:63, 85 — a released permit goes to the blocked writer, so a live
  // stage never leaves a writer blocked while a permit is free
  val writerBlockedOnlyWithoutPermits = (st.outStageAlive and st.writerBlocked) implies st.permits == 0
  val stoppedStageReleasesWriter = not(st.outStageAlive) implies (not(st.writerBlocked) and st.inFlightSends == 0)

  val resourceStreamsClosedOnce = st.issCloses <= 1 and st.ossCloses <= 1 and
    (st.issStopped implies st.issCloses == 1) and (st.ossStopped implies st.ossCloses == 1)
  val firstIoResultWins = st.issMatCompletions <= 1 and st.ossMatCompletions <= 1

  val invariant = and {
    queueWithinCapacity,
    atMostOnePullOutstanding,
    ackOnlyAfterChunkConsumed,
    stoppedStageWakesReader,
    blockingTimeoutAfterCopy,
    permitsConserved,
    writerBlockedOnlyWithoutPermits,
    stoppedStageReleasesWriter,
    resourceStreamsClosedOnce,
    firstIoResultWins,
  }

  // --- Negative-control bug actions ---
  action bugPushBeyondCapacity: bool = all {
    st.stageAlive, queueSlotsUsed + 1 == CAPACITY,
    st' = { ...st, queued: st.queued + 1 },
  }

  action bugDoublePullOnAck: bool = all {
    st.stageAlive, st.pulled,
    st' = { ...st, pullsOutstanding: st.pullsOutstanding + 1 },
  }

  action bugAckPartialChunk: bool = all {
    st.detached, st.partlyRead,
    st' = { ...st, acksSent: st.acksSent + 1 },
  }

  action bugAbruptStopWithoutMarker: bool = all {
    st.stageAlive, not(st.completionSignalled),
    st' = { ...st, stageAlive: false, pulled: false, pullsOutstanding: 0 },
  }

  action bugEmitWithoutReleasingPermit: bool = all {
    st.outStageAlive, st.inFlightSends > 0, not(st.writerBlocked),
    st' = { ...st, inFlightSends: st.inFlightSends - 1, emitted: st.emitted + 1 },
  }

  action bugStopLeavesWriterBlocked: bool = all {
    st.outStageAlive, st.writerBlocked,
    st' = { ...st, outStageAlive: false },
  }

  action bugCloseAcksDetachedChunk: bool = all {
    not(st.adapterClosed), st.detached,
    st' = { ...st, adapterClosed: true, stageAlive: false, completionSignalled: true, pulled: false,
            pullsOutstanding: 0, detached: false, partlyRead: false, chunksDropped: st.chunksDropped + 1,
            acksSent: st.acksSent + 1 },
  }

  action bugFinishChunkWithoutAck: bool = all {
    st.detached,
    st' = { ...st, detached: false, partlyRead: false },
  }

  action bugEmitStrandsBlockedWriter: bool = all {
    st.outStageAlive, st.inFlightSends > 0, st.writerBlocked,
    st' = { ...st, emitted: st.emitted + 1, inFlightSends: st.inFlightSends - 1, permits: st.permits + 1 },
  }

  action bugCloseStreamTwice: bool = all {
    st.issStopped,
    st' = { ...st, issCloses: st.issCloses + 1 },
  }

  action bugPostStopOverridesFailure: bool = all {
    not(st.ossStopped), st.ossMat == 2,
    st' = { ...st, ossStopped: true, ossCloses: 1, ossMat: 1, ossMatCompletions: st.ossMatCompletions + 1 },
  }

  action mutantStep: bool = any { step, bugAckPartialChunk }

  // --- Positive witness runs ---
  run inputStreamReadsChunksTest =
    init
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerPartialRead)
      .then(readerFinishChunk)
      .then(stageOnAckWhilePulled)
      .then(sinkUpstreamFinish)
      .then(readerSeeMarker)
      .expect(and {
        invariant,
        st.readerResult == sameResult(1),
        st.acksSent == 1,
        mayPull(2, false),
        not(mayPull(1, false)),
        not(mayPull(3, true)),
        readArgsValid(4, 0, 0),
        not(readArgsValid(4, 2, 3)),
        not(readArgsValid(0, 0, 0)),
      })

  run inputStreamFailurePropagatesTest =
    init
      .then(sinkOnPush)
      .then(sinkUpstreamFails)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerFinishChunk)
      .then(readerSeeMarker)
      .then(readerAfterFailure)
      .expect(and { invariant, st.readerResult == sameResult(1) })

  run inputStreamDroppedBeforeStartTest =
    initDropped
      .then(readerInitFailed)
      .then(readerAfterFailure)
      .expect(and { invariant, st.readerResult == sameResult(1), st.initPending })

  run inputStreamReadThroughFailureTest =
    init
      .then(sinkOnPush)
      .then(sinkUpstreamFails)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerReadThroughFailure)
      .expect(and { invariant, st.readerResult == { kernel: 2, rangeRead: 2, stdRead: 4 } })
      .then(readerAfterFailure)
      .expect(and { invariant, st.readerResult == { kernel: 1, rangeRead: 3, stdRead: 2 } })
      .then(readerAfterFailure)
      .expect(and { invariant, st.readerResult == { kernel: 1, rangeRead: 3, stdRead: 3 }, st.acksSent == 0 })

  run inputStreamAbruptStopWakesReaderTest =
    init
      .then(sinkAbruptStop)
      .then(readerInit)
      .then(readerSeeMarker)
      .expect(and { invariant, st.readerResult == sameResult(2) })

  run inputStreamCapacityAfterInitTest =
    init
      .then(readerInit)
      .then(sinkOnPush)
      .then(sinkOnPush)
      .then(sinkOnPush)
      .expect(and { invariant, st.queued == MAX_BUFFER + 1, not(st.pulled) })

  run inputStreamAckWithoutCapacityTest =
    init
      .then(readerInit)
      .then(sinkOnPush)
      .then(sinkOnPush)
      .then(readerTakeChunk)
      .then(readerFinishChunk)
      .then(sinkOnPush)
      .then(sinkOnPush)
      .then(stageOnAckWithoutCapacity)
      .then(readerTakeChunk)
      .then(readerPartialRead)
      .expect(and { invariant, st.pendingAcks == 0, not(st.pulled), st.queued == MAX_BUFFER })

  run inputStreamCloseCompletesStageTest =
    init
      .then(sinkOnPush)
      .then(readerClose)
      .expect(and { invariant, not(st.stageAlive), st.adapterClosed })

  run inputStreamCloseDropsDetachedChunkTest =
    init
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerPartialRead)
      .then(readerClose)
      .expect(and { invariant, st.chunksDropped == 1, st.acksSent == 0, st.pendingAcks == 0 })

  run inputStreamBackpressureTest =
    init
      .then(sinkOnPush)
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerFinishChunk)
      .then(stageOnAck)
      .expect(and { invariant, st.pulled, st.pullsOutstanding == 1, st.queued == 1 })

  run outputStreamWritesAndClosesTest =
    init
      .then(writerWrite)
      .then(writerWrite)
      .then(writerBlocks)
      .then(stageEmitSend)
      .then(stageEmitSend)
      .then(stageEmitSend)
      .then(writerClose)
      .expect(and { invariant, st.writerResult == 1, st.emitted == 3, st.permits == MAX_BUFFER })

  run outputStreamStopReleasesBlockedWriterTest =
    init
      .then(writerWrite)
      .then(writerWrite)
      .then(writerBlocks)
      .then(outStageStops)
      .expect(and { invariant, st.writerResult == 2, not(st.writerBlocked) })

  // --- Negative-control runs ---
  run bugPushBeyondCapacityTest =
    init
      .then(sinkOnPush)
      .then(sinkOnPush)
      .then(bugPushBeyondCapacity)
      .expect(not(queueWithinCapacity) and not(invariant))

  run bugDoublePullOnAckTest =
    init
      .then(bugDoublePullOnAck)
      .expect(not(atMostOnePullOutstanding) and not(invariant))

  run bugAckPartialChunkTest =
    init
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerPartialRead)
      .then(bugAckPartialChunk)
      .expect(not(ackOnlyAfterChunkConsumed) and not(invariant))

  run bugAbruptStopWithoutMarkerTest =
    init
      .then(bugAbruptStopWithoutMarker)
      .expect(not(stoppedStageWakesReader) and not(invariant))

  run bugEmitWithoutReleasingPermitTest =
    init
      .then(writerWrite)
      .then(bugEmitWithoutReleasingPermit)
      .expect(not(permitsConserved) and not(invariant))

  run bugStopLeavesWriterBlockedTest =
    init
      .then(writerWrite)
      .then(writerWrite)
      .then(writerBlocks)
      .then(bugStopLeavesWriterBlocked)
      .expect(not(stoppedStageReleasesWriter) and not(invariant))

  run bugCloseAcksDetachedChunkTest =
    init
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(readerPartialRead)
      .then(bugCloseAcksDetachedChunk)
      .expect(not(ackOnlyAfterChunkConsumed) and not(invariant))

  run bugFinishChunkWithoutAckTest =
    init
      .then(sinkOnPush)
      .then(readerInit)
      .then(readerTakeChunk)
      .then(bugFinishChunkWithoutAck)
      .expect(not(ackOnlyAfterChunkConsumed) and not(invariant))

  run bugEmitStrandsBlockedWriterTest =
    init
      .then(writerWrite)
      .then(writerWrite)
      .then(writerBlocks)
      .then(bugEmitStrandsBlockedWriter)
      .expect(not(writerBlockedOnlyWithoutPermits) and not(invariant))

  run inputStreamSourceLifecycleTest =
    init
      .then(issReadEnd)
      .then(ossFails)
      .then(ossPostStop)
      .expect(and { invariant, st.issMat == 1, st.issCloses == 1, st.ossMat == 2, st.ossCloses == 1 })

  run inputStreamSourceFailuresTest =
    init
      .then(issReadFails)
      .expect(and { invariant, st.issMat == 2, st.issCloses == 1 })

  run inputStreamSourceCancelTest =
    init
      .then(issCancel)
      .expect(and { invariant, st.issMat == 1 })

  run inputStreamSourceAbruptStopTest =
    init
      .then(issAbruptStop)
      .then(ossPostStop)
      .expect(and { invariant, st.issMat == 2, st.ossMat == 1 })

  run bugCloseStreamTwiceTest =
    init
      .then(issCancel)
      .then(bugCloseStreamTwice)
      .expect(not(resourceStreamsClosedOnce) and not(invariant))

  run bugPostStopOverridesFailureTest =
    init
      .then(ossFails)
      .then(bugPostStopOverridesFailure)
      .expect(not(firstIoResultWins) and not(invariant))
}
