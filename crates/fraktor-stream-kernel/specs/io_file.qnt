// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of FileIO: the file sink (FileOutputStage) and the
// file source (FileSource) with read-ahead, materialized IOResult and channel lifecycle
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/FileOutputStage.scala:43-116
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/IOSources.scala:53-153
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/FileIO.scala:1-115
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) read-ahead chunks popped into emitMultiple are delivered before completion (inFlight),
//   (2) an element pushed but not written when the stage is torn down fails the IOResult
//       and still closes the channel once (Drop),
//   (3) a pull delivered while emitMultiple runs does not start another read-ahead.
module io_file {
  pure val MAX_WRITES = 2
  pure val MAX_READ_AHEAD = 2
  pure val FILE_CHUNKS = 3

  // FileIO / Attributes: the dispatcher attribute overrides the blocking-io default
  // 0 = blocking-io dispatcher, 1 = the dispatcher named by the attribute
  pure def selectDispatcher(hasOverride: bool): int = if (hasOverride) 1 else 0

  // IOSources.scala:125-128 — a short read marks end of file
  pure def isEndOfFile(readBytes: int, chunkSize: int): bool = readBytes <= 0 or readBytes < chunkSize

  // mat: 0 = pending, 1 = success, 2 = failure
  type FileState = {
    sinkOpened: bool,
    sinkWritten: int,
    sinkPending: bool,
    sinkMat: int,
    sinkMatCompletions: int,
    sinkReportedBytes: int,
    sinkAbrupt: bool,
    sinkCloses: int,
    sinkStopped: bool,
    srcOpened: bool,
    srcPosition: int,
    srcEof: bool,
    srcBuffered: int,
    srcInFlight: int,
    srcDelivered: int,
    srcMat: int,
    srcMatCompletions: int,
    srcCompleted: bool,
    srcCloses: int,
    srcStopped: bool,
  }

  var st: FileState

  val sinkTerminal: bool = st.sinkStopped
  val srcTerminal: bool = st.srcStopped

  action init: bool = st' = {
    sinkOpened: false, sinkWritten: 0, sinkPending: false, sinkMat: 0, sinkMatCompletions: 0,
    sinkReportedBytes: 0, sinkAbrupt: false, sinkCloses: 0, sinkStopped: false,
    srcOpened: false, srcPosition: 0, srcEof: false, srcBuffered: 0, srcInFlight: 0, srcDelivered: 0,
    srcMat: 0, srcMatCompletions: 0, srcCompleted: false, srcCloses: 0, srcStopped: false,
  }

  // FileOutputStage.scala:56-62 — preStart opens the channel and pulls
  action sinkOpen: bool = all {
    not(sinkTerminal), not(st.sinkOpened), st.sinkMat == 0,
    st' = { ...st, sinkOpened: true },
  }

  // FileOutputStage.scala:63-66, 100-110 — open failure fails the IOResult; nothing to close
  action sinkOpenFails: bool = all {
    not(sinkTerminal), not(st.sinkOpened), st.sinkMat == 0,
    st' = { ...st, sinkMat: 2, sinkMatCompletions: 1, sinkStopped: true },
  }

  // FileOutputStage.scala:70-71 — an element arrives; the write has not run yet
  action sinkPush: bool = all {
    not(sinkTerminal), st.sinkOpened, not(st.sinkPending), st.sinkMat == 0, st.sinkWritten < MAX_WRITES,
    st' = { ...st, sinkPending: true },
  }

  // FileOutputStage.scala:72-74 — the write succeeds and the stage pulls again
  action sinkWrite: bool = all {
    not(sinkTerminal), st.sinkPending,
    st' = { ...st, sinkPending: false, sinkWritten: st.sinkWritten + 1 },
  }

  // FileOutputStage.scala:75-79 — a failed write closes the channel and fails with the bytes so far
  action sinkWriteFails: bool = all {
    not(sinkTerminal), st.sinkPending,
    st' = { ...st, sinkPending: false, sinkCloses: 1, sinkMat: 2, sinkMatCompletions: 1,
            sinkReportedBytes: st.sinkWritten, sinkStopped: true },
  }

  // FileOutputStage.scala:87-90 — upstream finish closes and succeeds with the written bytes
  action sinkUpstreamFinish: bool = all {
    not(sinkTerminal), st.sinkOpened, not(st.sinkPending), st.sinkMat == 0,
    st' = { ...st, sinkCloses: 1, sinkMat: 1, sinkMatCompletions: 1, sinkReportedBytes: st.sinkWritten,
            sinkStopped: true },
  }

  // FileOutputStage.scala:82-85 — upstream failure closes and fails with the bytes so far
  action sinkUpstreamFails: bool = all {
    not(sinkTerminal), st.sinkOpened, not(st.sinkPending), st.sinkMat == 0,
    st' = { ...st, sinkCloses: 1, sinkMat: 2, sinkMatCompletions: 1, sinkReportedBytes: st.sinkWritten,
            sinkStopped: true },
  }

  // FileOutputStage.scala:92-98 — Rust (2): abrupt teardown with a pushed but unwritten element
  action sinkAbruptStop: bool = all {
    not(sinkTerminal), st.sinkMat == 0,
    st' = { ...st, sinkPending: false, sinkCloses: if (st.sinkOpened) 1 else 0, sinkMat: 2,
            sinkMatCompletions: 1, sinkAbrupt: true, sinkStopped: true },
  }

  // IOSources.scala:75-90 — preStart opens the channel or fails the IOResult
  action srcOpen: bool = all {
    not(srcTerminal), not(st.srcOpened), st.srcMat == 0,
    st' = { ...st, srcOpened: true },
  }

  action srcOpenFails: bool = all {
    not(srcTerminal), not(st.srcOpened), st.srcMat == 0,
    st' = { ...st, srcMat: 2, srcMatCompletions: 1, srcStopped: true },
  }

  // IOSources.scala:108-133 — read-ahead fills chunks until the limit or end of file
  action srcReadAhead: bool = all {
    not(srcTerminal), st.srcOpened, not(st.srcEof), st.srcInFlight == 0, st.srcBuffered < MAX_READ_AHEAD,
    st.srcPosition < FILE_CHUNKS,
    st' = { ...st, srcBuffered: st.srcBuffered + 1, srcPosition: st.srcPosition + 1 },
  }

  // IOSources.scala:125-131 — a short or empty read marks end of file
  action srcReadEof: bool = all {
    not(srcTerminal), st.srcOpened, not(st.srcEof), st.srcInFlight == 0,
    st' = { ...st, srcEof: true },
  }

  // IOSources.scala:96-98 — Rust (1): buffered chunks move into emitMultiple
  action srcBeginEmit: bool = all {
    not(srcTerminal), st.srcBuffered > 0, st.srcInFlight == 0,
    st' = { ...st, srcInFlight: st.srcBuffered, srcBuffered: 0 },
  }

  // IOSources.scala:97 — emitMultiple delivered everything; success runs only at end of file
  action srcFinishEmit: bool = all {
    not(srcTerminal), st.srcInFlight > 0,
    if (st.srcEof)
      st' = { ...st, srcDelivered: st.srcDelivered + st.srcInFlight, srcInFlight: 0, srcCompleted: true,
              srcMat: 1, srcMatCompletions: st.srcMatCompletions + 1, srcStopped: true,
              srcCloses: if (st.srcCloses == 0) 1 else st.srcCloses }
    else
      st' = { ...st, srcDelivered: st.srcDelivered + st.srcInFlight, srcInFlight: 0 },
  }

  // Rust (3): a pull delivered while emitMultiple runs does not read ahead
  action srcReentrantPull: bool = all {
    not(srcTerminal), st.srcInFlight > 0,
    st' = st,
  }

  // IOSources.scala:99 — a pull at end of file with nothing buffered completes
  action srcPullAtEof: bool = all {
    not(srcTerminal), st.srcOpened, st.srcEof, st.srcBuffered == 0, st.srcInFlight == 0,
    st' = { ...st, srcCompleted: true, srcMat: 1, srcMatCompletions: st.srcMatCompletions + 1,
            srcStopped: true, srcCloses: if (st.srcCloses == 0) 1 else st.srcCloses },
  }

  // IOSources.scala:135-143 — a non-failure cancel succeeds at the current position
  action srcCancel: bool = all {
    not(srcTerminal), st.srcOpened, st.srcMat == 0,
    st' = { ...st, srcBuffered: 0, srcInFlight: 0, srcMat: 1, srcMatCompletions: st.srcMatCompletions + 1,
            srcStopped: true, srcCloses: if (st.srcCloses == 0) 1 else st.srcCloses },
  }

  // IOSources.scala:139-142 — a failing downstream fails with IOOperationIncompleteException
  action srcCancelWithFailure: bool = all {
    not(srcTerminal), st.srcOpened, st.srcMat == 0,
    st' = { ...st, srcBuffered: 0, srcInFlight: 0, srcMat: 2, srcMatCompletions: st.srcMatCompletions + 1,
            srcStopped: true, srcCloses: if (st.srcCloses == 0) 1 else st.srcCloses },
  }

  // IOSources.scala:110-117 — a read failure fails the stage and the IOResult
  action srcReadFails: bool = all {
    not(srcTerminal), st.srcOpened, not(st.srcEof), st.srcInFlight == 0, st.srcMat == 0,
    st' = { ...st, srcBuffered: 0, srcMat: 2, srcMatCompletions: st.srcMatCompletions + 1,
            srcStopped: true, srcCloses: if (st.srcCloses == 0) 1 else st.srcCloses },
  }

  action idle: bool = st' = st

  action step: bool = any {
    sinkOpen,
    sinkOpenFails,
    sinkPush,
    sinkWrite,
    sinkWriteFails,
    sinkUpstreamFinish,
    sinkUpstreamFails,
    sinkAbruptStop,
    srcOpen,
    srcOpenFails,
    srcReadAhead,
    srcReadEof,
    srcBeginEmit,
    srcFinishEmit,
    srcReentrantPull,
    srcPullAtEof,
    srcCancel,
    srcCancelWithFailure,
    srcReadFails,
    idle,
  }

  // --- Invariants ---
  val ioResultCompletedOnce = st.sinkMatCompletions <= 1 and st.srcMatCompletions <= 1
  val sinkReportsWrittenBytes = (st.sinkMat != 0 and not(st.sinkAbrupt)) implies st.sinkReportedBytes == st.sinkWritten
  val sinkSuccessOnlyWithoutPendingWrite = (st.sinkMat == 1) implies not(st.sinkPending)
  val stoppedSinkClosedOnce = st.sinkCloses <= 1 and ((st.sinkStopped and st.sinkOpened) implies st.sinkCloses == 1)
  val stoppedSourceClosedOnce = st.srcCloses <= 1 and ((st.srcStopped and st.srcOpened) implies st.srcCloses == 1)
  val sourceCompletesAfterAllChunks = st.srcCompleted implies (st.srcEof and st.srcBuffered == 0 and st.srcInFlight == 0 and st.srcDelivered == st.srcPosition)
  val readAheadBounded = st.srcBuffered <= MAX_READ_AHEAD and st.srcInFlight <= MAX_READ_AHEAD

  val invariant = and {
    ioResultCompletedOnce,
    sinkReportsWrittenBytes,
    sinkSuccessOnlyWithoutPendingWrite,
    stoppedSinkClosedOnce,
    stoppedSourceClosedOnce,
    sourceCompletesAfterAllChunks,
    readAheadBounded,
  }

  // --- Negative-control bug actions ---
  action bugCompleteIoResultTwice: bool = all {
    st.srcStopped,
    st' = { ...st, srcMatCompletions: st.srcMatCompletions + 1 },
  }

  action bugReportStaleBytes: bool = all {
    not(sinkTerminal), st.sinkPending,
    st' = { ...st, sinkPending: false, sinkWritten: st.sinkWritten + 1, sinkCloses: 1, sinkMat: 2,
            sinkMatCompletions: 1, sinkReportedBytes: st.sinkWritten, sinkStopped: true },
  }

  action bugSucceedWithUnwrittenElement: bool = all {
    not(sinkTerminal), st.sinkPending,
    st' = { ...st, sinkCloses: 1, sinkMat: 1, sinkMatCompletions: 1, sinkReportedBytes: st.sinkWritten,
            sinkStopped: true },
  }

  action bugAbruptStopLeaksChannel: bool = all {
    not(sinkTerminal), st.sinkOpened, st.sinkMat == 0,
    st' = { ...st, sinkMat: 2, sinkMatCompletions: 1, sinkReportedBytes: st.sinkWritten, sinkStopped: true },
  }

  action bugSourceCancelLeaksChannel: bool = all {
    not(srcTerminal), st.srcOpened, st.srcMat == 0,
    st' = { ...st, srcMat: 1, srcMatCompletions: st.srcMatCompletions + 1, srcStopped: true },
  }

  action bugCompleteBeforeChunksDelivered: bool = all {
    not(srcTerminal), st.srcInFlight > 0, st.srcEof,
    st' = { ...st, srcCompleted: true, srcMat: 1, srcMatCompletions: st.srcMatCompletions + 1,
            srcStopped: true, srcCloses: 1 },
  }

  action bugReadAheadOnReentrantPull: bool = all {
    not(srcTerminal), st.srcInFlight > 0, not(st.srcEof),
    st' = { ...st, srcInFlight: st.srcInFlight + MAX_READ_AHEAD, srcPosition: st.srcPosition + MAX_READ_AHEAD },
  }

  action mutantStep: bool = any { step, bugCompleteBeforeChunksDelivered }

  // --- Positive witness runs ---
  run sinkWritesAndSucceedsTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(sinkWrite)
      .then(sinkPush)
      .then(sinkWrite)
      .then(sinkUpstreamFinish)
      .expect(and {
        invariant,
        st.sinkMat == 1,
        st.sinkReportedBytes == 2,
        selectDispatcher(false) == 0,
        selectDispatcher(true) == 1,
      })

  run sinkUpstreamFailureReportsBytesTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(sinkWrite)
      .then(sinkUpstreamFails)
      .expect(and { invariant, st.sinkMat == 2, st.sinkReportedBytes == 1, st.sinkCloses == 1 })

  run sinkOpenFailureTest =
    init
      .then(sinkOpenFails)
      .expect(and { invariant, st.sinkMat == 2, st.sinkCloses == 0 })

  run sinkAbruptStopWithPendingWriteTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(sinkAbruptStop)
      .expect(and { invariant, st.sinkMat == 2, st.sinkCloses == 1, st.sinkAbrupt })

  run sourceReadsWholeFileTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcReadAhead)
      .then(srcBeginEmit)
      .then(srcReentrantPull)
      .then(srcFinishEmit)
      .then(srcReadAhead)
      .then(srcReadEof)
      .then(srcBeginEmit)
      .then(srcFinishEmit)
      .expect(and {
        invariant,
        st.srcCompleted,
        st.srcDelivered == FILE_CHUNKS,
        st.srcMatCompletions == 1,
        isEndOfFile(2, 4),
        isEndOfFile(-1, 4),
        not(isEndOfFile(4, 4)),
      })

  run sourceCancelSucceedsAtPositionTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcBeginEmit)
      .then(srcCancel)
      .expect(and { invariant, st.srcMat == 1, st.srcCloses == 1, not(st.srcCompleted) })

  run sourceFailuresTest =
    init
      .then(srcOpenFails)
      .expect(and { invariant, st.srcMat == 2, st.srcCloses == 0 })

  run sourceReadAndCancelFailuresTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcReadFails)
      .expect(and { invariant, st.srcMat == 2, st.srcCloses == 1 })

  run sourceCancelWithFailureTest =
    init
      .then(srcOpen)
      .then(srcCancelWithFailure)
      .expect(and { invariant, st.srcMat == 2 })

  run sourcePullAtEofTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcBeginEmit)
      .then(srcFinishEmit)
      .then(srcReadEof)
      .then(srcPullAtEof)
      .expect(and { invariant, st.srcCompleted, st.srcDelivered == 1 })

  // --- Negative-control runs ---
  run bugCompleteIoResultTwiceTest =
    init
      .then(srcOpen)
      .then(srcCancel)
      .then(bugCompleteIoResultTwice)
      .expect(not(ioResultCompletedOnce) and not(invariant))

  run bugReportStaleBytesTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(bugReportStaleBytes)
      .expect(not(sinkReportsWrittenBytes) and not(invariant))

  run bugSucceedWithUnwrittenElementTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(bugSucceedWithUnwrittenElement)
      .expect(not(sinkSuccessOnlyWithoutPendingWrite) and not(invariant))

  run bugAbruptStopLeaksChannelTest =
    init
      .then(sinkOpen)
      .then(sinkPush)
      .then(bugAbruptStopLeaksChannel)
      .expect(not(stoppedSinkClosedOnce) and not(invariant))

  run bugSourceCancelLeaksChannelTest =
    init
      .then(srcOpen)
      .then(bugSourceCancelLeaksChannel)
      .expect(not(stoppedSourceClosedOnce) and not(invariant))

  run bugCompleteBeforeChunksDeliveredTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcReadEof)
      .then(srcBeginEmit)
      .then(bugCompleteBeforeChunksDelivered)
      .expect(not(sourceCompletesAfterAllChunks) and not(invariant))

  run bugReadAheadOnReentrantPullTest =
    init
      .then(srcOpen)
      .then(srcReadAhead)
      .then(srcBeginEmit)
      .then(bugReadAheadOnReentrantPull)
      .expect(not(readAheadBounded) and not(invariant))
}
