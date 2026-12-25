// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: CompressionUtils.scala:31-63, ZstdCompressor.scala:42-114,
// ZstdCompressionSettings.scala:37-44, ZstdDecompressionSettings.scala:36-39
// and ZstdDictionaryImpl.scala:32-36. A final block stays pending until the
// downstream pull, and stopping disposes the context even with output queued.
module io_compression {
  pure val MAX_CHUNKS = 2

  // ZstdCompressionSettings.scala:37-44 — level and windowLog validation
  pure def zstdSettingsValid(level: int, windowLog: int, minLevel: int, maxLevel: int, minWindow: int, maxWindow: int): bool =
    level >= minLevel and level <= maxLevel and (windowLog == 0 or (windowLog >= minWindow and windowLog <= maxWindow))

  // ZstdDictionaryImpl.scala:32-36 — a dictionary slice must lie inside the dictionary
  pure def dictionarySliceValid(offset: int, sliceLength: int, dictSize: int): bool =
    offset >= 0 and sliceLength >= 0 and offset <= dictSize - sliceLength

  // ZstdDecompressionSettings.scala:36-39 — maxBytesPerChunk and windowLogMax validation
  pure def zstdDecompressionSettingsValid(maxBytesPerChunk: int, windowLogMax: int, minWindow: int, maxWindow: int): bool =
    maxBytesPerChunk > 0 and (windowLogMax == 0 or (windowLogMax >= minWindow and windowLogMax <= maxWindow))

  // ZstdCompressor.scala:73-91, ZstdDecompressor.scala:52-62 — how a dictionary is loaded:
  // 0 = whole, 1 = whole with a level, 2 = slice with a level, 3 = slice, 4 = offset without length
  pure def dictionaryShape(hasLevel: bool, hasOffset: bool, hasLength: bool): int =
    if (hasOffset != hasLength) 4
    else if (hasOffset) (if (hasLevel) 2 else 3)
    else if (hasLevel) 1
    else 0

  // CompressionUtils.scala:46-47 — a non-empty output is pushed, an empty one pulls upstream
  pure def compressedOutputPushes(outputLength: int): bool = outputLength > 0

  type CompressionState = {
    encChunks: int,
    finishing: bool,
    pendingFinal: bool,
    finalEmitted: bool,
    encCompleted: bool,
    encFailed: bool,
    encStopped: bool,
    ctxCloses: int,
    dictCloses: int,
    compressAfterFinish: bool,
    encLastOutputEmpty: bool,
    encLastAnswer: int,
    encLevel: int,
    encWindowLog: int,
    zMaxBytesPerChunk: int,
    zWindowLogMax: int,
    dictShape: int,
  }

  var st: CompressionState

  val encTerminal: bool = st.encCompleted or st.encStopped

  action init: bool = st' = {
    encChunks: 0,
    finishing: false,
    pendingFinal: false,
    finalEmitted: false,
    encCompleted: false,
    encFailed: false,
    encStopped: false,
    ctxCloses: 0,
    dictCloses: 0,
    compressAfterFinish: false,
    encLastOutputEmpty: false,
    encLastAnswer: 0,
    encLevel: 3,
    encWindowLog: 0,
    zMaxBytesPerChunk: 131072,
    zWindowLogMax: 0,
    dictShape: 0,
  }

  // CompressionUtils.scala:39-48 — compress (or compressAndFlush) one element; its output is pushed
  action encPush: bool = all {
    not(encTerminal), not(st.finishing), st.encChunks < MAX_CHUNKS,
    st' = { ...st, encChunks: st.encChunks + 1, encLastOutputEmpty: false,
            encLastAnswer: if (compressedOutputPushes(1)) 1 else 2 },
  }

  // CompressionUtils.scala:46-47 — the compressor buffered the whole element: pull the next one
  action encPushEmpty: bool = all {
    not(encTerminal), not(st.finishing), st.encChunks < MAX_CHUNKS,
    st' = { ...st, encChunks: st.encChunks + 1, encLastOutputEmpty: true,
            encLastAnswer: if (compressedOutputPushes(0)) 1 else 2 },
  }

  // CompressionUtils.scala:52-56 — finish() runs once; its output is emitted before completion
  action encUpstreamFinish: bool = all {
    not(encTerminal), not(st.finishing),
    st' = { ...st, finishing: true, pendingFinal: true },
  }

  // CompressionUtils.scala:54-55 — the emit of the final block completes the stage afterwards
  action encEmitFinal: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, pendingFinal: false, finalEmitted: true, encCompleted: true },
  }

  // Rust (3): a pull while the final block is pending delivers it without calling the compressor.
  action encReentrantPull: bool = encEmitFinal

  // CompressionUtils.scala:58, ZstdCompressor.scala:112-114 — postStop closes the context
  // and the dictionary; Rust (2): also on cancel with pending output
  action encStop: bool = all {
    not(st.encStopped),
    st' = { ...st, encStopped: true, pendingFinal: false,
            ctxCloses: if (st.ctxCloses == 0) 1 else st.ctxCloses,
            dictCloses: if (st.dictCloses == 0) 1 else st.dictCloses },
  }

  // A failed compressor callback finalizes the stage and closes what it owns.
  action encCallbackPanics: bool = all {
    not(encTerminal), not(st.finishing),
    st' = { ...st, encFailed: true, encStopped: true, ctxCloses: 1, dictCloses: 1 },
  }

  // ZstdCompressor.scala:53-62, 92-100 — a failed setup closes what it opened, once
  action encSetupFails: bool = all {
    st.encChunks == 0, not(st.finishing), not(st.encStopped), st.ctxCloses == 0,
    st' = { ...st, encStopped: true, ctxCloses: 1, dictCloses: 1 },
  }

  // ZstdCompressionSettings.scala:37-44, ZstdDecompressionSettings.scala:36-39 — the operators are
  // only created from settings in range, with a dictionary whose offset and length come together
  action configure(level: int, windowLog: int, maxBytesPerChunk: int, windowLogMax: int, hasLevel: bool, hasOffset: bool, hasLength: bool): bool = all {
    st.encChunks == 0, not(st.finishing), not(encTerminal),
    zstdSettingsValid(level, windowLog, -131072, 22, 10, 31),
    zstdDecompressionSettingsValid(maxBytesPerChunk, windowLogMax, 10, 31),
    dictionaryShape(hasLevel, hasOffset, hasLength) != 4,
    st' = { ...st, encLevel: level, encWindowLog: windowLog, zMaxBytesPerChunk: maxBytesPerChunk,
            zWindowLogMax: windowLogMax, dictShape: dictionaryShape(hasLevel, hasOffset, hasLength) },
  }

  action configureAny: bool = {
    // Enumerate the enabled successors of configure. The rejected candidates
    // and unpaired dictionary parts cannot advance to a configured state.
    nondet level = oneOf(Set(3, 22))
    nondet windowLog = oneOf(Set(0, 23))
    nondet windowLogMax = oneOf(Set(0, 24))
    nondet hasLevel = oneOf(Set(true, false))
    nondet hasOffset = oneOf(Set(true, false))
    configure(level, windowLog, 1024, windowLogMax, hasLevel, hasOffset, hasOffset)
  }

  action idle: bool = st' = st

  action step: bool = any {
    configureAny,
    encPush,
    encPushEmpty,
    encUpstreamFinish,
    encEmitFinal,
    encReentrantPull,
    encStop,
    encCallbackPanics,
    encSetupFails,
    idle,
  }

  // --- Invariants ---
  val nativeContextClosedAtMostOnce = st.ctxCloses <= 1 and st.dictCloses <= 1

  val stopReleasesNativeContext = st.encStopped implies (st.ctxCloses == 1 and st.dictCloses == 1)

  val finalBlockBeforeCompletion = st.encCompleted implies (st.finalEmitted and not(st.pendingFinal))

  val noCompressAfterFinish = not(st.compressAfterFinish)

  val emptyOutputPullsUpstream = st.encLastAnswer != 0 implies (st.encLastAnswer == (if (st.encLastOutputEmpty) 2 else 1))

  val settingsWithinRange = and {
    zstdSettingsValid(st.encLevel, st.encWindowLog, -131072, 22, 10, 31),
    zstdDecompressionSettingsValid(st.zMaxBytesPerChunk, st.zWindowLogMax, 10, 31),
    st.dictShape != 4,
  }

  val invariant = and {
    nativeContextClosedAtMostOnce,
    stopReleasesNativeContext,
    finalBlockBeforeCompletion,
    noCompressAfterFinish,
    emptyOutputPullsUpstream,
    settingsWithinRange,
  }

  // --- Negative-control bug actions ---
  action bugDoubleCloseContext: bool = all {
    st.encStopped,
    st' = { ...st, ctxCloses: st.ctxCloses + 1 },
  }

  action bugStopLeaksContext: bool = all {
    not(st.encStopped),
    st' = { ...st, encStopped: true, pendingFinal: false },
  }

  action bugCompleteBeforeFinalBlock: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, encCompleted: true },
  }

  action bugCompressOnReentrantPull: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, encChunks: st.encChunks + 1, compressAfterFinish: true },
  }

  action bugEmptyOutputStalls: bool = all {
    not(encTerminal), not(st.finishing),
    st' = { ...st, encChunks: st.encChunks + 1, encLastOutputEmpty: true, encLastAnswer: 1 },
  }

  action bugAcceptOutOfRangeSettings: bool = all {
    st.encChunks == 0,
    st' = { ...st, encLevel: 23, zMaxBytesPerChunk: 0, dictShape: dictionaryShape(false, true, false) },
  }

  // --- Positive witness runs ---
  run compressFinishEmitsFinalBlockTest =
    init
      .then(encPush)
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encReentrantPull)
      .then(encStop)
      .expect(and {
        invariant,
        st.encCompleted,
        st.ctxCloses == 1,
        zstdSettingsValid(3, 0, -131072, 22, 10, 31),
        not(zstdSettingsValid(23, 0, -131072, 22, 10, 31)),
        not(zstdSettingsValid(3, 9, -131072, 22, 10, 31)),
      })

  run cancelWithPendingFinalClosesOnceTest =
    init
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encStop)
      .expect(and { invariant, st.encStopped, not(st.encCompleted), st.ctxCloses == 1 })

  run compressorPanicClosesOnceTest =
    init.then(encCallbackPanics).expect(invariant and st.encFailed and st.ctxCloses == 1)

  run zstdSetupFailureClosesContextTest =
    init
      .then(encSetupFails)
      .expect(and {
        invariant,
        st.ctxCloses == 1,
        st.dictCloses == 1,
        dictionarySliceValid(0, 4, 4),
        not(dictionarySliceValid(1, 4, 4)),
        not(dictionarySliceValid(-1, 1, 4)),
      })

  run compressEmptyOutputPullsTest =
    init
      .then(encPushEmpty)
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encEmitFinal)
      .then(encStop)
      .expect(and {
        invariant,
        st.encCompleted,
        st.encLastAnswer == 1,
        compressedOutputPushes(3),
        not(compressedOutputPushes(0)),
      })

  run bugDoubleCloseContextTest =
    init
      .then(encStop)
      .then(bugDoubleCloseContext)
      .expect(not(nativeContextClosedAtMostOnce) and not(invariant))

  run bugStopLeaksContextTest =
    init
      .then(encPush)
      .then(bugStopLeaksContext)
      .expect(not(stopReleasesNativeContext) and not(invariant))

  run bugCompleteBeforeFinalBlockTest =
    init
      .then(encUpstreamFinish)
      .then(bugCompleteBeforeFinalBlock)
      .expect(not(finalBlockBeforeCompletion) and not(invariant))

  run bugCompressOnReentrantPullTest =
    init
      .then(encUpstreamFinish)
      .then(bugCompressOnReentrantPull)
      .expect(not(noCompressAfterFinish) and not(invariant))

  run bugEmptyOutputStallsTest =
    init
      .then(bugEmptyOutputStalls)
      .expect(not(emptyOutputPullsUpstream) and not(invariant))

  run bugAcceptOutOfRangeSettingsTest =
    init
      .then(bugAcceptOutOfRangeSettings)
      .expect(not(settingsWithinRange) and not(invariant))

  run rejectsLevelAboveMaximumTest =
    init.then(configure(23, 23, 1024, 24, true, true, true).fail())

  run rejectsCompressionWindowBelowMinimumTest =
    init.then(configure(22, 9, 1024, 24, true, true, true).fail())

  run rejectsZeroOutputChunkLimitTest =
    init.then(configure(22, 23, 0, 24, true, true, true).fail())

  run rejectsDecompressionWindowBelowMinimumTest =
    init.then(configure(22, 23, 1024, 9, true, true, true).fail())

  run rejectsOffsetWithoutLengthTest =
    init.then(configure(22, 23, 1024, 24, true, true, false).fail())

  run rejectsLengthWithoutOffsetTest =
    init.then(configure(22, 23, 1024, 24, true, false, true).fail())

  run configuredSettingsTest =
    init
      .then(configure(22, 23, 1024, 24, true, true, true))
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encEmitFinal)
      .expect(and {
        invariant, st.encLevel == 22, st.zWindowLogMax == 24, st.dictShape == 2,
        dictionaryShape(false, false, false) == 0,
        dictionaryShape(true, false, false) == 1,
        dictionaryShape(true, true, true) == 2,
        dictionaryShape(false, true, true) == 3,
        dictionaryShape(false, true, false) == 4,
        zstdDecompressionSettingsValid(1024, 0, 10, 31),
        not(zstdDecompressionSettingsValid(0, 0, 10, 31)),
        not(zstdDecompressionSettingsValid(1024, 9, 10, 31)),
      })
}
