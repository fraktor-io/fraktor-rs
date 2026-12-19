// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: DeflateDecompressorBase.scala:40-62, GzipDecompressor.scala:29-73
// and DeflateDecompressor.scala:28-38. The decoder can hold inflated output
// after upstream finishes, and stop still ends the inflater.
module io_inflate {
  pure val MAX_CHUNKS = 2

  pure def gzipFirstMagicMatches(byte: int): bool = byte == 31

  pure def gzipSecondMagicMatches(byte: int): bool = byte == 139

  pure def gzipChecksumMatches(readCrc: int, crc: int): bool = readCrc == crc

  // DeflateDecompressorBase.scala:40 and the zero-size inflater in Pekko v2.0.0.
  pure def inflateChunkLimitAllowsMaterialization(limit: int): bool = limit >= 0

  pure def zeroChunkLimitCompletes(isGzip: bool, memberHasOutput: bool, checksumValid: bool): bool =
    if (memberHasOutput) not(isGzip) else checksumValid

  // GzipDecompressor.scala:47-54 — the header check rejects a bad magic or method
  pure def gzipHeaderAccepted(id1: int, id2: int, method: int): bool =
    gzipFirstMagicMatches(id1) and gzipSecondMagicMatches(id2) and method == 8

  // GzipDecompressor.scala:47-49 — 0 = accept, 1 = "Not in GZIP format" (checked first),
  // 2 = "Unsupported GZIP compression method"
  pure def gzipHeaderDecision(id1: int, id2: int, method: int): int =
    if (not(gzipFirstMagicMatches(id1)) or not(gzipSecondMagicMatches(id2))) 1 else if (method != 8) 2 else 0

  // GzipDecompressor.scala:50-54 — a FLG bit (2, 4, 8 or 16) is set
  pure def gzipFlagSet(flags: int, bit: int): bool = (flags / bit) % 2 == 1

  // GzipDecompressor.scala:65-72 — 0 = accept, 1 = CRC-32 mismatch, 2 = ISIZE mismatch; the size
  // is the number of inflated bytes modulo 2^32
  pure def gzipTrailerDecision(readCrc: int, crc: int, readSize: int, bytesWritten: int): int =
    if (not(gzipChecksumMatches(readCrc, crc))) 1 else if (readSize != bytesWritten % 4294967296) 2 else 0

  // java.util.zip.CRC32 (RFC 1952 §8) with arithmetic bit operations: the register starts at
  // 2^32 - 1, each byte is XORed in and shifted through the reflected polynomial 0xEDB88320, and
  // the value is the complement of the register.
  pure def bitOf(value: int, index: int): int = (value / 2^index) % 2

  pure def xor32(a: int, b: int): int =
    range(0, 32).foldl(0, (acc, index) => acc + ((bitOf(a, index) + bitOf(b, index)) % 2) * 2^index)

  pure def crc32BitStep(register: int): int =
    if (register % 2 == 1) xor32(register / 2, 3988292384) else register / 2

  pure def crc32ByteStep(register: int, byte: int): int =
    range(0, 8).foldl(xor32(register, byte), (acc, _bit) => crc32BitStep(acc))

  pure def crc32Update(register: int, bytes: List[int]): int =
    bytes.foldl(register, (acc, byte) => crc32ByteStep(acc, byte))

  pure def crc32Value(register: int): int = xor32(register, 4294967295)

  type CompressionState = {
    // InflatePhase in inflate_decoder_step.rs: 0 ReadHeaders, 1 Inflating, 2 ReadTrailer.
    decPhase: int,
    deflateMode: bool,
    decStarted: bool,
    decAcceptFinish: bool,
    decOutput: int,
    decOutputPending: bool,
    decFinishDeferred: bool,
    memberOutput: int,
    decUpstreamClosed: bool,
    decCompleted: bool,
    decFailed: bool,
    headerRejected: bool,
    decStopped: bool,
    decInflaterEnds: int,
    trailerVerdict: int,
  }

  var st: CompressionState

  val decTerminal: bool = st.decCompleted or st.decFailed or st.decStopped

  action init: bool = st' = {
    decPhase: 0,
    deflateMode: false,
    decStarted: false,
    decAcceptFinish: true,
    decOutput: 0,
    memberOutput: 0,
    decUpstreamClosed: false,
    decOutputPending: false,
    decFinishDeferred: false,
    decCompleted: false,
    decFailed: false,
    headerRejected: false,
    decStopped: false,
    decInflaterEnds: 0,
    trailerVerdict: 0,
  }

  // DeflateDecompressor.scala:28-38 — the deflate decoder has no header or trailer and starts inflating
  action selectDeflate: bool = all {
    not(decTerminal), not(st.decStarted), not(st.decUpstreamClosed),
    st' = { ...st, deflateMode: true, decStarted: true, decPhase: 1 },
  }

  // GzipDecompressor.scala:44-58 — a valid header starts inflating and refuses upstream finish
  action decHeaderOk: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 0,
    st' = { ...st, decPhase: 1, decAcceptFinish: false, memberOutput: 0, decStarted: true },
  }

  // GzipDecompressor.scala:47 — either magic byte can fail before the next field arrives.
  action decHeaderCorrupt(magicBytes: int): bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 0, st.decAcceptFinish,
    (magicBytes == 1 and not(gzipFirstMagicMatches(0))) or
      (magicBytes == 2 and gzipFirstMagicMatches(31) and not(gzipSecondMagicMatches(0))),
    st' = { ...st, decFailed: true, headerRejected: true, decStarted: true },
  }

  // DeflateDecompressorBase.scala:51-54 — inflated bytes are emitted and the step repeats
  action decInflateChunk: bool = all {
    not(decTerminal), st.decPhase == 1, st.decOutput < MAX_CHUNKS, not(st.decOutputPending), not(st.decFinishDeferred),
    st' = { ...st, decOutput: st.decOutput + 1, memberOutput: if (st.deflateMode) 0 else st.memberOutput + 1 },
  }

  // DeflateDecompressorBase.scala:53-56 — the inflater finished: read the trailer next
  action decInflateEnd: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 1,
    st' = { ...st, decPhase: 2 },
  }

  // GzipDecompressor.scala:65-72 — a valid trailer returns to ReadHeaders (concatenated members)
  action decTrailerOk: bool = all {
    not(decTerminal), st.decPhase == 2,
    st' = { ...st, decPhase: 0, decAcceptFinish: true, memberOutput: 0,
            trailerVerdict: gzipTrailerDecision(7, 7, st.memberOutput, st.memberOutput) },
  }

  action decTrailerCorrupt: bool = all {
    not(decTerminal), st.decPhase == 2,
    not(gzipChecksumMatches(7, 8)),
    st' = { ...st, decFailed: true, trailerVerdict: 1 },
  }

  // DeflateDecompressorBase.scala:47-57 — the output chunk limit must not discard decoded bytes.
  action decInflateBuffered: bool = all {
    st.deflateMode, not(decTerminal), not(st.decUpstreamClosed), st.decOutput == 0,
    st' = { ...st, decOutput: 1, decOutputPending: true },
  }

  action decFinishWhileBuffered: bool = all {
    not(decTerminal), not(st.decUpstreamClosed), st.decOutputPending,
    st' = { ...st, decFinishDeferred: true, decUpstreamClosed: true },
  }

  action decDrainBuffered: bool = all {
    not(decTerminal), st.decOutputPending,
    st' = { ...st, decOutput: st.decOutput + 1, decOutputPending: false },
  }

  action decFinishOnPull: bool = all {
    not(decTerminal), st.decUpstreamClosed, st.decFinishDeferred, not(st.decOutputPending),
    st' = { ...st, decFinishDeferred: false, decCompleted: true },
  }

  // ByteStringParser.scala:97-103, GzipDecompressor.scala:37-38 — gzip completes only on a
  // member boundary, otherwise "Truncated GZIP stream"; DeflateDecompressor.scala:31-33 — deflate
  // completes on truncation
  action decUpstreamFinish: bool = all {
    not(decTerminal), not(st.decUpstreamClosed), not(st.decOutputPending),
    if (st.deflateMode or (st.decAcceptFinish and st.decPhase == 0))
      st' = { ...st, decUpstreamClosed: true, decCompleted: true }
    else
      st' = { ...st, decUpstreamClosed: true, decFailed: true },
  }

  // DeflateDecompressorBase.scala:62 — postStop ends the inflater once
  action decStop: bool = all {
    not(st.decStopped),
    st' = { ...st, decStopped: true, decInflaterEnds: if (st.decInflaterEnds == 0) 1 else st.decInflaterEnds },
  }

  action idle: bool = st' = st

  action step: bool = any {
    selectDeflate,
    decHeaderOk,
    decHeaderCorrupt(1),
    decHeaderCorrupt(2),
    decInflateChunk,
    decInflateEnd,
    decTrailerOk,
    decTrailerCorrupt,
    decInflateBuffered,
    decFinishWhileBuffered,
    decDrainBuffered,
    decFinishOnPull,
    decUpstreamFinish,
    decStop,
    idle,
  }

  val decoderCompletesOnMemberBoundary = (st.decCompleted and not(st.deflateMode)) implies (st.decPhase == 0 and st.decAcceptFinish)

  val deflateTruncationCompletes = (st.deflateMode and st.decUpstreamClosed) implies
    (not(st.decFailed) and (st.decCompleted or st.decFinishDeferred))

  val corruptHeaderFailsEarly = st.headerRejected implies (st.decFailed and st.memberOutput == 0)

  val inflaterEndedOnceOnStop = st.decInflaterEnds <= 1 and (st.decStopped implies st.decInflaterEnds == 1)

  val corruptTrailerFails = st.trailerVerdict != 0 implies st.decFailed

  val deflateDrainsPendingOutput = st.deflateMode and st.decCompleted implies not(st.decOutputPending)

  val phaseMatchesFraming = if (st.deflateMode)
    st.decPhase == 1 and st.decAcceptFinish
  else
    st.decPhase.in(Set(0, 1, 2)) and (st.decAcceptFinish == (st.decPhase == 0))

  val invariant = and {
    phaseMatchesFraming,
    decoderCompletesOnMemberBoundary,
    deflateTruncationCompletes,
    corruptHeaderFailsEarly,
    inflaterEndedOnceOnStop,
    corruptTrailerFails,
    deflateDrainsPendingOutput,
  }

  action bugCompleteTruncatedMember: bool = all {
    not(decTerminal), st.decPhase != 0,
    st' = { ...st, decUpstreamClosed: true, decCompleted: true },
  }

  action bugInflateBeforeHeaderCheck: bool = all {
    not(decTerminal), st.decPhase == 0,
    st' = { ...st, decOutput: st.decOutput + 1, memberOutput: st.memberOutput + 1, decFailed: true, headerRejected: true },
  }

  action bugDeflateFailsOnTruncation: bool = all {
    not(decTerminal), st.deflateMode, not(st.decUpstreamClosed),
    st' = { ...st, decUpstreamClosed: true, decFailed: true },
  }

  action bugDecoderLeaksInflater: bool = all {
    not(st.decStopped),
    st' = { ...st, decStopped: true },
  }

  action bugAcceptCorruptTrailer: bool = all {
    not(decTerminal), st.decPhase == 2,
    st' = { ...st, decPhase: 0, decAcceptFinish: true, memberOutput: 0,
            trailerVerdict: gzipTrailerDecision(7, 8, st.memberOutput, st.memberOutput) },
  }

  action bugWaitForGzipMethod: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 0, st.decAcceptFinish,
    st' = { ...st, headerRejected: true, decStarted: true },
  }

  action bugWaitForGzipIsize: bool = all {
    not(decTerminal), st.decPhase == 2,
    st' = { ...st, trailerVerdict: 1 },
  }

  action bugDiscardPendingDeflateOutput: bool = all {
    not(decTerminal), st.decOutputPending,
    st' = { ...st, decUpstreamClosed: true, decCompleted: true },
  }

  action mutantStep: bool = any { step, bugCompleteTruncatedMember }

  run gzipMemberBoundaryTest =
    init
      .then(decHeaderOk)
      .then(decInflateEnd)
      .expect(st.decPhase == 2 and invariant)
      .then(decTrailerOk)
      .expect(st.decPhase == 0 and invariant)
      .then(decHeaderCorrupt(1))
      .expect(st.headerRejected and invariant)

  run gzipConcatenatedMembersTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decTrailerOk)
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decTrailerOk)
      .then(decUpstreamFinish)
      .expect(and {
        invariant,
        st.decCompleted,
        st.decOutput == 2,
        gzipHeaderAccepted(31, 139, 8),
        not(gzipHeaderAccepted(31, 139, 7)),
      })

  run gzipTruncatedInputFailsTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decUpstreamFinish)
      .expect(and { invariant, st.decFailed, not(st.decCompleted) })

  run deflateTruncationCompletesTest =
    init
      .then(selectDeflate)
      .then(decInflateChunk)
      .then(decUpstreamFinish)
      .expect(and { invariant, st.decCompleted, not(st.decFailed) })

  run corruptHeaderFailsEarlyTest =
    init
      .then(decHeaderCorrupt(1))
      .expect(and { invariant, st.decFailed, st.decOutput == 0 })

  run corruptSecondMagicFailsEarlyTest =
    init
      .then(decHeaderCorrupt(2))
      .expect(and { invariant, st.decFailed, st.decOutput == 0 })

  run corruptTrailerFailsTest =
    init
      .then(decHeaderOk)
      .then(decInflateEnd)
      .then(decTrailerCorrupt)
      .expect(and { invariant, st.decFailed })

  run deflateDrainsBeforeCompletionTest =
    init
      .then(selectDeflate)
      .then(decInflateBuffered)
      .then(decFinishWhileBuffered)
      .expect(st.decFinishDeferred and not(st.decCompleted))
      .then(decDrainBuffered)
      .then(decFinishOnPull)
      .expect(and { invariant, st.decCompleted, st.decOutput == 2 })

  run inflateChunkLimitTest =
    init.expect(and {
      not(inflateChunkLimitAllowsMaterialization(-1)),
      inflateChunkLimitAllowsMaterialization(0),
      zeroChunkLimitCompletes(false, false, true),
      zeroChunkLimitCompletes(false, true, true),
      zeroChunkLimitCompletes(true, false, true),
      not(zeroChunkLimitCompletes(true, true, true)),
      not(zeroChunkLimitCompletes(false, false, false)),
      zeroChunkLimitCompletes(false, true, false),
    })

  run gzipDecoderStopEndsInflaterTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decStop)
      .expect(and {
        invariant,
        st.decInflaterEnds == 1,
        gzipHeaderDecision(31, 139, 8) == 0,
        gzipHeaderDecision(0, 1, 2) == 1,
        gzipHeaderDecision(31, 139, 7) == 2,
        gzipFlagSet(28, 4),
        gzipFlagSet(28, 16),
        not(gzipFlagSet(28, 2)),
        gzipTrailerDecision(5, 5, 7, 7) == 0,
        gzipTrailerDecision(5, 6, 7, 7) == 1,
        gzipTrailerDecision(5, 5, 7, 4294967303) == 0,
        gzipTrailerDecision(5, 5, 8, 7) == 2,
      })

  run stoppedGzipDecoderRejectsHeaderTest =
    init.then(decStop).then(decHeaderOk.fail())

  run stoppedGzipDecoderRejectsInflateTest =
    init.then(decHeaderOk).then(decStop).then(decInflateChunk.fail())

  run bufferedDeflateRejectsDuplicateUpstreamFinishTest =
    init
      .then(selectDeflate)
      .then(decInflateBuffered)
      .then(decFinishWhileBuffered)
      .then(decDrainBuffered)
      .then(decUpstreamFinish.fail())

  run crc32KnownAnswerTest =
    init
      .then(idle)
      .expect(and {
        crc32Value(crc32Update(4294967295, [])) == 0,
        crc32Value(crc32Update(4294967295, [49, 50, 51, 52, 53, 54, 55, 56, 57])) == 3421780262,
        crc32Update(crc32Update(4294967295, [49, 50, 51]), [52, 53, 54, 55, 56, 57])
          == crc32Update(4294967295, [49, 50, 51, 52, 53, 54, 55, 56, 57]),
      })

  run bugCompleteTruncatedMemberTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(bugCompleteTruncatedMember)
      .expect(not(decoderCompletesOnMemberBoundary) and not(invariant))

  run bugInflateBeforeHeaderCheckTest =
    init
      .then(bugInflateBeforeHeaderCheck)
      .expect(not(corruptHeaderFailsEarly) and not(invariant))

  run bugDeflateFailsOnTruncationTest =
    init
      .then(selectDeflate)
      .then(decInflateChunk)
      .then(bugDeflateFailsOnTruncation)
      .expect(not(deflateTruncationCompletes) and not(invariant))

  run bugDecoderLeaksInflaterTest =
    init
      .then(decHeaderOk)
      .then(bugDecoderLeaksInflater)
      .expect(not(inflaterEndedOnceOnStop) and not(invariant))

  run bugAcceptCorruptTrailerTest =
    init
      .then(decHeaderOk)
      .then(decInflateEnd)
      .then(bugAcceptCorruptTrailer)
      .expect(not(corruptTrailerFails) and not(invariant))

  run bugWaitForGzipMethodTest =
    init
      .then(bugWaitForGzipMethod)
      .expect(not(corruptHeaderFailsEarly) and not(invariant))

  run bugWaitForGzipIsizeTest =
    init
      .then(decHeaderOk)
      .then(decInflateEnd)
      .then(bugWaitForGzipIsize)
      .expect(not(corruptTrailerFails) and not(invariant))

  run bugDiscardPendingDeflateOutputTest =
    init
      .then(selectDeflate)
      .then(decInflateBuffered)
      .then(bugDiscardPendingDeflateOutput)
      .expect(not(deflateDrainsPendingOutput) and not(invariant))
}
