// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// ZstdDecompressor.scala:79-139 (Pekko v2.0.0). The decoder owns its context and
// pending output until it terminates or is stopped. Compression settings are
// validated separately in io_compression.qnt.
module io_zstd_decompression {
  // ZstdDecompressor.scala:112-137 — on upstream finish: 0 = complete, 1 = "Truncated zstd stream",
  // 2 = decompress now, 3 = decompress on the next pull
  pure def zstdFinishDecision(hasInput: bool, outputPending: bool, frameComplete: bool, outAvailable: bool): int =
    if (not(hasInput) and not(outputPending)) (if (frameComplete) 0 else 1)
    else if (outAvailable) 2
    else 3

  // ZstdDecompressor.scala:125-126 — zstd may still hold output when a frame is open and the
  // last call filled the output buffer
  pure def zstdOutputPending(frameComplete: bool, outputFull: bool): bool = not(frameComplete) and outputFull

  type DecoderState = {
    zHasInput: bool,
    zOutputPending: bool,
    zFrameComplete: bool,
    zProducedBytes: int,
    zInClosed: bool,
    zCompleted: bool,
    zFailed: bool,
    zTruncated: bool,
    zStopped: bool,
    zCtxCloses: int,
  }

  var st: DecoderState

  val zTerminal: bool = st.zCompleted or st.zFailed or st.zStopped

  action init: bool = st' = {
    zHasInput: false,
    zOutputPending: false,
    zFrameComplete: true,
    zProducedBytes: 0,
    zInClosed: false,
    zCompleted: false,
    zFailed: false,
    zTruncated: false,
    zStopped: false,
    zCtxCloses: 0,
  }

  // The scripted codec produces either a four-byte buffer or one byte.
  pure def zDecompressed(state: DecoderState, frameDone: bool, outputFull: bool, consumedAll: bool): DecoderState = {
    ...state,
    zFrameComplete: frameDone,
    zOutputPending: zstdOutputPending(frameDone, outputFull),
    zHasInput: state.zHasInput and not(consumedAll),
    zProducedBytes: if (outputFull) 4 else 1,
  }

  // ZstdDecompressor.scala:104-107 — receiving an element runs the codec on the available demand.
  action zPush(frameDone: bool, outputFull: bool, consumedAll: bool): bool = all {
    not(zTerminal), not(st.zInClosed), not(st.zHasInput), not(st.zOutputPending),
    st' = zDecompressed({ ...st, zHasInput: true }, frameDone, outputFull, consumedAll),
  }

  // ZstdDecompressor.scala:123-131 — a downstream pull allows one more chunk.
  action zDecompressStep(frameDone: bool, outputFull: bool, consumedAll: bool): bool = all {
    not(zTerminal), st.zHasInput or st.zOutputPending,
    st' = zDecompressed(st, frameDone, outputFull, consumedAll),
  }

  // ZstdDecompressor.scala:112-115 — with demand, finishing upstream can emit immediately.
  action zUpstreamFinishWithDemand(frameDone: bool, outputFull: bool, consumedAll: bool): bool = all {
    not(zTerminal), not(st.zInClosed),
    zstdFinishDecision(st.zHasInput, st.zOutputPending, st.zFrameComplete, true) == 2,
    st' = zDecompressed({ ...st, zInClosed: true }, frameDone, outputFull, consumedAll),
  }

  // ZstdDecompressor.scala:112-114, 135-137 — upstream finish completes or fails at once when nothing
  // is left. If work remains and there is no demand, only the inlet closes.
  action zUpstreamFinish: bool = {
    val decision = zstdFinishDecision(st.zHasInput, st.zOutputPending, st.zFrameComplete, false)
    all {
      not(zTerminal), not(st.zInClosed),
      st' = { ...st, zInClosed: true, zCompleted: decision == 0,
              zFailed: decision == 1, zTruncated: decision == 1 },
    }
  }

  // ZstdDecompressor.scala:132 — a pull after upstream finish with nothing left ends the stream
  action zFinishOnPull: bool = all {
    not(zTerminal), st.zInClosed, not(st.zHasInput), not(st.zOutputPending),
    st' = { ...st, zCompleted: st.zFrameComplete, zFailed: not(st.zFrameComplete), zTruncated: not(st.zFrameComplete) },
  }

  // ZstdDecompressor.scala:139 — postStop closes the context once
  action zStop: bool = all {
    not(st.zStopped),
    st' = { ...st, zStopped: true, zCtxCloses: if (st.zCtxCloses == 0) 1 else st.zCtxCloses },
  }

  // ZstdDecompressor.scala:83-91 — a failed setup closes the context before the logic exists
  action zSetupFails: bool = all {
    not(zTerminal), not(st.zHasInput), not(st.zInClosed), st.zCtxCloses == 0,
    st' = { ...st, zFailed: true, zCtxCloses: 1 },
  }

  action idle: bool = st' = st

  action step: bool = {
    nondet frameDone = oneOf(Set(true, false))
    nondet outputFull = oneOf(Set(true, false))
    nondet consumedAll = oneOf(Set(true, false))
    any {
      zPush(frameDone, outputFull, consumedAll),
      zDecompressStep(frameDone, outputFull, consumedAll),
      zUpstreamFinishWithDemand(frameDone, outputFull, consumedAll),
      zUpstreamFinish,
      zFinishOnPull,
      zStop,
      zSetupFails,
      idle,
    }
  }

  val zstdCompletesOnFrameBoundary = st.zCompleted implies (st.zFrameComplete and not(st.zHasInput) and not(st.zOutputPending))
  val zstdTruncationOnlyInsideFrame = st.zTruncated implies (st.zFailed and not(st.zFrameComplete))
  val zstdContextClosedOnce = st.zCtxCloses <= 1 and (st.zStopped implies st.zCtxCloses == 1)
  val invariant = and {
    zstdCompletesOnFrameBoundary,
    zstdTruncationOnlyInsideFrame,
    zstdContextClosedOnce,
  }

  action bugZstdCompleteMidFrame: bool = all {
    not(zTerminal), not(st.zInClosed),
    st' = { ...st, zInClosed: true, zCompleted: true },
  }

  action bugZstdDropPendingOutput: bool = all {
    not(zTerminal), st.zOutputPending, not(st.zHasInput),
    st' = { ...st, zInClosed: true, zCompleted: true },
  }

  action bugZstdDoubleClose: bool = all {
    st.zStopped,
    st' = { ...st, zCtxCloses: st.zCtxCloses + 1 },
  }

  run zstdFramesCompleteTest =
    init
      .then(zPush(false, true, true))
      .then(zDecompressStep(true, false, true))
      .then(zPush(true, false, true))
      .then(zUpstreamFinish)
      .then(zStop)
      .expect(and {
        invariant,
        st.zCompleted,
        st.zCtxCloses == 1,
        zstdFinishDecision(false, false, true, false) == 0,
        zstdFinishDecision(false, false, false, true) == 1,
        zstdFinishDecision(true, false, true, true) == 2,
        zstdFinishDecision(false, true, false, false) == 3,
      })

  run zstdTruncatedFrameFailsTest =
    init
      .then(zPush(false, false, true))
      .then(zUpstreamFinish)
      .then(zStop)
      .expect(and { invariant, st.zFailed, st.zTruncated, not(st.zCompleted), st.zCtxCloses == 1 })

  run zstdPendingOutputDrainedAfterFinishTest =
    init
      .then(zPush(false, true, true))
      .then(zUpstreamFinish)
      .expect(st.zInClosed and st.zOutputPending and not(st.zCompleted) and st.zProducedBytes == 4)
      .then(zDecompressStep(true, false, true))
      .expect(not(st.zOutputPending) and st.zProducedBytes == 1)
      .then(zFinishOnPull)
      .then(zStop)
      .expect(and { invariant, st.zCompleted, not(st.zOutputPending) })

  run zstdPendingOutputWithDemandDrainsDuringFinishTest =
    init
      .then(zPush(false, true, true))
      .then(zUpstreamFinishWithDemand(true, false, true))
      .expect(st.zInClosed and not(st.zOutputPending) and st.zProducedBytes == 1)
      .then(zStop)
      .expect(invariant and st.zStopped and st.zCtxCloses == 1)

  run zstdDecoderSetupFailureClosesContextTest =
    init
      .then(zSetupFails)
      .expect(and { invariant, st.zFailed, st.zCtxCloses == 1 })

  // --- Negative-control runs ---
  run bugZstdCompleteMidFrameTest =
    init
      .then(zPush(false, false, true))
      .then(bugZstdCompleteMidFrame)
      .expect(not(zstdCompletesOnFrameBoundary) and not(invariant))

  run bugZstdDropPendingOutputTest =
    init
      .then(zPush(false, true, true))
      .then(bugZstdDropPendingOutput)
      .expect(not(zstdCompletesOnFrameBoundary) and not(invariant))

  run bugZstdDoubleCloseTest =
    init
      .then(zStop)
      .then(bugZstdDoubleClose)
      .expect(not(zstdContextClosedOnce) and not(invariant))
}
