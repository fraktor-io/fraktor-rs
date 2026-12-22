// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Contract of `EdgeFrameDecoder`: it splits a stream of bytes, which arrives in pieces of any size,
// into the frames that the peer sent, under `EdgeProfile::constrained`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module, so there is no
// upstream case to cite.
//
// State-to-production mapping:
// - `taken`        -> frames returned by `EdgeFrameDecoder::next_frame()`
// - `lastSeq`      -> `EdgeFrame::seq()` of the newest one, or 0 before the first one
// - `lastSize`     -> length of its `EdgeFrame::payload()`
// - `lastOutcome`  -> result of the newest `next_frame()`: "frame", "waiting" (`Ok(None)`),
//                     "tooLarge", or "malformed", and "none" after any other action
// - `wire`, `sent`, `inFlight`, `buffered`, `lastKnown`, `mutant` are bookkeeping of the model. `wire` holds the
//   frames not taken yet, oldest first. `buffered` counts the bytes the decoder holds, and
//   `inFlight` the bytes that have not arrived.
//
// Action-to-production mapping:
// - `sendFrame`, `sendUnknownKind` -> the peer writes a header and a payload to the stream
// - `arrive`                       -> `EdgeFrameDecoder::push` with the next bytes of the stream
// - `takeNext`                     -> one call of `EdgeFrameDecoder::next_frame`
//
// Model bounds and exclusions:
// - Payload sizes and pieces come from small sets around the header size and the payload limit. The
//   Lean theorems on `EdgeFrameLimit` cover every size.
// - The bytes of a payload and the encoder are out of the model. `edge_wire_codec_test.rs` covers
//   them and every value of the kind byte.
// - The end of the stream is out of the model, because the decoder does not see it.
module edge_frame_stream {
  pure val HEADER = 7
  pure val MAX_PAYLOAD = 2048
  pure val MAX_WAITING_FRAMES = 3

  type Frame = { seq: int, known: bool, payload: int }

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var wire: List[Frame]
  var sent: int
  var inFlight: int
  var buffered: int
  var taken: int
  var lastSeq: int
  var lastSize: int
  var lastKnown: bool
  var lastOutcome: str

  pure def min(a: int, b: int): int = if (a < b) a else b

  action initAs(name: str): bool = all {
    mutant' = name,
    wire' = [],
    sent' = 0,
    inFlight' = 0,
    buffered' = 0,
    taken' = 0,
    lastSeq' = 0,
    lastSize' = 0,
    lastKnown' = true,
    lastOutcome' = "none",
  }

  action init = initAs("none")

  // Each of these starts a walk that breaks one rule. The negative controls of the replay test show
  // that the implementation disagrees with it.
  action initWaitsForOversizedPayload = initAs("waitsForOversizedPayload")
  action initTakesCutOffPayload = initAs("takesCutOffPayload")
  action initSkipsUnknownKind = initAs("skipsUnknownKind")
  action initRefusesLargestPayload = initAs("refusesLargestPayload")
  action initLosesFrameAfterFrame = initAs("losesFrameAfterFrame")
  action initKeepsHeaderOfTakenFrame = initAs("keepsHeaderOfTakenFrame")

  action keepTaken = all {
    taken' = taken,
    lastSeq' = lastSeq,
    lastSize' = lastSize,
    lastKnown' = lastKnown,
  }

  action send(known: bool, payload: int): bool = all {
    length(wire) < MAX_WAITING_FRAMES,
    mutant' = mutant,
    wire' = wire.append({ seq: sent + 1, known: known, payload: payload }),
    sent' = sent + 1,
    inFlight' = inFlight + HEADER + payload,
    buffered' = buffered,
    keepTaken,
    lastOutcome' = "none",
  }

  action sendFrame = {
    nondet payload = Set(0, 1, MAX_PAYLOAD, MAX_PAYLOAD + 1).oneOf()
    send(true, payload)
  }

  action sendUnknownKind = send(false, 1)

  action arriveBytes(count: int): bool = all {
    inFlight > 0,
    mutant' = mutant,
    wire' = wire,
    sent' = sent,
    inFlight' = inFlight - min(count, inFlight),
    buffered' = buffered + min(count, inFlight),
    keepTaken,
    lastOutcome' = "none",
  }

  action arrive = {
    nondet count = Set(1, HEADER - 1, HEADER, HEADER + 1, HEADER + MAX_PAYLOAD).oneOf()
    arriveBytes(count)
  }

  // An unknown kind and an oversized payload are refused from the header alone.
  def verdict(frame: Frame): str =
    if (not(frame.known) and mutant != "skipsUnknownKind") "malformed"
    else if (frame.payload > MAX_PAYLOAD and mutant != "waitsForOversizedPayload") "tooLarge"
    else if (frame.payload == MAX_PAYLOAD and mutant == "refusesLargestPayload") "tooLarge"
    else if (buffered < HEADER + frame.payload and mutant != "takesCutOffPayload") "waiting"
    else "frame"

  action answer(outcome: str): bool = all {
    mutant' = mutant,
    wire' = wire,
    sent' = sent,
    inFlight' = inFlight,
    buffered' = buffered,
    keepTaken,
    lastOutcome' = outcome,
  }

  action take(frame: Frame): bool = {
    val skipped = if (mutant == "losesFrameAfterFrame" and taken > 0) 1 else 0
    val kept = if (mutant == "keepsHeaderOfTakenFrame") HEADER else 0
    all {
      mutant' = mutant,
      wire' = tail(wire),
      sent' = sent,
      inFlight' = inFlight,
      buffered' = buffered - HEADER - frame.payload + kept,
      taken' = taken + 1,
      lastSeq' = frame.seq + skipped,
      lastSize' = frame.payload,
      lastKnown' = frame.known,
      lastOutcome' = "frame",
    }
  }

  action takeNext =
    if (length(wire) == 0 or buffered < HEADER) answer("waiting")
    else if (verdict(head(wire)) == "frame") take(head(wire))
    else answer(verdict(head(wire)))

  action step = any {
    sendFrame,
    sendUnknownKind,
    arrive,
    takeNext,
  }

  val bytesAccounted =
    inFlight + buffered == wire.foldl(0, (sum, frame) => sum + HEADER + frame.payload)
  val framesInOrder = lastSeq == taken and taken + length(wire) == sent
  val onlyKnownKindsTaken = lastKnown
  val payloadWithinLimit = lastSize <= MAX_PAYLOAD
  val waitingBufferBounded = (lastOutcome == "waiting") implies (buffered < HEADER + MAX_PAYLOAD)
  val onlyWholeFramesTaken = buffered >= 0
  // Every refused frame stays at the front, so the decoder cannot find a frame behind it.
  val refusalMatchesFront = and {
    (lastOutcome == "malformed") implies (length(wire) > 0 and not(head(wire).known)),
    (lastOutcome == "tooLarge") implies (length(wire) > 0 and head(wire).payload > MAX_PAYLOAD),
  }
  val invariant = all {
    bytesAccounted,
    framesInOrder,
    onlyKnownKindsTaken,
    payloadWithinLimit,
    waitingBufferBounded,
    onlyWholeFramesTaken,
    refusalMatchesFront,
  }

  run frameArrivesInPiecesTest = init
    .then(send(true, 1))
    .then(arriveBytes(HEADER - 1))
    .then(takeNext)
    .expect(lastOutcome == "waiting")
    .then(arriveBytes(1))
    .then(takeNext)
    .expect(lastOutcome == "waiting")
    .then(arriveBytes(1))
    .then(takeNext)
    .expect(lastOutcome == "frame" and lastSeq == 1 and lastSize == 1)

  run severalFramesArriveTogetherTest = init
    .then(send(true, 0))
    .then(send(true, 1))
    .then(arriveBytes(HEADER + MAX_PAYLOAD))
    .then(takeNext)
    .then(takeNext)
    .expect(taken == 2 and lastSeq == 2 and buffered == 0)
    .then(takeNext)
    .expect(lastOutcome == "waiting")

  run oversizedFrameIsRefusedFromItsHeaderTest = init
    .then(send(true, MAX_PAYLOAD + 1))
    .then(send(true, 0))
    .then(arriveBytes(HEADER))
    .then(takeNext)
    .expect(lastOutcome == "tooLarge")
    .then(arriveBytes(HEADER + MAX_PAYLOAD))
    .then(takeNext)
    .expect(lastOutcome == "tooLarge" and taken == 0)

  run unknownKindIsRefusedForGoodTest = init
    .then(send(false, 1))
    .then(send(true, 0))
    .then(arriveBytes(HEADER))
    .then(takeNext)
    .expect(lastOutcome == "malformed")
    .then(arriveBytes(HEADER + 1))
    .then(takeNext)
    .expect(lastOutcome == "malformed" and taken == 0)
}
