// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The buffers of `TcpFramingDecoder` (#3165): `body` is the frame that is read or emitted,
// `spare` the buffer of the frame before it, and `queued` the input behind a complete frame.
//
// The connection header has been read. The stream has three frames of 2, 1 and 3 bytes and
// then a frame header with a negative length. It arrives in chunks of any size.
//
// | spec | Rust |
// |---|---|
// | `offer`, `offerIgnored` | `TcpFramingDecoder::offer` |
// | `emit` | `poll_frame` |
// | `consume` | `consume_frame` |
// | `consumeLent` | `lend_body`, `return_body` when the reader gives the buffer back, `consume_frame` |
// | `endInput`, `cancel` | `end_of_input`, `cancel` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a reader that fails
// or unwinds does not give a lent buffer back (`consumeLent(false)`). No callback runs and no
// value of a user drops inside the stage.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:114-143, stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:61-149
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:97-111, remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:154-157
// Differences: Pekko keeps the input in one `ByteString` and copies each frame out of it. The stage here
// copies into a buffer that it uses again, which a user cannot see.
module tcp_framing_buffers_impl {
  import tcp_framing_buffers_rules as contract from "../boundary/tcp_framing_buffers_boundary"

  // fraktor-added: the bytes of a frame header.
  pure val HEADER = 4

  // fraktor-added: the bytes of the whole stream.
  pure val STREAM = 22

  // fraktor-added: the sizes of the chunks: parts of a header, of a body, and more than a frame.
  pure val CHUNKS = 1.to(9)

  // fraktor-added: `FramingPhase` behind the connection header.
  type Phase = Length | Body | Ready | Emitting | Closed | Failed

  // fraktor-added: a buffer with the number of bytes in it.
  type Buffer = NoBuffer | Bytes(int)

  // fraktor-added: `frame` counts the frames before the current one, and `offered` and `read` the bytes of the stream.
  type State = {
    phase: Phase, frame: int, offered: int, read: int, body: Buffer, spare: Buffer, queued: int, ended: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a stage that has read the connection header.
  pure val initial: State = {
    phase: Length, frame: 0, offered: 0, read: 0, body: NoBuffer, spare: NoBuffer, queued: 0, ended: false,
    seen: contract::initial,
  }

  // fraktor-added: where a frame header begins.
  pure def startOf(frame: int): int =
    if (frame == 0) 0 else if (frame == 1) 6 else if (frame == 2) 11 else 18

  // fraktor-added: the declared length of a frame.
  pure def sizeOf(frame: int): int =
    if (frame == 0) 2 else if (frame == 1) 1 else if (frame == 2) 3 else -1

  // fraktor-added: the bytes in a buffer.
  pure def lengthOf(buffer: Buffer): int =
    match buffer {
      | NoBuffer => 0
      | Bytes(count) => count
    }

  // fraktor-added: `is_reading`.
  pure def isReading(phase: Phase): bool =
    match phase {
      | Length => true
      | Body => true
      | Ready => false
      | Emitting => false
      | Closed => false
      | Failed => false
    }

  // fraktor-added: whether the stage has ended.
  pure def isStopped(phase: Phase): bool =
    match phase {
      | Length => false
      | Body => false
      | Ready => false
      | Emitting => false
      | Closed => true
      | Failed => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:92-93
  pure def stopped(s: State, phase: Phase): State =
    { ...s, phase: phase, body: NoBuffer, spare: NoBuffer, queued: 0, seen: contract::ends(s.seen, false) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:119-133
  pure def parsed(s: State): State = {
    pure val bodyStart = startOf(s.frame) + HEADER
    pure val declared = sizeOf(s.frame)
    pure val end = if (s.offered < bodyStart + declared) s.offered else bodyStart + declared
    pure val from = if (s.phase == Body) s.read else bodyStart
    pure val before = if (s.phase == Body) lengthOf(s.body) else lengthOf(s.spare)
    if (s.offered < bodyStart)
      { ...s, phase: Length, read: s.offered, queued: 0, seen: contract::reads(s.seen, s.offered, s.offered) }
    else if (declared < 0) stopped(s, Failed)
    else {
      ...s,
      phase: if (end == bodyStart + declared) Ready else Body,
      read: end,
      body: Bytes(before + end - from),
      spare: NoBuffer,
      queued: s.offered - end,
      seen: contract::reads(s.seen, s.offered, end + (s.offered - end)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:98-102
  pure def settled(s: State): State =
    stopped(s, if (s.phase == Length and s.read == startOf(s.frame)) Closed else Failed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:73-81
  pure def released(s: State, spare: Buffer): State = {
    pure val after = parsed({ ...s, phase: Length, frame: s.frame + 1, body: NoBuffer, spare: spare })
    if (after.ended and isReading(after.phase)) settled(after) else after
  }

  // fraktor-added: the start of the stream.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:124-138
  action offer(taken: int): bool = all {
    isReading(state.phase),
    state.offered + taken <= STREAM,
    state' = parsed({ ...state, offered: state.offered + taken }),
  }

  // fraktor-added: a stage with a complete frame leaves the chunk to its caller, and one that has ended drops it.
  action offerIgnored: bool = all { not(isReading(state.phase)), state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:130-131
  action emit: bool = all {
    state.phase == Ready,
    state' = {
      ...state,
      phase: Emitting,
      seen: contract::delivers(state.seen, lengthOf(state.body), sizeOf(state.frame)),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:122
  action consume: bool = all { state.phase == Emitting, state' = released(state, Bytes(0)) }

  // fraktor-added: the reader takes the bytes out of the stage, and gives the buffer back or not.
  action consumeLent(returned: bool): bool = all {
    state.phase == Emitting,
    state' = released(state, if (returned) Bytes(0) else NoBuffer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:140-149
  action endInput: bool = all {
    not(isStopped(state.phase)),
    not(state.ended),
    state' = if (isReading(state.phase)) settled(state) else { ...state, ended: true },
  }

  // fraktor-added: the connection is given up.
  action cancel: bool = all { not(isStopped(state.phase)), state' = stopped(state, Closed) }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet taken = CHUNKS.oneOf()
    nondet returned = Bool.oneOf()
    // Few connections end, so that the walks get past the first frame.
    nondet turn = 1.to(8).oneOf()
    if (turn == 1) any { offerIgnored, endInput, cancel }
    else any { offer(taken), offerIgnored, emit, consume, consumeLent(returned) }
  }

  // fraktor-added: negative control, the next frame is read behind the bytes of the last one.
  action mutantConsumeKeepsBytes: bool = all { state.phase == Emitting, state' = released(state, state.body) }

  // fraktor-added: negative control, the end of the input inside a frame leaves the partial frame in place.
  action mutantEndKeepsPartialFrame: bool = all {
    state.phase == Body,
    state' = {
      ...settled(state), body: state.body, seen: contract::ends(state.seen, true),
    },
  }

  // fraktor-added: negative control, the input behind a complete frame is dropped.
  action mutantOfferDropsTheRest(taken: int): bool = {
    val after = parsed({ ...state, offered: state.offered + taken })
    all {
      isReading(state.phase),
      state.offered + taken <= STREAM,
      after.queued > 0,
      state' = { ...after, queued: 0, seen: contract::reads(after.seen, after.offered, after.read) },
    }
  }

  // fraktor-added: the walks of `mutantConsumeKeepsBytes`.
  action mutantStepConsumeKeepsBytes: bool = any { step, mutantConsumeKeepsBytes }

  // fraktor-added: the walks of `mutantEndKeepsPartialFrame`.
  action mutantStepEndKeepsPartialFrame: bool = any { step, mutantEndKeepsPartialFrame }

  // fraktor-added: the walks of `mutantOfferDropsTheRest`.
  action mutantStepOfferDropsTheRest: bool = {
    nondet dropped = CHUNKS.oneOf()
    any { step, mutantOfferDropsTheRest(dropped) }
  }

  // fraktor-added: a stage holds a frame only while it reads or emits one, and input only behind a complete one.
  val buffersFollowThePhase: bool = and {
    (state.phase == Length or isStopped(state.phase)) implies state.body == NoBuffer,
    isStopped(state.phase) implies state.spare == NoBuffer,
    (isReading(state.phase) or isStopped(state.phase)) implies state.queued == 0,
    lengthOf(state.spare) == 0,
    not(isStopped(state.phase)) implies state.read + state.queued == state.offered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:97-111
  val invariant: bool = and { contract::contractHolds(state.seen), buffersFollowThePhase }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:97-111
  run aChunkOfSeveralFramesTest = init
    .then(offer(9)).expect(state.phase == Ready and state.body == Bytes(2) and state.queued == 3 and invariant)
    .then(emit).then(consume).expect(state.phase == Length and state.spare == Bytes(0) and state.queued == 0)
    .then(offer(9)).then(emit).then(consume)
    .expect(state.phase == Ready and state.body == Bytes(3) and state.seen.delivered == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:154-157
  run theEndInsideAFrameTest = init
    .then(offer(5)).expect(state.phase == Body and state.body == Bytes(1))
    .then(endInput).expect(state.phase == Failed and state.body == NoBuffer and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:125-130
  run aRefusedLengthReleasesTheInputTest = init
    .then(offer(6)).then(emit).then(consume).then(offer(5)).then(emit).then(consume)
    .then(offer(9)).then(emit).expect(state.queued == 2)
    .then(consumeLent(true)).expect(state.phase == Length and state.spare == Bytes(0) and invariant)
    .then(offer(2)).expect(state.phase == Failed and state.spare == NoBuffer and invariant)

  // fraktor-added: the stage goes on without a buffer that its reader kept.
  run aReaderKeepsTheBufferTest = init
    .then(offer(7)).then(emit).then(consumeLent(false)).expect(state.spare == NoBuffer and invariant)
    .then(offer(4)).then(emit).expect(state.seen.delivered == 2 and invariant)

  // fraktor-added: the second frame has the bytes of the first one as well.
  run mutantConsumeKeepsBytesTest = init
    .then(offer(6)).then(emit).then(mutantConsumeKeepsBytes).then(offer(5)).then(emit)
    .expect(state.seen.strayed and not(invariant))

  // fraktor-added: the partial frame outlives the connection.
  run mutantEndKeepsPartialFrameTest = init
    .then(offer(5)).then(mutantEndKeepsPartialFrame).expect(state.seen.kept and not(invariant))

  // fraktor-added: the header of the second frame is gone.
  run mutantOfferDropsTheRestTest = init
    .then(mutantOfferDropsTheRest(9)).expect(state.seen.lost and not(invariant))
}
