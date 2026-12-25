// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_outbound_framing {
  // Codecs.scala:153-175,189-209; ArteryTcpTransport.scala:184-192.
  // A write is either the connection header or a frame whose size excludes its length prefix.
  type Write = Header({ magic: str, lane: int }) | Frame(int)
  // Four-byte prefixes in settings order (ArterySettings.scala:127-132).
  pure val tcpMagic = List("TEST", "PEKK")
  type Connection = { lane: int, attempts: int, dropped: int, writes: List[Write] }
  // remaining is -1 after an oversize chunk. frozenAt records the length at the first rejection.
  type Buffer = { active: bool, size: int, remaining: int, frozenAt: int }
  var outbound: Connection
  var buffer: Buffer

  // Small configured limits exercise the same inclusive boundaries as the transport defaults.
  pure def limit(lane: int): int = if (lane == 3) 39 else 37
  pure def initialBuffer(lane: int, active: bool): Buffer =
    { active: active, size: 35, remaining: limit(lane) - 35, frozenAt: -1 }

  action openLane(lane: int): bool = all {
    outbound' = { lane: lane, attempts: 0, dropped: 0, writes: List() },
    buffer' = initialBuffer(lane, false),
  }
  action init = openLane(2)

  pure def record(c: Connection, frameBytes: int, accepted: bool, magicIndex: int): Connection = {
    val a = { ...c, attempts: c.attempts + 1 }
    val prefix = if (a.writes.length() == 0) List(Header({ magic: tcpMagic.nth(magicIndex), lane: a.lane })) else a.writes
    if (accepted) { ...a, writes: prefix.append(Frame(frameBytes)) } else { ...a, dropped: a.dropped + 1 }
  }

  action pushWith(frameBytes: int, checkLimit: bool, magicIndex: int): bool = all {
    not(buffer.active),
    outbound' = record(outbound, frameBytes, not(checkLimit) or frameBytes <= limit(outbound.lane), magicIndex),
    buffer' = buffer,
  }

  action push(frameBytes: int): bool = pushWith(frameBytes, true, 0)
  action beginChunks = all {
    not(buffer.active), outbound' = outbound, buffer' = initialBuffer(outbound.lane, true),
  }

  action appendWith(bytes: int, keepRejection: bool): bool = {
    val b = buffer
    val room = if (b.remaining < 0 and not(keepRejection)) limit(outbound.lane) - b.size else b.remaining
    val fits = bytes <= room
    all {
      b.active, outbound' = outbound,
      buffer' = { ...b, size: if (fits) b.size + bytes else b.size,
        remaining: if (fits) room - bytes else -1,
        frozenAt: if (b.frozenAt < 0 and not(fits)) b.size else b.frozenAt },
    }
  }
  action appendChunk(bytes: int): bool = appendWith(bytes, true)
  action finishChunks = all {
    buffer.active, outbound' = record(outbound, buffer.size, buffer.remaining >= 0, 0),
    buffer' = initialBuffer(outbound.lane, false),
  }

  action step = {
    nondet lane = Set(1, 2, 3).oneOf()
    nondet frameBytes = Set(35, 37, 38, 39, 40).oneOf()
    nondet bytes = Set(0, 1, 2, 3, 5).oneOf()
    any { openLane(lane), push(frameBytes), beginChunks, appendChunk(bytes), finishChunks }
  }

  val headerPrecedesFrames =
    outbound.writes.length() == 0 or (
      outbound.writes.length() >= 2 and outbound.writes.indices().forall(i =>
        match outbound.writes.nth(i) {
          | Header(header) => i == 0 and header.lane == outbound.lane
          | Frame(_) => i > 0
        })
    )
  val headerUsesFirstMagic = outbound.writes.indices().forall(i =>
    match outbound.writes.nth(i) {
      | Header(header) => header.magic == tcpMagic.head()
      | Frame(_) => true
    })
  val framesFitLane = outbound.writes.indices().forall(i =>
    match outbound.writes.nth(i) {
      | Header(_) => true
      | Frame(frameBytes) => frameBytes <= limit(outbound.lane)
    })
  val oneResultPerMessage = outbound.attempts == outbound.dropped +
    (if (outbound.writes.length() == 0) 0 else outbound.writes.length() - 1)
  val chunkCapacity = buffer.frozenAt >= 0 or
    (buffer.remaining >= 0 and buffer.size + buffer.remaining == limit(outbound.lane))
  val rejectedBufferIsFrozen = buffer.frozenAt < 0 or
    (buffer.remaining == -1 and buffer.size == buffer.frozenAt)
  val invariant = and { headerPrecedesFrames, headerUsesFirstMagic, framesFitLane, oneResultPerMessage, chunkCapacity, rejectedBufferIsFrozen }
  action mutantWrongMagicStep = pushWith(35, true, 1)
  action mutantOversizeStep = any { step, pushWith(40, false, 0) }
  action mutantReviveRejectedStep = any { step, appendWith(0, false) }

  run outboundLimitAndContinuationTest =
    init.then(push(38)).expect(outbound.dropped == 1 and outbound.writes == List())
      .then(push(37)).then(push(38)).then(push(35))
      .expect(outbound.dropped == 2 and outbound.writes == List(Header({ magic: "TEST", lane: 2 }), Frame(37), Frame(35)))
      .then(openLane(1)).then(push(38)).then(push(37))
      .expect(outbound.dropped == 1 and outbound.writes == List(Header({ magic: "TEST", lane: 1 }), Frame(37)))
      .then(openLane(3)).then(push(40)).then(push(39)).then(push(38))
      .expect(outbound.dropped == 1 and outbound.writes == List(Header({ magic: "TEST", lane: 3 }), Frame(39), Frame(38)))

  run bugWriteWrongMagicTest =
    init.then(pushWith(35, true, 1)).expect(not(headerUsesFirstMagic) and headerPrecedesFrames)

  run bugWriteOversizeFrameTest =
    init.then(pushWith(38, false, 0)).expect(not(framesFitLane) and outbound.dropped == 0)

  run chunkLimitsAndContinuationTest =
    init.then(beginChunks).then(appendChunk(1)).then(appendChunk(1)).then(appendChunk(0))
      .expect(buffer.size == 37 and buffer.remaining == 0).then(finishChunks)
      .then(beginChunks).then(appendChunk(1)).then(appendChunk(2)).then(appendChunk(0)).then(appendChunk(1))
      .expect(buffer.size == 36 and buffer.remaining == -1).then(finishChunks)
      .then(push(35)).expect(outbound.dropped == 1 and outbound.writes == List(Header({ magic: "TEST", lane: 2 }), Frame(37), Frame(35)))

  run bugReviveRejectedChunkTest =
    init.then(beginChunks).then(appendChunk(3)).then(appendWith(0, false))
      .expect(not(rejectedBufferIsFrozen)).then(finishChunks)
      .expect(outbound.dropped == 0 and outbound.writes == List(Header({ magic: "TEST", lane: 2 }), Frame(35)))
}
