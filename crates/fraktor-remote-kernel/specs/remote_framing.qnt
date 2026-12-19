// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_framing {
  // connection.phase tracks framing::FramingPhase.
  // TcpFraming.scala:59-72,92-140 and ArteryTcpTransport.scala:329-360.
  // A magic token represents four UTF-8 bytes. Body chunks retain their byte counts.
  type Phase = Magic | StreamId | Length | Body | Ready | Emitting | Closed | Failed
  type Frame = { lane: int, declared: int, received: int }
  // Bytes of the same chunk queued behind a complete frame. The next body declares 2 bytes.
  type Behind = NothingBehind | PrefixBehind | BodyBehind | CompleteBehind
  type Connection = {
    phase: Phase,
    accepted: List[str],
    magicBytes: int,
    magic: str,
    lane: int,
    prefix: List[int],
    frame: Frame,
    ownsInput: bool,
    emitting: bool,
    count: int,
    lastFrame: Frame,
    behind: Behind,
    inputEnded: bool,
    receivedByEof: int,
  }

  var connection: Connection

  pure val ordinaryMax = 262144
  pure val largeMax = 2097152
  pure val defaultMagic = List("PEKK", "AKKA")
  pure val customMagic = List("TEST", "AKKA")
  pure val emptyFrame = { lane: 0, declared: 0, received: 0 }
  pure val lanes = Set(1, 2, 3)

  pure def open(accepted: List[str]): Connection = {
    phase: Magic, accepted: accepted, magicBytes: 0, magic: "", lane: 0,
    prefix: List(), frame: emptyFrame, ownsInput: false, emitting: false,
    count: 0, lastFrame: emptyFrame, behind: NothingBehind, inputEnded: false, receivedByEof: 0,
  }

  pure def frameLimit(lane: int): int =
    if (lane == 3) largeMax else ordinaryMax

  pure def signedLength(bytes: List[int]): int = {
    val high = bytes.nth(3)
    bytes.nth(0) + 256 * bytes.nth(1) + 65536 * bytes.nth(2) +
      16777216 * (if (high >= 128) high - 256 else high)
  }

  pure def stop(c: Connection, phase: Phase): Connection = {
    ...c, phase: phase, magicBytes: 0, prefix: List(), frame: emptyFrame,
    ownsInput: false, emitting: false, behind: NothingBehind,
  }

  action init = connection' = open(defaultMagic)
  action initCustom = connection' = open(customMagic)

  // `known` is the magic the decoder compares against; only `connection.accepted` is configured.
  action readMagicAgainst(n: int, magic: str, known: List[str]): bool = {
    val total = connection.magicBytes + n
    all {
      connection.phase == Magic,
      n > 0 and total <= 4,
      connection' =
        if (total < 4) { ...connection, magicBytes: total }
        else if (known.indices().exists(i => known.nth(i) == magic))
          { ...connection, phase: StreamId, magicBytes: 0, magic: magic }
        else stop(connection, Failed),
    }
  }

  action readMagicWith(n: int, magic: str, check: bool): bool =
    readMagicAgainst(n, magic, if (check) connection.accepted else List(magic))

  action readMagic(n: int, magic: str): bool = readMagicWith(n, magic, true)

  action readStreamId(lane: int): bool = all {
    connection.phase == StreamId,
    connection' = { ...connection, phase: Length, lane: lane },
  }

  pure def recordLength(c: Connection, declared: int, limit: int): Connection =
    if (declared < 0 or declared > limit) stop(c, Failed)
    else {
      ...c, phase: if (declared == 0) Ready else Body, prefix: List(),
      frame: { lane: c.lane, declared: declared, received: 0 }, ownsInput: true,
    }

  action readLengthWith(chunk: List[int], limit: int): bool = {
    val bytes = connection.prefix.concat(chunk)
    all {
      connection.phase == Length,
      chunk.length() > 0 and bytes.length() <= 4,
      connection' =
        if (bytes.length() < 4) { ...connection, prefix: bytes }
        else recordLength(connection, signedLength(bytes), limit),
    }
  }

  action readLength(chunk: List[int]): bool =
    readLengthWith(chunk, frameLimit(connection.lane))

  // The last body bytes of a frame and `behind` arrive in one chunk.
  action readBodyThen(n: int, behind: Behind): bool = {
    val frame = connection.frame
    all {
      connection.phase == Body,
      n > 0 and frame.received + n == frame.declared,
      connection' = { ...connection, phase: Ready, frame: { ...frame, received: frame.declared }, behind: behind },
    }
  }

  action readBody(n: int): bool = {
    val frame = connection.frame
    val received = frame.received + n
    all {
      connection.phase == Body,
      n > 0 and received <= frame.declared,
      connection' = {
        ...connection, phase: if (received == frame.declared) Ready else Body,
        frame: { ...frame, received: received },
      },
    }
  }

  action beginEmitWith(requireReady: bool, requireKnownLane: bool): bool = all {
    connection.phase == Ready or (not(requireReady) and connection.phase == Body),
    connection' =
      if (requireKnownLane and not(lanes.contains(connection.lane))) stop(connection, Failed)
      else {
        ...connection, phase: Emitting, emitting: true,
        lastFrame: connection.frame, count: connection.count + 1,
      },
  }

  action beginEmit = beginEmitWith(true, true)

  // ByteStringParser.scala:84-102: once input ended, the bytes left behind a delivered frame
  // yield another complete frame, finish the stage, or fail it as truncated.
  action finishEmitWith(settleBody: bool, preserveComplete: bool): bool = {
    val c = connection
    val released = { ...c, phase: Length, frame: emptyFrame, ownsInput: false, emitting: false, behind: NothingBehind }
    val parsed = match c.behind {
      | NothingBehind => released
      | PrefixBehind => { ...released, prefix: List(2) }
      | BodyBehind => { ...released, phase: Body, frame: { lane: c.lane, declared: 2, received: 1 }, ownsInput: true }
      | CompleteBehind =>
          { ...released, phase: Ready, frame: { lane: c.lane, declared: 2, received: 2 }, ownsInput: true }
    }
    all {
      c.phase == Emitting,
      connection' =
        if (c.inputEnded and parsed.phase == Ready and not(preserveComplete)) stop(parsed, Closed)
        else if (c.inputEnded and parsed.phase != Ready and (settleBody or parsed.phase == Length))
          stop(parsed, if (isTruncated(parsed)) Failed else Closed)
        else parsed,
    }
  }

  action finishEmit = finishEmitWith(true, true)

  action readDuringEmitWith(deferRead: bool): bool = all {
    connection.phase == Emitting,
    connection' =
      if (deferRead) connection
      else { ...connection, phase: Length, prefix: List(1) },
  }

  action readDuringEmit = readDuringEmitWith(true)

  pure def isTruncated(c: Connection): bool =
    c.magicBytes > 0 or c.prefix.length() > 0 or c.phase == Body

  action endInputWith(releaseInput: bool): bool = {
    val ended = stop(connection, if (isTruncated(connection)) Failed else Closed)
    all {
      Set(Magic, StreamId, Length, Body).contains(connection.phase),
      connection' = if (releaseInput) ended else { ...ended, ownsInput: connection.ownsInput },
    }
  }

  action endInput = endInputWith(true)

  // The input ends while a frame waits for downstream; it is applied when the frame is released.
  action endInputLater = all {
    Set(Ready, Emitting).contains(connection.phase) and not(connection.inputEnded),
    connection' = {
      ...connection, inputEnded: true,
      receivedByEof: connection.count +
        (if (connection.phase == Ready) 1 else 0) + (if (connection.behind == CompleteBehind) 1 else 0),
    },
  }

  action cancelConnection = all {
    connection.phase != Closed and connection.phase != Failed,
    connection' = stop({ ...connection, receivedByEof: 0 }, Closed),
  }

  action reopen = {
    nondet accepted = Set(defaultMagic, customMagic).oneOf()
    all {
      Set(Closed, Failed).contains(connection.phase),
      connection' = open(accepted),
    }
  }

  action step = {
    nondet magic = Set("PEKK", "AKKA", "TEST", "WRON").oneOf()
    nondet magicSize = 1.to(4).oneOf()
    nondet lane = Set(1, 2, 3, 4).oneOf()
    nondet chunk = Set(
      List(0), List(1), List(0, 0), List(0, 0, 0), List(0, 0, 0, 0),
      List(5, 0, 0, 0), List(255, 255, 255, 255), List(0, 0, 4, 0),
      List(1, 0, 4, 0), List(0, 0, 32, 0), List(1, 0, 32, 0)
    ).oneOf()
    nondet n = Set(1, connection.frame.declared - connection.frame.received).oneOf()
    nondet behind = Set(NothingBehind, PrefixBehind, BodyBehind, CompleteBehind).oneOf()
    any {
      readMagic(magicSize, magic), readStreamId(lane), readLength(chunk), readBody(n), readBodyThen(n, behind),
      beginEmit, finishEmit, readDuringEmit, endInput, endInputLater, cancelConnection, reopen,
    }
  }

  val acceptedConnectionMagic =
    connection.magic != "" implies
      connection.accepted.indices().exists(i => connection.accepted.nth(i) == connection.magic)

  val recognizedStream =
    connection.count > 0 implies lanes.contains(connection.lastFrame.lane)

  val boundedFrame =
    connection.ownsInput implies
      0 <= connection.frame.declared and connection.frame.declared <= frameLimit(connection.lane)

  val completeFramesOnly =
    connection.count > 0 implies
      connection.lastFrame.received == connection.lastFrame.declared and connection.lastFrame.lane == connection.lane

  val closedInputReleased =
    Set(Closed, Failed).contains(connection.phase) implies
      not(connection.ownsInput) and connection.prefix.length() == 0 and connection.magicBytes == 0

  val emissionIsExclusive =
    connection.emitting implies connection.phase == Emitting and connection.prefix.length() == 0

  val endedInputSettles =
    connection.inputEnded implies Set(Ready, Emitting, Closed, Failed).contains(connection.phase)

  val endDrainsCompleteFrames =
    connection.phase == Closed implies connection.count >= connection.receivedByEof

  val invariant = and {
    acceptedConnectionMagic, recognizedStream, boundedFrame, completeFramesOnly,
    closedInputReleased, emissionIsExclusive, endedInputSettles, endDrainsCompleteFrames,
  }

  action mutantMagicStep = any { step, readMagicWith(4 - connection.magicBytes, "WRON", false) }
  action mutantDefaultMagicStep = any { step, readMagicAgainst(4 - connection.magicBytes, "PEKK", defaultMagic) }
  action mutantStreamStep = any { step, beginEmitWith(true, false) }
  action mutantLimitStep = any { step, readLengthWith(List(1, 0, 4, 0), largeMax) }
  action mutantPartialStep = any { step, beginEmitWith(false, true) }
  action mutantCloseStep = any { step, endInputWith(false) }
  action mutantReentryStep = any { step, readDuringEmitWith(false) }
  action mutantSettleAtLengthOnlyStep = any { step, finishEmitWith(false, true) }
  action mutantDiscardCompleteAtEofStep = any { step, finishEmitWith(true, false) }

  action ordinaryConnection = init.then(readMagic(4, "PEKK")).then(readStreamId(2))

  run connectionHeaderTest =
    init.then(readMagic(2, "PEKK")).expect(connection.phase == Magic)
      .then(readMagic(2, "PEKK")).then(readStreamId(1))
      .then(readLength(List(0, 0, 0, 0))).then(beginEmit)
      .expect(connection.lastFrame == { lane: 1, declared: 0, received: 0 })

  run legacyAndCustomMagicTest =
    init.then(readMagic(4, "AKKA")).expect(connection.phase == StreamId and defaultMagic.nth(0) == "PEKK")
      .then(initCustom).then(readMagic(4, "TEST"))
      .expect(connection.phase == StreamId and connection.accepted.nth(0) == "TEST")
      .then(initCustom).then(readMagic(4, "PEKK")).expect(connection.phase == Failed)

  run rejectsWrongHeaderTest =
    init.then(readMagic(4, "WRON")).expect(connection.phase == Failed)

  action unknownConnection = init.then(readMagic(4, "PEKK")).then(readStreamId(4))

  run unknownStreamWaitsForFrameTest =
    unknownConnection.expect(connection.phase == Length and connection.lane == 4)
      .then(endInput).expect(connection.phase == Closed and connection.count == 0)
      .then(unknownConnection).then(readLength(List(2, 0, 0, 0))).then(readBody(1))
      .then(endInput).expect(connection.phase == Failed and connection.count == 0)
      .then(unknownConnection).then(readLength(List(2, 0, 0, 0))).then(readBody(2))
      .expect(connection.phase == Ready and connection.lane == 4)
      .then(beginEmit).expect(connection.phase == Failed and connection.count == 0)

  run chunkedFramesTest =
    init.then(readMagic(4, "PEKK")).then(readStreamId(3))
      .then(readLength(List(5, 0))).expect(connection.phase == Length)
      .then(readLength(List(0, 0))).then(readBody(2)).expect(connection.count == 0)
      .then(readBody(3)).then(beginEmit).then(readDuringEmit)
      .expect(connection.lastFrame == { lane: 3, declared: 5, received: 5 })
      .then(finishEmit).then(readLength(List(1, 0, 0, 0))).then(readBody(1)).then(beginEmit)
      .expect(connection.count == 2 and connection.lastFrame == { lane: 3, declared: 1, received: 1 })

  run frameLimitsTest =
    ordinaryConnection.then(readLength(List(255, 255, 255, 255))).expect(connection.phase == Failed)
      .then(ordinaryConnection).then(readLength(List(1, 0, 4, 0))).expect(connection.phase == Failed)
      .then(ordinaryConnection).then(readLength(List(0, 0, 4, 0))).then(readBody(ordinaryMax)).then(beginEmit)
      .expect(connection.lastFrame.declared == ordinaryMax)
      .then(init).then(readMagic(4, "PEKK")).then(readStreamId(3))
      .then(readLength(List(1, 0, 4, 0))).then(readBody(ordinaryMax + 1)).then(beginEmit)
      .expect(connection.lastFrame.declared == ordinaryMax + 1)
      .then(finishEmit).then(readLength(List(1, 0, 32, 0))).expect(connection.phase == Failed)

  run endOfInputTest =
    init.then(endInput).expect(connection.phase == Closed)
      .then(init).then(readMagic(2, "PEKK")).then(endInput).expect(connection.phase == Failed)
      .then(init).then(readMagic(2, "PEKK")).then(readMagic(2, "PEKK")).expect(connection.phase == StreamId)
      .then(endInput).expect(connection.phase == Closed and connection.count == 0 and closedInputReleased)
      .then(ordinaryConnection).then(readLength(List(1, 0))).then(endInput).expect(connection.phase == Failed)
      .then(ordinaryConnection).then(readLength(List(5, 0, 0, 0))).then(readBody(2)).then(endInput)
      .expect(connection.phase == Failed and closedInputReleased and connection.count == 0)
      .then(ordinaryConnection).then(readLength(List(5, 0, 0, 0))).then(cancelConnection)
      .expect(connection.phase == Closed and closedInputReleased)

  run endAfterDeliveredFrameTest =
    ordinaryConnection.then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, NothingBehind))
      .then(endInputLater).then(beginEmit).then(finishEmit).expect(connection.phase == Closed and closedInputReleased)
      .then(ordinaryConnection).then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, PrefixBehind))
      .then(endInputLater).then(beginEmit).then(finishEmit).expect(connection.phase == Failed and closedInputReleased)
      .then(ordinaryConnection).then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, BodyBehind))
      .then(beginEmit).then(endInputLater).then(finishEmit).expect(connection.phase == Failed and closedInputReleased)

  run endDrainsCompleteFramesTest =
    ordinaryConnection.then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, CompleteBehind))
      .then(endInputLater).expect(connection.count == 0 and connection.receivedByEof == 2)
      .then(beginEmit).expect(connection.count == 1 and connection.lastFrame.declared == 1)
      .then(finishEmit).expect(connection.phase == Ready and connection.count == 1)
      .then(beginEmit).expect(connection.count == 2 and connection.lastFrame.declared == 2)
      .then(finishEmit).expect(connection.phase == Closed and endDrainsCompleteFrames)

  run bugAcceptUnconfiguredMagicTest =
    init.then(readMagicWith(4, "WRON", false)).expect(not(acceptedConnectionMagic))

  run bugAcceptDefaultOverConfiguredMagicTest =
    initCustom.then(readMagicAgainst(4, "PEKK", customMagic.concat(defaultMagic))).expect(not(acceptedConnectionMagic))

  run bugRouteUnknownStreamTest =
    unknownConnection.then(readLength(List(0, 0, 0, 0)))
      .then(beginEmitWith(true, false)).expect(not(recognizedStream))

  run bugUseLargeLimitForOrdinaryTest =
    ordinaryConnection.then(readLengthWith(List(1, 0, 4, 0), largeMax)).expect(not(boundedFrame))

  run bugEmitPartialFrameTest =
    ordinaryConnection.then(readLength(List(5, 0, 0, 0))).then(readBody(2))
      .then(beginEmitWith(false, true)).expect(not(completeFramesOnly))

  run bugKeepInputAfterTruncationTest =
    ordinaryConnection.then(readLength(List(5, 0, 0, 0))).then(endInputWith(false))
      .expect(not(closedInputReleased))

  run bugReadDuringEmissionTest =
    ordinaryConnection.then(readLength(List(0, 0, 0, 0))).then(beginEmit)
      .then(readDuringEmitWith(false)).expect(not(emissionIsExclusive))

  run bugSettleAtLengthOnlyTest =
    ordinaryConnection.then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, BodyBehind))
      .then(endInputLater).then(beginEmit).then(finishEmitWith(false, true)).expect(not(endedInputSettles))

  run bugDiscardCompleteAtEofTest =
    ordinaryConnection.then(readLength(List(1, 0, 0, 0))).then(readBodyThen(1, CompleteBehind))
      .then(endInputLater).then(beginEmit).then(finishEmitWith(true, false)).expect(not(endDrainsCompleteFrames))
}
