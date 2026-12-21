// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_framing {
  // connection.phase tracks framing::FramingPhase.
  // TcpFraming.scala:59-72,92-140 and ArteryTcpTransport.scala:329-360.
  // A magic token represents four UTF-8 bytes. Body chunks retain their byte counts.
  pure val Magic = 0
  pure val StreamId = 1
  pure val Length = 2
  pure val Body = 3
  pure val Ready = 4
  pure val Emitting = 5
  pure val Closed = 6
  pure val Failed = 7

  // Bytes of the same chunk queued behind a complete frame. The next body declares 2 bytes.
  pure val NothingBehind = 0
  pure val PrefixBehind = 1
  pure val BodyBehind = 2
  pure val CompleteBehind = 3

  pure val MAGIC_NONE = 0
  pure val MAGIC_PEKK = 1
  pure val MAGIC_AKKA = 2
  pure val MAGIC_TEST = 3
  pure val MAGIC_WRON = 4

  pure val ordinaryMax = 262144
  pure val largeMax = 2097152
  pure val defaultMagic = List("PEKK", "AKKA")
  pure val customMagic = List("TEST", "AKKA")

  type Connection = {
    phase: int,
    customAccepted: bool,
    magicBytes: int,
    magic: int,
    lane: int,
    pLen: int,
    p0: int,
    p1: int,
    p2: int,
    fLane: int,
    fDeclared: int,
    fReceived: int,
    ownsInput: bool,
    emitting: bool,
    count: int,
    lfLane: int,
    lfDeclared: int,
    lfReceived: int,
    behind: int,
    inputEnded: bool,
    receivedByEof: int,
  }

  var connection: Connection

  pure def isKnownLane(lane: int): bool = lane == 1 or lane == 2 or lane == 3

  pure def magicCode(m: str): int =
    if (m == "PEKK") MAGIC_PEKK
    else if (m == "AKKA") MAGIC_AKKA
    else if (m == "TEST") MAGIC_TEST
    else if (m == "WRON") MAGIC_WRON
    else MAGIC_NONE

  pure def magicMatchesCode(custom: bool, m: int): bool =
    m == MAGIC_AKKA or (if (custom) m == MAGIC_TEST else m == MAGIC_PEKK)

  pure def open(custom: bool): Connection = {
    phase: Magic, customAccepted: custom, magicBytes: 0, magic: MAGIC_NONE, lane: 0,
    pLen: 0, p0: 0, p1: 0, p2: 0,
    fLane: 0, fDeclared: 0, fReceived: 0,
    ownsInput: false, emitting: false, count: 0,
    lfLane: 0, lfDeclared: 0, lfReceived: 0,
    behind: NothingBehind, inputEnded: false, receivedByEof: 0,
  }

  pure def frameLimit(lane: int): int =
    if (lane == 3) largeMax else ordinaryMax

  pure def effectiveLimit(lane: int): int = frameLimit(lane)

  pure def signedLength4(b0: int, b1: int, b2: int, b3: int): int =
    b0 + 256 * b1 + 65536 * b2 + 16777216 * (if (b3 >= 128) b3 - 256 else b3)

  pure def stop(c: Connection, nextPhase: int): Connection = {
    ...c, phase: nextPhase, magicBytes: 0, pLen: 0, p0: 0, p1: 0, p2: 0,
    fLane: 0, fDeclared: 0, fReceived: 0,
    ownsInput: false, emitting: false, behind: NothingBehind,
  }

  action init = connection' = open(false)
  action initCustom = connection' = open(true)

  // `acceptDefault` allows defaultMagic in addition to customAccepted when mutated for negative control.
  action readMagicCodeWith(n: int, mCode: int, check: bool, acceptDefault: bool): bool = {
    val total = connection.magicBytes + n
    val ok = not(check) or magicMatchesCode(connection.customAccepted, mCode) or
             (acceptDefault and magicMatchesCode(false, mCode))
    all {
      connection.phase == Magic,
      n > 0 and total <= 4,
      connection' =
        if (total < 4) { ...connection, magicBytes: total }
        else if (ok) { ...connection, phase: StreamId, magicBytes: 0, magic: mCode }
        else stop(connection, Failed),
    }
  }

  action readMagicWith(n: int, magic: str, check: bool, acceptDefault: bool): bool =
    readMagicCodeWith(n, magicCode(magic), check, acceptDefault)

  action readMagicCode(n: int, mCode: int): bool = readMagicCodeWith(n, mCode, true, false)

  action readMagic(n: int, magic: str): bool = readMagicCode(n, magicCode(magic))

  action readStreamId(lane: int): bool = all {
    connection.phase == StreamId,
    connection' = { ...connection, phase: Length, lane: lane },
  }

  pure def recordLength(c: Connection, declared: int, limit: int): Connection =
    if (declared < 0 or declared > limit) stop(c, Failed)
    else {
      ...c, phase: if (declared == 0) Ready else Body,
      pLen: 0, p0: 0, p1: 0, p2: 0,
      fLane: c.lane, fDeclared: declared, fReceived: 0, ownsInput: true,
    }

  pure def readLengthScalar(
    c: Connection, cLen: int, c0: int, c1: int, c2: int, c3: int, limit: int
  ): Connection = {
    val total = c.pLen + cLen
    val b0 = if (c.pLen >= 1) c.p0 else c0
    val b1 = if (c.pLen >= 2) c.p1 else if (c.pLen == 1) c0 else c1
    val b2 = if (c.pLen >= 3) c.p2 else if (c.pLen == 2) c0 else if (c.pLen == 1) c1 else c2
    val b3 = if (c.pLen == 3) c0 else if (c.pLen == 2) c1 else if (c.pLen == 1) c2 else c3
    if (total < 4) { ...c, pLen: total, p0: b0, p1: b1, p2: b2 }
    else recordLength(c, signedLength4(b0, b1, b2, b3), limit)
  }

  action readLengthFlat(cLen: int, c0: int, c1: int, c2: int, c3: int, limit: int): bool = all {
    connection.phase == Length,
    cLen > 0 and connection.pLen + cLen <= 4,
    connection' = readLengthScalar(connection, cLen, c0, c1, c2, c3, limit),
  }

  action readLengthWith(chunk: List[int], limit: int): bool = {
    val cLen = chunk.length()
    val c0 = if (cLen >= 1) chunk.nth(0) else 0
    val c1 = if (cLen >= 2) chunk.nth(1) else 0
    val c2 = if (cLen >= 3) chunk.nth(2) else 0
    val c3 = if (cLen >= 4) chunk.nth(3) else 0
    readLengthFlat(cLen, c0, c1, c2, c3, limit)
  }

  action readLength(chunk: List[int]): bool =
    readLengthWith(chunk, effectiveLimit(connection.lane))

  // Scalar encoding of the 11 length-prefix test chunks for Apalache without List allocations.
  pure def chunkLen(k: int): int =
    if (k <= 1) 1 else if (k == 2) 2 else if (k == 3) 3 else 4
  pure def chunkB0(k: int): int =
    if (k == 1 or k == 8 or k == 10) 1 else if (k == 5) 5 else if (k == 6) 255 else 0
  pure def chunkB1(k: int): int = if (k == 6) 255 else 0
  pure def chunkB2(k: int): int =
    if (k == 6) 255 else if (k == 7 or k == 8) 4 else if (k == 9 or k == 10) 32 else 0
  pure def chunkB3(k: int): int = if (k == 6) 255 else 0

  action readLengthSample(k: int): bool =
    readLengthFlat(chunkLen(k), chunkB0(k), chunkB1(k), chunkB2(k), chunkB3(k), effectiveLimit(connection.lane))

  // The last body bytes of a frame and `behind` arrive in one chunk.
  action readBodyThen(n: int, behind: int): bool = all {
    connection.phase == Body,
    n > 0 and connection.fReceived + n == connection.fDeclared,
    connection' = { ...connection, phase: Ready, fReceived: connection.fDeclared, behind: behind },
  }

  action readBody(n: int): bool = {
    val received = connection.fReceived + n
    all {
      connection.phase == Body,
      n > 0 and received <= connection.fDeclared,
      connection' = {
        ...connection,
        phase: if (received == connection.fDeclared) Ready else Body,
        fReceived: received,
      },
    }
  }

  action beginEmitWith(requireReady: bool, requireKnownLane: bool): bool = all {
    connection.phase == Ready or (not(requireReady) and connection.phase == Body),
    connection' =
      if (requireKnownLane and not(isKnownLane(connection.lane))) stop(connection, Failed)
      else {
        ...connection, phase: Emitting, emitting: true,
        lfLane: connection.fLane, lfDeclared: connection.fDeclared, lfReceived: connection.fReceived,
        count: connection.count + 1,
      },
  }

  action beginEmit = beginEmitWith(true, true)

  pure def isTruncated(c: Connection): bool =
    c.magicBytes > 0 or c.pLen > 0 or c.phase == Body

  // ByteStringParser.scala:84-102: once input ended, the bytes left behind a delivered frame
  // yield another complete frame, finish the stage, or fail it as truncated.
  action finishEmitWith(settleBody: bool, preserveComplete: bool): bool = {
    val c = connection
    val nextPhase =
      if (c.behind == BodyBehind) Body
      else if (c.behind == CompleteBehind) Ready
      else Length
    val nextPLen = if (c.behind == PrefixBehind) 1 else 0
    val nextP0 = if (c.behind == PrefixBehind) 2 else 0
    val hasFrame = c.behind == BodyBehind or c.behind == CompleteBehind
    val parsed = {
      ...c, phase: nextPhase, pLen: nextPLen, p0: nextP0, p1: 0, p2: 0,
      fLane: if (hasFrame) c.lane else 0,
      fDeclared: if (hasFrame) 2 else 0,
      fReceived: if (c.behind == BodyBehind) 1 else if (c.behind == CompleteBehind) 2 else 0,
      ownsInput: hasFrame, emitting: false, behind: NothingBehind,
    }
    all {
      c.phase == Emitting,
      connection' =
        if (c.inputEnded and nextPhase == Ready and not(preserveComplete)) stop(parsed, Closed)
        else if (c.inputEnded and nextPhase != Ready and (settleBody or nextPhase == Length))
          stop(parsed, if (isTruncated(parsed)) Failed else Closed)
        else parsed,
    }
  }

  action finishEmit = finishEmitWith(true, true)

  action readDuringEmitWith(deferRead: bool): bool = all {
    connection.phase == Emitting,
    connection' =
      if (deferRead) connection
      else { ...connection, phase: Length, pLen: 1, p0: 1, p1: 0, p2: 0 },
  }

  action readDuringEmit = readDuringEmitWith(true)

  action endInputWith(releaseInput: bool): bool = {
    val ended = stop(connection, if (isTruncated(connection)) Failed else Closed)
    all {
      connection.phase == Magic or connection.phase == StreamId or
        connection.phase == Length or connection.phase == Body,
      connection' = if (releaseInput) ended else { ...ended, ownsInput: connection.ownsInput },
    }
  }

  action endInput = endInputWith(true)

  // The input ends while a frame waits for downstream; it is applied when the frame is released.
  action endInputLater = all {
    (connection.phase == Ready or connection.phase == Emitting) and not(connection.inputEnded),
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
    nondet custom = Set(false, true).oneOf()
    all {
      connection.phase == Closed or connection.phase == Failed,
      connection' = open(custom),
    }
  }

  action step = any {
    { nondet mCode = Set(MAGIC_PEKK, MAGIC_AKKA, MAGIC_TEST, MAGIC_WRON).oneOf()
      nondet magicSize = 1.to(4).oneOf()
      val n = if (connection.magicBytes + magicSize <= 4) magicSize else 4 - connection.magicBytes
      readMagicCode(n, mCode) },
    { nondet lane = Set(1, 2, 3, 4).oneOf()
      readStreamId(lane) },
    { nondet k = 0.to(10).oneOf()
      readLengthSample(k) },
    { nondet choice = 0.to(4).oneOf()
      val c = connection
      val part = choice == 4 and c.fReceived + 1 < c.fDeclared
      all {
        c.phase == Body,
        connection' = {
          ...c,
          phase: if (part) Body else Ready,
          fReceived: if (part) c.fReceived + 1 else c.fDeclared,
          behind: if (part) c.behind else if (choice < 4) choice else NothingBehind,
        },
      } },
    beginEmit,
    finishEmit,
    readDuringEmit,
    endInput,
    endInputLater,
    cancelConnection,
    reopen,
  }

  val acceptedConnectionMagic =
    connection.magic != MAGIC_NONE implies magicMatchesCode(connection.customAccepted, connection.magic)

  val recognizedStream =
    connection.count > 0 implies isKnownLane(connection.lfLane)

  val boundedFrame =
    connection.ownsInput implies
      0 <= connection.fDeclared and connection.fDeclared <= frameLimit(connection.lane)

  val completeFramesOnly =
    connection.count > 0 implies
      connection.lfReceived == connection.lfDeclared and connection.lfLane == connection.lane

  val closedInputReleased =
    (connection.phase == Closed or connection.phase == Failed) implies
      not(connection.ownsInput) and connection.pLen == 0 and connection.magicBytes == 0

  val emissionIsExclusive =
    connection.emitting implies connection.phase == Emitting and connection.pLen == 0

  val endedInputSettles =
    connection.inputEnded implies
      (connection.phase == Ready or connection.phase == Emitting or
        connection.phase == Closed or connection.phase == Failed)

  val endDrainsCompleteFrames =
    connection.phase == Closed implies connection.count >= connection.receivedByEof

  val invariant = and {
    acceptedConnectionMagic, recognizedStream, boundedFrame, completeFramesOnly,
    closedInputReleased, emissionIsExclusive, endedInputSettles, endDrainsCompleteFrames,
  }

  action mutantMagicStep = any { step, readMagicWith(4 - connection.magicBytes, "WRON", false, false) }
  action mutantDefaultMagicStep = any { step, readMagicWith(4 - connection.magicBytes, "PEKK", true, true) }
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
      .expect(connection.lfLane == 1 and connection.lfDeclared == 0 and connection.lfReceived == 0)

  run legacyAndCustomMagicTest =
    init.then(readMagic(4, "AKKA")).expect(connection.phase == StreamId and defaultMagic.nth(0) == "PEKK")
      .then(initCustom).then(readMagic(4, "TEST"))
      .expect(connection.phase == StreamId and connection.customAccepted)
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
      .expect(connection.lfLane == 3 and connection.lfDeclared == 5 and connection.lfReceived == 5)
      .then(finishEmit).then(readLength(List(1, 0, 0, 0))).then(readBody(1)).then(beginEmit)
      .expect(connection.count == 2 and connection.lfLane == 3 and connection.lfDeclared == 1 and connection.lfReceived == 1)

  run frameLimitsTest =
    ordinaryConnection.then(readLength(List(255, 255, 255, 255))).expect(connection.phase == Failed)
      .then(ordinaryConnection).then(readLength(List(1, 0, 4, 0))).expect(connection.phase == Failed)
      .then(ordinaryConnection).then(readLength(List(0, 0, 4, 0))).then(readBody(ordinaryMax)).then(beginEmit)
      .expect(connection.lfDeclared == ordinaryMax)
      .then(init).then(readMagic(4, "PEKK")).then(readStreamId(3))
      .then(readLength(List(1, 0, 4, 0))).then(readBody(ordinaryMax + 1)).then(beginEmit)
      .expect(connection.lfDeclared == ordinaryMax + 1)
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
      .then(beginEmit).expect(connection.count == 1 and connection.lfDeclared == 1)
      .then(finishEmit).expect(connection.phase == Ready and connection.count == 1)
      .then(beginEmit).expect(connection.count == 2 and connection.lfDeclared == 2)
      .then(finishEmit).expect(connection.phase == Closed and endDrainsCompleteFrames)

  run bugAcceptUnconfiguredMagicTest =
    init.then(readMagicWith(4, "WRON", false, false)).expect(not(acceptedConnectionMagic))

  run bugAcceptDefaultOverConfiguredMagicTest =
    initCustom.then(readMagicWith(4, "PEKK", true, true)).expect(not(acceptedConnectionMagic))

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
