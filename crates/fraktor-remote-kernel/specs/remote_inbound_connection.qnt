// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_inbound_connection {
  // Codecs.scala:420-425,560-564,671-711; TcpFraming.scala:98,116,123-126;
  // EnvelopeBufferPool.scala:528-536; Handshake.scala:283-289; Association.scala:333-340.
  // InboundConnection frames bytes, decodes envelopes and control payloads, replies to
  // HandshakeReq on the control stream regardless of the request lane, drops undecodable
  // envelopes (including signed-short literal lengths >= 0x8000) without closing the
  // connection, and tears down only on framing errors or mid-frame EOF.
  type Connection = {
    closed: bool,
    peerKnown: bool,
    delivered: int,
    dropped: int,
    replies: List[int],
  }
  type ModelTrack = {
    framingFailed: bool,
    cleanEof: bool,
    haltedAfterDrop: bool,
    offeredKnownUsers: int,
    acceptedLongLiteral: bool,
  }

  var conn: Connection
  var model: ModelTrack

  pure val controlStream = 1
  pure val ordinaryStream = 2
  pure val largeStream = 3
  pure val badHeader = 1
  pure val badControl = 2
  // EnvelopeBufferPool.scala:528-536 reads a literal length with the signed getShort.
  pure val longestReadableLiteral = 32767

  action init = all {
    conn' = { closed: false, peerKnown: false, delivered: 0, dropped: 0, replies: List() },
    model' = {
      framingFailed: false,
      cleanEof: false,
      haltedAfterDrop: false,
      offeredKnownUsers: 0,
      acceptedLongLiteral: false,
    },
  }

  action receiveHandshakeWith(lane: int, replyOnControl: bool): bool = {
    val replyStream = if (replyOnControl) controlStream else lane
    all {
      not(conn.closed),
      conn' =
        if (model.haltedAfterDrop) conn
        else { ...conn, peerKnown: true, replies: conn.replies.append(replyStream) },
      model' = model,
    }
  }

  action receiveHandshake(lane: int): bool = receiveHandshakeWith(lane, true)

  action receiveUserWith(literalLen: int, checkSignedLiteral: bool): bool = {
    val readable = not(checkSignedLiteral) or literalLen <= longestReadableLiteral
    val deliverNow = readable and conn.peerKnown and not(model.haltedAfterDrop)
    all {
      not(conn.closed),
      conn' =
        if (not(readable))
          if (model.haltedAfterDrop) conn else { ...conn, dropped: conn.dropped + 1 }
        else
          { ...conn, delivered: if (deliverNow) conn.delivered + 1 else conn.delivered },
      model' =
        if (not(readable)) model
        else {
          ...model,
          offeredKnownUsers: if (conn.peerKnown) model.offeredKnownUsers + 1 else model.offeredKnownUsers,
          acceptedLongLiteral: model.acceptedLongLiteral or literalLen > longestReadableLiteral,
        },
    }
  }

  action receiveUser(literalLen: int): bool = receiveUserWith(literalLen, true)

  action receiveBadEnvelopeWith(kind: int, keepOpen: bool, keepReading: bool): bool = all {
    not(conn.closed),
    kind == badHeader or kind == badControl,
    conn' = {
      ...conn,
      closed: not(keepOpen),
      dropped: if (model.haltedAfterDrop) conn.dropped else conn.dropped + 1,
    },
    model' = { ...model, haltedAfterDrop: model.haltedAfterDrop or not(keepReading) },
  }

  action receiveBadEnvelope(kind: int): bool = receiveBadEnvelopeWith(kind, true, true)

  action receiveBadFraming: bool = all {
    not(conn.closed),
    conn' = { ...conn, closed: true },
    model' = { ...model, framingFailed: true },
  }

  action endOfInput(midFrame: bool): bool = all {
    not(conn.closed),
    conn' = { ...conn, closed: true },
    model' = { ...model, framingFailed: midFrame, cleanEof: not(midFrame) },
  }

  action step = any {
    {
      nondet lane = Set(controlStream, ordinaryStream, largeStream).oneOf()
      receiveHandshake(lane)
    },
    {
      nondet literalLen = Set(3, 32767, 32768, 65535).oneOf()
      receiveUser(literalLen)
    },
    {
      nondet kind = Set(badHeader, badControl).oneOf()
      receiveBadEnvelope(kind)
    },
    receiveBadFraming,
    {
      nondet midFrame = Set(false, true).oneOf()
      endOfInput(midFrame)
    },
  }

  val decodeFailureKeepsOpen = conn.closed == (model.framingFailed or model.cleanEof)
  val continuesAfterDrop = conn.delivered == model.offeredKnownUsers
  val signedLiteralLengthBound = not(model.acceptedLongLiteral)
  val repliesOnControlStream =
    conn.replies.indices().forall(i => conn.replies.nth(i) == controlStream)

  val invariant = and {
    decodeFailureKeepsOpen,
    continuesAfterDrop,
    signedLiteralLengthBound,
    repliesOnControlStream,
  }

  action mutantDisconnectOnDropStep = any {
    step,
    receiveBadEnvelopeWith(badHeader, false, true),
    receiveBadEnvelopeWith(badControl, false, true),
  }
  action mutantStopAfterDropStep = any {
    step,
    receiveBadEnvelopeWith(badHeader, true, false),
    receiveBadEnvelopeWith(badControl, true, false),
  }
  action mutantUnsignedLiteralStep = any { step, receiveUserWith(32768, false) }
  action mutantReplyOnRequestLaneStep = any { step, receiveHandshakeWith(ordinaryStream, false) }

  run decodeFailureDropsAndContinuesTest =
    init.then(receiveHandshake(controlStream))
      .expect(conn.peerKnown and conn.replies == List(1) and not(conn.closed))
      .then(receiveUser(3)).expect(conn.delivered == 1 and conn.dropped == 0)
      .then(receiveBadEnvelope(badHeader)).expect(conn.delivered == 1 and conn.dropped == 1 and not(conn.closed))
      .then(receiveUser(3)).expect(conn.delivered == 2 and conn.dropped == 1 and not(conn.closed))
      .then(receiveBadEnvelope(badControl)).expect(conn.delivered == 2 and conn.dropped == 2 and not(conn.closed))
      .then(receiveUser(3)).expect(conn.delivered == 3 and conn.dropped == 2 and not(conn.closed))
      .then(receiveBadFraming).expect(conn.closed and conn.delivered == 3 and conn.dropped == 2)

  run endOfInputTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(3)).expect(conn.delivered == 1)
      .then(endOfInput(false)).expect(conn.closed and not(model.framingFailed))
      .then(init)
      .then(receiveHandshake(controlStream))
      .then(receiveUser(3)).expect(conn.delivered == 1)
      .then(endOfInput(true)).expect(conn.closed and model.framingFailed)

  run signedLiteralLengthInConnectionTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(32767)).expect(conn.delivered == 1 and conn.dropped == 0)
      .then(receiveUser(32768)).expect(conn.delivered == 1 and conn.dropped == 1 and not(conn.closed))
      .then(receiveUser(3)).expect(conn.delivered == 2 and conn.dropped == 1 and not(conn.closed))

  run handshakeReplyAlwaysUsesControlStreamTest =
    init.then(receiveHandshake(ordinaryStream)).expect(conn.peerKnown and conn.replies == List(1))
      .then(receiveHandshake(largeStream)).expect(conn.replies == List(1, 1))
      .then(receiveHandshake(controlStream)).expect(conn.replies == List(1, 1, 1))
      .then(receiveUser(3)).expect(conn.delivered == 1)

  run bugDisconnectOnDecodeFailureTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(3))
      .then(receiveBadEnvelopeWith(badHeader, false, true))
      .expect(not(decodeFailureKeepsOpen))

  run bugDisconnectOnControlDecodeFailureTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(3))
      .then(receiveBadEnvelopeWith(badControl, false, true))
      .expect(not(decodeFailureKeepsOpen))

  run bugStopReadingAfterDropTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(3))
      .then(receiveBadEnvelopeWith(badHeader, true, false))
      .then(receiveUser(3))
      .expect(not(continuesAfterDrop))

  run bugStopReadingAfterControlDropTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUser(3))
      .then(receiveBadEnvelopeWith(badControl, true, false))
      .then(receiveUser(3))
      .expect(not(continuesAfterDrop))

  run bugAcceptUnsignedLiteralLengthTest =
    init.then(receiveHandshake(controlStream))
      .then(receiveUserWith(32768, false))
      .expect(not(signedLiteralLengthBound))

  run bugReplyOnRequestLaneTest =
    init.then(receiveHandshakeWith(ordinaryStream, false))
      .expect(not(repliesOnControlStream))
}
