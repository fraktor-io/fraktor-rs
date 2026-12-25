// spec-kind: interface
// Apache Pekko v2.0.0:
//   - Association.scala:140-520 (unified Association queues, quarantine piercing, lane selection)
//   - ArteryTransport.scala:784-800 (completeHandshake UID collision emits Quarantined control notice)
//   - TcpFraming.scala:41-131 (single TcpFramingDecoder frame boundary)
//   - FlushOnShutdown.scala:43-101 (flush-on-shutdown lifecycle)

module remote_unified_association {
  type UnifiedState = {
    inc1: int,
    inc2: int,
    peer1: int,
    peer2: int,
    quarantined1: bool,
    quarantinedNotices: int,
    controlQueued: int,
    largeQueued: int,
    ordinaryQueued: int,
    droppedQuarantined: int,
    flushState: str,
    framedDelivered: int
  }

  var s: UnifiedState
  var lastAction: str

  action init = all {
    s' = {
      inc1: 1,
      inc2: 1,
      peer1: 0,
      peer2: 0,
      quarantined1: false,
      quarantinedNotices: 0,
      controlQueued: 0,
      largeQueued: 0,
      ordinaryQueued: 0,
      droppedQuarantined: 0,
      flushState: "idle",
      framedDelivered: 0
    },
    lastAction' = "Init",
  }

  action handshakePeer1(uid: int): bool = all {
    uid > 0,
    uid != s.peer2,
    val nextInc = if (s.peer1 != 0 and s.peer1 != uid) s.inc1 + 1 else s.inc1
    val nextQuarantined = if (s.peer1 != uid) false else s.quarantined1
    s' = { ...s, peer1: uid, inc1: nextInc, quarantined1: nextQuarantined },
    lastAction' = if (uid == 20) "HandshakePeer1_20" else "HandshakePeer1_10",
  }

  action handshakePeer2Collision: bool = all {
    s.peer1 > 0,
    s.peer2 == 0,
    s' = { ...s, quarantinedNotices: s.quarantinedNotices + 1 },
    lastAction' = "HandshakePeer2Collision",
  }

  action quarantinePeer1: bool = all {
    s.peer1 > 0,
    not(s.quarantined1),
    s' = { ...s, quarantined1: true },
    lastAction' = "QuarantinePeer1",
  }

  action sendUserOrdinary: bool = all {
    s.peer1 > 0,
    if (s.quarantined1) {
      s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 }
    } else {
      s' = { ...s, ordinaryQueued: s.ordinaryQueued + 1 }
    },
    lastAction' = "SendUserOrdinary",
  }

  action sendUserLarge: bool = all {
    s.peer1 > 0,
    if (s.quarantined1) {
      s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 }
    } else {
      s' = { ...s, largeQueued: s.largeQueued + 1 }
    },
    lastAction' = "SendUserLarge",
  }

  action sendControlPierce: bool = all {
    s.peer1 > 0,
    s' = { ...s, controlQueued: s.controlQueued + 1 },
    lastAction' = "SendControlPierce",
  }

  action sendActorSelectionPierce: bool = all {
    s.peer1 > 0,
    s' = { ...s, ordinaryQueued: s.ordinaryQueued + 1 },
    lastAction' = "SendActorSelectionPierce",
  }

  action frameRoundTrip: bool = all {
    s.peer1 > 0,
    s' = { ...s, framedDelivered: s.framedDelivered + 1 },
    lastAction' = "FrameRoundTrip",
  }

  action initiateFlush: bool = all {
    s.peer1 > 0,
    s.flushState == "idle",
    s' = { ...s, flushState: "flushing" },
    lastAction' = "InitiateFlush",
  }

  action completeFlushAck: bool = all {
    s.flushState == "flushing",
    s' = { ...s, flushState: "completed" },
    lastAction' = "CompleteFlushAck",
  }

  action step = any {
    handshakePeer1(10),
    handshakePeer1(20),
    handshakePeer2Collision,
    quarantinePeer1,
    sendUserOrdinary,
    sendUserLarge,
    sendControlPierce,
    sendActorSelectionPierce,
    frameRoundTrip,
    initiateFlush,
    completeFlushAck,
  }

  val uidOwnershipExclusive = s.peer1 == 0 or s.peer2 == 0 or s.peer1 != s.peer2
  val incarnationsPositive = s.inc1 >= 1 and s.inc2 >= 1
  val nonNegativeCounters =
    s.quarantinedNotices >= 0
      and s.controlQueued >= 0
      and s.largeQueued >= 0
      and s.ordinaryQueued >= 0
      and s.droppedQuarantined >= 0
      and s.framedDelivered >= 0
  val validFlushState = s.flushState == "idle" or s.flushState == "flushing" or s.flushState == "completed"

  val invariant =
    uidOwnershipExclusive
      and incarnationsPositive
      and nonNegativeCounters
      and validFlushState

  run uidCollisionQuarantineAndMultiStreamTest =
    init
      .then(handshakePeer1(10))
      .then(handshakePeer2Collision)
      .then(sendUserOrdinary)
      .then(sendUserLarge)
      .then(quarantinePeer1)
      .then(sendUserOrdinary)
      .then(sendControlPierce)
      .then(sendActorSelectionPierce)
      .then(frameRoundTrip)
      .then(initiateFlush)
      .then(completeFlushAck)

  run newIncarnationClearsQuarantineGateTest =
    init
      .then(handshakePeer1(10))
      .then(quarantinePeer1)
      .then(sendUserOrdinary)
      .then(handshakePeer1(20))
      .then(sendUserOrdinary)
      .then(sendUserLarge)
}
