// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// When an association drops the compression tables it shares with its peer.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - Association.scala:289-330         -> `handshake`
// - Association.scala:554-606         -> `quarantinePeer`, `quarantineStoppedLane`
// - Codecs.scala:89                   -> `restartLane`
// - InboundCompressions.scala:422-467 -> `receiveFrame`
// - InboundCompressions.scala:469-489 -> `receiveAck`
// - Codecs.scala:283-290              -> `receiveAck`
// - Codecs.scala:430-487              -> `receiveFrame` (an id without a table drops the message)
//
// Deliberate differences from Pekko:
// - The new handshake closes the tables of the replaced UID in the same step. Pekko does so in an
//   asynchronous callback of the `Decoder` (Association.scala:313-322, InboundCompressions.scala:217-220).
//   A message of the replaced UID is still admitted afterwards, but none of its ids resolves.
// - `receiveTable` and `finishInstall` are the two halves of the callback that hands a table to the
//   encoder stages. The kernel has no stage, and the owner of the lane runs the second half.
// - A quarantine starts the lane again. The streams of Pekko run on until they were idle for a while.
//   See docs/pekko-differences/453-quarantine-lane-reset.yaml.
// - `mutant`, `offered`, `promotedBy` and `outcome` exist only to observe the walk. Pekko has no such
//   state.
//
// Observed by the replay: every variable except `offered`, `retired`, `promotedBy` and `mutant`.
// `outcome` is what the last received frame led to.
//
// Action-to-production mapping:
// - `receiveHandshake` -> a `HandshakeReq` frame through `InboundConnection::receive`
// - `receiveFrame`     -> a user frame with a compressed manifest through `InboundConnection::receive`
// - `quarantinePeer`   -> `ArteryAssociation::quarantine_peer`
// - `restartLane`      -> `ArteryAssociation::cancel` and `ArteryAssociation::restart_lane`
// - `quarantineStoppedLane` -> `ArteryAssociation::quarantine_peer` between those two calls
// - `advertise`        -> `InboundCompression::advertise`
// - `receiveAck`       -> `PeerCompression::on_advertisement_ack`
// - `receiveTable`     -> `PeerCompression::on_advertisement`
// - `finishInstall`    -> `OutboundCompression::finish_install`
//
// Model bounds: two peer UIDs on one address and at most three table versions. Version wrap-around,
// resends, and the retention of old tables belong to remote_compression.qnt.
module remote_compression_drop {
  pure val UIDS = Set(10, 20)
  pure val LAST_VERSION = 3

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  // The registered peer UID, or 0.
  var peer: int
  var retired: Set[int]
  var quarantined: bool
  // The UID whose table is in use, or 0 for the empty table of version 0.
  var inboundOwner: int
  var inboundVersion: int
  var advertising: bool
  // The UID whose acknowledgement or frame put the inbound table in use, or 0.
  var promotedBy: int
  var outboundOwner: int
  var outboundVersion: int
  var installing: bool
  var offered: int
  var outcome: str

  action initWith(broken: str): bool = all {
    mutant' = broken,
    peer' = 0,
    retired' = Set(),
    quarantined' = false,
    inboundOwner' = 0,
    inboundVersion' = 0,
    advertising' = false,
    promotedBy' = 0,
    outboundOwner' = 0,
    outboundVersion' = 0,
    installing' = false,
    offered' = 0,
    outcome' = "none",
  }

  action init = initWith("none")
  action initKeepsInboundOnNewPeer = initWith("keepsInboundOnNewPeer")
  action initKeepsOutboundOnNewPeer = initWith("keepsOutboundOnNewPeer")
  action initKeepsInstallOnNewPeer = initWith("keepsInstallOnNewPeer")
  action initKeepsTablesOnQuarantine = initWith("keepsTablesOnQuarantine")
  action initKeepsOutboundOnLaneRestart = initWith("keepsOutboundOnLaneRestart")
  action initIgnoresQuarantineOfStoppedLane = initWith("ignoresQuarantineOfStoppedLane")
  action initTakesAckOfEarlierPeer = initWith("takesAckOfEarlierPeer")

  action keepPeer = all { mutant' = mutant, peer' = peer, retired' = retired, quarantined' = quarantined }

  action setInbound(owner: int, version: int, offering: bool, by: int): bool = all {
    inboundOwner' = owner,
    inboundVersion' = version,
    advertising' = offering,
    promotedBy' = by,
  }

  action keepInbound = setInbound(inboundOwner, inboundVersion, advertising, promotedBy)
  action promoteInbound(by: int): bool = setInbound(peer, inboundVersion + 1, false, by)

  action setOutbound(owner: int, version: int): bool = all {
    outboundOwner' = owner,
    outboundVersion' = version,
  }

  action keepOutbound = setOutbound(outboundOwner, outboundVersion)
  action setInstall(running: bool, version: int): bool = all { installing' = running, offered' = version }
  action keepInstall = setInstall(installing, offered)

  action handshake(uid: int): bool = all {
    mutant' = mutant,
    peer' = uid,
    retired' = retired,
    quarantined' = retired.contains(uid),
    if (uid == peer or mutant == "keepsInboundOnNewPeer") keepInbound else setInbound(0, 0, false, 0),
    if (uid == peer or mutant == "keepsOutboundOnNewPeer") keepOutbound else setOutbound(0, 0),
    if (uid == peer or mutant == "keepsInstallOnNewPeer") keepInstall else setInstall(false, 0),
    outcome' = "none",
  }

  action receiveHandshake = {
    nondet handshakeUid = UIDS.oneOf()
    handshake(handshakeUid)
  }

  action quarantinePeer = all {
    peer != 0,
    mutant' = mutant,
    peer' = peer,
    retired' = retired.union(Set(peer)),
    quarantined' = true,
    if (mutant == "keepsTablesOnQuarantine") all { keepInbound, keepOutbound, keepInstall }
    else all { setInbound(0, 0, false, 0), setOutbound(0, 0), setInstall(false, 0) },
    outcome' = "none",
  }

  action restartLane = all {
    keepPeer,
    keepInbound,
    if (mutant == "keepsOutboundOnLaneRestart") all { keepOutbound, keepInstall }
    else all { setOutbound(0, 0), setInstall(false, 0) },
    outcome' = "none",
  }

  // The state of the lane does not matter for a quarantine.
  action quarantineStoppedLane = all {
    peer != 0,
    if (mutant == "ignoresQuarantineOfStoppedLane") restartLane else quarantinePeer,
  }

  action advertise = all {
    peer != 0,
    not(quarantined),
    not(advertising),
    inboundVersion < LAST_VERSION,
    keepPeer,
    setInbound(inboundOwner, inboundVersion, true, promotedBy),
    keepOutbound,
    keepInstall,
    outcome' = "none",
  }

  // The acknowledgement names the version after the one in use: every incarnation counts from 1, so
  // a late one of an earlier incarnation names the version the current peer was offered.
  action ack(uid: int): bool = all {
    peer != 0,
    keepPeer,
    if (advertising and (uid == peer or mutant == "takesAckOfEarlierPeer")) promoteInbound(uid) else keepInbound,
    keepOutbound,
    keepInstall,
    outcome' = "none",
  }

  action receiveAck = {
    nondet ackUid = UIDS.oneOf()
    ack(ackUid)
  }

  action offerTable(uid: int): bool = all {
    peer != 0,
    not(quarantined),
    outboundVersion < LAST_VERSION,
    keepPeer,
    keepInbound,
    keepOutbound,
    if (uid == peer and not(installing)) setInstall(true, outboundVersion + 1) else keepInstall,
    outcome' = "none",
  }

  action receiveTable = {
    nondet tableUid = UIDS.oneOf()
    offerTable(tableUid)
  }

  // Also runs after the install was dropped: its callback is then late and changes nothing.
  action finishInstall = all {
    peer != 0,
    keepPeer,
    keepInbound,
    if (installing) setOutbound(peer, offered) else keepOutbound,
    setInstall(false, 0),
    outcome' = "none",
  }

  action frame(uid: int, version: int): bool = {
    val admitted = uid == peer and not(retired.contains(uid))
    val early = admitted and advertising and version == inboundVersion + 1
    val known = admitted and version <= inboundVersion
    all {
      keepPeer,
      if (early) promoteInbound(uid) else keepInbound,
      keepOutbound,
      keepInstall,
      outcome' = if (early or known) "delivered" else "unknownManifest",
    }
  }

  action receiveFrame = {
    nondet frameUid = UIDS.oneOf()
    nondet frameVersion = Set(1, 2, 3).oneOf()
    frame(frameUid, frameVersion)
  }

  action step = any {
    receiveHandshake,
    quarantinePeer,
    quarantineStoppedLane,
    restartLane,
    advertise,
    receiveAck,
    receiveTable,
    finishInstall,
    receiveFrame,
  }

  val tablesBelongToPeer = Set(0, peer).contains(inboundOwner) and Set(0, peer).contains(outboundOwner)
  val peerPutsItsTableInUse = Set(0, peer).contains(promotedBy)
  val noTablesWithoutLivePeer = (peer == 0 or quarantined) implies and {
    inboundVersion == 0,
    outboundVersion == 0,
    not(advertising),
    not(installing),
  }
  val onlyEmptyTablesHaveNoOwner = and {
    (inboundOwner == 0) iff (inboundVersion == 0),
    (outboundOwner == 0) iff (outboundVersion == 0),
  }
  val invariant = and {
    tablesBelongToPeer, peerPutsItsTableInUse, noTablesWithoutLivePeer, onlyEmptyTablesHaveNoOwner,
  }

  // Both tables are in use and the next ones are in flight.
  action withTables(broken: str): bool = initWith(broken)
    .then(handshake(10))
    .then(advertise).then(ack(10)).then(advertise)
    .then(offerTable(10)).then(finishInstall).then(offerTable(10))

  run restartedPeerStartsFromEmptyTablesTest = withTables("none")
    .expect(inboundVersion == 1 and outboundVersion == 1 and advertising and installing)
    .then(handshake(20))
    .expect(inboundVersion == 0 and outboundVersion == 0 and not(advertising) and not(installing))
    .then(finishInstall).expect(outboundVersion == 0)
    .then(frame(20, 1)).expect(outcome == "unknownManifest")
    .then(advertise).then(ack(10)).expect(inboundVersion == 0 and advertising)
    .then(offerTable(10)).expect(not(installing))
    .then(frame(20, 1)).expect(outcome == "delivered" and inboundVersion == 1)
    .then(frame(10, 1)).expect(outcome == "unknownManifest")

  run repeatedHandshakeKeepsTablesTest = withTables("none")
    .then(handshake(10))
    .expect(inboundVersion == 1 and outboundVersion == 1 and advertising and installing)

  run quarantineDropsTablesTest = withTables("none")
    .then(quarantinePeer).then(finishInstall).then(ack(10)).then(handshake(10))
    .expect(quarantined and inboundVersion == 0 and outboundVersion == 0)
    .then(frame(10, 1)).expect(outcome == "unknownManifest")

  run quarantineOfStoppedLaneTest = withTables("none")
    .then(quarantineStoppedLane).expect(quarantined and inboundVersion == 0 and outboundVersion == 0)
    .then(handshake(10)).expect(quarantined)

  run laneRestartKeepsInboundTablesTest = withTables("none")
    .then(restartLane)
    .expect(inboundVersion == 1 and advertising and outboundVersion == 0 and not(installing))

  run bugKeepsInboundOnNewPeerTest =
    withTables("keepsInboundOnNewPeer").then(handshake(20)).expect(not(tablesBelongToPeer))

  run bugKeepsOutboundOnNewPeerTest =
    withTables("keepsOutboundOnNewPeer").then(handshake(20)).expect(not(tablesBelongToPeer))

  run bugKeepsTablesOnQuarantineTest =
    withTables("keepsTablesOnQuarantine").then(quarantinePeer).expect(not(noTablesWithoutLivePeer))

  run bugIgnoresQuarantineOfStoppedLaneTest =
    withTables("ignoresQuarantineOfStoppedLane").then(quarantineStoppedLane).expect(not(quarantined))

  run bugTakesAckOfEarlierPeerTest =
    withTables("takesAckOfEarlierPeer").then(handshake(20)).then(advertise).then(ack(10))
      .expect(not(peerPutsItsTableInUse))
}
