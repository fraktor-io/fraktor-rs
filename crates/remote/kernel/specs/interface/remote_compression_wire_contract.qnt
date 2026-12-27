// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// A compression table travels to the peer and back in use (#451).
//
// The receiver of user messages builds a table and advertises it on the control stream; the sender
// installs it, acknowledges it, and compresses with it. The two streams are ordered, but not with
// respect to each other, and the sender may restart on the same address while all of them hold data.
//
// Pekko v2.0.0 sources:
// - Association.scala:289-330              -> `handshake`
// - InboundCompressions.scala:523-542      -> `advertise`
// - ArteryTransport.scala:525-589          -> `receiveAd`, `receiveAck`
// - Association.scala:212-227              -> `receiveAd` (the table reaches the encoder)
// - InboundCompressions.scala:469-489      -> `receiveAck`
// - EnvelopeBufferPool.scala:316-376       -> `sendMessage`
// - InboundCompressions.scala:422-467      -> `receiveMessage`
// - Handshake.scala:318-335                -> `receiveMessage` (the earlier sender is still known)
// - Association.scala:313-322, InboundCompressions.scala:217-220, Codecs.scala:471-487
//                                          -> `receiveMessage` (outcome "closedTable")
// `restartSender` is an event of the environment and has no counterpart in the code.
//
// Deliberate differences from Pekko:
// - `receiveAd` installs the table and acknowledges it in one step. Pekko hands the table to the
//   encoder stages by an asynchronous callback and acknowledges when all of them have it. The kernel
//   runs on the caller, so nothing can happen between the two; the order is the same.
// - `receiveAck` changes the table in the same step. Pekko does so in an asynchronous callback of the
//   `Decoder` stage.
// - The new handshake closes the tables of the earlier sender in the same step. Pekko does so in an
//   asynchronous callback of the `Decoder` stage, so an id can still resolve until that callback ran.
// - `mutant` and `outcome` exist only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `handshake`      -> both sides of `ArteryAssociation::complete_handshake`
// - `restartSender`  -> a new sending system on the address of the old one
// - `advertise`      -> `ArteryAssociation::advertise_used`, `ControlConnection`
// - `receiveAd`      -> `InboundConnection::receive` of the sender, control stream
// - `receiveAck`     -> `InboundConnection::receive` of the receiver, control stream
// - `sendMessage`    -> `ArteryAssociation::push_next`, `OutboundConnection`
// - `receiveMessage` -> `InboundConnection::receive` of the receiver, ordinary stream
//
// The replay walks the model twice, for the class manifests and for the actor refs of the envelope.
//
// Model bounds: one restart, three table versions, and two elements in flight per stream. Dropping
// tables belongs to remote_compression_drop.qnt; resends and old tables to remote_compression.qnt.
module remote_compression_wire {
  type Named = { uid: int, version: int }
  type Message = { uid: int, version: int, index: int, manifest: str }

  pure val FIRST_SENDER = 10
  pure val RESTARTED_SENDER = 20
  pure val LAST_VERSION = 3
  pure val IN_FLIGHT = 2
  pure val MANIFESTS = Set("a", "b")

  // Neighbouring versions hold the same manifests in opposite order, so an id read from the wrong
  // table names the wrong manifest.
  pure def indexOf(version: int, manifest: str): int =
    if ((manifest == "a") == (version % 2 == 1)) 0 else 1
  pure def manifestAt(version: int, index: int): str =
    if ((index == 0) == (version % 2 == 1)) "a" else "b"

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var sender: int
  // The sender UID the receiver knows, or 0.
  var peer: int
  // Version of the table the sender compresses with; 0 is the empty table.
  var sendVersion: int
  // Version of the table the receiver has in use, and whether it offers the next one.
  var activeVersion: int
  var advertising: bool
  // `uid` of an advertisement is the sender the table was built for.
  var ads: List[Named]
  var acks: List[Named]
  var messages: List[Message]
  var outcome: str

  action initWith(broken: str): bool = all {
    mutant' = broken,
    sender' = FIRST_SENDER,
    peer' = 0,
    sendVersion' = 0,
    activeVersion' = 0,
    advertising' = false,
    ads' = [],
    acks' = [],
    messages' = [],
    outcome' = "none",
  }

  action init = initWith("none")
  action initInstallsForeignTable = initWith("installsForeignTable")
  action initWithholdsAck = initWith("withholdsAck")
  action initTakesAckOfEarlierSender = initWith("takesAckOfEarlierSender")
  action initRefusesTableBeforeAck = initWith("refusesTableBeforeAck")
  action initRefusesEarlierSender = initWith("refusesEarlierSender")
  action initResolvesClosedTable = initWith("resolvesClosedTable")
  action initSendsLiteralWithTable = initWith("sendsLiteralWithTable")

  action keepSystems = all { mutant' = mutant, sender' = sender, peer' = peer }
  action setInbound(version: int, offering: bool): bool =
    all { activeVersion' = version, advertising' = offering }
  action keepInbound = setInbound(activeVersion, advertising)
  action keepStreams = all { ads' = ads, acks' = acks, messages' = messages }

  action handshake = all {
    peer != sender,
    mutant' = mutant,
    sender' = sender,
    peer' = sender,
    sendVersion' = sendVersion,
    setInbound(0, false),
    keepStreams,
    outcome' = "none",
  }

  action restartSender = all {
    sender == FIRST_SENDER,
    peer == sender,
    mutant' = mutant,
    sender' = RESTARTED_SENDER,
    peer' = peer,
    sendVersion' = 0,
    keepInbound,
    keepStreams,
    outcome' = "none",
  }

  action advertise = all {
    peer != 0,
    not(advertising),
    activeVersion < LAST_VERSION,
    length(ads) < IN_FLIGHT,
    keepSystems,
    sendVersion' = sendVersion,
    setInbound(activeVersion, true),
    ads' = ads.append({ uid: peer, version: activeVersion + 1 }),
    acks' = acks,
    messages' = messages,
    outcome' = "none",
  }

  // A sender that restarted knows no peer before its handshake, and later tells by the UID that the
  // table was built for its predecessor.
  action receiveAd = all {
    length(ads) > 0,
    length(acks) < IN_FLIGHT,
    keepSystems,
    keepInbound,
    ads' = ads.tail(),
    messages' = messages,
    outcome' = "none",
    {
      val ad = ads.head()
      if (peer == sender and (ad.uid == sender or mutant == "installsForeignTable")) all {
        sendVersion' = ad.version,
        acks' = if (mutant == "withholdsAck") acks else acks.append({ uid: sender, version: ad.version }),
      } else all { sendVersion' = sendVersion, acks' = acks }
    },
  }

  action receiveAck = all {
    length(acks) > 0,
    keepSystems,
    sendVersion' = sendVersion,
    ads' = ads,
    acks' = acks.tail(),
    messages' = messages,
    outcome' = "none",
    {
      val ack = acks.head()
      val current = ack.uid == peer or mutant == "takesAckOfEarlierSender"
      if (current and advertising and ack.version == activeVersion + 1) setInbound(ack.version, false)
      else keepInbound
    },
  }

  action send(manifest: str): bool = all {
    peer == sender,
    length(messages) < IN_FLIGHT,
    keepSystems,
    sendVersion' = sendVersion,
    keepInbound,
    ads' = ads,
    acks' = acks,
    messages' = messages.append({
      uid: sender,
      version: sendVersion,
      index: if (sendVersion == 0 or mutant == "sendsLiteralWithTable") -1 else indexOf(sendVersion, manifest),
      manifest: manifest,
    }),
    outcome' = "none",
  }

  action sendMessage = {
    nondet manifest = MANIFESTS.oneOf()
    send(manifest)
  }

  action receiveMessage = all {
    length(messages) > 0,
    keepSystems,
    sendVersion' = sendVersion,
    ads' = ads,
    acks' = acks,
    messages' = messages.tail(),
    {
      val message = messages.head()
      val early = advertising and message.version == activeVersion + 1 and mutant != "refusesTableBeforeAck"
      // Only a sender that shook hands sends, so another UID than the current one is an earlier one.
      if (message.uid != peer) all {
        keepInbound,
        outcome' =
          if (mutant == "refusesEarlierSender" and message.index == -1) "refused"
          else if (message.index == -1) delivered(message, message.manifest)
          else if (mutant == "resolvesClosedTable") delivered(message, manifestAt(message.version, message.index))
          else "closedTable",
      }
      else if (message.index == -1) all { keepInbound, outcome' = delivered(message, message.manifest) }
      else if (early or message.version <= activeVersion) all {
        if (early) setInbound(message.version, false) else keepInbound,
        outcome' = delivered(message, manifestAt(message.version, message.index)),
      } else all { keepInbound, outcome' = "unknownManifest" }
    },
  }

  pure def delivered(message: Message, resolved: str): str =
    if (resolved == message.manifest) resolved else "wrongManifest"

  action step = any {
    handshake,
    restartSender,
    advertise,
    receiveAd,
    receiveAck,
    sendMessage,
    receiveMessage,
  }

  // No interleaving of the streams delivers a message under another manifest or loses one.
  val everyManifestResolves = outcome != "wrongManifest" and outcome != "unknownManifest"
  // Both senders completed a handshake and none was quarantined, so no message is refused for its origin.
  val everySenderIsKnown = outcome != "refused"
  // The sender never compresses with a table the receiver cannot read.
  val sentTableIsKnown = (peer == sender) implies
    sendVersion <= (if (advertising) activeVersion + 1 else activeVersion)
  // The receiver moves to a table only once its current peer has it.
  val tableInUseIsInstalled = (peer == sender) implies activeVersion <= sendVersion
  val invariant = and { everyManifestResolves, everySenderIsKnown, sentTableIsKnown, tableInUseIsInstalled }

  action withTable(broken: str): bool =
    initWith(broken).then(handshake).then(advertise).then(receiveAd)

  run tableIsUsedAfterItsAckTest = withTable("none")
    .expect(sendVersion == 1 and activeVersion == 0 and length(acks) == 1)
    .then(receiveAck).expect(activeVersion == 1 and not(advertising))
    .then(send("b")).expect(messages.head().index == 1)
    .then(receiveMessage).expect(outcome == "b")

  run messageOvertakesTheAckTest = withTable("none")
    .then(send("a")).then(receiveMessage)
    .expect(outcome == "a" and activeVersion == 1 and not(advertising))
    .then(receiveAck).expect(activeVersion == 1)

  run messageOfTheEarlierTableArrivesLateTest = withTable("none")
    .then(receiveAck).then(send("a")).then(advertise).then(receiveAd).then(receiveAck)
    .expect(activeVersion == 2)
    .then(receiveMessage).expect(outcome == "a")

  run restartedSenderIgnoresTheOldTableTest = withTable("none")
    .then(receiveAck).then(advertise).then(restartSender).then(handshake).then(receiveAd)
    .expect(sendVersion == 0 and length(acks) == 0 and activeVersion == 0)
    .then(send("b")).then(receiveMessage).expect(outcome == "b")

  run idOfTheEarlierSenderIsUnknownTest = withTable("none")
    .then(send("a")).then(restartSender).then(handshake).then(advertise)
    .then(receiveMessage).expect(outcome == "closedTable" and activeVersion == 0)
    .then(receiveAck).expect(activeVersion == 0 and advertising)

  run literalOfTheEarlierSenderIsDeliveredTest = initWith("none")
    .then(handshake).then(send("a")).then(restartSender).then(handshake)
    .then(receiveMessage).expect(outcome == "a" and invariant)

  run bugRefusesEarlierSenderTest = initRefusesEarlierSender
    .then(handshake).then(send("a")).then(restartSender).then(handshake)
    .then(receiveMessage).expect(not(everySenderIsKnown))

  run bugResolvesClosedTableTest = withTable("resolvesClosedTable")
    .then(send("a")).then(restartSender).then(handshake)
    .then(receiveMessage).expect(outcome == "a")

  run bugInstallsForeignTableTest = initWith("installsForeignTable")
    .then(handshake).then(advertise).then(restartSender).then(handshake).then(receiveAd)
    .expect(not(sentTableIsKnown))

  run bugTakesAckOfEarlierSenderTest = withTable("takesAckOfEarlierSender")
    .then(restartSender).then(handshake).then(advertise).then(receiveAck)
    .expect(not(tableInUseIsInstalled))

  run bugRefusesTableBeforeAckTest = withTable("refusesTableBeforeAck")
    .then(send("a")).then(receiveMessage).expect(not(everyManifestResolves))
}
