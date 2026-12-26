// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// When a receiver offers its peer a table of what the peer uses most (#451).
//
// The manifests of ordinary frames are counted. Each tick of the advertisement timer resends the
// table on offer up to three times, or offers a new table of the counted manifests.
//
// Pekko v2.0.0 sources:
// - InboundCompressions.scala:239-242,295-296,495-504 -> `receiveFrame` (what is counted)
// - Codecs.scala:488-508                              -> `receiveFrame` (where it is counted)
// - InboundCompressions.scala:129-130,140-141,145-146,178-179 -> `receiveUnknownId` (a lookup creates the counter)
// - Codecs.scala:407-418,597-603                      -> `tick` (the timers)
// - InboundCompressions.scala:523-575                 -> `tick` (offer, resend, give up)
// - InboundCompressions.scala:469-489                 -> `receiveAck`
// - Association.scala:510-519,972-986                 -> `stopLane`, `startLane`
// - Association.scala:296-322                         -> `replacePeer` (a handshake with another UID)
// - InboundCompressions.scala:217-220                 -> `replacePeer` (tables and counts go together)
//
// Deliberate differences from Pekko:
// - `laneRunning` stands for `isOrdinaryMessageStreamActive`. Both are true from the creation of the
//   association until the stream stops, and again once it is restarted. The sans-IO kernel does not
//   own the streams, so their owner calls `cancel` and `restart_lane`.
// - The timer belongs to the caller, and one tick serves one association. In Pekko the timer of the
//   `Decoder` stage serves every known origin UID.
// - `used` is Pekko's `alive`. It also covers that Pekko creates the counter on the first hit or
//   lookup.
// - Only the peer whose handshake is complete is counted. In Pekko a lookup before the handshake creates
//   the counter too. See docs/pekko-differences/451-lookup-before-handshake.yaml.
// - `seen` is a set. Pekko counts frequencies; which manifests win belongs to
//   remote_heavy_hitters.qnt and the frequency sketch.
// - Adaptive hit sampling and compression limits belong to
//   remote_compression_sampling_contract.qnt; this spec runs below the 1,000 msg/s threshold.
// - `mutant`, `offered`, `sent`, `fromPeer` and `idleOffer` exist only to observe the walk. Pekko has no such state.
//
// Observed by the replay: every variable except `mutant`, `seen`, `fromPeer`, `used` and `idleOffer`.
// `sent` is the version of the table that the last tick sent, or 0; `offered` is its content.
//
// Action-to-production mapping:
// - `receiveFrame`  -> a user frame through `InboundConnection::receive`, ordinary stream
// - `receiveUnknownId` -> a user frame with an id of no table, dropped by `InboundConnection::receive`
// - `receiveAck`    -> an acknowledgement through `InboundConnection::receive`, control stream
// - `tick`          -> `ArteryAssociation::advertise_used`
// - `stopLane`      -> `ArteryAssociation::cancel`
// - `startLane`     -> `ArteryAssociation::restart_lane`
// - `replacePeer`   -> a `HandshakeReq` with the next UID through `InboundConnection::receive`, control stream
//
// The replay walks the model twice, for the class manifests and for the actor refs. The path of a
// temporary actor stands for the empty manifest there: neither is counted.
//
// Model bounds: three incarnations of the peer, three table versions, and fewer manifests than a table holds.
module remote_compression_advertise {
  pure val MANIFESTS = Set("a", "b", "")
  pure val MAX_RESENDS = 3
  pure val LAST_VERSION = 3
  pure val FIRST_PEER = 10
  pure val LAST_PEER = 12

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  // UID of the current peer.
  var peer: int
  // The counted manifests.
  var seen: Set[str]
  // What the current peer sent.
  var fromPeer: Set[str]
  // Whether a frame was counted since the last offer; a peer that sent none is not counted at all.
  var used: bool
  var laneRunning: bool
  var activeVersion: int
  var advertising: bool
  var resends: int
  var offered: Set[str]
  var sent: int
  // A table was offered although the peer sent nothing since the one before.
  var idleOffer: bool

  action initWith(broken: str): bool = all {
    mutant' = broken,
    peer' = FIRST_PEER,
    seen' = Set(),
    fromPeer' = Set(),
    used' = false,
    laneRunning' = true,
    activeVersion' = 0,
    advertising' = false,
    resends' = 0,
    offered' = Set(),
    sent' = 0,
    idleOffer' = false,
  }

  action init = initWith("none")
  action initOffersToIdlePeer = initWith("offersToIdlePeer")
  action initResendsForever = initWith("resendsForever")
  action initRefreshesTableOnResend = initWith("refreshesTableOnResend")
  action initCountsEmptyManifest = initWith("countsEmptyManifest")
  action initOffersWithoutLane = initWith("offersWithoutLane")
  action initKeepsCountsOfEarlierPeer = initWith("keepsCountsOfEarlierPeer")
  action initIgnoresUnknownId = initWith("ignoresUnknownId")

  action keepOffer = all { resends' = resends, offered' = offered, idleOffer' = idleOffer }

  action receive(manifest: str): bool = all {
    mutant' = mutant,
    peer' = peer,
    fromPeer' = fromPeer.union(Set(manifest)),
    seen' = if (manifest == "" and mutant != "countsEmptyManifest") seen else seen.union(Set(manifest)),
    // The first frame creates the counter, which starts as used.
    used' = (manifest != "" or used or activeVersion == 0 and not(advertising)),
    laneRunning' = laneRunning,
    activeVersion' = activeVersion,
    advertising' = advertising,
    keepOffer,
    sent' = 0,
  }

  action receiveFrame = {
    nondet frameManifest = MANIFESTS.oneOf()
    receive(frameManifest)
  }

  // The message is dropped and nothing is counted, but the peer is in use from now on.
  action receiveUnknownId = all {
    mutant' = mutant,
    peer' = peer,
    fromPeer' = fromPeer,
    seen' = seen,
    used' = (used or (mutant != "ignoresUnknownId" and activeVersion == 0 and not(advertising))),
    laneRunning' = laneRunning,
    activeVersion' = activeVersion,
    advertising' = advertising,
    keepOffer,
    sent' = 0,
  }

  action receiveAck = all {
    advertising,
    mutant' = mutant,
    peer' = peer,
    fromPeer' = fromPeer,
    seen' = seen,
    used' = used,
    laneRunning' = laneRunning,
    activeVersion' = activeVersion + 1,
    advertising' = false,
    resends' = 0,
    offered' = Set(),
    idleOffer' = idleOffer,
    sent' = 0,
  }

  action resend = all {
    advertising,
    seen' = seen,
    used' = used,
    idleOffer' = idleOffer,
    if (resends < MAX_RESENDS or mutant == "resendsForever") all {
      activeVersion' = activeVersion,
      advertising' = true,
      resends' = if (resends < MAX_RESENDS) resends + 1 else resends,
      offered' = if (mutant == "refreshesTableOnResend") seen else offered,
      sent' = activeVersion + 1,
    } else all {
      activeVersion' = activeVersion + 1,
      advertising' = false,
      resends' = 0,
      offered' = Set(),
      sent' = 0,
    },
  }

  action offer = all {
    not(advertising),
    seen' = seen,
    activeVersion' = activeVersion,
    resends' = 0,
    val mayOffer = laneRunning or mutant == "offersWithoutLane"
    val starts = mayOffer and activeVersion < LAST_VERSION and (used or mutant == "offersToIdlePeer")
    all {
      used' = if (starts) false else used,
      advertising' = starts,
      offered' = if (starts) seen else Set(),
      sent' = if (starts) activeVersion + 1 else 0,
      idleOffer' = (idleOffer or (starts and not(used))),
    },
  }

  action tick = all {
    // Beyond the last version the model has no table to offer.
    advertising or activeVersion < LAST_VERSION,
    mutant' = mutant,
    peer' = peer,
    fromPeer' = fromPeer,
    laneRunning' = laneRunning,
    if (advertising) resend else offer,
  }

  action setLane(running: bool): bool = all {
    laneRunning != running,
    mutant' = mutant,
    peer' = peer,
    fromPeer' = fromPeer,
    seen' = seen,
    used' = used,
    laneRunning' = running,
    activeVersion' = activeVersion,
    advertising' = advertising,
    keepOffer,
    sent' = 0,
  }
  action stopLane = setLane(false)
  action startLane = setLane(true)

  action replacePeer = all {
    peer < LAST_PEER,
    mutant' = mutant,
    peer' = peer + 1,
    fromPeer' = Set(),
    val keepsCounts = mutant == "keepsCountsOfEarlierPeer"
    all {
      seen' = if (keepsCounts) seen else Set(),
      used' = (keepsCounts and used),
    },
    laneRunning' = laneRunning,
    activeVersion' = 0,
    advertising' = false,
    resends' = 0,
    offered' = Set(),
    idleOffer' = idleOffer,
    sent' = 0,
  }

  action step = any { receiveFrame, receiveUnknownId, receiveAck, tick, tick, stopLane, startLane, replacePeer }

  val idlePeerGetsNoTable = not(idleOffer)
  val resendsAreBounded = resends <= MAX_RESENDS
  val offerHoldsCountedManifests = offered.subseteq(fromPeer) and not(offered.contains(""))
  val invariant = and { idlePeerGetsNoTable, resendsAreBounded, offerHoldsCountedManifests }

  run silentPeerIsOfferedNothingTest = init.then(tick).expect(sent == 0 and not(advertising))

  run usedManifestsAreOfferedOnceTest = init
    .then(receive("a")).then(receive("b")).then(tick)
    .expect(sent == 1 and offered == Set("a", "b"))
    .then(receiveAck).then(tick).expect(sent == 0 and activeVersion == 1)
    .then(receive("a")).then(tick).expect(sent == 2)

  run firstFrameWithoutManifestStillStartsTest = init
    .then(receive("")).then(tick).expect(sent == 1 and offered == Set())

  run lostTableIsResentThenGivenUpTest = init
    .then(receive("a")).then(tick)
    .then(receive("b"))
    .then(3.reps(_ => tick.expect(sent == 1 and offered == Set("a"))))
    .then(tick).expect(sent == 0 and activeVersion == 1 and not(advertising))
    .then(tick).expect(sent == 2 and offered == Set("a", "b"))

  run stoppedLaneOffersNoNewTableTest = init
    .then(receive("a")).then(stopLane).then(tick).expect(sent == 0)
    .then(startLane).then(tick).expect(sent == 1)
    .then(stopLane).then(tick).expect(sent == 1 and resends == 1)

  run aNewIncarnationStartsWithoutCountsTest = init
    .then(receive("a")).then(tick).then(receive("a")).then(replacePeer)
    .expect(activeVersion == 0 and not(advertising))
    .then(tick).expect(sent == 0)
    .then(receive("b")).then(tick).expect(sent == 1 and offered == Set("b"))

  run unknownIdIsAnsweredWithOneEmptyTableTest = init
    .then(receiveUnknownId).then(tick).expect(sent == 1 and offered == Set())
    .then(receiveAck).then(receiveUnknownId).then(tick).expect(sent == 0)

  run bugIgnoresUnknownIdTest =
    initIgnoresUnknownId.then(receiveUnknownId).then(tick).expect(sent == 0)

  run bugKeepsCountsOfEarlierPeerTest = initKeepsCountsOfEarlierPeer
    .then(receive("a")).then(replacePeer).then(tick).expect(not(offerHoldsCountedManifests))

  run bugOffersToIdlePeerTest =
    initOffersToIdlePeer.then(tick).expect(not(idlePeerGetsNoTable))

  run bugCountsEmptyManifestTest =
    initCountsEmptyManifest.then(receive("")).then(tick).expect(not(offerHoldsCountedManifests))
}
