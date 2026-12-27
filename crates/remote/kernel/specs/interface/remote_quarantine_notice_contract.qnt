// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What becomes of the control messages that are not part of the handshake: `Quarantined` and the
// tables for compression.
//
// They are decoded, their origin is checked, and only then the observer of the control stream sees
// them. A message whose origin is not admitted goes to the caller, with the check that refused it.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - ArteryTransport.scala:961-969,981-992    -> the order of the stages, and the stream of the observer
// - Handshake.scala:282-302,318-335          -> `receiveHandshake`, and "unknown" in `refusal`
// - Association.scala:1184-1205              -> `known`: a new UID of the peer is added to the old ones
// - InboundQuarantineCheck.scala:43-76       -> "quarantined" in `refusal`
// - ArteryTransport.scala:591-599            -> the target in `receiveNotice`
// - ArteryTransport.scala:520-560            -> `receiveTable`: only the current UID (:531-533) is applied
// - ArteryTransport.scala:211-221            -> `quarantinePeer`
//
// Deliberate differences from Pekko:
// - Pekko publishes `Dropped` for a message of an unknown origin itself. Here the caller gets the
//   message with the reason and publishes it. See docs/pekko-differences/453-dropped-event.yaml.
// - Pekko answers a table of a quarantined origin with `Quarantined`. The kernel does not yet. See
//   docs/pekko-differences/446-quarantined-origin-reply.yaml.
// - `mutant`, `outcome`, `origin`, `stream`, and `forThisSystem` exist only to observe the walk.
//
// Actions and the production code they replay on:
// - `receiveHandshake` -> a `HandshakeReq` frame through `InboundConnection::receive`
// - `receiveNotice`    -> a `Quarantined` frame through `InboundConnection::receive`
// - `receiveTable`     -> a table for manifests through `InboundConnection::receive`
// - `quarantinePeer`   -> `ArteryAssociation::quarantine_peer`
//
// The UIDs of an association go only with the association itself, see remote_association.qnt.
//
// Model bounds: two peer UIDs on one address. Every table is newer than the one before it.
module remote_quarantine_notice {
  pure val UIDS = Set(10, 20)
  pure val STREAMS = Set("control", "ordinary", "large")
  // Which system a notice names: this one, an earlier incarnation of it, or another address.
  pure val TARGETS = Set("thisSystem", "earlierIncarnation", "otherAddress")

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  // The registered peer UID, or 0.
  var peer: int
  // Every UID that the peer has or had.
  var known: Set[int]
  var retired: Set[int]
  // What the last message led to: "published" for a notice, "applied" for a table, "ignored",
  // "unknown" or "quarantined" for a refused origin, or "none" after another action.
  var outcome: str
  var origin: int
  var stream: str
  var forThisSystem: bool

  action initWith(broken: str): bool = all {
    mutant' = broken,
    peer' = 0,
    known' = Set(),
    retired' = Set(),
    outcome' = "none",
    origin' = 0,
    stream' = "control",
    forThisSystem' = false,
  }

  action init = initWith("none")
  action initBreaksKnownOriginRule = initWith("knownOrigin")
  action initForgetsEarlierPeer = initWith("forgetsEarlierPeer")
  action initTakesTableOfEarlierPeer = initWith("takesTableOfEarlierPeer")
  action initBreaksQuarantineRule = initWith("quarantine")
  action initBreaksTargetRule = initWith("targetSystem")
  action initBreaksPublication = initWith("publication")
  action initBreaksStreamRule = initWith("stream")
  action initBreaksRefusal = initWith("refusal")
  action initBreaksReason = initWith("reason")

  action setPeer(uid: int, quarantined: Set[int]): bool = all {
    mutant' = mutant,
    peer' = uid,
    known' = known.union(Set(uid)),
    retired' = quarantined,
    outcome' = "none",
    origin' = 0,
    stream' = "control",
    forThisSystem' = false,
  }

  action receiveHandshake = {
    nondet handshakeUid = UIDS.oneOf()
    setPeer(handshakeUid, retired)
  }

  action quarantinePeer = all { peer != 0, setPeer(peer, retired.union(Set(peer))) }

  // Why a message of `uid` is refused, or "" when it is admitted.
  def refusal(uid: int): str =
    if (retired.contains(uid) and mutant != "quarantine") (if (mutant == "reason") "unknown" else "quarantined")
    else if (not(known.contains(uid)) and mutant != "knownOrigin") "unknown"
    else if (uid != peer and mutant == "forgetsEarlierPeer") "unknown"
    else ""

  action message(uid: int, on: str, target: str, observed: str): bool = all {
    mutant' = mutant,
    peer' = peer,
    known' = known,
    retired' = retired,
    outcome' =
      if (refusal(uid) != "") (if (mutant == "refusal") "ignored" else refusal(uid))
      else if (on != "control" and mutant != "stream") "ignored"
      else observed,
    origin' = uid,
    stream' = on,
    forThisSystem' = target == "thisSystem",
  }

  action noticeOn(uid: int, on: str, target: str): bool = message(uid, on, target,
    if ((target == "thisSystem" or mutant == "targetSystem") and mutant != "publication") "published" else "ignored")

  action notice(uid: int, target: str): bool = noticeOn(uid, "control", target)

  action tableOn(uid: int, on: str): bool = message(uid, on, "thisSystem",
    if (uid == peer or mutant == "takesTableOfEarlierPeer") "applied" else "ignored")

  action receiveNotice = {
    nondet noticeUid = UIDS.oneOf()
    nondet noticeStream = STREAMS.oneOf()
    nondet target = TARGETS.oneOf()
    noticeOn(noticeUid, noticeStream, target)
  }

  action receiveTable = {
    nondet tableUid = UIDS.oneOf()
    nondet tableStream = STREAMS.oneOf()
    tableOn(tableUid, tableStream)
  }

  action step = any { receiveHandshake, quarantinePeer, receiveNotice, receiveTable }

  val seen = Set("published", "applied").contains(outcome)

  // The observer sees a message exactly when a UID of the peer that is not quarantined sends it on the
  // control stream and it names this system.
  val onlyFromThePeer = outcome == "none" or (seen implies and {
    known.contains(origin),
    not(retired.contains(origin)),
    stream == "control",
    forThisSystem,
  })
  // A table is for the current UID of the peer, whoever else is known.
  val tableOnlyFromTheCurrentPeer = outcome == "applied" implies origin == peer
  // The current UID is never ignored when it sends on the control stream to this system.
  val thePeerIsHeard = and { origin == peer, stream == "control", forThisSystem, outcome != "none" } implies
    outcome != "ignored"
  // Every message of an origin that is not admitted is handed over, with the right reason.
  val refusesForTheRightReason = outcome == "none" or and {
    (outcome == "quarantined") == retired.contains(origin),
    (outcome == "unknown") == not(known.contains(origin)),
  }
  val quarantinedIsKnown = retired.subseteq(known) and (peer == 0 or known.contains(peer))

  val invariant = and {
    onlyFromThePeer, tableOnlyFromTheCurrentPeer, thePeerIsHeard, refusesForTheRightReason, quarantinedIsKnown,
  }

  run handshakeTest =
    init.then(notice(10, "thisSystem")).expect(outcome == "unknown")
      .then(tableOn(10, "control")).expect(outcome == "unknown")
      .then(setPeer(10, retired)).then(notice(10, "thisSystem")).expect(outcome == "published")
      .then(tableOn(10, "control")).expect(outcome == "applied")

  run knownOriginTest =
    init.then(setPeer(10, retired)).then(notice(20, "thisSystem")).expect(outcome == "unknown")
      .then(setPeer(20, retired)).then(notice(20, "thisSystem")).expect(outcome == "published")
      .then(notice(10, "thisSystem")).expect(outcome == "published" and invariant)

  run earlierPeerTest =
    init.then(setPeer(10, retired)).then(setPeer(20, retired))
      .then(notice(10, "thisSystem")).expect(outcome == "published" and invariant)
      .then(tableOn(10, "control")).expect(outcome == "ignored" and invariant)
      .then(tableOn(20, "control")).expect(outcome == "applied" and invariant)
      .then(quarantinePeer).then(notice(20, "thisSystem")).expect(outcome == "quarantined" and invariant)
      .then(notice(10, "thisSystem")).expect(outcome == "published" and invariant)

  run earlierQuarantinedPeerTest =
    init.then(setPeer(10, retired)).then(quarantinePeer).then(setPeer(20, retired))
      .then(notice(10, "thisSystem")).expect(outcome == "quarantined" and invariant)
      .then(notice(20, "thisSystem")).expect(outcome == "published" and invariant)

  run quarantineTest =
    init.then(setPeer(10, retired)).then(quarantinePeer)
      .then(notice(10, "thisSystem")).expect(outcome == "quarantined")
      .then(tableOn(10, "control")).expect(outcome == "quarantined")
      .then(setPeer(10, retired)).then(notice(10, "thisSystem")).expect(outcome == "quarantined")

  run targetSystemTest =
    init.then(setPeer(10, retired))
      .then(notice(10, "earlierIncarnation")).expect(outcome == "ignored")
      .then(notice(10, "otherAddress")).expect(outcome == "ignored")

  run controlStreamTest =
    init.then(setPeer(10, retired))
      .then(noticeOn(10, "ordinary", "thisSystem")).expect(outcome == "ignored")
      .then(tableOn(10, "large")).expect(outcome == "ignored")
      .then(noticeOn(20, "ordinary", "thisSystem")).expect(outcome == "unknown")

  run bugStreamTest = initBreaksStreamRule.then(setPeer(10, retired))
    .then(noticeOn(10, "large", "thisSystem")).expect(not(onlyFromThePeer))
  run bugForgetsEarlierPeerTest = initForgetsEarlierPeer.then(setPeer(10, retired)).then(setPeer(20, retired))
    .then(notice(10, "thisSystem")).expect(not(refusesForTheRightReason))
  run bugTakesTableOfEarlierPeerTest = initTakesTableOfEarlierPeer
    .then(setPeer(10, retired)).then(setPeer(20, retired))
    .then(tableOn(10, "control")).expect(not(tableOnlyFromTheCurrentPeer))
  run bugRefusalTest = initBreaksRefusal
    .then(notice(10, "thisSystem")).expect(not(refusesForTheRightReason))
  run bugReasonTest = initBreaksReason.then(setPeer(10, retired)).then(quarantinePeer)
    .then(notice(10, "thisSystem")).expect(not(refusesForTheRightReason))
}
