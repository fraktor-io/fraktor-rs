// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Which `Quarantined` messages reach the observer of the control stream.
//
// `Quarantined` takes the same way as every other control message except the handshake: it is
// decoded, its origin is checked, and only then the observer sees it.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/artery):
// - ArteryTransport.scala:981-992            -> the order of the stages of the control stream
// - Handshake.scala:282-302,318-335          -> `receiveHandshake`, the known origin in `receiveNotice`
// - InboundQuarantineCheck.scala:43-76       -> the quarantined origin in `receiveNotice`
// - ArteryTransport.scala:591-599            -> the target in `receiveNotice`
// - ArteryTransport.scala:211-221            -> `quarantinePeer`
//
// Deliberate differences from Pekko:
// - Only the current UID of the peer is a known origin. Pekko also knows the UIDs that the peer had
//   before. See docs/pekko-differences/446-earlier-incarnation-notices.yaml.
// - A notice of an unknown origin is ignored. Pekko publishes it as `Dropped`. See
//   docs/pekko-differences/446-dropped-notice.yaml.
// - `mutant`, `outcome`, `origin`, and `forThisSystem` exist only to observe the walk.
//
// Actions and the production code they replay on:
// - `receiveHandshake` -> a `HandshakeReq` frame through `InboundConnection::receive`
// - `receiveNotice`    -> a `Quarantined` frame through `InboundConnection::receive`
// - `quarantinePeer`   -> `ArteryAssociation::quarantine_peer`
//
// Model bounds: two peer UIDs on one address.
module remote_quarantine_notice {
  pure val UIDS = Set(10, 20)
  // Which system a notice names: this one, an earlier incarnation of it, or another address.
  pure val TARGETS = Set("thisSystem", "earlierIncarnation", "otherAddress")

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  // The registered peer UID, or 0.
  var peer: int
  var retired: Set[int]
  // What the last notice led to: "published", "ignored", or "none" after another action.
  var outcome: str
  var origin: int
  var forThisSystem: bool

  action initWith(broken: str): bool = all {
    mutant' = broken,
    peer' = 0,
    retired' = Set(),
    outcome' = "none",
    origin' = 0,
    forThisSystem' = false,
  }

  action init = initWith("none")
  action initBreaksKnownOriginRule = initWith("knownOrigin")
  action initBreaksQuarantineRule = initWith("quarantine")
  action initBreaksTargetRule = initWith("targetSystem")
  action initBreaksPublication = initWith("publication")

  action setPeer(uid: int, quarantined: Set[int]): bool = all {
    mutant' = mutant,
    peer' = uid,
    retired' = quarantined,
    outcome' = "none",
    origin' = 0,
    forThisSystem' = false,
  }

  action receiveHandshake = {
    nondet handshakeUid = UIDS.oneOf()
    setPeer(handshakeUid, retired)
  }

  action quarantinePeer = all { peer != 0, setPeer(peer, retired.union(Set(peer))) }

  def published(uid: int, target: str): bool = and {
    uid == peer or mutant == "knownOrigin",
    not(retired.contains(uid)) or mutant == "quarantine",
    target == "thisSystem" or mutant == "targetSystem",
    mutant != "publication",
  }

  action notice(uid: int, target: str): bool = all {
    mutant' = mutant,
    peer' = peer,
    retired' = retired,
    outcome' = if (published(uid, target)) "published" else "ignored",
    origin' = uid,
    forThisSystem' = target == "thisSystem",
  }

  action receiveNotice = {
    nondet noticeUid = UIDS.oneOf()
    nondet target = TARGETS.oneOf()
    notice(noticeUid, target)
  }

  action step = any { receiveHandshake, quarantinePeer, receiveNotice }

  // A notice is published exactly when the current, not quarantined peer names this system.
  val onlyFromThePeer =
    outcome == "none" or
      (outcome == "published") == (peer != 0 and origin == peer and not(retired.contains(origin)) and forThisSystem)

  val invariant = onlyFromThePeer

  run handshakeTest =
    init.then(notice(10, "thisSystem")).expect(outcome == "ignored")
      .then(setPeer(10, retired)).then(notice(10, "thisSystem")).expect(outcome == "published")

  run knownOriginTest =
    init.then(setPeer(10, retired)).then(notice(20, "thisSystem")).expect(outcome == "ignored")
      .then(setPeer(20, retired)).then(notice(20, "thisSystem")).expect(outcome == "published")
      .then(notice(10, "thisSystem")).expect(outcome == "ignored")

  run quarantineTest =
    init.then(setPeer(10, retired)).then(quarantinePeer)
      .then(notice(10, "thisSystem")).expect(outcome == "ignored")
      .then(setPeer(10, retired)).then(notice(10, "thisSystem")).expect(outcome == "ignored")

  run targetSystemTest =
    init.then(setPeer(10, retired))
      .then(notice(10, "earlierIncarnation")).expect(outcome == "ignored")
      .then(notice(10, "otherAddress")).expect(outcome == "ignored")
}
