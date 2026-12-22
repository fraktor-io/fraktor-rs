// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_association {
  // Pure association state model (`ArteryTransport.scala:107-221,775-800`,
  // `Association.scala:289-330,1184-1204`, `InboundQuarantineCheck.scala:31-55`).
  // `uidState1`/`uidState2` are each association's `RemoteUidState`
  // (`AssociationState.uniqueRemoteAddress` with `isQuarantined`,
  // Association.scala:116-140): `UidUnknown` before a handshake completes,
  // `UidQuarantined` while the current peer UID is quarantined, `UidKnown`
  // otherwise. `lastStatus` is the `UidQuarantineStatus` of the step's
  // association and UID (`isQuarantined`, `quarantinedButHarmless`,
  // Association.scala:142-160). `lastIsQuarantined` and `lastIsHarmless` are
  // that status's `is_quarantined` and `is_harmless` predicates.
  //
  // "Fixed", or the name of a broken classification: "BugQuarantinedPeerKnown",
  // "BugHarmlessIsPlain", "BugHarmlessNotQuarantined" or "BugPlainIsHarmless".
  // A misspelt name breaks nothing, so its negative control fails.
  pure val BUG: str = "Fixed"
  val LOCAL_UID = 100
  val ASSOCS = Set(1, 2)
  val UIDS = Set(10, 20, 100)

  var uidOwner: int -> int
  var firstOwner: int -> int
  var inc1: int
  var inc2: int
  var peer1: int
  var peer2: int
  var quar1: Set[int]
  var quar2: Set[int]
  var harmless1: Set[int]
  var harmless2: Set[int]
  var lastOp: str
  var lastAssoc: int
  var lastUid: int
  var lastReg: str
  var lastTrans: str
  var lastDelivery: str
  var lastSentQuarantined: bool
  var uidState1: str
  var uidState2: str
  var lastStatus: str
  var lastIsQuarantined: bool
  var lastIsHarmless: bool

  pure def peerOf(a: int, p1: int, p2: int): int = if (a == 1) p1 else p2
  pure def incOf(a: int, i1: int, i2: int): int = if (a == 1) i1 else i2

  // `RemoteAssociation::quarantine_status`.
  pure def statusIn(bug: str, quarantined: Set[int], harmless: Set[int], uid: int): str =
    if (not(uid.in(quarantined))) "NotQuarantined"
    else if (uid.in(harmless) and bug != "BugHarmlessIsPlain") "HarmlessQuarantined"
    else "Quarantined"

  // `RemoteAssociation::uid_state`.
  pure def uidStateIn(bug: str, peer: int, quarantined: Set[int], harmless: Set[int]): str =
    if (peer == 0) "UidUnknown"
    else if (statusIn(bug, quarantined, harmless, peer) == "NotQuarantined" or bug == "BugQuarantinedPeerKnown") "UidKnown"
    else "UidQuarantined"

  // `UidQuarantineStatus::is_quarantined`.
  pure def isQuarantinedOf(bug: str, status: str): bool =
    status == "Quarantined" or (status == "HarmlessQuarantined" and bug != "BugHarmlessNotQuarantined")

  // `UidQuarantineStatus::is_harmless`.
  pure def isHarmlessOf(bug: str, status: str): bool =
    status == "HarmlessQuarantined" or (status == "Quarantined" and bug == "BugPlainIsHarmless")

  // The quarantine status of `uid` on association `a`; a missing association
  // quarantines nothing.
  pure def lastStatusIn(bug: str, a: int, uid: int, q1: Set[int], q2: Set[int], h1: Set[int], h2: Set[int]): str =
    if (a == 1) statusIn(bug, q1, h1, uid)
    else if (a == 2) statusIn(bug, q2, h2, uid)
    else "NotQuarantined"

  pure def evalRegisterWith(
    assoc: int, uid: int, owner: int, rejectLocalUid: bool, allowCollisionOverwrite: bool
  ): str =
    if (assoc == 0) "rejected_self"
    else if (rejectLocalUid and uid == LOCAL_UID) "rejected_self"
    else if (owner == 0) "registered"
    else if (owner == assoc) "already_owned"
    else if (allowCollisionOverwrite) "registered"
    else "collision"

  pure def evalDeliveryWith(
    assoc: int, originUid: int, owner: int, peer: int,
    isQuar: bool, isHarmless: bool, allowQuarantinedDelivery: bool
  ): str =
    if (owner == 0) "drop_unknown"
    else if (owner != assoc) "drop_mismatch"
    else if (isQuar and not(allowQuarantinedDelivery))
      (if (isHarmless) "drop_harmless" else "drop_quarantined")
    else if (peer == originUid) "deliver"
    else "drop_unknown"

  action init: bool = all {
    uidOwner' = UIDS.mapBy(_ => 0), firstOwner' = UIDS.mapBy(_ => 0),
    inc1' = 1, inc2' = 1, peer1' = 0, peer2' = 0,
    quar1' = Set(), quar2' = Set(), harmless1' = Set(), harmless2' = Set(),
    lastOp' = "init", lastAssoc' = 0, lastUid' = 0,
    lastReg' = "none", lastTrans' = "none", lastDelivery' = "none", lastSentQuarantined' = false,
    uidState1' = "UidUnknown", uidState2' = "UidUnknown", lastStatus' = "NotQuarantined",
    lastIsQuarantined' = false, lastIsHarmless' = false,
  }

  action completeHandshakeWith(
    assoc: int, uid: int, rejectLocalUid: bool, allowCollisionOverwrite: bool
  ): bool = {
    val reg = evalRegisterWith(assoc, uid, uidOwner.get(uid), rejectLocalUid, allowCollisionOverwrite)
    val permits = reg == "registered" or reg == "already_owned"
    val nextOwner = if (reg == "registered") uidOwner.set(uid, assoc) else uidOwner
    val nextFirst =
      if (reg == "registered" and firstOwner.get(uid) == 0) firstOwner.set(uid, assoc) else firstOwner
    val curPeer = peerOf(assoc, peer1, peer2)
    val curInc = incOf(assoc, inc1, inc2)
    val trans =
      if (not(permits)) "none"
      else if (curPeer == 0) "initial"
      else if (curPeer == uid) "unchanged"
      else "new_incarnation"
    val nextInc = if (trans == "new_incarnation") curInc + 1 else curInc
    val nextPeer = if (permits) uid else curPeer
    val status = lastStatusIn(BUG, assoc, uid, quar1, quar2, harmless1, harmless2)
    all {
      uidOwner' = nextOwner, firstOwner' = nextFirst,
      inc1' = if (assoc == 1) nextInc else inc1, inc2' = if (assoc == 2) nextInc else inc2,
      peer1' = if (assoc == 1) nextPeer else peer1, peer2' = if (assoc == 2) nextPeer else peer2,
      quar1' = quar1, quar2' = quar2, harmless1' = harmless1, harmless2' = harmless2,
      lastOp' = "complete_handshake", lastAssoc' = assoc, lastUid' = uid,
      lastReg' = reg, lastTrans' = trans, lastDelivery' = "none",
      lastSentQuarantined' = reg == "collision",
      uidState1' = uidStateIn(BUG, if (assoc == 1) nextPeer else peer1, quar1, harmless1),
      uidState2' = uidStateIn(BUG, if (assoc == 2) nextPeer else peer2, quar2, harmless2),
      lastStatus' = status,
      lastIsQuarantined' = isQuarantinedOf(BUG, status), lastIsHarmless' = isHarmlessOf(BUG, status),
    }
  }

  action completeHandshake(assoc: int, uid: int): bool =
    completeHandshakeWith(assoc, uid, false, false)

  action quarantineUid(assoc: int, uid: int, harmless: bool): bool = {
    val q1 = if (assoc == 1) quar1.union(Set(uid)) else quar1
    val q2 = if (assoc == 2) quar2.union(Set(uid)) else quar2
    val h1 = if (assoc == 1 and harmless) harmless1.union(Set(uid)) else harmless1
    val h2 = if (assoc == 2 and harmless) harmless2.union(Set(uid)) else harmless2
    val status = lastStatusIn(BUG, assoc, uid, q1, q2, h1, h2)
    all {
      assoc.in(ASSOCS), uid.in(UIDS),
      uidOwner' = uidOwner, firstOwner' = firstOwner,
      inc1' = inc1, inc2' = inc2, peer1' = peer1, peer2' = peer2,
      quar1' = q1, quar2' = q2, harmless1' = h1, harmless2' = h2,
      lastOp' = if (harmless) "quarantine_harmless" else "quarantine",
      lastAssoc' = assoc, lastUid' = uid,
      lastReg' = "none", lastTrans' = "none", lastDelivery' = "none", lastSentQuarantined' = false,
      uidState1' = uidStateIn(BUG, peer1, q1, h1),
      uidState2' = uidStateIn(BUG, peer2, q2, h2),
      lastStatus' = status,
      lastIsQuarantined' = isQuarantinedOf(BUG, status), lastIsHarmless' = isHarmlessOf(BUG, status),
    }
  }

  action inboundMessageWith(assoc: int, originUid: int, allowQuarantinedDelivery: bool): bool = {
    val isQuar = if (assoc == 1) originUid.in(quar1) else originUid.in(quar2)
    val isHarmless = if (assoc == 1) originUid.in(harmless1) else originUid.in(harmless2)
    val decision = evalDeliveryWith(
      assoc, originUid, uidOwner.get(originUid), peerOf(assoc, peer1, peer2),
      isQuar, isHarmless, allowQuarantinedDelivery
    )
    val status = lastStatusIn(BUG, assoc, originUid, quar1, quar2, harmless1, harmless2)
    all {
      assoc.in(ASSOCS), originUid.in(UIDS),
      uidOwner' = uidOwner, firstOwner' = firstOwner,
      inc1' = inc1, inc2' = inc2, peer1' = peer1, peer2' = peer2,
      quar1' = quar1, quar2' = quar2, harmless1' = harmless1, harmless2' = harmless2,
      lastOp' = "inbound_message", lastAssoc' = assoc, lastUid' = originUid,
      lastReg' = "none", lastTrans' = "none", lastDelivery' = decision, lastSentQuarantined' = false,
      uidState1' = uidStateIn(BUG, peer1, quar1, harmless1),
      uidState2' = uidStateIn(BUG, peer2, quar2, harmless2),
      lastStatus' = status,
      lastIsQuarantined' = isQuarantinedOf(BUG, status), lastIsHarmless' = isHarmlessOf(BUG, status),
    }
  }

  action inboundMessage(assoc: int, originUid: int): bool =
    inboundMessageWith(assoc, originUid, false)

  action step: bool = {
    nondet a = Set(0, 1, 2).oneOf()
    nondet ra = ASSOCS.oneOf()
    nondet u = UIDS.oneOf()
    nondet h = Set(false, true).oneOf()
    any {
      all { inc1 < 4, inc2 < 4, completeHandshake(a, u) },
      quarantineUid(ra, u, h),
      inboundMessage(ra, u),
    }
  }

  val incarnationPositive: bool = inc1 >= 1 and inc2 >= 1
  val harmlessSubsetOfQuarantined: bool = harmless1.subseteq(quar1) and harmless2.subseteq(quar2)
  val collisionSendsQuarantined: bool = (lastReg == "collision") == lastSentQuarantined
  val uidOwnershipSticky: bool =
    UIDS.forall(u => firstOwner.get(u) != 0 implies uidOwner.get(u) == firstOwner.get(u))
  val localUidAdmittedOnDistinctAddr: bool =
    (lastOp == "complete_handshake" and lastAssoc != 0 and lastUid == LOCAL_UID) implies
      (lastReg != "rejected_self")
  val quarantinedUidNeverDelivered: bool =
    (lastDelivery == "deliver") implies (
      uidOwner.get(lastUid) == lastAssoc and
      peerOf(lastAssoc, peer1, peer2) == lastUid and
      not(if (lastAssoc == 1) lastUid.in(quar1) else lastUid.in(quar2))
    )
  // An association's UID is unknown exactly until a handshake completes, and
  // a quarantined current peer UID is never known.
  pure def uidStateClassifies(state: str, peer: int, quarantined: Set[int]): bool = all {
    (state == "UidUnknown") == (peer == 0),
    (peer != 0 and peer.in(quarantined)) implies state == "UidQuarantined",
  }
  val uidStateFollowsPeerAndQuarantine: bool =
    uidStateClassifies(uidState1, peer1, quar1) and uidStateClassifies(uidState2, peer2, quar2)
  // The status of the step's UID is harmless exactly when that UID was
  // quarantined as harmless on its association.
  val harmlessStatusIsHarmless: bool =
    (lastAssoc == 1 or lastAssoc == 2) implies
      (lastStatus == "HarmlessQuarantined") == lastUid.in(if (lastAssoc == 1) harmless1 else harmless2)
  // `is_quarantined` holds exactly when the step's UID is quarantined on its
  // association, whether harmlessly or not; a missing association quarantines
  // nothing.
  val quarantinedPredicateFollowsQuarantine: bool =
    lastIsQuarantined == (
      (lastAssoc == 1 and lastUid.in(quar1)) or (lastAssoc == 2 and lastUid.in(quar2))
    )
  // `is_harmless` holds exactly when the step's UID was quarantined as harmless
  // on its association.
  val harmlessPredicateFollowsHarmless: bool =
    lastIsHarmless == (
      (lastAssoc == 1 and lastUid.in(harmless1)) or (lastAssoc == 2 and lastUid.in(harmless2))
    )
  val invariant: bool = and {
    incarnationPositive, harmlessSubsetOfQuarantined, collisionSendsQuarantined,
    uidOwnershipSticky, localUidAdmittedOnDistinctAddr, quarantinedUidNeverDelivered,
    uidStateFollowsPeerAndQuarantine, harmlessStatusIsHarmless,
    quarantinedPredicateFollowsQuarantine, harmlessPredicateFollowsHarmless,
  }

  run localUidFromDistinctAddressAllowedTest =
    init
      .then(completeHandshake(1, LOCAL_UID))
      .expect(lastReg == "registered" and lastTrans == "initial" and inc1 == 1 and peer1 == LOCAL_UID)
      .then(inboundMessage(1, LOCAL_UID)).expect(lastDelivery == "deliver")

  run samePeerReRegistrationIdempotentTest =
    init
      .then(completeHandshake(1, 10)).expect(lastReg == "registered" and lastTrans == "initial" and inc1 == 1)
      .then(completeHandshake(1, 10)).expect(lastReg == "already_owned" and lastTrans == "unchanged" and inc1 == 1)

  run crossAssociationCollisionPreservesOwnerTest =
    init
      .then(completeHandshake(1, 10)).expect(lastReg == "registered" and uidOwner.get(10) == 1)
      .then(completeHandshake(2, 10))
      .expect(lastReg == "collision" and lastSentQuarantined and uidOwner.get(10) == 1 and peer2 == 0)
      .then(inboundMessage(2, 10)).expect(lastDelivery == "drop_mismatch")
      .then(inboundMessage(1, 10)).expect(lastDelivery == "deliver")

  run delayedOldUidHandshakeRspAndQuarantineTest =
    init
      .then(completeHandshake(1, 10)).expect(inc1 == 1 and peer1 == 10)
      .then(completeHandshake(1, 20)).expect(inc1 == 2 and peer1 == 20 and lastTrans == "new_incarnation")
      .then(quarantineUid(1, 10, false))
      .then(completeHandshake(1, 10)).expect(inc1 == 3 and peer1 == 10 and lastTrans == "new_incarnation")
      .then(inboundMessage(1, 10))
      .expect(lastDelivery == "drop_quarantined" and uidState1 == "UidQuarantined" and lastStatus == "Quarantined")
      .expect(lastIsQuarantined and not(lastIsHarmless))
      .then(inboundMessage(1, 20)).expect(lastDelivery == "drop_unknown" and lastStatus == "NotQuarantined")
      .expect(not(lastIsQuarantined) and not(lastIsHarmless))

  run selfAddressRejectedAndHarmlessQuarantineTest =
    init
      .then(completeHandshake(0, 10)).expect(lastReg == "rejected_self" and not(lastSentQuarantined))
      .then(completeHandshake(1, 10))
      .expect(uidState1 == "UidKnown" and uidState2 == "UidUnknown")
      .then(quarantineUid(1, 10, true))
      .expect(invariant and uidState1 == "UidQuarantined" and lastStatus == "HarmlessQuarantined")
      .expect(lastIsQuarantined and lastIsHarmless)
      .then(inboundMessage(1, 10)).expect(lastDelivery == "drop_harmless")

  run bugQuarantinedPeerKnownViolatesInvariantTest =
    init
      .then(completeHandshake(1, 10))
      .then(quarantineUid(1, 10, false))
      .expect(uidStateIn("BugQuarantinedPeerKnown", peer1, quar1, harmless1) == "UidKnown")

  run bugHarmlessIsPlainViolatesInvariantTest =
    init
      .then(completeHandshake(1, 10))
      .then(quarantineUid(1, 10, true))
      .expect(statusIn("BugHarmlessIsPlain", quar1, harmless1, 10) == "Quarantined")

  run bugHarmlessNotQuarantinedViolatesInvariantTest =
    init
      .then(completeHandshake(1, 10))
      .then(quarantineUid(1, 10, true))
      .expect(not(isQuarantinedOf("BugHarmlessNotQuarantined", lastStatus)))

  run bugPlainIsHarmlessViolatesInvariantTest =
    init
      .then(completeHandshake(1, 10))
      .then(quarantineUid(1, 10, false))
      .expect(isHarmlessOf("BugPlainIsHarmless", lastStatus))
}
