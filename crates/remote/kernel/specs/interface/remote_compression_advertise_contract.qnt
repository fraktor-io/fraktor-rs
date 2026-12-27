// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One origin at a time, replayed separately for actor references and class manifests.
// A temporary actor path plays the role of an empty manifest. The model stays below
// the sampling threshold and table capacity, so it can observe entries as a set.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:129-205, remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:523-575
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala:61-146, remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala:319-387
// Differences: none.
module remote_compression_advertise_contract {
  // fraktor-added: two lasting entries and one that is never counted.
  pure val MANIFESTS = Set("a", "b", "")
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:396-397
  pure val MAX_RESENDS = 3
  // fraktor-added: bound on table versions in a walk.
  pure val LAST_VERSION = 3
  // fraktor-added: first of three peer incarnations.
  pure val FIRST_PEER = 10
  // fraktor-added: last peer in a walk.
  pure val LAST_PEER = 12

  // fraktor-added: remember the order of the lookup, handshake and first tick for the invariant.
  type Lookup = NoLookup | Pending | Expired | Due | Overflow

  // fraktor-added: inputs and obligations behind the observable table.
  type History = { seen: Set[str], fromPeer: Set[str], used: bool, idleOffer: bool, lookup: Lookup }

  // fraktor-added: the replay compares the peer, lane and table after every action.
  type State = {
    peer: int, connected: bool, laneRunning: bool, activeVersion: int, advertising: bool,
    resends: int, offered: Set[str], sent: int, history: History, mutant: str
  }

  // fraktor-added: one receiver and one table kind.
  var state: State

  // fraktor-added: each walk selects one rule to break or follows all rules.
  pure def fresh(broken: str, connected: bool): State = {
    peer: FIRST_PEER, connected: connected, laneRunning: true, activeVersion: 0, advertising: false,
    resends: 0, offered: Set(), sent: 0, mutant: broken,
    history: { seen: Set(), fromPeer: Set(), used: false, idleOffer: false, lookup: NoLookup }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:469-489
  pure def confirmed(s: State): State =
    { ...s, activeVersion: s.activeVersion + 1, advertising: false, resends: 0, offered: Set(), sent: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:550-574
  pure def resend(s: State): State =
    if (s.resends < MAX_RESENDS or s.mutant == "resendsForever") {
      ...s, resends: if (s.resends < MAX_RESENDS) s.resends + 1 else s.resends,
      offered: if (s.mutant == "refreshesTableOnResend") s.history.seen else s.offered,
      sent: s.activeVersion + 1
    } else confirmed(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:523-548
  pure def offer(s: State): State = {
    val h = s.history
    val mayOffer = s.laneRunning or s.mutant == "offersWithoutLane"
    val starts = mayOffer and (h.used or s.mutant == "offersToIdlePeer")
    { ...s, advertising: starts, offered: if (starts) h.seen else Set(),
      sent: if (starts) s.activeVersion + 1 else 0,
      history: { ...h, used: h.used and not(starts), lookup: NoLookup,
        idleOffer: h.idleOffer or (starts and not(h.used)) } }
  }

  // fraktor-added: start before the first handshake.
  action init: bool = state' = fresh("none", false)
  // fraktor-added: scenarios with a completed handshake.
  action initConnected = state' = fresh("none", true)
  // fraktor-added: start an offer without a hit or lookup.
  action initOffersToIdlePeer = state' = fresh("offersToIdlePeer", true)
  // fraktor-added: ignore the retransmission limit.
  action initResendsForever = state' = fresh("resendsForever", true)
  // fraktor-added: include new entries in a retransmission.
  action initRefreshesTableOnResend = state' = fresh("refreshesTableOnResend", true)
  // fraktor-added: include an empty manifest in the dictionary.
  action initCountsEmptyManifest = state' = fresh("countsEmptyManifest", true)
  // fraktor-added: start an offer while the ordinary stream is stopped.
  action initOffersWithoutLane = state' = fresh("offersWithoutLane", true)
  // fraktor-added: transfer counts to a new incarnation.
  action initKeepsCountsOfEarlierPeer = state' = fresh("keepsCountsOfEarlierPeer", true)
  // fraktor-added: discard the first lookup of an unknown identifier.
  action initIgnoresUnknownId = state' = fresh("ignoresUnknownId", true)
  // fraktor-added: discard a lookup even if the origin connects in time.
  action initIgnoresEarlyLookup = state' = fresh("ignoresEarlyLookup", false)
  // fraktor-added: allow a late handshake to revive an expired counter.
  action initRetainsEarlyLookup = state' = fresh("retainsEarlyLookup", false)
  // fraktor-added: keep a 33rd distinct origin for the same kind.
  action initExceedsCapacity = state' = fresh("exceedsCapacity", false)

  // fraktor-added: 32 other origins looked up this kind before the peer's first lookup.
  action receiveAtCapacity = all {
    not(state.connected),
    state' = { ...state, history: { ...state.history, lookup: Overflow,
      used: state.mutant == "exceedsCapacity" } },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:145-146
  action receiveBeforeHandshake = all {
    not(state.connected),
    state' = { ...state, history: { ...state.history, lookup: Pending,
      used: state.mutant != "ignoresEarlyLookup" } },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:296-321
  action completeHandshake = all {
    not(state.connected),
    state' = { ...state, connected: true, history: { ...state.history,
      lookup: if (state.history.lookup == Pending) Due else state.history.lookup } },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:495-504
  action receive(manifest: str): bool = {
    val h = state.history
    val count = manifest != "" or state.mutant == "countsEmptyManifest"
    all {
      state.connected,
      state' = { ...state, sent: 0, history: { ...h, lookup: NoLookup,
        fromPeer: h.fromPeer.union(Set(manifest)),
        seen: if (count) h.seen.union(Set(manifest)) else h.seen,
        used: manifest != "" or h.used or (state.activeVersion == 0 and not(state.advertising)) } },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala:61-100
  action receiveFrame = {
    nondet frameManifest = MANIFESTS.oneOf()
    receive(frameManifest)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:178-179
  action receiveUnknownId = all {
    state.connected,
    state' = { ...state, sent: 0, history: { ...state.history, lookup: NoLookup,
      used: state.history.used or (state.mutant != "ignoresUnknownId" and
        state.activeVersion == 0 and not(state.advertising)) } },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:469-489
  action receiveAck = all { state.advertising, state' = confirmed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-205
  action tick = all {
    state.advertising or state.activeVersion < LAST_VERSION,
    state' = if (not(state.connected)) {
      ...state, sent: 0, history: { ...state.history,
        lookup: if (state.history.lookup == Pending) Expired else state.history.lookup,
        used: state.history.used and state.mutant == "retainsEarlyLookup" }
    } else if (state.advertising) resend(state) else offer(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:510-518
  action setLane(running: bool): bool = all {
    state.connected, state.laneRunning != running,
    state' = { ...state, laneRunning: running, sent: 0 },
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:510-518
  action stopLane = setLane(false)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:510-518
  action startLane = setLane(true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:296-321
  action replacePeer = {
    val keepsCounts = state.mutant == "keepsCountsOfEarlierPeer"
    val replacement = fresh(state.mutant, true)
    all {
      state.connected, state.peer < LAST_PEER,
      state' = { ...replacement, peer: state.peer + 1, laneRunning: state.laneRunning,
        history: { ...replacement.history, idleOffer: state.history.idleOffer,
          used: keepsCounts and state.history.used, seen: if (keepsCounts) state.history.seen else Set() } },
    }
  }

  // fraktor-added: exercise both timer orders before other traffic can hide a missing offer.
  action step: bool = {
    val lookup = state.history.lookup
    if (not(state.connected)) {
      if (lookup == NoLookup) any { receiveBeforeHandshake, completeHandshake, receiveAtCapacity }
      else if (lookup == Pending) any { completeHandshake, tick }
      else any { completeHandshake }
    } else if (lookup != NoLookup) any { tick }
    else any { receiveFrame, receiveUnknownId, receiveAck, tick, tick, stopLane, startLane, replacePeer }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:529-536
  val idlePeerGetsNoTable = not(state.history.idleOffer)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:550-574
  val resendsAreBounded = state.resends <= MAX_RESENDS
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:295-296
  val offerHoldsCountedManifests = state.offered.subseteq(state.history.fromPeer) and not(state.offered.contains(""))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-205
  val lookupLifetime = and {
    not(state.connected) implies (state.sent == 0 and not(state.advertising)),
    state.history.lookup == Due implies state.history.used,
    (state.history.lookup == Expired or state.history.lookup == Overflow) implies not(state.history.used),
  }
  // fraktor-added: check all advertisement rules together.
  val invariant: bool = and { idlePeerGetsNoTable, resendsAreBounded, offerHoldsCountedManifests, lookupLifetime }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:129-172
  run lookupThenHandshakeTest = init.then(receiveBeforeHandshake).then(completeHandshake).then(tick)
    .expect(state.sent == 1 and state.offered == Set()).then(receiveAck).then(tick).expect(state.sent == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:178-205
  run lookupThenExpiryTest = init.then(receiveBeforeHandshake).then(tick)
    .expect(state.sent == 0).then(completeHandshake).then(tick).expect(state.sent == 0)

  // fraktor-added: filling the bounded set leaves the next origin without a counter.
  run fullOriginSetTest = init.then(receiveAtCapacity).then(completeHandshake).then(tick)
    .expect(state.sent == 0 and not(state.advertising))

  // fraktor-added: keeping an extra origin causes an unexpected empty offer.
  run bugExceedsCapacityTest = initExceedsCapacity.then(receiveAtCapacity).expect(not(lookupLifetime))
    .then(completeHandshake).then(tick).expect(state.sent == 1)

  // fraktor-added: missing offer after an on-time handshake.
  run bugIgnoresEarlyLookupTest = initIgnoresEarlyLookup.then(receiveBeforeHandshake).then(completeHandshake)
    .expect(not(lookupLifetime)).then(tick).expect(state.sent == 0)

  // fraktor-added: spurious offer after a late handshake.
  run bugRetainsEarlyLookupTest = initRetainsEarlyLookup.then(receiveBeforeHandshake).then(tick)
    .expect(not(lookupLifetime)).then(completeHandshake).then(tick).expect(state.sent == 1)

  // fraktor-added: silent peer is offered nothing.
  run silentPeerIsOfferedNothingTest = initConnected.then(tick).expect(state.sent == 0 and not(state.advertising))

  // fraktor-added: used manifests are offered once.
  run usedManifestsAreOfferedOnceTest = initConnected
    .then(receive("a")).then(receive("b")).then(tick)
    .expect(state.sent == 1 and state.offered == Set("a", "b"))
    .then(receiveAck).then(tick).expect(state.sent == 0 and state.activeVersion == 1)
    .then(receive("a")).then(tick).expect(state.sent == 2)

  // fraktor-added: first frame without manifest still starts.
  run firstFrameWithoutManifestStillStartsTest = initConnected
    .then(receive("")).then(tick).expect(state.sent == 1 and state.offered == Set())

  // fraktor-added: lost table is resent then given up.
  run lostTableIsResentThenGivenUpTest = initConnected
    .then(receive("a")).then(tick)
    .then(receive("b"))
    .then(3.reps(_ => tick.expect(state.sent == 1 and state.offered == Set("a"))))
    .then(tick).expect(state.sent == 0 and state.activeVersion == 1 and not(state.advertising))
    .then(tick).expect(state.sent == 2 and state.offered == Set("a", "b"))

  // fraktor-added: stopped lane offers no new table.
  run stoppedLaneOffersNoNewTableTest = initConnected
    .then(receive("a")).then(stopLane).then(tick).expect(state.sent == 0)
    .then(startLane).then(tick).expect(state.sent == 1)
    .then(stopLane).then(tick).expect(state.sent == 1 and state.resends == 1)

  // fraktor-added: a new incarnation starts without counts.
  run aNewIncarnationStartsWithoutCountsTest = initConnected
    .then(receive("a")).then(tick).then(receive("a")).then(replacePeer)
    .expect(state.activeVersion == 0 and not(state.advertising))
    .then(tick).expect(state.sent == 0)
    .then(receive("b")).then(tick).expect(state.sent == 1 and state.offered == Set("b"))

  // fraktor-added: unknown id is answered with one empty table.
  run unknownIdIsAnsweredWithOneEmptyTableTest = initConnected
    .then(receiveUnknownId).then(tick).expect(state.sent == 1 and state.offered == Set())
    .then(receiveAck).then(receiveUnknownId).then(tick).expect(state.sent == 0)

  // fraktor-added: bug ignores unknown id.
  run bugIgnoresUnknownIdTest =
    initIgnoresUnknownId.then(receiveUnknownId).then(tick).expect(state.sent == 0)

  // fraktor-added: bug keeps counts of earlier peer.
  run bugKeepsCountsOfEarlierPeerTest = initKeepsCountsOfEarlierPeer
    .then(receive("a")).then(replacePeer).then(tick).expect(not(offerHoldsCountedManifests))

  // fraktor-added: bug offers to idle peer.
  run bugOffersToIdlePeerTest =
    initOffersToIdlePeer.then(tick).expect(not(idlePeerGetsNoTable))

  // fraktor-added: bug counts empty manifest.
  run bugCountsEmptyManifestTest =
    initCountsEmptyManifest.then(receive("")).then(tick).expect(not(offerHoldsCountedManifests))
}
