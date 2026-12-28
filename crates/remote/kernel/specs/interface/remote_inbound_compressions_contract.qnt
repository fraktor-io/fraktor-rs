// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The decoder of the ordinary stream serves all peers. Its two timers offer each peer the tables of that peer,
// resend an offer that was not acknowledged, and close the tables of a peer that is gone or quarantined.
// The replay reads the advertisements that leave the decoder stage after each step.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:114-220, remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:469-575, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:407-419, remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:597-603
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala:61-146, remote/src/test/scala/org/apache/pekko/remote/artery/compress/CompressionIntegrationSpec.scala:319-387
// Differences: none.
module remote_inbound_compressions_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:396-397
  pure val MAX_RESENDS = 3
  // fraktor-added: advertisement intervals in time units. Different ones tell the timers apart.
  pure val REFS_INTERVAL = 2
  // fraktor-added: see above.
  pure val MANIFESTS_INTERVAL = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:309-316
  pure val CLOSED: Table = {
    open: false, used: false, own: false, foreign: false, active: 0,
    advertising: false, offeredOwn: false, offeredForeign: false, resends: 0
  }

  // fraktor-added: a peer that never connected.
  pure val UNKNOWN: Peer = { known: false, quarantined: false, running: true, refs: CLOSED, manifests: CLOSED }

  // fraktor-added: nothing was sent.
  pure val NO_OFFER: Offer = { sent: false, version: 0, own: false, foreign: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:383-405
  // `own` and `foreign` say whether the names of this peer and of the other one were counted.
  type Table = {
    open: bool, used: bool, own: bool, foreign: bool, active: int,
    advertising: bool, offeredOwn: bool, offeredForeign: bool, resends: int
  }

  // fraktor-added: an advertisement of the last step, with the names that it holds.
  type Offer = { sent: bool, version: int, own: bool, foreign: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:166-171
  // `known` says that the peer has an association. `running` is about its ordinary stream.
  type Peer = { known: bool, quarantined: bool, running: bool, refs: Table, manifests: Table }

  // fraktor-added: two peers with the UIDs 10 and 20, and what the last step sent to each of them.
  type State = {
    time: int, peer10: Peer, peer20: Peer, mutant: str,
    refs10: Offer, refs20: Offer, manifests10: Offer, manifests20: Offer
  }

  // fraktor-added: the decoder and its peers.
  var state: State

  // fraktor-added: no peer is known. `broken` names the rule that a walk breaks.
  pure def fresh(broken: str): State = {
    time: 0, peer10: UNKNOWN, peer20: UNKNOWN, mutant: broken,
    refs10: NO_OFFER, refs20: NO_OFFER, manifests10: NO_OFFER, manifests20: NO_OFFER
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:129-130
  // A new table starts as used.
  pure def opened(t: Table): Table = { ...t, open: true, used: t.used or not(t.open) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:495-504
  pure def hit(t: Table, own: bool): Table =
    { ...t, open: true, used: true, own: t.own or own, foreign: t.foreign or not(own) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:488-503
  // Nothing is counted for a peer without an association.
  pure def counted(p: Peer, own: bool, broken: str): Peer =
    if (p.known and (own or broken == "mixesPeers")) { ...p, refs: hit(p.refs, own), manifests: hit(p.manifests, own) }
    else p

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:469-489
  pure def confirmed(t: Table): Table =
    if (t.advertising) {
      ...t, active: t.active + 1, advertising: false, offeredOwn: false, offeredForeign: false, resends: 0
    } else t

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:523-575
  pure def advertised(t: Table, running: bool, broken: str): Table =
    if (t.advertising) {
      if (t.resends < MAX_RESENDS) { ...t, resends: t.resends + 1 }
      else if (broken == "resendsForever") t
      else confirmed(t)
    } else if (t.used and running) {
      ...t, used: false, advertising: true, offeredOwn: t.own, offeredForeign: t.foreign, resends: 0
    } else t

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-173
  // Whether the timer of a kind serves this peer. It closes the tables of the others.
  pure def served(p: Peer, broken: str): bool =
    p.known and (not(p.quarantined) or broken == "offersToQuarantined")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:217-220
  pure def closed(p: Peer): Peer = { ...p, refs: CLOSED, manifests: CLOSED }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-173
  pure def refsTick(p: Peer, broken: str): Peer =
    if (not(p.refs.open)) p
    else if (served(p, broken)) { ...p, refs: advertised(p.refs, p.running, broken) }
    else if (broken == "keepsTables") p
    else if (broken == "closesOneKind") { ...p, refs: CLOSED }
    else closed(p)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:191-205
  pure def manifestsTick(p: Peer, broken: str): Peer =
    if (not(p.manifests.open)) p
    else if (served(p, broken)) { ...p, manifests: advertised(p.manifests, p.running, broken) }
    else if (broken == "keepsTables") p
    else if (broken == "closesOneKind") { ...p, manifests: CLOSED }
    else closed(p)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-205
  // Every offer that is in progress after a tick was sent by that tick.
  pure def offerOf(p: Peer, t: Table, fired: bool, broken: str): Offer =
    if (fired and t.advertising and served(p, broken))
      { sent: true, version: t.active + 1, own: t.offeredOwn, foreign: t.offeredForeign }
    else NO_OFFER

  // fraktor-added: the peer with this UID.
  pure def peerOf(s: State, uid: int): Peer = if (uid == 10) s.peer10 else s.peer20

  // fraktor-added: one peer changes and nothing is sent.
  pure def changed(s: State, uid: int, peer: Peer): State = {
    ...s, refs10: NO_OFFER, refs20: NO_OFFER, manifests10: NO_OFFER, manifests20: NO_OFFER,
    peer10: if (uid == 10) peer else s.peer10, peer20: if (uid == 10) s.peer20 else peer
  }

  // fraktor-added: every rule holds.
  action init: bool = state' = fresh("none")
  // fraktor-added: resend an offer after the last resend.
  action initResendsForever = state' = fresh("resendsForever")
  // fraktor-added: keep the tables of a peer that is gone or quarantined.
  action initKeepsTables = state' = fresh("keepsTables")
  // fraktor-added: close only the tables of the kind whose timer fired.
  action initClosesOneKind = state' = fresh("closesOneKind")
  // fraktor-added: go on offering tables to a quarantined peer.
  action initOffersToQuarantined = state' = fresh("offersToQuarantined")
  // fraktor-added: count what one peer sends for the other one, too.
  action initMixesPeers = state' = fresh("mixesPeers")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:289-328
  action connect(uid: int): bool = {
    val p = peerOf(state, uid)
    all { not(p.known), state' = changed(state, uid, { ...p, known: true }) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:554-606
  // The decoder learns of it when its next timer fires.
  action quarantine(uid: int): bool = {
    val p = peerOf(state, uid)
    all { p.known, not(p.quarantined), state' = changed(state, uid, { ...p, quarantined: true }) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1240-1264
  action forget(uid: int): bool = {
    val p = peerOf(state, uid)
    all { p.known, state' = changed(state, uid, { ...p, known: false, quarantined: false }) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:320
  action close(uid: int): bool = state' = changed(state, uid, closed(peerOf(state, uid)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:510-518
  action toggleStream(uid: int): bool = {
    val p = peerOf(state, uid)
    state' = changed(state, uid, { ...p, running: not(p.running) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:488-503
  action receive(uid: int): bool = state' = {
    ...state, refs10: NO_OFFER, refs20: NO_OFFER, manifests10: NO_OFFER, manifests20: NO_OFFER,
    peer10: counted(state.peer10, uid == 10, state.mutant), peer20: counted(state.peer20, uid == 20, state.mutant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:178-179
  // The frame has a manifest id of a table that was never offered, and is dropped.
  action lookUp(uid: int): bool = {
    val p = peerOf(state, uid)
    state' = changed(state, uid, { ...p, manifests: opened(p.manifests) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:153-158
  // The peer confirms the version that it was offered last.
  action acknowledgeRefs(uid: int): bool = {
    val p = peerOf(state, uid)
    state' = changed(state, uid, { ...p, refs: confirmed(p.refs) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:185-190
  action acknowledgeManifests(uid: int): bool = {
    val p = peerOf(state, uid)
    state' = changed(state, uid, { ...p, manifests: confirmed(p.manifests) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:411-418
  action advance: bool = {
    val now = state.time + 1
    val refsFire = now % REFS_INTERVAL == 0
    val manifestsFire = now % MANIFESTS_INTERVAL == 0
    val first10 = if (refsFire) refsTick(state.peer10, state.mutant) else state.peer10
    val first20 = if (refsFire) refsTick(state.peer20, state.mutant) else state.peer20
    val both10 = if (manifestsFire) manifestsTick(first10, state.mutant) else first10
    val both20 = if (manifestsFire) manifestsTick(first20, state.mutant) else first20
    state' = {
      time: now, peer10: both10, peer20: both20, mutant: state.mutant,
      refs10: offerOf(first10, first10.refs, refsFire, state.mutant),
      refs20: offerOf(first20, first20.refs, refsFire, state.mutant),
      manifests10: offerOf(both10, both10.manifests, manifestsFire, state.mutant),
      manifests20: offerOf(both20, both20.manifests, manifestsFire, state.mutant)
    }
  }

  // fraktor-added: every second action lets time pass.
  action step: bool = any {
    advance,
    {
      nondet uid = Set(10, 20).oneOf()
      any {
        connect(uid), quarantine(uid), forget(uid), close(uid), toggleStream(uid),
        receive(uid), lookUp(uid), acknowledgeRefs(uid), acknowledgeManifests(uid),
      }
    },
  }

  // fraktor-added: nobody acknowledges, so that a walk gives offers up.
  action silentStep: bool = {
    nondet uid = Set(10, 20).oneOf()
    any { connect(uid), receive(uid), advance, advance, advance, advance }
  }

  // fraktor-added: a peer is lost and comes back between the ticks of the two timers.
  action churnStep: bool = {
    nondet uid = Set(10).oneOf()
    any { connect(uid), quarantine(uid), forget(uid), receive(uid), advance, advance }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:166-171
  val onlyConnectedPeersAreOffered = and {
    (state.refs10.sent or state.manifests10.sent) implies (state.peer10.known and not(state.peer10.quarantined)),
    (state.refs20.sent or state.manifests20.sent) implies (state.peer20.known and not(state.peer20.quarantined)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:118-141
  val peersAreIsolated = not(state.refs10.foreign or state.refs20.foreign or
    state.manifests10.foreign or state.manifests20.foreign)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:550-574
  val resendsAreBounded = and {
    state.peer10.refs.resends <= MAX_RESENDS, state.peer10.manifests.resends <= MAX_RESENDS,
    state.peer20.refs.resends <= MAX_RESENDS, state.peer20.manifests.resends <= MAX_RESENDS,
  }

  // fraktor-added: check all rules together.
  val invariant: bool = and { onlyConnectedPeersAreOffered, peersAreIsolated, resendsAreBounded }

  // fraktor-added: an offer is sent four times and then given up. The next one has another version.
  run lostOfferIsGivenUpTest = init.then(connect(10)).then(receive(10)).then(advance).then(advance)
    .expect(state.refs10 == { sent: true, version: 1, own: true, foreign: false } and state.refs20 == NO_OFFER)
    .then(6.reps(_ => advance)).expect(state.refs10.sent and state.refs10.version == 1)
    .then(2.reps(_ => advance)).expect(state.refs10 == NO_OFFER)
    .then(receive(10)).then(2.reps(_ => advance)).expect(state.refs10.version == 2)

  // fraktor-added: the end of one peer leaves the other one alone.
  run closingOnePeerKeepsTheOtherTest = init.then(connect(10)).then(connect(20)).then(receive(10)).then(receive(20))
    .then(2.reps(_ => advance)).expect(state.refs10.sent and state.refs20.sent)
    .then(quarantine(10)).then(2.reps(_ => advance)).expect(and {
      state.refs10 == NO_OFFER, state.refs20 == { sent: true, version: 1, own: true, foreign: false },
      state.peer10.manifests == CLOSED,
    })

  // fraktor-added: a peer that comes back starts from empty tables.
  run returningPeerStartsAgainTest = init.then(connect(10)).then(receive(10)).then(2.reps(_ => advance))
    .then(acknowledgeRefs(10)).then(forget(10)).then(2.reps(_ => advance)).then(connect(10)).then(receive(10))
    .then(2.reps(_ => advance)).expect(state.refs10 == { sent: true, version: 1, own: true, foreign: false })

  // fraktor-added: a lookup before the handshake counts if the peer connects before the timer fires.
  run earlyLookupTest = init.then(lookUp(10)).then(connect(10)).then(3.reps(_ => advance)).expect(and {
      state.manifests10 == { sent: true, version: 1, own: false, foreign: false }, state.refs10 == NO_OFFER,
    })

  // fraktor-added: a late handshake does not bring an expired lookup back.
  run expiredLookupTest = init.then(lookUp(10)).then(3.reps(_ => advance)).then(connect(10))
    .then(3.reps(_ => advance)).expect(state.manifests10 == NO_OFFER)

  // fraktor-added: a peer whose ordinary stream stopped gets no new offer, and a pending one is resent.
  run stoppedStreamTest = init.then(connect(10)).then(receive(10)).then(toggleStream(10)).then(2.reps(_ => advance))
    .expect(not(state.refs10.sent)).then(toggleStream(10)).then(2.reps(_ => advance)).expect(state.refs10.sent)
    .then(toggleStream(10)).then(2.reps(_ => advance)).expect(state.refs10.sent)

  // fraktor-added: the first timer to fire closes both kinds, so the other one finds nothing to offer.
  run oneTimerClosesBothKindsTest = init.then(connect(10)).then(receive(10)).then(forget(10)).then(2.reps(_ => advance))
    .then(connect(10)).then(advance).expect(not(state.manifests10.sent))
  // fraktor-added: each broken rule shows.
  run bugClosesOneKindTest = initClosesOneKind.then(connect(10)).then(receive(10)).then(forget(10))
    .then(2.reps(_ => advance)).then(connect(10)).then(advance).expect(state.manifests10.sent)
  // fraktor-added: see above.
  run bugKeepsTablesTest = initKeepsTables.then(connect(10)).then(receive(10)).then(forget(10))
    .then(2.reps(_ => advance)).then(connect(10)).then(advance).expect(state.manifests10.sent)
  // fraktor-added: see above.
  run bugResendsForeverTest = initResendsForever.then(connect(10)).then(receive(10)).then(10.reps(_ => advance))
    .expect(state.refs10.sent and state.refs10.version == 1)
  // fraktor-added: see above.
  run bugOffersToQuarantinedTest = initOffersToQuarantined.then(connect(10)).then(receive(10)).then(quarantine(10))
    .then(2.reps(_ => advance)).expect(not(onlyConnectedPeersAreOffered))
  // fraktor-added: see above.
  run bugMixesPeersTest = initMixesPeers.then(connect(10)).then(connect(20)).then(receive(10))
    .then(2.reps(_ => advance)).expect(not(peersAreIsolated))
}
