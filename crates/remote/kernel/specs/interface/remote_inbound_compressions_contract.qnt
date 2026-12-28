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
  // fraktor-added: the two peers, in the order in which one timer visits them.
  pure val PEERS = [10, 20]
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:396-397
  pure val MAX_RESENDS = 3
  // fraktor-added: advertisement intervals in time units. Different ones tell the timers apart.
  pure val REFS_INTERVAL = 2
  // fraktor-added: see above.
  pure val MANIFESTS_INTERVAL = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:309-316
  pure val CLOSED: Table =
    { open: false, used: false, entries: Set(), active: 0, advertising: false, offered: Set(), resends: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:166-171
  type Link = Absent | Connected | Quarantined

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:383-405
  type Table = { open: bool, used: bool, entries: Set[int], active: int, advertising: bool, offered: Set[int], resends: int }

  // fraktor-added: `entries` name the peers whose actor or manifest is in the table.
  type Offer = { peer: int, version: int, entries: Set[int] }

  // fraktor-added: what one peer shares with the decoder.
  type Peer = { link: Link, running: bool, refs: Table, manifests: Table }

  // fraktor-added: `refs` and `manifests` are the advertisements that the last step sent.
  type State = { time: int, peers: int -> Peer, refs: List[Offer], manifests: List[Offer], mutant: str }

  // fraktor-added: the decoder and its peers.
  var state: State

  // fraktor-added: no peer is known. `broken` names the rule that a walk breaks.
  pure def fresh(broken: str): State = {
    time: 0, refs: [], manifests: [], mutant: broken,
    peers: Set(10, 20).mapBy(_ => { link: Absent, running: true, refs: CLOSED, manifests: CLOSED })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:129-130
  // A new table starts as used.
  pure def opened(t: Table): Table = if (t.open) t else { ...CLOSED, open: true, used: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:495-504
  pure def hit(t: Table, entry: int): Table = { ...opened(t), used: true, entries: t.entries.union(Set(entry)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:488-503
  pure def counted(p: Peer, entry: int): Peer = { ...p, refs: hit(p.refs, entry), manifests: hit(p.manifests, entry) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:469-489
  pure def confirmed(t: Table): Table =
    if (t.advertising) { ...t, active: t.active + 1, advertising: false, offered: Set(), resends: 0 } else t

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:523-575
  pure def advertised(t: Table, running: bool, broken: str): Table =
    if (t.advertising) {
      if (t.resends < MAX_RESENDS) { ...t, resends: t.resends + 1 }
      else if (broken == "resendsForever") t
      else confirmed(t)
    } else if (t.used and running) { ...t, used: false, advertising: true, offered: t.entries, resends: 0 }
    else t

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:159-173
  // Whether the timer of a kind serves this peer. It closes the tables of the others.
  pure def served(p: Peer, broken: str): bool =
    p.link == Connected or (p.link == Quarantined and broken == "offersToQuarantined")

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
  pure def offers(peers: int -> Peer, table: (Peer) => Table, broken: str): List[Offer] =
    PEERS.foldl([], (sent, uid) => {
      val p = peers.get(uid)
      val t = table(p)
      if (t.advertising and served(p, broken)) sent.append({ peer: uid, version: t.active + 1, entries: t.offered })
      else sent
    })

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

  // fraktor-added: one peer changes and nothing is sent.
  action change(uid: int, changed: Peer): bool =
    state' = { ...state, refs: [], manifests: [], peers: state.peers.set(uid, changed) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:289-328
  action connect(uid: int): bool = all {
    state.peers.get(uid).link == Absent,
    change(uid, { ...state.peers.get(uid), link: Connected }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:554-606
  // The decoder learns of it when its next timer fires.
  action quarantine(uid: int): bool = all {
    state.peers.get(uid).link == Connected,
    change(uid, { ...state.peers.get(uid), link: Quarantined }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1240-1264
  action forget(uid: int): bool = all {
    state.peers.get(uid).link != Absent,
    change(uid, { ...state.peers.get(uid), link: Absent }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:320
  action close(uid: int): bool = change(uid, closed(state.peers.get(uid)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:510-518
  action toggleStream(uid: int): bool =
    change(uid, { ...state.peers.get(uid), running: not(state.peers.get(uid).running) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:488-503
  // Nothing is counted for a peer without an association.
  action receive(uid: int): bool =
    state' = { ...state, refs: [], manifests: [],
      peers: state.peers.keys().mapBy(other => {
        val p = state.peers.get(other)
        if (p.link != Absent and (other == uid or state.mutant == "mixesPeers")) counted(p, uid) else p
      }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:178-179
  // The frame has a manifest id of a table that was never offered, and is dropped.
  action lookUp(uid: int): bool =
    change(uid, { ...state.peers.get(uid), manifests: opened(state.peers.get(uid).manifests) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:153-158
  // The peer confirms the version that it was offered last.
  action acknowledgeRefs(uid: int): bool =
    change(uid, { ...state.peers.get(uid), refs: confirmed(state.peers.get(uid).refs) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:185-190
  action acknowledgeManifests(uid: int): bool =
    change(uid, { ...state.peers.get(uid), manifests: confirmed(state.peers.get(uid).manifests) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Codecs.scala:411-418
  action advance: bool = {
    val now = state.time + 1
    val refsFire = now % REFS_INTERVAL == 0
    val manifestsFire = now % MANIFESTS_INTERVAL == 0
    val afterRefs = if (refsFire) state.peers.keys().mapBy(uid => refsTick(state.peers.get(uid), state.mutant))
      else state.peers
    val afterBoth = if (manifestsFire) afterRefs.keys().mapBy(uid => manifestsTick(afterRefs.get(uid), state.mutant))
      else afterRefs
    state' = { ...state, time: now, peers: afterBoth,
      refs: if (refsFire) offers(afterRefs, p => p.refs, state.mutant) else [],
      manifests: if (manifestsFire) offers(afterBoth, p => p.manifests, state.mutant) else [] }
  }

  // fraktor-added: time passes most often, so that a walk reaches the last resend.
  action step: bool = {
    nondet uid = Set(10, 20).oneOf()
    any {
      connect(uid), connect(uid), quarantine(uid), forget(uid), close(uid), toggleStream(uid),
      receive(uid), receive(uid), lookUp(uid), acknowledgeRefs(uid), acknowledgeManifests(uid),
      advance, advance, advance, advance, advance, advance,
    }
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
  val onlyConnectedPeersAreOffered = state.refs.concat(state.manifests).indices().forall(i =>
    state.peers.get(state.refs.concat(state.manifests)[i].peer).link == Connected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:118-141
  val peersAreIsolated = state.refs.concat(state.manifests).indices().forall(i => {
    val offer = state.refs.concat(state.manifests)[i]
    offer.entries.subseteq(Set(offer.peer))
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/InboundCompressions.scala:550-574
  val resendsAreBounded = state.peers.keys().forall(uid =>
    state.peers.get(uid).refs.resends <= MAX_RESENDS and state.peers.get(uid).manifests.resends <= MAX_RESENDS)

  // fraktor-added: check all rules together.
  val invariant: bool = and { onlyConnectedPeersAreOffered, peersAreIsolated, resendsAreBounded }

  // fraktor-added: an offer is sent four times and then given up. The next one has another version.
  run lostOfferIsGivenUpTest = init.then(connect(10)).then(receive(10)).then(advance).then(advance)
    .expect(state.refs == [{ peer: 10, version: 1, entries: Set(10) }])
    .then(6.reps(_ => advance)).expect(state.refs.length() == 1)
    .then(2.reps(_ => advance)).expect(state.refs == [])
    .then(receive(10)).then(2.reps(_ => advance)).expect(state.refs[0].version == 2)

  // fraktor-added: the end of one peer leaves the other one alone.
  run closingOnePeerKeepsTheOtherTest = init.then(connect(10)).then(connect(20)).then(receive(10)).then(receive(20))
    .then(2.reps(_ => advance)).expect(state.refs.length() == 2)
    .then(quarantine(10)).then(2.reps(_ => advance))
    .expect(state.refs == [{ peer: 20, version: 1, entries: Set(20) }] and state.peers.get(10).manifests == CLOSED)

  // fraktor-added: a peer that comes back starts from empty tables.
  run returningPeerStartsAgainTest = init.then(connect(10)).then(receive(10)).then(2.reps(_ => advance))
    .then(acknowledgeRefs(10)).then(forget(10)).then(2.reps(_ => advance)).then(connect(10)).then(receive(10))
    .then(2.reps(_ => advance)).expect(state.refs == [{ peer: 10, version: 1, entries: Set(10) }])

  // fraktor-added: a lookup before the handshake counts if the peer connects before the timer fires.
  run earlyLookupTest = init.then(lookUp(10)).then(connect(10)).then(3.reps(_ => advance))
    .expect(state.manifests == [{ peer: 10, version: 1, entries: Set() }] and state.refs == [])

  // fraktor-added: a late handshake does not bring an expired lookup back.
  run expiredLookupTest = init.then(lookUp(10)).then(3.reps(_ => advance)).then(connect(10))
    .then(3.reps(_ => advance)).expect(state.manifests == [])

  // fraktor-added: a peer whose ordinary stream stopped gets no new offer, and a pending one is resent.
  run stoppedStreamTest = init.then(connect(10)).then(receive(10)).then(toggleStream(10)).then(2.reps(_ => advance))
    .expect(state.refs == []).then(toggleStream(10)).then(2.reps(_ => advance)).expect(state.refs.length() == 1)
    .then(toggleStream(10)).then(2.reps(_ => advance)).expect(state.refs.length() == 1)

  // fraktor-added: the first timer to fire closes both kinds, so the other one finds nothing to offer.
  run oneTimerClosesBothKindsTest = init.then(connect(10)).then(receive(10)).then(forget(10)).then(2.reps(_ => advance))
    .then(connect(10)).then(advance).expect(state.manifests == [])
  // fraktor-added: each broken rule shows.
  run bugClosesOneKindTest = initClosesOneKind.then(connect(10)).then(receive(10)).then(forget(10))
    .then(2.reps(_ => advance)).then(connect(10)).then(advance).expect(state.manifests.length() == 1)
  // fraktor-added: see above.
  run bugOffersToQuarantinedTest = initOffersToQuarantined.then(connect(10)).then(receive(10)).then(quarantine(10))
    .then(2.reps(_ => advance)).expect(not(onlyConnectedPeersAreOffered))
  // fraktor-added: see above.
  run bugMixesPeersTest = initMixesPeers.then(connect(10)).then(connect(20)).then(receive(10))
    .then(2.reps(_ => advance)).expect(not(peersAreIsolated))
}
