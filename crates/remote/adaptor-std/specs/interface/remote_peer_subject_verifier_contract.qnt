// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The session check of `rotating-keys-engine`: a node takes a peer only when the certificates of both have a subject
// name in common.
//
// The subject names of a certificate are its common name, if it has one, and its alternative names of the kind DNS.
// Names of other kinds do not count. The trust managers have accepted the certificates of both sides already.
//
// Of several common names in one relative distinguished name, only the one counts that `Rdn.getValue` tells: the one
// whose text in upper case sorts first, and of two that differ only in case the one that comes first in the
// certificate. The public documentation of `Rdn` leaves this order open. It is what a JVM of version 26 or 27 shows.
//
// The protocol is TLSv1.3, so the client judges first. When it refuses the server, the server never gets to its own
// question. Either side may be a node without this check (`NoopSessionVerifier`), which takes every peer. Only then
// does the check of the other side decide, because two nodes with the check always agree.
//
// A node judges a peer by the certificate that it shows to this peer. In Pekko the engines and the verifier of a
// node are made of one certificate. A node of fraktor may show one certificate as a server and another one as a
// client. The one that it does not show in a handshake has no say in it.
//
// Left out: a common name that shares its relative distinguished name with attributes of other types, how texts sort
// beyond the names here, and certificates that cannot be read. The unit tests of the reader have them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:31-53, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:27-79, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/RotatingKeysSSLEngineProvider.scala:108-119, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/RotatingKeysSSLEngineProvider.scala:171-176, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-150
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:29-47, remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/X509ReadersSpec.scala:25-39
// Differences: none.
module remote_peer_subject_verifier_contract {
  // fraktor-added: bound of the connections in one run of the model.
  pure val MAX_CONNECTIONS = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:30-36
  pure val NAMES = Set("one.example.com", "two.example.com", "example.com")

  // fraktor-added: in the order of the certificate, the common name that sorts first comes second.
  pure val ALIAS_SECOND: CommonName = Several({ first: "example.com", second: "alias.example.com" })

  // fraktor-added: two common names that differ only in case.
  pure val SAME_BUT_CASE: CommonName = Several({ first: "EXAMPLE.COM", second: "example.com" })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:30-33
  pure val EXAMPLE_ONE: Certificate = {
    commonName: Named("one.example.com"),
    dnsNames: Set("one.example.com", "example.com"),
    otherNames: Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:34-36
  pure val EXAMPLE_TWO: Certificate = {
    commonName: Named("two.example.com"),
    dnsNames: Set("two.example.com", "example.com"),
    otherNames: Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:42-45
  pure val ISLAND: Certificate = {
    commonName: Named("one.example.com"),
    dnsNames: Set("one.example.com"),
    otherNames: Set(),
  }

  // fraktor-added: a certificate whose name no side of a handshake shows.
  pure val NOBODY: Certificate = { commonName: Named("nobody.example.com"), dnsNames: Set(), otherNames: Set() }

  // fraktor-added: two nodes with the check and the same certificate.
  pure val SAME: Offer = {
    client: EXAMPLE_ONE,
    server: EXAMPLE_ONE,
    clientSpare: Shown,
    serverSpare: Shown,
    clientVerifier: PeerSubjectVerifier,
    serverVerifier: PeerSubjectVerifier,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:32-36
  type CommonName = Named(str) | Several({ first: str, second: str }) | NoCommonName

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:38-50
  type Certificate = { commonName: CommonName, dnsNames: Set[str], otherNames: Set[str] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:35-45
  type Verifier = PeerSubjectVerifier | NoopSessionVerifier

  // fraktor-added: the certificate of a node for the role that it does not play in a handshake. It is the one that the
  // node shows, as always in Pekko, or has the names of the peer, or a name that nobody else has.
  type Spare = Shown | LikeThePeer | LikeNobody

  // fraktor-added: what the two sides bring to a handshake.
  type Offer = {
    client: Certificate,
    server: Certificate,
    clientSpare: Spare,
    serverSpare: Spare,
    clientVerifier: Verifier,
    serverVerifier: Verifier,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:27-30
  type Outcome = Idle | Open | ClientRefused | ServerRefused

  // fraktor-added: how the last handshake ended, and the names that a refusal tells. `offer` is there for the
  // invariants only.
  type State = {
    outcome: Outcome,
    peerNames: Set[str],
    ownNames: Set[str],
    connections: int,
    offer: Offer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the state before the first handshake.
  pure val initial: State = { outcome: Idle, peerNames: Set(), ownNames: Set(), connections: 0, offer: SAME }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:32-36
  // The place of a name of `Several` in the order of the texts in upper case.
  pure def rank(name: str): int = if (name == "alias.example.com") 0 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:31-53
  pure def subjectNames(certificate: Certificate): Set[str] = {
    val commonName = match certificate.commonName {
      | Named(name) => Set(name)
      | Several(names) => Set(if (rank(names.second) < rank(names.first)) names.second else names.first)
      | NoCommonName => Set()
    }
    commonName.union(certificate.dnsNames)
  }

  // fraktor-added: `name` stands in the certificate as a subject name.
  pure def isSubject(certificate: Certificate, name: str): bool =
    certificate.dnsNames.contains(name) or match certificate.commonName {
      | Named(only) => name == only
      | Several(names) => and {
        Set(names.first, names.second).contains(name),
        Set(names.first, names.second).forall(other => rank(name) <= rank(other)),
        name == names.first or rank(name) != rank(names.first),
      }
      | NoCommonName => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:67-69
  pure def shares(own: Set[str], peer: Set[str]): bool = own.exists(name => peer.contains(name))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:59-78
  pure def refuses(verifier: Verifier, own: Set[str], peer: Set[str]): bool =
    verifier == PeerSubjectVerifier and not(shares(own, peer))

  // fraktor-added: the subject names of the certificate that a node keeps for its other role.
  pure def spareNames(spare: Spare, shown: Certificate, peer: Certificate): Set[str] = subjectNames(match spare {
    | Shown => shown
    | LikeThePeer => peer
    | LikeNobody => NOBODY
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-150
  pure def judged(s: State, offer: Offer, clientOwn: Set[str], serverOwn: Set[str]): State = {
    val client = subjectNames(offer.client)
    val server = subjectNames(offer.server)
    val after = { ...s, connections: s.connections + 1, offer: offer }
    if (refuses(offer.clientVerifier, clientOwn, server))
      { ...after, outcome: ClientRefused, peerNames: server, ownNames: clientOwn }
    else if (refuses(offer.serverVerifier, serverOwn, client))
      { ...after, outcome: ServerRefused, peerNames: client, ownNames: serverOwn }
    else { ...after, outcome: Open, peerNames: Set(), ownNames: Set() }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/RotatingKeysSSLEngineProvider.scala:108-119
  pure def connected(s: State, offer: Offer): State =
    judged(s, offer, subjectNames(offer.client), subjectNames(offer.server))

  // fraktor-added: the certificate as a reader sees it that takes the first of several common names.
  pure def firstOnly(certificate: Certificate): Certificate = match certificate.commonName {
    | Several(names) => { ...certificate, commonName: Named(names.first) }
    | _ => certificate
  }

  // fraktor-added: the certificate as a reader sees it that goes through several common names from the last one on.
  pure def backwards(certificate: Certificate): Certificate = match certificate.commonName {
    | Several(names) => { ...certificate, commonName: Several({ first: names.second, second: names.first }) }
    | _ => certificate
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/RotatingKeysSSLEngineProvider.scala:82-83
  action init: bool = state' = initial

  // fraktor-added: a handshake of the model or of a broken copy of it; `change` is what the copy does to its result,
  // and the state keeps the certificates that the two sides really have. The bound comes before the choices: behind
  // them, the simulator tries every offer before it gives up at the end of a walk.
  action handshake(change: (Offer, State) => State): bool = all {
    state.connections < MAX_CONNECTIONS,
    {
      nondet clientName =
        Set(NoCommonName, Named("one.example.com"), Named("example.com"), ALIAS_SECOND, SAME_BUT_CASE).oneOf()
      nondet serverName =
        Set(NoCommonName, Named("two.example.com"), Named("example.com"), ALIAS_SECOND, SAME_BUT_CASE).oneOf()
      nondet clientDns = NAMES.powerset().oneOf()
      nondet serverDns = NAMES.powerset().oneOf()
      nondet clientOther = Set(Set(), Set("example.com")).oneOf()
      nondet serverOther = Set(Set(), Set("example.com")).oneOf()
      nondet clientSpare = Set(Shown, LikeThePeer, LikeNobody).oneOf()
      nondet serverSpare = Set(Shown, LikeThePeer, LikeNobody).oneOf()
      nondet clientVerifier = Set(PeerSubjectVerifier, NoopSessionVerifier).oneOf()
      nondet serverVerifier = Set(PeerSubjectVerifier, NoopSessionVerifier).oneOf()
      val offer = {
        client: { commonName: clientName, dnsNames: clientDns, otherNames: clientOther },
        server: { commonName: serverName, dnsNames: serverDns, otherNames: serverOther },
        clientSpare: clientSpare,
        serverSpare: serverSpare,
        clientVerifier: clientVerifier,
        serverVerifier: serverVerifier,
      }
      state' = { ...change(offer, connected(state, offer)), offer: offer }
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:134-150
  action connect: bool = handshake((offer, after) => after)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:29-39
  action reconnect: bool = all {
    state.connections < MAX_CONNECTIONS,
    state' = connected(state, { ...SAME, server: EXAMPLE_TWO }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { connect, reconnect }

  // fraktor-added: negative control, a reader that sees only the common name.
  action mutantIgnoreAlternativeNames: bool = handshake((offer, after) => connected(state, {
    ...offer,
    client: { ...offer.client, dnsNames: Set() },
    server: { ...offer.server, dnsNames: Set() },
  }))

  // fraktor-added: negative control, a reader that sees only the alternative names.
  action mutantIgnoreCommonName: bool = handshake((offer, after) => connected(state, {
    ...offer,
    client: { ...offer.client, commonName: NoCommonName },
    server: { ...offer.server, commonName: NoCommonName },
  }))

  // fraktor-added: negative control, a reader that takes the first of several common names in the certificate (#3686).
  action mutantTakeFirstCommonName: bool = handshake((offer, after) => connected(state, {
    ...offer,
    client: firstOnly(offer.client),
    server: firstOnly(offer.server),
  }))

  // fraktor-added: negative control, a reader that takes the last of the common names that sort alike.
  action mutantTakeLastOfEqualNames: bool = handshake((offer, after) => connected(state, {
    ...offer,
    client: backwards(offer.client),
    server: backwards(offer.server),
  }))

  // fraktor-added: negative control, a reader that takes alternative names of every kind.
  action mutantCountOtherNames: bool = handshake((offer, after) => connected(state, {
    ...offer,
    client: { ...offer.client, dnsNames: offer.client.dnsNames.union(offer.client.otherNames) },
    server: { ...offer.server, dnsNames: offer.server.dnsNames.union(offer.server.otherNames) },
  }))

  // fraktor-added: negative control, a client whose verifier is never asked.
  action mutantSkipClient: bool = handshake((offer, after) =>
    connected(state, { ...offer, clientVerifier: NoopSessionVerifier }))

  // fraktor-added: negative control, a server whose verifier is never asked.
  action mutantSkipServer: bool = handshake((offer, after) =>
    connected(state, { ...offer, serverVerifier: NoopSessionVerifier }))

  // fraktor-added: negative control, a client that judges by the certificate it would show as a server.
  action mutantSpareOfClient: bool = handshake((offer, after) => judged(
    state,
    offer,
    spareNames(offer.clientSpare, offer.client, offer.server),
    subjectNames(offer.server),
  ))

  // fraktor-added: negative control, a server that judges by the certificate it would show as a client (#3689).
  action mutantSpareOfServer: bool = handshake((offer, after) => judged(
    state,
    offer,
    subjectNames(offer.client),
    spareNames(offer.serverSpare, offer.server, offer.client),
  ))

  // fraktor-added: negative control, a verifier that wants all names of the peer to be local ones.
  action mutantWantAllNames: bool = handshake((offer, after) => {
    val client = subjectNames(offer.client)
    val server = subjectNames(offer.server)
    if (offer.clientVerifier == PeerSubjectVerifier and not(server.subseteq(client)))
      { ...after, outcome: ClientRefused, peerNames: server, ownNames: client }
    else after
  })

  // fraktor-added: the walks of `mutantIgnoreAlternativeNames`.
  action mutantStepIgnoreAlternativeNames: bool = any { reconnect, mutantIgnoreAlternativeNames }

  // fraktor-added: the walks of `mutantIgnoreCommonName`.
  action mutantStepIgnoreCommonName: bool = any { reconnect, mutantIgnoreCommonName }

  // fraktor-added: the walks of `mutantTakeFirstCommonName`.
  action mutantStepTakeFirstCommonName: bool = any { reconnect, mutantTakeFirstCommonName }

  // fraktor-added: the walks of `mutantTakeLastOfEqualNames`.
  action mutantStepTakeLastOfEqualNames: bool = any { reconnect, mutantTakeLastOfEqualNames }

  // fraktor-added: the walks of `mutantCountOtherNames`.
  action mutantStepCountOtherNames: bool = any { reconnect, mutantCountOtherNames }

  // fraktor-added: the walks of `mutantSkipClient`.
  action mutantStepSkipClient: bool = any { reconnect, mutantSkipClient }

  // fraktor-added: the walks of `mutantSkipServer`.
  action mutantStepSkipServer: bool = any { reconnect, mutantSkipServer }

  // fraktor-added: the walks of `mutantSpareOfClient`.
  action mutantStepSpareOfClient: bool = any { reconnect, mutantSpareOfClient }

  // fraktor-added: the walks of `mutantSpareOfServer`.
  action mutantStepSpareOfServer: bool = any { reconnect, mutantSpareOfServer }

  // fraktor-added: the walks of `mutantWantAllNames`.
  action mutantStepWantAllNames: bool = any { reconnect, mutantWantAllNames }

  // fraktor-added: one of the names is a subject name of both sides of the last handshake.
  val haveCommonSubject: bool =
    NAMES.union(Set("alias.example.com", "EXAMPLE.COM"))
      .exists(name => isSubject(state.offer.client, name) and isSubject(state.offer.server, name))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:41-47
  val verifiedSessionsShareAName: bool =
    (state.outcome == Open and Set(state.offer.clientVerifier, state.offer.serverVerifier).contains(PeerSubjectVerifier))
      implies haveCommonSubject

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:29-39
  val refusedSessionsShareNoName: bool =
    state.outcome.in(Set(ClientRefused, ServerRefused)) implies not(haveCommonSubject)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:35-45
  val onlyAVerifierRefuses: bool = and {
    state.outcome == ClientRefused implies state.offer.clientVerifier == PeerSubjectVerifier,
    state.outcome == ServerRefused implies
      (state.offer.clientVerifier == NoopSessionVerifier and state.offer.serverVerifier == PeerSubjectVerifier),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:59-78
  val invariant: bool = and { verifiedSessionsShareAName, refusedSessionsShareNoName, onlyAVerifierRefuses }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:29-39
  run sharedNameTest = init.then(reconnect).expect(state.outcome == Open and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/PeerSubjectVerifierSpec.scala:41-47
  run noSharedNameTest = init
    .then(state' = connected(state, { ...SAME, client: ISLAND, server: EXAMPLE_TWO }))
    .expect(and {
      state.outcome == ClientRefused,
      state.peerNames == Set("two.example.com", "example.com"),
      state.ownNames == Set("one.example.com"),
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/SessionVerifier.scala:56-57
  run serverRefusesTest = init
    .then(state' =
      connected(state, { ...SAME, client: ISLAND, server: EXAMPLE_TWO, clientVerifier: NoopSessionVerifier }))
    .expect(and {
      state.outcome == ServerRefused,
      state.peerNames == Set("one.example.com"),
      state.ownNames == Set("two.example.com", "example.com"),
      invariant,
    })

  // fraktor-added: the server has a certificate with the name of the peer, but does not show it in this handshake.
  run spareNameIsNotSharedTest = init
    .then(state' = connected(state, {
      ...SAME,
      client: ISLAND,
      server: EXAMPLE_TWO,
      serverSpare: LikeThePeer,
      clientVerifier: NoopSessionVerifier,
    }))
    .expect(and {
      state.outcome == ServerRefused,
      state.ownNames == Set("two.example.com", "example.com"),
      invariant,
    })

  // fraktor-added: the certificates for the other roles share no name with the peers, and nobody asks for them.
  run spareNameIsNotMissedTest = init
    .then(state' = connected(state, { ...SAME, clientSpare: LikeNobody, serverSpare: LikeNobody }))
    .expect(state.outcome == Open and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/ssl/X509ReadersSpec.scala:30-39
  run subjectNamesTest = init.expect(and {
    subjectNames(EXAMPLE_TWO) == Set("two.example.com", "example.com"),
    subjectNames({ ...ISLAND, dnsNames: Set() }) == Set("one.example.com"),
    subjectNames({ commonName: NoCommonName, dnsNames: Set(), otherNames: Set("example.com") }) == Set(),
    not(shares(Set(), Set())),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ssl/X509Readers.scala:32-36
  run severalCommonNamesTest = init.expect(and {
    subjectNames({ ...ISLAND, commonName: ALIAS_SECOND, dnsNames: Set() }) == Set("alias.example.com"),
    subjectNames(backwards({ ...ISLAND, commonName: ALIAS_SECOND, dnsNames: Set() })) == Set("alias.example.com"),
    subjectNames({ ...ISLAND, commonName: SAME_BUT_CASE, dnsNames: Set() }) == Set("EXAMPLE.COM"),
    subjectNames(backwards({ ...ISLAND, commonName: SAME_BUT_CASE, dnsNames: Set() })) == Set("example.com"),
  })
}
