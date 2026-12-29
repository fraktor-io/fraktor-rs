// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One TLS session of the `tls-tcp` transport: who refuses it, when the engine provider is asked, and
// which frames get through.
//
// The client always wants a certificate of an authority that it trusts. Two settings, which each connection has
// anew, decide on the rest. With `hostname-verification = on` the client also checks the name in that certificate,
// and by default it does not. With `require-mutual-authentication = on`, the default, the server wants a trusted
// certificate of the client, and else it asks for none.
//
// The protocol is TLSv1.3. In it the client has finished its handshake before the server looks at its
// certificate, so a client whose certificate is refused was asked about the session all the same.
//
// Beside that session, the same listener has a connection whose peer stops in the middle of its first
// message. Its handshake waits until the peer leaves (`interrupt`) or the server gives up (`cancel`). Either
// way the socket is closed, and neither the listener nor an open session notices.
//
// An open session fails when a record of the peer cannot be decrypted. The receiver of the frames gets that
// failure, and the alert for the peer comes after it. So a receiver that stops waiting while the alert is held up
// (`failDuringAlert`) finds the failure when it reads again (`readAgain`).
//
// Left out: the bytes of the handshake itself.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:153-171, remote/src/main/resources/reference.conf:1246-1259, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-150, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:252-273, stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:340-371, stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:525-538
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:118-270, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:534-613, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:810-831
// Differences: which random number generators and cipher suites a setting may name, and the common name does not count.
//
// CAUTION (2026-12-29, #457): Pekko looks a named `random-number-generator` such as `SHA1PRNG` up among the security
// providers of the JVM (`SecureRandomFactory.scala:49-51`). `rustls` has no such registry, so every name but the
// empty one and `SecureRandom` is a typed error, and there is no engine and no session.
//
// CAUTION (2026-12-29, #457): Pekko enables every cipher suite that the JVM has (`ConfigSSLEngineProvider.scala:164`).
// `rustls` does not have all of them, for example none of `TLS_DHE_RSA_*`. A name that it does not have is a typed
// error as well.
//
// CAUTION (2026-12-29, #457): With `hostname-verification = on`, Pekko leaves the check to the JVM
// (`ConfigSSLEngineProvider.scala:157-161`), which may fall back to the common name of a certificate. `rustls` looks
// only at the subject alternative names, so a certificate with the right name in its common name alone is a
// `WrongName`.
//
// All are recorded in `docs/pekko-differences/457-rustls-tls-settings.yaml`.
module remote_tls_session_contract {
  // fraktor-added: bound of the connections in one run of the model.
  pure val MAX_CONNECTIONS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:1246-1259
  pure val DEFAULT_OFFER: Offer = {
    server: TrustedServer,
    client: TrustedClient,
    clientVerdict: Accepts,
    serverVerdict: Accepts,
    hostnameVerification: false,
    mutualAuthentication: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:172-213
  type ServerCertificate = TrustedServer | UntrustedServer | WrongName

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:167-168
  type ClientCertificate = TrustedClient | UntrustedClient | NoCertificate

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/SSLEngineProvider.scala:30-42
  type Verdict = Accepts | Refuses

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:525-538
  type Outcome =
    | Idle
    | Open
    | ClientRefusedCertificate
    | ClientRefusedSession
    | ServerRefusedCertificate
    | ServerRefusedSession
    | Ended
    | FailedUnread
    | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:340-357
  type PendingHandshake = NoHandshake | Waiting | Interrupted | Cancelled

  // fraktor-added: what the two sides bring to a handshake.
  type Offer = {
    server: ServerCertificate,
    client: ClientCertificate,
    clientVerdict: Verdict,
    serverVerdict: Verdict,
    hostnameVerification: bool,
    mutualAuthentication: bool,
  }

  // fraktor-added: what the transport, the engine provider and the receiver of the frames can see.
  type State = {
    outcome: Outcome,
    clientAsked: bool,
    serverAsked: bool,
    delivered: int,
    connections: int,
    pending: PendingHandshake,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:88-112
  pure val initial: State = {
    outcome: Idle,
    clientAsked: false,
    serverAsked: false,
    delivered: 0,
    connections: 0,
    pending: NoHandshake,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:157-161
  pure def clientTakes(offer: Offer): bool = match offer.server {
    | TrustedServer => true
    | UntrustedServer => false
    | WrongName => not(offer.hostnameVerification)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:167-168
  pure def serverTakes(offer: Offer): bool = offer.mutualAuthentication implies offer.client == TrustedClient

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:525-538
  pure def outcomeOf(offer: Offer): Outcome =
    if (not(clientTakes(offer))) ClientRefusedCertificate
    else if (offer.clientVerdict == Refuses) ClientRefusedSession
    else if (not(serverTakes(offer))) ServerRefusedCertificate
    else if (offer.serverVerdict == Refuses) ServerRefusedSession
    else Open

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:134-150
  pure def connected(s: State, offer: Offer): State = {
    val outcome = outcomeOf(offer)
    {
      outcome: outcome,
      clientAsked: outcome != ClientRefusedCertificate,
      serverAsked: outcome == Open or outcome == ServerRefusedSession,
      delivered: 0,
      connections: s.connections + 1,
      pending: s.pending,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:88-112
  action init: bool = state' = initial

  // fraktor-added: a handshake of the model or of a broken copy of it; `change` is what the copy does to its result.
  action handshake(change: (Offer, State) => State): bool = {
    nondet server = Set(TrustedServer, UntrustedServer, WrongName).oneOf()
    nondet client = Set(TrustedClient, UntrustedClient, NoCertificate).oneOf()
    nondet clientVerdict = Set(Accepts, Refuses).oneOf()
    nondet serverVerdict = Set(Accepts, Refuses).oneOf()
    nondet hostnameVerification = Set(true, false).oneOf()
    nondet mutualAuthentication = Set(true, false).oneOf()
    val offer = {
      server: server,
      client: client,
      clientVerdict: clientVerdict,
      serverVerdict: serverVerdict,
      hostnameVerification: hostnameVerification,
      mutualAuthentication: mutualAuthentication,
    }
    all {
      state.outcome != Open,
      state.connections < MAX_CONNECTIONS,
      state' = change(offer, connected(state, offer)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:134-150
  action connect: bool = handshake((offer, after) => after)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:139-142
  action deliver: bool = all {
    state.outcome == Open,
    state.delivered < 2,
    state' = { ...state, delivered: state.delivered + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:341-347
  action end: bool = all { state.outcome == Open, state' = { ...state, outcome: Ended } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:364-371
  action failDuringAlert: bool = all { state.outcome == Open, state' = { ...state, outcome: FailedUnread } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:810-831
  action readAgain: bool = all { state.outcome == FailedUnread, state' = { ...state, outcome: Failed } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:202-233
  action reconnect: bool = all {
    state.outcome != Open,
    state.connections < MAX_CONNECTIONS,
    state' = connected(state, DEFAULT_OFFER),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:268-273
  action accept: bool = all { state.pending != Waiting, state' = { ...state, pending: Waiting } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:340-347
  action interrupt: bool = all { state.pending == Waiting, state' = { ...state, pending: Interrupted } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:348-357
  action cancel: bool = all { state.pending == Waiting, state' = { ...state, pending: Cancelled } }

  // fraktor-added: next-state relation of the model. A random draw rarely opens a session, so `reconnect` does.
  action step: bool = any {
    connect, reconnect, deliver, end, failDuringAlert, readAgain, accept, interrupt, cancel,
  }

  // fraktor-added: negative control, a client that takes any certificate of the server.
  action mutantTrustAnyServer: bool = handshake((offer, after) =>
    if (after.outcome == ClientRefusedCertificate) { ...after, outcome: Open, clientAsked: true, serverAsked: true }
    else after)

  // fraktor-added: negative control, a client that trusts every authority when it checks no hostname.
  action mutantTrustWithoutHostname: bool = handshake((offer, after) =>
    if (offer.hostnameVerification or offer.server != UntrustedServer) after
    else connected(state, { ...offer, server: TrustedServer }))

  // fraktor-added: negative control, `hostname-verification = on` that nobody reads.
  action mutantIgnoreHostname: bool = handshake((offer, after) =>
    connected(state, { ...offer, hostnameVerification: false }))

  // fraktor-added: negative control, `hostname-verification = off` that nobody reads.
  action mutantAlwaysCheckHostname: bool = handshake((offer, after) =>
    connected(state, { ...offer, hostnameVerification: true }))

  // fraktor-added: negative control, `require-mutual-authentication = off` that nobody reads.
  action mutantAlwaysAskClient: bool = handshake((offer, after) =>
    connected(state, { ...offer, mutualAuthentication: true }))

  // fraktor-added: negative control, `require-mutual-authentication = on` that nobody reads.
  action mutantTakeAnonymousClient: bool = handshake((offer, after) =>
    connected(state, { ...offer, mutualAuthentication: false }))

  // fraktor-added: negative control, a refusal of the engine provider that nobody reads.
  action mutantIgnoreVerdict: bool = handshake((offer, after) =>
    if (after.outcome == ClientRefusedSession) { ...after, outcome: Open, serverAsked: true }
    else if (after.outcome == ServerRefusedSession) { ...after, outcome: Open }
    else after)

  // fraktor-added: negative control, a session that is verified before its certificate is trusted.
  action mutantAskTooEarly: bool = handshake((offer, after) => { ...after, clientAsked: true, serverAsked: true })

  // fraktor-added: negative control, a peer that is refused after a frame of it has been delivered.
  action mutantDeliverRefused: bool = handshake((offer, after) =>
    if (after.outcome == Open) after else { ...after, delivered: 1 })

  // fraktor-added: negative control, a session that opens without a question to the engine provider.
  action mutantSkipVerification: bool = all {
    state.outcome != Open,
    state.connections < MAX_CONNECTIONS,
    state' = { ...connected(state, DEFAULT_OFFER), clientAsked: false, serverAsked: false },
  }

  // fraktor-added: negative control, frames that are lost when the session ends.
  action mutantLoseFrames: bool = all {
    state.outcome == Open,
    state.delivered > 0,
    state' = { ...state, outcome: Ended, delivered: 0 },
  }

  // fraktor-added: negative control, a listener that serves nobody while a handshake waits.
  action mutantBlockListener: bool = all {
    state.pending == Waiting,
    state.outcome != Open,
    state.connections < MAX_CONNECTIONS,
    state' = state,
  }

  // fraktor-added: negative control, a cancelled handshake whose socket stays open.
  action mutantLeakHandshake: bool = all { state.pending == Waiting, state' = state }

  // fraktor-added: negative control, a failure that is lost with the read that was waiting for the alert.
  action mutantForgetFailure: bool = all { state.outcome == FailedUnread, state' = state }

  // fraktor-added: the walks of `mutantTrustAnyServer`.
  action mutantStepTrustAnyServer: bool = any { reconnect, end, mutantTrustAnyServer }

  // fraktor-added: the walks of `mutantTrustWithoutHostname`.
  action mutantStepTrustWithoutHostname: bool = any { reconnect, end, mutantTrustWithoutHostname }

  // fraktor-added: the walks of `mutantIgnoreHostname`.
  action mutantStepIgnoreHostname: bool = any { reconnect, end, mutantIgnoreHostname }

  // fraktor-added: the walks of `mutantAlwaysCheckHostname`.
  action mutantStepAlwaysCheckHostname: bool = any { reconnect, end, mutantAlwaysCheckHostname }

  // fraktor-added: the walks of `mutantAlwaysAskClient`.
  action mutantStepAlwaysAskClient: bool = any { reconnect, end, mutantAlwaysAskClient }

  // fraktor-added: the walks of `mutantTakeAnonymousClient`.
  action mutantStepTakeAnonymousClient: bool = any { reconnect, end, mutantTakeAnonymousClient }

  // fraktor-added: the walks of `mutantIgnoreVerdict`.
  action mutantStepIgnoreVerdict: bool = any { reconnect, end, mutantIgnoreVerdict }

  // fraktor-added: the walks of `mutantAskTooEarly`.
  action mutantStepAskTooEarly: bool = any { reconnect, end, mutantAskTooEarly }

  // fraktor-added: the walks of `mutantDeliverRefused`.
  action mutantStepDeliverRefused: bool = any { reconnect, end, mutantDeliverRefused }

  // fraktor-added: the walks of `mutantSkipVerification`.
  action mutantStepSkipVerification: bool = any { reconnect, end, mutantSkipVerification }

  // fraktor-added: the walks of `mutantLoseFrames`.
  action mutantStepLoseFrames: bool = any { reconnect, deliver, mutantLoseFrames }

  // fraktor-added: the walks of `mutantBlockListener`.
  action mutantStepBlockListener: bool = any { accept, mutantBlockListener }

  // fraktor-added: the walks of `mutantLeakHandshake`.
  action mutantStepLeakHandshake: bool = any { accept, reconnect, end, mutantLeakHandshake }

  // fraktor-added: the walks of `mutantForgetFailure`.
  action mutantStepForgetFailure: bool = any { reconnect, deliver, failDuringAlert, mutantForgetFailure }

  // fraktor-added: the session is open, or it was before it ended.
  val sessionHasOpened: bool = state.outcome.in(Set(Open, Ended, FailedUnread, Failed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:529-537
  val framesNeedAnOpenSession: bool = state.delivered > 0 implies sessionHasOpened

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/SSLEngineProvider.scala:30-42
  val openSessionsWereVerified: bool = sessionHasOpened implies (state.clientAsked and state.serverAsked)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/SSLEngineProvider.scala:30-35
  val refusedCertificatesAreNotVerified: bool = and {
    state.outcome == ClientRefusedCertificate implies not(state.clientAsked or state.serverAsked),
    state.outcome == ServerRefusedCertificate implies not(state.serverAsked),
    state.outcome == ClientRefusedSession implies not(state.serverAsked),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:134-150
  val invariant: bool = and {
    framesNeedAnOpenSession,
    openSessionsWereVerified,
    refusedCertificatesAreNotVerified,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:139-142
  run deliverMessagesTest = init
    .then(reconnect).then(deliver).then(deliver)
    .expect(state.outcome == Open and state.delivered == 2 and invariant)
    .then(end).expect(state.outcome == Ended and state.delivered == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:172-200
  run wrongNameTest = {
    val offer = { ...DEFAULT_OFFER, server: WrongName, hostnameVerification: true }
    init.then(state' = connected(state, offer))
      .expect(state.outcome == ClientRefusedCertificate and not(state.clientAsked) and invariant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:167-168
  run clientWithoutCertificateTest = {
    val offer = { ...DEFAULT_OFFER, client: NoCertificate }
    init.then(state' = connected(state, offer))
      .expect(state.outcome == ServerRefusedCertificate and state.clientAsked and not(state.serverAsked) and invariant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:1255-1259
  run wrongNameByDefaultTest = init
    .then(state' = connected(state, { ...DEFAULT_OFFER, server: WrongName }))
    .expect(state.outcome == Open and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:134-138
  run untrustedServerByDefaultTest = init
    .then(state' = connected(state, { ...DEFAULT_OFFER, server: UntrustedServer }))
    .expect(state.outcome == ClientRefusedCertificate and not(state.clientAsked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:1246-1253
  run clientWithoutMutualAuthenticationTest = init
    .then(state' = connected(state, { ...DEFAULT_OFFER, client: NoCertificate, mutualAuthentication: false }))
    .expect(state.outcome == Open and state.serverAsked and invariant)
    .then(end)
    .then(state' = connected(state, { ...DEFAULT_OFFER, client: UntrustedClient, mutualAuthentication: false }))
    .expect(state.outcome == Open and state.serverAsked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:535-536
  run refusedSessionTest = {
    val offer = { ...DEFAULT_OFFER, clientVerdict: Refuses }
    init.then(state' = connected(state, offer))
      .expect(state.outcome == ClientRefusedSession and not(state.serverAsked) and invariant)
      .then(reconnect).expect(state.outcome == Open and invariant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:268-273
  run connectDuringHandshakeTest = init
    .then(accept).then(reconnect)
    .expect(state.outcome == Open and state.pending == Waiting and invariant)
    .then(interrupt).then(deliver)
    .expect(state.outcome == Open and state.delivered == 1 and state.pending == Interrupted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:534-557
  run cancelHandshakeTest = init
    .then(reconnect).then(accept).then(cancel).then(deliver)
    .expect(state.outcome == Open and state.delivered == 1 and state.pending == Cancelled and invariant)
    .then(end).then(accept).then(reconnect)
    .expect(state.outcome == Open and state.pending == Waiting and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:810-831
  run failureOutlivesCancelledReadTest = init
    .then(reconnect).then(deliver).then(failDuringAlert)
    .expect(state.outcome == FailedUnread and state.delivered == 1 and invariant)
    .then(readAgain).expect(state.outcome == Failed and state.delivered == 1 and invariant)
    .then(reconnect).expect(state.outcome == Open and state.delivered == 0 and invariant)

  // fraktor-added: the negative control leaves the failure unread.
  run mutantForgetFailureTest = init
    .then(reconnect).then(failDuringAlert).then(mutantForgetFailure).expect(state.outcome == FailedUnread)

  // fraktor-added: the negative controls leave a client unserved and a cancelled handshake waiting.
  run mutantPendingHandshakeTest = init
    .then(accept).then(mutantBlockListener).expect(state.outcome == Idle and state.connections == 0)
    .then(mutantLeakHandshake).expect(state.pending == Waiting)

  // fraktor-added: the negative control breaks `refusedCertificatesAreNotVerified` and no other rule.
  run mutantAskTooEarlyTest = {
    val offer = { ...DEFAULT_OFFER, server: UntrustedServer }
    init.then(state' = { ...connected(state, offer), clientAsked: true })
      .expect(not(refusedCertificatesAreNotVerified) and framesNeedAnOpenSession and openSessionsWereVerified)
  }

  // fraktor-added: the negative control breaks `framesNeedAnOpenSession` and no other rule.
  run mutantDeliverRefusedTest = {
    val offer = { ...DEFAULT_OFFER, client: NoCertificate }
    init.then(state' = { ...connected(state, offer), delivered: 1 })
      .expect(not(framesNeedAnOpenSession) and openSessionsWereVerified and refusedCertificatesAreNotVerified)
  }

  // fraktor-added: the negative control breaks `openSessionsWereVerified` and no other rule.
  run mutantSkipVerificationTest = init
    .then(mutantSkipVerification)
    .expect(not(openSessionsWereVerified) and framesNeedAnOpenSession and refusedCertificatesAreNotVerified)
}
