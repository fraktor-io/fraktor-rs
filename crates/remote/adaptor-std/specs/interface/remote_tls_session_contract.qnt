// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One TLS session of the `tls-tcp` transport: who refuses it, when the engine provider is asked, and
// which frames get through.
//
// Both sides ask for a certificate (`require-mutual-authentication = on`), the protocol is TLSv1.3, and
// the client checks the name in the certificate (`hostname-verification = on`). In TLSv1.3 the client
// has finished its handshake before the server looks at its certificate, so a client whose
// certificate is refused was asked about the session all the same.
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
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-150, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:252-273, stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:340-371, stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:525-538
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TlsTcpSpec.scala:118-270, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:534-613, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:810-831
// Differences: none.
module remote_tls_session_contract {
  // fraktor-added: bound of the connections in one run of the model.
  pure val MAX_CONNECTIONS = 4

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
  type Offer = { server: ServerCertificate, client: ClientCertificate, clientVerdict: Verdict, serverVerdict: Verdict }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:525-538
  pure def outcomeOf(offer: Offer): Outcome =
    if (offer.server != TrustedServer) ClientRefusedCertificate
    else if (offer.clientVerdict == Refuses) ClientRefusedSession
    else if (offer.client != TrustedClient) ServerRefusedCertificate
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
    val offer = { server: server, client: client, clientVerdict: clientVerdict, serverVerdict: serverVerdict }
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
  action reconnect: bool = {
    val offer = { server: TrustedServer, client: TrustedClient, clientVerdict: Accepts, serverVerdict: Accepts }
    all {
      state.outcome != Open,
      state.connections < MAX_CONNECTIONS,
      state' = connected(state, offer),
    }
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
    if (offer.server != TrustedServer) { ...after, outcome: Open, clientAsked: true, serverAsked: true } else after)

  // fraktor-added: negative control, a server that does not ask the client for a certificate.
  action mutantTakeAnonymousClient: bool = handshake((offer, after) =>
    if (after.outcome == ServerRefusedCertificate) { ...after, outcome: Open, serverAsked: true } else after)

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
  action mutantSkipVerification: bool = {
    val offer = { server: TrustedServer, client: TrustedClient, clientVerdict: Accepts, serverVerdict: Accepts }
    all {
      state.outcome != Open,
      state.connections < MAX_CONNECTIONS,
      state' = { ...connected(state, offer), clientAsked: false, serverAsked: false },
    }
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
    val offer = { server: WrongName, client: TrustedClient, clientVerdict: Accepts, serverVerdict: Accepts }
    init.then(state' = connected(state, offer))
      .expect(state.outcome == ClientRefusedCertificate and not(state.clientAsked) and invariant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ConfigSSLEngineProvider.scala:167-168
  run clientWithoutCertificateTest = {
    val offer = { server: TrustedServer, client: NoCertificate, clientVerdict: Accepts, serverVerdict: Accepts }
    init.then(state' = connected(state, offer))
      .expect(state.outcome == ServerRefusedCertificate and state.clientAsked and not(state.serverAsked) and invariant)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TLSActor.scala:535-536
  run refusedSessionTest = {
    val offer = { server: TrustedServer, client: TrustedClient, clientVerdict: Refuses, serverVerdict: Accepts }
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
    val offer = { server: UntrustedServer, client: TrustedClient, clientVerdict: Accepts, serverVerdict: Accepts }
    init.then(state' = { ...connected(state, offer), clientAsked: true })
      .expect(not(refusedCertificatesAreNotVerified) and framesNeedAnOpenSession and openSessionsWereVerified)
  }

  // fraktor-added: the negative control breaks `framesNeedAnOpenSession` and no other rule.
  run mutantDeliverRefusedTest = {
    val offer = { server: TrustedServer, client: NoCertificate, clientVerdict: Accepts, serverVerdict: Accepts }
    init.then(state' = { ...connected(state, offer), delivered: 1 })
      .expect(not(framesNeedAnOpenSession) and openSessionsWereVerified and refusedCertificatesAreNotVerified)
  }

  // fraktor-added: the negative control breaks `openSessionsWereVerified` and no other rule.
  run mutantSkipVerificationTest = init
    .then(mutantSkipVerification)
    .expect(not(openSessionsWereVerified) and framesNeedAnOpenSession and refusedCertificatesAreNotVerified)
}
